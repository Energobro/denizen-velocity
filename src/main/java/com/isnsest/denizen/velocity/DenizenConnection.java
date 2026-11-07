package com.isnsest.denizen.velocity;

import com.isnsest.denizen.velocity.packets.in.*;
import com.isnsest.denizen.velocity.packets.out.*;
import com.velocitypowered.api.event.proxy.ProxyPingEvent;
import com.velocitypowered.api.proxy.server.RegisteredServer;
import com.velocitypowered.api.proxy.server.ServerPing;
import io.netty.buffer.ByteBuf;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;

import java.net.InetAddress;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

public class DenizenConnection extends ChannelInboundHandlerAdapter {

    public static final Set<Integer> PRE_IDENTIFY_PACKETS = Set.of(1, MyInfoPacketIn.PACKET_ID, 12, 16);
    public static final int MAX_PACKET_SIZE = 4 * 1024 * 1024;

    public volatile RegisteredServer thisServer;
    public final ConcurrentHashMap<Long, CompletableFuture<ServerPing>> proxyPingWaiters = new ConcurrentHashMap<>();

    public Channel channel;
    public InetAddress serverAddress;
    public String connectionName;
    public volatile boolean isValid = false;

    public ByteBuf packetBuffer;
    public int waitingLength;
    public int packetId;
    public int serverPort;

    public Stage currentStage = Stage.AWAIT_HEADER;
    public volatile long lastPacketReceived = 0;
    public final long connectedAt = System.currentTimeMillis();
    private boolean handshakeFound = false;

    public volatile boolean controlsProxyPing = false;
    public volatile boolean controlsProxyCommand = false;
    public final AtomicLong proxyPingId = new AtomicLong(1);

    public final ConcurrentHashMap<Long, ProxyPingEvent> proxyEventMap = new ConcurrentHashMap<>();

    public enum Stage { AWAIT_HEADER, AWAIT_DATA }

    public void build(Channel channel, InetAddress address) {
        this.serverAddress = address;
        this.channel = channel;
        this.connectionName = channel.remoteAddress().toString();

        try {
            while (channel.pipeline().first() != null) channel.pipeline().removeFirst();
        } catch (Exception ignored) {}

        NettyExceptionHandler nettyEx = new NettyExceptionHandler();
        nettyEx.connection = this;

        channel.pipeline().addLast("depenizen_handler", this);
        channel.pipeline().addLast("exception_handler", nettyEx);

        DenizenVelocity.instance.addConnection(this);
        isValid = true;
    }

    public void fail(String reason) {
        if (isValid) {
            isValid = false;
            DenizenVelocity.instance.logger.info("Connection " + connectionName + " failed: " + reason);
            if (channel != null && channel.isOpen()) channel.close();
        }
    }

    public synchronized boolean sendPacket(PacketOut packet) {
        if (channel == null || !channel.isActive()) return false;
        ByteBuf buf = channel.alloc().buffer();
        try {
            buf.writeInt(0);
            buf.writeInt(packet.getPacketId());
            packet.writeTo(buf);
            buf.setInt(0, buf.writerIndex() - 8);
        } catch (Exception e) {
            buf.release();
            DenizenVelocity.instance.logger.warn("Could not write packet " + packet.getClass().getSimpleName() + " for " + connectionName, e);
            return false;
        }
        channel.writeAndFlush(buf);
        return true;
    }

    public void broadcastIdentity() {
        DenizenVelocity.instance.server.getScheduler().buildTask(DenizenVelocity.instance, () -> {
            RegisteredServer server = thisServer;
            if (server != null) {
                DenizenVelocity.instance.broadcastPacket(new AddServerPacketOut(server.getServerInfo().getName()));
            }
        }).schedule();
    }

    public void broadcastRemoval() {
        DenizenVelocity.instance.server.getScheduler().buildTask(DenizenVelocity.instance, () -> {
            RegisteredServer server = thisServer;
            if (server == null) return;
            String name = server.getServerInfo().getName();
            DenizenConnection current = DenizenVelocity.instance.getConnectionByName(name);
            if (current != null && current != this) return;
            DenizenVelocity.instance.broadcastPacket(new RemoveServerPacketOut(name));
        }).schedule();
    }

    @Override
    public void handlerAdded(ChannelHandlerContext ctx) {
        packetBuffer = ctx.alloc().buffer(32);
        lastPacketReceived = System.currentTimeMillis();
    }

    @Override
    public void handlerRemoved(ChannelHandlerContext ctx) {
        isValid = false;
        if (packetBuffer != null) {
            packetBuffer.release();
            packetBuffer = null;
        }
        DenizenVelocity.instance.removeConnection(this);
        broadcastRemoval();
        proxyEventMap.clear();
        for (CompletableFuture<ServerPing> future : proxyPingWaiters.values()) {
            future.cancel(false);
        }
        proxyPingWaiters.clear();
    }

    @Override
    public void channelRead(ChannelHandlerContext ctx, Object msg) {
        lastPacketReceived = System.currentTimeMillis();
        ByteBuf m = (ByteBuf) msg;
        try {
            if (!isValid) return;
            if (packetBuffer == null) packetBuffer = ctx.alloc().buffer(32);
            packetBuffer.writeBytes(m);
        } finally {
            m.release();
        }
        try {
            if (!handshakeFound) {
                while (packetBuffer.readableBytes() >= 8) {
                    packetBuffer.markReaderIndex();
                    int len = packetBuffer.readInt();
                    int id = packetBuffer.readInt();
                    if (DenizenVelocity.instance.packets.containsKey(id)) {
                        packetBuffer.resetReaderIndex();
                        handshakeFound = true;
                        break;
                    } else {
                        packetBuffer.resetReaderIndex();
                        packetBuffer.readByte();
                    }
                }
                if (!handshakeFound) {
                    packetBuffer.discardSomeReadBytes();
                    return;
                }
            }

            while (isValid) {
                if (currentStage == Stage.AWAIT_HEADER) {
                    if (packetBuffer.readableBytes() < 8) break;
                    waitingLength = packetBuffer.readInt();
                    packetId = packetBuffer.readInt();
                    if (waitingLength < 0 || waitingLength > MAX_PACKET_SIZE) {
                        fail("Invalid packet length " + waitingLength + " (packet id " + packetId + ")");
                        return;
                    }
                    if (thisServer == null && !PRE_IDENTIFY_PACKETS.contains(packetId)) {
                        fail("Packet " + packetId + " sent before MyInfo");
                        return;
                    }
                    currentStage = Stage.AWAIT_DATA;
                } else {
                    if (packetBuffer.readableBytes() < waitingLength) break;

                    ByteBuf data = packetBuffer.readSlice(waitingLength);
                    currentStage = Stage.AWAIT_HEADER;
                    PacketIn packet = DenizenVelocity.instance.packets.get(packetId);
                    if (packet != null) {
                        packet.process(this, data);
                    }
                }
            }

            if (packetBuffer != null) packetBuffer.discardSomeReadBytes();

        } catch (Exception e) {
            DenizenVelocity.instance.logger.error("Read error for " + connectionName, e);
            fail("Internal error");
        }
    }
}