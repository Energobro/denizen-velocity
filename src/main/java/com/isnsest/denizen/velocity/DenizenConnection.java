package com.isnsest.denizen.velocity;

import com.velocitypowered.api.proxy.server.RegisteredServer;
import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.socket.SocketChannel;
import io.netty.handler.codec.ByteToMessageDecoder;

import java.net.InetAddress;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

final class DenizenConnection extends ByteToMessageDecoder {

    private static final int HEADER_SIZE = 8;
    private static final int MAX_PACKET_SIZE = 4 * 1024 * 1024;

    final SocketChannel channel;
    final InetAddress serverAddress;
    final String connectionName;
    final long connectedAt = System.currentTimeMillis();
    final AtomicLong proxyPingId = new AtomicLong(1);
    final Map<Long, CompletableFuture<Incoming.PingResult>> proxyPingWaiters = new ConcurrentHashMap<>();

    volatile RegisteredServer thisServer;
    volatile boolean isValid = true;
    volatile boolean controlsProxyPing;
    volatile long lastPacketReceived = connectedAt;

    private boolean handshakeSkipped;

    DenizenConnection(SocketChannel channel) {
        this.channel = channel;
        this.serverAddress = channel.remoteAddress().getAddress();
        this.connectionName = channel.remoteAddress().toString();
    }

    @Override
    public void handlerAdded(ChannelHandlerContext ctx) {
        DenizenVelocity.instance.addConnection(this);
    }

    @Override
    public void channelRead(ChannelHandlerContext ctx, Object msg) throws Exception {
        lastPacketReceived = System.currentTimeMillis();
        super.channelRead(ctx, msg);
    }

    @Override
    protected void decode(ChannelHandlerContext ctx, ByteBuf in, List<Object> out) {
        if (!isValid) {
            in.skipBytes(in.readableBytes());
            return;
        }
        if (!handshakeSkipped && !skipDepenizenHandshake(in)) {
            return;
        }
        if (in.readableBytes() < HEADER_SIZE) {
            return;
        }
        int length = in.getInt(in.readerIndex());
        int id = in.getInt(in.readerIndex() + 4);
        if (length < 0 || length > MAX_PACKET_SIZE) {
            fail("Invalid packet length " + length + " (packet id " + id + ")");
            return;
        }
        if (thisServer == null && !Incoming.ALLOWED_BEFORE_MY_INFO.contains(id)) {
            fail("Packet " + id + " sent before MyInfo");
            return;
        }
        if (in.readableBytes() < HEADER_SIZE + length) {
            return;
        }
        in.skipBytes(HEADER_SIZE);
        Incoming.handle(this, id, in.readSlice(length));
    }

    private boolean skipDepenizenHandshake(ByteBuf in) {
        while (in.readableBytes() >= HEADER_SIZE) {
            if (Incoming.ALL_PACKET_IDS.contains(in.getInt(in.readerIndex() + 4))) {
                handshakeSkipped = true;
                return true;
            }
            in.skipBytes(1);
        }
        return false;
    }

    @Override
    protected void handlerRemoved0(ChannelHandlerContext ctx) {
        isValid = false;
        DenizenVelocity.instance.removeConnection(this);
        broadcastRemoval();
        proxyPingWaiters.values().forEach(future -> future.cancel(false));
        proxyPingWaiters.clear();
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        DenizenVelocity.instance.logger.warn("Connection " + connectionName + " caught an exception", cause);
        fail("Exception: " + cause.getMessage());
    }

    void fail(String reason) {
        if (isValid) {
            isValid = false;
            DenizenVelocity.instance.logger.info("Connection " + connectionName + " failed: " + reason);
            channel.close();
        }
    }

    boolean sendPacket(Outgoing packet) {
        if (!channel.isActive()) {
            return false;
        }
        ByteBuf buf = channel.alloc().buffer();
        try {
            buf.writeInt(0);
            buf.writeInt(packet.id());
            packet.write(buf);
            buf.setInt(0, buf.writerIndex() - HEADER_SIZE);
        } catch (RuntimeException e) {
            buf.release();
            DenizenVelocity.instance.logger.warn("Could not write packet " + packet.getClass().getSimpleName() + " for " + connectionName, e);
            return false;
        }
        channel.writeAndFlush(buf);
        return true;
    }

    void broadcastIdentity() {
        DenizenVelocity plugin = DenizenVelocity.instance;
        plugin.server.getScheduler().buildTask(plugin, () -> {
            RegisteredServer server = thisServer;
            if (server != null) {
                plugin.broadcastPacket(new Outgoing.AddServer(server.getServerInfo().getName()));
            }
        }).schedule();
    }

    private void broadcastRemoval() {
        DenizenVelocity plugin = DenizenVelocity.instance;
        plugin.server.getScheduler().buildTask(plugin, () -> {
            RegisteredServer server = thisServer;
            if (server == null) {
                return;
            }
            String name = server.getServerInfo().getName();
            DenizenConnection current = plugin.getConnectionByName(name);
            if (current == null || current == this) {
                plugin.broadcastPacket(new Outgoing.RemoveServer(name));
            }
        }).schedule();
    }
}
