package com.isnsest.denizen.velocity;

import com.isnsest.denizen.velocity.packets.in.*;
import com.isnsest.denizen.velocity.packets.out.*;
import com.google.inject.Inject;
import com.velocitypowered.api.event.EventTask;
import com.velocitypowered.api.event.Subscribe;
import com.velocitypowered.api.event.connection.DisconnectEvent;
import com.velocitypowered.api.event.connection.PostLoginEvent;
import com.velocitypowered.api.event.player.ServerConnectedEvent;
import com.velocitypowered.api.event.proxy.ProxyInitializeEvent;
import com.velocitypowered.api.event.proxy.ProxyPingEvent;
import com.velocitypowered.api.event.proxy.ProxyShutdownEvent;
import com.velocitypowered.api.plugin.Plugin;
import com.velocitypowered.api.plugin.annotation.DataDirectory;
import com.velocitypowered.api.proxy.ProxyServer;
import com.velocitypowered.api.proxy.server.ServerPing;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import net.kyori.adventure.text.serializer.legacy.LegacyComponentSerializer;
import org.slf4j.Logger;

import java.net.InetSocketAddress;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

@Plugin(id = "denizen-velocity", name = "denizen-velocity", version = "1.2.1", authors = {"isnsest"})
public class DenizenVelocity {

    public static DenizenVelocity instance;
    public final ProxyServer server;
    public final Logger logger;
    public static Metrics.Factory metricsFactory;
    public static YamlConfig config;

    private static int DEPENIZEN_PORT = 0;

    private static final long KEEPALIVE_TIMEOUT_MS = 20 * 1000;
    private static final long IDENTIFY_TIMEOUT_MS = 10 * 1000;
    private static final long PROXY_PING_TIMEOUT_MS = 1500;
    private static final int MAX_PENDING_PINGS = 50;

    public HashMap<Integer, PacketIn> packets = new HashMap<>();
    private final List<DenizenConnection> connections = new CopyOnWriteArrayList<>();
    public final ConcurrentHashMap<Long, CompletableFuture<String>> proxyCommandWaiters = new ConcurrentHashMap<>();
    private final AtomicInteger pendingPings = new AtomicInteger();

    private volatile EventLoopGroup bossGroup;
    private volatile EventLoopGroup workerGroup;
    private volatile Channel serverChannel;

    @Inject
    public DenizenVelocity(ProxyServer server,
                           Logger logger,
                           @DataDirectory Path dataDir,
                           Metrics.Factory metricsFactory) {
        this.server = server;
        this.logger = logger;
        this.metricsFactory = metricsFactory;
        instance = this;
        config = new YamlConfig(dataDir, logger);
        DEPENIZEN_PORT = config.getPort();
    }

    public void addConnection(DenizenConnection connection) {
        connections.add(connection);
    }

    public void removeConnection(DenizenConnection connection) {
        connections.remove(connection);
    }

    public List<DenizenConnection> getConnections() {
        return connections;
    }

    public DenizenConnection getConnectionByName(String name) {
        name = name.toLowerCase(Locale.ENGLISH);
        for (DenizenConnection connection : getConnections()) {
            if (connection.thisServer != null) {
                String serverName = connection.thisServer.getServerInfo().getName();
                if (serverName.toLowerCase(Locale.ENGLISH).equals(name)) {
                    return connection;
                }
            }
        }
        return null;
    }

    public void registerPackets() {
        packets.put(1, new KeepAlivePacketIn());
        packets.put(MyInfoPacketIn.PACKET_ID, new MyInfoPacketIn());
        packets.put(12, new ControlProxyPingPacketIn());
        packets.put(13, new ProxyPingResultPacketIn());
        packets.put(14, new RedirectPacketIn());
        packets.put(15, new ExecuteCommandPacketIn());
        packets.put(16, new ControlProxyCommandPacketIn());
        packets.put(17, new ProxyCommandResultPacketIn());
        packets.put(18, new ExecutePlayerCommandPacketIn());
    }

    @Subscribe
    public void onProxyInitialization(ProxyInitializeEvent event) {
        logger.info("Loading...");
        Metrics metrics = metricsFactory.make(this, 28531);
        registerPackets();
        startServer();

        server.getScheduler().buildTask(this, () -> {
            long curTime = System.currentTimeMillis();
            KeepAlivePacketOut packet = new KeepAlivePacketOut();
            for (DenizenConnection connection : getConnections()) {
                if (connection.thisServer == null) {
                    if (curTime > connection.connectedAt + IDENTIFY_TIMEOUT_MS) {
                        connection.fail("No MyInfo within " + IDENTIFY_TIMEOUT_MS / 1000 + " seconds.");
                    }
                    continue;
                }
                if (curTime > connection.lastPacketReceived + KEEPALIVE_TIMEOUT_MS) {
                    connection.fail("Connection time out.");
                } else {
                    connection.sendPacket(packet);
                }
            }
        }).repeat(1, TimeUnit.SECONDS).schedule();
    }

    @Subscribe
    public void onProxyShutdown(ProxyShutdownEvent event) {
        if (serverChannel != null) serverChannel.close();
        if (bossGroup != null) bossGroup.shutdownGracefully();
        if (workerGroup != null) workerGroup.shutdownGracefully();
    }

    private void startServer() {
        new Thread(() -> {
            bossGroup = new NioEventLoopGroup(1);
            workerGroup = new NioEventLoopGroup();
            try {
                ServerBootstrap b = new ServerBootstrap();
                b.group(bossGroup, workerGroup)
                        .channel(NioServerSocketChannel.class)
                        .childHandler(new ChannelInitializer<SocketChannel>() {
                            @Override
                            public void initChannel(SocketChannel ch) {
                                InetSocketAddress remoteAddress = ch.remoteAddress();

                                DenizenConnection depenConnection = new DenizenConnection();
                                depenConnection.build(ch, remoteAddress.getAddress());
                            }
                        });

                ChannelFuture f = b.bind(DEPENIZEN_PORT).sync();
                serverChannel = f.channel();
                logger.info("Server started on port " + DEPENIZEN_PORT);
                f.channel().closeFuture().sync();
            } catch (Exception e) {
                logger.error("Could not bind port " + DEPENIZEN_PORT + ". Is it already in use?", e);
                bossGroup.shutdownGracefully();
                workerGroup.shutdownGracefully();
            }
        }).start();
    }

    @Subscribe
    public void onPlayerJoin(PostLoginEvent event) {
        PlayerJoinPacketOut packet = new PlayerJoinPacketOut();
        packet.name = event.getPlayer().getUsername();
        packet.uuid = event.getPlayer().getUniqueId();
        packet.ip = event.getPlayer().getRemoteAddress().toString();
        event.getPlayer().getVirtualHost().ifPresent(host -> packet.host = host.getHostString());
        broadcastPacket(packet);
    }

    @Subscribe
    public void onPlayerQuit(DisconnectEvent event) {
        if (event.getLoginStatus() != DisconnectEvent.LoginStatus.SUCCESSFUL_LOGIN) return;
        PlayerQuitPacketOut packet = new PlayerQuitPacketOut();
        packet.name = event.getPlayer().getUsername();
        packet.uuid = event.getPlayer().getUniqueId();
        packet.ip = event.getPlayer().getRemoteAddress().toString();
        broadcastPacket(packet);
    }

    @Subscribe
    public void onServerSwitch(ServerConnectedEvent event) {
        PlayerSwitchServerPacketOut packet = new PlayerSwitchServerPacketOut();
        packet.name = event.getPlayer().getUsername();
        packet.uuid = event.getPlayer().getUniqueId();
        packet.newServer = event.getServer().getServerInfo().getName();
        broadcastPacket(packet);
    }

    @Subscribe
    public EventTask onProxyPing(ProxyPingEvent event) {
        for (DenizenConnection connection : getConnections()) {
            if (connection.controlsProxyPing && connection.isValid) {
                if (pendingPings.incrementAndGet() > MAX_PENDING_PINGS) {
                    pendingPings.decrementAndGet();
                    return null;
                }
                long id = connection.proxyPingId.getAndIncrement();

                CompletableFuture<ServerPing> future = new CompletableFuture<>();
                connection.proxyPingWaiters.put(id, future);

                ServerPing currentPing = event.getPing();
                ProxyPingPacketOut packet = new ProxyPingPacketOut();
                packet.id = id;
                packet.address = event.getConnection().getRemoteAddress().toString();

                packet.currentPlayers = currentPing.getPlayers().isPresent() ? currentPing.getPlayers().get().getOnline() : 0;
                packet.maxPlayers = currentPing.getPlayers().isPresent() ? currentPing.getPlayers().get().getMax() : 0;
                packet.motd = LegacyComponentSerializer.legacySection().serialize(currentPing.getDescriptionComponent());
                packet.protocol = currentPing.getVersion().getProtocol();
                packet.version = currentPing.getVersion().getName();

                if (!connection.sendPacket(packet)) {
                    connection.proxyPingWaiters.remove(id);
                    pendingPings.decrementAndGet();
                    return null;
                }

                CompletableFuture<Void> done = future.orTimeout(PROXY_PING_TIMEOUT_MS, TimeUnit.MILLISECONDS).handle((denizenPing, error) -> {
                    connection.proxyPingWaiters.remove(id);
                    pendingPings.decrementAndGet();
                    if (denizenPing == null) return null;

                    ServerPing.Version finalVersion = new ServerPing.Version(
                            currentPing.getVersion().getProtocol(),
                            denizenPing.getVersion().getName()
                    );

                    ServerPing.Builder finalPing = denizenPing.asBuilder();
                    finalPing.version(finalVersion);
                    currentPing.getFavicon().ifPresent(finalPing::favicon);

                    event.setPing(finalPing.build());
                    return null;
                });
                return EventTask.resumeWhenComplete(done);
            }
        }
        return null;
    }

    public void broadcastPacket(PacketOut packet) {
        for (DenizenConnection connection : getConnections()) {
            if (connection.thisServer != null) {
                connection.sendPacket(packet);
            }
        }
    }
}