package com.isnsest.denizen.velocity;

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
import com.velocitypowered.api.proxy.Player;
import com.velocitypowered.api.proxy.ProxyServer;
import com.velocitypowered.api.proxy.server.ServerPing;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.SocketChannel;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import net.kyori.adventure.text.serializer.legacy.LegacyComponentSerializer;
import org.slf4j.Logger;

import java.net.InetSocketAddress;
import java.nio.file.Path;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

@Plugin(id = "denizen-velocity", name = "denizen-velocity", authors = {"isnsest"})
public class DenizenVelocity {

    private static final long KEEPALIVE_TIMEOUT_MS = 20_000;
    private static final long IDENTIFY_TIMEOUT_MS = 10_000;
    private static final long PROXY_PING_TIMEOUT_MS = 1500;
    private static final int MAX_PENDING_PINGS = 50;

    static DenizenVelocity instance;

    final ProxyServer server;
    final Logger logger;
    private final Metrics.Factory metricsFactory;
    private final int port;

    private final List<DenizenConnection> connections = new CopyOnWriteArrayList<>();
    private final AtomicInteger pendingPings = new AtomicInteger();

    private volatile EventLoopGroup bossGroup;
    private volatile EventLoopGroup workerGroup;
    private volatile Channel serverChannel;

    @Inject
    public DenizenVelocity(ProxyServer server, Logger logger, @DataDirectory Path dataDir, Metrics.Factory metricsFactory) {
        this.server = server;
        this.logger = logger;
        this.metricsFactory = metricsFactory;
        this.port = new YamlConfig(dataDir, logger).getPort();
        instance = this;
    }

    void addConnection(DenizenConnection connection) {
        connections.add(connection);
    }

    void removeConnection(DenizenConnection connection) {
        connections.remove(connection);
    }

    List<DenizenConnection> getConnections() {
        return connections;
    }

    DenizenConnection getConnectionByName(String name) {
        String wanted = name.toLowerCase(Locale.ENGLISH);
        for (DenizenConnection connection : connections) {
            if (connection.thisServer != null
                    && connection.thisServer.getServerInfo().getName().toLowerCase(Locale.ENGLISH).equals(wanted)) {
                return connection;
            }
        }
        return null;
    }

    void broadcastPacket(Outgoing packet) {
        for (DenizenConnection connection : connections) {
            if (connection.thisServer != null) {
                connection.sendPacket(packet);
            }
        }
    }

    @Subscribe
    public void onProxyInitialization(ProxyInitializeEvent event) {
        logger.info("Loading...");
        metricsFactory.make(this, 28531);
        startServer();
        server.getScheduler().buildTask(this, this::checkConnections).repeat(1, TimeUnit.SECONDS).schedule();
    }

    private void checkConnections() {
        long now = System.currentTimeMillis();
        Outgoing keepAlive = new Outgoing.KeepAlive();
        for (DenizenConnection connection : connections) {
            if (connection.thisServer == null) {
                if (now > connection.connectedAt + IDENTIFY_TIMEOUT_MS) {
                    connection.fail("No MyInfo within " + IDENTIFY_TIMEOUT_MS / 1000 + " seconds.");
                }
            } else if (now > connection.lastPacketReceived + KEEPALIVE_TIMEOUT_MS) {
                connection.fail("Connection time out.");
            } else {
                connection.sendPacket(keepAlive);
            }
        }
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
                serverChannel = new ServerBootstrap()
                        .group(bossGroup, workerGroup)
                        .channel(NioServerSocketChannel.class)
                        .childHandler(new ChannelInitializer<SocketChannel>() {
                            @Override
                            public void initChannel(SocketChannel channel) {
                                channel.pipeline().addLast(new DenizenConnection(channel));
                            }
                        })
                        .bind(port).sync().channel();
                logger.info("Server started on port " + port);
                serverChannel.closeFuture().sync();
            } catch (Exception e) {
                logger.error("Could not bind port " + port + ". Is it already in use?", e);
                bossGroup.shutdownGracefully();
                workerGroup.shutdownGracefully();
            }
        }).start();
    }

    @Subscribe
    public void onPlayerJoin(PostLoginEvent event) {
        Player player = event.getPlayer();
        String host = player.getVirtualHost().map(InetSocketAddress::getHostString).orElse(null);
        broadcastPacket(new Outgoing.PlayerJoin(player.getUniqueId(), player.getUsername(), player.getRemoteAddress().toString(), host));
    }

    @Subscribe
    public void onPlayerQuit(DisconnectEvent event) {
        if (event.getLoginStatus() != DisconnectEvent.LoginStatus.SUCCESSFUL_LOGIN) {
            return;
        }
        Player player = event.getPlayer();
        broadcastPacket(new Outgoing.PlayerQuit(player.getUniqueId(), player.getUsername(), player.getRemoteAddress().toString()));
    }

    @Subscribe
    public void onServerSwitch(ServerConnectedEvent event) {
        Player player = event.getPlayer();
        broadcastPacket(new Outgoing.PlayerSwitchServer(player.getUniqueId(), player.getUsername(), event.getServer().getServerInfo().getName()));
    }

    @Subscribe
    public EventTask onProxyPing(ProxyPingEvent event) {
        DenizenConnection connection = connections.stream()
                .filter(c -> c.controlsProxyPing && c.isValid)
                .findFirst().orElse(null);
        if (connection == null) {
            return null;
        }
        if (pendingPings.incrementAndGet() > MAX_PENDING_PINGS) {
            pendingPings.decrementAndGet();
            return null;
        }

        long id = connection.proxyPingId.getAndIncrement();
        CompletableFuture<Incoming.PingResult> future = new CompletableFuture<>();
        connection.proxyPingWaiters.put(id, future);

        ServerPing ping = event.getPing();
        int online = ping.getPlayers().map(ServerPing.Players::getOnline).orElse(0);
        int max = ping.getPlayers().map(ServerPing.Players::getMax).orElse(0);
        String motd = LegacyComponentSerializer.legacySection().serialize(ping.getDescriptionComponent());
        Outgoing packet = new Outgoing.ProxyPing(id, event.getConnection().getRemoteAddress().toString(),
                online, max, motd, ping.getVersion().getProtocol(), ping.getVersion().getName());

        if (!connection.sendPacket(packet)) {
            connection.proxyPingWaiters.remove(id);
            pendingPings.decrementAndGet();
            return null;
        }

        CompletableFuture<Void> done = future.orTimeout(PROXY_PING_TIMEOUT_MS, TimeUnit.MILLISECONDS).handle((result, error) -> {
            connection.proxyPingWaiters.remove(id);
            pendingPings.decrementAndGet();
            if (result != null) {
                event.setPing(result.applyTo(ping));
            }
            return null;
        });
        return EventTask.resumeWhenComplete(done);
    }
}
