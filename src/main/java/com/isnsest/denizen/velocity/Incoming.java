package com.isnsest.denizen.velocity;

import com.velocitypowered.api.proxy.ProxyServer;
import com.velocitypowered.api.proxy.server.RegisteredServer;
import com.velocitypowered.api.proxy.server.ServerPing;
import io.netty.buffer.ByteBuf;
import net.kyori.adventure.text.serializer.legacy.LegacyComponentSerializer;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

final class Incoming {

    static final int KEEP_ALIVE = 1;
    static final int MY_INFO = 11;
    static final int CONTROL_PROXY_PING = 12;
    static final int PROXY_PING_RESULT = 13;
    static final int REDIRECT = 14;
    static final int EXECUTE_COMMAND = 15;
    static final int CONTROL_PROXY_COMMAND = 16;
    static final int PROXY_COMMAND_RESULT = 17;
    static final int EXECUTE_PLAYER_COMMAND = 18;

    static final Set<Integer> ALL_PACKET_IDS = Set.of(KEEP_ALIVE, MY_INFO, CONTROL_PROXY_PING, PROXY_PING_RESULT,
            REDIRECT, EXECUTE_COMMAND, CONTROL_PROXY_COMMAND, PROXY_COMMAND_RESULT, EXECUTE_PLAYER_COMMAND);
    static final Set<Integer> ALLOWED_BEFORE_MY_INFO = Set.of(KEEP_ALIVE, MY_INFO, CONTROL_PROXY_PING, CONTROL_PROXY_COMMAND);

    private static final int MAX_SAMPLE_PLAYERS = 5000;

    private Incoming() {}

    static void handle(DenizenConnection connection, int id, ByteBuf data) {
        switch (id) {
            case MY_INFO -> myInfo(connection, data);
            case CONTROL_PROXY_PING -> controlProxyPing(connection, data);
            case PROXY_PING_RESULT -> proxyPingResult(connection, data);
            case REDIRECT -> redirect(connection, data);
            case EXECUTE_COMMAND -> executeCommand(connection, data);
            case EXECUTE_PLAYER_COMMAND -> executePlayerCommand(connection, data);
            default -> {}
        }
    }

    private static void myInfo(DenizenConnection connection, ByteBuf data) {
        if (connection.thisServer != null) {
            return;
        }
        if (data.readableBytes() < 4) {
            connection.fail("Invalid MyInfo packet (bytes available: " + data.readableBytes() + ")");
            return;
        }
        int port = data.readInt();
        DenizenVelocity plugin = DenizenVelocity.instance;
        RegisteredServer server = plugin.server.getAllServers().stream()
                .filter(s -> s.getServerInfo().getAddress().getAddress().equals(connection.serverAddress)
                        && s.getServerInfo().getAddress().getPort() == port)
                .findFirst().orElse(null);
        if (server == null) {
            connection.fail("Invalid MyInfo packet (unknown server, gave port '" + port + "'). Make sure this server is in velocity.toml");
            return;
        }
        connection.thisServer = server;
        String serverName = server.getServerInfo().getName();

        DenizenConnection existing = plugin.getConnectionByName(serverName);
        if (existing != null && existing != connection) {
            existing.fail("Replaced by new connection");
        }

        connection.sendPacket(new Outgoing.YourInfo(serverName));
        for (DenizenConnection other : plugin.getConnections()) {
            if (other != connection && other.thisServer != null) {
                connection.sendPacket(new Outgoing.AddServer(other.thisServer.getServerInfo().getName()));
            }
        }
        connection.broadcastIdentity();
        plugin.logger.info("Connected server: " + connection.connectionName + " as: " + serverName);
    }

    private static void controlProxyPing(DenizenConnection connection, ByteBuf data) {
        if (data.readableBytes() < 1) {
            connection.fail("Invalid ControlProxyPing packet (bytes available: " + data.readableBytes() + ")");
            return;
        }
        connection.controlsProxyPing = data.readByte() != 0;
    }

    private static void proxyPingResult(DenizenConnection connection, ByteBuf data) {
        if (data.readableBytes() < 20) {
            return;
        }
        long requestId = data.readLong();
        int maxPlayers = data.readInt();
        String version = readString(connection, data, "ProxyPingResult", "version");
        String motd = version == null ? null : readString(connection, data, "ProxyPingResult", "motd");
        if (motd == null) {
            return;
        }
        if (data.readableBytes() < 4) {
            connection.fail("Invalid ProxyPingResult packet (no playerListCount)");
            return;
        }
        int count = data.readInt();
        if (count < -1 || count > MAX_SAMPLE_PLAYERS) {
            connection.fail("Invalid ProxyPingResult packet (playerListCount requested: " + count + ")");
            return;
        }
        List<ServerPing.SamplePlayer> sample = count == -1 ? null : new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            String name = readString(connection, data, "ProxyPingResult", "name");
            if (name == null) {
                return;
            }
            if (data.readableBytes() < 16) {
                connection.fail("Invalid ProxyPingResult packet (player uuid)");
                return;
            }
            sample.add(new ServerPing.SamplePlayer(name, new UUID(data.readLong(), data.readLong())));
        }
        CompletableFuture<PingResult> future = connection.proxyPingWaiters.remove(requestId);
        if (future != null) {
            future.complete(new PingResult(maxPlayers, version, motd, sample));
        }
    }

    private static void redirect(DenizenConnection connection, ByteBuf data) {
        if (data.readableBytes() < 12) {
            connection.fail("Invalid Redirect packet (bytes available: " + data.readableBytes() + ")");
            return;
        }
        String serverName = readString(connection, data, "Redirect", "serverName");
        if (serverName == null) {
            return;
        }
        int length = data.readInt();
        if (length < 0 || data.readableBytes() < length + 4) {
            connection.fail("Invalid Redirect packet (packet bytes requested: " + length + ")");
            return;
        }
        int packetId = data.readInt();
        byte[] packet = new byte[length];
        data.readBytes(packet);

        DenizenConnection target = DenizenVelocity.instance.getConnectionByName(serverName);
        if (target == null) {
            DenizenVelocity.instance.logger.warn("(Redirect packet from '" + connection.connectionName + "'): Invalid server name '" + serverName + "'");
            return;
        }
        target.sendPacket(new Outgoing.Redirected(packetId, packet));
    }

    private static void executeCommand(DenizenConnection connection, ByteBuf data) {
        String command = readString(connection, data, "ExecuteCommand", "command");
        if (command != null) {
            ProxyServer server = DenizenVelocity.instance.server;
            server.getCommandManager().executeAsync(server.getConsoleCommandSource(), command);
        }
    }

    private static void executePlayerCommand(DenizenConnection connection, ByteBuf data) {
        String player = readString(connection, data, "ExecutePlayerCommand", "player");
        String command = player == null ? null : readString(connection, data, "ExecutePlayerCommand", "command");
        if (command == null) {
            return;
        }
        UUID uuid;
        try {
            uuid = UUID.fromString(player);
        } catch (IllegalArgumentException e) {
            return;
        }
        ProxyServer server = DenizenVelocity.instance.server;
        server.getPlayer(uuid).ifPresent(target -> server.getCommandManager().executeAsync(target, command));
    }

    private static String readString(DenizenConnection connection, ByteBuf buf, String packet, String field) {
        if (buf.readableBytes() < 4) {
            connection.fail("Invalid " + packet + " packet " + field + " length bytes (needed 4)");
            return null;
        }
        int length = buf.readInt();
        if (length < 0 || buf.readableBytes() < length) {
            connection.fail("Invalid " + packet + " packet " + field + " (bytes requested: " + length + ", bytes available: " + buf.readableBytes() + ")");
            return null;
        }
        return buf.readCharSequence(length, StandardCharsets.UTF_8).toString();
    }

    record PingResult(int maxPlayers, String version, String motd, List<ServerPing.SamplePlayer> samplePlayers) {

        ServerPing applyTo(ServerPing original) {
            ServerPing.Builder builder = original.asBuilder().maximumPlayers(maxPlayers);
            LegacyComponentSerializer legacy = LegacyComponentSerializer.legacySection();
            if (!motd.equals(legacy.serialize(original.getDescriptionComponent()))) {
                builder.description(legacy.deserialize(motd));
            }
            if (samplePlayers != null) {
                builder.clearSamplePlayers().samplePlayers(samplePlayers);
            }
            return builder.version(new ServerPing.Version(original.getVersion().getProtocol(), version)).build();
        }
    }
}
