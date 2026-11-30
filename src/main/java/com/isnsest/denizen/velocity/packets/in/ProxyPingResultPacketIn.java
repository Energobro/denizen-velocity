package com.isnsest.denizen.velocity.packets.in;

import com.isnsest.denizen.velocity.DenizenConnection;
import com.isnsest.denizen.velocity.PacketIn;
import com.velocitypowered.api.proxy.server.ServerPing;
import io.netty.buffer.ByteBuf;
import net.kyori.adventure.text.serializer.legacy.LegacyComponentSerializer;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

public class ProxyPingResultPacketIn extends PacketIn {

    @Override
    public String getName() {
        return "ProxyPingResult";
    }

    @Override
    public void process(DenizenConnection connection, ByteBuf data) {
        if (data.readableBytes() < 8 + 4 + 4 + 4) {
            return;
        }

        long id = data.readLong();
        int maxPlayers = data.readInt();
        String version = readString(connection, data, "version");
        String motd = readString(connection, data, "motd");

        if (version == null || motd == null) {
            return;
        }

        if (data.readableBytes() < 4) {
            connection.fail("Invalid ProxyPingResultPacket (no playerListCount)");
            return;
        }
        int playerListCount = data.readInt();
        if (playerListCount < -1 || playerListCount > 5000) {
            connection.fail("Invalid ProxyPingResultPacket (playerListCount requested: " + playerListCount + ")");
            return;
        }

        List<ServerPing.SamplePlayer> playerInfo = playerListCount == -1 ? null : new ArrayList<>(playerListCount);
        if (playerInfo != null) {
            for (int i = 0; i < playerListCount; i++) {
                String name = readString(connection, data, "name");
                if (name == null) return;
                if (data.readableBytes() < 16) {
                    connection.fail("Invalid ProxyPingResultPacket (player uuid)");
                    return;
                }

                long idMost = data.readLong();
                long idLeast = data.readLong();
                UUID uuid = new UUID(idMost, idLeast);

                playerInfo.add(new ServerPing.SamplePlayer(name, uuid));
            }
        }

        CompletableFuture<Result> future = connection.proxyPingWaiters.remove(id);
        if (future != null) {
            future.complete(new Result(maxPlayers, version, motd, playerInfo));
        }
    }

    public record Result(int maxPlayers, String version, String motd, List<ServerPing.SamplePlayer> samplePlayers) {

        public ServerPing applyTo(ServerPing original) {
            ServerPing.Builder builder = original.asBuilder();
            builder.maximumPlayers(maxPlayers);
            LegacyComponentSerializer legacy = LegacyComponentSerializer.legacySection();
            if (!motd.equals(legacy.serialize(original.getDescriptionComponent()))) {
                builder.description(legacy.deserialize(motd));
            }
            if (samplePlayers != null) {
                builder.clearSamplePlayers();
                builder.samplePlayers(samplePlayers);
            }
            builder.version(new ServerPing.Version(original.getVersion().getProtocol(), version));
            return builder.build();
        }
    }
}