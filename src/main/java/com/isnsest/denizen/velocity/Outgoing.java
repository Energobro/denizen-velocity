package com.isnsest.denizen.velocity;

import io.netty.buffer.ByteBuf;

import java.nio.charset.StandardCharsets;
import java.util.UUID;

sealed interface Outgoing {

    int id();

    void write(ByteBuf buf);

    record KeepAlive() implements Outgoing {
        public int id() { return 1; }
        public void write(ByteBuf buf) { }
    }

    record YourInfo(String name) implements Outgoing {
        public int id() { return 50; }
        public void write(ByteBuf buf) { writeString(buf, name); }
    }

    record AddServer(String name) implements Outgoing {
        public int id() { return 51; }
        public void write(ByteBuf buf) { writeString(buf, name); }
    }

    record RemoveServer(String name) implements Outgoing {
        public int id() { return 52; }
        public void write(ByteBuf buf) { writeString(buf, name); }
    }

    record PlayerJoin(UUID uuid, String name, String ip, String host) implements Outgoing {
        public int id() { return 53; }
        public void write(ByteBuf buf) {
            writeUuid(buf, uuid);
            writeString(buf, name);
            writeString(buf, ip);
            writeString(buf, host);
        }
    }

    record PlayerQuit(UUID uuid, String name, String ip) implements Outgoing {
        public int id() { return 54; }
        public void write(ByteBuf buf) {
            writeUuid(buf, uuid);
            writeString(buf, name);
            writeString(buf, ip);
        }
    }

    record PlayerSwitchServer(UUID uuid, String name, String newServer) implements Outgoing {
        public int id() { return 55; }
        public void write(ByteBuf buf) {
            writeUuid(buf, uuid);
            writeString(buf, name);
            writeString(buf, newServer);
        }
    }

    record ProxyPing(long requestId, String address, int currentPlayers, int maxPlayers, String motd, int protocol, String version) implements Outgoing {
        public int id() { return 56; }
        public void write(ByteBuf buf) {
            buf.writeLong(requestId);
            writeString(buf, address);
            buf.writeInt(currentPlayers);
            buf.writeInt(maxPlayers);
            writeString(buf, motd);
            buf.writeInt(protocol);
            writeString(buf, version);
        }
    }

    record Redirected(int id, byte[] data) implements Outgoing {
        public void write(ByteBuf buf) { buf.writeBytes(data); }
    }

    private static void writeUuid(ByteBuf buf, UUID uuid) {
        buf.writeLong(uuid.getMostSignificantBits());
        buf.writeLong(uuid.getLeastSignificantBits());
    }

    private static void writeString(ByteBuf buf, String text) {
        byte[] bytes = (text == null ? "" : text).getBytes(StandardCharsets.UTF_8);
        buf.writeInt(bytes.length);
        buf.writeBytes(bytes);
    }
}
