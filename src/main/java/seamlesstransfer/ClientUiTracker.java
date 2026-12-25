package seamlesstransfer;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufUtil;
import io.netty.buffer.Unpooled;
import net.raphimc.netminecraft.constants.MCPackets;
import net.raphimc.netminecraft.constants.MCVersion;
import net.raphimc.netminecraft.packet.PacketTypes;
import net.raphimc.netminecraft.packet.UnknownPacket;
import net.raphimc.viaproxy.util.logging.Logger;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.function.Consumer;

/**
 * Tracks the tab list entries and boss bars of a client older than 1.20.2. These survive a world change, so they have to be removed by hand.
 */
public class ClientUiTracker {

    private static final String EMPTY_COMPONENT = "{\"text\":\"\"}";

    private final Set<String> legacyTabEntries = new LinkedHashSet<>(); // 1.7
    private final Set<UUID> tabEntries = new LinkedHashSet<>();
    private final Set<UUID> bossBars = new LinkedHashSet<>();

    public void handle(final UnknownPacket packet, final int version) {
        try {
            final int id = packet.packetId;
            if (id == MCPackets.S2C_PLAYER_INFO.getId(version)) {
                if (version >= MCVersion.v1_8) {
                    this.handlePlayerInfo(Unpooled.wrappedBuffer(packet.data), version);
                } else {
                    final ByteBuf in = Unpooled.wrappedBuffer(packet.data);
                    final String name = PacketTypes.readString(in, Short.MAX_VALUE);
                    update(this.legacyTabEntries, name, in.readBoolean());
                }
            } else if (id == MCPackets.S2C_PLAYER_INFO_UPDATE.getId(version)) {
                this.handlePlayerInfoUpdate(Unpooled.wrappedBuffer(packet.data));
            } else if (id == MCPackets.S2C_PLAYER_INFO_REMOVE.getId(version)) {
                final ByteBuf in = Unpooled.wrappedBuffer(packet.data);
                final int count = PacketTypes.readVarInt(in);
                for (int i = 0; i < count; i++) {
                    this.tabEntries.remove(PacketTypes.readUuid(in));
                }
            } else if (id == MCPackets.S2C_BOSS_EVENT.getId(version)) {
                final ByteBuf in = Unpooled.wrappedBuffer(packet.data);
                final UUID uuid = PacketTypes.readUuid(in);
                final int action = PacketTypes.readVarInt(in);
                if (action == 0 || action == 1) {
                    update(this.bossBars, uuid, action == 0);
                }
            }
        } catch (Throwable e) { // Only cosmetic, not worth losing the connection
            Logger.LOGGER.warn("Failed to track tab list or boss bar packet", e);
        }
    }

    private void handlePlayerInfo(final ByteBuf in, final int version) {
        final int action = PacketTypes.readVarInt(in);
        if (action != 0 && action != 4) return;

        final int count = PacketTypes.readVarInt(in);
        for (int i = 0; i < count; i++) {
            final UUID uuid = PacketTypes.readUuid(in);
            update(this.tabEntries, uuid, action == 0);
            if (action == 0) {
                skipProfile(in);
                PacketTypes.readVarInt(in); // game mode
                PacketTypes.readVarInt(in); // ping
                if (in.readBoolean()) {
                    skipString(in); // display name
                }
                if (version >= MCVersion.v1_19 && in.readBoolean()) {
                    skipProfileKey(in);
                }
            }
        }
    }

    private void handlePlayerInfoUpdate(final ByteBuf in) {
        final byte actions = in.readByte();
        if ((actions & 1) == 0) return; // No players added

        final int count = PacketTypes.readVarInt(in);
        for (int i = 0; i < count; i++) {
            this.tabEntries.add(PacketTypes.readUuid(in));
            skipProfile(in);
            if ((actions & 2) != 0 && in.readBoolean()) {
                in.skipBytes(16); // chat session id
                skipProfileKey(in);
            }
            if ((actions & 4) != 0) {
                PacketTypes.readVarInt(in); // game mode
            }
            if ((actions & 8) != 0) {
                in.skipBytes(1); // listed
            }
            if ((actions & 16) != 0) {
                PacketTypes.readVarInt(in); // ping
            }
            if ((actions & 32) != 0 && in.readBoolean()) {
                skipString(in); // display name
            }
        }
    }

    /**
     * Creates the packets which remove everything the old server displayed and forgets about it.
     */
    public List<UnknownPacket> createResetPackets(final int version) {
        final List<UnknownPacket> packets = new ArrayList<>();
        for (String name : this.legacyTabEntries) {
            add(packets, MCPackets.S2C_PLAYER_INFO, version, out -> {
                PacketTypes.writeString(out, name);
                out.writeBoolean(false); // online
                out.writeShort(0); // ping
            });
        }
        if (!this.tabEntries.isEmpty()) {
            final boolean separatePacket = version >= MCVersion.v1_19_3;
            add(packets, separatePacket ? MCPackets.S2C_PLAYER_INFO_REMOVE : MCPackets.S2C_PLAYER_INFO, version, out -> {
                if (!separatePacket) {
                    PacketTypes.writeVarInt(out, 4); // remove players
                }
                PacketTypes.writeVarInt(out, this.tabEntries.size());
                for (UUID uuid : this.tabEntries) {
                    PacketTypes.writeUuid(out, uuid);
                }
            });
        }
        for (UUID uuid : this.bossBars) {
            add(packets, MCPackets.S2C_BOSS_EVENT, version, out -> {
                PacketTypes.writeUuid(out, uuid);
                PacketTypes.writeVarInt(out, 1); // remove
            });
        }
        add(packets, MCPackets.S2C_TAB_LIST, version, out -> {
            PacketTypes.writeString(out, EMPTY_COMPONENT); // header
            PacketTypes.writeString(out, EMPTY_COMPONENT); // footer
        });
        add(packets, MCPackets.S2C_TITLE, version, out -> PacketTypes.writeVarInt(out, version >= MCVersion.v1_11 ? 5 : 4)); // reset
        add(packets, MCPackets.S2C_CLEAR_TITLES, version, out -> out.writeBoolean(true)); // reset

        this.legacyTabEntries.clear();
        this.tabEntries.clear();
        this.bossBars.clear();
        return packets;
    }

    private static void add(final List<UnknownPacket> packets, final MCPackets type, final int version, final Consumer<ByteBuf> writer) {
        final int id = type.getId(version);
        if (id == -1) return; // Doesn't exist in this version

        final ByteBuf out = Unpooled.buffer();
        writer.accept(out);
        packets.add(new UnknownPacket(id, ByteBufUtil.getBytes(out)));
    }

    private static <T> void update(final Set<T> set, final T value, final boolean present) {
        if (present) {
            set.add(value);
        } else {
            set.remove(value);
        }
    }

    private static void skipProfile(final ByteBuf in) {
        skipString(in); // name
        final int propertyCount = PacketTypes.readVarInt(in);
        for (int i = 0; i < propertyCount; i++) {
            skipString(in); // name
            skipString(in); // value
            if (in.readBoolean()) {
                skipString(in); // signature
            }
        }
    }

    private static void skipProfileKey(final ByteBuf in) {
        in.skipBytes(8); // expiration time
        in.skipBytes(PacketTypes.readVarInt(in)); // key
        in.skipBytes(PacketTypes.readVarInt(in)); // signature
    }

    private static void skipString(final ByteBuf in) {
        in.skipBytes(PacketTypes.readVarInt(in));
    }

}
