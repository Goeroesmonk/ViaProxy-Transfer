package seamlesstransfer;

import com.viaversion.viaversion.api.type.Types;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufUtil;
import io.netty.buffer.Unpooled;
import net.raphimc.netminecraft.constants.MCPackets;
import net.raphimc.netminecraft.constants.MCVersion;
import net.raphimc.netminecraft.packet.PacketTypes;
import net.raphimc.netminecraft.packet.UnknownPacket;

/**
 * The packets which move a client older than 1.20.2 from one server to another while it is in the PLAY state.
 * The join game packet creates the new world and the respawn packet creates a new player inside it.
 */
public record WorldSwitch(UnknownPacket joinGame, UnknownPacket respawn) {

    public static WorldSwitch create(final byte[] joinGameData, final int version) {
        final byte[] joinGame = joinGameData.clone();
        final ByteBuf in = Unpooled.wrappedBuffer(joinGame);
        final ByteBuf respawn = Unpooled.buffer();
        if (version >= MCVersion.v1_16) {
            createModernRespawn(in, respawn, version);
        } else {
            createLegacyRespawn(in, respawn, version);
        }
        return new WorldSwitch(new UnknownPacket(MCPackets.S2C_LOGIN.getId(version), joinGame), new UnknownPacket(MCPackets.S2C_RESPAWN.getId(version), ByteBufUtil.getBytes(respawn)));
    }

    /**
     * Also changes the dimension in the join game packet, because these clients ignore a respawn into the dimension they are already in.
     */
    private static void createLegacyRespawn(final ByteBuf in, final ByteBuf respawn, final int version) {
        in.skipBytes(4); // entity id
        final short gameMode = in.readUnsignedByte();
        final int dimension;
        if (version >= MCVersion.v1_9_1) {
            dimension = in.readInt();
            in.setInt(in.readerIndex() - 4, otherDimension(dimension));
        } else {
            dimension = in.readByte();
            in.setByte(in.readerIndex() - 1, otherDimension(dimension));
        }

        respawn.writeInt(dimension);
        if (version >= MCVersion.v1_15) {
            respawn.writeLong(in.readLong()); // hashed seed
        }
        if (version < MCVersion.v1_14) {
            respawn.writeByte(in.readByte()); // difficulty
        }
        respawn.writeByte(gameMode & 7); // without the hardcore flag
        in.skipBytes(1); // max players
        PacketTypes.writeString(respawn, PacketTypes.readString(in, Short.MAX_VALUE)); // level type
    }

    private static int otherDimension(final int dimension) {
        return dimension == 0 ? -1 : 0;
    }

    private static void createModernRespawn(final ByteBuf in, final ByteBuf respawn, final int version) {
        in.skipBytes(4); // entity id
        if (version >= MCVersion.v1_16_2) {
            in.skipBytes(1); // hardcore
        }
        final byte gameMode = in.readByte();
        final byte previousGameMode = in.readByte();
        final int worldCount = PacketTypes.readVarInt(in);
        for (int i = 0; i < worldCount; i++) {
            PacketTypes.readString(in, Short.MAX_VALUE);
        }
        Types.NAMED_COMPOUND_TAG.read(in); // registries

        final int worldStart = in.readerIndex();
        if (version >= MCVersion.v1_16_2 && version < MCVersion.v1_19) {
            Types.NAMED_COMPOUND_TAG.read(in); // dimension type
        } else {
            PacketTypes.readString(in, Short.MAX_VALUE); // dimension type key
        }
        PacketTypes.readString(in, Short.MAX_VALUE); // world name
        in.skipBytes(8); // hashed seed
        respawn.writeBytes(in, worldStart, in.readerIndex() - worldStart);

        if (version >= MCVersion.v1_16_2) {
            PacketTypes.readVarInt(in); // max players
        } else {
            in.skipBytes(1); // max players
        }
        PacketTypes.readVarInt(in); // view distance
        if (version >= MCVersion.v1_18) {
            PacketTypes.readVarInt(in); // simulation distance
        }
        in.skipBytes(2); // reduced debug info, show death screen

        respawn.writeByte(gameMode);
        respawn.writeByte(previousGameMode);
        respawn.writeBytes(in, 2); // debug world, flat world
        respawn.writeByte(0); // don't keep any data of the old player
        respawn.writeBytes(in); // 1.19+: last death location, 1.20+: portal cooldown
    }

}
