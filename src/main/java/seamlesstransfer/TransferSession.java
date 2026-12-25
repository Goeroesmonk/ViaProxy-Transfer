package seamlesstransfer;

import com.mojang.authlib.GameProfile;
import com.viaversion.viabackwards.protocol.v1_20_5to1_20_3.storage.CookieStorage;
import com.viaversion.viaversion.api.connection.UserConnection;
import io.netty.buffer.ByteBuf;
import io.netty.channel.Channel;
import io.netty.channel.ChannelDuplexHandler;
import io.netty.channel.ChannelFutureListener;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.ChannelPromise;
import io.netty.util.AttributeKey;
import io.netty.util.ReferenceCountUtil;
import net.raphimc.netminecraft.constants.ConnectionState;
import net.raphimc.netminecraft.constants.IntendedState;
import net.raphimc.netminecraft.constants.MCPackets;
import net.raphimc.netminecraft.constants.MCPipeline;
import net.raphimc.netminecraft.constants.MCVersion;
import net.raphimc.netminecraft.packet.Packet;
import net.raphimc.netminecraft.packet.PacketTypes;
import net.raphimc.netminecraft.packet.UnknownPacket;
import net.raphimc.netminecraft.packet.impl.common.C2SCustomPayloadPacket;
import net.raphimc.netminecraft.packet.impl.configuration.C2SConfigCustomPayloadPacket;
import net.raphimc.netminecraft.packet.impl.configuration.S2CConfigDisconnectPacket;
import net.raphimc.netminecraft.packet.impl.configuration.S2CConfigKeepAlivePacket;
import net.raphimc.netminecraft.packet.impl.handshaking.C2SHandshakingClientIntentionPacket;
import net.raphimc.netminecraft.packet.impl.login.C2SLoginAcknowledgedPacket;
import net.raphimc.netminecraft.packet.impl.login.C2SLoginCustomQueryAnswerPacket;
import net.raphimc.netminecraft.packet.impl.login.C2SLoginHelloPacket;
import net.raphimc.netminecraft.packet.impl.login.S2CLoginCustomQueryPacket;
import net.raphimc.netminecraft.packet.impl.login.S2CLoginDisconnectPacket;
import net.raphimc.netminecraft.packet.impl.login.S2CLoginGameProfilePacket;
import net.raphimc.netminecraft.packet.impl.play.S2CPlayDisconnectPacket;
import net.raphimc.netminecraft.packet.impl.play.S2CPlayKeepAlivePacket;
import net.raphimc.netminecraft.packet.impl.play.S2CPlayStartConfigurationPacket;
import net.raphimc.viaproxy.ViaProxy;
import net.raphimc.viaproxy.plugins.events.Client2ProxyHandlerCreationEvent;
import net.raphimc.viaproxy.proxy.client2proxy.Client2ProxyHandler;
import net.raphimc.viaproxy.proxy.session.ProxyConnection;

import java.net.InetSocketAddress;
import java.time.Instant;
import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

/**
 * Keeps one client connected to ViaProxy while the server behind it changes.
 * <p>
 * ViaProxy is made to believe that the client reconnected: A fresh {@link Client2ProxyHandler} receives a handshake and login
 * which are generated here. Everything ViaProxy does for a normal connection (protocol detection, accounts, packet handlers, plugin
 * events, ...) therefore also applies to the new server. The real client only gets to see the packets which make it switch worlds.
 * <p>
 * Unless noted otherwise, everything in here runs on the event loop of the client channel.
 */
public class TransferSession {

    private static final AttributeKey<TransferSession> ATTRIBUTE_KEY = AttributeKey.valueOf("seamless-transfer-session");
    private static final String GATE_NAME = "seamless-transfer-gate";
    private static final String SWITCHER_NAME = "seamless-transfer-switcher";

    private enum Phase {
        /**
         * Not transferring. All packets pass through.
         */
        CONNECTED,
        /**
         * Waiting until the client is in the CONFIGURATION state and done with the old server (1.20.2+ clients).
         */
        AWAIT_CONFIGURATION,
        /**
         * Logging in to the new server on behalf of the client.
         */
        LOGIN,
        /**
         * Logged in. Waiting for the new server to send the join game packet (clients older than 1.20.2).
         */
        AWAIT_JOIN_GAME,
        /**
         * Waiting until the client has processed all packets of the old server (clients older than 1.20.2).
         */
        AWAIT_BARRIER,
        /**
         * The transfer failed and the client has been told so. Nothing passes through anymore.
         */
        FAILED
    }

    private final Channel channel;
    private final ClientUiTracker uiTracker = new ClientUiTracker();
    private ChannelHandlerContext gate;
    private ChannelHandlerContext switcher;

    // Recorded from the client, needed to log in again
    private volatile int protocolVersion = -1;
    private String handshakeAddress;
    private int handshakePort;
    private C2SLoginHelloPacket loginHello;
    private GameProfile loginProfile;
    private byte[] clientInformation;
    private C2SConfigCustomPayloadPacket brand;
    private boolean inWorld;

    private volatile Phase phase = Phase.CONNECTED;
    private volatile InetSocketAddress target;
    private Map<String, byte[]> cookies;
    private ConnectionState clientState;
    private long barrierId;

    private TransferSession(final Channel channel) {
        this.channel = channel;
    }

    public static void install(final Channel channel) {
        final TransferSession session = new TransferSession(channel);
        // The gate has to be in front of the flow control handler, so that generated packets are held back while ViaProxy is connecting
        channel.pipeline().addBefore("via-" + MCPipeline.FLOW_CONTROL_HANDLER_NAME, GATE_NAME, session.new Gate());
        channel.pipeline().addBefore(MCPipeline.HANDLER_HANDLER_NAME, SWITCHER_NAME, session.new Switcher());
        channel.attr(ATTRIBUTE_KEY).set(session);
    }

    public static TransferSession get(final Channel channel) {
        return channel.attr(ATTRIBUTE_KEY).get();
    }

    public boolean canTransfer() {
        return this.protocolVersion != -1 && this.protocolVersion < MCVersion.v1_20_5;
    }

    public boolean isLoggingIn() {
        return this.phase == Phase.LOGIN;
    }

    public InetSocketAddress getTarget() {
        return this.target;
    }

    public void onClientLoggedIn(final ProxyConnection proxyConnection) {
        if (this.isLoggingIn()) {
            proxyConnection.setGameProfile(this.loginProfile);
        } else {
            this.loginProfile = proxyConnection.getGameProfile();
        }
    }

    /**
     * Called on the event loop of the server channel.
     */
    public void transfer(final ProxyConnection oldConnection, final InetSocketAddress target, final Map<String, byte[]> cookies) {
        // ViaProxy would close the client channel as soon as the server channel is closed
        oldConnection.getChannel().pipeline().replace(MCPipeline.HANDLER_HANDLER_NAME, MCPipeline.HANDLER_HANDLER_NAME, new DiscardHandler());
        // Has to happen before connecting, because the new server could be behind the same proxy and reject duplicate logins
        oldConnection.getChannel().close().addListener(f -> this.channel.eventLoop().execute(() -> this.start(target, cookies)));
    }

    private void start(final InetSocketAddress target, final Map<String, byte[]> cookies) {
        if (!this.channel.isActive()) return;

        this.target = target;
        this.cookies = cookies;
        this.clientState = this.channel.attr(MCPipeline.PACKET_REGISTRY_ATTRIBUTE_KEY).get().getConnectionState();

        this.channel.pipeline().replace(MCPipeline.HANDLER_HANDLER_NAME, MCPipeline.HANDLER_HANDLER_NAME, ViaProxy.EVENT_MANAGER.call(new Client2ProxyHandlerCreationEvent(new Client2ProxyHandler(), false)).getHandler());
        this.switcher.fireChannelActive();

        if (this.protocolVersion < MCVersion.v1_20_2) {
            this.login();
        } else {
            this.phase = Phase.AWAIT_CONFIGURATION;
            if (this.clientState == ConnectionState.PLAY) {
                this.send(new S2CPlayStartConfigurationPacket());
            } else {
                this.send(new S2CConfigKeepAlivePacket(this.nextBarrierId()));
            }
        }
    }

    private void login() {
        this.phase = Phase.LOGIN;
        this.receive(new C2SHandshakingClientIntentionPacket(this.protocolVersion, this.handshakeAddress, this.handshakePort, IntendedState.TRANSFER));
        this.receive(copy(this.loginHello));
    }

    private void onLoggedIn() {
        if (this.protocolVersion < MCVersion.v1_20_2) {
            this.phase = Phase.AWAIT_JOIN_GAME;
            return;
        }

        this.channel.eventLoop().execute(() -> {
            this.receive(new C2SLoginAcknowledgedPacket());
            // The client only sends these after a real login
            if (this.brand != null) {
                this.receive(new C2SConfigCustomPayloadPacket(this.brand.channel, this.brand.data));
            }
            if (this.clientInformation != null) {
                this.receive(new UnknownPacket(MCPackets.C2S_CONFIG_CLIENT_INFORMATION.getId(this.protocolVersion), this.clientInformation));
            }
            this.phase = Phase.CONNECTED;
        });
    }

    private void onJoinGame(final ChannelHandlerContext ctx, final UnknownPacket joinGame, final ChannelPromise promise) {
        if (this.phase != Phase.AWAIT_JOIN_GAME || !this.inWorld) {
            this.inWorld = true;
            this.phase = Phase.CONNECTED;
            ctx.write(joinGame, promise);
            return;
        }

        final WorldSwitch worldSwitch = WorldSwitch.create(joinGame.data, this.protocolVersion);
        for (Packet packet : this.uiTracker.createResetPackets(this.protocolVersion)) {
            this.write(ctx, packet);
        }
        // Everything the client sends before answering this was meant for the old server
        this.write(ctx, new S2CPlayKeepAlivePacket(this.nextBarrierId()));
        this.write(ctx, worldSwitch.joinGame());
        ctx.write(worldSwitch.respawn(), promise);
        this.phase = Phase.AWAIT_BARRIER;
    }

    /**
     * Passes a packet to ViaProxy as if the client had sent it.
     */
    private void receive(final Packet packet) {
        this.gate.fireChannelRead(packet);
    }

    private void send(final Packet packet) {
        this.switcher.writeAndFlush(packet).addListener(ChannelFutureListener.FIRE_EXCEPTION_ON_FAILURE);
    }

    private void write(final ChannelHandlerContext ctx, final Packet packet) {
        ctx.write(packet).addListener(ChannelFutureListener.FIRE_EXCEPTION_ON_FAILURE);
    }

    private long nextBarrierId() {
        return this.barrierId = ThreadLocalRandom.current().nextInt(1, Integer.MAX_VALUE);
    }

    private static C2SLoginHelloPacket copy(final C2SLoginHelloPacket packet) {
        if (packet.expiresAt != null && packet.expiresAt.isBefore(Instant.now())) { // ViaProxy rejects expired keys
            return new C2SLoginHelloPacket(packet.name, null, null, null, packet.uuid);
        }
        return new C2SLoginHelloPacket(packet.name, packet.expiresAt, packet.key, packet.keySignature, packet.uuid);
    }

    /**
     * Drops everything the client sends during a transfer. Works with raw packets, because ViaProxy already changes the packet registry
     * of the client channel to that of the new connection, while the client is still in its old state.
     */
    private class Gate extends ChannelInboundHandlerAdapter {

        @Override
        public void handlerAdded(final ChannelHandlerContext ctx) {
            TransferSession.this.gate = ctx;
        }

        @Override
        public void channelRead(final ChannelHandlerContext ctx, final Object msg) {
            if (TransferSession.this.phase == Phase.CONNECTED || !(msg instanceof ByteBuf buf)) {
                ctx.fireChannelRead(msg);
                return;
            }

            try {
                this.handleDropped(buf);
            } finally {
                ReferenceCountUtil.release(msg);
            }
        }

        private void handleDropped(final ByteBuf buf) {
            if (!buf.isReadable()) return;

            final TransferSession session = TransferSession.this;
            final int packetId = PacketTypes.readVarInt(buf);
            if (session.phase == Phase.AWAIT_CONFIGURATION) {
                if (session.clientState == ConnectionState.PLAY) {
                    if (packetId == MCPackets.C2S_CONFIGURATION_ACKNOWLEDGED.getId(session.protocolVersion)) {
                        session.clientState = ConnectionState.CONFIGURATION;
                        session.login();
                    }
                } else if (packetId == MCPackets.C2S_CONFIG_KEEP_ALIVE.getId(session.protocolVersion) && this.isBarrier(buf)) {
                    session.login();
                }
            } else if (session.phase == Phase.AWAIT_BARRIER) {
                if (packetId == MCPackets.C2S_KEEP_ALIVE.getId(session.protocolVersion) && this.isBarrier(buf)) {
                    session.phase = Phase.CONNECTED;
                }
            }
        }

        private boolean isBarrier(final ByteBuf buf) {
            final S2CPlayKeepAlivePacket keepAlive = new S2CPlayKeepAlivePacket(); // Same format in both directions and states
            keepAlive.read(buf, TransferSession.this.protocolVersion);
            return keepAlive.id == TransferSession.this.barrierId;
        }

    }

    /**
     * Records what is needed to log in again and hides the login to the new server from the client.
     */
    private class Switcher extends ChannelDuplexHandler {

        @Override
        public void handlerAdded(final ChannelHandlerContext ctx) {
            TransferSession.this.switcher = ctx;
        }

        @Override
        public void channelRead(final ChannelHandlerContext ctx, final Object msg) {
            final TransferSession session = TransferSession.this;
            if (session.phase == Phase.FAILED) {
                ReferenceCountUtil.release(msg);
                return;
            } else if (session.phase == Phase.LOGIN) {
                if (msg instanceof C2SLoginHelloPacket) {
                    // ViaProxy has sent the handshake to the new server at this point, but the server can't have requested any cookies yet
                    final UserConnection user = ProxyConnection.fromChannel(session.channel).getUserConnection();
                    if (user.has(CookieStorage.class)) {
                        user.get(CookieStorage.class).cookies().putAll(session.cookies);
                    }
                }
            } else {
                this.record(msg);
            }
            ctx.fireChannelRead(msg);
        }

        private void record(final Object msg) {
            final TransferSession session = TransferSession.this;
            if (msg instanceof C2SHandshakingClientIntentionPacket handshake) {
                session.protocolVersion = handshake.protocolVersion;
                session.handshakeAddress = handshake.address;
                session.handshakePort = handshake.port;
            } else if (msg instanceof C2SLoginHelloPacket hello) {
                session.loginHello = new C2SLoginHelloPacket(hello.name, hello.expiresAt, hello.key, hello.keySignature, hello.uuid);
            } else if (msg instanceof C2SCustomPayloadPacket customPayload) {
                if (customPayload.channel.equals("minecraft:brand")) {
                    session.brand = new C2SConfigCustomPayloadPacket(customPayload.channel, customPayload.data);
                }
            } else if (msg instanceof UnknownPacket unknownPacket && session.protocolVersion >= MCVersion.v1_20_2) {
                final MCPackets type = switch (session.channel.attr(MCPipeline.PACKET_REGISTRY_ATTRIBUTE_KEY).get().getConnectionState()) {
                    case CONFIGURATION -> MCPackets.C2S_CONFIG_CLIENT_INFORMATION;
                    case PLAY -> MCPackets.C2S_CLIENT_INFORMATION;
                    default -> null;
                };
                if (type != null && unknownPacket.packetId == type.getId(session.protocolVersion)) {
                    session.clientInformation = unknownPacket.data;
                }
            }
        }

        @Override
        public void write(final ChannelHandlerContext ctx, final Object msg, final ChannelPromise promise) {
            final TransferSession session = TransferSession.this;
            if (session.phase == Phase.LOGIN && msg instanceof Packet packet) {
                this.writeDuringLogin(ctx, packet, promise);
            } else if (session.phase == Phase.FAILED) {
                ReferenceCountUtil.release(msg);
                promise.trySuccess();
            } else if (msg instanceof UnknownPacket packet && session.canTransfer() && session.protocolVersion < MCVersion.v1_20_2) {
                if (packet.packetId == MCPackets.S2C_LOGIN.getId(session.protocolVersion)) {
                    session.onJoinGame(ctx, packet, promise);
                } else {
                    session.uiTracker.handle(packet, session.protocolVersion);
                    ctx.write(msg, promise);
                }
            } else {
                ctx.write(msg, promise);
            }
        }

        private void writeDuringLogin(final ChannelHandlerContext ctx, final Packet packet, final ChannelPromise promise) {
            final TransferSession session = TransferSession.this;
            if (packet instanceof S2CLoginGameProfilePacket) {
                session.onLoggedIn();
                promise.trySuccess(); // Makes ViaProxy continue
            } else if (packet instanceof S2CLoginCustomQueryPacket query) {
                promise.trySuccess();
                session.channel.eventLoop().execute(() -> session.receive(new C2SLoginCustomQueryAnswerPacket(query.queryId, null)));
            } else if (packet instanceof S2CLoginDisconnectPacket disconnect) {
                // The client is not in the LOGIN state
                session.channel.attr(MCPipeline.PACKET_REGISTRY_ATTRIBUTE_KEY).get().setConnectionState(session.clientState);
                session.phase = Phase.FAILED;
                // ViaProxy closes the channel when the promise completes. The client keeps sending packets until it has read the reason, and
                // closing a socket with unread data resets the connection, which would make the client lose the reason.
                session.channel.config().setAutoRead(true);
                ctx.write(session.clientState == ConnectionState.PLAY ? new S2CPlayDisconnectPacket(disconnect.reason) : new S2CConfigDisconnectPacket(disconnect.reason))
                        .addListener(f -> session.channel.eventLoop().schedule(() -> promise.trySuccess(), 1, TimeUnit.SECONDS));
            } else {
                promise.tryFailure(new IllegalStateException("Unexpected " + packet.getClass().getSimpleName() + " during transfer"));
            }
        }

    }

    /**
     * Replaces ViaProxy's handler on the channel of the old server.
     */
    private static class DiscardHandler extends ChannelInboundHandlerAdapter {

        @Override
        public void channelRead(final ChannelHandlerContext ctx, final Object msg) {
            ReferenceCountUtil.release(msg);
        }

        @Override
        public void exceptionCaught(final ChannelHandlerContext ctx, final Throwable cause) {
        }

    }

}
