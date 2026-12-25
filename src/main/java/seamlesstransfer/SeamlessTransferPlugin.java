package seamlesstransfer;

import com.viaversion.viabackwards.protocol.v1_20_5to1_20_3.provider.TransferProvider;
import com.viaversion.viaversion.api.Via;
import net.lenni0451.lambdaevents.EventHandler;
import net.raphimc.viaproxy.ViaProxy;
import net.raphimc.viaproxy.plugins.ViaProxyPlugin;
import net.raphimc.viaproxy.plugins.events.Client2ProxyChannelInitializeEvent;
import net.raphimc.viaproxy.plugins.events.ClientLoggedInEvent;
import net.raphimc.viaproxy.plugins.events.PreConnectEvent;
import net.raphimc.viaproxy.plugins.events.ShouldVerifyOnlineModeEvent;
import net.raphimc.viaproxy.plugins.events.ViaLoadingEvent;
import net.raphimc.viaproxy.plugins.events.types.ITyped;

/**
 * Moves clients older than 1.20.5 to the target of a transfer packet without disconnecting them from ViaProxy.
 * Newer clients understand transfer packets and are already sent back to ViaProxy by its rewrite-transfer-packets option.
 */
public class SeamlessTransferPlugin extends ViaProxyPlugin {

    private static final int EARLY = 100;

    @Override
    public void onEnable() {
        ViaProxy.EVENT_MANAGER.register(this);
    }

    @EventHandler
    public void onViaLoading(final ViaLoadingEvent event) {
        final TransferProvider kickingProvider = Via.getManager().getProviders().get(TransferProvider.class);
        Via.getManager().getProviders().use(TransferProvider.class, new SeamlessTransferProvider(kickingProvider));
    }

    @EventHandler
    public void onClientChannelInitialize(final Client2ProxyChannelInitializeEvent event) {
        if (event.getType() == ITyped.Type.POST && !event.isLegacyPassthrough()) {
            TransferSession.install(event.getChannel());
        }
    }

    // The handlers below run early, so that other plugins see (and can still change) the transferred connection

    @EventHandler(priority = EARLY)
    public void onPreConnect(final PreConnectEvent event) {
        final TransferSession session = TransferSession.get(event.getClientChannel());
        if (session != null && session.isLoggingIn()) {
            event.setServerAddress(session.getTarget());
        }
    }

    @EventHandler(priority = EARLY)
    public void onShouldVerifyOnlineMode(final ShouldVerifyOnlineModeEvent event) {
        final TransferSession session = TransferSession.get(event.getProxyConnection().getC2P());
        if (session != null && session.isLoggingIn()) {
            event.setCancelled(true); // Already verified when the client connected to ViaProxy
        }
    }

    @EventHandler(priority = EARLY)
    public void onClientLoggedIn(final ClientLoggedInEvent event) {
        final TransferSession session = TransferSession.get(event.getProxyConnection().getC2P());
        if (session != null) {
            session.onClientLoggedIn(event.getProxyConnection());
        }
    }

}
