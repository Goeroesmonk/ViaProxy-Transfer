package seamlesstransfer;

import com.viaversion.viabackwards.protocol.v1_20_5to1_20_3.provider.TransferProvider;
import com.viaversion.viabackwards.protocol.v1_20_5to1_20_3.storage.CookieStorage;
import com.viaversion.viaversion.api.connection.UserConnection;
import net.raphimc.netminecraft.util.MinecraftServerAddress;
import net.raphimc.viaproxy.proxy.session.ProxyConnection;
import net.raphimc.viaproxy.util.logging.Logger;

import java.net.InetSocketAddress;
import java.util.HashMap;
import java.util.Map;

/**
 * Called by ViaBackwards when the server sends a transfer packet to a client which doesn't support it.
 */
public class SeamlessTransferProvider implements TransferProvider {

    private final TransferProvider fallback;

    public SeamlessTransferProvider(final TransferProvider fallback) {
        this.fallback = fallback;
    }

    @Override
    public void connectToServer(final UserConnection user, final String host, final int port) {
        final ProxyConnection proxyConnection = ProxyConnection.fromUserConnection(user);
        final TransferSession session = TransferSession.get(proxyConnection.getC2P());
        if (session == null || !session.canTransfer()) {
            this.fallback.connectToServer(user, host, port);
            return;
        }

        final InetSocketAddress target = MinecraftServerAddress.ofResolved(host, port);
        final Map<String, byte[]> cookies = new HashMap<>();
        if (user.has(CookieStorage.class)) {
            cookies.putAll(user.get(CookieStorage.class).cookies());
        }
        Logger.u_info("transfer", proxyConnection, "Transferring to " + target.getHostString() + ":" + target.getPort());
        session.transfer(proxyConnection, target, cookies);
    }

}
