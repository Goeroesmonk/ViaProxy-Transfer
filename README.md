# ViaProxySeamlessTransfer

A [ViaProxy](https://github.com/ViaVersion/ViaProxy) plugin which lets clients older than 1.20.5 follow transfer packets.
Without it, ViaProxy kicks these clients and asks them to reconnect. With it, ViaProxy connects to the new server itself and the client only sees a world change.

Clients from 1.20.5 onwards support transfers themselves. ViaProxy already handles them with its `rewrite-transfer-packets` option, so the plugin leaves them alone.

## Installation

Put the jar into the `plugins` folder of ViaProxy 3.4.8 or newer and restart ViaProxy. There is nothing to configure.

If the servers don't all run the same version, set ViaProxy's server version to `Auto Detect (1.7+ servers)`. A fixed version is also used for the server the player is transferred to.

## Building

Run `gradle build` with JDK 17 or newer. The jar ends up in `build/libs`.

## License

GPL-3.0, see [LICENSE](LICENSE). If you distribute this plugin or a modified version of it, you have to share the source code under the same license.
