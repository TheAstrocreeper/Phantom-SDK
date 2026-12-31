# Phantom Doorways

Discovery and signaling adapters for Phantom SDK, including the browser entry point, Nostr and WebSocket discovery, experimental local connections and membership pairing helpers.

```sh
npm install @theastrocreeper/phantom-doorways
```

Import the browser entry with a bundler:

```js
import { createBrowserPhantom } from '@theastrocreeper/phantom-doorways/browser';
const phantom = createBrowserPhantom();
```

The default browser entry uses Nostr relay discovery. Applications may provide alternative doorways and configure their own WebRTC connections. This package does not host a relay, local socket listener or TURN service.

## Public entry points

| Subpath | Purpose |
| --- | --- |
| `.` | Doorway creation, validation and adaptation |
| `/browser` | Browser SDK entry and reusable identity creation |
| `/local` | Experimental local connection and pairing helpers |
| `/pairing`, `/pairing-channel` | Membership pairing |
| `/membership-store` | Browser membership storage |
| `/browser-pake-glue` | Optional build helper for injected SPAKE2 WASM pairing |

The optional PIN pairing APIs require an application-supplied SPAKE2 provider; this package does not bundle a WASM implementation.

Version 0.0.1 is experimental. See [SDK documentation](https://github.com/TheAstrocreeper/Phantom-SDK) and [local connection contracts and limits](https://github.com/TheAstrocreeper/Phantom-SDK/blob/main/docs/local-connections.md).

## License

PolyForm Noncommercial 1.0.0. See the included LICENSE, NOTICE and COMMERCIAL.md for the full terms, required notices and commercial licensing information. Third-party dependencies retain their own licenses.
