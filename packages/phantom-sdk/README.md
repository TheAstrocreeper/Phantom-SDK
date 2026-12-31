# Phantom SDK

**Resilient peer-to-peer networking for browser applications.**

Phantom provides a transport-agnostic WebRTC networking engine with pluggable discovery, peer messaging, membership and verified file distribution. Applications retain control of their interface, permissions, storage and synchronization.

Version 0.0.1 is experimental; the API is still evolving.

## Installation

```sh
npm install @theastrocreeper/phantom-sdk
```

Use Node.js 22 or later for development, a browser bundler and a WebRTC-capable browser. The default discovery adapter uses Nostr relays; applications can configure their own doorways.

## Create and join a network

In the first browser:

```js
import { createBrowserPhantom } from '@theastrocreeper/phantom-sdk';

const phantom = createBrowserPhantom();
const network = await phantom.create({ name: 'Alice' });

// Share this invite through your application's chosen channel.
const invite = network.invite;
```

In a separate browser, using the received invite:

```js
import { createBrowserPhantom } from '@theastrocreeper/phantom-sdk';

const phantom = createBrowserPhantom();
const network = await phantom.join(invite, { name: 'Bob' });

// Close the session when it is no longer needed.
network.close();
```

Private messaging connections are manual by default. The SDK does not provide a UI, application message delivery guarantees, persistent application history, hosting or a TURN service. Connectivity and capacity depend on the runtime, devices, network and application configuration.

## Explore

- [Full SDK documentation](https://github.com/TheAstrocreeper/Phantom-SDK#readme)
- [Local file transfer quickstart](https://github.com/TheAstrocreeper/Phantom-SDK/tree/main/demos/local-file-transfer) — deterministic two-peer transfer example using an in-memory transport.
- [Shared canvas demo](https://github.com/TheAstrocreeper/Phantom-SDK/tree/main/demos/shared-canvas) — browser application.
- [Device validation and limits](https://github.com/TheAstrocreeper/Phantom-SDK/blob/main/docs/device-validation.md)

Advanced integrations can import `@theastrocreeper/phantom-core` for the engine or `@theastrocreeper/phantom-doorways` for adapters. The unified SDK also exports `createBrowserPhantom` and `createBrowserIdentity` via `@theastrocreeper/phantom-sdk/browser`.

## License

PolyForm Noncommercial 1.0.0. See the included LICENSE, NOTICE and COMMERCIAL.md for the full terms, required notices and commercial licensing information. Third-party dependencies retain their own licenses.
