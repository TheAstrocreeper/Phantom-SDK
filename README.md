<div align="center">

# PHANTOM SDK

**Resilient peer-to-peer networking for browser applications.**

[![npm](https://img.shields.io/npm/v/@theastrocreeper/phantom-sdk?label=npm&style=flat-square)](https://www.npmjs.com/package/@theastrocreeper/phantom-sdk)
[![License](https://img.shields.io/badge/license-PolyForm%20Noncommercial-555555?style=flat-square)](LICENSE)
![Status](https://img.shields.io/badge/status-experimental-555555?style=flat-square)

[Get started](#getting-started) · [Built with Phantom](#built-with-phantom) · [Documentation](#documentation)

</div>

Phantom turns browsers into a peer-powered network, giving developers a foundation for applications that run on the strength of their users.

Build direct messaging, device-to-device file sharing, collaborative tools and multi-peer applications with a reusable WebRTC networking engine. Phantom handles peer discovery, connection lifecycle, membership and verified file distribution. Your application controls the interface, access policy, storage and application data.

**Phantom SDK 0.0.1 is now available on npm.** This is the initial experimental public release; its API is still evolving.

## Getting started

Use Node.js 22 or later for development, a browser bundler and a WebRTC-capable browser.

```sh
npm install @theastrocreeper/phantom-sdk
```

Create a network in one browser:

```js
import { createBrowserPhantom } from '@theastrocreeper/phantom-sdk';

const phantom = createBrowserPhantom();
const network = await phantom.create({ name: 'Alice' });

// Pass this invitation to another browser using your application's UI.
const invite = network.invite;
```

Join from a second browser using the received invitation:

```js
import { createBrowserPhantom } from '@theastrocreeper/phantom-sdk';

const phantom = createBrowserPhantom();
const network = await phantom.join(invite, { name: 'Bob' });

// When your application no longer needs the session:
// network.close();
```

Keep the sessions open while communicating. For a runnable, verified transfer example, follow the [local file transfer quickstart](demos/local-file-transfer/README.md).

The default browser entry uses Nostr relays for discovery and signaling. Custom doorways and WebRTC configurations are supported.

## What Phantom provides

| Capability | Description |
| --- | --- |
| Peer connectivity | WebRTC data channels, connection lifecycle, recovery and teardown |
| Discovery and signaling | Pluggable doorways, including Nostr and WebSocket adapters |
| Messaging | Explicit invitation and acceptance by default; optional automatic connections between eligible members |
| Membership | Admission checkpoints, signed membership and administrative controls |
| File transfer | Verified chunks, bounded request windows, cancellation and recovery |
| Distribution | Multi-peer replication, recipient selection and leader replacement |
| Storage | Memory-backed defaults, application-supplied durable or native storage, and optional distribution restoration |
| Local connectivity | Experimental LAN and pairing helpers |

A project does not need to use the entire stack. Start with two peers or build a multi-peer network using the same SDK.

### Architecture

| Layer | Package | Responsibility |
| --- | --- | --- |
| SDK | [`@theastrocreeper/phantom-sdk`](https://www.npmjs.com/package/@theastrocreeper/phantom-sdk) | Unified developer entry point |
| Core | [`@theastrocreeper/phantom-core`](https://www.npmjs.com/package/@theastrocreeper/phantom-core) | Transport-agnostic engine, membership, messaging, recovery and file distribution |
| Doorways | [`@theastrocreeper/phantom-doorways`](https://www.npmjs.com/package/@theastrocreeper/phantom-doorways) | Browser entry, discovery, signaling and pairing adapters |

Install the unified SDK for most browser applications. The two lower-level packages are also available independently for custom integrations.

### Application responsibilities

Phantom is networking infrastructure, not a hosted backend. Your application owns its interface, storage, synchronization, message delivery acknowledgments and deployment choices. Networks have open admission unless configured otherwise. Discovery and signaling may use external services; the SDK does not provide hosted relays, TURN infrastructure or universal NAT traversal.

Connection and transfer performance depends on devices, browsers, networks and storage. Large-file support is not a guarantee of unlimited capacity. See the [integration guide](docs/integration-guide.md) for configuration, security boundaries and lifecycle contracts.

## Built with Phantom

### Phantom Share

[![Phantom Share — Connect. Drop. Share.](demos/phantom-share/banner.png)](https://phantomshare.app/)

Device-to-device file sharing with code, link and QR pairing, recipient selection and Android-hosted LAN mode. No account or cloud file storage.

[Open Phantom Share](https://phantomshare.app/) · [About Phantom Share](demos/phantom-share/README.md)

### Shared canvas

Create a room, scan a QR code on another device and draw together over peer data channels.

[Try the live demo](https://phantom-canvas.pages.dev/) · [Example source and setup](demos/shared-canvas/README.md)

### Local file transfer

A minimal two-peer example that installs the packaged SDK and verifies an exact byte-for-byte transfer using an in-memory transport. No second device or relay is needed for the example.

[Run the quickstart](demos/local-file-transfer/README.md) · [All demos](demos/README.md)

## Documentation

| Topic | Guide |
| --- | --- |
| SDK configuration, messaging and storage | [Integration guide](docs/integration-guide.md) |
| Access control and authorization | [Admission](docs/admission.md) |
| Membership and pairing | [Membership](docs/membership.md) · [Pairing](docs/pairing.md) |
| LAN and local connectivity | [Local connections](docs/local-connections.md) |
| Custom discovery and signaling | [Cloudflare doorway template](templates/cloudflare-doorway/README.md) |
| Transfer reliability | [Progress-aware recovery](docs/progress-aware-recovery.md) |
| Device testing and limitations | [Device validation](docs/device-validation.md) |
| npm packaging and release | [Release instructions](docs/npm-release.md) |

## Development

Clone the repository and run the regression suite:

```sh
git clone https://github.com/TheAstrocreeper/Phantom-SDK.git
cd Phantom-SDK
npm ci
npm test
npm run test:package
```

The package verification installs actual npm tarballs into a fresh project and exercises public exports and a verified file transfer. Controlled transport tests and real-device tests serve different purposes; see the validation notes for the limits of each.

The repository root is a private npm workspace (not a published package). Source, public demos, tests and relay templates are maintained here. Phantom Share is maintained separately.

## License

Phantom SDK is distributed under the [PolyForm Noncommercial License 1.0.0](LICENSE). Noncommercial uses permitted by the license are free. Uses outside those permissions require a separate paid commercial license; see [commercial licensing](COMMERCIAL.md).

Preserve the required [notices](NOTICE). Third-party dependencies retain their own licenses; see [third-party notices](THIRD_PARTY_NOTICES.md).

## Feedback and support

Developed independently by [TheAstrocreeper](https://theastrocreeper.link).

[Report an issue or request a feature](https://github.com/TheAstrocreeper/Phantom-SDK/issues)

[![ko-fi](https://ko-fi.com/img/githubbutton_sm.svg)](https://ko-fi.com/theastrocreeper)
