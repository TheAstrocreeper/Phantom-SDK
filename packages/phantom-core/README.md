# Phantom Core

The transport-agnostic networking engine for Phantom SDK: peer relationships, membership, peer roles, recovery, verified file distribution and administrative controls.

```sh
npm install @theastrocreeper/phantom-core
```

This is the lower-level package for developers providing their own transport and runtime. It exports `createPhantom`, identity and authorization helpers, admission and membership primitives, and the memory chunk store. A compatible doorway is required to create a core instance. Most browser applications should start with `@theastrocreeper/phantom-sdk`.

Use Node.js 22 or later for development. The default runtime must provide the required browser/WebRTC capabilities, or the application must supply compatible implementations.

Version 0.0.1 is experimental. The `internal/*` subpaths are implementation interfaces used by the doorways package, not stable application APIs.

[SDK documentation and demos](https://github.com/TheAstrocreeper/Phantom-SDK)

## License

PolyForm Noncommercial 1.0.0. See the included LICENSE, NOTICE and COMMERCIAL.md for the full terms, required notices and commercial licensing information.
