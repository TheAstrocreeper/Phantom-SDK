# Publishing Phantom SDK to npm

The repository root is a private npm workspace. Publish the three public packages from reviewed source, in dependency order. No transport, wire protocol, or runtime behavior changes are required for packaging.

| Order | Package |
| --- | --- |
| 1 | `@theastrocreeper/phantom-core` |
| 2 | `@theastrocreeper/phantom-doorways` |
| 3 | `@theastrocreeper/phantom-sdk` |

The initial version is 0.0.1 (experimental). Keep the versions and internal dependency pins aligned for releases. npm distribution does not change the PolyForm Noncommercial license or required notices.

## Preflight

From a clean, reviewed checkout, with Node.js 22 or later:

```bash
npm ci
npm test
npm run test:package
npm audit --omit=dev
```

The package test installs the actual tarballs in a temporary project, checks their contents and exports, and verifies a file transfer with an in-memory transport. It does not replace browser, TURN, NAT or cross-device validation. Review the applicable CI checks before publishing.

## Authenticate and package

Use the maintainer's npm account with two-factor authentication enabled. Do not commit access tokens or credentials.

```bash
npm login
npm whoami
```

Confirm the output is `theastrocreeper`. Then create a fresh output directory and inspect the pack listing:

```bash
out="$(mktemp -d)"
npm pack --workspaces --pack-destination "$out"
ls -lh "$out"
```

## Publish 0.0.1

Run the following **one at a time**, verifying the registry after each successful publish. Stop if a publish or verification fails; do not republish a version that already exists.

```bash
npm publish "$out/theastrocreeper-phantom-core-0.0.1.tgz" --access public
npm view @theastrocreeper/phantom-core@0.0.1 version

npm publish "$out/theastrocreeper-phantom-doorways-0.0.1.tgz" --access public
npm view @theastrocreeper/phantom-doorways@0.0.1 version

npm publish "$out/theastrocreeper-phantom-sdk-0.0.1.tgz" --access public
npm view @theastrocreeper/phantom-sdk@0.0.1 version
```

These are manual, public, versioned releases. If a partial publish occurs, verify the actual registry state and resume only with the unpublished package. Fixes to an already published artifact require a new version.

## Verify the registry install

After all three versions are visible, use a fresh directory outside the workspace:

```bash
smoke="$(mktemp -d)"
cd "$smoke"
npm init -y
npm install @theastrocreeper/phantom-sdk@0.0.1
node --input-type=module -e "import {createBrowserPhantom} from '@theastrocreeper/phantom-sdk'; console.log(typeof createBrowserPhantom)"
```

Expected output: `function`. Then confirm the package pages and update the repository's release status.

