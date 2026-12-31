# Send a file with Phantom SDK

Run this example to create a session, join it with a second peer, and verify
that the receiver gets the same bytes the sender sent. Both peers run in one
Node.js process. The example uses an in-memory transport fixture, so after
installation it needs no relay, browser, or second device.

## Run the example

Use Node.js 22 or later. Run these commands from the Phantom-SDK checkout.
This example installs from local npm tarballs to test the exact distributable
packages, independent of the repository workspace or registry publication.

```bash
(
  set -e
  demo_dir="$(mktemp -d)"
  npm pack --workspaces --pack-destination "$demo_dir"
  cp demos/local-file-transfer/transfer.mjs "$demo_dir/"
  cp tests/fixtures/memory-rtc.js "$demo_dir/memory-rtc.mjs"

  cd "$demo_dir"
  npm init -y >/dev/null
  npm install ./theastrocreeper-phantom-core-*.tgz ./theastrocreeper-phantom-doorways-*.tgz ./theastrocreeper-phantom-sdk-*.tgz
  node transfer.mjs
)
```

Expected output:

```text
Transferred 24 bytes and verified an exact match.
```

## Follow the transfer

In [transfer.mjs](transfer.mjs), the sender calls `create()` and shares the
resulting invite with the receiver. The receiver calls `join()` with that
invite, then listens for `distributionComplete`. The sender passes a
`Blob` to `distributeFile()`. The example uses the returned file ID to
match the completion event to the send and checks the received blob byte
for byte.

The example imports the SDK through its public package entry points. To see a
browser app that connects across devices, see the [shared canvas demo](../shared-canvas/README.md).
