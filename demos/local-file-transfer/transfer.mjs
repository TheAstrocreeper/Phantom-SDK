import assert from 'node:assert/strict';
import { setTimeout as sleep } from 'node:timers/promises';
import { createAdminIdentity } from '@phantom-local/core';
import { createDoorway } from '@phantom-local/doorways';
import { createBrowserPhantom } from '@phantom-local/doorways/browser';
import { memoryRTC } from './memory-rtc.mjs';

const peers = new Map();
function roster() {
  const keys = [...peers.keys()];
  return {
    kind: 'concierge_update',
    epoch: 1,
    leader: keys[0],
    mirror: keys[1],
    peers: [...peers.values()].map(({ row }) => row),
  };
}

function publishRoster() {
  const snapshot = roster();
  for (const { context } of peers.values()) context.onDiscovery(snapshot);
}

const adapter = () => createDoorway({
  discovery: true,
  presence: 'live-sockets',
  open(context) {
    queueMicrotask(context.onOpen);
    return {
      announce(value) {
        peers.set(context.peerId, {
          context,
          row: {
            hKey: context.peerId,
            from: context.peerId,
            handle: value.handle,
            bootId: value.bootId,
            roomJoinedAt: value.t,
            endpointId: crypto.randomUUID(),
          },
        });
        publishRoster();
      },
      reconcile() {
        context.onDiscovery(roster());
      },
      sendSignal(packet) {
        const target = peers.get(packet.to);
        if (target) queueMicrotask(() => target.context.onSignal(packet));
      },
      close() {
        if (peers.get(context.peerId)?.context === context) {
          peers.delete(context.peerId);
          publishRoster();
        }
      },
    };
  },
});

const RTCPeerConnection = memoryRTC({ emitCandidates: true });
function sdk(options = {}) {
  const values = new Map();
  const storage = {
    getItem: key => values.get(key) ?? null,
    setItem: (key, value) => values.set(key, value),
    removeItem: key => values.delete(key),
  };
  return createBrowserPhantom({
    ...options,
    doorways: [{ type: 'memory' }],
    adapters: { memory: adapter },
    distribution: {},
    runtime: {
      crypto, RTCPeerConnection, setTimeout, clearTimeout, setInterval,
      clearInterval, localStorage: storage,
    },
  });
}

let sender;
let receiver;
try {
  sender = await sdk({ adminIdentity: await createAdminIdentity() }).create({ name: 'Sender' });
  receiver = await sdk().join(sender.invite, { name: 'Receiver', timeoutMs: 10000 });

  const received = new Map();
  receiver.on('distributionComplete', result => received.set(result.id, result.blob));

  const bytes = new TextEncoder().encode('Hello from Phantom SDK!\n');
  const manifest = await sender.distributeFile(new Blob([bytes]));
  const deadline = Date.now() + 10000;
  while (!received.has(manifest.id) && Date.now() < deadline) await sleep(20);

  const blob = received.get(manifest.id);
  assert.ok(blob, 'The receiver did not complete the transfer');
  assert.deepEqual(new Uint8Array(await blob.arrayBuffer()), bytes);
  console.log(`Transferred ${bytes.length} bytes and verified an exact match.`);
} finally {
  receiver?.close();
  sender?.close();
}
