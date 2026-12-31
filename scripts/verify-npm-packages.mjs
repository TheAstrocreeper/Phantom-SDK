/** Smoke-test the actual distributable tarballs, outside the workspace. */
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { copyFileSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';

const root = fileURLToPath(new URL('../', import.meta.url));
const scratch = mkdtempSync(join(tmpdir(), 'phantom-npm-'));
const names = ['phantom-core', 'phantom-doorways', 'phantom-sdk'].map(n => '@theastrocreeper/' + n);
const legal = ['LICENSE', 'NOTICE', 'COMMERCIAL.md', 'THIRD_PARTY_NOTICES.md'];

function run(command, args, cwd, capture = false) {
  const result = spawnSync(command, args, { cwd, encoding: 'utf8', stdio: capture ? ['ignore', 'pipe', 'inherit'] : 'inherit' });
  if (result.error) throw result.error;
  assert.equal(result.status, 0, command + ' ' + args.join(' ') + ' failed');
  return result.stdout;
}
function npm(args, cwd, capture = false) {
  const cli = process.env.npm_execpath;
  return cli ? run(process.execPath, [cli, ...args], cwd, capture) : run('npm', args, cwd, capture);
}

try {
  const packed = JSON.parse(npm(['pack', '--workspaces', '--ignore-scripts', '--json', '--pack-destination', scratch], root, true));
  assert.deepEqual(packed.map(p => p.name).sort(), [...names].sort());
  for (const pkg of packed) {
    const files = new Set(pkg.files.map(f => f.path));
    for (const file of ['package.json', 'README.md', ...legal]) {
      assert.ok(files.has(file), pkg.name + ' missing ' + file);
    }
    for (const file of files) {
      assert.ok(file.startsWith('src/') || ['package.json', 'README.md', ...legal].includes(file), 'Unexpected packaged file: ' + file);
    }
  }

  writeFileSync(join(scratch, 'package.json'), JSON.stringify({ name: 'phantom-package-smoke', private: true, type: 'module' }));
  npm(['install', '--ignore-scripts', '--no-audit', ...packed.map(p => './' + p.filename)], scratch);
  for (const name of names) {
    const path = join(scratch, 'node_modules', name);
    const metadata = JSON.parse(readFileSync(join(path, 'package.json'), 'utf8'));
    for (const file of legal) {
      assert.deepEqual(readFileSync(join(path, file)), readFileSync(join(root, file)), name + ': stale ' + file);
    }
    writeFileSync(join(scratch, 'exports.mjs'), Object.keys(metadata.exports).map(sub => 'await import(' + JSON.stringify(sub === '.' ? name : name + sub.slice(1)) + ');').join('\n'));
    run(process.execPath, ['exports.mjs'], scratch);
  }
  copyFileSync(join(root, 'demos/local-file-transfer/transfer.mjs'), join(scratch, 'transfer.mjs'));
  copyFileSync(join(root, 'tests/fixtures/memory-rtc.js'), join(scratch, 'memory-rtc.mjs'));
  run(process.execPath, ['transfer.mjs'], scratch);
  console.log('All three npm tarballs, required notices, and declared exports verified.');
} finally {
  rmSync(scratch, { recursive: true, force: true });
}
