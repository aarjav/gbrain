import { afterEach, beforeEach, expect, test } from 'bun:test';
import {
  existsSync,
  mkdtempSync,
  readFileSync,
  rmSync,
  utimesSync,
  writeFileSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import {
  CONNECTOR_SPOOL_STALE_MS,
  pruneStaleSpools,
  removeSpool,
  spoolDir,
  writeSpool,
} from '../src/core/connectors/spool.ts';

let testHome = '';
let previousHome: string | undefined;

beforeEach(() => {
  previousHome = process.env.GBRAIN_HOME;
  testHome = mkdtempSync(join(tmpdir(), 'gbrain-spool-test-'));
  process.env.GBRAIN_HOME = testHome;
});

afterEach(() => {
  if (previousHome === undefined) delete process.env.GBRAIN_HOME;
  else process.env.GBRAIN_HOME = previousHome;
  rmSync(testHome, { recursive: true, force: true });
});

test('same provider and diagnostic stamp produce independent spool files', () => {
  const firstPayload = [{ conversation_id: 'first' }];
  const secondPayload = [{ conversation_id: 'second' }];

  const first = writeSpool('chatgpt', firstPayload, 'same-stamp');
  const second = writeSpool('chatgpt', secondPayload, 'same-stamp');

  expect(first).not.toBe(second);
  expect(JSON.parse(readFileSync(first, 'utf8'))).toEqual(firstPayload);
  expect(JSON.parse(readFileSync(second, 'utf8'))).toEqual(secondPayload);

  removeSpool(first);
  expect(existsSync(first)).toBe(false);
  expect(existsSync(second)).toBe(true);
  expect(JSON.parse(readFileSync(second, 'utf8'))).toEqual(secondPayload);
});

test('stale final/temp crash leftovers are reaped without touching fresh spools', () => {
  const active = writeSpool('chatgpt', [{ conversation_id: 'active' }], 'active');
  const dir = spoolDir('chatgpt');
  const staleFinal = join(dir, `crash-999999-${'a'.repeat(24)}.json`);
  const staleTemp = `${staleFinal}.tmp`;
  writeFileSync(staleFinal, 'raw final', { mode: 0o600 });
  writeFileSync(staleTemp, 'torn temp', { mode: 0o600 });
  const now = Date.now();
  const old = new Date(now - CONNECTOR_SPOOL_STALE_MS - 1);
  // Age an actively-owned same-process spool beyond the threshold: mtime
  // alone must never make it reapable.
  utimesSync(active, old, old);
  utimesSync(staleFinal, old, old);
  utimesSync(staleTemp, old, old);

  expect(pruneStaleSpools('chatgpt', { nowMs: now })).toBe(2);
  expect(existsSync(staleFinal)).toBe(false);
  expect(existsSync(staleTemp)).toBe(false);
  expect(existsSync(active)).toBe(true);

  // Once ownership is released, a same-PID crash-shaped orphan is eligible.
  removeSpool(active);
  writeFileSync(active, 'released raw', { mode: 0o600 });
  utimesSync(active, old, old);
  expect(pruneStaleSpools('chatgpt', { nowMs: now })).toBe(1);
  expect(existsSync(active)).toBe(false);
});

test('an old spool owned by another live PID is kept until that owner exits', async () => {
  // A real child makes the PID liveness transition deterministic; never rely
  // on guessing whether a large numeric PID is occupied on the test host.
  const child = spawn(process.execPath, ['-e', 'setInterval(() => {}, 1000)'], {
    stdio: 'ignore',
  });
  expect(child.pid).toBeDefined();
  const dir = spoolDir('chatgpt');
  // Create the private directory through the production path first.
  const seed = writeSpool('chatgpt', [{ conversation_id: 'seed' }], 'seed');
  removeSpool(seed);
  const candidate = join(dir, `child-${child.pid}-${'c'.repeat(24)}.json`);
  writeFileSync(candidate, 'child-owned raw', { mode: 0o600 });
  const now = Date.now();
  const old = new Date(now - CONNECTOR_SPOOL_STALE_MS - 1);
  utimesSync(candidate, old, old);

  try {
    expect(pruneStaleSpools('chatgpt', { nowMs: now })).toBe(0);
    expect(existsSync(candidate)).toBe(true);
  } finally {
    child.kill('SIGTERM');
    await once(child, 'exit');
  }

  expect(pruneStaleSpools('chatgpt', { nowMs: now })).toBe(1);
  expect(existsSync(candidate)).toBe(false);
});
