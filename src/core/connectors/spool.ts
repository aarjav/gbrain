/**
 * spool.ts — transient spool of fetched conversations in native-export shape.
 *
 * The connector writes fetched conversations to a file shaped exactly like the
 * provider adapter's accepted top-level JSON array, then hands the path to
 * `runTranscriptsIngest`. For live connectors this is a JSON serialization of
 * fetched detail objects—not a claim that HTTP whitespace/bytes match an
 * official export. The spool holds UNREDACTED source values, so it is written
 * 0600 under the 0700 connectors dir and pruned immediately after ingest
 * (`finally` in the orchestrator), not left lying around. Batched writes keep a
 * multi-thousand-thread `--full` backfill memory-bounded and bank progress.
 */

import {
  chmodSync,
  closeSync,
  constants,
  fsyncSync,
  lstatSync,
  mkdirSync,
  openSync,
  readdirSync,
  renameSync,
  rmSync,
  writeFileSync,
} from 'node:fs';
import { randomBytes } from 'node:crypto';
import { join } from 'node:path';
import { connectorsDir } from './credentials.ts';
import type { ConnectorProviderName } from './types.ts';

/** Batch size for spool-then-ingest chunking (memory bound on `--full`). */
export const CONNECTOR_SPOOL_BATCH = 200;
/** Crash leftovers older than two handler windows are reaped on next use. */
export const CONNECTOR_SPOOL_STALE_MS = 2 * 60 * 60 * 1000;

/** Files currently owned by this process between writeSpool/removeSpool. */
const activeSpools = new Set<string>();

export function spoolDir(provider: ConnectorProviderName): string {
  return join(connectorsDir(), 'spool', provider);
}

function ensureSpoolDir(provider: ConnectorProviderName): string {
  const dir = spoolDir(provider);
  mkdirSync(dir, { recursive: true });
  try {
    chmodSync(join(connectorsDir(), 'spool'), 0o700);
    chmodSync(dir, 0o700);
  } catch {
    // best-effort
  }
  pruneStaleSpools(provider);
  return dir;
}

/**
 * Write a batch of native-export-shaped conversation objects to a spool file
 * (0600) and return its path. `stamp` is a caller-provided diagnostic prefix;
 * a process/random suffix makes the physical file collision-free across
 * concurrent inline, background, and autopilot runs.
 */
export function writeSpool(
  provider: ConnectorProviderName,
  conversations: Array<Record<string, unknown>>,
  stamp: string,
): string {
  if (!/^[a-zA-Z0-9._-]+$/.test(stamp)) {
    throw new Error('connector spool stamp contains unsafe characters');
  }
  const dir = ensureSpoolDir(provider);
  const nonce = `${process.pid}-${randomBytes(12).toString('hex')}`;
  const target = join(dir, `${stamp}-${nonce}.json`);
  const tmp = `${target}.tmp`;
  let committed = false;
  try {
    writeFileSync(tmp, JSON.stringify(conversations), { mode: 0o600 });
    renameSync(tmp, target);
    activeSpools.add(target);
    committed = true;
    try {
      chmodSync(target, 0o600);
    } catch {
      // best-effort
    }
    return target;
  } finally {
    // A short write, serialization failure, or failed rename must never leave
    // an unredacted temp object behind. Once rename commits, target ownership
    // transfers to the orchestrator's tracked finally cleanup.
    if (!committed) rmSync(tmp, { force: true });
  }
}

/** Delete a single spool file (best-effort; called in the orchestrator finally). */
export function removeSpool(path: string): void {
  try {
    rmSync(path);
  } catch {
    // best-effort
  } finally {
    // Release cleanup ownership even when unlink failed; a later stale sweep
    // in this process may then retry the orphan.
    activeSpools.delete(path);
  }
}

function fsyncSpoolDir(dir: string): void {
  let fd: number | undefined;
  try {
    fd = openSync(dir, constants.O_RDONLY);
    fsyncSync(fd);
  } catch {
    // Best effort for transient crash cleanup; some platforms cannot fsync dirs.
  } finally {
    if (fd !== undefined) closeSync(fd);
  }
}

/**
 * Reap only old, strictly named final/temp spools whose owner is no longer
 * active. Same-process ownership is explicit; another process is preserved
 * whenever its PID is live, inaccessible (EPERM), or cannot be classified.
 * Connector sync's provider-global refreshing DB lease prevents legitimate
 * cross-process overlap, while this conservative liveness check protects the
 * host-local private spool even if a lower-level caller bypasses that entry
 * point. SIGKILL leftovers become eligible once old and provably dead.
 */
export function pruneStaleSpools(
  provider: ConnectorProviderName,
  opts: { nowMs?: number; staleMs?: number } = {},
): number {
  const nowMs = opts.nowMs ?? Date.now();
  const staleMs = opts.staleMs ?? CONNECTOR_SPOOL_STALE_MS;
  if (!Number.isFinite(staleMs) || staleMs < 0) {
    throw new Error('connector spool staleMs must be non-negative');
  }
  let removed = 0;
  try {
    const dir = spoolDir(provider);
    const uid = typeof process.getuid === 'function' ? process.getuid() : undefined;
    for (const name of readdirSync(dir)) {
      const match = /-(\d+)-[a-f0-9]{24}\.json(?:\.tmp)?$/.exec(name);
      if (!match) continue;
      const candidate = join(dir, name);
      try {
        const st = lstatSync(candidate);
        if (nowMs - st.mtimeMs < staleMs) continue;
        if (
          !st.isSymbolicLink() &&
          (!st.isFile() || st.nlink !== 1 || (uid !== undefined && st.uid !== uid))
        ) continue;
        if (activeSpools.has(candidate)) continue;
        const ownerPid = Number(match[1]);
        if (ownerPid !== process.pid) {
          try {
            process.kill(ownerPid, 0);
            continue; // live owner
          } catch (err) {
            // ESRCH is the only proof the owner is gone. EPERM or an unknown
            // probe failure preserves the unredacted file fail-closed.
            if ((err as NodeJS.ErrnoException | undefined)?.code !== 'ESRCH') continue;
          }
        }
        rmSync(candidate, { force: true });
        removed++;
      } catch {
        // best-effort
      }
    }
    if (removed > 0) fsyncSpoolDir(dir);
  } catch {
    // dir missing → nothing to prune
  }
  return removed;
}
