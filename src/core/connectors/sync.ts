/**
 * sync.ts — the connector sync orchestrator.
 *
 * Pipeline: resolve credential → build the real ConnectorClient → probe →
 * read the version+archive-scoped config-scalar watermark → list newest-first stopping at
 * (watermark − windowDays) → fetch each new conversation → spool in batches in
 * the provider's native-export shape → runTranscriptsIngest (reuses redaction,
 * slugging, splitting, idempotency) → advance the watermark ONLY on a fully
 * clean run → logIngest receipt → stamp last_sync_at → engine-branched embed
 * kickoff → prune the spool.
 *
 * WATERMARK IS A VERSIONED CONFIG SCALAR (`connectors.<p>.watermark_v*_..._iso`), NOT
 * op_checkpoint: op_checkpoint stores a completed-KEY set with no scalar since,
 * and purgeStaleCheckpoints GCs rows after 7 days — which would wipe the
 * watermark on any >7-day gap and trigger a full re-fetch (the exact hammer
 * that flags an account). The config table is durable and never GC'd.
 */

import type { BrainEngine } from '../engine.ts';
import { createHash } from 'node:crypto';
import { isConfigTruthy } from '../config.ts';
import { LockUnavailableError, withRefreshingLock } from '../db-lock.ts';
import { anySignal } from '../abort-check.ts';
import { runTranscriptsIngest } from '../transcripts/ingest.ts';
import type { TranscriptsIngestResult } from '../transcripts/ingest.ts';
import { submitEmbedBackfill } from '../embed-backfill-submit.ts';
import { runEmbedCore } from '../../commands/embed.ts';
import { ConnectorAuthError, ConnectorClient, ConnectorForbiddenError } from './client.ts';
import type { ConnectorFetch } from './client.ts';
import { getConnectorProvider } from './registry.ts';
import { resolveCredential } from './credentials.ts';
import { CONNECTOR_SPOOL_BATCH, removeSpool, writeSpool } from './spool.ts';
import type { ChatHistoryProvider, ConnectorProviderName, ConversationStub } from './types.ts';
import {
  activeWatermarkKey,
  authErrorAtKey,
  DEFAULT_EMBED_KICKOFF_MIN_PAGES,
  DEFAULT_WINDOW_DAYS,
  lastSyncAtKey,
} from './config-keys.ts';

export { CONNECTOR_SYNC_VERSION } from './config-keys.ts';

/** Provider-global lease; refreshed for the full fetch/archive/ingest run. */
export const CONNECTOR_SYNC_LOCK_TTL_MIN = 35;

export function connectorSyncLockId(provider: string): string {
  return `gbrain-connector-sync:${provider}`;
}

/** Contention is retryable; it is never reported as a successful no-op. */
export class ConnectorSyncLockBusyError extends Error {
  readonly provider: string;
  constructor(provider: string) {
    super(`connector-sync: provider '${provider}' is busy; retry after the active sync`);
    this.name = 'ConnectorSyncLockBusyError';
    this.provider = provider;
  }
}

export type ConnectorSyncStatus =
  | 'success'
  | 'nothing_new'
  | 'partial'
  | 'auth_required'
  | 'forbidden'
  | 'dry_run'
  | 'not_supported';

export type EmbedKickoffOutcome =
  | 'postgres_submitted'
  | 'pglite_inline'
  | 'cooldown'
  | 'spend_capped'
  | 'no_worker_surface'
  | 'below_threshold'
  | 'none';

export interface ConnectorSyncResult {
  status: ConnectorSyncStatus;
  provider: ConnectorProviderName;
  listed: number;
  fetched: number;
  fetchErrors: number;
  ingest?: {
    imported: number;
    skipped: number;
    /** Backward-compatible page-import failure count (`pagesErrored`). */
    errored: number;
    pagesErrored: number;
    sessionsErrored: number;
    erroredFiles: number;
    redactions: number;
    partsDeleted: number;
    cleanScan: boolean;
    drift: boolean;
  };
  watermarkAdvancedTo?: string;
  spoolPaths: string[];
  embedKickoff: EmbedKickoffOutcome;
  hint?: string;
}

export interface ConnectorSyncDeps {
  /** Pre-built client (tests). When absent, one is built from the credential. */
  client?: ConnectorClient;
  /** Fetch seam for the client + credential refresh. */
  fetchImpl?: ConnectorFetch;
  /** Override the transcripts ingest fn (tests). */
  runIngest?: typeof runTranscriptsIngest;
  /** Override transient spool I/O (failure-injection tests). */
  writeSpool?: typeof writeSpool;
  removeSpool?: typeof removeSpool;
  /** Override the Postgres embed-kickoff submit (tests). */
  submitEmbedBackfill?: typeof submitEmbedBackfill;
  /** Override the PGLite inline embed (tests). */
  runEmbedCore?: typeof runEmbedCore;
  /** Injectable clock for the watermark trailing-window math + spool stamps. */
  now?: () => number;
  /** Injectable sleep/pacing override forwarded to a self-built client. */
  sleep?: (ms: number, signal?: AbortSignal) => Promise<void>;
  /** Base-URL override so a self-built client points at a fixture server. */
  baseUrlOverride?: string;
  log?: (msg: string) => void;
}

export interface ConnectorSyncOpts {
  provider: ConnectorProviderName;
  /** Target source; default 'default'. */
  sourceId?: string;
  /** Ignore the watermark (first backfill / repair). */
  full?: boolean;
  /** List-only preview: no detail fetches, no writes, no watermark change. */
  dryRun?: boolean;
  /** Max conversations fetched this run; a cap ⇒ NOT a clean run. */
  limit?: number;
  /** Gap-heal trailing window behind the watermark (days). Default 7. */
  windowDays?: number;
  /** Embed during ingest (default OFF — the kickoff catches up post-run). */
  embed?: boolean;
  signal?: AbortSignal;
  onProgress?: (p: { phase: 'list' | 'fetch' | 'ingest'; listed: number; fetched: number; imported: number }) => void;
  deps?: ConnectorSyncDeps;
}

/** Subtract `days` from an ISO timestamp, returning a Z-form ISO string. */
export function subtractDays(iso: string, days: number, now: () => number): string {
  const base = iso ? Date.parse(iso) : now();
  const ms = (Number.isFinite(base) ? base : now()) - days * 86_400_000;
  return new Date(ms).toISOString();
}

function buildClient(
  provider: ChatHistoryProvider,
  cred: import('./types.ts').ConnectorCredential,
  deps: ConnectorSyncDeps,
): ConnectorClient {
  if (deps.client) return deps.client;
  const fetchImpl = deps.fetchImpl;
  return new ConnectorClient({
    baseUrl: deps.baseUrlOverride ?? provider.baseUrl,
    headers: () => provider.authHeaders(cred),
    refresh: provider.refreshAccessToken
      ? (signal) =>
          provider.refreshAccessToken!(
            cred,
            fetchImpl ?? (fetch as unknown as ConnectorFetch),
            signal,
          )
      : undefined,
    fetchImpl,
    sleep: deps.sleep,
    now: deps.now,
    log: deps.log,
  });
}

/** Stable, opaque spool name so file-level archive receipts survive reruns. */
function connectorConversationSpoolStamp(
  provider: ConnectorProviderName,
  conversationId: string,
): string {
  return `conversation-${createHash('sha256')
    .update(`${provider}\0${conversationId}`)
    .digest('hex')
    .slice(0, 24)}`;
}

/**
 * Run one connector sync. Never throws for the expected terminal states
 * (auth_required / forbidden / not_supported) — they are returned so callers
 * (CLI + minion handler) can surface them without a stack trace.
 */
export async function runConnectorSync(
  engine: BrainEngine,
  opts: ConnectorSyncOpts,
): Promise<ConnectorSyncResult> {
  // A preview is contractually write-free, including connector config and
  // transient DB lock rows. Real syncs serialize here (the common core), so
  // CLI, local op, autopilot, and minion entry points cannot race provider
  // requests, watermarks, or unredacted spools. The refreshing lease prevents
  // a long ingest from outliving a fixed TTL and overlapping its retry.
  if (opts.dryRun || opts.signal?.aborted) {
    return runConnectorSyncUnlocked(engine, opts);
  }
  const lockAbort = new AbortController();
  const combinedSignal = anySignal(lockAbort.signal, opts.signal);
  try {
    return await withRefreshingLock(
      engine,
      connectorSyncLockId(opts.provider),
      () => runConnectorSyncUnlocked(engine, { ...opts, signal: combinedSignal }),
      {
        ttlMinutes: CONNECTOR_SYNC_LOCK_TTL_MIN,
        onLockLost: (err) => lockAbort.abort(err),
      },
    );
  } catch (err) {
    if (err instanceof LockUnavailableError) {
      throw new ConnectorSyncLockBusyError(opts.provider);
    }
    throw err;
  }
}

async function runConnectorSyncUnlocked(
  engine: BrainEngine,
  opts: ConnectorSyncOpts,
): Promise<ConnectorSyncResult> {
  const deps = opts.deps ?? {};
  const now = deps.now ?? Date.now;
  const runIngest = deps.runIngest ?? runTranscriptsIngest;
  const writeConnectorSpool = deps.writeSpool ?? writeSpool;
  const removeConnectorSpool = deps.removeSpool ?? removeSpool;
  const sourceId = opts.sourceId ?? 'default';
  // Preserve provider spool bytes before the finally block prunes them when
  // the operator has explicitly enabled the transcript source archive.
  const archiveSource = isConfigTruthy(await engine.getConfig('transcripts.archive_source'));
  const activeWatermark = activeWatermarkKey(opts.provider, archiveSource, sourceId);
  const windowDays = opts.windowDays ?? DEFAULT_WINDOW_DAYS;
  const log = deps.log ?? (() => {});
  const provider = getConnectorProvider(opts.provider);
  const base: ConnectorSyncResult = {
    status: 'success',
    provider: opts.provider,
    listed: 0,
    fetched: 0,
    fetchErrors: 0,
    spoolPaths: [],
    embedKickoff: 'none',
  };

  if (opts.signal?.aborted) {
    return { ...base, status: 'partial', hint: 'connector sync aborted before it started' };
  }

  if (!provider) {
    return { ...base, status: 'not_supported', hint: `no live connector for '${opts.provider}'` };
  }

  const resolved = resolveCredential(opts.provider);
  if (!resolved) {
    return { ...base, status: 'auth_required', hint: provider.sessionInstructions() };
  }

  const client = buildClient(provider, resolved.cred, deps);

  // Probe first: a dead credential must not burn a full list+fetch.
  const probe = await provider.probe(client, opts.signal);
  if (!probe.ok) {
    if (probe.kind === 'unauthorized') {
      if (!opts.dryRun) await stampAuthError(engine, opts.provider, now);
      return { ...base, status: 'auth_required', hint: provider.sessionInstructions() };
    }
    if (probe.kind === 'forbidden_fingerprint') {
      return {
        ...base,
        status: 'forbidden',
        hint:
          'The provider blocked this request (bot/challenge). Use the cookie-capture lane or ' +
          'the official export + `gbrain transcripts ingest`.',
      };
    }
    // drift / network → surface as forbidden-ish partial with the detail.
    return { ...base, status: 'partial', hint: `probe failed: ${probe.detail}` };
  }

  // Resolve the trailing-window since bound from the config-scalar watermark.
  const watermark = opts.full ? '' : (await engine.getConfig(activeWatermark)) ?? '';
  const stopBefore = watermark ? subtractDays(watermark, windowDays, now) : undefined;

  // LIST (metadata) — collect stubs newer than the window bound, newest-first.
  const stubs: ConversationStub[] = [];
  let maxUpdatedAt = watermark;
  let listErrored = false;
  try {
    for await (const stub of provider.listConversations(client, { signal: opts.signal, stopBefore })) {
      stubs.push(stub);
      if (stub.updatedAt && stub.updatedAt > maxUpdatedAt) maxUpdatedAt = stub.updatedAt;
      opts.onProgress?.({ phase: 'list', listed: stubs.length, fetched: 0, imported: 0 });
    }
  } catch (e) {
    listErrored = true;
    const term = classifyThrow(e);
    if (term) {
      if (term === 'auth_required' && !opts.dryRun) {
        await stampAuthError(engine, opts.provider, now);
      }
      return { ...base, status: term, hint: provider.sessionInstructions() };
    }
    log(`[connector] list error: ${e instanceof Error ? e.message : String(e)}`);
  }
  base.listed = stubs.length;

  if (stubs.length === 0 && !listErrored) {
    if (opts.dryRun) {
      return {
        ...base,
        status: 'dry_run',
        hint: '0 conversation(s) would be fetched',
      };
    }
    await engine.setConfig(lastSyncAtKey(opts.provider, sourceId), new Date(now()).toISOString());
    return { ...base, status: 'nothing_new' };
  }

  // Apply the per-run fetch cap (a cap ⇒ NOT a clean run).
  const capped = typeof opts.limit === 'number' && stubs.length > opts.limit;
  const toFetch = capped ? stubs.slice(0, opts.limit) : stubs;

  if (opts.dryRun) {
    return { ...base, status: 'dry_run', listed: stubs.length, hint: `${toFetch.length} conversation(s) would be fetched` };
  }

  // FETCH details + spool + ingest, in batches (memory-bounded; banks progress).
  const spoolPaths: string[] = [];
  let fetched = 0;
  let fetchErrors = 0;
  let importedTotal = 0;
  let skippedTotal = 0;
  let pagesErroredTotal = 0;
  let sessionsErroredTotal = 0;
  let erroredFilesTotal = 0;
  let redactionsTotal = 0;
  let partsDeletedTotal = 0;
  let allBatchesClean = true;
  let anyDrift = false;
  let terminalStatus: 'auth_required' | 'forbidden' | undefined;
  let terminalHint: string | undefined;

  const spoolFormat = provider.spoolFormat; // capture: nested closures lose narrowing
  const batches = chunk(toFetch, CONNECTOR_SPOOL_BATCH);
  for (let bi = 0; bi < batches.length; bi++) {
    const batch = batches[bi];
    const convs: Array<{ id: string; payload: Record<string, unknown> }> = [];
    for (const stub of batch) {
      if (opts.signal?.aborted) break;
      try {
        convs.push({
          id: stub.id,
          payload: await provider.fetchConversation(client, stub.id, { signal: opts.signal }),
        });
        fetched++;
        opts.onProgress?.({ phase: 'fetch', listed: stubs.length, fetched, imported: importedTotal });
      } catch (e) {
        const term = classifyThrow(e);
        if (term === 'auth_required') {
          await stampAuthError(engine, opts.provider, now);
          // Bank whatever was already fetched, then run the shared finalizer
          // so the returned counters and ingest_log describe the page that
          // actually landed. Terminal runs never advance watermarks/heartbeat.
          terminalStatus = 'auth_required';
          terminalHint = provider.sessionInstructions();
          break;
        }
        if (term === 'forbidden') {
          terminalStatus = 'forbidden';
          break;
        }
        fetchErrors++;
        log(`[connector] fetch error for ${stub.id}: ${e instanceof Error ? e.message : String(e)}`);
      }
    }
    if (convs.length && !opts.signal?.aborted) await ingestBatch();
    if (terminalStatus || opts.signal?.aborted) break;

    async function ingestBatch(): Promise<void> {
      const stamp = `${new Date(now()).toISOString().replace(/[:.]/g, '-')}-b${bi}`;
      const batchSpools: Array<{ path: string; logicalSourcePath: string }> = [];
      try {
        // When archiving, one immutable source object per conversation prevents
        // an unrelated update/reorder elsewhere in a 200-item fetch batch from
        // changing every page's evidence digest and content hash. Each returned
        // path becomes cleanup-owned before the next fallible write begins.
        if (archiveSource) {
          for (const conversation of convs) {
            const logicalStamp = connectorConversationSpoolStamp(
              opts.provider,
              conversation.id,
            );
            batchSpools.push({
              path: writeConnectorSpool(opts.provider, [conversation.payload], logicalStamp),
              logicalSourcePath: `connector://${opts.provider}/${logicalStamp}.json`,
            });
          }
        } else {
          batchSpools.push({
            path: writeConnectorSpool(
              opts.provider,
              convs.map((conversation) => conversation.payload),
              stamp,
            ),
            // Deliberately independent of batch membership/time. Physical
            // spools are unique, but provenance must not churn page hashes.
            logicalSourcePath: `connector://${opts.provider}/export.json`,
          });
        }
        const batchSpoolPaths = batchSpools.map((spool) => spool.path);
        // Result surfaces contain only opaque logical identities, never host
        // paths under the user's gbrain home.
        spoolPaths.push(...batchSpools.map((spool) => spool.logicalSourcePath));
        const r: TranscriptsIngestResult = await runIngest(engine, {
          paths: batchSpoolPaths,
          logicalSourcePathByInput: new Map(
            batchSpools.map((spool) => [spool.path, spool.logicalSourcePath]),
          ),
          sourceId,
          format: spoolFormat,
          embed: opts.embed ?? false,
          archiveSource,
          signal: opts.signal,
        });
        importedTotal += r.pages.imported;
        skippedTotal += r.pages.skipped;
        pagesErroredTotal += r.pages.errored;
        sessionsErroredTotal += r.sessionsErrored;
        erroredFilesTotal += r.erroredFiles;
        redactionsTotal += r.redactions;
        partsDeletedTotal += r.partsDeleted;
        if (!r.cleanScan || r.pages.errored > 0 || r.sessionsErrored > 0 || r.erroredFiles > 0) {
          allBatchesClean = false;
        }
        if (r.driftFiles > 0) anyDrift = true;
        opts.onProgress?.({ phase: 'ingest', listed: stubs.length, fetched, imported: importedTotal });
      } finally {
        for (const spool of batchSpools) {
          removeConnectorSpool(spool.path); // §3A: unredacted spool never lingers
        }
      }
    }
  }

  base.fetched = fetched;
  base.fetchErrors = fetchErrors;
  base.spoolPaths = spoolPaths;
  // These three counters are overlapping diagnostic signals: a failed page
  // can also fail its containing session/file. Never describe their sum as a
  // count of unique failures.
  const ingestErrorSignals = pagesErroredTotal + sessionsErroredTotal + erroredFilesTotal;
  base.ingest = {
    imported: importedTotal,
    skipped: skippedTotal,
    errored: pagesErroredTotal,
    pagesErrored: pagesErroredTotal,
    sessionsErrored: sessionsErroredTotal,
    erroredFiles: erroredFilesTotal,
    redactions: redactionsTotal,
    partsDeleted: partsDeletedTotal,
    cleanScan: allBatchesClean,
    drift: anyDrift,
  };

  const clean =
    !terminalStatus &&
    !listErrored &&
    fetchErrors === 0 &&
    !capped &&
    allBatchesClean &&
    !opts.signal?.aborted;

  // Advance the watermark ONLY on a fully clean run.
  if (clean && maxUpdatedAt && maxUpdatedAt !== watermark) {
    await engine.setConfig(activeWatermark, maxUpdatedAt);
    base.watermarkAdvancedTo = maxUpdatedAt;
  }

  // Receipt (written by the orchestrator, NOT runTranscriptsIngest).
  await engine.logIngest({
    source_id: sourceId,
    source_type: 'connector',
    source_ref: `${opts.provider}:${spoolPaths.length} spool object(s)`,
    pages_updated: [], // slugs are per-batch; the receipt records counts in summary
    summary:
      `connector ${opts.provider}: listed ${stubs.length}, fetched ${fetched}, ` +
      `imported ${importedTotal}, skipped ${skippedTotal}, fetch errors ${fetchErrors}, ` +
      `ingest error signals ${ingestErrorSignals} ` +
      `(pages ${pagesErroredTotal}, sessions ${sessionsErroredTotal}, files ${erroredFilesTotal})` +
      (anyDrift ? ', DRIFT' : '') +
      (terminalStatus ? `, terminal ${terminalStatus}` : ''),
  });

  // last_sync_at is a SUCCESS heartbeat used by autopilot and doctor, not a
  // last-attempt timestamp. A partial ingest must stay due for prompt retry.
  if (clean) {
    await engine.setConfig(lastSyncAtKey(opts.provider, sourceId), new Date(now()).toISOString());
    await engine.setConfig(authErrorAtKey(opts.provider), '');
  }

  // Embed kickoff (engine-branched; below-threshold is a no-op).
  base.embedKickoff = opts.signal?.aborted || terminalStatus
    ? 'none'
    : await maybeKickoffEmbed(engine, sourceId, importedTotal, opts, deps, log);

  base.status = terminalStatus ?? (
    fetchErrors > 0 || capped || !allBatchesClean || listErrored || opts.signal?.aborted
      ? 'partial'
      : importedTotal === 0
        ? 'nothing_new'
        : 'success'
  );
  if (terminalHint) base.hint = terminalHint;
  return base;
}

export async function maybeKickoffEmbed(
  engine: BrainEngine,
  sourceId: string,
  imported: number,
  opts: ConnectorSyncOpts,
  deps: ConnectorSyncDeps,
  log: (msg: string) => void,
): Promise<EmbedKickoffOutcome> {
  if (opts.embed) return 'none'; // already embedded during ingest
  const min = await readIntConfig(engine, `connectors.embed_kickoff_min_pages`, DEFAULT_EMBED_KICKOFF_MIN_PAGES);
  if (imported < min) return 'below_threshold';

  if (engine.kind === 'postgres') {
    const submit = deps.submitEmbedBackfill ?? submitEmbedBackfill;
    try {
      const r = await submit(engine, sourceId, { reason: 'connector-sync' });
      const status = (r as { status?: string }).status;
      if (status === 'submitted') return 'postgres_submitted';
      if (status === 'cooldown') return 'cooldown';
      if (status === 'spend_capped') return 'spend_capped';
      if (status === 'no_worker_surface') return 'no_worker_surface';
      return 'none';
    } catch (e) {
      log(`[connector] embed kickoff (postgres) failed: ${e instanceof Error ? e.message : String(e)}`);
      return 'none';
    }
  }

  // PGLite: submitEmbedBackfill REFUSES (no_worker_surface) and a stuck waiting
  // row cooldown-blocks later submits — so drain inline instead (ER-1).
  const embed = deps.runEmbedCore ?? runEmbedCore;
  try {
    await embed(engine, { stale: true, sourceId });
    return 'pglite_inline';
  } catch (e) {
    log(`[connector] embed kickoff (pglite inline) failed: ${e instanceof Error ? e.message : String(e)}`);
    return 'none';
  }
}

async function readIntConfig(engine: BrainEngine, key: string, fallback: number): Promise<number> {
  const v = await engine.getConfig(key);
  if (v === null) return fallback;
  const n = Number(v);
  return Number.isFinite(n) && n >= 0 ? n : fallback;
}

async function stampAuthError(engine: BrainEngine, provider: ConnectorProviderName, now: () => number): Promise<void> {
  await engine.setConfig(authErrorAtKey(provider), new Date(now()).toISOString());
}

/** Map a thrown client error to a terminal sync status, or null if non-terminal. */
function classifyThrow(e: unknown): 'auth_required' | 'forbidden' | null {
  if (e instanceof ConnectorAuthError) return 'auth_required';
  if (e instanceof ConnectorForbiddenError) return 'forbidden';
  return null;
}

function chunk<T>(arr: T[], size: number): T[][] {
  if (arr.length === 0) return [];
  const out: T[][] = [];
  for (let i = 0; i < arr.length; i += size) out.push(arr.slice(i, i + size));
  return out;
}
