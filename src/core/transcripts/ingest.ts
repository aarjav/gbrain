/**
 * ingest.ts — the transcripts-import core (cathedral-4).
 *
 * Engine-facing, CLI-free: `gbrain transcripts ingest` parses flags and
 * calls runTranscriptsIngest; e2e tests call it directly. Pipeline per
 * session (ATOMICITY = SESSION, never file — a multi-session file commits
 * the sessions that pass and skips the ones that fail; idempotent re-runs
 * complete the rest):
 *
 *   detect → optional byte-exact source archive → adapter.parse (AsyncGenerator, per-session) → since/limit
 *   filters → redactSession (fail-closed) → renderSessionParts →
 *   importFromContent per part (embed OFF unless opted in) →
 *   putRawData(baseSlug) → stale-part reconciliation (delete part > of).
 *
 * Error taxonomy:
 *   - per-FILE: unreadable / unknown format / symlink → counted, run continues.
 *   - per-SESSION: scan failure, oversize part, adapter throw → counted,
 *     file continues.
 *   - RUN-LEVEL (fail-closed integrity): importFromContent duplicate-lookup
 *     or read-back failures and putRawData misses rethrow and abort the run.
 *     Heuristic seam: import errors matching /too large|invalid byte
 *     sequence/ stay per-session.
 *
 * Watermark: the RESULT carries `cleanScan` (no errors anywhere, no limit
 * truncation) + `maxSessionTs`; the COMMAND advances the `--since last`
 * checkpoint only on a clean scan — a truncated or partially-failed run
 * must never skip work permanently.
 */

import type { BrainEngine } from '../engine.ts';
import { importFromContent } from '../import-file.ts';
import { existsSync } from 'node:fs';
import { loadConfig, loadConfigWithEngine } from '../config.ts';
import { DEFAULT_BYTES_BLOCK } from '../content-sanity.ts';
import { AbortError, throwIfAborted } from '../abort-check.ts';
import { transcriptSlugId, type TranscriptAdapter, type TranscriptFormat } from './types.ts';
import { detectAdapter } from './detect.ts';
import {
  loadImportRedactionPatterns,
  redactSession,
  redactTranscriptString,
  renderSessionParts,
} from './render.ts';
import {
  archiveTranscriptSource,
  transcriptSourceArchiveRoot,
  type TranscriptSourceArchiveResult,
  type TranscriptSourceArchiveReceipt,
} from './source-archive.ts';
import {
  createTranscriptArchiveReceiptWriter,
  transcriptArchiveReceiptKey,
  type TranscriptArchiveReceiptWriter,
} from './source-archive-receipts.ts';
import { TRANSCRIPT_IMPORT_VERSION } from './version.ts';

export interface IngestActivePack {
  page_types: ReadonlyArray<{ name: string; path_prefixes: ReadonlyArray<string> }>;
}

export interface TranscriptsIngestOpts {
  /** Files to import (post-glob, pre-detection). */
  paths: string[];
  /**
   * Optional stable logical provenance for transient physical inputs.
   * Connectors use unique spool files for race safety while retaining a
   * conversation-stable receipt/source identity across runs.
   */
  logicalSourcePathByInput?: ReadonlyMap<string, string>;
  /** Explicit format wins over detection. */
  format?: TranscriptFormat;
  /** Parse + redact + render + report; ZERO engine writes. */
  dryRun?: boolean;
  /** Max sessions imported this run (session granularity; truncation ⇒ not a clean scan). */
  limit?: number;
  /** Only sessions whose LAST message is strictly newer than this ISO. */
  sinceIso?: string;
  /** Resolved source id — threads through import, raw-data, reconciliation. */
  sourceId: string;
  /** Embedding opt-in (default OFF: bulk imports defer to the embed backfill). */
  embed?: boolean;
  /**
   * gbrain#4149: explicit byte-cap OVERRIDE threaded to every adapter's
   * parse. Undefined = each adapter keeps its own format-specific default
   * (Hermes 512MB store guard, 50MB jsonl cap, ...) — the override exists
   * for legitimate oversized stores, not to replace the defaults.
   */
  maxBytes?: number;
  /**
   * Explicitly preserve each input file byte-for-byte in the private,
   * content-addressed host archive. Never written during dry-run and never
   * exposed through pages/raw_data/MCP beyond stable archive semantics and
   * opaque receipt-key provenance. Digest/byte count remain local outcomes.
   */
  archiveSource?: boolean;
  /** Test seam for the filesystem archive root. */
  archiveRoot?: string;
  activePack?: IngestActivePack;
  /** Test seam for the redaction user-pattern file. */
  userPatternsPath?: string;
  /** Adapter registry override (tests). */
  adapters?: TranscriptAdapter[];
  /** Called once per processed file (progress ticks). */
  onFileDone?: (done: number, total: number, path: string) => void;
  /**
   * Called once per SESSION — the liveness signal for multi-session stores
   * (one hermes state.db can hold thousands of sessions between file ticks).
   */
  onSession?: (sessionId: string) => void;
  /** Cooperative cancellation; no new file/session/page starts after abort. */
  signal?: AbortSignal;
}

export interface IngestSessionOutcome {
  sessionId: string;
  harness: TranscriptFormat;
  baseSlug: string;
  parts: number;
  /** Per-part import statuses (dry-run: 'planned'). */
  statuses: Array<'imported' | 'skipped' | 'error' | 'planned'>;
  redactions: number;
  imperatives: number;
  error?: string;
}

export interface IngestFileOutcome {
  path: string;
  format?: TranscriptFormat;
  sessions: IngestSessionOutcome[];
  skippedLines: number;
  drift: boolean;
  /** Adapter degraded to a bounded read (e.g. codex head+tail) — part of the file was never scanned. */
  truncated: boolean;
  sourceArchive?: {
    requested: true;
    status: 'stored' | 'existing' | 'planned';
    version?: number;
    semantics?: string;
    sha256?: string;
    bytes?: number;
    /** Durable pre-parse recovery manifest key (safe to expose). */
    fileReceiptKey?: string;
  };
  error?: string;
}

export interface TranscriptsIngestResult {
  files: IngestFileOutcome[];
  pages: { imported: number; skipped: number; errored: number; planned: number };
  sessionsSeen: number;
  sessionsImported: number;
  sessionsFiltered: number;
  sessionsErrored: number;
  redactions: number;
  imperatives: number;
  partsDeleted: number;
  driftFiles: number;
  /** Files whose adapter reported a truncated (partially-unscanned) read. */
  truncatedFiles: number;
  sourceArchives: { stored: number; existing: number; planned: number };
  erroredFiles: number;
  /** EVERY slug the run touched — imported AND hash-skipped (--facts targets all). */
  slugsTouched: string[];
  /** True ⇔ no file/session errors and no limit truncation: watermark may advance. */
  cleanScan: boolean;
  /** Newest session last-message ISO seen (imported or filtered). */
  maxSessionTs: string;
}

/**
 * Session's last message timestamp, NORMALIZED to Z-form ISO ('' when none
 * carry one). Normalization matters because since/watermark comparisons are
 * lexicographic: an offset-form ISO (+07:00) string-sorts after a real-time
 * newer Z-form and would poison the watermark. UNPARSEABLE timestamps are
 * SKIPPED, never passed through — a single hostile/corrupt value like a
 * letter-leading string would otherwise become the watermark and since-filter
 * every real session forever.
 */
function lastMessageTs(messages: Array<{ timestamp: string }>): string {
  for (let i = messages.length - 1; i >= 0; i--) {
    const raw = messages[i].timestamp;
    if (!raw) continue;
    const d = new Date(raw);
    if (Number.isNaN(d.getTime())) continue;
    return d.toISOString();
  }
  return '';
}

const RUN_ABORT_MARKER = 'transcripts-ingest run abort';

function throwIfTranscriptIngestAborted(signal?: AbortSignal): void {
  throwIfAborted(signal, 'transcript ingest');
}

function isPerSessionImportError(err: unknown): boolean {
  // 'invalid byte sequence' is Postgres rejecting the DATA (e.g. a U+0000 a
  // sanitizer missed, #4392) — one bad session, never a DB-down signal.
  return err instanceof Error && /too large|invalid byte sequence/i.test(err.message);
}

/** Never surface the private archive object's host path in user-facing errors. */
function logicalSourceError(
  err: unknown,
  archived: TranscriptSourceArchiveResult | undefined,
  archiveRoot?: string,
  sourcePaths: readonly string[] = [],
  displaySourcePath?: string,
): string {
  let message = err instanceof Error ? err.message : String(err);
  for (const privatePath of [archived?.objectPath, archiveRoot]) {
    if (privatePath) message = message.split(privatePath).join('<private transcript archive>');
  }
  if (displaySourcePath) {
    for (const sourcePath of sourcePaths) {
      if (sourcePath) message = message.split(sourcePath).join(displaySourcePath);
    }
  }
  return message;
}

interface TranscriptPartIdentityRow {
  slug: string;
  type: string;
  frontmatter_id: string | null;
  import_harness: string | null;
  import_part: string | null;
}

/**
 * Enumerate one session's active pages by its stable external-id namespace.
 * The strict shape checks make this safe to use for renames/deletes: a page
 * that merely collides with the 64-bit prefix is never guessed to be ours.
 */
async function loadTranscriptPartIdentities(
  engine: BrainEngine,
  opts: {
    sourceId: string;
    identityBase: string;
    harness: TranscriptFormat;
    slugDir: string;
    slugId: string;
  },
): Promise<Map<number, string>> {
  const rows = await engine.executeRaw<TranscriptPartIdentityRow>(
    `SELECT slug,
            type,
            frontmatter->>'id' AS frontmatter_id,
            frontmatter->'transcript_import'->>'harness' AS import_harness,
            frontmatter->'transcript_import'->>'part' AS import_part
       FROM pages
      WHERE source_id = $1
        AND deleted_at IS NULL
        AND frontmatter->>'id' LIKE $2
      ORDER BY id`,
    [opts.sourceId, `${opts.identityBase}-p%`],
  );
  const byPart = new Map<number, string>();
  const identityPrefix = `${opts.identityBase}-p`;
  for (const row of rows) {
    const suffix = row.frontmatter_id?.startsWith(identityPrefix)
      ? row.frontmatter_id.slice(identityPrefix.length)
      : '';
    const part = /^[1-9]\d*$/.test(suffix) ? Number(suffix) : NaN;
    const slugTail = Number.isSafeInteger(part)
      ? part === 1
        ? `-${opts.slugId}`
        : `-${opts.slugId}-p${part}`
      : '';
    const owned =
      Number.isSafeInteger(part) &&
      row.type === 'conversation' &&
      row.import_harness === opts.harness &&
      Number(row.import_part) === part &&
      row.slug.startsWith(opts.slugDir) &&
      row.slug.endsWith(slugTail);
    if (!owned || byPart.has(part)) {
      throw new Error(
        `transcript identity collision for ${opts.identityBase}; refusing to mutate ambiguous part pages`,
      );
    }
    byPart.set(part, row.slug);
  }
  return byPart;
}

function pageOwnsRenderedPart(
  page: { type: string; frontmatter?: Record<string, unknown> | null },
  expected: { frontmatterId: string; part: number },
  harness: TranscriptFormat,
): boolean {
  const fm = page.frontmatter ?? {};
  const transcriptImport =
    fm.transcript_import && typeof fm.transcript_import === 'object'
      ? (fm.transcript_import as Record<string, unknown>)
      : {};
  return (
    page.type === 'conversation' &&
    fm.id === expected.frontmatterId &&
    transcriptImport.harness === harness &&
    Number(transcriptImport.part) === expected.part
  );
}

export async function runTranscriptsIngest(
  engine: BrainEngine,
  opts: TranscriptsIngestOpts,
): Promise<TranscriptsIngestResult> {
  const result: TranscriptsIngestResult = {
    files: [],
    pages: { imported: 0, skipped: 0, errored: 0, planned: 0 },
    sessionsSeen: 0,
    sessionsImported: 0,
    sessionsFiltered: 0,
    sessionsErrored: 0,
    redactions: 0,
    imperatives: 0,
    partsDeleted: 0,
    driftFiles: 0,
    truncatedFiles: 0,
    sourceArchives: { stored: 0, existing: 0, planned: 0 },
    erroredFiles: 0,
    slugsTouched: [],
    cleanScan: true,
    maxSessionTs: '',
  };
  if (opts.signal?.aborted) {
    result.cleanScan = false;
    return result;
  }
  let limitTruncated = false;
  let aborted = false;

  // Redaction patterns compile ONCE per run — loadPatterns re-reads and
  // recompiles the pattern file on every call, which a bulk import would
  // otherwise repeat thousands of times.
  const redactionPatterns = loadImportRedactionPatterns(opts.userPatternsPath);

  // Resolve the page-size gate once for the whole run. Rendering must target
  // the same effective content_sanity.bytes_block that importFromContent will
  // enforce, including DB-plane overrides; otherwise a supported lower block
  // threshold can turn transcript parts into unchunked embed-skip pages.
  const baseConfig = loadConfig();
  let effectiveConfig = baseConfig;
  try {
    effectiveConfig = await loadConfigWithEngine(engine, baseConfig);
  } catch {
    // Match importFromContent's fail-open config-lift behavior: file/env
    // values remain authoritative when the DB plane is temporarily absent.
  }
  const contentSanityBlockBytes =
    effectiveConfig?.content_sanity?.bytes_block ?? DEFAULT_BYTES_BLOCK;

  const total = opts.paths.length;
  let done = 0;
  let newWorkSessions = 0;

  files: for (const path of opts.paths) {
    if (limitTruncated) break;
    if (opts.signal?.aborted) {
      result.cleanScan = false;
      aborted = true;
      break;
    }
    const logicalSourcePath = opts.logicalSourcePathByInput?.get(path) ?? path;
    // Paths appear in CLI/connector results and progress. Scrub them with the
    // same policy as persisted metadata; parsing still uses the original.
    const displayPath = redactTranscriptString(logicalSourcePath, redactionPatterns).text;
    const fileOutcome: IngestFileOutcome = {
      path: displayPath,
      sessions: [],
      skippedLines: 0,
      drift: false,
      truncated: false,
    };
    result.files.push(fileOutcome);

    const detected = detectAdapter(path, {
      explicitFormat: opts.format,
      adapters: opts.adapters,
    });
    if (!detected.ok) {
      fileOutcome.error =
        detected.reason === 'unknown_format'
          ? `unknown format (tried: ${detected.tried.join(', ')}); pass an explicit format flag`
          : detected.reason;
      result.erroredFiles++;
      result.cleanScan = false;
      done++;
      opts.onFileDone?.(done, total, displayPath);
      continue;
    }
    fileOutcome.format = detected.adapter.format;
    const privateArchiveRoot = opts.archiveSource
      ? (opts.archiveRoot ?? transcriptSourceArchiveRoot())
      : undefined;

    // Raw/source evidence is an EXPLICIT host-local lane. Archive before the
    // adapter reads (and before connector spools can be pruned), so the digest
    // refers to the exact bytes that were offered for parsing. A failed
    // archive freezes the watermark and prevents a derived page from landing
    // without the requested evidence object.
    let archivedSource: TranscriptSourceArchiveResult | undefined;
    let archiveReceiptWriter: TranscriptArchiveReceiptWriter | undefined;
    let sourceArchive: TranscriptSourceArchiveReceipt | undefined;
    if (opts.archiveSource) {
      if (opts.dryRun) {
        fileOutcome.sourceArchive = { requested: true, status: 'planned' };
        result.sourceArchives.planned++;
      } else {
        try {
          // Hermes' normal parser intentionally includes live SQLite WAL/SHM
          // sidecars. A single-file receipt could not honestly cover those
          // bytes, so require a checkpointed/quiescent DB for this evidence
          // lane. The immutable main-DB object is then both archived and
          // parsed, binding the digest to the derived projection.
          if (
            detected.adapter.format === 'hermes' &&
            (existsSync(`${path}-wal`) || existsSync(`${path}-shm`))
          ) {
            throw new Error(
              'Hermes source has SQLite WAL/SHM sidecars; stop/checkpoint Hermes and retry so the byte-exact archive covers every parsed byte',
            );
          }
          const archived = archiveTranscriptSource(path, {
            root: opts.archiveRoot,
            maxBytes: opts.maxBytes,
            signal: opts.signal,
          });
          archivedSource = archived;
          sourceArchive = {
            version: archived.version,
            semantics: archived.semantics,
            sha256: archived.sha256,
            bytes: archived.bytes,
            status: archived.status,
          };
          archiveReceiptWriter = createTranscriptArchiveReceiptWriter(archived, {
            root: opts.archiveRoot,
          });
          // Persist a recovery manifest BEFORE parsing. A zero-session or
          // parser-drifted object remains attributable after a connector
          // spool is pruned and can be reprocessed by a newer adapter.
          const fileReceipt = archiveReceiptWriter.writeFile({
              sourceId: opts.sourceId,
              format: detected.adapter.format,
              sourcePath: logicalSourcePath,
              projectionVersion: TRANSCRIPT_IMPORT_VERSION,
            });
          fileOutcome.sourceArchive = {
            requested: true,
            ...sourceArchive,
            fileReceiptKey: fileReceipt.receiptKey,
          };
          result.sourceArchives[archived.status]++;
        } catch (err) {
          if (opts.signal?.aborted) {
            result.cleanScan = false;
            aborted = true;
            break files;
          }
          fileOutcome.error = `source archive failed: ${logicalSourceError(
            err,
            archivedSource,
            privateArchiveRoot,
            [path, logicalSourcePath],
            displayPath,
          )}`;
          result.erroredFiles++;
          result.cleanScan = false;
          done++;
          opts.onFileDone?.(done, total, displayPath);
          continue;
        }
      }
    }

    // Parse the committed immutable evidence object whenever archival is on:
    // the receipt and the projection can never refer to different revisions
    // of a live/appending source. `sourcePath` remains the logical provenance
    // and fallback-identity input; adapters must read bytes only from arg 1.
    const parsePath = archivedSource?.objectPath ?? path;
    const gen = archivedSource || opts.maxBytes != null || logicalSourcePath !== path
      ? detected.adapter.parse(parsePath, {
          ...(opts.maxBytes != null ? { maxBytes: opts.maxBytes } : {}),
          ...(archivedSource || logicalSourcePath !== path
            ? { sourcePath: logicalSourcePath }
            : {}),
        })
      : detected.adapter.parse(path);
    let generatorFinished = false;
    let runAbortError: Error | undefined;
    try {
      throwIfTranscriptIngestAborted(opts.signal);
      let step = await gen.next();
      throwIfTranscriptIngestAborted(opts.signal);
      while (!step.done) {
        if (limitTruncated) {
          // Stop consuming; the generator's finally blocks clean up.
          await gen.return?.(undefined as never);
          generatorFinished = true;
          break;
        }
        const session = step.value;
        throwIfTranscriptIngestAborted(opts.signal);
        // Defense-in-depth for third-party/test adapters that echo their read
        // path instead of honoring ParseSessionsOpts.sourcePath. Private
        // archive object paths must never enter pages or raw_data.
        if (archivedSource && session.meta.raw) {
          const sanitizedRaw: Record<string, unknown> = {};
          for (const [key, value] of Object.entries(session.meta.raw)) {
            sanitizedRaw[key] =
              typeof value === 'string' && value === archivedSource.objectPath
                ? logicalSourcePath
                : value;
          }
          if ('source_path' in sanitizedRaw) sanitizedRaw.source_path = logicalSourcePath;
          session.meta.raw = sanitizedRaw;
        }
        const archiveReceiptCoords = {
          sourceId: opts.sourceId,
          format: session.meta.harness,
          sessionId: session.meta.sessionId,
          projectionVersion: TRANSCRIPT_IMPORT_VERSION,
        } as const;
        const archiveReceiptKey = transcriptArchiveReceiptKey(archiveReceiptCoords);
        if (archivedSource) {
          try {
            throwIfTranscriptIngestAborted(opts.signal);
            archiveReceiptWriter!.writeSession(archiveReceiptCoords);
          } catch (err) {
            throw new Error(
              `source archive receipt failed: ${logicalSourceError(
                err,
                archivedSource,
                privateArchiveRoot,
                [path, logicalSourcePath],
                displayPath,
              )}`,
            );
          }
        }
        result.sessionsSeen++;
        // Progress/output is observable before redaction; expose only the
        // stable hash suffix here so a secret-shaped native id cannot leak.
        opts.onSession?.(transcriptSlugId(session.meta.sessionId));
        throwIfTranscriptIngestAborted(opts.signal);
        const lastTs = lastMessageTs(session.messages);
        if (lastTs && lastTs > result.maxSessionTs) result.maxSessionTs = lastTs;

        if (opts.sinceIso && lastTs && lastTs <= opts.sinceIso) {
          result.sessionsFiltered++;
          step = await gen.next();
          continue;
        }
        // The limit counts NEW WORK only (sessions with a non-skipped part).
        // Counting hash-skipped re-scans would make batched backfill loop
        // over the same already-imported prefix forever: every run would
        // burn the limit on free re-scans and truncate before new sessions.
        if (opts.limit !== undefined && newWorkSessions >= opts.limit) {
          limitTruncated = true;
          result.cleanScan = false;
          await gen.return?.(undefined as never);
          generatorFinished = true;
          break;
        }

        const outcome: IngestSessionOutcome = {
          sessionId: transcriptSlugId(session.meta.sessionId),
          harness: session.meta.harness,
          baseSlug: '',
          parts: 0,
          statuses: [],
          redactions: 0,
          imperatives: 0,
        };
        fileOutcome.sessions.push(outcome);

        try {
          throwIfTranscriptIngestAborted(opts.signal);
          const redacted = redactSession(session, {
            userPatternsPath: opts.userPatternsPath,
            patterns: redactionPatterns,
          });
          outcome.sessionId = redacted.session.meta.sessionId;
          outcome.redactions = redacted.redactionCount;
          outcome.imperatives = redacted.imperativesFlagged;
          const rendered = renderSessionParts(redacted, {
            sourcePath: logicalSourcePath,
            declaredTransformations: detected.adapter.declaredTransformations,
            archiveSourceRequested: opts.archiveSource === true,
            sourceArchive,
            archiveReceiptKey,
            contentSanityBlockBytes,
          });
          outcome.baseSlug = rendered.baseSlug;
          outcome.parts = rendered.parts.length;
          // Every built-in adapter places its logical source path in flat raw
          // metadata, which redactSession has already secret/user-pattern
          // scrubbed. Reuse only that redacted copy for MCP-visible page
          // provenance; never persist the original input path directly. A
          // third-party adapter that omits source_path gets no source_uri.
          const redactedSourceUri =
            typeof redacted.session.meta.raw?.source_path === 'string'
              ? redacted.session.meta.raw.source_path
              : undefined;

          if (opts.dryRun) {
            outcome.statuses = rendered.parts.map(() => 'planned' as const);
            result.pages.planned += rendered.parts.length;
          } else {
            // Resolve the whole session by its external-id namespace BEFORE
            // any page mutation. Released v1 could leave p1 under a historical
            // slug and p2 under a newly proposed title/date family; generic
            // duplicate lookup returns only one row and cannot safely heal or
            // reconcile that topology.
            const slugDir = rendered.baseSlug.slice(0, rendered.baseSlug.lastIndexOf('/') + 1);
            const existingParts = await loadTranscriptPartIdentities(engine, {
              sourceId: opts.sourceId,
              identityBase: rendered.identityBase,
              harness: session.meta.harness,
              slugDir,
              slugId: transcriptSlugId(redacted.identitySessionId),
            });
            throwIfTranscriptIngestAborted(opts.signal);
            const resolvedBaseSlug = existingParts.get(1) ?? rendered.baseSlug;
            const canonicalTargets = new Map(
              rendered.parts.map((part) => [
                part.part,
                part.part === 1 ? resolvedBaseSlug : `${resolvedBaseSlug}-p${part.part}`,
              ]),
            );

            // Fail closed before content writes if a canonical destination is
            // occupied by another page. A same-identity tombstone can be
            // revived normally; when an active legacy claimant also exists,
            // remove only that strictly validated tombstone so updateSlug can
            // preserve the active page id and all of its derived relations.
            const duplicateTombstones: string[] = [];
            for (const part of rendered.parts) {
              const targetSlug = canonicalTargets.get(part.part)!;
              const occupant = await engine.getPage(targetSlug, {
                sourceId: opts.sourceId,
                includeDeleted: true,
              });
              throwIfTranscriptIngestAborted(opts.signal);
              if (!occupant) continue;
              if (!pageOwnsRenderedPart(occupant, part, session.meta.harness)) {
                throw new Error(
                  `canonical transcript target is occupied for ${rendered.identityBase}-p${part.part}; refusing to overwrite it`,
                );
              }
              const existingSlug = existingParts.get(part.part);
              if (occupant.deleted_at) {
                if (existingSlug && existingSlug !== targetSlug) {
                  duplicateTombstones.push(targetSlug);
                }
              } else if (existingSlug !== targetSlug) {
                throw new Error(
                  `duplicate transcript identity for ${rendered.identityBase}-p${part.part}; refusing to choose a page`,
                );
              }
            }
            for (const tombstone of duplicateTombstones) {
              throwIfTranscriptIngestAborted(opts.signal);
              await engine.deletePage(tombstone, { sourceId: opts.sourceId });
              throwIfTranscriptIngestAborted(opts.signal);
            }

            for (const part of rendered.parts) {
              try {
                throwIfTranscriptIngestAborted(opts.signal);
                const targetSlug = canonicalTargets.get(part.part)!;
                const existingSlug = existingParts.get(part.part);
                const importOpts = {
                  noEmbed: !opts.embed,
                  sourceId: opts.sourceId,
                  activePack: opts.activePack,
                  source_kind: `transcript:${session.meta.harness}`,
                  ...(redactedSourceUri ? { source_uri: redactedSourceUri } : {}),
                  ingested_via: 'cli:transcripts-ingest',
                };
                let r = await importFromContent(
                  engine,
                  existingSlug ?? targetSlug,
                  part.content,
                  importOpts,
                );

                const recordPartResult = (): string => {
                  outcome.statuses.push(r.status);
                  if (r.status === 'imported') result.pages.imported++;
                  else if (r.status === 'skipped') result.pages.skipped++;
                  else result.pages.errored++;
                  const actualSlug = r.slug || targetSlug;
                  result.slugsTouched.push(actualSlug);
                  return actualSlug;
                };

                // An import may have committed before its awaiting caller saw
                // cancellation. Account for that partial progress, but never
                // begin the cross-slug update as a second mutation.
                if (opts.signal?.aborted) {
                  recordPartResult();
                  throwIfTranscriptIngestAborted(opts.signal);
                }

                const importedAt = existingSlug ?? targetSlug;
                if ((r.slug || importedAt) !== importedAt) {
                  throw new Error(
                    `transcript identity changed during import for ${part.frontmatterId}; refusing an ambiguous migration`,
                  );
                }
                if (r.status !== 'error' && existingSlug && existingSlug !== targetSlug) {
                  // Refresh privacy/projection content at the existing slug
                  // first, then atomically rename the SAME page row. This
                  // preserves page_id, chunks, tags, links, timeline, versions,
                  // and any other page-id relations. A crash before rename is
                  // privacy-fresh; a crash after rename is already canonical.
                  throwIfTranscriptIngestAborted(opts.signal);
                  const moved = await engine.updateSlug(existingSlug, targetSlug, {
                    sourceId: opts.sourceId,
                  });
                  if (moved !== 1) {
                    throw new Error(
                      `transcript part migration moved ${moved} rows for ${part.frontmatterId}; expected exactly one`,
                    );
                  }
                  const verified = await engine.getPage(targetSlug, { sourceId: opts.sourceId });
                  if (!verified || !pageOwnsRenderedPart(verified, part, session.meta.harness)) {
                    throw new Error(
                      `transcript part migration verification failed for ${part.frontmatterId}`,
                    );
                  }
                  r = {
                    ...r,
                    slug: targetSlug,
                    // A rename is real session work even when the refreshed
                    // body hash-skipped; keep --limit accounting honest.
                    status: r.status === 'skipped' ? 'imported' : r.status,
                  };
                }
                recordPartResult();
                throwIfTranscriptIngestAborted(opts.signal);
              } catch (err) {
                if (err instanceof AbortError) throw err;
                if (isPerSessionImportError(err)) throw err; // → per-session catch
                const e = new Error(
                  `${RUN_ABORT_MARKER}: import integrity failure on ${part.slug}: ${
                    err instanceof Error ? err.message : String(err)
                  }`,
                );
                (e as { cause?: unknown }).cause = err;
                throw e;
              }
            }
            outcome.baseSlug = resolvedBaseSlug;

            // importFromContent RETURNS status 'error' (it does not throw)
            // for e.g. frontmatter-parse failures. A page that never landed
            // is a session error and must freeze the watermark — otherwise
            // a since-last run permanently skips content that never imported.
            if (outcome.statuses.includes('error')) {
              throw new Error(
                `page import returned error status for session ${outcome.sessionId}`,
              );
            }

            const allSkipped =
              outcome.statuses.length > 0 && outcome.statuses.every((s) => s === 'skipped');
            if (!allSkipped) newWorkSessions++;

            // Session metadata rides the base page's raw_data — the REDACTED
            // copy, never the original (secrets in titles/cwd would otherwise
            // bypass the page-body redaction). On all-skipped re-runs the
            // write is HEALED, not assumed: a prior run can have committed
            // the pages and then died before putRawData, and hash-skips
            // would otherwise make that hole permanent.
            if (redacted.session.meta.raw) {
              try {
                throwIfTranscriptIngestAborted(opts.signal);
                const rawSource = `transcript:${session.meta.harness}`;
                // Skipped re-runs COMPARE, never assume: existence alone is
                // not freshness — a private pattern added AFTER the first
                // import must refresh the stored copy, and a prior run can
                // have died before this write. Content-equal rows skip the
                // write so healthy re-runs stay write-free.
                let needsRaw = true;
                if (allSkipped) {
                  const existing = await engine.getRawData(resolvedBaseSlug, rawSource, {
                    sourceId: opts.sourceId,
                  });
                  throwIfTranscriptIngestAborted(opts.signal);
                  needsRaw =
                    existing.length === 0 ||
                    JSON.stringify(existing[0].data) !== JSON.stringify(redacted.session.meta.raw);
                }
                if (needsRaw) {
                  throwIfTranscriptIngestAborted(opts.signal);
                  await engine.putRawData(resolvedBaseSlug, rawSource, redacted.session.meta.raw, {
                    sourceId: opts.sourceId,
                  });
                }
              } catch (err) {
                if (err instanceof AbortError) throw err;
                const e = new Error(
                  `${RUN_ABORT_MARKER}: putRawData failed for ${resolvedBaseSlug}: ${
                    err instanceof Error ? err.message : String(err)
                  }`,
                );
                (e as { cause?: unknown }).cause = err;
                throw e;
              }
            }

            // Identity reconciliation: a session that shrank/re-split OR a
            // released-v1 title/date transition can leave higher parts outside
            // the resolved slug family. Enumerate by the stable per-session
            // external-id prefix, not by slug, then delete every validated
            // stale higher part and verify expected parts converged. This runs
            // on all-skipped re-runs, too: a prior run can have died between a
            // refreshed legacy page and its canonical rename.
            throwIfTranscriptIngestAborted(opts.signal);
            const reconciledParts = await loadTranscriptPartIdentities(engine, {
              sourceId: opts.sourceId,
              identityBase: rendered.identityBase,
              harness: session.meta.harness,
              slugDir,
              slugId: transcriptSlugId(redacted.identitySessionId),
            });
            throwIfTranscriptIngestAborted(opts.signal);
            for (const [num, slug] of reconciledParts) {
              const canonicalSlug = canonicalTargets.get(num);
              if (num > rendered.parts.length) {
                throwIfTranscriptIngestAborted(opts.signal);
                await engine.deletePage(slug, { sourceId: opts.sourceId });
                result.partsDeleted++;
                throwIfTranscriptIngestAborted(opts.signal);
              } else if (slug !== canonicalSlug) {
                throw new Error(
                  `transcript identity failed to converge for ${rendered.identityBase}-p${num}`,
                );
              }
            }
          }
          result.sessionsImported++;
          result.redactions += outcome.redactions;
          result.imperatives += outcome.imperatives;
        } catch (err) {
          if (err instanceof AbortError) throw err;
          if (err instanceof Error && err.message.startsWith(RUN_ABORT_MARKER)) throw err;
          outcome.error = logicalSourceError(
            err,
            archivedSource,
            privateArchiveRoot,
            [path, logicalSourcePath],
            displayPath,
          );
          result.sessionsErrored++;
          result.cleanScan = false;
        }

        throwIfTranscriptIngestAborted(opts.signal);
        step = await gen.next();
        throwIfTranscriptIngestAborted(opts.signal);
      }
      if (step.done) generatorFinished = true;
      if (step.done && step.value) {
        const diag = step.value;
        fileOutcome.skippedLines = diag.skippedLines;
        if (diag.bytesRead > 0 && diag.sessions === 0) {
          fileOutcome.drift = true;
          result.driftFiles++;
          // A drifting file may hold sessions a fixed parser will surface
          // later (torn hermes copy, transient format break) — the shared
          // watermark must not advance past it.
          result.cleanScan = false;
        }
        if (diag.skippedLines > 0) {
          // Malformed lines can be DROPPED RECORDS (an actively-appended
          // file read mid-write, corruption) — freeze the watermark so a
          // later repair with an older timestamp is still picked up.
          // Re-scans stay cheap via content-hash skip.
          result.cleanScan = false;
        }
        if (diag.truncated) {
          // A bounded read (codex head+tail over an over-budget rollout)
          // skipped a window of the file — advancing the since-watermark
          // over that unscanned window would drop its sessions permanently.
          fileOutcome.truncated = true;
          result.truncatedFiles++;
          result.cleanScan = false;
        }
      }
    } catch (err) {
      if (err instanceof AbortError) {
        aborted = true;
        result.cleanScan = false;
      } else if (err instanceof Error && err.message.startsWith(RUN_ABORT_MARKER)) {
        runAbortError = err;
      } else {
        fileOutcome.error = logicalSourceError(
          err,
          archivedSource,
          privateArchiveRoot,
          [path, logicalSourcePath],
          displayPath,
        );
        result.erroredFiles++;
        result.cleanScan = false;
      }
    } finally {
      if (!generatorFinished) {
        try {
          await gen.return?.(undefined as never);
          generatorFinished = true;
        } catch (closeErr) {
          // Preserve the integrity error that caused a run-level abort. On a
          // normal adapter failure, surface cleanup failure without double-
          // counting a file error already recorded above.
          if (!aborted && !runAbortError && !fileOutcome.error) {
            fileOutcome.error = logicalSourceError(
              closeErr,
              archivedSource,
              privateArchiveRoot,
              [path, logicalSourcePath],
              displayPath,
            );
            result.erroredFiles++;
            result.cleanScan = false;
          }
        }
      }
    }
    if (runAbortError) throw runAbortError;
    if (aborted) break;

    done++;
    opts.onFileDone?.(done, total, displayPath);
  }

  if (opts.dryRun) result.cleanScan = false; // dry-runs never advance watermarks
  return result;
}
