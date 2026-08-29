/**
 * config-keys.ts — connector config-table keys + the pure staleness gate.
 *
 * All connector knobs live in the `config` table under the `connectors.` prefix
 * (registered in KNOWN_CONFIG_KEY_PREFIXES). No secrets here — credentials are
 * file-plane only. Active watermarks are scoped by provider, source, transcript
 * projection version, and archive mode (see sync.ts for why they are NOT
 * op_checkpoint rows).
 */

import type { ConnectorProviderName } from './types.ts';
import { TRANSCRIPT_IMPORT_VERSION } from '../transcripts/version.ts';

/** Trailing gap-heal window behind the watermark, in days. */
export const DEFAULT_WINDOW_DAYS = 7;
/** Daily default cadence (OV#4): scheduled auto-sync floor, in minutes. */
export const DEFAULT_SYNC_FLOOR_MIN = 1440;
/** Doctor flags a stalled sync past this many hours (NOT the dispatch floor). */
export const DEFAULT_DOCTOR_STALE_HOURS = 72;
/** Kick off an embed backfill after a run imports at least this many pages. */
export const DEFAULT_EMBED_KICKOFF_MIN_PAGES = 25;
/**
 * Sparse retries span the 35-minute provider lock without turning ordinary
 * network/parser failures into an aggressive request loop.
 */
export const CONNECTOR_SYNC_JOB_MAX_ATTEMPTS = 3;
export const CONNECTOR_SYNC_JOB_BACKOFF_MS = 18 * 60_000;
export const CONNECTOR_SYNC_JOB_BACKOFF_JITTER = 0;

export const CONNECTORS_CONFIG_PREFIX = 'connectors.';

function assertConnectorSourceId(sourceId: string): void {
  if (!/^[a-z0-9](?:[a-z0-9-]{0,30}[a-z0-9])?$/.test(sourceId)) {
    throw new RangeError(`sourceId must be a valid source id (got ${String(sourceId)})`);
  }
}

/**
 * Connector checkpoint schema. It follows the transcript projection version
 * so a rendering-semantic upgrade cannot silently skip old conversations via
 * a watermark written for the previous projection.
 */
export const CONNECTOR_SYNC_VERSION = TRANSCRIPT_IMPORT_VERSION;

export interface ConnectorWatermarkScope {
  transcriptImportVersion: number;
  archiveSource: boolean;
  /** Target brain source. Omit only when addressing historical unscoped keys. */
  sourceId?: string;
}

export const sourceIdKey = () => 'connectors.source_id';
export const syncFloorMinKey = () => 'connectors.sync_floor_min';
export const embedKickoffMinPagesKey = () => 'connectors.embed_kickoff_min_pages';
export const doctorStaleHoursKey = () => 'connectors.doctor_stale_hours';

export const autoSyncKey = (p: ConnectorProviderName) => `connectors.${p}.auto_sync`;
export const lastSyncAtKey = (p: ConnectorProviderName, sourceId?: string) => {
  if (sourceId === undefined) return `connectors.${p}.last_sync_at`;
  assertConnectorSourceId(sourceId);
  return `connectors.${p}.last_sync_at_source_${sourceId}`;
};
export const authErrorAtKey = (p: ConnectorProviderName) => `connectors.${p}.auth_error_at`;

/**
 * Queue-level deduplication key for one connector/source/time slot.
 *
 * Keep this shared by manual `--background` submissions and autopilot so a
 * source override cannot coalesce with the configured/default brain source.
 */
export function connectorSyncJobIdempotencyKey(
  p: ConnectorProviderName,
  sourceId: string,
  slot: string,
): string {
  assertConnectorSourceId(sourceId);
  if (!slot) throw new RangeError('connector sync slot must not be empty');
  return `connector-sync:${p}:${sourceId}:${slot}`;
}
/**
 * Build the durable connector watermark key for one import semantic scope.
 *
 * v1 without source archival keeps the historical key for genuine legacy
 * callers. Every newer projection and archive mode gets a distinct scalar, so
 * the first v2 run and a later archive opt-in both perform a full backfill.
 */
export function watermarkKey(
  p: ConnectorProviderName,
  scope: ConnectorWatermarkScope,
): string {
  const version = scope.transcriptImportVersion;
  if (!Number.isSafeInteger(version) || version < 1) {
    throw new RangeError(`transcriptImportVersion must be a positive integer (got ${String(version)})`);
  }
  if (scope.sourceId !== undefined) assertConnectorSourceId(scope.sourceId);
  if (version === 1 && !scope.archiveSource && scope.sourceId === undefined) {
    return `connectors.${p}.watermark_iso`;
  }
  const mode = scope.archiveSource ? 'archived' : 'standard';
  const sourceScope = scope.sourceId === undefined ? '' : `_source_${scope.sourceId}`;
  return `connectors.${p}.watermark_v${version}_${mode}${sourceScope}_iso`;
}

/** Active watermark key for the transcript projection shipped by this build. */
export const activeWatermarkKey = (
  p: ConnectorProviderName,
  archiveSource: boolean,
  sourceId = 'default',
): string => watermarkKey(p, {
  transcriptImportVersion: CONNECTOR_SYNC_VERSION,
  archiveSource,
  sourceId,
});

/**
 * Pure staleness gate — never reads the clock (caller injects `nowMs`).
 * Returns true when a scheduled sync is due: no prior sync, or the last one is
 * older than `floorMin` minutes.
 */
export function isConnectorSyncStale(
  lastSyncAtIso: string | null | undefined,
  nowMs: number,
  floorMin: number,
): boolean {
  if (!lastSyncAtIso) return true;
  const last = Date.parse(lastSyncAtIso);
  if (!Number.isFinite(last)) return true;
  return nowMs - last >= floorMin * 60_000;
}
