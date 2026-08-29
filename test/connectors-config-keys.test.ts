/**
 * connectors-config-keys.test.ts — pure staleness gate + truthiness + key builders.
 */
import { describe, expect, test } from 'bun:test';
import {
  activeWatermarkKey,
  autoSyncKey,
  CONNECTOR_SYNC_VERSION,
  CONNECTOR_SYNC_JOB_BACKOFF_MS,
  CONNECTOR_SYNC_JOB_BACKOFF_JITTER,
  CONNECTOR_SYNC_JOB_MAX_ATTEMPTS,
  connectorSyncJobIdempotencyKey,
  isConnectorSyncStale,
  lastSyncAtKey,
  watermarkKey,
} from '../src/core/connectors/config-keys.ts';

describe('isConnectorSyncStale (pure, now injected)', () => {
  const floor = 1440; // minutes = 1 day
  const now = 10_000_000_000_000;
  test('no prior sync → stale', () => {
    expect(isConnectorSyncStale(null, now, floor)).toBe(true);
    expect(isConnectorSyncStale(undefined, now, floor)).toBe(true);
    expect(isConnectorSyncStale('not-a-date', now, floor)).toBe(true);
  });
  test('synced within the floor → NOT stale', () => {
    const recent = new Date(now - 60 * 60_000).toISOString(); // 1h ago
    expect(isConnectorSyncStale(recent, now, floor)).toBe(false);
  });
  test('synced longer than the floor → stale', () => {
    const old = new Date(now - 2 * 1440 * 60_000).toISOString(); // 2 days ago
    expect(isConnectorSyncStale(old, now, floor)).toBe(true);
  });
});

describe('key builders', () => {
  test('per-provider keys are namespaced and legacy compatibility is v1/non-archive only', () => {
    expect(autoSyncKey('chatgpt')).toBe('connectors.chatgpt.auto_sync');
    expect(lastSyncAtKey('chatgpt', 'research')).toBe(
      'connectors.chatgpt.last_sync_at_source_research',
    );
    expect(watermarkKey('claude', { transcriptImportVersion: 1, archiveSource: false }))
      .toBe('connectors.claude.watermark_iso');
    expect(watermarkKey('claude', { transcriptImportVersion: 1, archiveSource: true }))
      .toBe('connectors.claude.watermark_v1_archived_iso');
  });

  test('active v2 watermarks are separated by archive mode and target source', () => {
    expect(CONNECTOR_SYNC_VERSION).toBe(2);
    expect(activeWatermarkKey('claude', false)).toBe(
      'connectors.claude.watermark_v2_standard_source_default_iso',
    );
    expect(activeWatermarkKey('claude', true, 'research')).toBe(
      'connectors.claude.watermark_v2_archived_source_research_iso',
    );
    expect(activeWatermarkKey('claude', false, 'research')).not.toBe(
      activeWatermarkKey('claude', false, 'default'),
    );
  });

  test('invalid projection versions fail closed instead of minting ambiguous keys', () => {
    expect(() => watermarkKey('chatgpt', { transcriptImportVersion: 0, archiveSource: false })).toThrow(/positive integer/);
    expect(() => watermarkKey('chatgpt', { transcriptImportVersion: 1.5, archiveSource: false })).toThrow(/positive integer/);
    expect(() => activeWatermarkKey('chatgpt', false, '../escape')).toThrow(/valid source id/);
  });

  test('background job deduplication is scoped to the target brain source', () => {
    const slot = '2026-08-29T12';
    expect(connectorSyncJobIdempotencyKey('chatgpt', 'default', slot)).toBe(
      'connector-sync:chatgpt:default:2026-08-29T12',
    );
    expect(connectorSyncJobIdempotencyKey('chatgpt', 'research', slot)).not.toBe(
      connectorSyncJobIdempotencyKey('chatgpt', 'default', slot),
    );
    expect(() => connectorSyncJobIdempotencyKey('chatgpt', '../escape', slot))
      .toThrow(/valid source id/);
    expect(() => connectorSyncJobIdempotencyKey('chatgpt', 'default', ''))
      .toThrow(/slot must not be empty/);
  });

  test('provider-lock retries span its TTL but ordinary failures stay bounded', () => {
    expect(CONNECTOR_SYNC_JOB_MAX_ATTEMPTS).toBe(3);
    expect(CONNECTOR_SYNC_JOB_BACKOFF_MS).toBe(18 * 60_000);
    expect(CONNECTOR_SYNC_JOB_BACKOFF_JITTER).toBe(0);
    expect((CONNECTOR_SYNC_JOB_MAX_ATTEMPTS - 1) * CONNECTOR_SYNC_JOB_BACKOFF_MS)
      .toBeGreaterThan(35 * 60_000);
  });
});
