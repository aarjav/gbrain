/**
 * Private transcript source archive: exact bytes, content-addressed replay,
 * owner-only permissions, and no-follow source/root handling.
 */

import { afterEach, describe, expect, test } from 'bun:test';
import {
  existsSync,
  lstatSync,
  mkdtempSync,
  mkdirSync,
  readFileSync,
  readdirSync,
  rmSync,
  symlinkSync,
  utimesSync,
  writeFileSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import { basename, join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { createHash } from 'node:crypto';
import {
  archiveTranscriptSource,
  fsyncArchiveDirectory,
  pruneStaleTranscriptArchiveStaging,
  isTranscriptSourceArchivePath,
  TRANSCRIPT_SOURCE_ARCHIVE_MAX_BYTES,
  TRANSCRIPT_ARCHIVE_STAGING_STALE_MS,
} from '../src/core/transcripts/source-archive.ts';
import {
  transcriptArchiveFileReceiptKey,
  transcriptArchiveReceiptKey,
  writeTranscriptArchiveFileReceipt,
  writeTranscriptArchiveReceipt,
} from '../src/core/transcripts/source-archive-receipts.ts';

const scratch: string[] = [];

function tempDir(): string {
  const dir = mkdtempSync(join(tmpdir(), 'gbrain-transcript-archive-'));
  scratch.push(dir);
  return dir;
}

afterEach(() => {
  for (const dir of scratch.splice(0)) rmSync(dir, { recursive: true, force: true });
});

describe('transcript source archive', () => {
  test('stores exact arbitrary bytes under a digest-only 0600 object', () => {
    const dir = tempDir();
    const source = join(dir, 'provider-export.jsonl');
    const bytes = Buffer.concat([
      Buffer.from('{"message":"raw evidence"}\n', 'utf8'),
      Buffer.from([0, 0xff, 0xfe, 0x80]),
    ]);
    writeFileSync(source, bytes);
    const root = join(dir, 'private-archive');

    const receipt = archiveTranscriptSource(source, { root });
    const expected = createHash('sha256').update(bytes).digest('hex');
    expect(receipt.sha256).toBe(expected);
    expect(receipt.bytes).toBe(bytes.length);
    expect(receipt.status).toBe('stored');
    expect(readFileSync(receipt.objectPath)).toEqual(bytes);
    expect(basename(receipt.objectPath)).toBe(expected);
    expect(receipt.objectPath).not.toContain('provider-export');
    expect(lstatSync(receipt.objectPath).mode & 0o777).toBe(0o600);
    expect(lstatSync(root).mode & 0o777).toBe(0o700);
    expect(readdirSync(join(root, '.staging'))).toEqual([]);
  });

  test('identical replay verifies and reuses the one content-addressed object', () => {
    const dir = tempDir();
    const source = join(dir, 'session.jsonl');
    writeFileSync(source, 'same source bytes\n');
    const root = join(dir, 'archive');
    const first = archiveTranscriptSource(source, { root });
    const second = archiveTranscriptSource(source, { root });
    expect(first.status).toBe('stored');
    expect(second.status).toBe('existing');
    expect(second.objectPath).toBe(first.objectPath);
    expect(readdirSync(join(root, 'objects', first.sha256.slice(0, 2)))).toEqual([first.sha256]);
  });

  test('next archive use reaps only stale crash-orphan staging files', () => {
    const dir = tempDir();
    const source = join(dir, 'session.jsonl');
    writeFileSync(source, 'source bytes\n');
    const root = join(dir, 'archive');
    archiveTranscriptSource(source, { root });
    const staging = join(root, '.staging');
    const stale = join(staging, `object-999999-${'a'.repeat(24)}.tmp`);
    const fresh = join(staging, `object-999998-${'b'.repeat(24)}.tmp`);
    writeFileSync(stale, 'torn raw bytes', { mode: 0o600 });
    writeFileSync(fresh, 'active raw bytes', { mode: 0o600 });
    const now = Date.now();
    utimesSync(stale, new Date(now - TRANSCRIPT_ARCHIVE_STAGING_STALE_MS - 1), new Date(now - TRANSCRIPT_ARCHIVE_STAGING_STALE_MS - 1));

    expect(pruneStaleTranscriptArchiveStaging(staging, { nowMs: now })).toBe(1);
    expect(existsSync(stale)).toBe(false);
    expect(existsSync(fresh)).toBe(true);
  });

  test('concurrent identical archivers converge on one verified object', async () => {
    const dir = tempDir();
    const source = join(dir, 'shared-session.jsonl');
    const bytes = Buffer.alloc(2 * 1024 * 1024, 0x71);
    writeFileSync(source, bytes);
    const root = join(dir, 'archive');
    const staging = join(root, '.staging');
    mkdirSync(staging, { recursive: true, mode: 0o700 });
    const crashOrphan = join(staging, `object-999999-${'c'.repeat(24)}.tmp`);
    writeFileSync(crashOrphan, 'stale torn bytes', { mode: 0o600 });
    const old = new Date(Date.now() - TRANSCRIPT_ARCHIVE_STAGING_STALE_MS - 1);
    utimesSync(crashOrphan, old, old);
    const moduleUrl = pathToFileURL(
      join(import.meta.dir, '..', 'src', 'core', 'transcripts', 'source-archive.ts'),
    ).href;
    const script = [
      `import { archiveTranscriptSource } from ${JSON.stringify(moduleUrl)};`,
      `const receipt = archiveTranscriptSource(${JSON.stringify(source)}, { root: ${JSON.stringify(root)} });`,
      'process.stdout.write(JSON.stringify(receipt));',
    ].join('\n');

    const children = [
      Bun.spawn([process.execPath, '-e', script], { stdout: 'pipe', stderr: 'pipe' }),
      Bun.spawn([process.execPath, '-e', script], { stdout: 'pipe', stderr: 'pipe' }),
    ];
    const results = await Promise.all(children.map(async (child) => ({
      exitCode: await child.exited,
      stdout: await new Response(child.stdout).text(),
      stderr: await new Response(child.stderr).text(),
    })));
    for (const result of results) {
      if (result.exitCode !== 0) throw new Error(`concurrent archiver failed: ${result.stderr}`);
    }

    const receipts = results.map((result) => JSON.parse(result.stdout) as {
      sha256: string;
      status: 'stored' | 'existing';
    });
    expect(new Set(receipts.map((receipt) => receipt.sha256)).size).toBe(1);
    expect(receipts.some((receipt) => receipt.status === 'stored')).toBe(true);
    expect(receipts.every((receipt) => receipt.status === 'stored' || receipt.status === 'existing')).toBe(true);
    const sha256 = receipts[0].sha256;
    const shard = join(root, 'objects', sha256.slice(0, 2));
    expect(readdirSync(shard)).toEqual([sha256]);
    expect(readFileSync(join(shard, sha256))).toEqual(bytes);
    expect(readdirSync(join(root, '.staging'))).toEqual([]);
  });

  test('changed input creates a new immutable digest object', () => {
    const dir = tempDir();
    const source = join(dir, 'session.jsonl');
    const root = join(dir, 'archive');
    writeFileSync(source, 'revision one\n');
    const first = archiveTranscriptSource(source, { root });
    writeFileSync(source, 'revision two\n');
    const second = archiveTranscriptSource(source, { root });
    expect(second.sha256).not.toBe(first.sha256);
    expect(readFileSync(first.objectPath, 'utf8')).toBe('revision one\n');
    expect(readFileSync(second.objectPath, 'utf8')).toBe('revision two\n');
  });

  test('durable logical-session receipts retain every archived object revision without raw ids', () => {
    const dir = tempDir();
    const source = join(dir, 'session.jsonl');
    const root = join(dir, 'archive');
    const coords = {
      sourceId: 'private-brain-source',
      format: 'codex' as const,
      sessionId: 'provider-session-secret-name',
      projectionVersion: 2,
    };

    writeFileSync(source, 'revision one\n');
    const objectOne = archiveTranscriptSource(source, { root });
    const receiptOne = writeTranscriptArchiveReceipt(objectOne, coords, { root });
    expect(receiptOne.receiptKey).toBe(transcriptArchiveReceiptKey(coords));
    expect(receiptOne.status).toBe('stored');
    expect(lstatSync(receiptOne.receiptPath).mode & 0o777).toBe(0o600);
    const storedText = readFileSync(receiptOne.receiptPath, 'utf8');
    expect(storedText).not.toContain(coords.sourceId);
    expect(storedText).not.toContain(coords.sessionId);
    expect(storedText).toContain(objectOne.sha256);

    const replay = writeTranscriptArchiveReceipt(objectOne, coords, { root });
    expect(replay.status).toBe('existing');
    expect(replay.receiptPath).toBe(receiptOne.receiptPath);

    writeFileSync(source, 'revision two\n');
    const objectTwo = archiveTranscriptSource(source, { root });
    const receiptTwo = writeTranscriptArchiveReceipt(objectTwo, coords, { root });
    expect(receiptTwo.receiptKey).toBe(receiptOne.receiptKey);
    expect(receiptTwo.receiptPath).not.toBe(receiptOne.receiptPath);
    expect(readFileSync(receiptOne.receiptPath, 'utf8')).toContain(objectOne.sha256);
    expect(readFileSync(receiptTwo.receiptPath, 'utf8')).toContain(objectTwo.sha256);
    const v3 = writeTranscriptArchiveReceipt(
      objectTwo,
      { ...coords, projectionVersion: 3 },
      { root },
    );
    expect(v3.receiptKey).toBe(receiptOne.receiptKey);
    expect(v3.receiptPath).not.toBe(receiptTwo.receiptPath);
    expect(readdirSync(join(root, 'receipts', receiptOne.receiptKey.slice(0, 2), receiptOne.receiptKey)).sort()).toEqual(
      [
        `v2-${objectOne.sha256}.json`,
        `v2-${objectTwo.sha256}.json`,
        `v3-${objectTwo.sha256}.json`,
      ].sort(),
    );
  });

  test('writes a file-level recovery receipt before any session can be parsed', () => {
    const dir = tempDir();
    const source = join(dir, 'future-format.jsonl');
    const root = join(dir, 'archive');
    writeFileSync(source, 'future provider bytes\n');
    const object = archiveTranscriptSource(source, { root });
    const coords = {
      sourceId: 'default',
      format: 'openclaw' as const,
      sourcePath: source,
      projectionVersion: 2,
    };
    const receipt = writeTranscriptArchiveFileReceipt(object, coords, { root });
    expect(receipt.receiptKey).toBe(transcriptArchiveFileReceiptKey(coords));
    expect(receipt.receiptPath).toContain('file-receipts');
    expect(readFileSync(receipt.receiptPath, 'utf8')).toContain(object.sha256);
    expect(readFileSync(receipt.receiptPath, 'utf8')).not.toContain(source);
  });

  test('receipt writers reject forged paths/digests and re-hash the object', () => {
    const dir = tempDir();
    const source = join(dir, 'session.jsonl');
    const root = join(dir, 'archive');
    writeFileSync(source, 'original bytes\n');
    const object = archiveTranscriptSource(source, { root });
    const coords = {
      sourceId: 'default',
      format: 'codex' as const,
      sessionId: 'session-1',
      projectionVersion: 2,
    };

    expect(() => writeTranscriptArchiveReceipt(
      { ...object, sha256: '../escape' },
      coords,
      { root },
    )).toThrow(/lowercase SHA-256/);

    // Same byte count, different content: a size-only check would accept it.
    writeFileSync(object.objectPath, 'tampered bytes\n');
    expect(() => writeTranscriptArchiveReceipt(object, coords, { root })).toThrow(
      /digest\/size verification/,
    );
  });

  test('rejects symlink sources and symlink archive components', () => {
    const dir = tempDir();
    const source = join(dir, 'real.jsonl');
    writeFileSync(source, '{}\n');
    const sourceLink = join(dir, 'source-link.jsonl');
    symlinkSync(source, sourceLink);
    expect(() => archiveTranscriptSource(sourceLink, { root: join(dir, 'archive-a') })).toThrow();

    const realRoot = join(dir, 'real-root');
    mkdirSync(realRoot);
    const rootLink = join(dir, 'archive-link');
    symlinkSync(realRoot, rootLink);
    expect(() => archiveTranscriptSource(source, { root: rootLink })).toThrow(/symlink/);
  });

  test('rejects an oversized source before creating any archive object or staging tree', () => {
    const dir = tempDir();
    const source = join(dir, 'oversized.jsonl');
    writeFileSync(source, Buffer.alloc(33, 0x61));
    const root = join(dir, 'archive-must-not-exist');

    expect(() => archiveTranscriptSource(source, { root, maxBytes: 32 })).toThrow(
      /exceeds archive byte cap/i,
    );
    expect(existsSync(root)).toBe(false);
    expect(TRANSCRIPT_SOURCE_ARCHIVE_MAX_BYTES).toBeGreaterThan(32);
  });

  test('archive path detection is boundary-safe and resolves parent-symlink aliases', () => {
    const dir = tempDir();
    const source = join(dir, 'session.jsonl');
    writeFileSync(source, 'private source bytes\n');
    const root = join(dir, 'archive');
    const receipt = archiveTranscriptSource(source, { root });

    expect(isTranscriptSourceArchivePath(root, { root })).toBe(true);
    expect(isTranscriptSourceArchivePath(receipt.objectPath, { root })).toBe(true);
    expect(isTranscriptSourceArchivePath(`${root}-lookalike`, { root })).toBe(false);
    expect(isTranscriptSourceArchivePath(join(dir, 'unrelated'), { root })).toBe(false);

    const alias = join(dir, 'object-alias');
    const shardDir = join(root, 'objects', receipt.sha256.slice(0, 2));
    symlinkSync(shardDir, alias);
    expect(isTranscriptSourceArchivePath(join(alias, receipt.sha256), { root })).toBe(true);
  });

  test('directory fsync ignores only unsupported-platform errors, not I/O failure', () => {
    const dir = tempDir();
    const unsupported = Object.assign(new Error('directory fsync unsupported'), { code: 'EINVAL' });
    expect(() => fsyncArchiveDirectory(dir, () => { throw unsupported; })).not.toThrow();

    const ioFailure = Object.assign(new Error('directory fsync I/O failure'), { code: 'EIO' });
    expect(() => fsyncArchiveDirectory(dir, () => { throw ioFailure; })).toThrow(/I\/O failure/);
  });
});
