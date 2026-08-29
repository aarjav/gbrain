/**
 * Durable logical-session receipts for byte-exact transcript source objects.
 *
 * One provider export or connector spool can yield many conversations, so a
 * filesystem-path manifest is not a sufficient provenance key. Receipts are
 * instead keyed by brain source + adapter + original logical session id and
 * retain one immutable record per archived source-object revision. Only the
 * opaque key is safe to stamp on searchable pages.
 */

import {
  chmodSync,
  closeSync,
  constants,
  existsSync,
  fchmodSync,
  fstatSync,
  fsyncSync,
  openSync,
  readSync,
  renameSync,
  rmSync,
  writeSync,
} from 'node:fs';
import { createHash, randomBytes } from 'node:crypto';
import { join, resolve } from 'node:path';
import type { TranscriptFormat } from './types.ts';
import {
  ensureTranscriptArchivePrivateDir,
  fsyncArchiveDirectory,
  inspectTranscriptArchiveObject,
  TRANSCRIPT_SOURCE_ARCHIVE_SEMANTICS,
  TRANSCRIPT_SOURCE_ARCHIVE_VERSION,
  transcriptSourceArchiveRoot,
  type TranscriptSourceArchiveResult,
} from './source-archive.ts';

export const TRANSCRIPT_ARCHIVE_RECEIPT_SCHEMA = 1;
export const TRANSCRIPT_ARCHIVE_FILE_RECEIPT_SCHEMA = 1;

export interface TranscriptArchiveReceiptCoordinates {
  sourceId: string;
  format: TranscriptFormat;
  /** Original, pre-redaction logical identity; persisted only as a SHA-256. */
  sessionId: string;
  projectionVersion: number;
}

/** File-level evidence coordinates, written before an adapter is consumed. */
export interface TranscriptArchiveFileReceiptCoordinates {
  sourceId: string;
  format: TranscriptFormat;
  /** Logical input/spool path; persisted only as a SHA-256. */
  sourcePath: string;
  projectionVersion: number;
}

export interface WriteTranscriptArchiveReceiptOpts {
  /** Same test seam as archiveTranscriptSource. */
  root?: string;
}

export interface TranscriptArchiveReceiptResult {
  receiptKey: string;
  status: 'stored' | 'existing';
  /** Host-internal path. Never put this value into pages, raw_data, or output. */
  receiptPath: string;
}

export type TranscriptArchiveFileReceiptResult = TranscriptArchiveReceiptResult;

interface StoredTranscriptArchiveReceipt {
  schema: typeof TRANSCRIPT_ARCHIVE_RECEIPT_SCHEMA;
  receipt_key: string;
  archive_version: number;
  semantics: string;
  object_sha256: string;
  object_bytes: number;
  source_id_sha256: string;
  adapter: TranscriptFormat;
  session_id_sha256: string;
  projection_version: number;
}

interface StoredTranscriptArchiveFileReceipt {
  schema: typeof TRANSCRIPT_ARCHIVE_FILE_RECEIPT_SCHEMA;
  kind: 'file';
  receipt_key: string;
  archive_version: number;
  semantics: string;
  object_sha256: string;
  object_bytes: number;
  source_id_sha256: string;
  adapter: TranscriptFormat;
  source_path_sha256: string;
  projection_version: number;
}

function sha256(value: string): string {
  return createHash('sha256').update(value).digest('hex');
}

/** Stable opaque lookup key; computing it has no filesystem side effects. */
export function transcriptArchiveReceiptKey(
  coords: TranscriptArchiveReceiptCoordinates,
): string {
  return sha256(
    `gbrain-transcript-archive-receipt-v${TRANSCRIPT_ARCHIVE_RECEIPT_SCHEMA}\0` +
      `${coords.sourceId}\0${coords.format}\0${coords.sessionId}`,
  );
}

/** Stable file-level key; projection versions live in revision filenames. */
export function transcriptArchiveFileReceiptKey(
  coords: TranscriptArchiveFileReceiptCoordinates,
): string {
  return sha256(
    `gbrain-transcript-archive-file-receipt-v${TRANSCRIPT_ARCHIVE_FILE_RECEIPT_SCHEMA}\0` +
      `${coords.sourceId}\0${coords.format}\0${coords.sourcePath}`,
  );
}

function noFollowFlags(write = false): number {
  const noFollow = typeof constants.O_NOFOLLOW === 'number' ? constants.O_NOFOLLOW : 0;
  return write
    ? constants.O_WRONLY | constants.O_CREAT | constants.O_EXCL | noFollow
    : constants.O_RDONLY | noFollow;
}

function readReceipt(path: string): Buffer {
  const fd = openSync(path, noFollowFlags(false));
  try {
    const st = fstatSync(fd);
    if (!st.isFile() || st.nlink !== 1 || st.size > 16 * 1024) {
      throw new Error(`unsafe transcript archive receipt: ${path}`);
    }
    const out = Buffer.alloc(st.size);
    let offset = 0;
    while (offset < out.length) {
      const n = readSync(fd, out, offset, out.length - offset, null);
      if (n === 0) break;
      offset += n;
    }
    if (offset !== out.length) throw new Error(`short read from transcript archive receipt: ${path}`);
    return out;
  } finally {
    closeSync(fd);
  }
}

function assertProjectionVersion(version: number): void {
  if (!Number.isSafeInteger(version) || version < 1) {
    throw new Error('transcript archive receipt projectionVersion must be a positive integer');
  }
}

/** Validate every caller-supplied field and re-hash the object before linking it. */
function verifyArchivedObject(
  archived: TranscriptSourceArchiveResult,
  root: string,
): Readonly<TranscriptSourceArchiveResult> {
  if (!/^[a-f0-9]{64}$/.test(archived.sha256)) {
    throw new Error('transcript archive receipt requires a lowercase SHA-256 digest');
  }
  if (!Number.isSafeInteger(archived.bytes) || archived.bytes < 0) {
    throw new Error('transcript archive receipt requires a non-negative safe byte count');
  }
  if (
    archived.version !== TRANSCRIPT_SOURCE_ARCHIVE_VERSION ||
    archived.semantics !== TRANSCRIPT_SOURCE_ARCHIVE_SEMANTICS ||
    (archived.status !== 'stored' && archived.status !== 'existing')
  ) {
    throw new Error('transcript archive receipt carries unsupported archive semantics');
  }

  const objectDir = join(root, 'objects', archived.sha256.slice(0, 2));
  // Reject symlink/non-directory components before opening the object. This
  // also tightens owner permissions on a genuine archive tree.
  ensureTranscriptArchivePrivateDir(objectDir);
  const expectedObjectPath = join(objectDir, archived.sha256);
  if (resolve(archived.objectPath) !== resolve(expectedObjectPath)) {
    throw new Error('transcript archive receipt object is outside the selected archive root');
  }
  const verified = inspectTranscriptArchiveObject(expectedObjectPath);
  if (verified.sha256 !== archived.sha256 || verified.bytes !== archived.bytes) {
    throw new Error('transcript archive receipt object failed digest/size verification');
  }
  // Snapshot the verified coordinates. Callers cannot change a mutable result
  // object after verification and make later receipt payloads name something
  // different from the object that was actually hashed.
  return Object.freeze({ ...archived, objectPath: expectedObjectPath });
}

function writeImmutableReceipt(
  receiptDir: string,
  receiptPath: string,
  serialized: Buffer,
  integrityLabel: string,
): 'stored' | 'existing' {
  ensureTranscriptArchivePrivateDir(receiptDir);
  const verifyExisting = (): 'existing' => {
    if (!readReceipt(receiptPath).equals(serialized)) {
      throw new Error(`${integrityLabel} failed integrity check`);
    }
    chmodSync(receiptPath, 0o600);
    return 'existing';
  };
  if (existsSync(receiptPath)) return verifyExisting();

  const tempPath = join(
    receiptDir,
    `.receipt-${process.pid}-${randomBytes(12).toString('hex')}.tmp`,
  );
  let fd: number | undefined;
  try {
    fd = openSync(tempPath, noFollowFlags(true), 0o600);
    fchmodSync(fd, 0o600);
    let written = 0;
    while (written < serialized.length) {
      written += writeSync(fd, serialized, written, serialized.length - written, null);
    }
    fsyncSync(fd);
    closeSync(fd);
    fd = undefined;
    try {
      renameSync(tempPath, receiptPath);
    } catch (err) {
      const code = (err as NodeJS.ErrnoException | undefined)?.code;
      if (!['EEXIST', 'EACCES', 'EPERM'].includes(code ?? '') || !existsSync(receiptPath)) {
        throw err;
      }
      return verifyExisting();
    }

    chmodSync(receiptPath, 0o600);
    const committedFd = openSync(receiptPath, noFollowFlags(false));
    try {
      const committed = fstatSync(committedFd);
      if (!committed.isFile() || committed.nlink !== 1 || committed.size !== serialized.length) {
        throw new Error(`${integrityLabel} commit failed integrity check`);
      }
    } finally {
      closeSync(committedFd);
    }
    if (!readReceipt(receiptPath).equals(serialized)) {
      throw new Error(`${integrityLabel} failed integrity check`);
    }
    fsyncArchiveDirectory(receiptDir);
    return 'stored';
  } finally {
    if (fd !== undefined) closeSync(fd);
    rmSync(tempPath, { force: true });
  }
}

/**
 * Persist the immutable source-object link for one logical conversation.
 * The path and payload contain hashes only; raw session ids never leave the
 * caller. Identical replays are write-free and byte-verified.
 */
function writeVerifiedTranscriptArchiveReceipt(
  archived: TranscriptSourceArchiveResult,
  coords: TranscriptArchiveReceiptCoordinates,
  root: string,
): TranscriptArchiveReceiptResult {
  if (!coords.sourceId || !coords.sessionId) {
    throw new Error('transcript archive receipt requires sourceId and sessionId');
  }
  assertProjectionVersion(coords.projectionVersion);

  const receiptKey = transcriptArchiveReceiptKey(coords);
  const data: StoredTranscriptArchiveReceipt = {
    schema: TRANSCRIPT_ARCHIVE_RECEIPT_SCHEMA,
    receipt_key: receiptKey,
    archive_version: archived.version,
    semantics: archived.semantics,
    object_sha256: archived.sha256,
    object_bytes: archived.bytes,
    source_id_sha256: sha256(coords.sourceId),
    adapter: coords.format,
    session_id_sha256: sha256(coords.sessionId),
    projection_version: coords.projectionVersion,
  };
  const serialized = Buffer.from(`${JSON.stringify(data)}\n`, 'utf8');
  const receiptDir = join(root, 'receipts', receiptKey.slice(0, 2), receiptKey);
  const receiptPath = join(
    receiptDir,
    `v${coords.projectionVersion}-${archived.sha256}.json`,
  );
  const status = writeImmutableReceipt(
    receiptDir,
    receiptPath,
    serialized,
    `transcript archive receipt ${receiptKey}`,
  );
  return { receiptKey, status, receiptPath };
}

/**
 * Persist an object-to-logical-file link before parsing begins. Even if a
 * detected adapter yields zero sessions or throws, operators can find the
 * exact evidence object by adapter/source/path hashes and reprocess it later.
 */
function writeVerifiedTranscriptArchiveFileReceipt(
  archived: TranscriptSourceArchiveResult,
  coords: TranscriptArchiveFileReceiptCoordinates,
  root: string,
): TranscriptArchiveFileReceiptResult {
  if (!coords.sourceId || !coords.sourcePath) {
    throw new Error('transcript archive file receipt requires sourceId and sourcePath');
  }
  assertProjectionVersion(coords.projectionVersion);
  const receiptKey = transcriptArchiveFileReceiptKey(coords);
  const data: StoredTranscriptArchiveFileReceipt = {
    schema: TRANSCRIPT_ARCHIVE_FILE_RECEIPT_SCHEMA,
    kind: 'file',
    receipt_key: receiptKey,
    archive_version: archived.version,
    semantics: archived.semantics,
    object_sha256: archived.sha256,
    object_bytes: archived.bytes,
    source_id_sha256: sha256(coords.sourceId),
    adapter: coords.format,
    source_path_sha256: sha256(coords.sourcePath),
    projection_version: coords.projectionVersion,
  };
  const serialized = Buffer.from(`${JSON.stringify(data)}\n`, 'utf8');
  const receiptDir = join(root, 'file-receipts', receiptKey.slice(0, 2), receiptKey);
  const receiptPath = join(
    receiptDir,
    `v${coords.projectionVersion}-${archived.sha256}.json`,
  );
  const status = writeImmutableReceipt(
    receiptDir,
    receiptPath,
    serialized,
    `transcript archive file receipt ${receiptKey}`,
  );
  return { receiptKey, status, receiptPath };
}

/**
 * A receipt writer bound to one archive object that was verified exactly
 * once. Large multi-conversation exports can then write O(N) tiny receipts
 * without re-reading the entire evidence object for every session.
 */
export interface TranscriptArchiveReceiptWriter {
  writeSession(coords: TranscriptArchiveReceiptCoordinates): TranscriptArchiveReceiptResult;
  writeFile(coords: TranscriptArchiveFileReceiptCoordinates): TranscriptArchiveFileReceiptResult;
}

/** Verify one archived object and return a closure-bound receipt writer. */
export function createTranscriptArchiveReceiptWriter(
  archived: TranscriptSourceArchiveResult,
  opts: WriteTranscriptArchiveReceiptOpts = {},
): TranscriptArchiveReceiptWriter {
  const root = resolve(opts.root ?? transcriptSourceArchiveRoot());
  const verified = verifyArchivedObject(archived, root);
  return Object.freeze({
    writeSession: (coords: TranscriptArchiveReceiptCoordinates) =>
      writeVerifiedTranscriptArchiveReceipt(verified, coords, root),
    writeFile: (coords: TranscriptArchiveFileReceiptCoordinates) =>
      writeVerifiedTranscriptArchiveFileReceipt(verified, coords, root),
  });
}

/**
 * Standalone session-receipt boundary. Prefer a shared writer when one source
 * file yields multiple sessions so the evidence object is hashed only once.
 */
export function writeTranscriptArchiveReceipt(
  archived: TranscriptSourceArchiveResult,
  coords: TranscriptArchiveReceiptCoordinates,
  opts: WriteTranscriptArchiveReceiptOpts = {},
): TranscriptArchiveReceiptResult {
  return createTranscriptArchiveReceiptWriter(archived, opts).writeSession(coords);
}

/** Standalone pre-parse file-receipt boundary. */
export function writeTranscriptArchiveFileReceipt(
  archived: TranscriptSourceArchiveResult,
  coords: TranscriptArchiveFileReceiptCoordinates,
  opts: WriteTranscriptArchiveReceiptOpts = {},
): TranscriptArchiveFileReceiptResult {
  return createTranscriptArchiveReceiptWriter(archived, opts).writeFile(coords);
}
