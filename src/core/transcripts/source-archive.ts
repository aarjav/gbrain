/**
 * Byte-exact transcript source archive.
 *
 * Searchable transcript pages are deliberately redacted and adapter-normalized.
 * When an operator explicitly opts in, this module preserves the input file as
 * a separate content-addressed evidence object under the private gbrain home.
 * The object tree is outside every brain repository and has no MCP/raw_data/
 * search surface. Derived pages carry only stable archive semantics and an
 * opaque logical receipt key; revision digest/size stay in private receipts
 * and local ingest outcomes so sibling changes do not churn page hashes.
 *
 * The raw-evidence / derived-projection split is informed by MemPalace's
 * MIT-licensed sweeper and source-adapter RFC; this is an independent
 * TypeScript implementation using gbrain's storage and privacy conventions.
 */

import {
  chmodSync,
  closeSync,
  constants,
  existsSync,
  fchmodSync,
  fstatSync,
  fsyncSync,
  lstatSync,
  mkdirSync,
  openSync,
  readSync,
  readdirSync,
  realpathSync,
  renameSync,
  rmSync,
  writeSync,
} from 'node:fs';
import { createHash, randomBytes } from 'node:crypto';
import { dirname, isAbsolute, join, parse, relative, resolve, sep } from 'node:path';
import { resolveGbrainHome } from '../gbrain-home.ts';

export const TRANSCRIPT_SOURCE_ARCHIVE_VERSION = 1;
export const TRANSCRIPT_SOURCE_ARCHIVE_SEMANTICS = 'byte_exact_input_file' as const;
/**
 * Default source-object ceiling. The archive is deliberately bounded
 * independently of adapter parsing so an opt-in snapshot cannot fill the
 * host disk before an adapter applies its own format-specific limit.
 */
export const TRANSCRIPT_SOURCE_ARCHIVE_MAX_BYTES = 512 * 1024 * 1024;
/** Crash-orphan staging files older than this are safe to reap on next use. */
export const TRANSCRIPT_ARCHIVE_STAGING_STALE_MS = 24 * 60 * 60 * 1000;

export interface TranscriptSourceArchiveReceipt {
  version: typeof TRANSCRIPT_SOURCE_ARCHIVE_VERSION;
  semantics: typeof TRANSCRIPT_SOURCE_ARCHIVE_SEMANTICS;
  sha256: string;
  bytes: number;
  status: 'stored' | 'existing';
}

/** Internal/local result. `objectPath` must never be copied into page data. */
export interface TranscriptSourceArchiveResult extends TranscriptSourceArchiveReceipt {
  objectPath: string;
}

export interface ArchiveTranscriptSourceOpts {
  /** Test seam only. Production callers use the private gbrain-home root. */
  root?: string;
  /** Archive-specific byte ceiling; defaults to TRANSCRIPT_SOURCE_ARCHIVE_MAX_BYTES. */
  maxBytes?: number;
  /** Cooperative cancellation checked before commit and between copy chunks. */
  signal?: AbortSignal;
}

const COPY_BUFFER_BYTES = 1024 * 1024;

export function transcriptSourceArchiveRoot(): string {
  // Root computation must be read-only. In particular, do not chmod or create
  // a possibly symlinked GBRAIN_HOME before the private-dir validator runs.
  return join(resolveGbrainHome(), 'archives', 'transcripts', 'v1');
}

function pathIsAtOrBelow(root: string, candidate: string): boolean {
  const rel = relative(root, candidate);
  return rel === '' || (!isAbsolute(rel) && rel !== '..' && !rel.startsWith(`..${sep}`));
}

/**
 * True when a path names the transcript source archive or anything below it.
 *
 * Both lexical and real paths are checked: the lexical check blocks a missing
 * or not-yet-created archive object, while the real-path check catches an
 * otherwise innocuous-looking parent symlink that resolves into the archive.
 * This helper performs no filesystem writes.
 */
export function isTranscriptSourceArchivePath(
  candidatePath: string,
  opts: { root?: string } = {},
): boolean {
  const archiveRoot = resolve(opts.root ?? transcriptSourceArchiveRoot());
  const candidate = resolve(candidatePath);
  if (pathIsAtOrBelow(archiveRoot, candidate)) return true;

  try {
    const realRoot = realpathSync(archiveRoot);
    const realCandidate = realpathSync(candidate);
    return pathIsAtOrBelow(realRoot, realCandidate);
  } catch {
    // A missing/unreadable path cannot provide a real-path alias. The lexical
    // comparison above still rejects paths spelled beneath the archive root.
    return false;
  }
}

function currentUid(): number | undefined {
  return typeof process.getuid === 'function' ? process.getuid() : undefined;
}

/** Reject an archive rooted inside a git worktree: source sync must never see it. */
function assertOutsideGitTree(path: string): void {
  let cur = resolve(path);
  const root = parse(cur).root;
  while (true) {
    if (existsSync(join(cur, '.git'))) {
      throw new Error(`transcript source archive must be outside a git worktree: ${path}`);
    }
    if (cur === root) break;
    cur = dirname(cur);
  }
}

/** Reject symlink components, then create/tighten one owner-private directory. */
/** Internal archive-tree primitive shared by evidence-object receipt writers. */
export function ensureTranscriptArchivePrivateDir(path: string): void {
  const absolute = resolve(path);
  if (!isAbsolute(absolute)) throw new Error('transcript source archive root must be absolute');

  // Check every component that already exists BEFORE recursive mkdir can
  // follow it. The archive's digest-only children must never be redirected.
  const root = parse(absolute).root;
  const rel = absolute.slice(root.length).split(/[/\\]+/).filter(Boolean);
  let cur = root;
  for (const segment of rel) {
    cur = join(cur, segment);
    if (!existsSync(cur)) continue;
    const st = lstatSync(cur);
    if (st.isSymbolicLink()) throw new Error(`symlink component in transcript source archive: ${cur}`);
    if (!st.isDirectory()) throw new Error(`non-directory component in transcript source archive: ${cur}`);
  }

  mkdirSync(absolute, { recursive: true, mode: 0o700 });
  const st = lstatSync(absolute);
  if (st.isSymbolicLink() || !st.isDirectory()) {
    throw new Error(`unsafe transcript source archive directory: ${absolute}`);
  }
  const uid = currentUid();
  if (uid !== undefined && st.uid !== uid) {
    throw new Error(`transcript source archive is not owned by the current user: ${absolute}`);
  }
  chmodSync(absolute, 0o700);
}

function archiveOpenFlags(write = false): number {
  const noFollow = typeof constants.O_NOFOLLOW === 'number' ? constants.O_NOFOLLOW : 0;
  return write
    ? constants.O_WRONLY | constants.O_CREAT | constants.O_EXCL | noFollow
    : constants.O_RDONLY | noFollow;
}

function validateRegularFile(fd: number, label: string): ReturnType<typeof fstatSync> {
  const st = fstatSync(fd);
  if (!st.isFile()) throw new Error(`${label} is not a regular file`);
  return st;
}

/** Hash and validate one immutable archive object through a no-follow fd. */
function throwIfArchiveAborted(signal?: AbortSignal): void {
  if (signal?.aborted) throw new Error('transcript source archive aborted');
}

export function inspectTranscriptArchiveObject(
  path: string,
  opts: { signal?: AbortSignal } = {},
): { sha256: string; bytes: number } {
  throwIfArchiveAborted(opts.signal);
  const fd = openSync(path, archiveOpenFlags(false));
  try {
    const st = validateRegularFile(fd, 'existing transcript archive object');
    if (st.nlink !== 1) throw new Error(`unsafe hard-linked transcript archive object: ${path}`);
    const hash = createHash('sha256');
    const buf = Buffer.allocUnsafe(COPY_BUFFER_BYTES);
    let bytes = 0;
    while (true) {
      throwIfArchiveAborted(opts.signal);
      const n = readSync(fd, buf, 0, buf.length, null);
      if (n === 0) break;
      hash.update(buf.subarray(0, n));
      bytes += n;
    }
    return { sha256: hash.digest('hex'), bytes };
  } finally {
    closeSync(fd);
  }
}

function directoryFsyncUnsupported(err: unknown): boolean {
  const code = (err as NodeJS.ErrnoException | undefined)?.code;
  if (code === 'EINVAL' || code === 'ENOSYS' || code === 'ENOTSUP' || code === 'EOPNOTSUPP') {
    return true;
  }
  // Windows may reject opening/fsyncing directories even though file fsync is
  // supported. Do not turn that platform limitation into a false archive
  // failure, but never swallow these permission errors on Unix.
  return (
    process.platform === 'win32' &&
    (code === 'EACCES' || code === 'EPERM' || code === 'EISDIR')
  );
}

/** Fsync a committed object's directory; unexpected I/O failures are fatal. */
export function fsyncArchiveDirectory(
  path: string,
  sync: (fd: number) => void = fsyncSync,
): void {
  let fd: number | undefined;
  try {
    fd = openSync(path, constants.O_RDONLY);
    sync(fd);
  } catch (err) {
    if (!directoryFsyncUnsupported(err)) throw err;
  } finally {
    if (fd !== undefined) closeSync(fd);
  }
}

/**
 * Remove only old, strictly named staging objects. Fresh files may belong to
 * a concurrent archiver and are never touched. Symlinks are unlinked rather
 * than followed; foreign/non-regular filesystem entries fail closed.
 */
export function pruneStaleTranscriptArchiveStaging(
  stagingDir: string,
  opts: { nowMs?: number; staleMs?: number } = {},
): number {
  const nowMs = opts.nowMs ?? Date.now();
  const staleMs = opts.staleMs ?? TRANSCRIPT_ARCHIVE_STAGING_STALE_MS;
  if (!Number.isFinite(staleMs) || staleMs < 0) {
    throw new Error('transcript archive staging staleMs must be non-negative');
  }
  const uid = currentUid();
  let removed = 0;
  for (const name of readdirSync(stagingDir)) {
    if (!/^object-\d+-[a-f0-9]{24}\.tmp$/.test(name)) continue;
    const candidate = join(stagingDir, name);
    try {
      const st = lstatSync(candidate);
      if (nowMs - st.mtimeMs < staleMs) continue;
      if (st.isSymbolicLink()) {
        rmSync(candidate, { force: true });
        removed++;
        continue;
      }
      if (!st.isFile() || st.nlink !== 1 || (uid !== undefined && st.uid !== uid)) continue;
      rmSync(candidate, { force: true });
      removed++;
    } catch (err) {
      // Another archiver may have reaped the same stale name after readdir.
      if ((err as NodeJS.ErrnoException | undefined)?.code !== 'ENOENT') throw err;
    }
  }
  if (removed > 0) fsyncArchiveDirectory(stagingDir);
  return removed;
}

function archiveMaxBytes(value: number | undefined): number {
  const maxBytes = value ?? TRANSCRIPT_SOURCE_ARCHIVE_MAX_BYTES;
  if (!Number.isSafeInteger(maxBytes) || maxBytes < 0) {
    throw new Error('transcript source archive maxBytes must be a non-negative safe integer');
  }
  return maxBytes;
}

/**
 * Copy one source file into the private content-addressed archive.
 *
 * The source is opened with no-follow semantics, verified regular, hashed
 * while copied, and re-statted before commit. A changed source never produces
 * a receipt for a torn revision. Existing digest objects are byte-verified,
 * making exact replays write-free while detecting archive corruption.
 */
export function archiveTranscriptSource(
  sourcePath: string,
  opts: ArchiveTranscriptSourceOpts = {},
): TranscriptSourceArchiveResult {
  throwIfArchiveAborted(opts.signal);
  const root = resolve(opts.root ?? transcriptSourceArchiveRoot());
  const maxBytes = archiveMaxBytes(opts.maxBytes);
  assertOutsideGitTree(root);

  const sourceFd = openSync(sourcePath, archiveOpenFlags(false));
  let tempFd: number | undefined;
  let tempPath: string | undefined;
  let stagingDir: string | undefined;
  try {
    const before = fstatSync(sourceFd, { bigint: true });
    if (!before.isFile()) throw new Error(`transcript source is not a regular file: ${sourcePath}`);
    if (before.size > BigInt(maxBytes)) {
      throw new Error(
        `transcript source exceeds archive byte cap: ${before.size.toString()} bytes (cap ${maxBytes})`,
      );
    }

    // Create archive directories only after the regular-file and size
    // preflight. A rejected oversized source leaves no staging/object tree.
    ensureTranscriptArchivePrivateDir(root);
    const objectsDir = join(root, 'objects');
    stagingDir = join(root, '.staging');
    ensureTranscriptArchivePrivateDir(objectsDir);
    ensureTranscriptArchivePrivateDir(stagingDir);
    pruneStaleTranscriptArchiveStaging(stagingDir);
    tempPath = join(stagingDir, `object-${process.pid}-${randomBytes(12).toString('hex')}.tmp`);

    tempFd = openSync(tempPath, archiveOpenFlags(true), 0o600);
    fchmodSync(tempFd, 0o600);
    const hash = createHash('sha256');
    const buf = Buffer.allocUnsafe(COPY_BUFFER_BYTES);
    let bytes = 0;
    while (true) {
      throwIfArchiveAborted(opts.signal);
      const n = readSync(sourceFd, buf, 0, buf.length, null);
      if (n === 0) break;
      // Re-check while streaming so a source that grows after preflight cannot
      // cross the cap before the source-stability check runs.
      if (n > maxBytes - bytes) {
        throw new Error(`transcript source exceeds archive byte cap while reading (cap ${maxBytes})`);
      }
      hash.update(buf.subarray(0, n));
      let written = 0;
      while (written < n) {
        written += writeSync(tempFd, buf, written, n - written, null);
      }
      bytes += n;
    }
    throwIfArchiveAborted(opts.signal);
    fsyncSync(tempFd);

    const after = fstatSync(sourceFd, { bigint: true });
    if (
      before.dev !== after.dev ||
      before.ino !== after.ino ||
      before.size !== after.size ||
      before.mtimeNs !== after.mtimeNs ||
      BigInt(bytes) !== after.size
    ) {
      throw new Error(`transcript source changed while it was being archived: ${sourcePath}`);
    }

    closeSync(tempFd);
    tempFd = undefined;
    const sha256 = hash.digest('hex');
    const shardDir = join(objectsDir, sha256.slice(0, 2));
    ensureTranscriptArchivePrivateDir(shardDir);
    const objectPath = join(shardDir, sha256);
    throwIfArchiveAborted(opts.signal);

    if (existsSync(objectPath)) {
      const existing = inspectTranscriptArchiveObject(objectPath, { signal: opts.signal });
      if (existing.sha256 !== sha256 || existing.bytes !== bytes) {
        throw new Error(`transcript source archive object failed integrity check: ${sha256}`);
      }
      chmodSync(objectPath, 0o600);
      rmSync(tempPath, { force: true });
      fsyncArchiveDirectory(stagingDir);
      return {
        version: TRANSCRIPT_SOURCE_ARCHIVE_VERSION,
        semantics: TRANSCRIPT_SOURCE_ARCHIVE_SEMANTICS,
        sha256,
        bytes,
        status: 'existing',
        objectPath,
      };
    }

    try {
      throwIfArchiveAborted(opts.signal);
      renameSync(tempPath, objectPath);
    } catch (err) {
      // On platforms where rename refuses to replace an existing destination,
      // two identical archivers can race between existsSync and renameSync.
      // The desired immutable object already exists: verify it rather than
      // turning one safe concurrent replay into a failed ingest.
      const code = (err as NodeJS.ErrnoException | undefined)?.code;
      const destinationMayExist = code === 'EEXIST' || code === 'EACCES' || code === 'EPERM';
      if (!destinationMayExist || !existsSync(objectPath)) throw err;
      const existing = inspectTranscriptArchiveObject(objectPath, { signal: opts.signal });
      if (existing.sha256 !== sha256 || existing.bytes !== bytes) {
        throw new Error(`transcript source archive object failed integrity check: ${sha256}`);
      }
      chmodSync(objectPath, 0o600);
      rmSync(tempPath, { force: true });
      fsyncArchiveDirectory(stagingDir);
      return {
        version: TRANSCRIPT_SOURCE_ARCHIVE_VERSION,
        semantics: TRANSCRIPT_SOURCE_ARCHIVE_SEMANTICS,
        sha256,
        bytes,
        status: 'existing',
        objectPath,
      };
    }
    chmodSync(objectPath, 0o600);
    const committed = inspectTranscriptArchiveObject(objectPath, { signal: opts.signal });
    if (committed.sha256 !== sha256 || committed.bytes !== bytes) {
      throw new Error(`transcript source archive commit failed integrity check: ${sha256}`);
    }
    fsyncArchiveDirectory(shardDir);
    fsyncArchiveDirectory(stagingDir);
    return {
      version: TRANSCRIPT_SOURCE_ARCHIVE_VERSION,
      semantics: TRANSCRIPT_SOURCE_ARCHIVE_SEMANTICS,
      sha256,
      bytes,
      status: 'stored',
      objectPath,
    };
  } finally {
    closeSync(sourceFd);
    if (tempFd !== undefined) closeSync(tempFd);
    if (tempPath !== undefined) {
      const existed = existsSync(tempPath);
      rmSync(tempPath, { force: true });
      if (existed && stagingDir !== undefined) fsyncArchiveDirectory(stagingDir);
    }
  }
}
