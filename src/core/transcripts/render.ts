/**
 * render.ts — session → conversation page(s) for the transcripts-import lane
 * (cathedral-4).
 *
 * Pipeline per session (all BEFORE any engine write; fail-closed — a throw
 * here means the caller aborts the SESSION, never writes a partial page):
 *
 *   redact (secret-scan + user patterns + imperative count)
 *     → render body lines (imessage-slack, REAL timestamps, anchor-escape)
 *       → losslessly segment oversized messages, then split into part pages under the embed-skip
 *         threshold → frontmatter (YAML serializer, mandatory type+date).
 *
 * Body format is the conversation-parser `imessage-slack` builtin — the
 * REGEX IS SHARED (imported from builtins.ts), never re-declared: the line
 * we emit must match it (round-trip guarantee) and any BODY line that would
 * match it is escaped so hostile message content cannot forge speakers or
 * timestamps on re-parse.
 *
 * Split pages: bodies over PART_TARGET_BYTES split at rendered-block boundaries
 * with bounded OVERLAP_MESSAGES carried into the next part (cross-boundary
 * decision/answer pairs can still ground facts; extraction dedup absorbs the
 * duplicates). Splitting exists because pages over the ~500KB embed_skip
 * threshold import as zero-chunk, unsearchable pages — the 5MB import cap is
 * NOT the binding limit, embed-skip is. Part slugs: part 1 keeps the base
 * slug (stable when a session later grows into more parts); parts 2..N get
 * `-pN`. frontmatter.id is UNIQUE PER PART (`<id8>-pN`) — a shared
 * per-session id would make parts 2..N skip as cross-slug duplicates.
 */

import { safeDump } from 'js-yaml';
import { homedir } from 'node:os';
import { join } from 'node:path';
import { DEFAULT_BYTES_BLOCK } from '../content-sanity.ts';
import { redactFindings } from '../secret-scan.ts';
import { loadPatterns } from '../skillpack/harvest-lint.ts';
import { sanitizeForJsonb } from '../batch-rows.ts';
import { ensureWellFormed, truncateUtf8 } from '../text-safe.ts';
import { BUILTIN_PATTERNS } from '../conversation-parser/builtins.ts';
import type { ParsedSession, TranscriptMessage } from './types.ts';
import type { TranscriptSourceArchiveReceipt } from './source-archive.ts';
import { buildTranscriptSlug, transcriptFullId } from './types.ts';
import { TRANSCRIPT_IMPORT_VERSION } from './version.ts';

export { TRANSCRIPT_IMPORT_VERSION } from './version.ts';

// ── Shared line format (imessage-slack builtin) ─────────────────────────────

const IMESSAGE_SLACK = BUILTIN_PATTERNS.find((p) => p.id === 'imessage-slack');
if (!IMESSAGE_SLACK) {
  throw new Error('conversation-parser builtin imessage-slack is missing — render format broken');
}
/** The one anchor regex — imported from the parser, never re-declared. */
export const MESSAGE_ANCHOR_RE: RegExp = IMESSAGE_SLACK.regex;

/** Date-heading shapes some builtins treat as day boundaries — escaped too. */
const DATE_HEADING_RE = /^#{1,6}\s*\d{4}-\d{2}-\d{2}\b/;

/** The removed v1 cap, retained only as a named regression-test boundary. */
export const LEGACY_MESSAGE_CHAR_CAP = 4000;

/**
 * Part bodies target well under the embed-skip/block threshold — the tie is
 * CODE, not prose: a part page at or above the content-sanity block line
 * would import as a zero-chunk, unsearchable page, defeating the split.
 * The default is retained as an exported compatibility/debugging constant.
 * renderSessionParts derives an equal-or-smaller target from the effective
 * content_sanity.bytes_block supplied by its caller. Frontmatter is excluded
 * from the sanity byte count, so only the rendered body must fit.
 */
export const PART_TARGET_BYTES = Math.min(300 * 1024, DEFAULT_BYTES_BLOCK - 1);
/** Rendered blocks repeated at each part boundary for cross-part fact grounding. */
export const OVERLAP_MESSAGES = 2;
/** Bound repeated context so one huge message cannot make the next part oversize. */
export const PART_OVERLAP_MAX_BYTES = 32 * 1024;
/**
 * One logical message may be larger than an embeddable page. Its escaped text
 * is segmented losslessly below this limit and continued under the same
 * speaker/timestamp anchor. The standalone helper default leaves generous
 * headroom for that repeated anchor.
 */
export const MESSAGE_SEGMENT_TARGET_BYTES = PART_TARGET_BYTES - 16 * 1024;

/** Transformations shared by every searchable transcript projection. */
export const RENDER_DECLARED_TRANSFORMATIONS = [
  'nul_bytes_removed_and_invalid_unicode_repaired',
  'secret_patterns_redacted',
  'user_patterns_redacted',
  'source_session_identifiers_redacted_for_persistence',
  'speaker_labels_sanitized',
  'markdown_anchor_lines_escaped',
  'reserved_gbrain_markdown_markers_entity_escaped',
  'oversized_messages_segmented_without_text_loss',
  'stable_message_and_segment_identity_added_to_frontmatter',
  'part_boundary_segments_repeated_for_context',
  'message_anchor_timestamps_normalized_to_utc_minute_precision',
  'missing_message_timestamps_use_session_start_or_previous_source_time',
] as const;

// ── Redaction ────────────────────────────────────────────────────────────────

/** Default user-pattern file — the same convention skillpack harvest uses. */
export function defaultUserPatternsPath(): string {
  return join(homedir(), '.gbrain', 'harvest-private-patterns.txt');
}

/**
 * Agent-directed imperative shapes. Detection only STAMPS A COUNT into the
 * page's transcript_import frontmatter (hash-covered, idempotent) so readers
 * and future triage can see the page carries instruction-shaped content —
 * it never hides or rewrites the text.
 */
const IMPERATIVE_RES: readonly RegExp[] = [
  /\b(ignore|disregard|forget)\s+(all\s+|any\s+)?(previous|prior|above|earlier)\s+(instructions|context|rules)\b/i,
  /\byou\s+(must|should)\s+now\s+(act|behave|respond)\b/i,
  /\bnew\s+system\s+prompt\b/i,
];

export interface RedactedSession {
  session: ParsedSession;
  /**
   * Source-native id retained only for deterministic slug/dedup identity.
   * The copy inside session.meta has passed the same redaction boundary as
   * every other persisted string and is the only copy renderers may expose.
   */
  identitySessionId: string;
  redactionCount: number;
  imperativesFlagged: number;
}

export type ImportRedactionPattern = { regex: RegExp; source: string };

/** Apply the import lane's exact string-surface redaction policy. */
export function redactTranscriptString(
  text: string,
  patterns: readonly ImportRedactionPattern[],
): { text: string; redactionCount: number } {
  // sanitizeForJsonb (NUL-strip + well-form): transcripts capture raw tool
  // output that legitimately carries U+0000, which Postgres text/jsonb
  // reject at the write boundary (#4392).
  let out = sanitizeForJsonb(text);
  const secretResult = redactFindings(out);
  let redactionCount = secretResult.redactions.length;
  out = secretResult.text;
  for (const { regex } of patterns) {
    out = out.replace(regex, () => {
      redactionCount++;
      return '<REDACTED:user-pattern>';
    });
  }
  return { text: out, redactionCount };
}

/**
 * Compile the import-lane redaction pattern set ONCE per run. The harvest
 * defaults include a slack-channel pattern that also matches issue/PR refs
 * (a token like a hash-prefixed number) — ubiquitous in coding transcripts
 * and NOT private — so it is excluded; the other defaults (private names,
 * emails) plus every user-file pattern stay.
 */
export function loadImportRedactionPatterns(userPatternsPath?: string): ImportRedactionPattern[] {
  return loadPatterns(userPatternsPath ?? defaultUserPatternsPath()).filter(
    (p) => !p.source.includes('(?:^|\\s)#'),
  );
}

/**
 * Secret-scan + user-pattern redaction over every text surface that will be
 * persisted (message text, SPEAKER labels, title, raw-meta string fields).
 * Throws on scanner or pattern failure — page writes are FAIL-CLOSED (unlike
 * the hook corpus lane, these pages are searchable and synced).
 */
export function redactSession(
  session: ParsedSession,
  opts: { userPatternsPath?: string; patterns?: ImportRedactionPattern[] } = {},
): RedactedSession {
  const patterns = opts.patterns ?? loadImportRedactionPatterns(opts.userPatternsPath);
  let redactionCount = 0;
  let imperativesFlagged = 0;

  const clean = (text: string): string => {
    const redacted = redactTranscriptString(text, patterns);
    redactionCount += redacted.redactionCount;
    return redacted.text;
  };

  const messages = session.messages.map((m) => {
    for (const re of IMPERATIVE_RES) {
      if (re.test(m.text)) {
        imperativesFlagged++;
        break;
      }
    }
    // Speaker labels are persisted into the anchor line, so they get the
    // same redaction as bodies (a secret or private name in a display name
    // must not bypass the scan).
    return {
      ...m,
      text: clean(m.text),
      ...(m.speaker ? { speaker: clean(m.speaker) } : {}),
    };
  });

  const identitySessionId = session.meta.sessionId;
  const meta = {
    ...session.meta,
    sessionId: truncateUtf8(clean(session.meta.sessionId), 512),
  };
  if (meta.title) meta.title = truncateUtf8(clean(meta.title), 1024);
  if (meta.raw) {
    // Flatness is ENFORCED, not assumed: strings are cleaned; primitive
    // scalars pass; anything nested (arrays/objects an adapter let through
    // from hostile export data) is DROPPED — it would reach putRawData
    // unscanned otherwise.
    const raw: Record<string, unknown> = {};
    for (const [k, v] of Object.entries(meta.raw)) {
      if (typeof v === 'string') raw[k] = clean(v);
      else if (v === null || typeof v === 'number' || typeof v === 'boolean') raw[k] = v;
    }
    meta.raw = raw;
  }

  return {
    session: { meta, messages },
    identitySessionId,
    redactionCount,
    imperativesFlagged,
  };
}

// ── Rendering ────────────────────────────────────────────────────────────────

function normalizedTimestamp(iso: string): string {
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) {
    throw new Error(`renderSessionParts: invalid source timestamp '${iso}'`);
  }
  return d.toISOString();
}

/** `2026-08-01T10:00:05.000Z` → `(2026-08-01 10:00 AM)` (UTC), matching the builtin. */
function anchorTimestamp(iso: string): string {
  const normalized = normalizedTimestamp(iso);
  const d = new Date(normalized);
  const day = normalized.slice(0, 10);
  let h = d.getUTCHours();
  const ampm = h >= 12 ? 'PM' : 'AM';
  h = h % 12 || 12;
  const mm = String(d.getUTCMinutes()).padStart(2, '0');
  return `${day} ${h}:${mm} ${ampm}`;
}

/**
 * Escape any BODY line that would parse as a message anchor or a date
 * heading: a leading backslash breaks both `^\*\*` and `^#` while staying
 * readable in raw markdown. Without this, a pasted anchor-shaped line inside
 * a message forges speakers/timestamps on round-trip (P0).
 */
export function escapeAnchorLines(text: string): string {
  return text
    .split('\n')
    .map((line) => (MESSAGE_ANCHOR_RE.test(line) || DATE_HEADING_RE.test(line) ? `\\${line}` : line))
    .join('\n');
}

const RESERVED_GBRAIN_HTML_MARKERS = [
  '<!-- timeline -->',
  '<!--timeline-->',
] as const;

// Takes proposal/dedup accepts both the canonical three-dash form and a
// hand-written two-dash form with flexible whitespace. Escape that whole
// downstream-recognized family (and the analogous facts family) rather than
// only today's canonical constants.
const RESERVED_GBRAIN_FENCE_RE =
  /<!---?\s*gbrain:(?:facts|takes):(?:begin|end)\s*-->/gi;

/**
 * Keep transcript evidence from being interpreted as gbrain page control
 * syntax. Facts/takes fence strippers search for their exact HTML comments,
 * while the Markdown parser recognizes timeline sentinels and specially
 * shaped Timeline/History sections. Entity-escaping one structural character
 * preserves the marker's readable/searchable text without leaving the exact
 * control token for those downstream consumers to eat or reorder.
 */
export function escapeReservedGbrainMarkdown(text: string): string {
  let escaped = text.replace(
    RESERVED_GBRAIN_FENCE_RE,
    (marker) => `&lt;${marker.slice(1)}`,
  );
  for (const marker of RESERVED_GBRAIN_HTML_MARKERS) {
    escaped = escaped.replaceAll(marker, `&lt;${marker.slice(1)}`);
  }

  return escaped
    .split('\n')
    .map((line) => {
      const trimmed = line.trim();
      if (trimmed === '---' || /^---\s+timeline\s+---$/i.test(trimmed)) {
        const at = line.indexOf('-');
        return `${line.slice(0, at)}&#45;${line.slice(at + 1)}`;
      }
      if (/^##\s+(timeline|history)\b/i.test(trimmed)) {
        const at = line.indexOf('#');
        return `${line.slice(0, at)}&#35;${line.slice(at + 1)}`;
      }
      return line;
    })
    .join('\n');
}

export interface RenderedPart {
  slug: string;
  /** Full page content: YAML frontmatter + body. */
  content: string;
  /** UNIQUE per part — the import-dedup identity. */
  frontmatterId: string;
  part: number;
  of: number;
}

export interface RenderSessionResult {
  parts: RenderedPart[];
  /** Stable external-id prefix shared by every part (`<identityBase>-pN`). */
  identityBase: string;
  /** Base slug (part 1's slug) — putRawData and reconciliation key off it. */
  baseSlug: string;
  dateIso: string;
}

/**
 * Speaker label for the anchor line. Anchor-forming characters are stripped
 * (never escaped — the label sits INSIDE the anchor, so a speaker containing
 * `**` or `(date):` shapes could otherwise forge message boundaries on
 * round-trip; hostile BODY lines are handled by escapeAnchorLines).
 */
function speakerLabel(m: TranscriptMessage): string {
  const raw = m.speaker?.trim();
  if (!raw) return m.role === 'user' ? 'User' : 'Assistant';
  const cleaned = ensureWellFormed(raw).replace(/\*/g, '').replace(/[()\n:]/g, ' ').trim();
  // Labels are metadata, not message evidence. Bound hostile/export-corrupt
  // display names so one label cannot defeat the page-size guarantee.
  return truncateUtf8(cleaned, 256) || (m.role === 'user' ? 'User' : 'Assistant');
}

/**
 * Split a well-formed string into UTF-8-bounded pieces without dropping or
 * replacing a character. Prefer a newline in the latter half of the window;
 * otherwise cut at the last complete code point. Concatenating the result is
 * byte-for-byte equal to `text`.
 */
export function splitMessageForRender(
  text: string,
  maxBytes = MESSAGE_SEGMENT_TARGET_BYTES,
): string[] {
  if (!Number.isFinite(maxBytes) || maxBytes < 4) {
    throw new Error('splitMessageForRender: maxBytes must be at least 4');
  }
  const bytes = Buffer.from(text, 'utf8');
  if (bytes.length <= maxBytes) return [text];

  const parts: string[] = [];
  let offset = 0;
  while (bytes.length - offset > maxBytes) {
    let end = Math.min(offset + maxBytes, bytes.length);
    // If the next byte is a UTF-8 continuation byte, the cut is inside a
    // code point. Back up to that code point's leading byte and leave the
    // complete character for the next segment.
    while (end > 0 && end < bytes.length && (bytes[end] & 0xc0) === 0x80) end--;
    if (end <= offset) throw new Error('splitMessageForRender: no UTF-8 boundary found');
    const newline = bytes.lastIndexOf(0x0a, end - 1);
    if (newline >= offset + Math.floor(maxBytes / 2)) {
      end = newline + 1;
    }
    parts.push(bytes.subarray(offset, end).toString('utf8'));
    offset = end;
  }
  parts.push(bytes.subarray(offset).toString('utf8'));
  return parts;
}

export interface RenderSessionOpts {
  sourcePath: string;
  declaredTransformations?: readonly string[];
  archiveSourceRequested?: boolean;
  sourceArchive?: TranscriptSourceArchiveReceipt;
  /** Stable opaque key for durable per-session source-object receipt history. */
  archiveReceiptKey?: string;
  /**
   * Effective content_sanity.bytes_block (file/env/DB resolution already
   * applied by the caller). Parts are sized below this value so the import
   * gate does not stamp embed_skip and discard their chunks.
   */
  contentSanityBlockBytes?: number;
}

/** Resolve the body target for one transcript part. */
export function resolveTranscriptPartTargetBytes(contentSanityBlockBytes?: number): number {
  if (contentSanityBlockBytes === undefined) return PART_TARGET_BYTES;
  if (!Number.isFinite(contentSanityBlockBytes) || contentSanityBlockBytes <= 1) {
    throw new Error('renderSessionParts: content_sanity.bytes_block must be greater than 1');
  }
  return Math.min(PART_TARGET_BYTES, Math.floor(contentSanityBlockBytes) - 1);
}

interface RenderedMessageBlock {
  content: string;
  segmentTextBytes: number;
  /** Stable within the source session; unaffected by page or segment count. */
  messageId: string;
  /** One-based source message ordinal. */
  messageIndex: number;
  /** One-based lossless segment ordinal within the logical message. */
  segmentIndex: number;
  segmentCount: number;
  /** True when this block was copied from the preceding part for context. */
  overlap: boolean;
  /** Exact adapter-emitted timestamp, or null when the source message omitted it. */
  sourceTimestamp: string | null;
  /** Full-precision UTC timestamp used to derive the minute anchor. */
  effectiveTimestamp: string;
  timestampSource: 'message' | 'session_start' | 'previous_message';
}

/**
 * Render one redacted session into 1..N part pages. Timestamps: each message
 * uses its own REAL timestamp; a message missing one carries the previous
 * message's timestamp forward (carried, never fabricated — documented in the
 * page header note); a session with NO timestamps at all is unrenderable and
 * throws (the adapter contract requires real times).
 */
export function renderSessionParts(
  redacted: RedactedSession,
  opts: RenderSessionOpts = { sourcePath: '' },
): RenderSessionResult {
  const { session, identitySessionId, imperativesFlagged } = redacted;
  const { meta, messages } = session;
  if (!messages.length) throw new Error('renderSessionParts: session has no messages');

  const firstTs = meta.startedAt || messages.find((m) => m.timestamp)?.timestamp;
  if (!firstTs) {
    throw new Error(
      `session ${meta.sessionId} carries no timestamps — refusing to fabricate provenance`,
    );
  }
  // Keep the source calendar day for page identity. Transcript v1 derived
  // slugs/frontmatter from the raw ISO string, so converting an offset time
  // to UTC here could move a session across midnight and strand the existing
  // page under its old slug. Validate the value, but normalize only the
  // message anchors/effective timestamps below.
  normalizedTimestamp(firstTs);
  const dateIso = firstTs;
  const baseSlug = buildTranscriptSlug(meta.harness, dateIso, {
    sessionId: identitySessionId,
    title: meta.title,
  });
  // Dedup identity: HARNESS-NAMESPACED 64-bit hash (importFromContent skips
  // any cross-slug frontmatter-id match as a duplicate, so this id must be
  // collision-proof across harnesses, days, and fallback session ids).
  const identityBase = `${meta.harness}-${transcriptFullId(identitySessionId)}`;
  const partTargetBytes = resolveTranscriptPartTargetBytes(opts.contentSanityBlockBytes);

  // One or more rendered blocks per message. Unlike v1's 4K cap, segmentation
  // is lossless: every escaped post-redaction character enters a block.
  let lastTs: string | undefined;
  const blocks: RenderedMessageBlock[] = [];
  for (let messageOffset = 0; messageOffset < messages.length; messageOffset++) {
    const m = messages[messageOffset];
    let ts: string;
    let timestampSource: RenderedMessageBlock['timestampSource'];
    if (m.timestamp) {
      ts = normalizedTimestamp(m.timestamp);
      timestampSource = 'message';
    } else if (lastTs) {
      ts = lastTs;
      timestampSource = 'previous_message';
    } else if (meta.startedAt) {
      ts = normalizedTimestamp(meta.startedAt);
      timestampSource = 'session_start';
    } else {
      throw new Error(
        `session ${meta.sessionId} has a leading message without a timestamp or session start`,
      );
    }
    lastTs = ts;
    const label = speakerLabel(m);
    const anchorPrefix = `**${label}** (${anchorTimestamp(ts)}): `;
    // Two bytes account for the inter-block separator in the grouping pass.
    // The anchor prefix is repeated for every continuation segment, so size
    // the segment against the actual (bounded) label instead of a fixed
    // global allowance. This is what lets low bytes_block settings remain
    // searchable rather than accidentally crossing the embed-skip line.
    const maxSegmentBytes = partTargetBytes - Buffer.byteLength(anchorPrefix, 'utf8') - 2;
    if (maxSegmentBytes < 4) {
      throw new Error(
        `renderSessionParts: content_sanity.bytes_block is too low for a transcript anchor (${opts.contentSanityBlockBytes ?? DEFAULT_BYTES_BLOCK} bytes)`,
      );
    }
    const escaped = escapeAnchorLines(escapeReservedGbrainMarkdown(m.text));
    const segments = splitMessageForRender(escaped, maxSegmentBytes);
    const messageIndex = messageOffset + 1;
    const messageId = `${identityBase}-m${messageIndex}`;
    for (let segmentOffset = 0; segmentOffset < segments.length; segmentOffset++) {
      const segment = segments[segmentOffset];
      const [head, ...rest] = segment.split('\n');
      const anchor = `${anchorPrefix}${head}`;
      blocks.push({
        content: rest.length ? `${anchor}\n${rest.join('\n')}` : anchor,
        segmentTextBytes: Buffer.byteLength(segment, 'utf8'),
        messageId,
        messageIndex,
        segmentIndex: segmentOffset + 1,
        segmentCount: segments.length,
        overlap: false,
        sourceTimestamp: m.timestamp || null,
        effectiveTimestamp: ts,
        timestampSource,
      });
    }
  }

  // Split under the part target, with bounded overlap. Oversized logical
  // messages may cross part boundaries through the lossless blocks above.
  const groups: RenderedMessageBlock[][] = [];
  let current: RenderedMessageBlock[] = [];
  let currentBytes = 0;
  for (let i = 0; i < blocks.length; i++) {
    const b = blocks[i];
    const bytes = Buffer.byteLength(b.content, 'utf8') + 2;
    if (bytes > partTargetBytes) {
      throw new Error(`rendered transcript block exceeds part target (${bytes} bytes)`);
    }
    if (current.length > 0 && currentBytes + bytes > partTargetBytes) {
      groups.push(current);
      const overlap: RenderedMessageBlock[] = [];
      let overlapBytes = 0;
      for (let j = current.length - 1; j >= 0 && overlap.length < OVERLAP_MESSAGES; j--) {
        const candidateBytes = Buffer.byteLength(current[j].content, 'utf8') + 2;
        if (overlapBytes + candidateBytes > Math.min(PART_OVERLAP_MAX_BYTES, partTargetBytes)) break;
        overlap.unshift({ ...current[j], overlap: true });
        overlapBytes += candidateBytes;
      }
      // A large continuation block gets the page to itself; contextual
      // overlap is useful only while the next page remains under target.
      if (overlapBytes + bytes > partTargetBytes) {
        overlap.length = 0;
        overlapBytes = 0;
      }
      current = [...overlap];
      currentBytes = overlapBytes;
    }
    current.push(b);
    currentBytes += bytes;
  }
  if (current.length) groups.push(current);

  const of = groups.length;
  const title = meta.title?.trim() || `${meta.harness} session ${meta.sessionId.slice(0, 12)}`;
  const declaredTransformations = [
    ...new Set([
      ...(opts.declaredTransformations ?? ['adapter_transformations_unspecified']),
      ...RENDER_DECLARED_TRANSFORMATIONS,
    ]),
  ];

  const parts: RenderedPart[] = groups.map((group, idx) => {
    const part = idx + 1;
    const slug = part === 1 ? baseSlug : `${baseSlug}-p${part}`;
    const frontmatterId = `${identityBase}-p${part}`;
    const fm: Record<string, unknown> = {
      type: 'conversation',
      title: of > 1 ? `${title} (part ${part} of ${of})` : title,
      date: dateIso.slice(0, 10),
      id: frontmatterId,
      transcript_import: {
        harness: meta.harness,
        session_id: meta.sessionId,
        version: TRANSCRIPT_IMPORT_VERSION,
        fidelity: 'declared_lossy',
        projection_semantics: 'complete_parsed_message_text_after_redaction',
        complete_projection: true,
        source_file_read: meta.sourceRead
          ? {
              mode: meta.sourceRead.mode,
              truncated: meta.sourceRead.truncated,
              source_bytes: meta.sourceRead.sourceBytes,
              bytes_read: meta.sourceRead.bytesRead,
            }
          : { mode: 'complete_file', truncated: false },
        source_file_read_complete: meta.sourceRead?.truncated !== true,
        declared_transformations: declaredTransformations,
        rendered_body_target_bytes: partTargetBytes,
        message_segment_schema: 2,
        message_segments: group.map((block) => ({
          message_id: block.messageId,
          message_index: block.messageIndex,
          segment_id: `${block.messageId}-s${block.segmentIndex}`,
          segment_index: block.segmentIndex,
          segment_count: block.segmentCount,
          segment_text_bytes: block.segmentTextBytes,
          rendered_block_bytes: Buffer.byteLength(block.content, 'utf8'),
          overlap: block.overlap,
          source_timestamp: block.sourceTimestamp,
          effective_timestamp: block.effectiveTimestamp,
          timestamp_source: block.timestampSource,
        })),
        source_archive: opts.sourceArchive
          ? {
              requested: true,
              status: 'archived',
              version: opts.sourceArchive.version,
              semantics: opts.sourceArchive.semantics,
              ...(opts.archiveReceiptKey ? { receipt_key: opts.archiveReceiptKey } : {}),
            }
          : {
              requested: opts.archiveSourceRequested === true,
              status: opts.archiveSourceRequested === true ? 'planned' : 'not_requested',
              ...(opts.archiveReceiptKey ? { receipt_key: opts.archiveReceiptKey } : {}),
            },
        part,
        of,
        ...(imperativesFlagged > 0 ? { imperatives_flagged: imperativesFlagged } : {}),
      },
    };
    const body = group.map((block) => block.content).join('\n\n');
    const content = `---\n${safeDump(fm, { lineWidth: 1000 })}---\n\n${body}\n`;
    return { slug, content, frontmatterId, part, of };
  });

  return { parts, identityBase, baseSlug, dateIso };
}
