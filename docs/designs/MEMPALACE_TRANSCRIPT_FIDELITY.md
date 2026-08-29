# MemPalace-informed transcript fidelity

Status: implemented first tranche (transcript import v2)

## Decision

Gbrain keeps its existing pages, chunks, hybrid retrieval, facts, and graph as
the only searchable memory model. It adopts MemPalace's complementary evidence
idea as two deliberately different layers:

1. A **complete redacted projection** in normal conversation pages. Every
   character produced by a transcript adapter survives redaction and enters a
   searchable page, with control-safe escaping for gbrain control markers.
   Large messages are segmented; they are never silently truncated.
2. An **optional byte-exact source snapshot** in a private content-addressed
   host archive. This preserves the input file for audit/reprocessing but has
   no search, facts, embedding, git, generic raw-data, or MCP read surface.

This does not import MemPalace's Chroma/SQLite backends, wings/rooms/closets,
knowledge graph, or ranking stack. Gbrain already has stronger native
equivalents for those concerns.

## Why “declared projection,” not “verbatim page”

The v1 importer was lossy twice: adapters intentionally selected or rewrote
provider records, then the renderer capped each message at 4,000 characters.
V2 removes the renderer loss. Adapter loss remains explicit because several
host formats cannot honestly produce a byte-verbatim page:

- Codex omits reasoning, tool, injected-context, and telemetry records.
- Claude Code renders several structured blocks as placeholders and omits
  control/sidechain records.
- ChatGPT export follows one selected branch and omits system/tool/multimodal
  records.
- Other adapters select user/assistant text and may flatten block arrays. The
  Claude adapter merges complementary flat/block text, exact-deduplicates only
  cross-representation copies, and leaves non-text blocks in raw evidence.
- Gbrain sanitizes invalid database text and redacts secret/user patterns.
- Markdown anchor/control-marker escaping and part-boundary overlap are
  presentation/index transformations.

Each adapter now carries stable `declaredTransformations`. Pages stamp those
plus the shared renderer transformations under:

```yaml
transcript_import:
  version: 2
  fidelity: declared_lossy
  projection_semantics: complete_parsed_message_text_after_redaction
  complete_projection: true
  source_file_read:
    mode: complete_file
    truncated: false
  source_file_read_complete: true
  declared_transformations: [...]
  message_segment_schema: 2
  message_segments:
    - source_timestamp: "2026-08-01T10:00:05.123Z"
      effective_timestamp: "2026-08-01T10:00:05.123Z"
      timestamp_source: message
```

This makes exactness testable: all parsed post-redaction text is retained,
while omitted provider records are never disguised by an overbroad verbatim
claim. `complete_projection` describes the adapter-emitted projection; it does
not claim that the adapter read every source byte. `source_file_read` records
whether input coverage was `complete_file` or `bounded_head_tail`, and
`source_file_read_complete` is false for a truncated read. This field is only a
source-byte read-coverage claim; it does not assert that every record parsed or
that no malformed lines were skipped. Most adapters read the complete file or
reject it; Codex can use an explicitly bounded head+tail read under an
operator-supplied byte limit.

Message-segment schema 2 makes timestamp transformations reversible enough for
future citation and reprocessing. `source_timestamp` is the exact
adapter-emitted value (or null when the message omitted one),
`effective_timestamp` is the full-precision canonical UTC ISO used for
rendering, and `timestamp_source` is `message`, `session_start`, or
`previous_message`. The human-readable imessage-slack body anchor necessarily
normalizes to UTC minute precision; when a message lacks a time, a leading turn
uses the real session start and a later turn carries the previous effective
message time. Both transformations are named in `declared_transformations`, and
a session with no real time source is refused rather than assigned a fabricated
time. Their stable declarations are
`message_anchor_timestamps_normalized_to_utc_minute_precision` and
`missing_message_timestamps_use_session_start_or_previous_source_time`. Stable
message/segment ids, segment counts, and overlap flags let a logical message
split across pages be reconstructed and cited instead of being mistaken for
several same-speaker turns.

## Search and future LLM work

Complete projections flow through the existing recursive chunker and hybrid
search. A tail phrase after the old 4K boundary is therefore discoverable by
`search`/`query`, and `get_page` supplies the full surrounding page. Existing
source isolation, visibility rules, reranking, token budgets, and citations
continue to apply unchanged.

Raw source snapshots are intentionally not an LLM tool surface. They may
contain live credentials, private tool output, deleted branches, or injected
instructions. Future reprocessing can use the digest to locate and verify the
host-local evidence object from its private receipt, then generate a newly
redacted/versioned page. Searchable pages carry only the stable opaque
`receipt_key` plus archive status/version/semantics—not the volatile
object digest or size. The key addresses durable per-conversation receipt
history and contains neither a source path nor a native session id. A separate
pre-parse file receipt makes an archived input object attributable even when its
adapter yields zero sessions, detects drift, or throws before a conversation
receipt can be written.

## Source snapshots

Snapshots default off. Enable them for one import:

```bash
gbrain transcripts ingest --archive-source <path-or-export>
```

Or enable them for transcript imports and live-connector spools:

```bash
gbrain config set transcripts.archive_source true
```

Use `--no-archive-source` for a one-run override.

Storage properties:

- root: `~/.gbrain/archives/transcripts/v1/` (or the equivalent `GBRAIN_HOME`
  location);
- content-addressed objects: `objects/<sha256-prefix>/<sha256>`;
- pre-parse file-receipt revisions:
  `file-receipts/<receipt-key-prefix>/<receipt-key>/v<projection-version>-<object-sha256>.json`;
- per-conversation receipt revisions:
  `receipts/<receipt-key-prefix>/<receipt-key>/v<projection-version>-<object-sha256>.json`;
- logical file and conversation receipt keys stay stable across projection
  versions; the versioned revision filename lets the same logical evidence
  coexist under multiple projection semantics;
- digest-only filenames; no source/session/title text;
- directories tightened to `0700`, objects and receipts to `0600`;
- source and archive symlinks/non-regular files rejected;
- copy to a private staging object, `fsync`, verify source stability, atomic
  rename, then verify the committed size;
- exact replays verify and reuse the existing object;
- the archived object—not the mutable original path—is what adapters parse,
  binding each SHA-256 to the exact bytes that produced the projection;
- a file receipt is committed before the adapter is consumed, using hashed
  source-id and logical-path coordinates, then a conversation receipt is
  committed for each emitted logical session using a hashed native session id;
- the page's `source_archive` subobject contains only stable
  status/version/semantics plus the opaque receipt key—never the object
  SHA-256, byte count, private archive-object path, or raw bytes. Object digest
  and size remain in the private file/session receipt and the local CLI's
  per-file ingest outcome. Existing transcript provenance remains subject to
  its normal redaction and visibility rules;
- keeping volatile object coordinates out of page frontmatter means a new
  revision of a multi-conversation export does not churn an unchanged session's
  page solely because another session changed;
- the next archive use reaps only strictly named `.staging` temp objects older
  than 24 hours. Fresh files that may belong to a concurrent run are preserved;
  this is bounded crash recovery on next use, not a background retention job.

The default archive cap is 512 MiB per input. An explicit `--max-bytes` also
bounds archival. Hermes archival requires a checkpointed/quiescent SQLite DB:
if either `-wal`/`-shm` sidecar exists, ingest fails cleanly rather than claiming
that a main-DB-only object covers bytes the normal Hermes parser would read.

Dry-run writes no archive data. If requested archival fails, the file import
fails and the `--since last` watermark stays frozen. Connector spools archive
before their mandatory cleanup. With archival off, connectors retain their
memory-bounded batched spools. With archival on, they instead create one 0600
native-export spool per fetched conversation with a collision-free physical
path, plus a stable opaque `connector://` logical identity for provenance. An
unrelated batch reorder therefore does not churn every conversation's evidence
object or receipt. The archived bytes are the exact input delivered to the
transcript adapter, not a claim to preserve the provider's raw HTTP response.
The current run removes its own spools in `finally`; the next spool use also
reaps only strictly named crash leftovers older than two hours when their owner
is not active (explicit current-process ownership; conservative PID liveness for
other processes). Every successfully returned path is cleanup-owned before the
next fallible write, so partial construction cannot strand earlier raw spools.
All real connector entry points share a renewable provider lease, and abort is
threaded through archive/ingest boundaries; partial runs never advance success
state or trigger embedding.

Enabling archival changes the CLI checkpoint fingerprint so a prior
projection-only watermark cannot skip eligible source files. Connector
watermarks are independently scoped by transcript projection version and
archive mode **and target source id**; the first v2 run, a later archive opt-in,
or a destination-source change backfills history instead of inheriting an
incompatible scalar. Successful/nothing-new connector heartbeats are likewise
source-scoped (`last_sync_at_source_<source-id>`), while provider credential and
auto-sync settings remain provider-global.

## Lifecycle limits

Deleting a page does not claim to securely erase its source snapshot. The
snapshot is an independently requested evidence object and may also exist in
provider exports, backups, filesystem snapshots, or SSD/COW history. V2 makes
no application-level encryption claim; operators should use host/full-disk
encryption for sensitive archives.

Receipt history is immutable and survives an archive-off re-ingest; the page's
stable `receipt_key` remains while the current run is honestly marked
`not_requested`. A future retention/purge command should use those receipts to
remove unreferenced objects explicitly. Until that command exists, operators
manage the private archive as host data. Agent-facing arbitrary-path operations
`file_upload`, `search_by_image`, and `run_skillopt` refuse the protected archive
subtree, including for trusted-local operation contexts. These controls do not
restrict the host user from managing files directly with operating-system tools.

### Same-user boundary

The `0700`/`0600` modes and operation guards defend against other unprivileged
OS users and accidental routing through gbrain's agent-facing file operations.
They do **not** defend against an adversarial process with arbitrary filesystem
or shell access as the same OS user. Such a process can read, copy, alter, or
delete archive objects and receipts, or bypass gbrain's path guards entirely.
Digest verification detects changed bytes when gbrain reads them; it is not an
access-control mechanism or a keyed authenticity guarantee. “Immutable” here
means gbrain creates revision files without overwriting them, not that the host
filesystem makes them tamper-proof.

Run untrusted agents under a separate OS account, container, or sandbox that
cannot access `GBRAIN_HOME`. Host/full-disk encryption protects archived data at
rest, but it does not hide it from a running process that already has the same
user's filesystem authority.

## Compatibility and backfill

- No database migration or new memory verb.
- Existing slugs and page identities remain stable.
- `TRANSCRIPT_IMPORT_VERSION = 2` creates an honest rescan boundary.
- Effective `content_sanity.bytes_block` is resolved before rendering, so
  supported lower thresholds still yield chunked/searchable parts.
- Re-ingestion updates page hashes, creates any additional parts, and
  reconciles stale parts by their stable external identity rather than by one
  slug prefix when a session shrinks or re-splits.
- Stable transcript identity redirects title/date/privacy changes back to the
  existing base slug. A released-v1 split family is refreshed at its current
  location and atomically renamed into that historical family, preserving the
  page id and derived relations; unrelated or ambiguous targets fail closed
  before any part write.
- An old source can only be snapshotted while its original file still exists;
  gbrain never synthesizes “raw” evidence from a derived page.

## MemPalace attribution

The evidence/projection separation and explicit transformation declarations
were informed by MemPalace's message sweeper and source-adapter RFC 002:

- MemPalace, MIT License, copyright 2026 MemPalace Contributors.
- Research baseline: `MemPalace/mempalace` at
  `a9f345cc63254eb4dea7abad36963b85c9f8453a`.

No MemPalace runtime, database, parser implementation, or copied source code is
included. The design is adapted to gbrain's native transcript, privacy, and
retrieval architecture.
