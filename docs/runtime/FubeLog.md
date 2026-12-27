# Fube Log: KTL physical containers

[`fube-log`](../../crates/libs/fube-log) implements the Linux x86-64 KTL RVD
1.1 file layout, not an alternative application log format. Its blocking APIs
operate on exclusively owned files for writes, including
[paired recovery](#shared-and-dedicated-log-recovery) and
[shared writes](#shared-and-dedicated-writes).
The [standalone V2 physical
log](FubeTxn.md#standalone-physical-log) stores frames in KTL logical streams.
New [persisted V2 replicas](FubeTxn.md#hosted-ktl-staging) use shared staging
and dedicated containers and can recover a [persisted TStore](FubeStore.md#persisted-provider-callbacks).

## Container boundaries

`RvdContainer::create_sparse` takes a path in an existing trusted directory,
log UUID, log type, requested size in bytes and `Geometry`. The requested size
must be 4 KiB aligned and at least 16 maximum records. The usable ring rounds
up to a multiple of the queued write depth, **excluding** two 4 KiB masters.
The default geometry has 1,024 stream slots and a 16 MiB maximum record and
write depth. The smallest default file is therefore 256 MiB + 8 KiB, sparse.

Creation writes both masters to a private staging file, syncs it, hard-links
the final name without replacement, removes the staging name and syncs the
directory. An interrupted create can leave an orphan staging name. An error
after linking does not prove the final name is absent. Open by the expected
ID to inspect the result; do not delete an existing file on a failed create.

`RvdContainer::open` checks the expected UUID, version, format GUID, actual
size, location, geometry and full-block KTL CRC64. The header wins if valid;
a mismatched trailer signature degrades to `MasterBlocks::HeaderOnly`.
The trailer can supply the identity if the header is corrupt. Neither block
is repaired. File read errors propagate rather than being treated as invalid
checksums. The creation path and type are native UTF-16 units, not instructions
to open or remove anything. The type field holds 16 units including its NUL.

## Physical writer

`RvdWriter::create_sparse` accepts the same arguments as container creation.
`RvdWriter::create` also takes `LogCreationFlags::UseSparseFile` or
`UseNonSparseFile`. The latter reserves the file with `fallocate` before
publication and zeros retired ranges without punching holes.
It **only creates new files**. Use `RvdWriter::resume` explicitly to continue
an existing file. There is no conversion from a read-only handle to a writer.
The API is synchronous and should run off the service reactor.

- `create_stream(id)` creates a KTL default-type stream and forces a physical
  directory checkpoint. The internal checkpoint stream consumes one slot.
- `append(id, asn, version, metadata, io)` returns the user record's starting
  byte LSN. ASNs exclude zero and `u64::MAX`. An overwrite requires a strictly
  higher version. Metadata is the application portion only; the writer adds
  the 168-byte RVD header and 24-byte KTL verification header, records the
  actual length including both, and zero-pads the buffer to a block boundary.
  The separate I/O buffer must be empty or a whole number of 4 KiB blocks.
- The first user write and subsequent writes at least eight maximum-record
  sizes from the previous stream checkpoint generate stream checkpoints.
  A physical checkpoint is due four maximum-record sizes beyond the prior
  physical checkpoint's end. If both are due, the user record comes first,
  then the directory snapshot including it, then the stream index. Each
  record in the batch names the last completed record **before** that batch.
- Admission checks the native worst-case write quota and reserves two maximum
  records of free space. It checks that the entire actual batch fits before
  writing anything. The maximum directory must fit the metadata quota;
  multipart stream checkpoints require a block-aligned segment stride.

Validation, version conflicts and `StorageFull` leave the writer usable.
Each accepted batch is written at explicit file offsets and synced with
`sync_all` before publishing the new positions and versions to the writer.
An I/O or sync failure has an **unknown outcome**, not an automatic rollback:
the first error propagates and subsequent operations return `BrokenPipe`.
Inspect the file offline rather than retrying the write. A batch is not an
atomic transaction; interruption can leave a recoverable prefix. The writer
can wrap only into space freed by a published logical head change. The
in-memory location and version indexes grow with the retained records.

### Exclusive write resumption

Use `RvdWriter::resume(path, expected_id)` on an offline sparse or preallocated RVD file in a
trusted directory. It opens the existing file without creating, replacing,
repairing or truncating it. Both new and resumed writers hold an exclusive
advisory file lock for their lifetime. Creation takes the lock before publishing
the final name. Container readers hold shared locks. A conflict returns
`WouldBlock` rather than waiting. These locks coordinate cooperating Fube
handles only: do not open a file in use by another logger.

`RvdWriter::dedicated_stream(path)` verifies that the named file still
identifies the locked container and returns its sole user stream ID. Zero
or multiple user streams are errors. `check_dedicated(path, stream_id)`
also checks the expected ID. The caller must keep the writer locked through deletion.
The check neither deletes the file nor authorizes deleting a shared container.
`dedicated_stream_if_present(path)` performs the same identity check but permits
an empty container left by a crash before a staged stream was created.

Resumption rejects a final symlink, a nonregular or multiply linked file,
degraded or disagreeing masters, unsupported stream types, a physical gap
or a torn write. Unlike offline inspection, it checks the retained physical
span and rebuilds every stream index before allowing appends. It restores
the physical completion and checkpoint positions, not just the last user
LSN. Only contiguous zeroed space outside the retained range and protected
recovery window is credited for reuse. A previously synced checkpoint alone
does not prove that a hole punch finished. Successful open syncs the verified
file before naming the recovered records as completed in a subsequent write.

For default streams, `append` continues with the recovered ASN versions.
`recovered_logical_stream(id)` borrows a marked stream for inspection under
the exclusive lock. Writes are blocked by the borrow, so a higher layer can
validate its own frames before asking for a mutable stream.
For an existing logical stream, call `writer.resume_logical_stream(id)`.
The starting position is the last marker (zero without a marker), and the
next operation ID is one greater than the highest recovered operation,
including intact unmarked writes. Opening alone does not erase the suffix.
New appends supersede it with higher versions. A zero-byte tail marker is
preserved even when the first replacement is unmarked.

```rust
use fube_log::RvdWriter;
use std::{io, path::Path};
use uuid::Uuid;

fn continue_log(path: &Path, log_id: Uuid, stream_id: Uuid) -> io::Result<()> {
    let mut writer = RvdWriter::resume(path, log_id)?;
    let mut stream = writer.resume_logical_stream(stream_id)?;
    stream.append(b"next record")?;
    stream.flush_with_marker()
}
```

## Logical byte streams

`RvdWriter::create_logical_stream(id)` creates a logical-type stream and
returns a buffered writer borrowing the container exclusively. Default
stream appends cannot bypass its framing.
The logical block size is a quarter of the maximum record size rounded
down to a 4 KiB boundary, minus 4 KiB. It must be at least 4 KiB.

- `append(bytes)` advances `write_position()` including buffered bytes.
  A full block flushes without a marker only when more input remains.
- `flush()` syncs pending bytes as a physical record without moving the
  recovery boundary. `flush_with_marker()` syncs pending bytes and advances
  `marked_position()`. **Mark the final nonempty block**: an empty flush
  cannot retroactively mark a previous block. Dropping the writer does not
  flush. A failed block write fences this logical handle because earlier
  blocks of the same append may already have reached disk.
- `LogicalLogWriter::read_at(position, output)` reads the marked prefix
  through the live ASN index, using the same record and payload checks as
  offline reads. Pending head changes, buffered bytes and unmarked writes
  do not change the readable interval. The caller serializes access with
  writes; no second container handle or disk recovery scan is needed.
- After physical recovery, `open_logical_stream(&directory, id)` filters
  obsolete higher ASNs left by tail overwrites and walks backward to the
  last marker. `highest_operation_id()` includes unmarked writes, while
  `write_position()` ends at the marker, or zero if there is none.
  `read_at(position, output)` uses zero-based byte positions, trims reads
  at newer overlapping records and the marked tail, and rejects gaps.
  Recovery never removes stale records from the file.

The physical ASN is the starting byte position plus one; the version is
the logical operation ID. The fixed 4 KiB block has 192 reserved bytes,
an 8-byte metadata header and a 72-byte stream header. Up to 3,824 data
bytes fit inline. Larger writes spill into whole I/O blocks. For a spill,
SF's `SealForWrite` reports the fixed size minus the reserved bytes, so
logical decoding uses the full verified metadata block, not the trimmed
application metadata returned by a normal physical read.

The on-disk marker is an offset **plus one** within the data, not a Boolean.
This supports a marker inside a coalesced record and a zero-byte tail
marker. A newer unmarked overwrite cannot inherit a superseded marker.
The writer emits inner header and data CRCs (data CRC zero for inline
records). The reader also accepts both inner CRCs absent, as in release
coalescing, without bypassing the outer KTL checks.

### Shared and dedicated log recovery

`SharedLog::resume(shared_path, shared_id)` locks an existing shared container.
`shared.recover_stream(stream_id, dedicated_path, dedicated_id)` locks the
matching single-stream dedicated container and returns its `RvdWriter` after
reconciliation. The caller supplies the pairing; there is no alias lookup or
automatic file creation. This recovery-only API returns a dedicated writer.
New hosted replicas use `RvdWriter::with_catalog` to retain the catalog and
locked dedicated file through replay. `run_logical_stream` transfers ownership to
the live workers and drains them before returning the same locked container.
Short-lived borrowed writes during bootstrap, restore and tail cuts wait for
dedicated persistence so the caller can immediately inspect the resulting index.

As in OpenSF `OverlayStream.cpp` (`OpenDedicatedStream` and
`AsyncCopySharedToDedicatedContext`), a shared stream can start in the
middle of the logical log. Both physical histories must be intact. Recovery
checks the combined logical records in ASN order before copying, ignoring
records through the dedicated truncation point and obsolete tail versions.
It checks actual data lengths, not padded block sizes. A remaining gap or
different logical contents at the same ASN and version fails recovery.

The writer copies missing records with their original operation IDs and
markers. It reopens the durable logical view under the same lock before
retiring the shared records. Unlike OpenSF's per-record truncation, this
implementation batches shared truncation into one empty stream checkpoint
and a physical directory checkpoint after the entire copy succeeds.
Interruption can leave duplicate records; retry skips already persisted
copies. A full dedicated log leaves the shared source intact.

[Recovery tests](../../crates/libs/fube-log/src/tests/logical/overlay.rs)
cover process exit, sparse and conflicting histories, tail overwrites,
retained heads, disk exhaustion and sibling stream isolation. These are
Rust file tests, not native KTL interoperability qualification.

### Shared and dedicated writes

`SharedLog::create_sparse(path, id, size, geometry)` creates a shared
container. `shared.create_logical_stream(stream_id, dedicated)` pairs a new
stream with an empty `RvdWriter`. Creation is not atomic across the two
files. On restart use `shared.open_logical_stream(stream_id, dedicated_path,
dedicated_id)` to reconcile first. Both return a `LogicalLogWriter` owning
its dedicated container and a reference to the shared container. Multiple
streams can be open on one shared log; a second Open of the same stream
returns `WouldBlock`. To persist the file pairing, use the
[overlay container](#overlay-container-lifecycle) instead.

Following `OverlayStream.cpp` (`ShouldSendToSharedStream` and
`ProcessWriteCompletion`), eligible writes go to **both** logs. Two bounded,
ordered workers per stream race the writes; the shared container serializes
physical access across streams. An ordinary flush completes on the first
successful sync. The first write after Open and tail cuts wait for both
paths and require dedicated success. A shared write cannot acknowledge a
record at or below its truncation point. Oversized records go directly to
dedicated completion. A full shared log retries while the dedicated write
is outstanding. A shared I/O failure disables
staging; a dedicated failure fences the stream even after a shared success.

`drain()` flushes submitted work and reports late dedicated failures.
Reads can use pending dedicated blocks up to the published marker. Drop
flushes submitted blocks and joins the workers but does not seal buffered
bytes. `configure_writes_to_only_dedicated_log()` and
`configure_writes_to_shared_and_dedicated_log()` drain before switching
subsequent writes. Dedicated-only routing does not delete the shared stream.

Shared records retire only after their dedicated writes complete. If
staging has advanced, the latest version's completion retires the batch.
The shared writer reserves checkpoint space for every nonempty stream.
[Worker tests](../../crates/libs/fube-log/src/writer/overlay/write/tests.rs)
exercise both completion orders, process exit with dedicated writes pending,
write failures, routing changes, tail cuts and shared-log exhaustion.

### Dedicated write coalescing

The live [dedicated worker](../../crates/libs/fube-log/src/writer/overlay/write/coalesce.rs)
combines contiguous blocks with consecutive operation IDs. The shared log
still receives each sealed block. As in OpenSF `da1d4462`
`ktlshim/coalescerecords.cpp`, the dedicated record starts at the first ASN,
carries the last completed operation ID and published head, and rebases the
latest marker relative to the combined data. Unmarked bytes after the
marker do not advance the recovered tail. Padding is added only after
combining payloads. A crash after dedicated sync can leave multiple shared
blocks covered by one dedicated version; reconciliation skips those blocks
and copies any newer shared suffix.

The first write and dedicated-only writes go directly to disk. A tail cut
drains earlier blocks **before** staging the cut. A full or failed shared
path requests a dedicated flush; Fube also requests one after three seconds
without a completion. The idle timer uses the `inc/ktllogger.h` defaults
(60 seconds idle, 10-second pressure checks). Each write retains its
outstanding-byte charge through dedicated completion. Failed batches fence
the stream without retiring their shared data.

`disable_coalescing_writes()` and `enable_coalescing_writes()` mirror the
KTL stream controls. Disabling forces every subsequent append to flush,
including any pending prefix on the first such append. Neither call drains
the batch itself or changes routing. Use `drain()` for a completion barrier.

Dedicated batches grow from inline metadata in 64 KiB I/O extents, with
space reserved for both RVD checkpoints. If a write crosses the maximum
record size, the prefix fills the current record. Its version, head and
marker still describe the last **complete** operation. The next record
starts at the first uncopied byte. Live reads can use the original staged
block, but only syncing the suffix releases that operation's byte charge.

On restart, a prefix alone does not prove completion: recovery replays the
whole staged operation at its original ASN. If the continuation also synced,
recovery checks its bytes and marker against the shared write rather than
inserting an overlapping record. A head change can already have removed
the prefix; in that case recovery checks the retained suffix.
[Process-exit tests](../../crates/libs/fube-log/src/writer/overlay/write/tests.rs)
cover these cases and a continuation combined with a later operation.

Fube limits each batch to 1,024 writes to bound completion state. These
Rust file tests do not establish identical physical packing or native KTL
mounting.

### Coalescing memory pressure

Live streams share `WriteBufferPool::process_default()` across containers.
The Linux KTL defaults are an **8 GiB budget**, no maximum, 1 MiB growth
per open stream and a five-minute allocation timeout. This does not
preallocate memory. A stream adds its full increment only if it fits the
maximum and removes only that increment on close. Shrinking the limit
does not revoke existing reservations.

For a separate manager budget, create an `Arc<WriteBufferPool>` with
`WriteBufferPool::new(MemoryThrottleLimits { .. })` and pass clones to
`SharedLog::set_write_buffer_pool` or `OverlayLog::set_write_buffer_pool`
before opening live streams. Replacing a pool with active streams returns
`WouldBlock`. Limits are in bytes; `None` represents no limit. The minimum
is 16 MiB or unlimited. Per-stream growth can be zero or at least 1 MiB.
Allocation timeout is in milliseconds (zero waits indefinitely, maximum
one hour). The periodic flush time and timer interval are in seconds,
respectively 15-300 and 1-60. The pool is not persisted in the catalog.

As in `OverlayStream::OnStartAllocateBuffer`, each nonempty write reserves
its payload rounded up to 64 KiB **before either path receives it**, even
in dedicated-only mode. Direct writes and writes fitting existing space
return the speculative reservation immediately. An extent used to grow
a batch stays charged until completion, including across a split. Requests
larger than the effective budget fail with `InvalidInput`. Otherwise the
[allocator](../../crates/libs/fube-log/src/writer/overlay/memory.rs)
waits in strict FIFO order without holding the container lock. A timeout
returns `TimedOut` without staging the write.

`pool.query_memory_throttle_usage()` reports the limits, effective budget,
outstanding reservations and whether allocations are waiting. This counts
coalescing I/O reservations, not Rust heap usage or kernel-pinned memory.
While requests wait, the periodic pressure check flushes pending batches
across the pool. A batch with less than 32 bytes left can flush early.
This is separate from shared-ring usage and per-stream outstanding bytes.

### Shared pressure and reclamation

`SharedLog` and `OverlayLog` expose `set_shared_log_throttle_limit(percent)`.
The in-memory setting applies across streams. Like OpenSF
`OverlayLog::ShouldThrottleSharedLog`, the default is 90% usage, valid
values are 1 through 100, and 100 disables the limit. Fube measures usable
capacity after the physical write reserve and charges pending retirement
and deletion checkpoints against free space. Only synced, reclaimed space
counts as reusable. This is independent of V2's checkpoint throttle.

Live overlay writers also support
`set_write_throttle_threshold(Some(bytes))` for outstanding dedicated
payload bytes on one stream. The minimum is 16 MiB. `None` (the default)
disables the cap. Both setters return the previous setting. Dedicated-only
routing bypasses these gates. Under shared pressure, writes wait in FIFO
order without holding the file mutex. A dedicated completion releases one
eligible waiter even above the threshold. If no completion is outstanding,
one write can proceed rather than waiting indefinitely. A stream at its own
byte cap does not stall other streams. On `StorageFull`, the shared worker
retries at three-second intervals until the dedicated operation finishes.

Shared admission pressure requests a flush from the stream holding the
oldest staged record. A per-stream byte limit targets that stream instead.
Above the native 70% active threshold, a retirement
checkpoint also releases the last empty checkpoints of fully drained
siblings. It publishes their native `LowestLsn == HighestLsn == NextLsn`
extents before removing those pins from memory. A stream with staged
records retains its low bound. The prior physical checkpoint and final
queued-write window remain protected across wrap and restart.

[Multi-stream tests](../../crates/libs/fube-log/src/writer/overlay/write/tests.rs)
distinguish an idle sibling from one awaiting dedicated sync, exercise
throttle release and reopen a wrapped ring. A [V2 copy reader test](../../crates/libs/fube-txn/src/kernel/trace_tests/durable.rs)
keeps a dedicated history range readable while two streams reuse a small
shared ring. Shared retirement never advances the dedicated logical head.

### Overlay container lifecycle

`OverlayLog::create_sparse(path, id, size, geometry)` creates the shared
container and its `:MBInfo` catalog in a trusted directory. Use
`create_logical_stream(id, path, size, max_record_size, max_metadata_size)`
with a new dedicated path. Sizes are bytes. As in `OverlayStreamFS.cpp`,
the dedicated container ID is the stream ID, its stream count is four and
its ring includes an extra 25% before rounding to the queued write depth.
`create_container_with_options` accepts `LogicalLogOptions` to choose
preallocation instead of the default sparse policy for a new dedicated file.
The catalog records absolute paths (at most 295 UTF-16 units). Paths must
remain stable across restarts; disk-ID-based discovery is not implemented.

Creation records `Creating`, creates the shared stream, dedicated container,
dedicated metadata and dedicated stream, then publishes `Created`.
`delete_logical_stream(id)` rejects live handles, verifies the locked
dedicated file and records `Deleting` before removing its metadata, the
shared stream and the dedicated file, in that order. Only then is the
catalog slot released. Other streams remain writable. After an interrupted
transition, close handles and use `OverlayLog::resume(path, id)`. Following
`overlaylog.cpp`'s `LCEntryCallback`, Open reconciles `Created` streams and
finishes deleting `Creating` and `Deleting` entries. A missing file on a
`Created` stream is an error, not a request to create it. `stream_ids()`
lists the surviving registrations; `open_logical_stream(id)` returns a
paired writer without requiring the dedicated path.

`MBInfoAccess.h` defines two copies of each section, in separate halves of
the sidecar. Each 256-byte header records its logical offset, generation,
section size, version and checksum length. The newest valid KTL CRC64
generation wins independently per section. Shared sections contain 63
1 KiB slots after a 1 KiB header. Fube syncs each lifecycle disposition to
both generations before proceeding, so losing one copy cannot revert an
acknowledged create to cleanup. Dedicated sections have a 4 KiB header
and the configured metadata capacity (a multiple of 4 KiB).
`write_stream_metadata(id, bytes)` alternates copies; `read_stream_metadata(id)`
returns `None` for never-written metadata and `Some` even for an empty write.

[Lifecycle tests](../../crates/libs/fube-log/src/writer/overlay/lifecycle/tests.rs)
interrupt creation, deletion and recovery, damage one or both metadata
copies, replace a dedicated file and reuse an ID alongside a live sibling.
This is Rust-only qualification, not a mount by a native KTL logger.

### Persistent stream aliases

`OverlayLog::create_container` can record the initial alias in the same
`Creating` entry as the immutable stream ID and dedicated path. The
`SharedLCEntry` name is a NUL-terminated UTF-16 string at byte 44, before
the path at byte 302. Names are case-sensitive, nonempty and at most 128
UTF-16 units; embedded NULs are invalid. `resolve_alias` returns `None` for
an absent name. `assign_alias` replaces the stream's old name and detaches
the prior owner of the requested name. `remove_alias` clears the name but
does not delete the stream. Conflicting persisted names fail Open.

`replace_alias_logs(source, current, backup)` follows OpenSF
`PhysicalLog.cpp:880-1092`: resolve current and source before deleting
the previous backup, assign backup to the old current ID and assign current
to the source ID. Each catalog change is synced. The dedicated files never
move. `recover_alias_logs(current, backup)` keeps current if present,
otherwise restores backup to current. It never promotes source. The
[process-exit cases](../../crates/libs/fube-log/src/writer/overlay/lifecycle/tests.rs)
interrupt all three steps, reopen twice and check an unrelated stream.

### Truncation and ring reuse

`truncate_head(position)` requests a monotonically increasing first readable
byte. The request may reach the buffered write position but cannot exceed
it. **The request alone neither publishes the head nor frees space.** The
next nonempty marked write or successful tail cut carries the new head.
An empty marked flush or an ordinary unmarked flush does not publish it.
Leave room for that write and its checkpoints before the log fills.

`truncate_tail(position)` requires a position strictly below the current
write position and strictly above any requested head. It first flushes
pending bytes without a marker, then writes a zero-byte marked record at
ASN `position + 1` with a new operation ID. The next append reuses that
ASN at a higher version. An unmarked replacement retains the zero-byte
marker at the beginning of its data so it cannot expose the new suffix.
Moving the logical tail does not rewind physical LSNs or reclaim space.

The physical cutoff excludes the record containing the new head. The
writer records the preceding ASN as the inclusive truncation point and
uses the minimum physical LSN from that ASN onward minus one as the low
bound. When that removes entries, the writer forces a physical directory
checkpoint in the marked batch. Only after syncing that batch can it
retire blocks below **all** streams' low bounds, preserving the prior
physical checkpoint and the final queued-write-depth recovery window.
An older default stream can therefore pin the ring.

Sparse logs punch out retired whole blocks with Linux `FALLOC_FL_PUNCH_HOLE`
and `FALLOC_FL_KEEP_SIZE`. Preallocated logs retain their disk reservation,
using `FALLOC_FL_ZERO_RANGE` or explicit zero writes where unsupported.
Both paths sync before reuse. A trim or sync failure fences the writer; the
marker may already be durable. Writes split at the ring boundary without
touching either master. This synchronous, marker-gated policy differs
from native background truncation and does not support default-stream
truncation.

## Offline record reads

`read_record_header` takes an exact, block-aligned **physical byte LSN**.
It maps through the ring, checks the full LSN to reject an older turn of the
ring, and verifies the log identity, backlinks, lengths and two-part checksum.
The checksum covers the common header starting at the log ID, then metadata,
then the four leading LSNs. It excludes header padding and the I/O payload.
Reads use a fixed 4 KiB buffer even for wrapped metadata. A valid header
alone does not establish that a record is live, complete or recoverable.

For verified reads, use the recovered directory to open a user stream.
The handle recovers its index once, borrows the offline container and
exposes the index read-only through `index()`.

```rust
use fube_log::{ReadType, RvdContainer};
use std::io;
use std::path::Path;
use uuid::Uuid;

fn read_value(path: &Path, log_id: Uuid, stream_id: Uuid, asn: u64)
    -> io::Result<Vec<u8>>
{
    let log = RvdContainer::open(path, log_id)?;
    let recovered = log.recover_physical_log()?.ok_or(io::ErrorKind::NotFound)?;
    let stream = log.open_stream(&recovered.directory, stream_id)?;
    Ok(stream.read(asn, ReadType::Exact)?.io_buffer)
}
```

| `ReadType` | Selection among retained ASNs |
| --- | --- |
| `Exact` | Requested ASN only |
| `Next` / `Previous` | Strict neighbor of an **existing** ASN |
| `NextFromSpecificAsn` / `PreviousFromSpecificAsn` | Strict neighbor even if the requested ASN is absent |
| `Containing` | Greatest ASN at or below the request, not a payload length check |

A missing selection returns `NotFound`. For example, with ASNs 10 and 30,
`Next` from 20 fails, `NextFromSpecificAsn` returns 30 and `Containing`
returns 10. Selection uses ASN order, not physical write order.

`UserRecord` returns the selected ASN, version, physical LSN, application
metadata and complete I/O buffer. Each read checks the recovered mapping
against the on-disk identity and extent, verifies both CRCs, and strips the
reserved headers and padding using KTL's actual metadata length. Embedded
and trailing zero bytes are preserved. A corrupt selected version fails
instead of falling back to an older version. This is a physical record
read, not logical stream reassembly.

## Offline physical recovery

`recover_physical_log()` returns `None` for a zero-filled ring. Otherwise it
returns the highest correctly placed header found, the last accepted physical
record and the stream directory through that record. `directory.next_lsn` is
the first byte after the recovered prefix. The file is never truncated or
repaired. Only use this on a quiescent file.

The offline search scans the ring in 64 KiB pages, skipping sparse holes with
Linux `SEEK_DATA` when supported. This trades the native chunk binary search
for a linear scan of allocated space without assuming a particular allocation
pattern. Each candidate must map to its actual file position and pass the
common record checks. Recovery then:

1. Searches the final queued-write-depth window for the first gap in a run
   of consecutive records. Parallel writes after a gap do not extend the run.
2. Checks the uncertain records starting at the writer's highest observed
   completion (or zero). Default and logical KTL user streams require the
   24-byte verification header, signature and CRC64 over the full I/O buffer,
   including across a ring wrap. Physical and per-stream checkpoints have
   no user I/O buffer. Unknown user verifiers return `Unsupported`.
3. Stops before a failed payload verification, then recovers stream limits
   from the accepted record's physical checkpoint. Earlier records outside
   the uncertain window are not exhaustively payload-verified.

This reader fails closed on ambiguous damage: a nonzero ring with no valid
header, a malformed nonzero sparse hole, or a missing or damaged completion
anchor is an error, not a new empty log. Even a header beyond a hole can
carry evidence of an earlier completion. This is stricter than native paths
that can report an empty log after an initial CRC failure. A recovered
physical record is **not** a logical stream flush marker or a V2 commit.

## Physical stream directory

`recover_stream_directory(completed_lsn)` takes the **starting byte LSN**
of a record independently known to have completed, not a next-write offset
or a V2 commit LSN. Passing a physical checkpoint reads that snapshot. For a
later record the reader follows its physical checkpoint link and scans every
intervening record up to and including the supplied record. It checks stream
identity, type, links and header plus payload lengths, and rejects gaps,
overlaps, an intervening physical checkpoint or extents larger than the ring.
It does not select a tail by looking for the highest valid checksum.

The physical checkpoint contains a count and reserved word, then 56-byte
stream slots. Only that table is buffered, not the user records. Free,
unassigned and deleting entries do not identify live streams. The returned
directory includes the internal checkpoint stream, advanced past the
checkpoint itself because the table was captured before its write. At LSN
zero its three on-disk positions must be null. A null previous-stream link
after the checkpoint can represent a truncation and resets that stream's
low bound without advancing the checkpoint's conservative global low bound.
The low bound is not necessarily a record address: native ASN truncation
can retain the byte just before a record.

## Per-stream index recovery

Pass the recovered directory and a stream UUID to
`recover_stream_index(&directory, stream_id)`. The directory is bound to
the container's UUID and creation signature. An absent stream returns
`NotFound`; an empty stream or the internal physical checkpoint stream has
no user index. The same directory can serve multiple stream opens without
repeating physical tail discovery.

Recovery starts at that stream's highest accepted record, not the highest
header on disk. It follows decreasing same-stream links to the low bound or
the newest **stream** checkpoint. Unlike a physical checkpoint, this record
contains 32-byte ASN mappings and 16-byte LSN entries. Recovery consumes
segments in descending order. Nonfinal segments have a fixed size of one
eighth of the configured maximum record size. Earlier segments may be absent
only when they fall below the stream's retained range. Only the last segment
is added to the physical index; `checkpoint_lsn` identifies the lowest
segment read. Older user records represented by the tables are not reread.

`StreamIndex::asns` maps application sequence numbers to the highest
observed version and its physical address. An equal version colliding with
the selected entry is a structure error. `StreamIndex::lsns` tracks physical
extents, including superseded versions still retained. The largest recorded
ASN truncation point is inclusive. Because ASN order can differ from write
order, the physical cutoff uses the minimum LSN of the last removed ASN
and all higher ASNs. Every surviving mapping must have a physical index
entry. Reconstructing the index does not verify historical payloads or
recover the KTL logical stream's flush marker.

## Source and verification

Source baseline: Service Fabric `887a7e5bd2de155adab9d4a74c68faa9e691ee0f`,
under `src/prod/ktl/src/`:

| Native source | Rust responsibility |
| --- | --- |
| `logger/src/InternalKtlLogger.h`, `logger/inc/PhysLogManager.h` | Geometry, master fields, physical header and ring mapping |
| `logger/src/KtlLog.AsyncCreateLog.cpp`, `logger/src/KtlLogRecovery.cpp` | Size rounding, master placement and validation precedence |
| `logger/src/KtlLog.cpp`, `logger/src/KtlLogStream.AsyncWriteStream.cpp` | Stream slot states and physical checkpoint capture |
| `logger/src/KtlLogRecovery.cpp`, `logger/src/InternalKtlLogger.cpp` | Completed-prefix stream limits and inclusive truncation positions |
| `logger/src/KtlLogRecovery.cpp`, `logger/src/KtlLog.AsyncMountLog.cpp` | Write-depth window, completed-record anchor and user verification |
| `logger/src/KtlLogStreamRecovery.cpp`, `logger/src/InternalKtlLogger.cpp` | Backward stream scan, version selection, index truncation and cross-checks |
| `logger/src/KtlLogStream.AsyncReadStream.cpp`, `logger/src/InternalKtlLogger.cpp` | Six ASN read modes, range and user identity checks |
| `logger/src/KtlLog.AsyncCreateLogStream.cpp`, `logger/src/KtlLogStream.AsyncWriteStream.cpp` | Forced directory snapshots, write quota, checkpoint intervals, multipart spacing and final-segment tracking |
| `logger/src/KtlLog.cpp`, `logger/src/KtlLogStream.AsyncWriteStream.cpp` | Minimum retained LSN, protected recovery window and split trim ranges |
| `logger/src/KtlLog.cpp`, `logger/src/KtlLog.AsyncOpenLogStream.cpp` | Restore physical cursors, stream limits and recovered indexes for continued writes |
| `src/kchecksum.cpp` | Incremental `KChecksum::Crc64`, not CRC32 or CRC64-ECMA |

Logical layout and recovery use `src/prod/src/data/logicallog/LogicalLog.cpp`,
`LogicalLogBuffer.cpp` and `src/prod/src/ktllogger/sys/` (`inc/KLogicalLog.h`,
`ktlshim/OverlayStream.cpp`, `LLRecord.cpp` and `coalescerecords.cpp`).

Run `cargo test --locked -p fube-log`. The checksum vectors in the tests
come from a local Clang probe using the native layout declarations,
`RvdLogMasterBlock::Validate`, `RvdLogRecordHeader::ChecksumIsValid` and
CRC routines with ABI adapters and `-fshort-wchar`. The probe also validated
both Rust-created masters and produced a wrapped record read by Rust.
A separate native layout probe verified the two-slot initial physical
checkpoint checksum (248 checked bytes in one 4 KiB block).
The per-stream fixture matches the CRC of a native
`RvdLogUserStreamCheckPointRecordHeader` with three entries in each table
(312 checked bytes). Tests also cover a three-segment checkpoint, a trimmed
prefix, duplicate versions, malformed tables and cross-container rejection.
The wrapped-payload test uses the checksum from native `KtlLogVerify`
(`src/prod/src/ktllogger/sys/ktlshim/LLRecord.cpp`) over two 4 KiB elements
using a buffer adapter. A subprocess test syncs a fixture prefix, writes the
next header and only half its payload, then exits without running destructors.
Reopening recovers the prefix, indexes the prior version of the overwritten
ASN and leaves the torn record untouched. This
tests process interruption, not device power loss or an application restart.
The writer subprocess separately exits after successfully syncing writes to
two streams. A local Clang probe with ABI and I/O buffer adapters ran the native
`IsBasicallyValid` and `ChecksumIsValid` methods over all seven resulting
records and `KtlLogVerify::VerifyRecordCallback` over all three user records.
It also checked the metadata, ASN versions and both types of checkpoint.
The Rust read tests verify both subprocess results, historical payload
corruption outside the recovery window, wrapped I/O, metadata padding,
truncation and navigation across gaps. The metadata-length convention
follows `src/prod/src/ktllogger/sys/ktlshim/StreamShimKernel.cpp`.
The logical writer subprocess leaves 16,262 bytes physically present, with
16,256 bytes marked across two blocks and six unmarked bytes in operation
three. A Clang probe using the native `FindLogicalLogHeaders`,
`ComputeStreamBlockHeaderCRC` and `ComputeDataBlockCRC` with buffer adapters
verified all three Rust-generated frames, including their exact data bytes.
Truncation tests cover a rejected marker-plus-checkpoint batch, a pinned
second stream, a split payload at the end of the ring, and process exit
after more than three passes through a fixed 1 MiB ring. Recovery checks
the exact retained bytes and excludes the unmarked suffix. The resumed
writer then appends 80 more marked blocks, reusing the ring again. Separate
tests resume a multipart checkpoint, replace an entirely unmarked stream,
exercise competing file locks and reject damaged records without repair.
The ordinary tests require neither Clang nor an SF checkout.

This checks the file format, not a mount by a running KTL logger. Physical
tail repair, application-defined verification callbacks and default-stream
truncation are not implemented.
