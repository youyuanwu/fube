# Fube Log: KTL physical containers

[`fube-log`](../../crates/libs/fube-log) implements the Linux x86-64 KTL RVD
1.1 file layout, not an alternative application log format. Its blocking APIs
operate on single offline physical files. Neither the [V2 replicator](FubeTxn.md)
nor [TStore](FubeStore.md) uses disk storage yet.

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

`read_record_header` takes an exact, block-aligned **physical byte LSN**.
It maps through the ring, checks the full LSN to reject an older turn of the
ring, and verifies the log identity, backlinks, lengths and two-part checksum.
The checksum covers the common header starting at the log ID, then metadata,
then the four leading LSNs. It excludes header padding and the I/O payload.
Reads use a fixed 4 KiB buffer even for wrapped metadata. A valid header
alone does not establish that a record is live, complete or recoverable.

## Source and verification

Source baseline: Service Fabric `887a7e5bd2de155adab9d4a74c68faa9e691ee0f`,
under `src/prod/ktl/src/`:

| Native source | Rust responsibility |
| --- | --- |
| `logger/src/InternalKtlLogger.h`, `logger/inc/PhysLogManager.h` | Geometry, master fields, physical header and ring mapping |
| `logger/src/KtlLog.AsyncCreateLog.cpp`, `logger/src/KtlLogRecovery.cpp` | Size rounding, master placement and validation precedence |
| `src/kchecksum.cpp` | Incremental `KChecksum::Crc64`, not CRC32 or CRC64-ECMA |

Run `cargo test --locked -p fube-log`. The checksum vectors in the tests
come from a local Clang probe using the native layout declarations,
`RvdLogMasterBlock::Validate`, `RvdLogRecordHeader::ChecksumIsValid` and
CRC routines with ABI adapters and `-fshort-wchar`. The probe also validated
both Rust-created masters and produced a wrapped record read by Rust.
The ordinary tests require neither Clang nor an SF checkout.

This checks the file format, not a mount by a running KTL logger. Stream
directories, record writes, shared/dedicated overlay metadata, logical flush
markers, tail recovery and truncation are not implemented.
