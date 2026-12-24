# Fube Txn A2: deployed volatile Rust replicas

The [sample](../../crates/samples/rust-txn-app/src/main.rs) registers
`RustTxnType` with the native SF host. One singleton partition uses three
Rust replicas, minimum two. Each returns the public V2 composite from Open.
The [marker provider](../../crates/samples/rust-txn-app/src/provider.rs)
records each unique byte with its Apply and commit LSNs. A repeated marker
is an error. This is a bounded diagnostic fixture, not a collection, client
retry protocol or durable store. **Apply alone does not prove commit.**

## Run

Use only a disposable [Linux onebox](../UbuntuOnebox.md) with the pinned
image. The cluster and test HTTP endpoints are unauthenticated. Allow room
for SF log preallocation (about 16 GiB on the test machine), plus application
and build space. The cluster account and SF application account both need
to traverse the data volume. Do not run against a shared deployment.

```sh
umask 077
mkdir -p build
run=$(mktemp -d build/txn-a2.XXXXXXXX)
name=txn-a2-$(date +%s)
CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_DEV_STRIP=debuginfo \
  python3 -m tests.onebox.txn build "$run/bundle"
python3 scripts/onebox_ctl.py create "$name" --timeout 2100 \
  --github-output "$run/owner" >"$run/create.log"
python3 -m tests.onebox.txn run "$run/bundle" --name "$name" \
  --owner-file "$run/owner" --report "$run/report.json"
```

Use a separate, new report path on each attempt. The [runner](../../tests/onebox/txn.py)
requires the original allocation capability and verifies the container and
bundle. It creates a unique application and type and cleans them up in
`finally`. It **does not destroy the onebox**. After verifying ownership,
including on failure, run:

```sh
python3 scripts/onebox_ctl.py destroy "$name" --confirm "$name"
```

Keep the output directory private. It contains allocation credentials,
deployment identities and process evidence. Build and run separately: the
runner needs Docker and the prepared Linux binaries, not a Rust compiler.

## Observed results

SF 11.8.121.4, Linux x86-64, five nodes in one container. The final run
used an 8 MiB volatile log, 1 MiB checkpoint and minimum-log thresholds,
truncation/throttle factors 2/4, one V1 provider capture and a 30-second
callback timeout. The independent [observer](../../crates/libs/fube-client/examples/runtime_observer.rs)
correlated native placement, discovery, deployed PIDs and HTTP identities.
Process checks matched executable hashes and found no native SF libraries.

| Scenario | Result |
|---|---|
| Ordinary and interleaved commits | Markers 2 and 3 applied at LSNs 7 and 8 and committed together at 12; marker 4 committed at 10. All three replicas recorded four Unlock calls. |
| No-write MovePrimary | N0050 to N0040 advanced stable progress from 14 to 15 without a client write. The demoted route rejected a write with HTTP 503. |
| Pressure | Sixteen 200 KiB writes produced two completed provider checkpoints on each replica. |
| Interrupted Full copy | With the source stream held, FM reported InBuild. The RA deployment identified the unreadable IdleSecondary even though FM had no client address. Non-force removal interrupted the build; a different replica installed the snapshot and converged. |
| Unavailable ACK quorum | Paused both verified secondary processes. Marker 210 applied at 50 while stability stayed at 49 and the caller remained pending. The same processes resumed and the call committed. |
| Pending-work failover | All three tails reached 54 with an open transaction. Native primary removal promoted N0010. A later write committed at 59. All replicas agreed on exactly 22 markers, excluding the two pending markers and the rejected write. |

The first attempts exposed scratch-volume traversal permissions and an
incorrect assumption that FM publishes InBuild client addresses. The final
run verified application deletion and type unprovisioning. Separate guarded
teardown verified container, volume and network absence.

The build used the Phase 8 commit `0e466d5` plus the A2 changes. The source
input digest was rechecked against the committed tree `a2bf075`.
SHA-256 identifiers for this run:

```text
source inputs  2a40e25f3840a5915f1ebd367bcbe9e9a85223524070dfbda55374aa7a38b85a
rust-txn-app   798e4dee161d80b993428dd86d8cd6e08c84786c7db1fb65b76402ff182563bb
observer       b00bcb03bbaae64fbb3cdce8a117e28f339b9a7c3bf7c259b495a8efc7843c02
report         a8f8c419871197ba0ae6f5c0c9e53c1eecfe18c87b4f365b0cc4ffc05054f3e8
```

## Source and application checks

The [runner](../../tests/onebox/txn.py) checks relationships rather than
requiring the example LSNs above. The recorded run also passed these
checks when re-evaluated offline:

- `OperationProcessor::ApplyCallback`: a single-operation Begin has the
  same Apply and commit LSN. Each constituent of a multi-write transaction
  has its own earlier LSN and shares the End LSN. A role change or Full
  copy must preserve these pairs and the provider ID.
- `TransactionManager::ProcessLogicalRecordOnPrimaryAsync`: Apply can
  precede quorum, but Unlock must wait. During the pause the primary
  reported 20 Unlocks. Resumption raised that count to 21 without a
  second Apply.
- `LoggingReplicatorImpl::AbortPendingTransactionsOrAddBarrierOnBecomingPrimary`:
  failover must advance stable progress beyond pending work without a
  client write. The [promotion test](../../crates/libs/fube-txn/src/kernel/phase2_tests.rs)
  independently checks abort Ends for two interleaved chains and a
  subsequent successful write. Marker absence alone cannot prove an End.

This establishes the observed all-Rust profile only. It does not prove
native V2 wire compatibility, cold recovery, or SF's `InQuorumLoss` status.
See the [scope and deferred work](FubeDataV2Design.md#refactor-plan).
