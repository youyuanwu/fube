# Development

Use the toolchain in `rust-toolchain.toml` and Python 3.11+. The workspace does
not require `protoc`, app packaging tools, or a sibling repository.
The workspace and Python test infrastructure support Linux only; non-Linux
targets fail explicitly instead of compiling portability fallbacks or skipping
Linux tests. Native Service Fabric qualification remains Linux x86-64 only.
Windows-named COM/PAL interfaces and native GUID byte ordering are retained
because the Linux Service Fabric ABI/protocol requires them.

## Test layout and CI partitions

Python test code lives under `tests/`; reusable cluster lifecycle commands stay
under `scripts/`. Run module commands from the repository root, without a
`PYTHONPATH` override. Rust unit/integration tests remain with their crates.
[`tests/suites.toml`](../tests/suites.toml) defines suite selectors, profiles,
timeouts, report inventories and ordered onebox partitions. Python's standard
`tomllib` reads it; no additional framework or package is required.

```text
tests/
  suites.toml                      suite/partition and expected coverage definitions
  suites.py                        strict manifest validation
  run.py                           suite runner and CI matrix output
  offline/
    cluster/                       lifecycle, topology, diagnostics
    native_runtime/                standalone harness models
    onebox/
      client_runtime/              runtime harness models
      native_data/                 common and mixed-native data harness models
      shared/                      CI receipts, aggregation, partition routing
  native_runtime/runner.py         clusterless native acceptance
  onebox/
    client_runtime/                partition alias, client and runtime validators
    native_data/                   partition alias, V1 workload and validator
    txn.py, txn_validation.py      volatile V2 workload and receipt validator
    shared/
      bundle.py                    shared artifact checks
      data.py                      replication runner and bundle producer
      runtime.py                   runtime harness and bundle producer
      evidence.py                  bounded receipt I/O and JSON projection
      provenance.py                checkout, producer and artifact verification
      ci.py                        CLI, suite dispatch and emergency cleanup
      fixture.py                   partition-owned onebox startup and finalization
```

The two onebox directory names map to the existing `client-runtime` and
`native-data` CI workers. The Linux producer emits the worker matrix from this
file. CI invokes `python3 -m tests.run --partition "$WORKER_ROUTE" ...`; YAML
retains prerequisites, pinned image building, artifact transfer and an
`always()` emergency-cleanup step, not normal cluster lifecycle or suite lists.

The manifest selects supported runners (`unittest`, archived `nextest`, data,
strict legacy, standalone native runtime), not arbitrary shell commands.
Unknown options/references, duplicate or unassigned onebox suites, invalid
resource scopes and empty unittest selections fail. Each onebox suite must be
assigned exactly once. Move a **whole suite** between partition lists to change
distribution; shared-state scenario implementations and their order remain in
Python. This is not automatic per-test sharding.

Each partition acquires one onebox fixture. Before allocation the runner checks
output/config paths and validates the strict selected-producer receipt,
bundle tar, extracted binaries and any native-client archive. It requires the
pinned image to be built already; there is no compiler or image-build fallback.
The existing guarded controller creates the cluster, publishes its immutable
original owner before fallible startup, and waits for native readiness. A fresh
ownership/health check gates suite execution.

Partition execution is ordered and non-fail-fast: a failed/timed-out suite stays
failed while later suites still run. Suites continue owning only their minted
applications/services, not the cluster. In `finally`, the fixture collects
credential-safe diagnostics on failure under the original-owner guard and
destroys its owned allocation, independently verifying resource absence. Partial startup,
suite interruption and diagnostic failure still attempt teardown. Replacement
owners and colliding allocations are never adopted or deleted.

`--existing-owner OWNER` (also accepted as `--owner`) explicitly reuses a
caller-owned healthy allocation and **retains it**, including after failure.
It publishes no emergency-destroy capability. CI instead creates and destroys
its own allocation. Normal partition
commands require `--name`, `--bundle-tar`, `--prebuilt`, `--producer` and a new
`--report-dir`; native-client partitions also require their archive, private
config directory and fixture owner. The shared whole-profile commands below
remain available for local qualification.

In CI, `--github-output` publishes the masked original capability immediately;
`cleaned=true` is emitted only after verified teardown. An `always()` emergency
step retries cleanup with that exact capability when normal cleanup did not
complete, including cancellation that prevents Python finalization. Its receipt
is separate and cannot overwrite/heal a failed normal run. Runner loss can still
prevent all cleanup; no in-process fixture guarantees recovery from host loss.

The five native-client tests remain crate-local and execute
through nextest, with `--no-tests fail`, before Rust data and legacy in their
current partition. Private fixture configs/journals stay outside uploaded
diagnostic directories. Before teardown, the worker checks the actual typed
suite reports, complete manifest-derived scenario coverage, source/binary
identity, original allocation and execution interval. A successful child exit
without valid behavioral results cannot pass. Cleanup independently verifies
absence of the original resources and affects the worker's exit status.

Reports are local intermediate results, not success artifacts. A successful
partition prints its outcome and removes its new report directory. Failed runs
retain suite reports, fixture/input/cleanup details and credential-safe cluster
diagnostics; diagnostics are collected before teardown when possible. Cleanup
failure also retains diagnostics. CI uploads these files only on failure or
cancellation. It does not seal reports or download/revalidate them in a later
job.

Offline groups mirror these responsibilities and are selected by suite name:

```sh
python3 -m tests.run --suite offline
python3 -m tests.run --suite cluster_models
python3 -m tests.run --suite runtime_models
python3 -m tests.run --suite data_models
python3 -m tests.run --suite ci_models
python3 -m tests.run --suite native_runtime_models
python3 -m tests.run --matrix
python3 -m tests.run --partition client-runtime --help
```

Direct `unittest discover -s tests/offline -t .` remains available for targeted
Python debugging. The shared harness commands below retain local whole-profile
qualification and upstream bundle production.

## Rust producer and compiler-free consumers

The [Rust producer](../.github/workflows/rust-build.yaml) builds all workspace
binaries/examples and a workspace-wide, all-target/all-feature nextest archive.
It uses Ubuntu 22.04 x86-64 so its native executables also run on the oldest
acceptance runner, rather than depending on Ubuntu 24.04's newer glibc.
It publishes `rust-tests`, `onebox-binaries` and `native-runtime-binaries`.
The single `onebox-binaries.tar` contains `data/` (V1, including the runtime
bundle in `data/legacy/`) and `txn/` (V2). V1 and the standalone native
runtime are packaged first. V2 is built separately without workspace-wide
features so the service does not inherit qualification hooks. Each subtree
keeps its own observer executable and hashes. Tar bundles preserve executable permissions.
These stable artifact names are overwritten only when the producer rebuilds;
consumers verify their bytes against the selected producer receipt.

The selected producer receipt binds the archive and native bundles to
the actual checkout/tree, PR identity, run/attempt, target, debug profile,
Rust/Cargo/nextest versions, lockfile and toolchain file. Archive-only Rust tests,
standalone native acceptance and onebox workers depend only on this producer
and run without building Rust. Standalone acceptance verifies the bundle before
native preflight; missing, changed or wrong-source binaries fail without a
compiler fallback.
Consumers use the producer attempt exported by the build job, not their own
execution attempt. Failed-jobs reruns can therefore reuse the exact successful
build. Full reruns replace the stable binary/archive artifacts without upload
name collisions and publish a new attempt-bound producer receipt.

Python offline tests and Rust quality checks run independently of the producer.
Quality covers formatting, production-only native-free library checks,
workspace Clippy/docs and doctests. Nextest does not include doctests.
The [external-FM runner's process tests](../crates/tools/fube-node-runner/README.md#process-binary-tests)
run as ordinary archived Rust tests. They launch actual `fube-node` binaries
and application children under a native fixture FM; no Docker image or container
qualification job is required. Container deployment belongs to the user.
The existing **Linux onebox native client** aggregate also requires successful
archived Rust tests, Rust quality, Python tests and standalone acceptance;
failed, skipped or cancelled checks cannot pass the final gate.

The Python `--build-bundle` commands below now only package existing Cargo
outputs and record dependency graphs with `cargo tree --locked`; they never
compile. Build the required binaries/examples explicitly first.

## Native application-package upload

Build the native development CLI with `cargo build --locked -p fube-cli`:

```sh
target/debug/fube --endpoint 127.0.0.1:19000 --unsecured \
  application upload --path ./MyApp --timeout 300
```

This uses fube-client's native TCP ImageStore upload, not sfctl/REST or a
container-side package copy. The destination is the local directory's final
name. The timeout is in seconds and bounds the whole CLI operation, including
connection establishment. Native AtomicCopy replaces the destination directory
and publishes completion markers after its contents; failure is not rollback.
Only native `fabric:ImageStore` through an explicitly unsecured numeric-unicast
gateway with a nonzero port is supported. Upload owns a separate furpc Channel
and captures one Peer. Ordinary one-way ingress services authorize Actor 25/27
semantic ACKs; body interpretation and package policy stay in the client.
These ACKs are neither ordinary RPC responses nor furpc native notifications.
The maintained CLI configures `ImageStoreClient::endpoint_clear`, establishes
its actual `Channel`, and awaits `ImageStoreClient::new` with explicit options
before the upload operation. This captures the Peer and installs ingress but
sends no native ImageStore session request. The CLI's original whole-operation
deadline remains enclosing. Drop follows furpc ownership; there is no legacy
client close/abort/closure-observer compatibility layer.
See [Rust FabricClient](transport/RustFabricClient.md) for the
library API, transfer limits and cancellation behavior.

The existing CI uploader remains unchanged. The opt-in live qualification
compares native SDK and Rust upload inventories, replaces stale content,
provisions the Rust-uploaded package, independently resolves/contacts the app,
and checks deployed Data bytes against the source. It needs a healthy
caller-owned onebox, the original `--github-output` owner file from its creation,
and prebuilt executables:

```sh
cargo build --locked -p fube-cli -p rust-runtime-app -p fube-client --bins --examples
cargo build --locked -p native-replicator-oracle --example image_store_copy
python3 -m tests.onebox.native_upload --name native-upload \
  --owner-file /private/native-upload-owner.txt \
  --cli target/debug/fube --app target/debug/rust-runtime-app \
  --observer target/debug/examples/runtime_observer \
  --native-oracle target/debug/examples/image_store_copy \
  --report /private/fresh-upload-report.json
```

The native SDK reference runs inside the owned SF container and uses real mssf
bindings; sfctl is used only for management/cleanup. The test removes its unique
workloads and temporary packages, but retains the caller-owned onebox. It
prints the outcome; optional `--report` requires a fresh absolute path and retains
native/Rust/expected inventories, deployed Data hashes, executable hashes and
confirmed owned cleanup, without the private allocation capability.
This live scenario proves native upload/content, not injected cancellation.
fube-client synthetic wire/model-peer tests remain retired. The caller decides
whether to retain or explicitly destroy its allocation afterward.

## Native-free checks

```sh
cargo fmt --all -- --check
cargo check --locked --workspace --all-targets --all-features
cargo test --locked -p furpc -p fube-client -p fube-test-host
cargo test --locked -p fube-ra-store
cargo test --locked -p fube-ra
cargo test --locked -p fube-hosting
cargo test --locked -p fube-node
cargo clippy --locked --workspace --all-targets --all-features -- -D warnings
RUSTDOCFLAGS='-D warnings' cargo doc --locked --workspace --all-features --no-deps
cargo test --locked --workspace --all-features --doc
python3 -m unittest discover -s tests/offline -t . -p 'test_*.py'
```

For stage-two RA/FM coordination, prebuild workspace binaries/examples and run
the affected RA/store/Hosting/Node/cluster/runtime/data and sample targets with
nextest `--test-threads 4`. Bounded concurrency preserves the finite process,
SQLite-bootstrap and callback budgets on shared hosts. The
[stage-two profile](cluster/MinimalFmCluster.md#node-wide-coordination-stage-2)
separates multi-FT model/store tests, real single-FT IPC/process acceptance and
the 101-case source-pinned codec producer/compiler-free consumer. Native handler
traces, live endpoint publication and clean-commit release-native qualification
remain separate gates.

For task-owned alternate Cargo output storage, build with `CARGO_TARGET_DIR`
and pass that same root explicitly to the maintained data/runtime
`--build-bundle ... --target-dir ...` or standalone native-runtime
`package --output ... --target-dir ...` producer. The default remains `target/`.
Missing selected outputs fail without falling back to default binaries; source,
inventory, hash and no-build consumer checks are unchanged. This moves Cargo
and bundle storage, not Docker's native data volumes.

The [RA protocol foundation](cluster/RaProtocolFoundation.md) adds ordinary
native-free Rust tests and offline catalog/input-validator tests to these same
workspace/offline selections. Its separate [native source-baseline codec
oracle](../tests/ra_protocol/README.md) has explicit Clang/Rust fixture production
and digest/source-bound, compiler-free consumption. It needs no running SF
installation or full native build and does not qualify a deployed native FM/RA.

The live tests are ignored by ordinary `cargo test`. Offline model tests do not
establish native wire compatibility. Unsupported host platforms fail before
Python test discovery.

For the [runtime/replication boundary](runtime/FubeData.md#runtimereplication-boundary),
use serial offline gates (no cluster, native build or nextest archive):

```sh
CARGO_BUILD_JOBS=1 cargo test --locked -p fube-core -p fube-runtime -- --test-threads=1
CARGO_BUILD_JOBS=1 cargo test --locked -p fube-data -p fube-txn -p fube-rap-test-support -p rust-runtime-app -- --test-threads=1
CARGO_BUILD_JOBS=1 cargo test --locked -p fube-txn --test public_runtime -- --test-threads=1
CARGO_BUILD_JOBS=1 cargo test --locked -p fube-log -- --test-threads=1
CARGO_BUILD_JOBS=1 cargo test --locked -p fube-txn --test storage -- --test-threads=1
CARGO_BUILD_JOBS=1 cargo test --locked -p fube-store -- --test-threads=1
CARGO_BUILD_JOBS=1 cargo test --locked -p fube-store --test checkpoint -- --test-threads=1
python3 -m unittest tests.offline.test_runtime_replication_boundary -v
```

The separate default-feature [transactional replicator](runtime/FubeTxn.md#verification) command checks the actual direct/forwarding
service-returned routes without sample feature unification. Native proof/
construction/disposal regressions now belong to runtime's `replication_native`
and `replication_sdk` integration targets; pure lower algorithms remain in data.
Optional implementation `test-hooks` is not a supported application construction
path and is absent from default txn dependencies.
The [TStore](runtime/FubeStore.md) tests exercise a real volatile V2 primary
and secondary through the same public service and replica contracts. The
separate `checkpoint` target checks native-format file pairs, metadata
publication and restart without a replica.

The [Hosting H1 core](cluster/RustHosting.md#implemented-h1-model) adds ordinary
native-free registration, lookup, event/bound and RA-bridge tests to the
existing workspace/archive selections. `cargo check --locked -p fube-hosting
--lib` checks its production-only graph separately from the test-only RA/store
dependencies. These tests use controlled clock/package outcomes and simulated
usage/RAP; they do not execute native Hosting handlers or qualify IPC/deployed
interoperability. The existing RA native-helper evidence is unchanged, not
relabelled as new independent H1 evidence.

The [Hosting port contracts](cluster/RustHosting.md#supplied-port-contracts)
add six behavioral cases in the existing H1 lookup/event targets and a request-only
lookup Rustdoc example. Those original cases and model doctests remain in
`cargo test --locked -p fube-hosting`. Native implementation/test links document semantics,
not newly executed native-handler or deployed conformance.

The [H2 accounting/scheduling profile](cluster/RustHosting.md#implemented-h2-accounting-and-scheduling)
adds actual bounded residency, residual ownership and sequence-fenced scheduling.
Run focused cases before affected/workspace gates:

```sh
cargo test --locked -p fube-hosting --test residency --test lookup_residency --test ra_residency -- --test-threads=1
cargo test --locked -p fube-hosting -p fube-ra -p fube-ra-store --all-features -- --test-threads=1
cargo tree --locked --offline -p fube-hosting -e normal
```

`ra_residency` uses real accounting and actual RA/store proposals under controlled
backend/RAP observations; old `ra_bridge` still simulates usage. Neither is a
running production node. Physical End, deployment, broader/live IPC integration,
required live event consumers and empty-endpoint runtime alignment remain H3/H4
gates; the separate [bootstrap-only IPC/local-lease subset](cluster/RustHosting.md#implemented-h3-bootstrap-only-local-ipc)
is now implemented and qualified independently of this H2 profile.
Source/test inspection is not native execution. Count/byte bounds are logical
retained-payload limits; uncertain releases/unknown-store ownership are retained,
not blindly retried. Ordinary workspace tests keep existing live tests ignored.

The callback/shutdown qualification corrections preserve synchronous native
`Invoke` and once-only End while handing off the existing oracle worker during
blocking callbacks ([context owner](../crates/samples/native-replicator-oracle/src/async_context.rs#L299-L357)).
The [shared runtime model host](../crates/libs/fube-rap-test-support/src/lib.rs#L366-L375)
retains pending probe results, then observes actual ReplicaClose before guarded
Runtime shutdown. Active-callback fencing, actor authority and native Runtime
semantics are not relaxed. The causal regression uses an actually entered
UpdateEpoch callback; cached GetStatus alone is not callback-entry evidence.
These are local ownership/model tests, not new native or deployed qualification.

Close-reply ordering alone proved insufficient for the original SDK target:
an owned library dispatch can still observe retirement after that reply.
The [lifecycle dispatcher](../crates/libs/fube-runtime/src/lifecycle.rs#L274-L349)
now sends only exact `Closed` during requested shutdown through its existing
owned drain, preserving IPC for unregister. Retirement without stop and all
other faults, limits, expiry and active-callback fencing remain terminal.
Controlled admission/result-window tests verify real unregister round trips;
the original SDK full target and fifty predefined exact bootstrap selections
are separate regression evidence, not substituted by a newly green cleanup test.

The [RA P1 store](cluster/RaStore.md) uses bundled SQLite C through
`tokio-rusqlite`; producers need a C compiler and archiver (no SF or system
SQLite development package). Do not override the bundled build with
`LIBSQLITE3_SYS_USE_PKG_CONFIG` or custom `LIBSQLITE3_FLAGS`. Its nonignored
workspace tests are automatically included in the existing `rust-tests` archive
and resource-free `rust_tests` suite. Acceptance consumers execute that archive
with standalone nextest; they do not compile Rust, install SQLite/SF, or start SF.

### API alignment documentation gates

The [current per-method alignment/provenance record](runtime/SfApiAlignment.md)
separates synchronous shape from accepted values, completion and capability.
After documentation/Rustdoc examples change, run:

```sh
cargo fmt --all -- --check
cargo check --locked --workspace --all-targets --all-features
cargo clippy --locked --workspace --all-targets --all-features -- -D warnings
cargo build --locked --workspace --bins --examples --all-features
RUSTDOCFLAGS='-D warnings' cargo doc --locked --workspace --all-features --no-deps
cargo test --locked --workspace --all-features --doc
git diff --check
```

Check relative source/document links and pinned public references as well.
This repository uses plain Markdown and Rustdoc, not a Markdown-site build.
Repeat affected safety/Python tests if executable examples/fixtures/logic
change; prose-only changes do not require another full offline suite.
Doctests are separate from nextest. Local RAP model hosts and oracle ABI doubles
are **offline evidence**, not deployed SF. See the [full RAP runtime result](runtime/RustStatefulRuntime.md#rap-refactor-2026-12-25)
and [separate data evidence](runtime/FubeData.md#executed-qualification).
For a new qualification, create fresh immutable bundles from clean exact
source, then separately run runtime `--full --stateful three` and the selected
complete data profile below. Never relabel an old archive as
built from a later documentation tree or add overlapping suite counts as unique
scenario totals. Historical CI/native outcomes retain their old source identity.

## Standalone native runtime

### Native-free owned local activation

The [bounded local activation guide](cluster/HostingLocalActivation.md) and
[minimal fixture](../crates/samples/hosting-local-app/README.md) describe the
implemented registration-only package/process owner, not deployed RA/RAP:

```sh
env -u LD_LIBRARY_PATH -u FabricConfigFileName \
  cargo test --locked -p hosting-local-app --test activation -- --test-threads=1
cargo test --locked -p fube-local-host -p fube-hosting -p fube-test-host
```

The real Rust package/process/IPC tests are separate from release-native
qualification below. Shared validation/materialization/supervision changes
require both profiles; never inject native loader variables into the Rust child
or relabel a historical receipt as current source.

The same activation target includes the explicit
[volatile stateful registration-only profile](cluster/HostingLocalActivation.md#opt-in-volatile-stateful-registration):
real stateful factory registration and lookup, no replica callback, finite
renewal/withdrawal, unsupported package rejection and owned physical cleanup.
The lifecycle target additionally rejects this profile before stateless Node
construction. These tests are native-free Hosting evidence, not stateful
RA/RAP deployment or M2 qualification.

The lifecycle target also covers the separately admitted
[volatile Idle Open/Close profile](cluster/HostingLocalActivation.md#opt-in-volatile-stateful-local-lifecycle):
real public stateful/control callbacks, no Primary/write authority, held final
disposal, close-error cleanup, duplicate/stale traffic, exact usage release and
lease loss during Opening/Open. The RA entity target holds actual commits and
rejects foreign/Primary completions. These are local native-free lifecycle
tests, not FM/peer stateful or data/copy/quorum qualification. Run the existing
affected targets and quality/native-regression gates below.

Its opt-in `--stateful-lifecycle --data-replicator` fixture additionally exercises
the actual `fube-data` engine through normal public construction. The same
lifecycle target checks denied Idle writes without sequence consumption, the
native-shaped replication endpoint and actual listener, separate held provider/
service disposal, direct ForceAbort and Opening/Open lease loss. Hard process
fencing is not a graceful destructor receipt. No acknowledged data, Primary,
copy/build, FM/peer or recovery evidence is implied; custom-control tests remain.

The separate `--stateful-primary` fixture requires
`Profile::VolatileStatefulPrimaryLifecycle` and
`Node::open_stateful_primary` for one fresh volatile 1/1 lifetime. Its lifecycle
tests use independent application clients for public write admission, actual
provider application, separate quorum completion and value readback, plus denied
pre-readiness writes, joined provider/service/listener disposal and Opening/
serving lease loss. RA tests hold/veto actual commits and reject mismatched
completions, promotion/reconfiguration and reopen. This is trusted-local initial
Primary evidence, not FM AddPrimary/peer choreography, native stateful
qualification, request-ledger/recovery or full P4/M2.

### Owned local stateless RA/RAP

The minimal FM tool also supports `--stateful-singleton` with the prebuilt
`hosting-local-app`. Its native-shaped AddPrimary/Reply path has distinct
network authorization, native initial Primary deactivation info, commit/unknown
barriers and original-lifetime action retry. Normal DeleteReplica/Reply now
uses the same original lifetime, committed Close, held provider/service disposal
and exact original H2 release. Lost deletion replies retry without recreation;
FM requires both semantic completion and the source-bound Node disposal proof.
Original singleton app-host loss now also has real ReplicaUp/Reply delivery:
native Down stage with a dropped payload, processed-list ACK and closed-FT
metadata deletion, never a graceful-disposal or recovery receipt. Focused
`fm_stateful_terminal`, `stateful_loss_is` and `stateful_app_terminal` cases cover actual
commit veto/unknown outcomes, real app crash/lease expiry, stale/duplicate ACKs,
the native-default 30-second lost-ACK retry and independent sibling data.
The down cases also cover graceful Close of the original FM singleton, held
provider/service disposal with no premature reporting/release, both listener
releases while the host remains alive and original disposal proof retained
independently across metadata ACKs. Normal Drop adds native ReplicaDropped-stage
reporting, non-dropped ACK rejection in both lists and before the first retry,
held provider/service disposal with public access fencing and lost-ACK retry.
`fm_stateful_drop` cases also preserve already-closing/closed Down lifetimes.
Abort/ForceAbort now use RAP Abort and native ReplicaDropped stage, with both
real disposal barriers. `fm_stateful_closed_add_primary`,
`fm_stateful_force_delete`, `fm_stateful_delete_tombstones` and
`fm_stateful_fresh_recreation` cover the remaining bounded singleton branches;
force Delete terminates the original host without a graceful disposal receipt.
Normal deletion plus independent original proof now permits explicit fresh
recreation, with empty public data, new acknowledged writes/acquisitions and
stale predecessor frames on the original session. Local-only profile FM
authority, live replacement/adoption, reconfiguration and recovery remain gated.
Run the `fube-cluster` unit and
foreground targets as well as RA protocol/entity and local-app lifecycle tests.
Archived tests require both fixed app binaries; the nextest inventory declares
them explicitly. Use the native source-stream producer/consumer in
[the RA oracle guide](../tests/ra_protocol/README.md) for the complete maintained
inventory, including AddPrimary and DeleteReplica body/action/factory
conformance. This is source-stream/schema-adapter
evidence, not a full native handler trace or deployed native FM interoperability.

The [production local lifecycle guide](cluster/StatelessRaRap.md) separates
actual combined native-free evidence from standalone native/runtime results.
Run both fixture targets, not only registration:

```sh
mkdir -p build/stateless-ra-rap-validation
env -u LD_LIBRARY_PATH -u FabricConfigFileName \
  TMPDIR="$PWD/build/stateless-ra-rap-validation" \
  cargo test --locked -p hosting-local-app --test lifecycle --test activation \
  -- --test-threads=1
```

Also run the affected core/runtime/Hosting/Node/RA/store/local-host/transport
library and integration targets, the offline suite (including runtime/data
separation), and workspace locked all-target/all-feature check/Clippy, binaries/
examples build, formatting, Rustdoc and doctests. No deployed FM/HM-authorized
readiness or stateful cluster deployment is implied. Shared Hosting/process changes
retain all seven separate release-native actions below on a fresh clean-source
bundle; those are not combined production Rust RA evidence.

Channel/session-boundary changes additionally reuse furpc's connection,
deadline, drain and service regressions plus each consumer's owned-session
cleanup tests. Legacy first-write/adoption contracts are not furpc guarantees.
Run `cargo test --locked -p furpc -- --test-threads=1` and the
Hosting `ipc_leases` target, keeping its real-TCP withdrawal threshold unchanged.
For shared raw I/O, the data adapter's tests are `transport::tests::` (or its full
library), not only the engine's separate `transport_tests::` source-grant tests.
Accepted IPC policy lives in Hosting's furpc adapter; Hosting explicitly disposes
withdrawn connections. Consumer retirement can truncate committed output and is
not a remote rollback or guaranteed suffix-flush barrier.
Native-data reports retain every structured evidence field in compact JSON;
the existing proof-input byte limit and full semantic/provenance validation
still apply. Bounded console summaries are not substitutes for those reports.

### Separate release-native regression

Follow [native ABI prerequisites and commands](runtime/RustTestHost.md#22-prerequisites-and-commands):

```sh
cargo build --locked --workspace --bins --examples --all-features
python3 -m tests.native_runtime.runner package --output build/native-runtime-binaries
python3 -m tests.native_runtime.runner prepare
python3 -m tests.native_runtime.runner bootstrap --prebuilt build/native-runtime-binaries
python3 -m tests.native_runtime.runner close --prebuilt build/native-runtime-binaries
python3 -m tests.native_runtime.runner abort --prebuilt build/native-runtime-binaries
python3 -m tests.native_runtime.runner manifest-close --prebuilt build/native-runtime-binaries
python3 -m tests.native_runtime.runner manifest-abort --prebuilt build/native-runtime-binaries
```

The helper extracts SHA256-pinned libraries under ignored `build/`; it does not
install/start a node or cluster. The app still needs compatible OS ABI libraries.
Use `--dependency-directory PATH` for private ABI dependencies.
The reusable [native workflow](../.github/workflows/native-runtime.yaml), called
by the main CI after artifact production, qualifies all five scenarios on Ubuntu
22.04 without installing a Rust toolchain.

The separately enabled production Hosting bootstrap-only profile additionally runs:

```sh
cargo test --locked -p fube-hosting --test ipc_leases -- --test-threads=1
cargo test --locked -p fube-runtime --lib hosting_tests:: -- --test-threads=1
python3 -m tests.native_runtime.runner hosting-leases \
  --prebuilt build/native-runtime-binaries \
  --diagnostics-directory build/hosting-lease-receipts
```

It uses actual native application frames against `fube-hosting`, without factory/
lifecycle admission. Rebuild/package a **new** bundle for the current clean HEAD;
do not reuse an older source revision after documentation changes. All five
original native fixture scenarios remain separate required regressions; the existing
CI workflow still selects those five, not an implicitly added Hosting job.
See [profile and evidence limits](runtime/RustTestHost.md#27-production-hosting-lease-qualification).

The separately named [owned registration-events profile](cluster/HostingRegistrationEvents.md)
adds actual factory-client/node and bounded current-state consumer checks:

```sh
cargo test --locked -p fube-ra --test hosting_events -- --test-threads=1
cargo test --locked -p fube-node -- --test-threads=1
cargo test --locked -p fube-runtime --lib hosting_registration_tests:: -- --test-threads=1
python3 -m unittest discover -s tests/offline/native_runtime -p 'test_*.py'
python3 -m tests.native_runtime.runner hosting-registration \
  --prebuilt build/registration-NEW \
  --diagnostics-directory build/registration-NEW-receipts
```

Build/package `registration-NEW` using the locked workspace command above from
the current **clean** HEAD, then run all six preserved native actions separately.
New native registration exercises production Hosting lookup and three owned
local closure-lane decisions, with native readiness/report/deployment gates
explicit. Matching FT/status and unknown-store cases are focused Rust
qualification, not native node/FM/HM/RAP execution. No earlier receipts may be
overwritten or relabeled; final documentation commits require fresh bundles too.

## Live native client

Create a [onebox](UbuntuOnebox.md), install the pinned nextest version from
[the Rust producer](../.github/workflows/rust-build.yaml), and follow the
[client qualification instructions](transport/RustFabricClient.md).
CI builds the test archive once, then runs the explicitly owned fixture/setup
tests and `group(onebox)` against the real native gateway. The two
[onebox workers](#parallel-onebox-ci) depend only on artifact production; the
required check additionally gates all independent job outcomes.
Each worker always attempts original-owner teardown and collects diagnostics
on failure.
Retained-data shutdown/restart
qualification runs in
[service-fabric-apps-rs](https://github.com/youyuanwu/service-fabric-apps-rs/blob/main/docs/UbuntuOnebox.md),
not in this job; offline lifecycle regression tests and local down/up commands
remain available here.

## Rust application runtime (Linux x86-64)

This is separate from the native-backed `stateless-test-app` and standalone
node-side test host. It deploys a normal ExeHost to real SF nodes:

```sh
cargo test --locked -p fube-runtime -p rust-runtime-app -p furpc
cargo clippy --locked -p fube-runtime -p rust-runtime-app --all-targets -- -D warnings
cargo doc --locked -p fube-runtime --no-deps
python3 -m unittest discover -s tests/offline -t . -p 'test_*.py'
just onebox-build
cargo build --locked --workspace --bins --examples --all-features
python3 -m tests.onebox.shared.runtime --build-bundle build/runtime-binaries
python3 -m tests.onebox.shared.runtime runtime-check --prebuilt build/runtime-binaries --full --stateful three
```

Use new bundle/report paths and a unique allocation name. The last command
creates and destroys only its exact owned onebox, using the
existing lifecycle controller. It verifies native placement, independent
fube-client resolution/RPC, exact pidfd-based application termination/replacement,
native lifecycle/query/update/failure traffic, concurrent shared-process
partitions, a real config-only application upgrade, retained old package/settings
snapshots and ordered subscription/unregistration behavior, runtime
load/health/fault/move-cost reporting, and bounded fencing of
an intentionally non-cooperative application. Reporting qualification reads
native FM load/move retention and HM health sequence/expiration results, then
proves runtime transient fault replaces only its target instance with usable
independently resolved RPC. It also checks stale handles after Close and Abort;
models cover queued-write and terminal-authority races.
It requires Linux pidfd APIs and the existing privileged development container
for the exact-owned-IPC shutdown test; unavailable capabilities fail qualification.
There is no security fallback.

The explicit Cargo step builds the app and independent observer with `--locked`;
packaging requires clean source and existing outputs. Native qualification always
requires `--prebuilt`. CI builds them in the Rust producer and transfers a tar bundle containing
both executables, both versioned package templates, their SHA256 hashes and the
dependency graph (bundle format 3, `linux-x86_64-volatile-empty-control-v1`). Its native consumer
uses `--prebuilt DIRECTORY`: it verifies the bundle and ELF dependencies, then
deploys/tests without installing Rust or invoking Cargo. Missing or changed
artifacts fail; there is no compilation fallback. See the
[separate build/run commands](runtime/RustStatelessRuntime.md#reproduce-native-acceptance).

Use `--report NEW_FILE` for a new structured evidence file. To reuse an already
owned healthy allocation, explicitly supply `--existing-owner OWNER`; the
harness cleans up only its minted application and all its provisioned type
versions with absence checks, never the caller's box.
Failed or ambiguous cleanup is reported with exact recovery identities.
See the supported [stateless](runtime/RustStatelessRuntime.md) and
[volatile empty-state stateful](runtime/RustStatefulRuntime.md) profiles before
interpreting a test result. Delayed/stale commands and lease-expiry races also
have offline model tests; native IPC-loss proof is not a node-failure/TLS claim.

The stateful tier first proves target/minimum=1, then target=3/minimum=2,
constraint-respecting Primary movement, native role/epoch/access observations,
per-replica graceful Close and nonforce Abort with surviving stateless owners,
and intentional shared-host termination/replacement affecting both types.
RA departure inventory, discovery, deployment PIDs and real HTTP are independent
observations; counters alone do not authenticate success. `--stateful three`
requires `--full` so reporting/control/authority regressions cannot be omitted
from a full-profile PASS. This qualifies empty-state lifecycle/control-plane,
not replicated writes, persisted recovery or durability.

The shared lifecycle engine and its regression fixtures retain their historical
`linux_cluster*` names and `docker/linux-cluster` paths. They are support for
onebox, not a separately shipped multi-container image or CI topology.

## Volatile classic V1 replication

The opt-in [`fube-data-v1` profile](runtime/FubeData.md) is separate from the
default empty-state fixture above. It uses real Fabric TCP peer replication;
HTTP is only its client/observer interface.

```sh
cargo test --locked -p fube-data -p fube-runtime -p rust-runtime-app -p native-replicator-oracle
# Upstream build and packaging from clean source; use a NEW bundle directory:
cargo build --locked --workspace --bins --examples --all-features
python3 -m tests.onebox.shared.data --build-bundle build/data-binaries
# Compiler-free consumer; use unique allocation/report paths:
python3 -m tests.onebox.shared.data data-rust-01 --prebuilt build/data-binaries --profile rust --report build/data-rust-01.json --summary
python3 -m tests.onebox.shared.data data-full-01 --prebuilt build/data-binaries --profile full --report build/data-full-01.json --summary
```

| Profile | Complete scope |
|---|---|
| `rust` | 14 Rust-to-Rust data scenarios; Rust replicas on the five-node allocation. |
| `mixed` | 17 mixed-native data scenarios; mixed-native auxiliary data-loss topology. |
| `full` | 17 mixed-native data scenarios with constrained three-Rust auxiliary topology, then the hardened full empty-state/stateless legacy suite. |
| `native-data` | Exactly `full`'s 17 data scenarios and auxiliary policy, **without legacy**; not a full-profile claim. |

Dependent scenarios stay sequential within a profile. `mixed` is not simply
`full` minus legacy: its data-loss auxiliary policy differs. `--summary` bounds
console output only; the complete structured report is still written.

The [data runner](../tests/onebox/shared/data.py) handles bundles, deployment
and reporting. The [V1 workload](../tests/onebox/native_data/workload.py)
orders the scenarios around one [client and write ledger](../tests/onebox/native_data/client.py).
The [copy scenarios](../tests/onebox/native_data/copy.py) check that at least
100 commits overlap both observed `InBuild` and copy-horizon intervals.
Copy and ACK delays are reset on scenario exit, including partial setup.
[Wire evidence](../tests/onebox/native_data/wire.py) distinguishes delivery
from rejection. [Data-loss scenarios](../tests/onebox/native_data/data_loss.py)
own their auxiliary services and block deployment cleanup while a native
fault operation remains unresolved. The suite manifest lists required
coverage, not execution order: ledger saturation must run last.

The [shared bundle checks](../tests/onebox/shared/bundle.py) enforce bounded
metadata, unique JSON keys, exact file and directory inventories, regular
files, executable access, hashes and empty ownership templates. Producers
reload their output before accepting a receipt. The version-2 data bundle
adds exact modes, dependency graphs and ELF evidence, and embeds the
version-3 empty-state bundle. The standalone [V2 workload](runtime/FubeTxn.md#onebox-workload)
has its own smaller receipt and does not require an oracle. These layouts
are not interchangeable. Missing/tampered inputs fail before allocation;
qualification never invokes Cargo. CI builds the native-backed oracle upstream. Linux
quality checks run independently; standalone acceptance consumes the same producer.

Only the named oracle loads native SF libraries; `fube-data`, `fube-runtime` and
the Rust app do not. Packaging validates exact fixed-name regular non-symlink
files and hashes. Already-executable files run under actual SF application
credentials without ownership/mode changes; adding needed owner-execute is
restricted to an exact owned artifact. There is no RunAs, ACL or trust fallback.
Each run retains immutable original allocation and minted deployment ownership,
verifies absence independently, and reports cleanup errors instead of adopting
same-name replacements. `--existing-owner` explicitly retains the caller's
allocation; its caller must perform final original-capability teardown.

Data and hardened legacy packages use the container's pinned `sfctl application
upload`, after `docker cp` into an exclusively reserved per-run staging root.
The package is a separate subtree: its ownership marker is never uploaded.
Exact inventories, hashes, and modes are checked before and after upload.
Both sfctl's timeout and a container-side `timeout` bound execution; failures
retain original staging recovery information. Native application/type identity,
ImageStore absence, and staging cleanup checks remain required.

This path assumes trusted, immutable generated packages and no concurrent
writers to the package or staging namespace. It does not provide the old custom
uploader's inode-pinned resistance to concurrent root/child replacement. Offline
tests cover staging, hash checks, command bounds, and failure cleanup; only
live SF provisioning/activation establishes package acceptance.

## Parallel onebox CI

The [main workflow](../.github/workflows/ci.yaml) runs two non-fail-fast workers
on **different hosted runners**. They never share a mutable cluster, daemon,
application or port namespace:

- **client-runtime**: all five archived native-client tests, complete Rust14
  data, the hardened full legacy empty-state/stateless suite, then the
  [V2 transactional workload](runtime/FubeTxn.md#onebox-workload) on the same allocation.
- **native-data**: the complete baseline 17-case mixed-native data chain,
  including both replication directions, held copy-ACK negatives, no-write
  moves, stale-frame ingress, failures and the original full-data auxiliary
  policy. No dependent scenario is sliced across workers.

The existing **Linux onebox native client** check requires every build/test job
to succeed: **Rust14 + native-data17 + hardened legacy1 + txn1 = 33 namespaced profile
assertions**, plus five archived native tests. A partial report cannot label
itself full. Native-client reports retain their actual heterogeneous schemas;
seven internal clear-client cases are not seven native tests.

The upstream producer publishes its attempt-bound receipt outside the immutable
bundle. [Producer verification](../tests/onebox/shared/provenance.py) checks actual checkout/tree,
PR head versus nullable merge, run/attempt, tar/archive/manifests and executable
hashes before allocation. Each worker retains its immutable original creation
capability through partial failure, checks behavioral results locally, verifies
logical app/type/upload absence, then independently verifies original
container/volume/network absence during teardown. Missing/failed/skipped work
or cleanup cannot become green. The final gate checks job outcomes, including
all independent Rust/Python checks and standalone native acceptance.

For `tests.run --partition`, pass the extracted onebox root as `--prebuilt`
and the combined archive as `--bundle-tar`. The single-suite commands still
take the individual `data/` or `txn/` directory. Both workers verify the
combined archive; neither compiles Rust.

The [CI adapter](../tests/onebox/shared/ci.py) dispatches the
[native client](../tests/onebox/client_runtime/client_validation.py),
[runtime](../tests/onebox/client_runtime/runtime_validation.py),
[V1](../tests/onebox/native_data/validation.py) and
[V2](../tests/onebox/txn_validation.py) validators. To recheck saved
runtime or V1 reports, use [evidence.read](../tests/onebox/shared/evidence.py)
with `REPORT` and the validator's `LEGACY_SPEC` or `DATA_SPEC`, then pass the
projected report and its original producer inputs to `validate_legacy` or
`validate_data` (also supplying the V1 profile). The validators check the
recorded head against those inputs, not the replay shell's environment.
Replaying a receipt is not a new deployment or a replacement for the
worker's allocation and execution-window checks.

V1, the hardened legacy runtime and the V2 workload share
[application deployment](../tests/onebox/shared/deployment.py). Each install
checks the original allocation, reserves and verifies upload staging, then
captures the provisioned manifest generation and native application instance.
Cleanup requires those original identities, not just matching names or
parameters. Ambiguous mutations without original proof retain resources for
recovery and fail the run. Keep deployment reports private.

The [stateful observer](../tests/onebox/shared/observer.py) checks native
inventory identity and binds primary moves and non-force removals to the
observed service and partition. [Polling](../tests/onebox/shared/polling.py)
retries pending conditions, explicit `NotReady` results and failed/timed-out
read commands, not arbitrary `RuntimeError` exceptions. Mutations run outside
polling. V1 and V2 [process probes](../tests/onebox/shared/process.py) retain
each captured secondary before requesting a pause. A lost reply still requires
resume against the same process, never a replacement.

Legacy dispatch uses the strict outer/nested loaders and
`NativeDataDeploymentPolicy` to supply both package versions. The direct
nested-bundle `tests.onebox.shared.runtime` CLI is not a substitute for this hardened
CI adapter. Use `--profile full` above for local V1 plus legacy qualification;
it does not run V2.
`python3 -m tests.onebox.shared.ci --help` describes input verification, legacy and V2
execution and cleanup commands. The old `seal` and `aggregate` commands have
been removed.

Build inputs remain artifacts on every successful producer run, including the
attempt-bound `onebox-inputs-*` receipt and binary/test archives. Failed-jobs
reruns may reuse only the explicitly selected same-run producer; source/tree,
PR head/merge, input hashes and toolchain binding are still checked before
execution.

Failure artifacts are named `onebox-worker-<partition>-<run>-<attempt>` and
retain their partition subdirectory for seven days. They contain available
suite reports, `validated-input.json`, `suite-outcomes.json`, `fixture.json`,
`cleanup.json` and credential-safe diagnostics. Emergency cleanup, when needed,
adds a separate `emergency-cleanup.json` and cannot turn the failed run green.
Failures before fixture startup may have no report files; normal CI logs still
show the failed step. Standalone native-runtime diagnostics are likewise
uploaded only on failure or cancellation. No worker-proof or aggregate
artifacts are produced.

[Measured run40781117241](https://github.com/youyuanwu/fube/actions/runs/40781117241)
passed at source1414adca with all32+5. Compared with successful sequential
[baseline40771194035](https://github.com/youyuanwu/fube/actions/runs/40771194035)
at4e92d27, identical app/observer/oracle ELF bytes qualified in both:
native-stage wall time **22m01s →12m59s**, including aggregate (**41.0% less**);
workflow API envelope **25m11s →15m22s** (**39.0% less**). This is one observed
comparison, not an SLO; setup/cache/scheduling/artifact and bounded-console
logging differences are included, not attributed solely to parallel execution.
