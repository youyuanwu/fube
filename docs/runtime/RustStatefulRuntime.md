# Rust stateful runtime: RAP and the volatile empty-state profile

`fube-runtime` hosts owned stateful replicas with custom replicators, beside
stateless instances in the **same executable, code package and Runtime**.
This is the design guide for the application-side
[Reconfiguration Agent Proxy (RAP)](#rap-access-and-endpoint-semantics).
RAP executes local service and replicator callbacks; it does not choose
placement, elect a primary or move application data. The same control path
serves the [empty-state sample](#what-empty-proves), [classic V1](FubeData.md)
and the [V2 composite](FubeTxn.md#replica-lifecycle-and-promotion). The
deployment profile on this page exercises the first of these. It has no
application write API or copy/replication stream.

The [current SF/mssf alignment matrix](SfApiAlignment.md) is authoritative for
signature, accepted values, completion and supported capabilities. Each
[native result](#executed-evidence-and-limits) applies only to its recorded
executable source and profile. The [RAP refactor qualification](#rap-refactor-2026-12-25)
passed the full empty-state and stateless profile on SF 11.8.121.4.

## Supported profile and ownership

The executed profile is Linux x86-64, native SF **11.8.121.4**, normal activated
ExeHost, one Code package, SharedProcess, trusted clear loopback IPC. The
application loads no FabricRuntime/FabricCommon/COM/native replication library
or native runtime helper. Native nodes still own membership, placement, epochs
and reconfiguration; peer requests cannot elect a primary or alter membership.
See the [shared host/lease profile](RustStatelessRuntime.md#qualified-profile).

The mixed package registers `RustRuntimeType` (stateless) and
`RustStatefulRuntimeType` (**HasPersistedState=false**); its default stateful
service starts with target/minimum **1/1**, then qualification changes it to
**3/2**. Both share Rpc; the Internal Replication endpoint is a **different
control listener/address**, not a client endpoint or native FabricReplicator
wire implementation
([manifest](../../crates/samples/rust-runtime-app/pkg/RustRuntimeService/ServiceManifest.xml),
[application](../../crates/samples/rust-runtime-app/pkg/ApplicationManifest.xml)).
The package reader validates both manifest and native digested type declarations.
`HasPersistedState` must agree between them and with the RAP service description.
Changing it is not a configuration-only update. Implicit hosting and service
groups remain unsupported. The in-process RAP model covers persisted lifecycle
transitions. The TStore onebox workloads also exercise [secondary restart](FubeTxn.md#persisted-secondary-restart),
[planned primary swap](FubeTxn.md#persisted-primary-swap) and [primary process
loss](FubeTxn.md#persisted-primary-loss) under native SF.

## Owned programming model

1. Attach `Runtime`, then schedule synchronous
   `register_stateful_service_factory(name, Box<dyn IStatefulServiceFactory>)`
   through a capture-free execution reservation followed by `run_owned`.
2. `IStatefulServiceFactory::create_replica` synchronously receives type, URI,
   borrowed initialization bytes, partition UUID and public replica ID, returning
   `Result<Box<dyn IStatefulServiceReplica>>`. Factory-owned context and explicit
   `NativeIntegrationProvider` separately capture activation and native binding.
3. `IStatefulServiceReplica::open(mode, Arc<dyn IStatefulServicePartition>, cancellation)`
   asynchronously returns `Box<dyn IPrimaryReplicator>`. The runtime validates
   `New` or `Existing`; `Invalid` rejects before activation. Volatile-only
   services use `mode.validate_volatile()` to reject recovery.
   Common `IReplicator` Open returns its control
   address; service ChangeRole independently returns its client address.
4. Implement service/replicator Close and Abort, role/epoch changes, progress,
   data loss, configurations, catch-up, build and removal. There is deliberately
   **no default all-success replicator**.
5. Canonical partitions expose separate `get_read_status`/`get_write_status`.
   Explicit `NativeRuntimeIntegration` supplies diagnostics and validity.
   A published address or a cached
   role alone is not permission to serve. Shutdown is explicit and awaited.

API: [factory/lifecycle/control contracts](../../crates/libs/fube-core/src/sdk/stateful.rs#L47-L168),
[object-safe partitions](../../crates/libs/fube-core/src/sdk/stateful.rs#L201-L266),
[registration](../../crates/libs/fube-runtime/src/lib.rs#L595-L623).
All selected reporting routes are implemented; storage is the separate data layer.
Canonical sync configuration/removal must run on an owned blocking entry; they
return only after owner application and required physical disposal, not enqueue
acceptance. Async lifecycle/build/catch-up remain distinct. Unknown async
contexts get typed `InvalidExecutionContext`. Registration rejected for context
retains the original boxed factory for once-only typed recovery.

### Native binding and reporting

Native integration/binding/cleanup types are newly written fube infrastructure,
not ported SDK APIs. Functional root and invocation-bound **canonical** controls
share the same owner. Private issued proofs preserve native node/replica/actor
incarnations, PC/CC/local votes, epochs/revision and retry-removal purpose;
public descriptors and editable `ReplicaDiagnostics` cannot mint those proofs.
Retained proof is revocable. There is no issuer-less out-of-host primary control,
SDK discovery member or diagnostic grant. Trusted clear IPC is not cryptographic
host authentication or global unforgeability. Offline runtime/RAP model hosts
exercise actual issuance paths but are not deployed SF.

Load/move use actor 12/RAPReportLoad with stateful=true and the private native
current configuration role, snapshotted together with routing identity as in
vanilla FUP ReportLoad: Primary uses primary entries, ActiveSecondary and
IdleSecondary use secondary/node entries. Pending demotion already selects
secondary; initially configured Primary may report before service ChangeRole
completes. This bucket selection never grants application read/write access.
Unknown/None and invalid values are explicit stricter profile errors: native
FUP admits nonclosed reports and downstream load handling filters roles
separately, so admission/error equivalence is not claimed. Caller-edited
diagnostics and read-only queries do not select or retarget reporting bytes.
Source: [FUP ReportLoad](https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/ra/FailoverUnitProxy.cpp#L1780-L1808)
and [downstream load validation](https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/ra/LocalLoadReportingComponent.cpp#L166-L232).
Partition health uses actor 7/ReportHealth kind/tag 3 and partition-only entity;
replica health uses kind/tag 1, public replica ID and invalid replica-instance
`-1`, **not** RAP incarnation. Base methods borrow only HealthInformation.
Versioned health2 methods additionally take optional send options after it.
Both Immediate values directly send; true adds no interval delay. Health waits
for one exact HM result, not fresh durability, with uncertain timeout and no
hidden retry. Load/move wait for local complete-frame write, not RA/FM ACK.
All canonical reports synchronously return Result on the reserved execution
entry. `NativeRuntimeIntegration::observe_report()` is a fube-specific one-call
observation wrapper, not native-ported API or a last-receipt slot.

`IStatefulServicePartition::report_fault(FaultType)` reuses the runtime's existing
actor-12 `RAReportFault` path, bound to the full native unit, replica incarnation
and epochs. Its receipt means an initial local frame write, **not native
acknowledgment, persistence or replacement**.
`NativeRuntimeIntegration::fault_delivery()` exposes the
bounded retry/error/cancellation snapshot. Retries run on the installing Runtime
executor until unit disposal, not on a calling provider/engine executor; stale
handles and retired process authority cannot admit new fault sends or publish
successful completion. Already-admitted output can still reach the node after
retirement; furpc has no runtime first-write predicate.
The lower reports through a narrow runtime-owned health adapter, which sends one transient
notification for a terminal engine fault (including an internal provider
barrier failure without an active RAP callback), never for normal Close/Abort
or ordinary write backpressure/cancellation. Close/Abort cancels its receipt
wait and joins owned cleanup; the Runtime retains only fault DTOs/authority/
connection state for retries, not service/replicator participants. Standalone
out-of-host construction has no native reporting authority. These fault-delivery paths
have source-contract tests; native recovery validation remains pending.

### Replication boundary

Supported lower construction is
`native.create_replicator(partition, provider, replay, endpoint, settings)` in
the owning service Open callback
([helper](../../crates/libs/fube-runtime/src/replication.rs#L181-L272)).
Runtime claims identity/one engine and invokes data's replication-defined
factory, then wraps that same lower. The actual service-returned composite/
forwarder remains RAP's canonical target. SDK/errors and generic finite execution
live in `fube-core`; runtime retains lease/callback slots/watchdog and interpretation
of original control/cleanup records. Data cannot access NativeRuntimeIntegration,
NativeInvocation or RAP diagnostics. This is native-style interface separation,
including narrow internal factory/health seams, not SDK-only purity or a new
native ABI. See [the boundary and access mapping](FubeData.md#runtimereplication-boundary).
The factory-created per-owner hosting endpoint stays private in the runtime
adapter, separate from public diagnostics/state views. The retained partition
wrapper's getter/error disposal and final capture release participate in finite
owner-matched supervision; the actual queued access read uses its original
deadline outside owner/admission locks. These are Rust hosting guarantees, not
additional native interoperability qualification.

The data profile's executed native qualification now also covers primary
failure/replacement, copy and per-unit isolation; see [its exact evidence and
limits](FubeData.md#executed-qualification). These results do not turn every
internal fault-report race into an independently observed native scenario.

`IPrimaryReplicator::remove_replica(replica_id)` synchronously completes the
captured [removal or retry cleanup](#remote-replicas). The sample uses
per-peer build tokens to reject pre-cleanup network receipts.

### Callback ownership and disposal

Callbacks execute outside protocol locks/readers. Cancellation is advisory,
**not proof that work or callback destruction completed**. Owned operations are
supervised through actual completion/disposal; uncooperative callbacks remain
subject to the independent OS watchdog. Its 64 atomic callback-deadline slots
are separate from the send-relative native host lease. Healthy lease polls
cannot renew a stuck callback deadline; pending ownership prevents normal
watchdog disarm
([lease.rs:14-113](../../crates/libs/fube-runtime/src/lease.rs#L14-L113),
[disarm:158-173](../../crates/libs/fube-runtime/src/lease.rs#L158-L173)).
Shared process authority loss fences **both** service kinds; replica disposal
removes only that generation's routes/operations.
Final runtime-owned service/replicator references, including local callback
clones and failed-Open disposal, are released on supervised blocking workers
**before** semantic disposal replies. A blocking destructor remains deadline
fenced while a different executor worker renews the host lease.
Close/Abort also acquire the compatible-configuration dispatch gate: clearing a
callback flag alone is insufficient while a dispatcher retains participants
behind a queued reply. The whole dispatcher reference lifetime must drain
before disposal can acknowledge, including after cancellation or backpressure.
Remote cached/absent replies and retry-cleanup bookkeeping acquire no participant
references at all. Actual remote callbacks acquire them only after busy ownership
is installed and move them directly into supervised execution, so transport
backpressure cannot retain a final unused replicator reference after disposal.

## What “empty” proves

The actual [sample policy](../../crates/samples/rust-runtime-app/src/stateful.rs)
keeps initialized application progress **first=last=0**. Epochs and control
counters never become fabricated log sequence numbers. `on_data_loss=false`
means the permanently empty application state did not change, not that native
data-loss epochs cannot advance.

Build and catch-up use bounded real HTTP peer-control exchanges. They validate
the native-selected partition/node/replica/incarnations, role, allowed native
epoch and zero frontier. Missing, foreign, stale, removed, wrong-role or nonempty
peers do not prove readiness. Native configuration quorum, ALL and required
target obligations are distinct, including the previous configuration and
whether it actually contains the local replica. Removal tombstones, control
revisions, cancellation and reconfiguration fence late receipts; removal does
not shrink native membership to manufacture success
([policy checks:216-259](../../crates/samples/rust-runtime-app/src/stateful.rs#L216-L259),
[catch-up:437-536](../../crates/samples/rust-runtime-app/src/stateful.rs#L437-L536)).

Native demotion runs **ALL → UpdateEpoch → ALL → role changes**. Both ALL checks
may encounter a real peer still in the explicitly native previous epoch,
because demotion precedes target promotion. That epoch is accepted only during
native-directed Secondary / still-Primary-replicator demotion in PreWriteRevoke
or CatchUp, not ordinary Primary quorum readiness
([regression](../../crates/samples/rust-runtime-app/src/stateful_peer_tests.rs#L83-L139)).
This is empty-state readiness, **not an acknowledgment of replicated writes**.

## RAP, access and endpoint semantics

The node's RA sends commands to the application host. Both directions use
actor **12**. Lifecycle replies are one-way messages; `RAPQuery` uses a
correlated reply. `UpdateConfiguration`, Build and Remove have default
service/runtime fields and must bind an existing owner. They cannot create
a replica. See [native message routing](FabricRuntime.md#61-rap-is-application-side-control-execution).

The [host dispatcher](../../crates/libs/fube-runtime/src/lifecycle.rs) fixes
the service kind for each partition. The [stateful registry](../../crates/libs/fube-runtime/src/stateful.rs)
keeps one unit per partition, including closed incarnations. The unit lock
protects admission and publication, not user execution. The main gate
serializes incompatible commands. A second gate permits membership updates
during a quorum wait. Both gates cover the whole dispatch, including queued
replies. Other partitions can progress independently.

| Question | Owner |
| --- | --- |
| Can this incarnation open, retry or close? | [Replica lifecycle](../../crates/libs/fube-runtime/src/replica_lifecycle.rs) |
| What does this configuration request require? | [Action planner](../../crates/libs/fube-runtime/src/reconfiguration_plan.rs) |
| Which callbacks run, and what does RA receive? | [Reconfiguration executor](../../crates/libs/fube-runtime/src/stateful_reconfiguration.rs) |
| May these callbacks overlap? Is the result still current? | [Replicator operations](../../crates/libs/fube-runtime/src/replicator_operations.rs) |
| Who owns a build or its cleanup? | [Remote replicas](../../crates/libs/fube-runtime/src/remote_replicas.rs) |
| Is publication owed, awaiting acknowledgment, or retired? | [Endpoint publisher](../../crates/libs/fube-runtime/src/endpoint_publisher.rs) |
| What access can this snapshot support? | [Read/write status](../../crates/libs/fube-runtime/src/read_write_status.rs) |

### Replica lifetime

The [replica lifecycle](../../crates/libs/fube-runtime/src/replica_lifecycle.rs)
installs a fresh generation, partition, reporting handle and native
binding under one lock. Close revokes that generation before waiting for gates
and records the highest closed incarnation. A retryable Open failure permits
another attempt at the same native incarnation, never reuse of the old local
handles. On both initial primary Open and promotion, `OnDataLoss` returning true requires
`GetStatus` to supply valid progress before RAP records `DataLossReported`.
Success returns the changed-state control result with progress rather than
entering failed-Open cleanup. If either callback fails, RAP reports a transient
fault. Failed progress cannot grant post-catch-up reads or supply a cached
changed-state reply.

Graceful Close calls the replicator before the service. If replicator Close
fails, RAP aborts both. If only service Close fails, RAP aborts the service
without calling the already closed replicator again. A duplicate Close or
Abort with no participants acknowledges the tombstone without callbacks
for volatile services.
If cancellation races service Open and it returns a control, Fube still
supervises its Abort before service Abort, even if replicator Open never ran.

### Persisted Open and standby

`ReplicaOpen` starts a new persisted replica with `OpenMode::New`. Successful
service Open switches subsequent attempts for that replica to `Existing`,
even if replicator Open or ChangeRole later fails. Failed service Open alone
does not switch modes (`FailoverUnitProxy.OpenReplicaAsyncOperation.cpp:140-170`).

`StatefulServiceReopen` opens an existing persisted standby. Its action list
ends at replicator Open (`ProxyActionsList.cpp:55-61`). The
`StatefulServiceReopenReply` carries the replication endpoint; no role callback,
data-loss callback or client endpoint is synthesized. Duplicate requests do
not reopen the participants. Both roles stay Unknown and access is denied,
even if the request describes the old primary. `ReplicatorGetStatus` can
sample recovered progress. A later `UpdateConfiguration` performs promotion,
catch-up and endpoint publication; current configuration completes the transition.
For secondary rejoin, `ReplicaOpen` with Idle for the same incarnation
reuses the open service, replicator and replication endpoint. RAP changes
the replicator role and then the service role without another Open or data-loss
callback (`ReconfigurationAgentProxy.cpp:360-442`). Duplicate Idle opens
reply without repeating those callbacks. After Build, `UpdateConfiguration`
activates the secondary.

Normal Close preserves state. For a persisted Drop or Abort without a live
owner, RAP opens the service with `Existing`, then opens the replicator
(`ReconfigurationAgentProxy.cpp:451-568`, `ProxyActionsList.cpp:63-95`).
The temporary partition stays in Closing with neither read nor write access.
There is no promotion, data-loss callback, Open reply or endpoint publication.
As for a live replica, RAP requests Role None on the replicator and service,
then closes both for Drop or aborts both for Abort.

A duplicate cannot cancel an in-flight cleanup. A confirmed removal for the
same replica needs no further Open. Failed Open or Role None is reported on
`ReplicaCloseReply` and can be retried. Unlike native best-effort Abort,
Fube does not treat disposal alone as proof of persisted removal. The
[TStore restart tests](FubeStore.md#verification-and-limits) exercise these
commands through the model RAP host.

### Selecting and executing reconfiguration

The [reconfiguration planner](../../crates/libs/fube-runtime/src/reconfiguration_plan.rs)
selects work from the requested role, previous target, actual service and
replicator roles, epoch and catch-up state. Selection, gate admission and
epoch publication share the unit lock. A new epoch
clears the previous catch-up outcome even if the first message only updates
membership. A same-epoch update may refresh membership during a quorum wait
without starting another wait or acknowledging catch-up.

| Plan | Ordered local work |
| --- | --- |
| Promote | Change replicator role, update primary epoch if needed, change service role, schedule endpoint publication, check data loss, install catch-up configuration, wait for write quorum. Changed state ends the plan with progress instead of a quorum wait. |
| Demote | Install pre-revocation configuration, wait for all, revoke writes, update epoch, install catch-up configuration, wait for all, change replicator then service role, query progress. |
| Activate idle | Change replicator then service role. No primary catch-up or promotion endpoint notification. |
| Retain primary | Update epoch, install catch-up configuration and wait for write quorum when requested. End reconfiguration applies the current set alone. |
| Retry | Skip completed role callbacks. Retry a failed final progress query without another demotion. A completed wait can be reused only within its epoch; changed membership still needs application. |

RAP tracks the requested configuration separately from the last successful
application. Down and Dropped observations matter even if they do not appear
in the SDK's Ready replica arrays. A matching applied receipt, not just
matching observations, is required to skip a completed catch-up update.

The pending configuration target is private. Once a current-configuration
update starts, late catch-up for that full configuration epoch is ignored, even after a
callback error. An ordinary same-epoch membership retry invokes the current
configuration API again. Pending work does not count as an applied receipt or
advance the public stage from CatchUp to Current. If only the service failed
to demote, retry finishes its role change and queries progress without repeating
the replicator transition or quorum waits. An aborted swap can instead require
a new primary epoch without another service role callback or endpoint notification.

### Overlap, cancellation and replies

The [replicator operation manager](../../crates/libs/fube-runtime/src/replicator_operations.rs)
controls callback admission under the same unit lock. The compatibility rules
are directional: a configuration callback may start while a build or removal
runs, but not vice versa. Independent builds can overlap each other and a
quorum wait. RAPQuery combines their active operation flags. CancelCatchup
blocks new waits for that epoch and requests cancellation of a running wait;
neither cancellation nor a callback flag alone proves dispatcher retirement.

Issued callbacks and queued semantic replies use the same revision checks.
Configuration work follows the full epoch, while remote builds follow the
primary epoch and the individual peer's ownership. Removing a peer revokes
its queued build success without canceling unrelated builds.

Stale or incompatible work can be dropped without a semantic reply so RA
can retry. The [furpc client](../../crates/libs/fube-runtime/src/ipc_client.rs)
checks runtime authority before submission and after observed completion,
not at every transport write. Already-admitted output can still reach the
node. Load, fault and endpoint messages carry the host/PID identity; query
workers return reply data to the original furpc runner.

### Remote replicas

The [remote replica manager](../../crates/libs/fube-runtime/src/remote_replicas.rs)
tracks one idle owner per node. A newer build cancels an outstanding build and
waits for an explicit retry. Replacement cleanup requires the same serving
primary and readiness checks as Build, then revalidates the captured operation
sequence before removing the old resource. Failed Build or Remove retains a
cleanup obligation even for a retry of the same incarnation. `BuildRetryCleanup`
permits a later build; it never acknowledges one. An explicit `Idle` removal before Build records a
terminal tombstone. Later removals can advance that tombstone without invoking
the replicator for a resource that does not exist.

Successful still-current configuration application transfers matching Ready
idle-build records to retired bookkeeping according to native CC/applicable PC
selection. A delayed same-incarnation RemoveIdle then acknowledges without
calling custom removal or invalidating the live member's readiness; it does not
silently remove that configured member. A newer native incarnation still
requires cleanup of its older owned resources before Build retry.

### Endpoint publication and access

The [endpoint publisher](../../crates/libs/fube-runtime/src/endpoint_publisher.rs)
distinguishes a service location still owed to RA from a notification awaiting
acknowledgment. If preparation or worker admission fails, a promotion retry
publishes the location before data-loss processing and catch-up without
repeating the successful service role callback. A running worker resends the
original body until an accepted acknowledgment matches the replica ID,
incarnation, role and service location, or the owner retires. Demotion and
Close cancel publication. Volatile access revokes locally; persisted-only
read/write-revoked notifications are not invented.

`extensions::ReplicaDiagnostics` retains full RAP current/previous epochs and service versus
replicator roles. Access uses native role/stage/minimum/PC/CC availability rules,
then the partition overlays lifetime and host authority. Pre-write revocation
cannot be undone by a same-epoch retry. Granted diagnostics **do not introduce
an application write operation**; canonical `ReplicaStatus` is only Invalid/Down/Up
([access calculator](../../crates/libs/fube-runtime/src/read_write_status.rs)).
The calculator uses the full configured current set for minimum size and
counts only up, Ready votes for the majority. During an unchanged-primary
reconfiguration, the previous set must also have a majority until Current.
Native `GetReconfigurationStateForPrimary` treats `CurrentPending` as completed
after catch-up. Fube deliberately keeps the public CatchUp stage until the
current-configuration callback succeeds: a failed promotion finalization
does not grant write access or publish a stable singleton to the replicator.

The sample's service route requires live authority, matching desired/service/
replicator Primary roles and granted read access; its diagnostic route is
lifetime-only. Secondary service requests return 503. Addresses include a local
generation token so reopened native identities/new processes cannot revive old
routes. Stateless route policy is unchanged.

### Source alignment and limits

The comparison used `src/prod/src/Reliability/Failover/ra` in the local SF
fork at `887a7e5bd2de155adab9d4a74c68faa9e691ee0f` (tree
`c50815d2a33e34956a1a25d4b8bcc50c875ca464`). The historical reference used by
the [native architecture guide](FabricRuntime.md) was not available as a
commit in this shallow checkout. Neither reference establishes which source
built the deployed SF binaries.

| Native reference | Scope of the Rust implementation |
| --- | --- |
| `ReconfigurationAgentProxy.cpp`, `ProxyActionsList.cpp` | Volatile and persisted New, persisted standby reopen, Idle rejoin, primary promotion and cold Drop/Abort. No persisted access-revocation notification. |
| `ProxyActionsList.ConcurrentExecutionCompatibilityLookupTable.cpp`, `ReplicatorOperationManager.cpp` | Per-unit gates and directional callback checks, not the full native action-list scheduler. In particular the Rust planner does not admit a membership refresh while demotion still has mismatched roles. |
| `FailoverUnitProxy.ReplicatorCatchupReplicaSetAsyncOperation.cpp` | Write quorum for promotion, All for both demotion waits. No negotiation of the native catch-up-specific-quorum extension. |
| `FailoverUnitProxy.ReplicatorOnDataLossAsyncOperation.cpp` | Changed-state progress and transient faults are covered by [controlled callbacks](../../crates/libs/fube-runtime/src/stateful_control_tests.rs), not by the empty-state deployment. |
| `FailoverUnitProxy.ReadWriteStatusCalculator.cpp` | Lifecycle and quorum checks with the conservative pending-current rule above. |

**Epoch observation caveat:** the native FM partition-list query returns
`ToPrimaryEpoch()`, not the complete RAP epoch: mask the low 32 configuration
bits when correlating them. The observer retains both, not false full equality.
See `Reliability/Failover/fm/QueryHelper.cpp` and
`ra/FailoverUnitProxy.ReplicatorUpdateEpochAsyncOperation.cpp`.

Public `Epoch::INVALID` is (-1,-1), ZERO is valid (0,0), whereas RAP invalidzero
is contextual native absence. Unknown remote LSN -1 is not initialized local0.
Full low configuration bits remain meaningful; exposing the native primary-mask
rule through `extensions::EpochDomains` is fube's API choice. Public role/fault
ordinals are not RAP ordinals; version-specific auxiliary roles/VeryHigh and
reference spelling corrections are individually recorded in the matrix.

## Reproduce compiler-free native qualification

Install the repository toolchain on the **build** machine, build/reuse the
[onebox image](../UbuntuOnebox.md), and choose new bundle/report paths and a
uniquely owned allocation name:

```sh
cargo test --locked -p fube-runtime -p rust-runtime-app -p furpc -p fube-client
python3 -m unittest discover -s tests/offline -t . -p 'test_*.py'
cargo build --locked --workspace --bins --examples --all-features
python3 -m tests.onebox.shared.runtime --build-bundle build/stateful-binaries
# Transfer the complete bundle preserving executable modes when using another runner.
python3 -m tests.onebox.shared.runtime runtime-stateful-check \
  --prebuilt build/stateful-binaries --stateful three --full \
  --report build/stateful-native.json
```

`--stateful one --full` runs the initial singleton milestone without the
three-replica scenarios. Three requires `--full` before allocation, never a
reduced suite labeled full. The native runner **requires --prebuilt** and has
no Cargo fallback. Version **3**, profile
`linux-x86_64-volatile-empty-control-v1` bundles contain exact source revision,
dependency graph, both executables and both versioned package templates with
strict hashes/inventory/schema/modes. Build source must be clean.

The independent `runtime_observer` uses native fube-client partition/replica/
deployment/code-package queries, primary discovery and actual HTTP. Its
constraint-respecting native `MovePrimary` query has **no force/ignore option**;
it never implements runtime membership. RA departure queries make no fixture
contact. Host termination uses the corroborated native PID/executable/identity
and pidfd exit proof, not a process-name kill. Original creation capabilities
govern cleanup; application/type/upload and each original container/volume/
network absence are checked independently
([harness](../../tests/onebox/shared/runtime.py),
[observer](../../crates/libs/fube-client/examples/runtime_observer.rs)).
The controller publishes the newly committed original owner capability before
fallible startup/readiness; both the harness and CI retain it for teardown on
partial creation failure. Rejected pre-existing/colliding names grant no
capability, and owner drift never authorizes destroying a replacement.

The [hardened legacy worker](../../tests/onebox/shared/data.py) runs the same
`--full --stateful three` workload with the runtime bundle nested inside the
[data producer bundle](../Development.md#volatile-classic-v1-replication).
It additionally tracks the original application, native type generations and
both upload reservations. The [receipt validator](../../tests/onebox/client_runtime/runtime_validation.py)
checks source, binary identities and independent absence. Running that worker
alone is not a run of the V1 `full` or `native-data` profiles.

## Executed evidence and limits

### RAP refactor (2026-12-25)

**Local PASS** on SF 11.8.121.4, Linux x86-64, five logical nodes. The
`legacy_full` worker used a clean build of
`4b009306d35e245e2771d31adde189960e9d4dc4`. The full empty-state stateful and
stateless profile passed with no runner or nested qualification errors.
The stored report passed `validate_legacy` with local build identities, not
CI labels. This is not a GitHub Actions result.

| Observation | Result |
| --- | --- |
| Singleton and scale-out | Target/minimum 1/1 then 3/2; one Primary and two ActiveSecondaries. |
| Planned swap | N0030 to N0040, primary configuration epoch 8589934592 to 12884901888. The former primary stayed in process as a secondary and returned HTTP 503 on the service route. |
| Nonforce replica removal | Abort observed, replacement primary N0030 at 17179869184. Both old routes returned 404, native RA inventory was empty on the removed node and the stateless sibling kept its PID. |
| Auxiliary singleton deletion | Graceful Close with no fallback Abort. Both routes returned 404, RA inventory was empty and the stateless sibling kept its PID. |
| Shared process replacement | Confirmed exit via pidfd, PID 20611 to 23160. Both service kinds recovered; N0010 was primary at 21474836480. The final observation still had one primary and two active secondaries. |
| Preserved stateless checks | Configuration-only upgrade, reporting, query/update, callback failures, authority fencing and restart passed. |
| Cleanup | Application, type versions 1.1 and 1.2, both ImageStore uploads, original container, volume and network independently verified absent. Private bind storage removed. |

| Evidence | SHA256 |
| --- | --- |
| Outer build metadata | `40613f5f82915cc302b4fa1407809fe86e29acc3e4c6cded063cbb9479d17500` |
| Runtime build metadata | `00ddcb903ff4040e0318b95490c17a5a640a549f4b6fc27e99771d5b4e618e17` |
| Application | `a15f671355848fe18c17d423bb43dc598a2f1c0470ef413f210b33aff83e27b0` |
| Observer | `b7fb063a0ffbe304e05d54ee116fb6bdb0fbe8871e04b0c7a302da9bc56e9775` |
| Private report | `b207c040c7fee8346d894216adc2a6acf71f16afb856fea9aa44e0091affc3db` |
| Teardown receipt | `2571d95ea1d788b290e80b0ca15e9d4ced0c640887b4cde836ea510f3fea0699` |

The controlled failure and overlap tests are separate offline evidence.
This deployment does not prove every race, storage durability, V1/V2 data
interoperability, or parity outside the supported host and security profile.

### Earlier empty-state qualifications

These records apply to their original executables, not later semantic fixes.

Local ignored evidence `build/stateful-empty-native-three6.json` records actual
SF 11.8.121.4 **PASS_FULL_EMPTY_STATEFUL_CONTROL_PLANE_AND_STATELESS_PROFILE**,
errors=[], executable-tested source
**`a29b2aff265e35f1444ac38640f97e41f34ce240`**:

| Executed scenario | Independent outcome |
| --- | --- |
| Initial singleton, then target=3/min=2 | Native Ready 1P+2S, discovery/HTTP/control identity and role/access agreement |
| Planned Primary move | Previous Primary retained as Secondary in the same process, old service HTTP 503; primary configuration epoch 8589934592 → 12884901888 |
| Nonforce replica removal | Actual Abort, old service/control HTTP 404, old ID absent from native RA inventory, colocated stateless identity unchanged; epoch 17179869184 |
| Auxiliary volatile deletion | Graceful Close without Abort fallback, native RA inventory empty, retired routes, unrelated stateless process/owner unchanged |
| Intentional mixed-host SIGKILL | pidfd exit; PID 24232 → 26618 with new native host/entry-point identity; both types recover, old routes 404; epoch 21474836480 |
| Preserved legacy suite | Native config-only update, reporting, query/update, callback failures, independent authority hard fence and restart pass; stateful 3 revalidated afterward |
| Cleanup | Minted app/type versions 1.1/1.2/uploads absent; exact owned container, volume and network destroyed and individually absence-confirmed |

| Evidence | SHA256 |
| --- | --- |
| Report | `bdfd20d56a7312bffd77b6fce2725d4d3f89b60dbab496c8f31c851c9b806e65` |
| Bundle metadata | `83dce91fff9a6f41a2da7c0e485dd50a0adf70d2f894d195b1a79080891c31a3` |
| Application | `9a8242c80c90c4d5160daf36f88530cfde6dff70f9edd060f414cc4fbed5485d` |
| Observer | `9df0ffd68526967618d063eeb9605feead6bcbaf68e3492d5ac8ed06067c9878` |

Earlier failed probes were not promoted to passes. The later harness-only
missing-`--full` rejection and documentation do not alter these tested Rust
executables. Evidence is local, not checked into the repository; CI runs the
same strict prebuilt/native tiers and publishes its own results.

**Refreshed-main repeat:** latest-main fetch/rebase was a no-op onto
`c2601c382cfcdfe7c05cdc5c103005e74c8822af`. A new clean bundle and full native
run at **`2b3179b6e14b2cafa097b438deb8ca94a16f50ab`** passed every scenario again,
including the required-full guard and independent RA departure checks:
`build/stateful-empty-native-final.json`, SHA256
`78d66aa6c0e4349ab63cb153a4f4a89faf5f63632745133eb6d4ab5eada4ae53`;
bundle metadata SHA256
`20257fdf5ef0be0caf9fca619ca96e496c75fcad87592c7dc31402d597b715d4`.
Both executable hashes are identical to the table above. This repeat replaced
shared PID 25971 → 26727; all minted app/type/upload and original
`stempty-dab15f41-final` container/volume/network resources are absence-confirmed.
The `2b3179b` → `278de9a` evidence-note change was documentation-only; subsequent
final-review remediation requires its own executable-qualified record.

**Post-remediation qualification:** all four final-review fixes were followed by
a new clean bundle and actual full native PASS at
**`0a0a897d0562fdd0e00f7e943ef6a2fb1da1c185`**, after another latest-main
fetch/no-op rebase onto the same base. Report
`build/stateful-empty-native-reviewed.json` SHA256
`c01e8d8adc8c53346242da89309b9c88b27ac23ec0abb2a2f5ab526f0497e652`;
bundle metadata SHA256
`104ece2dda813d5b3a4ec1d7b168faa305376db259a7789e32571fbc43241bc1`.
New application SHA256
`288db31885ed504e5e7a19fd06938364931fee9832cc8a8c41c435fbce3d036a`;
observer SHA256 remains
`9df0ffd68526967618d063eeb9605feead6bcbaf68e3492d5ac8ed06067c9878`.
All singleton/three-replica swap/Close/Abort/mixed-host and preserved full
legacy scenarios passed again, errors=[]; shared PID 25525 → 26253.
Auxiliary Close has empty native RA inventory, removed old replica is absent
despite a live replacement, and all old service/control routes are fenced.
Minted app/type1.1&type1.2/uploads and exact original
`stempty-dab15f41-reviewed` container/volume/network are absence-confirmed.
Refreshed-main checks pass: 542 workspace tests, 10 doctests, 153 Python tests,
fmt/check/clippy and strict four-library Rustdoc; 5 explicitly native-tier tests
are ignored locally, not counted as passes. Focused new tests first reproduced
each reviewed bug, including positive blocking-destructor entry under healthy
lease renewal and actual CI-script partial-creation failure handling.

**Final ownership-path repeat:** queued configuration and no-callback remote
reference paths were subsequently corrected and requalified at
**`b093a98f5d5692b584a4b656fadb410238560e86`**. The full actual native suite again
passed, errors=[], in `build/stateful-empty-native-owned.json`, report SHA256
`f8a26c1f6687d8e454988355cb54cb9d2e659c54126a6cef1d0db6034f4b9750`;
bundle metadata
`b729b8c7da515a42f5a3b1a9d1ace17100b81a17c80b0923475831077924867c`.
Application SHA256 is
`0803a69d22fb6d76613fc152adce5a2bcfe668763f5e6161225df42d849f87c0`;
observer remains `9df0ffd68526967618d063eeb9605feead6bcbaf68e3492d5ac8ed06067c9878`.
Shared PID 25614 → 26487; every role/configuration/cleanup/mixed recovery and
preserved legacy scenario passed. Minted deployments/uploads and original
`stempty-dab15f41-owned` container/volume/network are individually absence-confirmed.
Final gates: **544 workspace tests, 10 doctests, 153 Python tests**,
fmt/check/clippy/strict Rustdoc; 5 native-tier tests explicitly ignored locally.
A test-only follow-up models native one-way Close retries rather than assuming
the first attempt was admitted; it preserves partially read frames across retry
ticks and keeps all positive-entry/deadline assertions. Rebuilding the app after
that model change proves byte identity with the native-qualified executable.
Later evidence notes are documentation-only.

No application-state writes, replication data plane/storage, persisted recovery,
durability, native FabricReplicator peer wire compatibility, Reliable Collections,
rolling code upgrade/rollback, TLS/reconnect, Windows runtime or expanded host
profiles are qualified. This is a bounded **subset of custom stateful hosting**,
not completion of the broader C/N/T capability tiers.
