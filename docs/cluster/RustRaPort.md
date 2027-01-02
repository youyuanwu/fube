# Rust RA port and SQLite state-store design

**Status: implemented store/executor and bounded live reliability profiles;
full RA, restart recovery and native interoperability are not qualified.**

**Decision: port the Service Fabric Reconfiguration Agent (RA), not the
Failover Manager (FM).** The [RA port roadmap](#ra-port-roadmap) starts with
nonempty `NodeUpAck` processing and initial replica reporting. Live-session
inventory upload is a different protocol.

| Area | Current implementation and evidence |
|---|---|
| Store and execution | [P1 store seam](RaStore.md), [bounded entity/protocol foundation](RaProtocolFoundation.md), commit-before-effects and per-entity serialization. Memory/SQLite contract tests do not enable durable RA restart. |
| Lifecycle and node coordination | Stateless and volatile stateful Open/Close/Drop/Abort, native FM creation/deletion/reporting, explicit fresh recreation and bounded node-wide coordination. Semantic replies and original physical disposal/accounting remain separate. |
| Replication and reconfiguration | Real public runtime/data-replicator Open, Idle copy/build, active admission, configured Primary failover, explicit repair and supported removal supersession. [Process profiles](MinimalFmCluster.md) retain separate PC/CC quorum/history obligations and exact incarnation/retry fences. Both launchers use configurable immutable sizes and qualify [explicit spare restoration at minimum and after above-minimum Primary failover](#configurable-replica-set-sizes-plan). Repeated/reverse healthy planned transfers are qualified at 2/1 and 3/2, including every Secondary's committed activation and 3/2 transfer after completed repair. |
| Hosting restoration | Shared Node/Hosting activates an installed-package fresh volatile host for a committed Open's registration lookup after predecessor cleanup. Successful forced cleanup is allowed; diagnostic history is bounded independently of lifetime replacements. Surviving Node/RA/store/Channels are retained; lost runtime/data is not adopted. |
| Ordinary-FM LFUM | Generic committed inventory, separate PC/IC/CC views and independently owned uploads/retries. Real-process coverage includes stable/build/admission, repeated 3/2 failover/repair, cancelled original-Node repair copy/build, repair-Secondary deactivation, healthy fixed-3/2 handoff and 5/3 removal supersession with 3/2 refusal. Model/store coverage remains broader. See [current LFUM status](MinimalFmCluster.md#live-session-lfum-upload) and the [alignment plan](#lfum-alignment-plan). |
| Control and recovery | [ControlledNode](ExternalRaDispatch.md) supports configured bindings and bounded live FM handover. Embedded [stateless](#r5d-reserved-stateless-rejoin), [volatile singleton](#r5i-volatile-singleton-inventory) and [3/2 configured](#r5m-configured-primary-loss) Nodes reconcile SQLite inventory before Hosting. Rejoining a singleton does not recover its data. A failed configured Primary can only rebuild as a Secondary after survivor promotion. Independent FMM execution and general crash recovery remain gated. |

This is the persistence and porting companion to the
[basic pure-Rust cluster design](PureRustCluster.md). Keep the native RA's
key/value-store boundary, implement an embedded SQLite backend, and port its
entity execution and reliability state machines into Rust above that boundary.
Replacing the database is a useful first seam, not a way to make the entire
native RA independent of Service Fabric.

The initial deployment uses separate FM and RA+Hosting processes, existing
application Hosting/RAP IPC, finite runtime-to-local-RA leases and volatile
`fube-data`. Preserve the RA side of native RA–FM and RA–RA contracts.
Federation routing/membership and native node-to-node distributed leases remain
excluded; native peer-reliability messages are not excluded with them.
The [node-side Hosting design](RustHosting.md#implemented-h1-model) now includes
the native-derived H1 registry and [H2 admitted residency/scheduling](RustHosting.md#implemented-h2-accounting-and-scheduling).
A separate real-accounting RA test composition exercises original completion/
ticket ownership and definite/unknown durable close; FSR remains memory-only.
The [owned registration-events node slice](HostingRegistrationEvents.md) now
adds actual serialized current-state/local status consumers and actor-9 Hosting
registration/lookup over finite local sessions. Matching FT/readiness and issued
acquisition premises are explicitly qualification-only; required FM/HM/RAP
completion and deployed processes remain gated. This is not the full production
RA/Hosting lifecycle adapter and does not replace native policy with a queue ACK.

## 1. Scope and compatibility

Port the native RA's **supported state-machine semantics**, not C++ ownership,
Begin/End scaffolding or the full native node dependency graph. Native RA
handles more features than the initial cluster will support. Preserve explicit
capability boundaries; features not yet enabled must not receive successful
no-op responses or be mistaken for qualified behavior.

| Owner | Responsibility |
|---|---|
| Shared RA (`fube-ra`) | Decide admission, per-failover-unit (FT) transitions, node-wide barriers, progress/history selection, retry and semantic completion. Commit state before releasing dependent actions. |
| Node, Hosting and RAP | Bind sessions, dispatch authorized work, execute real replica operations and return correlated results. Transport success is not a replica transition. |
| External FM or scenario driver | Supply explicit placement, membership and rebuild intent; receive reports and send protocol replies. A scripted driver can withhold, duplicate or reorder messages. It must not choose RA transitions or manufacture RAP completion. |

Use native FM code to understand what the RA receives and what its replies
mean. Do not port FM placement, elections, global state reconstruction or
FM/FMM recovery. The RA must still distinguish ordinary FM and Failover
Manager Master (FMM) traffic, even where a deployment supports only one.
No inventory report, lost connection or observed process exit requests a
replacement replica.

Compatibility goals are distinct:

| Boundary | Goal |
|---|---|
| Store behavior | Preserve typed records, insert/update/delete outcomes, consistent enumeration and commit-before-effects. Both backends run the same contract tests. |
| RA behavior | Preserve the selected epoch/incarnation, configuration, lifecycle, retry and recovery invariants; port corresponding native tests. |
| Reliability messages | Preserve all native RA–FM and RA–RA actions, directions, headers, serialized payloads and processing contracts. Stage delivery explicitly; no exchange may silently disappear from scope. |
| Application IPC | Reuse the existing Hosting/RAP schemas and runtime programming model. A local database format is not an IPC format. |
| Native disk migration | Not supported. Do not open/import native ESE/TStore databases or promise identical serialized record bytes. |

SQLite through the usual Rust bindings includes the **C SQLite engine**.
The RA logic is Rust and needs no native SF libraries, but this backend is not
an all-Rust dependency stack. Keep the interface backend-independent if a
strictly Rust-only storage implementation is later required. No dependency or
Cargo manifest change is made by this design document; the separate P1
implementation uses bundled SQLite through `tokio-rusqlite`.

## 2. Native implementation baseline

Native source references pin Service Fabric revision
`3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d`. They describe
source behavior, not a claim that the pinned SF 11.8.121.4 qualification binaries
were built from that revision.

| Native behavior | Porting consequence |
|---|---|
| [`IKeyValueStore`][native-store] enumerates rows by type and exposes asynchronous insert/update/delete on typed IDs and byte values. Concurrent distinct-ID work is allowed; concurrent inserts of the same record produce one success and one conflict. | Implement a small logical store interface, not ESE/TStore APIs. Serialize execution per entity; SQL writer serialization is permitted. |
| [`LocalStoreAdapter`][native-adapter] selects a provider, opens it and commits row operations through transactions. Linux [enables TStore][native-config]; [ESE is unsupported there][native-factory]. | SQLite replaces this local provider stack, not the RA algorithms. |
| [`TSLocalStore`][native-local] reuses SF's store/replicator infrastructure as a single-replica local database. | We do not need a replicated database or native transactional replicator merely to persist RA metadata. |
| [`EntityMap`][native-entity-map] distinguishes in-memory updates from stored updates, serializes durable records, and publishes changed entity state only after successful store completion. | Preserve explicit durable versus memory-only transitions and staged entity state. |
| [`EntityJobItem`][native-actions] executes queued actions after a successful commit and cancels them when the job was dropped or commit failed. | Effects cannot escape before the transition permitting them commits. This does not imply the native action queue itself is a durable outbox. |
| [`FailoverUnit`][native-fields] serializes selected fields: descriptions, epochs, local replica identity, state/deletion information, replicas, last-stable epoch and deactivation information. | Persist a deliberate recovery model, not the entire running RA, callback graph or socket/session state. |
| [`LocalStorageInitializer`][native-load] enumerates/deserializes records, rebuilds LFUM and applies load fixups. [`UpdateStateOnLFUMLoad`][native-fixup] marks persisted replicas down and volatile replicas dropped. | Recovery is an explicit state transition, not restoration of the saved Primary/Ready label. |

The C++ constructor also depends on Hosting, Federation, reliability wrappers,
IPC, scheduling and logging ([constructor dependencies][native-dependencies]).
The storage interface is only one dependency seam.

## 3. Target architecture and dependency adapters

```text
FM/peer RA messages / runtime replies / Hosting observations / timers
                            |
                 per-entity RA executor
          committed state -> proposed state + effects
                            |
                   logical RA store
                    /             \
              memory model     SQLite worker
                            |
              committed state + permitted effects
                            |
         FM/peer RA transport / Hosting / runtime IPC
```

Port or adapt responsibilities as follows:

| Responsibility | Treatment |
|---|---|
| Failover-unit/replica logic | Port selected lifecycle, epoch/configuration, semantic completion, retry, fault and recovery rules faithfully. |
| Entity scheduler and action queue | Implement Rust ownership/concurrency around the same ordering invariants. Serialize conflicting entity work; preserve required multi-entity barriers. |
| Hosting and process ownership | Integrate the long-running cluster host, package admission, app exits and independently verified cleanup. |
| Runtime IPC and local lease | Reuse existing codecs and runtime authority semantics. Keep lease service and callback/destructor supervision independent from database progress. |
| FM communication | Port the RA sender/receiver, acknowledgment, retry and generation rules. Single-FM deployment is a profile boundary, not permission to redesign the messages or synthesize FM/FMM acknowledgments. |
| Peer RA communication | Port every native RA–RA exchange, including replica creation, progress discovery, activation/deactivation and replies. Preserve phase ordering, source checks and stale-message behavior. |
| Federation types/transport | Replace routing/transport with explicit configured FM–RA and RA–RA sessions. Retain native identity/incarnation/generation fields and checks; do not implement Federation membership or distributed node leases. |
| Clock, retry and diagnostics | Supply bounded timers, supervised execution and typed observations without exposing user callbacks to storage locks. |
| Upgrades, deactivation and broader native node features | Preserve all associated RA–FM/RA–RA contracts and assign their handlers/tests to explicit delivery stages. Execution remains capability-gated until qualified; disabled does not mean omitted from the port. |

There is no second data-replication engine in RA or FM. Continue using
`Engine::bind_partition`, real copy/catch-up and the existing application access
gate; see [the data profile](../runtime/FubeData.md).

[Controlled Node supervision](ExternalRaDispatch.md#local-supervision-after-attachment)
belongs to `fube-node`, not the RA state machine. As in OpenSF
`ra/ServiceTypeRegistrationWrapper.cpp::TryGetAndAddServiceTypeRegistration`
and `Hosting2/FabricRuntimeManager.cpp::FindServiceTypeRegistration`, RA
owns registration outcomes and retry policy; Hosting controls activation.
Withdrawing local launch permission must not manufacture a replica transition.
[Reply observations](ExternalRaDispatch.md#recovery-evidence) do not change
FM acceptance, generation, retry or acknowledgment rules.

### Native reliability-message preservation

Account for **all RA–FM and RA–RA exchanges**, not just the messages
used by the first stateless/stateful scenarios. Keep the catalog pinned to the
native baseline from [RSMessage actions and actors][native-rs-messages],
[RA dispatch metadata][native-message-metadata], both FM/RA handlers and actual
send paths. Include common node-registration exchanges used by RA, separate
FM/FMM addressing and deprecated native handling; do not infer direction or
active use solely from an action name or registry entry.

The [source-pinned catalog](NativeRaProtocol.md) now reconciles 119 initialized
actions, 66 boundary actions/67 actual directions and two declaration-only
legacy names. [Addition/removal/ReplicaUp/notification codecs and native source-stream
evidence](RaProtocolFoundation.md#codec-evidence) are implemented; all remaining
codec/handler/trace obligations stay explicitly staged.
[Stateless opening failure/retry](RaStatelessOpening.md) now includes native
classification/threshold/health/cleanup/reply policy, retained usage and bounded
node-wide registration notifications. Opening/removal run against trusted
simulated registration/RAP/host-down events, not live Hosting. Eight selected
action codecs and source-derived tests do not establish original-handler
execution or deployed parity.
The enabled surface now includes generic generation lower-bound admission,
raw request-shaped replies, native Linux identifier comparison/returned spelling,
per-property dynamic retry configuration and separate notification work/timer/
captured-send semantics; old ASCII/normalized-Ready/immutable-policy restrictions
are not preserved as vanilla behavior. Actual native helper comparisons remain
separate from complete handler/runtime execution.
Catalog completeness
is not complete native protocol implementation.

For every exchange, record:

| Contract element | Required preservation/evidence |
|---|---|
| Identity and routing | Native action, actor, sender/receiver, generation headers and node/replica instance binding. Replacing Federation delivery does not replace these checks. |
| Payload | All serialized fields, including inherited/nested descriptions, field order, enum values, widths, defaults, optional values and errors. Native body encoding is not an incidental Rust layout. |
| Dispatch | Target entity, entity-creation permission, processing during close, source validation and stale-message rules. |
| Completion | Native request/reply or notification/ack meaning, retransmission, batching and terminal conditions. A transport ACK or generic status cannot substitute for them. |
| State and effects | Preconditions, committed transition, post-commit actions, duplicate/late handling and permitted follow-up messages, including RA–RA dependencies. |
| Delivery status | Rust type/codec/handler/test mapping and qualified capability profile, or source evidence for rejection, no-op, legacy or non-RA ownership. |

For example, [ReplicaUp][native-replica-up] carries both replica and dropped
lists, a final-upload flag and FM/FMM identity. A generic inventory
acknowledgment loses that contract. `CreateReplica`, `GetLSN`, `Deactivate`,
`Activate` and their replies are native RA–RA reliability traffic, not
Federation membership traffic.

Use the native logical messages and serialized body/header contracts inside
any new bounded session envelope. Extra deployment/session identities may
strengthen admission, but must not overwrite native generations, conflate
FM/FMM, require invented fields in native bodies or change acknowledgment
postconditions. Outer routing/framing may replace Federation; preserving
payload/header codecs alone does not claim that a native FM can join this
cluster.

Required conformance gates are:

1. Check the entire catalog against pinned native registry, dispatch and
   send/receive paths. Every exchange has a mapping and delivery stage;
   deprecated behavior is explicitly classified, not silently deleted.
2. For each enabled exchange, use native C++ serialization to produce fixtures
   that Rust decodes, and validate Rust output with a native decoder. Cover
   nested/inherited fields, defaults and nondefault values, enum/error values
   and invalid/truncated inputs. Rust-only round trips are insufficient.
3. Port native behavioral scenarios and compare normalized state/outgoing
   message traces under equivalent preconditions. Include duplicate, stale,
   reordered and lost traffic; retry/ack boundaries; peer phases; and definite
   or unknown store completion. Do not normalize away safety-relevant fields
   or ordering.
4. Make missing catalog entries or missing codec/handler/trace evidence for an
   enabled capability CI failures. An unfinished feature must fail capability
   admission rather than receive success-shaped stub replies. It remains an
   explicit porting obligation.

Protocol preservation is complete only when every required RA behavior has
implementation and evidence. Completing the initial cluster milestones is not
that claim. Real native interoperability and broader native feature behavior
also require their independent qualification; neither follows from fixtures
alone.

## 4. Logical store contract

Rust APIs may use futures and owned requests instead of native Begin/End.
Keep the following semantics explicit:

| Operation | Required outcome |
|---|---|
| Enumerate a record type | A complete, consistent committed snapshot, subject to declared capacity bounds. Never return partial success or a mixture of snapshot generations. |
| Insert | Create an absent typed ID; duplicate primary key is a record conflict. Never replace an existing value. |
| Update | Replace one existing typed ID's value; missing record is not-found. |
| Delete | Remove one existing typed ID; missing record is not-found. |
| Commit completion | Success means the requested durable transaction committed under the declared storage profile; scheduling or statement execution is insufficient. |
| Close | Stop new admission, account for queued/in-flight work, and report errors/uncertain outcomes explicitly. Dropping a caller future does not prove a worker stopped. |

IDs and record types have stable encodings; do not persist a Rust enum's
incidental ordinal or silently normalize identifiers. P1 uses bounded opaque
bytes and versioned **store** metadata. A future versioned RA entity envelope
belongs to P2, not the storage backend. The store does not reinterpret roles,
epochs or application payloads.

Keep the native-compatible single-record operation as the minimum interface.
For initial partition work, place tightly coupled replica state, accepted
command identity and reconstructible recovery intent in the same versioned
entity aggregate. A future requirement spanning separate entity/Hosting/
command records needs an **explicit atomic batch extension** and tests.
Several independent store calls are not an atomic multi-record transaction.

The in-memory backend must preserve the same logical errors, staged-commit
behavior and enumeration contract, including injected commit failure. It is
for models, not evidence of disk durability.

## 5. SQLite layout and execution

### Database ownership and schema

Use one database per RA, in a private owner-controlled directory on a supported
local filesystem. Do not share it between logical nodes or run it on a network
filesystem. Require exclusive cooperative RA ownership in addition to SQLite's
transaction locks: SQL locking alone does not prevent two node controllers from
alternately issuing valid writes.

The minimal logical layout is:

```sql
CREATE TABLE records (
    record_type TEXT NOT NULL COLLATE BINARY,
    record_id TEXT NOT NULL COLLATE BINARY,
    value BLOB NOT NULL,
    PRIMARY KEY (record_type, record_id)
) WITHOUT ROWID;
```

Use separate, versioned store metadata for format identity and node/cluster
binding. Any added metadata tables are part of the same database. Initial
creation is an explicit bootstrap operation; opening an existing deployment
with a missing, empty, corrupt or incompatible store fails rather than silently
creating an empty node.

The schema is not an operational CLI or implemented migration. See the
[P1 profile](RaStore.md) for the exact strict schema, metadata and selected
binding. The minimal P2 seam now stores a versioned selected-entity aggregate;
its [format and limits](RaProtocolFoundation.md#state-commit-and-effects) are
not a native disk codec, migration or restart/replay protocol.
Native failover-unit records are the source model, not a requirement to use
native disk serialization. Cluster-specific command/ownership records are
extensions, not fields that vanilla RA is claimed to persist.

### Writer and durability profile

Use a dedicated owned blocking database worker with a bounded request queue.
One writer is sufficient initially. Callers may submit distinct-ID operations
concurrently; serialization must not turn ordinary contention into a semantic
record conflict. Transactions and statement parameters stay on the worker;
no SQLite call or synchronization wait runs on the lease-service path.

The initial durable profile uses WAL journaling and `synchronous=FULL`.
Query/verify effective settings on connection initialization rather than
assuming a PRAGMA spelling took effect. Configure every connection that can
write. SQLite documents [WAL synchronization and concurrency][sqlite-wal]:
FULL synchronizes the WAL on each transaction commit; NORMAL can lose recent
commits after a power failure/hard reset. Durability still depends on the
filesystem, VFS and device honoring synchronization; process-crash tests alone
cannot establish power-loss safety.

Implement Insert with ordinary `INSERT`, never `INSERT OR REPLACE` or an
upsert. Check affected-row counts for Update/Delete. Map only actual duplicate
key violations to record conflict; do not hide malformed input, other constraint
violations, I/O errors or corruption behind that result.

Use finite operation budgets and bounded lock-contention handling. A timeout
while a transaction is running may leave its outcome unknown to the caller.
Resolve the worker's actual result or enter recovery before releasing
conflicting entity work; do not report rollback merely because a future was
cancelled. Do not start a second worker to race an indefinitely blocked first
writer. Escalate an unresponsive writer through supervised node failure and
owned cleanup without starving local lease handling.

### Checkpointing, bounds and errors

Bound record size/count, queued bytes, reader lifetime, disk usage and retained
command/tombstone history. Checkpoint work stays off lease/runtime ingress;
long readers must not pin unbounded WAL growth. `journal_size_limit` or a
checkpoint request alone is not a hard live-WAL limit. Refuse unsafe new writes
under resource pressure rather than deleting recovery fences to reclaim space.

Preserve the database/WAL set. Never delete `-wal`/`-shm` files to recover space
or copy a live main database file alone as a backup. Use SQLite-supported
consistent backup/maintenance if later required.

Disk-full, read-only, I/O, corruption and migration failures are explicit node
storage failures. Do not release uncommitted actions, acknowledge success,
reset the store or force native success-shaped defaults. Block new transitions
that require durable state, expose failure to FM, and enter the defined
supervised fencing/cleanup path. An in-flight commit may require unknown-outcome
reconciliation; a storage fault is not itself proof that apps stopped.

## 6. Entity execution and effects

For a selected event, the port must:

1. Validate source/session, entity incarnation, epoch and expected phase.
   Acquire serialized entity execution and create a private proposed state.
2. Produce an explicit memory-only or durable mutation plus permitted actions.
   Native memory-only updates are preserved only where they cannot change
   recovery identity, authority fences or durable obligations.
3. For durable work, commit the proposed record and any atomic recovery intent.
   The previously committed in-memory entity remains authoritative until the
   store result is known.
4. On success, publish the committed state, then release permitted effects in
   the required ordering. On definite failure, discard the proposal and cancel
   its effects. Unknown commit outcomes keep the entity fenced from conflicting
   work until resolved.
5. Match subsequent lifecycle/control replies semantically and commit the
   resulting phase where required before reporting durable completion.

Do not invoke arbitrary app/Hosting callbacks under database locks or assume
every native action can move outside the entity lock without analysis. The
native [post-commit action path][native-actions] documents ordering hazards.
Re-express those dependencies in the Rust executor rather than copying locks
or dropping guards indiscriminately.

The database cannot transact atomically with process creation, RAP callbacks
or FM delivery. A crash after an effect but before its completion record leaves
an unknown outcome. Reconstruct only phase-appropriate retries/cleanup from
committed intent; never replay an arbitrary Open/primary transition because it
appears unfinished. If an effect cannot be reconstructed safely, its intent
must be durable before release. Durable intent is not exactly-once execution.

## 7. Persistent versus live state

| Persist as recovery evidence | Recreate or revalidate after restart |
|---|---|
| Store format, cluster/FM binding, stable node identity and incarnation history | New RA admission/session and exclusive authority to operate the store |
| Service generation, partition/replica/incarnation, epochs and previous/current configurations | Actual local runtime/replica existence, roles, access and engine readiness |
| Accepted command identity/payload, committed phase and bounded result history | Pending operation outcome, reply correlation and permitted next action |
| Deletion/revocation fences, tombstones and revision high-water marks | Actual endpoint eligibility and FM registry publication |
| Package hashes, launch/ownership intent and cleanup obligations | Live OS ownership, process/containment membership and verified absence |

Persist selected logical state, not sockets, callback futures, executor locks,
pidfds, host registrations or lease grants. Persisted PIDs alone are unsafe
ownership proof; OS boot/start identities and live verification are required.
Pidfds/child handles cannot be serialized and reopened as proof of the old
ownership relationship.

An endpoint or saved Primary/Ready label is historical evidence, not current
authority. Raw monotonic deadlines cannot be reused across boot/process
lifetimes. Old pending operations enter reconciliation; a new recovery command
gets a deliberate new budget only after its old intent is resolved or retired,
not an automatic deadline reset.

## 8. Restart protocol and safety boundary

The first durable-RA recovery profile keeps FM alive and uses
**fence, reconcile, then rebuild**:

1. Obtain exclusive store ownership and validate format, cluster/FM binding
   and integrity. Refuse corrupt, missing or foreign deployment state.
2. Load committed entities and uncertain intents without enabling serving,
   replaying launches or restoring registrations.
3. Under the original external ownership capability, prove old RA/app
   incarnations fenced and retire their launch/retry intents. A dead RA PID,
   missing heartbeat or expected lease expiry is not sufficient app-exit proof.
   If ownership or termination cannot be established, block admission/reuse.
4. Durably allocate a fresh node incarnation before registering it with the
   same surviving FM. Report recovered records as historical/down/dropped/
   uncertain observations, not live service eligibility.
5. Reconcile with FM under a new session and inventory barrier. Reject stale
   commands/replies; preserve old epoch/configuration obligations and deletion
   fences. Old incarnation commands cannot become new launch permission.
6. FM authorizes fresh volatile replica incarnations when recovery evidence
   permits. Rebuild through actual copy/catch-up from eligible survivors;
   singleton/all-replica loss remains volatile data loss.

This follows the useful native distinction: [load fixups][native-fixup] mark
persisted replicas down but volatile replicas dropped. We do not implement
persisted application replicas simply by storing an RA record.

Local runtime leases remain finite and independent of FM connectivity. Never
restore an old lease grant or make it infinite during recovery. New hosts
require fresh registration and fresh correlated polling; existing
[runtime authority and watchdog rules](../runtime/RustStatelessRuntime.md#qualified-profile)
remain intact. There is no node-to-node distributed lease service.

Warm adoption of apps surviving RA restart is **deferred**: it needs its own
ownership proof, runtime reattachment and lease-handover protocol. SQLite
persistence alone does not add that protocol. Likewise, an unreachable RA that
may still renew its apps cannot be replaced by timeout-only promotion.

Durable RA state does not make FM durable. The cluster design's
[FM restart policy](PureRustCluster.md#4-bootstrap-ownership-and-restart)
still requires confirmed old-deployment teardown before a new FM/cluster
identity. A leftover database from that deployment is not automatically
rebound to the new authority.

### R5a. Local store load and fixups

[`StandbyDiscovery::load`](../../crates/libs/fube-ra/src/storage_load.rs)
implements the local metadata part of restart. It returns a **reporting
model**, not an `Executor`, runtime or serving replica. The caller must
first fence the old owners, obtain a fresh node incarnation and supply
the original deployment/node identity to `Store::open_existing`. The
loader requires a sole, quiescent store handle. It neither allocates the
incarnation nor proves the old host has exited. This explicit-incarnation
entry point rejects stores carrying the R5b node record.

1. Enumerate `ra/entity/v1` once. Validate the entire bounded snapshot
   before writing anything: canonical format 2, [destination format 3](#r7c-persisted-idle-and-secondary-rebuild),
   [Primary format 4](#r7e-persisted-primary-idle-build),
   [membership format 5](#r7g-persisted-secondary-admission),
   [unconfirmed peer history format 6](#r7k-unequal-deactivation-histories) or
   [stable 3/2 formats 7 and 9](#r28-persisted-three-replica-recovery), exact lowercase FT key,
   matching partition and node IDs, strictly older stored node instances,
   lifecycle consistency and supported service profiles. No native database
   import, unknown format, FM-service FT or deployed persisted reopen.
2. Preserve FT epochs and replica ID/instance. Replace the node incarnation
   and clear endpoints, LSNs, operation tokens and prior FM send state.
   For an open FT, reconcile the service and replica package versions to
   the higher instance before selecting the lowest open version per package.
3. Update each original key. Publish the model only after **all** writes
   succeed. This is a publication barrier, not a multi-row transaction.
   A veto can leave a committed prefix. An unknown result or cancelled
   observer does not cancel or reissue a submitted operation. Drain the
   owner before another attempt and use a newer incarnation after a
   partial load.

| Committed record | Load result |
|---|---|
| Closed, or any volatile state including Opening and Closing | Closed tombstone, Dropped/Down with no roles. Counts for `NodeUp` presence, not packages. Deleted records retain cleanup and are omitted from `ReplicaUp`. |
| Open persisted 1/1 Primary | Down StandBy. Activation proposes the next instance, never the saved runtime. |
| Open persisted 2/1 rebuild destination | Down StandBy. Preserve local roles, epochs and deactivation history, not the old peer binding or pending callbacks. |
| Open persisted 2/1 sole Primary | Down StandBy. Preserve the local epoch and deactivation history. Clear the remote Idle, peer binding and outstanding build/removal work. |
| Open persisted 2/1 admission, stable pair or pair recovery | Down StandBy. Keep both members, committed PC/IC/CC and deactivation history for reporting. Clear runtime progress, endpoints and outstanding work. |
| Stable persisted 3/2 membership | Down StandBy. Keep the full or surviving CC, roles and local deactivation history. No saved peer is a live route or vote. |
| Persisted drop-implying close | Down `InDrop`. Preserve the local deletion bit. Activation resumes Drop or ForceDelete, not reopen. |

Use `submit_stored_reopen` and `submit_stored_delete` with the existing
poll methods to keep subsequent model writes reloadable. An acknowledged
closed FT produces `take_remove_reply` for stateless or `take_delete_reply`
for stateful only after a processed-list metadata commit. A dropped-list
instruction produces neither reply. These outcomes are not disposal proof.

See `LocalStorageInitializer.cpp:34–169`, `FailoverUnit.cpp:3962–3998,5592–5658,5976–6000`,
`Replica.cpp:233–254`, `ReplicaCloseMode.h:45–68`, the
[SQLite reopen case](../../crates/libs/fube-ra/tests/entity.rs) and
[mixed inventory and failure cases](../../crates/libs/fube-ra/tests/entity/storage_load.rs).

### R5b. Bound restart and node incarnation

[`RestartBinding`](../../crates/libs/fube-ra/src/restart.rs) adds an opt-in
SQLite path for the **reporting model only**. The supervisor supplies the
deployment, stable local ID, last incarnation known to FM and current
ordinary `FmSession`. These are trusted inputs, not evidence that the FM
survived or that the old RA and hosts have exited.

1. `create_new` reserves a new database. P1 binds the deployment and the
   lowercase hex of the 16 local ID bytes. Before returning the store, insert
   the initial `ra/node/v1` / `incarnation` record. Never initialize a
   missing record on reopen or infer the counter from FTs.
2. `open_existing` holds P1's exclusive path lease throughout startup.
   Require exactly one canonical format-1 node record, the same local ID and
   FM **including its instance**, and a positive FM-owned generation no
   lower than the last reservation's. A newer generation from the same FM
   is allowed. This is a startup floor, not a persisted live receive fence.
   Reject a saved counter behind FM's observation or any local FT. The
   counter may be ahead of both after an unpublished attempt.
3. Follow `Federation/SiteNode.cpp:1303–1365` (`RetrieveInstanceID`):
   `max(saved + 1, UTC DateTime ticks)`. Refuse overflow. Unlike native
   best-effort `.sni` persistence, require a confirmed commit. Validate the
   whole R5a inventory first, then update the node record **before** writing
   any FT, even with an empty inventory. A failed later fixup consumes the
   reservation. Cancellation or unknown writes do not authorize replay;
   a new exclusive open reads the actual committed counter.
4. Return the store and model only after all fixups commit. Use
   `local_node()` for the fresh identity. The node record is not an FT and
   cannot set `NodeUp.any_replica_found`. No session, access or launch
   permission is recovered from disk.

[SQLite cases](../../crates/libs/fube-ra/tests/entity/storage_load/restart.rs)
cover competing owners, foreign or stale bindings, clock rollback, exhausted
counters, malformed metadata and failures on either side of reservation.

### R5c. Supervisor-fenced startup preparation

The [embedded supervisor](../../crates/tools/fube-cluster/src/restart/ra.rs)
opts in with `Cluster::start_with_ra_store`. The original supervisor selects
SQLite through its one-use private child admission, not a new reliability
message. Each Node provisions R5b in its private directory **before** the
initial fresh `NodeUp` and uses that store for its real RA executor. The
ordinary memory-store launch and separate FM are unchanged.

`prepare_ra_restart(node)` is a separate, explicit operation. It cannot
stop a Node or manufacture a Down report. Before accessing the store or
returning a previous result, require:

1. The same deployment interlock, parent, placement, launch session, Node
   instance, store location and surviving FM with a settled generation.
   The FM must have committed this exact `NodeDown`, retired the old link
   and endpoint and finished pending updates. A retained driver receipt
   alone is insufficient.
2. The original `OwnedApp` reports observed exit, group drain and reap.
   The supervisor and FM must agree on the original app profile and
   receipt. Recheck **both** process groups for live members. This is a
   read-only check of the known groups, never a reconstructed kill handle.
   It does not qualify escaped processes or surviving-host adoption.
3. R5b reserves an incarnation and fixes the inventory. Clear the old
   listener address and ports. The supervisor retains one load per slot,
   including failures, across cancelled waits. Shutdown drains the loads
   and closes their stores before removing the deployment; unresolved
   ownership prevents a clean handoff.

The [process case](../../crates/tools/fube-cluster/src/tests/restart.rs)
uses forced loss with a real committed FT and graceful stop without one.
It rejects stale receipts and an independently live app group. The result
is read-only `StandbyDiscovery`, still awaiting `NodeUpAck`. FM continues
to see the old Node Down. The opt-in profile refuses the existing
fresh-empty restart shortcut. No replacement process or recovered
registration, report, runtime or rebuild is released by preparation.

### R5d. Reserved stateless rejoin

After R5c, `restart_node_infrastructure(node)` or the library's `restart-node`
command explicitly transfers one prepared slot. This is not the convenience
`restart_node` operation that can request a rebuild. The supervisor rechecks
the fence and settled activated policy, matches the fixed inventory against
the exact predecessor in FM, and prepares a new session, capability and
runtime directory using **the reserved incarnation**, not another increment.

1. [Store handoff](../../crates/libs/fube-ra/src/restart.rs): commit a
   one-use grant for the fresh session, bound node record and exact zero-or-one
   fixed FT. Close the supervisor's store before starting the new child.
   The private admission selects resume, never create. The child opens the
   same database, checks all three inputs and commits grant deletion before
   using the reservation. Another allocation cannot pass an outstanding
   grant. A failed or interrupted transfer cannot be retried as a second
   launch. See [R5e](#r5e-interrupted-stateless-handoff) for ownership.
2. [Child startup](../../crates/libs/fube-node/src/local/restart.rs): seed
   only a closed stateless tombstone, including the deletion fence, into the
   executor and its first worker. No registration, runtime usage or pending
   launch is restored. Run `Targets::bootstrap_ra` over the fresh listener
   and generation-bound link. No prior listener, saved endpoint or second
   fresh bootstrap is used.
3. [Scenario FM](../../crates/tools/fube-cluster/src/fm/node_lifecycle.rs):
   require exact `NodeUp` metadata and presence, no packages, and the expected
   final `ReplicaUp`. Empty slots and already deleted records upload no FT;
   only the latter sets presence. If the child exits before its first Add,
   the next preparation must match the last admitted tombstone. A reported
   drop retains its service, epoch and replica lifetime under the new node
   instance. Commit the canonical
   dropped description and `replica_uploaded` before replying on the
   **processed** list. A lost ACK can replay the same report without moving
   the replica twice. Fresh sessions without a reservation remain empty-only.
4. RA commits local deletion before completing the last upload and sending
   `RemoveInstanceReply`. FM waits for that exact reply before admitting the
   replacement profile. Only the executor that finished discovery attaches
   to new Hosting. Rejoin leaves the service absent; an explicit
   `rebuild-replica` can create a new instance over the deleted tombstone.

See `fm/ReplicaUpdateTask.cpp:302–338`, `ra/ReconfigurationAgent.cpp:3287–3323`,
the [handoff checks](../../crates/libs/fube-ra/tests/entity/storage_load/restart.rs)
and [process cases](../../crates/tools/fube-cluster/src/tests/restart.rs).
The grant is Fube-local, not a native wire action or process authentication.
This does not transfer app data, adopt a host, restart FM or reopen RAP.

### R5e. Interrupted stateless handoff

The [embedded supervisor](../../crates/tools/fube-cluster/src/restart/ra.rs)
distinguishes three cases. This is **same-supervisor** recovery; a new
process cannot reconstruct ownership from the database or a PID.

1. **Prepared, not transferred.** `abandon_ra_restart(node, &reserved)`
   checks the original fence and exact reservation, withdraws it from
   admission and closes its store. Cancellation while closing leaves the
   slot retiring, not reusable. Repeat the same abandonment or drain at
   shutdown. A new explicit preparation must allocate above the abandoned
   high-water mark; a stale request cannot cancel its successor.
2. **Transfer admitted.** Before the first asynchronous write, retain the
   original operation, grant, FM owner and child slot. Cancelling a wait
   cannot cancel or resubmit that work. Replay the same canonical command,
   poll `drive` or `wait_operation`, or drain with `shutdown`. An interrupted
   direct infrastructure call can be resumed by the same direct call.
   During transfer, status shows the pre-handoff snapshot and `ra_restart`;
   other lifecycle controls cannot take over. A wait deadline does not
   renew the child or FM bootstrap budgets.
3. **Transfer failed after admission.** The command outcome is `unknown`,
   not preflight rejection or proof of rollback. Retain the slot fence
   and any physical cleanup owners. Neither abandonment nor a different
   operation ID grants another launch. Do not discard an outstanding grant
   on reopen. Recovery from a lost supervisor remains unsupported.

The recovered child has 45 seconds for registration and upload; FM allows
another 10 seconds for profile publication. These are local budgets, not
new native settings. They cover one lost `NodeUpAck` (the existing 3-second
RPC attempt) and one lost `ReplicaUpReply` (the 30-second RA report retry)
without reducing retry intervals. The [process test](../../crates/tools/fube-cluster/src/tests/restart.rs)
withholds both committed replies, cancels both observers and verifies the
same listener, session and child finish without premature Hosting. This
does not qualify arbitrary loss, a new TCP link or automatic service repair.

### R5f. Re-fencing a failed replacement child

For the embedded SQLite profiles, a failed restart is still `unknown`.
If the original supervisor owns the exited replacement and never released
Hosting, [`refence_ra_restart(node, &failed)`](../../crates/tools/fube-cluster/src/restart/ra/refence.rs)
can retire that exact attempt. This is a separate control, not a retry of
the launch, ordinary `node_down`, or permission to rebuild.

The resumed child waits for `PrepareRecoveredHosting` on the original private
control pipe after its RA finishes discovery. The supervisor sends this
once FM reaches profile admission, including the matching removal reply
when required. Earlier phases therefore prove Hosting was never released.
Missing profile files, a timeout or a lost socket cannot establish that.
At or after profile admission, this pre-Hosting fence is unavailable.

| Last committed FM phase | Required local evidence |
|---|---|
| Awaiting `NodeUp` | The original grant may still exist. Retire it only if its session, node record and FT bytes match. A claimed slot must still match the prepared inventory. |
| Awaiting final upload | The grant must be consumed and the FT unchanged. FM still owns the predecessor's replica description. |
| Awaiting `RemoveInstanceReply` | FM has moved the dropped description to the failed child. The original tombstone or its exact committed deletion is valid; neither permits restoring a runtime. |

Recheck deployment, session, generation, retained process and original
failure history. Require observed exit, group drain and reap, then close
the failed link and [verify the exclusive SQLite store](../../crates/libs/fube-ra/src/restart.rs).
Record the child Down and retain the **original** replica identity for a
later explicit rebuild. A cancelled wait resumes the same fence; an
uncertain retirement remains blocked. The old command result stays
`unknown`. Fresh preparation must reserve a strictly newer instance.

The [process case](../../crates/tools/fube-cluster/src/tests/restart.rs)
terminates three successive children at these boundaries and a fourth
[before app launch](#r5h-loss-before-live-app-observation) before rejoining
and explicitly rebuilding. [Store cases](../../crates/libs/fube-ra/tests/entity/storage_load/restart.rs)
cover session mismatch and deletion committed before reply delivery.
No supervisor recovery, PID-based adoption or automatic replacement.

### R5g. Loss after Hosting release

`LaunchRecoveredApp` authorizes a launch, not a claim that an app exists
or has exited. In the embedded SQLite profile the [Node](../../crates/tools/fube-cluster/src/node.rs)
waits for one connected runtime belonging to its activation, app process
and package. It reports the host and runtime IDs with the actual package
profile in `recovered-host.json`. The [supervisor](../../crates/tools/fube-cluster/src/manager.rs)
checks the original listener/session, observes the live app as the Node's
direct child and process-group leader running from that deployment, and
retains the observation **before** authorizing `PublishRecoveredProfile`.
The Node rechecks the runtime before writing `profile.json`. FM requires
the same profile and a live owner to admit it. Neither the observation nor
admission creates a service instance.

OpenSF `Hosting2/ApplicationHostManager.cpp::OnRegisteredApplicationHostTerminated`
removes the host registration and `FabricRuntimeManager.cpp::OnApplicationHostUnregistered`
retires that host's runtimes. Here the registration table and IPC server
live in the original Node. Its exit and reap fence those registrations;
the app runs in a **separate** process group, which must independently
have no live members. The [explicit fence](../../crates/tools/fube-cluster/src/restart/ra/refence.rs)
retains the app profile for cleanup without admitting it. The grant must
be consumed and any FT must match its exact committed deletion. Runtime
directories left by a crash are not reused or proof of graceful cleanup.

The [process case](../../crates/tools/fube-cluster/src/tests/restart.rs)
kills the replacement between registration and profile publication. It
rejects missing in-memory ownership, a stale session and a live app group,
then re-fences, rejoins at a higher incarnation and explicitly rebuilds.
A crash after launch permission **before live observation** remains blocked. Neither
files nor Node exit can recover that evidence. After profile admission,
use the ordinary Node lifecycle instead.

### R5h. Loss before live app observation

OpenSF `Hosting2/ApplicationHostManager.cpp` adds an application host
proxy to the activation table before opening it. In this local profile,
constructing `Activation` does not spawn an app. The [Node](../../crates/tools/fube-cluster/src/node.rs)
can prepare Hosting after inventory reconciliation but needs a separate
private `LaunchRecoveredApp` command before `Node::start`. The preparation
command has a distinct name so older children cannot treat it as permission
to launch.

The original [supervisor](../../crates/tools/fube-cluster/src/manager.rs)
retains the exact listener in memory before sending `PrepareRecoveredHosting`.
It checks the child's `app-request.json` against that listener and checks
that its owned child is still alive. It records permission as issued **before**
writing to the control pipe, even if delivery subsequently fails.

| Supervisor evidence at child exit | Explicit re-fencing |
|---|---|
| Permission withheld for the exact listener | No app could have started. Require the original Node's exit, reap and group drain, plus the reconciled SQLite inventory. |
| Permission issued, no live observation | Block. A registration file, missing profile or later absence of a process is insufficient. |
| Registered app observed live | Require [both process groups fenced](#r5g-loss-after-hosting-release). |

The [process tests](../../crates/tools/fube-cluster/src/tests/restart.rs)
kill one child waiting for launch permission and another after it writes
the runtime report but before the supervisor observes it. Only the first
can be re-fenced. The second cannot publish a clean deployment handoff.

### R5i. Volatile singleton inventory

The embedded `StatefulSingleton` profile can use the same explicit
preparation, infrastructure restart and ownership checks as R5c–R5h.
This is a **Node rejoin**, not recovery of the sole replica's data.
The [one-use grant](../../crates/libs/fube-ra/src/restart.rs) binds the
profile even for an empty slot. A populated singleton requires one
non-persisted stateful partition with service and FT sizes 1/1. The
[Node](../../crates/libs/fube-node/src/local/restart.rs) binds the
reconciled executor to that profile's fresh Hosting activation.

OpenSF `ra/FailoverUnit.cpp:3962–3997,4027–4046` drops the volatile replica
on load and reports the closed FT without a role. The surviving scenario
FM checks the fenced lifetime, service and partition epoch before transfer
and again on the initial upload. It moves the dropped description to the
new Node instance and clears endpoint availability before returning it
on the processed list (`fm/ReplicaUpdateTask.cpp:302–338`).

The [initial upload](../../crates/libs/fube-ra/src/replica_upload.rs)
tracks which exact records it sent. A loaded tombstone has no live report
sequence. Only an initial reply correlated through that upload can use
this path; a role-bearing reply cannot acknowledge a drop. RA commits
deletion and emits `DeleteReplicaReply` instead of `RemoveInstanceReply`.
FM waits for that exact reply before allowing Hosting preparation.

The [process case](../../crates/tools/fube-cluster/src/tests/restart.rs)
writes to a live Primary, kills its Node, rejects a stale FM epoch, rejoins
and verifies the deleted record through another restart. The service has
no endpoint, and both fresh creation and rebuild without a survivor are
refused. This does not qualify configured membership, persisted replicas
or accepting data loss to create an empty Primary.

### R5j. Configured Secondary inventory

For exactly three embedded `Stateful { target: 3, minimum: 2 }` Nodes,
`start_with_ra_store()` provisions SQLite for the original RAs. To
prepare a failed Ready Secondary, `node_down` must
fence its owners and retire both surviving peer routes. The caller must
explicitly request `reconfigure_partition` and wait for completion.

The failed Node could not have committed its own removal. Its local FT
therefore carries the **old** epoch. OpenSF `fm/FailoverUnit.cpp:878–895`
increments the configuration by one when the Primary is unchanged, without
changing the data-loss version. `OnReplicaDown` treats a volatile replica
as dropped. The [scenario FM](../../crates/tools/fube-cluster/src/fm/node_lifecycle.rs)
requires that exact transition from the fenced Secondary's epoch, service
and replica lifetime. The completed reply and canonical membership must
agree on one live Primary and one live Secondary. The retired member must
remain dropped and outside the current configuration.

The [supervisor](../../crates/tools/fube-cluster/src/restart/ra.rs) checks
the two original Node processes, sessions, links and peer-down receipts
before reservation and after loading, including on repeated calls.
`inspect_volatile_tombstone()` exposes the roleless drop under the reserved
Node incarnation. It must still match the previous epoch, exact service
and replica IDs, with no local deletion. It cannot be claimed as a
stateless or singleton grant.

The [process case](../../crates/tools/fube-cluster/src/tests/restart.rs)
waits for a write on the Secondary before killing its Node. It rejects
premature preparation, changed epochs and foreign peer evidence, then
checks continued writes on the same surviving processes. Abandonment
consumes the reservation. No new `NodeUp`, peer rebinding, membership
change or replica build is caused by inspection.

### R5k. Configured Secondary rejoin and rebuild

After R5j, the original supervisor can initially transfer a closed, undeleted
Secondary slot to a replacement on the same placement. This case keeps
the original Primary; [R5m](#r5m-configured-primary-loss) covers its loss.
The [one-use grant](../../crates/libs/fube-ra/src/restart.rs)
binds both surviving Node instances and the fresh replica ID and instance.
The executor binds the two peers before installing the tombstone. It
restores neither FM Primary responsibility nor a peer creation, runtime,
membership vote or service endpoint.

The [FM inventory check](../../crates/tools/fube-cluster/src/fm/node_lifecycle.rs)
keeps the completed two-member configuration separate from the historical
FT. Processing the exact drop moves **only** the retired replica to the
new Node instance. It does not replace the current FU description with
the older epoch. RA durably deletes the slot and sends `DeleteReplicaReply`
before Hosting preparation.

The [supervisor](../../crates/tools/fube-cluster/src/restart/ra.rs) retains
all process handles through both route changes. Each survivor verifies
the predecessor fence, replaces its peer binding and reports a listener.
The new Node confirms each connection on its own session. Missing or
foreign receipts, a lost owner or changed membership block rebuild.
Infrastructure completion leaves the new Node admitted but **absent**
from the replica set.

Only a separate `rebuild_replica` request naming the original failure
starts copy. OpenSF `ra/ReconfigurationAgent.cpp:2275–2300` creates an
Idle for a newer instance on a closed FT. The [local admission check](../../crates/libs/fube-ra/src/peer.rs)
also requires the reserved successor, exact surviving Primary, matching
service, removal epoch and compatible deactivation history. The committed
Open replaces the restart metadata; ordinary copy, catch-up and explicit
membership completion establish the Secondary.

The [process case](../../crates/tools/fube-cluster/src/tests/restart.rs)
cancels a restart wait, resumes the same operation, verifies unchanged
membership and a continuing writer, rejects a stale predecessor and
observes the rebuilt Secondary replicate a subsequent write. [RA cases](../../crates/libs/fube-ra/tests/entity/storage_load/restart.rs)
reject foreign peer claims and wrong source, epoch or replica lifetime.
An interrupted configured transfer does not authorize another launch.

### R5l. Interrupted Secondary peer rebinding

A replacement can exit after profile admission but before both peer
connections complete. The original supervisor can explicitly
[re-fence that attempt](../../crates/tools/fube-cluster/src/restart/ra/refence.rs)
only while the replica is absent, the original two-member configuration
is unchanged and the processed drop and local deletion match. It requires
the admitted app identity, the owned Node's exit and reap, and both
process groups stopped. A live or fully rebound Node is not eligible.

The supervisor records which survivor it is updating **before** sending
`PeerUpdate`. It handles each survivor's route separately:

| Last known route state | Required evidence |
|---|---|
| Previous incarnation retained | Its original NodeDown and the survivor's matching peer-down receipt. |
| Update sent, result not yet consumed | The original survivor's exact update receipt. Missing or mismatched evidence blocks the fence; never resend the update to guess the result. |
| Replacement installed | Retire its listener and connection and wait for the matching peer-down receipt, even if the replacement never dialed. |

Only after the fence completes may a new operation reserve a higher
incarnation. Each route advances from its own fenced predecessor. The
catalog still identifies the last Node that reported the drop, not the
last Node to attempt a connection. As in OpenSF `ra/FailoverUnit.cpp:4027–4046`,
a locally deleted replica is omitted from the upload. It still counts for
`NodeUp` presence. RA must complete the empty final exchange before accepting
a new Idle. The original failed replica remains the only rebuild predecessor.

The [process scenario](../../crates/tools/fube-cluster/src/tests/restart.rs)
interrupts two successive attempts, first after one connection and then
before consuming the second survivor's receipt. It rejects missing and
stale evidence, resumes cancelled fence waits, preserves both `unknown`
results and the survivor epoch, then explicitly rejoins and rebuilds.

### R5m. Configured Primary loss

For the same embedded three-Node 3/2 profile, losing the Primary requires
**completed promotion before restart preparation**. OpenSF
`fm/FailoverUnit.cpp:878–895` advances configuration by one plus
`Epoch::PrimaryEpochMask + 1` on a Primary change (`0x1_0000_0001` in
total), preserving the data-loss version. The old Primary's SQLite FT
cannot supply this transition or a quorum vote.

The [FM](../../crates/tools/fube-cluster/src/fm/node_lifecycle.rs) matches the
fenced Primary's lifetime and epoch to the explicit `reconfigure_partition`
request. Both survivors must have been Secondaries. Their exact lifetimes,
reported progress, new roles and published writer must agree across the
successful reply, live placements and canonical membership. An early
endpoint or an unfinished reconfiguration is insufficient.

The [grant](RaStore.md) binds the promoted Primary, remaining Secondary
and completed epoch separately from the historical drop. The replacement
rejoins without a replica or endpoint. Only a separate `rebuild_replica`
allows the promoted Primary to create the reserved Idle at that epoch.
The [process case](../../crates/tools/fube-cluster/src/tests/restart.rs)
reads the pre-failure write on the promoted Primary, writes before and
after rejoin, verifies nonempty copy and observes a subsequent replicated
write. Neither surviving Node nor its app is replaced. There is no failback.

### R5n. Interrupted former-Primary rejoin

The [embedded FM](../../crates/tools/fube-cluster/src/fm/node_lifecycle.rs)
tracks three distinct identities: the original failed replica for explicit
rebuild, the last Node accepted by `NodeUp`, and the last Node whose
`ReplicaUp` reported the drop. A replacement can exit before advancing
either record. The supervisor must fence that exact attempt; an arbitrary
older Node record cannot stand in for the last registration. FM looks up
the surviving membership by partition, even while Node 1 has no app profile.

| Interrupted exchange | Required next upload |
|---|---|
| FM processed the drop but the RA did not commit deletion | Report the same historical drop under the new incarnation. |
| RA committed deletion but FM missed `DeleteReplicaReply` | Omit the deleted FT. Only the newer Node's validated empty final upload can mark the exact older replica deleted in FM. |
| FM already recorded deletion | Complete the empty upload without moving the retired replica to the new Node. |

This follows OpenSF `ra/FailoverUnit.cpp:3885–3896` (never upload a
deleted replica) and `fm/StateUpdateTask.cpp:38–47` (a newer Node must
finish replica upload before a missing older replica is marked deleted).
Neither the SQLite inspection nor `NodeUp` alone completes the deletion.

The [process case](../../crates/tools/fube-cluster/src/tests/restart.rs)
interrupts eight attempts across registration, inventory, both sides of
deletion and [split peer routes](#r5l-interrupted-secondary-peer-rebinding).
The promoted Primary commits another write after each fence. The final
rejoin preserves both surviving processes and the two-member epoch; only
explicit rebuild creates a new Secondary on the old Primary's placement.

### R5o. Loss after rejoin before rebuild

Once both peer routes are bound, the replacement is a registered Node
but not a voting replica. If it exits before `rebuild_replica`, use
ordinary `node_down` for that incarnation, not the interrupted-launch
fence. The [supervisor](../../crates/tools/fube-cluster/src/restart/ra.rs)
requires the completed upload and both peer-down receipts for **that**
Node. An older valid receipt cannot retire a route that was rebound.
No new removal or promotion is needed.

The [FM](../../crates/tools/fube-cluster/src/fm/node_lifecycle.rs) retains
the original failure for rebuild and the exact deleted drop for inventory.
As in [R5n](#r5n-interrupted-former-primary-rejoin), the deleted FT still
counts for `NodeUp` but is omitted from the next final upload. The upload
advances registration without moving the old drop. Each rejoin reserves
a fresh replica identity; unused reservations are not failed replicas
and cannot authorize reconfiguration or rebuild.

The [process case](../../crates/tools/fube-cluster/src/tests/restart.rs)
covers loss of either original role, then a kill and a graceful stop on
successive absent Nodes. The same two survivors keep their membership,
epoch and writer. Explicit rebuild copies intervening writes to the latest
Node and a subsequent write replicates to the new Secondary. This path
ends when Idle creation starts.

### R5p. Loss of a rebuilt Secondary

After explicit rebuild, the [FM](../../crates/tools/fube-cluster/src/fm.rs)
retires the placement's restart inventory only when the current Primary's
successful `DoReconfigurationReply` matches the pending admission. A Ready
Idle or a stale completion is insufficient. This follows OpenSF
`fm/FailoverUnit.cpp::CompleteReconfiguration` and `OnReplicaDown`: the
completed configuration defines membership, and losing a volatile member
drops that replica.

Unlike [R5o](#r5o-loss-after-rejoin-before-rebuild), the next `node_down`
now requires a new `reconfigure_partition` naming the rebuilt Secondary.
Removal advances the latest configuration by one without changing the
Primary or data-loss version. The SQLite FT must match the rebuilt lifetime
and its pre-removal epoch, not the previous cycle's deleted drop. Rejoin
and rebuild remain separate explicit operations.

The [process cases](../../crates/tools/fube-cluster/src/tests/restart.rs)
start with either original role lost, rebuild, then kill the new Secondary
on the same placement. They reject the first predecessor, withhold the
second final reply, check stale completions and retry admission. Both
survivors retain their Node and app processes. The next Secondary copies
the intervening write and replicates a subsequent one. Loss during an
unfinished build or admission is outside this path.

### R5q. Primary loss after rebuild

After a completed 3/2 rebuild, the new Secondary can be promoted or
provide the other surviving vote. OpenSF `fm/ReconfigurationTask.cpp::ReconfigPrimary`
checks available members of the current configuration before choosing a
candidate. The [scenario FM](../../crates/tools/fube-cluster/src/fm/node_lifecycle.rs)
requires both Ready survivors on their admitted Node sessions, with the
replica IDs, instances and partition epoch of the latest membership. A
live link for an earlier replica lifetime is insufficient.

The former Primary's launch can predate the other Node's restart. Refresh
both peer incarnations and sessions **before** ordering them by current
role for the [restart grant](RaStore.md). The failed writer can rejoin
only after promotion completes. Rejoin does not add a vote.

The [process cases](../../crates/tools/fube-cluster/src/tests/quorum.rs)
rebuild each Secondary in turn, replicate a write, then kill the Primary.
The promoted writer reads that write. Pausing the only remaining
Secondary holds the next admitted write at the prior commit point;
resuming it completes the same request. Both surviving Node and app
processes remain in place through explicit rejoin and rebuild of the
former Primary, which receives a subsequent replicated write.

### R5r. Repeated Primary loss

Once the former writer has been rebuilt as a Ready Secondary, another
Primary failure starts a new transition from that completed membership.
OpenSF `fm/FailoverUnit.cpp:1087–1105` takes the previous epoch and roles
from the current configuration before advancing the epoch. Promotion
changes a replica's role without changing its ID or instance. The
[scenario FM](../../crates/tools/fube-cluster/src/fm/node_lifecycle.rs)
therefore checks the failed Node's recorded replica lifetime, role and
partition epoch against the current catalog **before** issuing a new
reconfiguration. An earlier Secondary observation cannot authorize it.

The [3/2 process cases](../../crates/tools/fube-cluster/src/tests/quorum.rs)
continue R5q through a second writer failure. The first writer's rebuilt
replica is promoted on its new Node incarnation, not restored from disk.
Each round rejects a stale completion, preserves the data-loss version,
and requires the other survivor's vote for a new write. The failed writer's
SQLite drop must match that round's replica and epoch. Its replacement
rejoins absent and needs a separate rebuild before it can vote. These
are sequential failures, not loss of two members during one repair.

### R5s. Node loss during Idle copy

In the embedded 3/2 SQLite profile, a rejoined Node can die after Idle
Open while the Primary is still copying data. The Idle never voted.
`node_down` fences its processes and peer routes, records the exact
volatile drop and stops build retries. Both survivors keep their epoch.
OpenSF `fm/FailoverUnit.cpp::OnReplicaDown` marks removal pending and
`fm/PendingTask.cpp:123–129` targets the available Primary for a replica
outside the configuration.

The [scenario FM](../../crates/tools/fube-cluster/src/fm.rs) requires
explicit `cancel_rebuild` naming the pending operation. Cancelling the
copy stream is not proof of replicator removal. As in
`fm/FailoverUnitMessageProcessor.cpp::RemoveReplicaReplyProcessor`, the
exact pending removal needs a successful reply from the current Primary
for the matching FT and replica lifetime. A stale reply or late
`AddReplicaReply` cannot complete the operation. After a lost reply,
the retry can return the [absent-Idle echo](#r26-idempotent-idle-removal).

After completion the old build is cancelled. The failed Idle, not the
original member, is now the predecessor for another explicit rebuild.
The [restart check](../../crates/tools/fube-cluster/src/fm/node_lifecycle.rs)
matches the archived cancellation and unchanged survivor configuration.
The [grant](../../crates/libs/fube-ra/src/restart.rs) permits the same
epoch for this drop. The next Node must reconcile the undeleted SQLite
tombstone before another Idle can open.

The [process case](../../crates/tools/fube-cluster/src/tests/restart.rs)
holds a nonempty provider stream, kills the destination, loses the first
successful removal reply and then copies an intervening write on a fresh
attempt. Pre-Open failure, unknown ownership and loss during configuration
admission remain outside this path.

### R5t. Node loss before build reply acceptance

The Primary can finish copying and send `AddReplicaReply` before the
destination dies, yet FM can process `node_down` first. OpenSF
`fm/FailoverUnitMessageProcessor.cpp::AddReplicaReplyProcessor` ignores
the reply unless the replica is still up and InBuild and the
reconfiguration Primary is available. The [scenario FM](../../crates/tools/fube-cluster/src/fm.rs)
checks the current catalog for the requested Idle lifetime on both retry
and reply. A down, dropped, replaced or pending-removal Idle cannot
become Ready through a delayed success.

The [process case](../../crates/tools/fube-cluster/src/tests/restart.rs)
holds the actual successful reply, observes nonempty copy completion,
then kills the destination and delivers the reply after `node_down`.
The two-member configuration stays unchanged. [Explicit cancellation](#r5s-node-loss-during-idle-copy)
still requires the Primary's removal reply. Replaying the old build
success cannot complete cancellation or satisfy the next build. The
replacement copies an intervening write and receives a subsequent one.
This covers a reply that FM has **not** accepted, not a failure during
membership admission.

### R5u. Ready Idle loss before admission

OpenSF `fm/FailoverUnitMessageProcessor.cpp::CompleteBuildReplica`
records the replication endpoint and marks the Idle Ready. It does not
admit a voting Secondary. The [scenario FM](../../crates/tools/fube-cluster/src/fm.rs)
keeps the original build request separate from this accepted description.
Before starting membership admission it checks that the catalog still
contains that exact live Ready Idle.

If `node_down` arrives first, the failure and explicit `cancel_rebuild`
use the accepted replica and endpoint, not the InBuild request. Removal
retries retain that identity. A stale incarnation or a duplicate build
reply cannot release the pending removal. The [R5s recovery sequence](#r5s-node-loss-during-idle-copy)
then reconciles the failed Idle at the unchanged two-member epoch. Once
admission starts, the Idle cancellation path is blocked.

The [process case](../../crates/tools/fube-cluster/src/tests/restart.rs)
commits a real `AddReplicaReply`, stops before starting reconfiguration,
and kills the destination. It loses the first successful removal reply,
rejects a foreign Node instance, verifies the retry echo, fresh copy and
replication. Model checks reject stale catalog state before admission and
refuse Idle cancellation after admission has started.

### R5v. Destination loss after activation

In the embedded 3/2 profile, the destination can die after it activates
as a Secondary but before FM receives `DoReconfigurationReply`. It is
already in the proposed current configuration. `node_down` marks it
down, Dropped and pending removal without erasing its role. The rebuild
outcome remains `unknown`; [Idle cancellation](#r5u-ready-idle-loss-before-admission)
is no longer valid.

OpenSF `ra/FailoverUnit.cpp::CanProcessDoReconfiguration` resends the
completion for an already completed epoch. The [scenario FM](../../crates/tools/fube-cluster/src/fm/node_lifecycle.rs)
can retry the admission epoch with the same live Primary and surviving
Secondary, matching their pre-admission membership, the accepted Ready
Idle, its exact NodeDown and the pending configuration. [R5w](#r5w-destination-loss-during-activation)
projects the failed member down on retry. A retry does not itself prove
activation or final runtime completion.

As in `fm/FailoverUnitMessageProcessor.cpp::ReconfigurationReplyProcessor`,
the [matching reply](../../crates/tools/fube-cluster/src/fm.rs) completes
the configuration without reviving a dropped replica. It establishes the
Secondary's historical epoch for a separate explicit removal. Only that
removal clears the pending flag and permits SQLite reconciliation, rejoin
and a new explicit rebuild. Both transitions keep the same Primary and
data-loss version.

The [process cases](../../crates/tools/fube-cluster/src/tests/restart.rs)
kill the destination with the Primary's final runtime callback held or
with the successful reply lost. They reject missing survivor evidence,
wrong senders and stale lifetimes, then exercise delayed completion or
replay, explicit removal and replication after another rebuild. Without
a final reply the admission stays unresolved.

### R5w. Destination loss during activation

In the embedded 3/2 repair, the destination can commit `Activate` and
then die while the app is changing role. OpenSF
`ra/FailoverUnit.cpp::UpdateRemoteReplicaStates` updates availability on
a repeated `DoReconfiguration`. `CheckPhase4ActivateProgress` waits for
up Ready replicas and the local replicator update.

After the exact `node_down`, the [FM retry](../../crates/tools/fube-cluster/src/fm.rs)
keeps the admission epoch, roles and lifetimes, changing only the new
Idle-to-Secondary member to down/Dropped. The [Primary RA](../../crates/libs/fube-ra/src/reconfiguration.rs)
still requires the unchanged Secondary's activation. It commits the
down description before sending the final runtime update. It never adds
the failed Node to the activation acknowledgements. An old up-state
retry, late `ActivateReply` or mismatched runtime completion cannot
reverse that decision. If activation already finished, the original
final runtime operation or committed reply remains authoritative.

The final reply can now name a down Secondary. Explicit removal and a
new rebuild still follow [R5v](#r5v-destination-loss-after-activation).
Restart checks the archived admission and removal before accepting the
SQLite tombstone. Its previous epoch may still be the exact pre-admission
epoch. This historical field is not part of the fresh Idle's configuration.

The [process case](../../crates/tools/fube-cluster/src/tests/restart.rs)
holds the destination's real role callback, kills it, completes admission
with the down member and checks replication after a fresh rebuild.
[RA tests](../../crates/libs/fube-ra/tests/entity.rs) cover missing survivor
activation, stale messages and failed commits.

### R5x. Destination loss before Activate commits

The Primary can be waiting for `ActivateReply` while the destination
still has only the Idle build on disk. As in OpenSF
`ra/FailoverUnit.cpp::UpdateStateOnLFUMLoad`, the volatile replica loads
as a closed drop. `fm/ReplicaUpdateTask.cpp::ProcessDroppedReplica`
advances its Node instance without replacing the survivor configuration.

For this 3/2 case the [scenario FM](../../crates/tools/fube-cluster/src/fm.rs)
matches the accepted build and replication endpoint to the archived
Idle-to-Secondary request and the final down/Dropped reply. Explicit
removal must then complete. These are two consecutive configuration
increments with the same Primary and data-loss version:

| Epoch | Evidence |
|---|---|
| E | The failed Node's SQLite Idle and the original build. |
| E + 1 | Admission completed with this exact replica down, without its activation acknowledgement. |
| E + 2 | The two survivors completed removal; a fresh Idle can be requested at this epoch. |

The [one-use grant](RaStore.md) binds the intervening epoch. An ordinary
grant cannot bridge two increments. The historical drop is uploaded at E
and deleted before a separate explicit rebuild at E + 2.

The [process case](../../crates/tools/fube-cluster/src/tests/restart.rs)
pauses the destination before FM starts admission and kills it while the
Primary waits for activation. It rejects missing or altered build history
and checks the uploaded drop, fresh build epoch and subsequent replication.
[Store cases](../../crates/libs/fube-ra/tests/entity/storage_load/restart.rs)
reject missing, stale and foreign admission epochs.

### R5y. Destination loss during admission catch-up

OpenSF `ra/FailoverUnit.cpp` updates remote availability on a repeated
`DoReconfiguration`. In `Phase2_Catchup` it resends `UpdateConfiguration`
with `Catchup` and still waits for RAP. `IsReplicatorConfigurationUpdated`
does not accept an up description for a replica the RA knows is down.

For a volatile 3/2 repair, the [Primary RA](../../crates/libs/fube-ra/src/reconfiguration.rs)
commits the same-epoch drop of the new I/S member before refreshing the
runtime configuration. The previous and current quorums both require the
Primary and the surviving Secondary. Neither the original up-state
completion nor a membership-only refresh reply completes catch-up. A
retry must return `CATCH_UP` with the exact down configuration.

The survivor first sees the drop in `Deactivate`. It checks the original
admission identities and history and retains the down member through
`Activate`. The Primary still needs both survivor acknowledgements and
its final runtime completion. The lost Idle follows the [R5x epoch
sequence](#r5x-destination-loss-before-activate-commits), including explicit
removal and a separate rebuild.

The [process case](../../crates/tools/fube-cluster/src/tests/restart.rs)
holds the Primary's quorum wait, kills the destination and checks both
voter sets before releasing the wait. [RA tests](../../crates/libs/fube-ra/tests/entity.rs)
cover commit failure, stale completions and survivor-only messages.

### R5z. Destination loss during deactivation

OpenSF `ra/FailoverUnit.cpp::CheckPhase3DeactivateProgress` still waits
for an up member of the previous configuration. The new I/S destination
was not a voter in that configuration. Losing it cannot stand in for the
surviving Secondary's `DeactivateReply`.

After the exact 3/2 admission retry marks the destination down, the
[Primary RA](../../crates/libs/fube-ra/src/reconfiguration.rs) commits
the drop, resends `Deactivate` to the survivor and refreshes RAP without
`END_RECONFIGURATION`. That refresh cannot advance the phase. Only the
survivor's reply permits `Activate`, and only the survivor is activated.

The original `Deactivate` may have committed before the down retry.
As in OpenSF `ReconfigurationAgent.cpp::DeactivateMessageProcessor`,
the survivor can replay its acknowledgement at the same epoch without
rewriting its intermediate configuration. `Activate` installs the drop
and clears the intermediate configuration even if it arrives before the
retry. The Primary, deactivation history and all replica identities must
still match. An older up description cannot reverse the drop.

The [process case](../../crates/tools/fube-cluster/src/tests/restart.rs)
pauses the survivor, interrupts the route-fencing wait after FM records
`node_down`, and verifies that the Primary remains in `Deactivate` with
the down request. Resuming the survivor completes the fence and admission
before [explicit removal and rebuild](#r5x-destination-loss-before-activate-commits).
[RA tests](../../crates/libs/fube-ra/tests/entity.rs) check both delivery
orders, LFUM snapshots, stale replies and commit failure.

### R5aa. Destination loss before first admission delivery

FM can commit admission and lose the first `DoReconfiguration`. If the
destination then dies, the first request the Primary receives already
marks the I/S member down. Unlike [R5u](#r5u-ready-idle-loss-before-admission),
the admission epoch belongs to FM and the rebuild cannot be cancelled.

In OpenSF `ra/FailoverUnit.cpp::UpdateRemoteReplicaStates` a down I/S
can require `ReplicatorRemoveIdleReplica`: the first configuration
update may never have promoted the Idle in the replicator. For a member
of the configuration, `ReconfigurationAgent.cpp::ReplicatorRemoveIdleReplicaReplyHandler`
clears the pending cleanup without deleting the member or replying to FM.

The [Primary RA](../../crates/libs/fube-ra/src/reconfiguration.rs) checks
the volatile 3/2 request against the preceding membership and the exact
successful FM Idle build, including its endpoint. It commits the down
description before sending cleanup and catch-up. A delayed up request
is stale. Cleanup can overlap the survivor exchange. Fube withholds the
final runtime update until the [matching cleanup](../../crates/libs/fube-ra/src/peer.rs)
succeeds. The down member stays in the final reply and still requires
[explicit removal before rejoin](#r5x-destination-loss-before-activate-commits).

The [process case](../../crates/tools/fube-cluster/src/tests/restart.rs)
withholds the first send, kills the destination and delivers the down
retry before the original request. It checks rejoin at the historical
Idle epoch and replication after a fresh rebuild. [RA tests](../../crates/libs/fube-ra/tests/entity.rs)
cover changed ownership, failed commits, late cleanup, retries and LFUM.

### R5ab. Destination loss before catch-up installation

The Primary can commit the original up admission while RAP is still
installing its first catch-up configuration. OpenSF
`ra/FailoverUnit.cpp::UpdateRemoteReplicaStates` marks a down I/S for
replicator removal throughout Phase 2: sending the configuration does
not prove that the replicator adopted the Idle.

On the down retry the [Primary RA](../../crates/libs/fube-ra/src/reconfiguration.rs)
matches the Ready build at the stable **previous** epoch, not at the
new admission epoch. It commits the drop and requests both [Idle
cleanup](#r5aa-destination-loss-before-first-admission-delivery) and
[catch-up with the survivors](#r5y-destination-loss-during-admission-catch-up).
Either request can need a retry while the original callback runs.
Cleanup success alone cannot start deactivation.

The [process cases](../../crates/tools/fube-cluster/src/tests/restart.rs)
hold the first configuration callback until the down retry commits.
If installation fails, [RAP](../../crates/libs/fube-runtime/src/remote_replicas.rs)
invokes `remove_replica` for that exact Idle. If installation succeeds
late, RAP acknowledges the already adopted session without an Idle
removal callback. The old up-state completion cannot advance either
case. Both require the down configuration, explicit membership removal
and a new rebuild. [RA tests](../../crates/libs/fube-ra/tests/entity.rs)
check that a stale cleanup reply is ignored and a successful one stops
only the cleanup retry.

### R5ac. Idle cleanup after survivor activation

OpenSF `ra/FailoverUnit.cpp::CheckPhase4ActivateProgress` distinguishes
activation of all up Ready replicas from completion of the reconfiguration.
`ReplicatorRemovePending` can still be set. The Primary must not report
success to FM just because the surviving Secondary has activated.

The [process case](../../crates/tools/fube-cluster/src/tests/restart.rs)
delivers the [down retry first](#r5aa-destination-loss-before-first-admission-delivery)
and holds two callbacks in the [Primary app](../../crates/samples/hosting-local-app/src/main.rs):

1. While `remove_replica` is held for the failed Idle, the survivor
   reaches `Complete` and the Primary reaches `End` for the same down
   configuration. Fube has not issued the final runtime update yet.
2. Releasing cleanup allows `update_current_replica_set_configuration`
   to start. While it is held, FM still has no final reply, the rebuild
   remains `unknown` and the failed member is pending removal.

Only after the final callback succeeds can FM accept the down admission
and proceed to explicit membership removal. The [RA test](../../crates/libs/fube-ra/tests/entity.rs)
also checks the committed LFUM and rejects a cleanup reply with a changed
endpoint. Both the FM retry and the RA timer resend only the outstanding
cleanup, not the completed activation.

### R5ad. Failed Idle cleanup after survivor activation

OpenSF `ra/ReconfigurationAgent.cpp::ReplicatorRemoveIdleReplicaReplyHandler`
returns on failure without clearing `ReplicatorRemovePending`. In Phase 4,
`ra/FailoverUnit.cpp::ProcessReplicaMessageResend` retries the outstanding
replica operation. The successful survivor activation is not repeated.

The [process case](../../crates/tools/fube-cluster/src/tests/restart.rs)
fails `remove_replica` at the [R5ac barrier](#r5ac-idle-cleanup-after-survivor-activation)
and waits until the Primary RA records the error against the exact dropped
I/S replica. The [Node observation](../../crates/tools/fube-cluster/src/node.rs)
reports `removal` per remote Idle, including the replica, result and
error detail. `fm_owned: false` distinguishes this local cleanup from an
FM `RemoveReplica` request.

The same down admission retries cleanup for that replica. While the
second callback is held, the survivor remains `Complete`, the Primary
remains in `End`, and neither restart nor membership removal is allowed.
Cleanup success permits the final runtime update, not the FM reply.
The [RA test](../../crates/libs/fube-ra/tests/entity.rs) checks that a
late failure cannot reopen successful cleanup: only the final update
is retried. Explicit removal, SQLite rejoin and a fresh rebuild still
follow the [original epoch sequence](#r5x-destination-loss-before-activate-commits).

### R5ae. Failed final update after Idle cleanup

OpenSF `ra/ReconfigurationAgent.cpp::UpdateConfigurationReplyHandler`
completes the local Phase 4 update only on a successful
`EndReconfiguration` reply. `ra/FailoverUnit.cpp::SendEndReconfigurationMessage`
resends it while the local reply is pending. A failed final update does
not invalidate earlier cleanup or activation.

The [process case](../../crates/tools/fube-cluster/src/tests/restart.rs)
fails `update_current_replica_set_configuration` after the exact Idle
removal succeeds. The Primary stays in `End` with the error, the
surviving Secondary stays `Complete`, and FM has no final reply. The
retry uses the same write quorum of two and the same sole remote voter.
It does not call `remove_replica` again. Restart and membership removal
remain blocked until FM accepts the successful down admission.

The [RA test](../../crates/libs/fube-ra/tests/entity.rs) checks that
both the FM retry and the RA timer issue only the original final runtime
update. A stale up-state completion cannot clear the error. The successful
retry must commit before `DoReconfigurationReply` is sent, and a late
failure cannot reopen the completed admission.

### R5af. Lost final down-admission reply

OpenSF `ra/FailoverUnit.cpp::CanProcessDoReconfiguration` resends
`DoReconfigurationReply` for a completed epoch instead of starting
another reconfiguration. The [Primary RA](../../crates/libs/fube-ra/src/reconfiguration.rs)
replays the committed result when FM retries the exact down admission.
It does not repeat Idle cleanup, survivor activation or the final runtime
update. A delayed request that still describes the failed member as up
cannot reverse the committed drop.

The [process cases](../../crates/tools/fube-cluster/src/tests/restart.rs)
discard the reply before FM processes it. With the Primary app and
surviving Secondary Node paused, the Primary returns a byte-identical
reply body. This holds both when the member was committed down after
[Idle cleanup](#r5ac-idle-cleanup-after-survivor-activation) and when
[activation finished before the loss](#r5v-destination-loss-after-activation).
In either case, FM keeps the failed Node down. Explicit removal is blocked
until FM accepts the replay, and rejoin still requires completed removal.

The [RA test](../../crates/libs/fube-ra/tests/entity.rs) checks that
the local retry timer is idle after completion and the FM retry emits
only the original reply, with no store operation or state change.

### R5ag. Lost explicit removal reply

After [down admission](#r5af-lost-final-down-admission-reply), explicit
removal has its own epoch and `DoReconfigurationReply`. FM can already
show two current members while it is waiting for that reply. Neither
that proposed membership nor `Complete` on the Primary authorizes rejoin.
The [restart check](../../crates/tools/fube-cluster/src/fm/node_lifecycle.rs)
requires FM's accepted removal reply and a cleared `pending_remove`.

The [scenario FM](../../crates/tools/fube-cluster/src/fm.rs) retries the
same removal request. A same-Primary NodeDown reply must preserve the
Primary's service endpoint. A promotion can still publish a new endpoint.
As in OpenSF `ra/FailoverUnit.cpp::CanProcessDoReconfiguration`, the
Primary replays the committed result without rerunning the reconfiguration.

The [process case](../../crates/tools/fube-cluster/src/tests/restart.rs)
withholds the removal reply and rejects the preceding admission reply,
a reply from the Secondary and a changed survivor instance. With the
Primary app and surviving Secondary Node paused, the replay has the
original reply body. SQLite restart preparation still fails while that
replay is in flight. Only after FM accepts it can the historical Idle
drop be reconciled and a fresh rebuild requested.

### R5ah. Survivor loss during explicit removal

An [explicit removal replay](#r5ag-lost-explicit-removal-reply) can be
correct for the Primary's committed epoch but stale for FM. OpenSF
`fm/FailoverUnitMessageProcessor.cpp::ReconfigurationReplyProcessor`
checks replica instances and dropped state before updating availability.
The scenario FM requires the original survivors throughout a same-Primary
NodeDown removal. The restart exception for a Secondary during a planned
Primary handoff does not apply.

Before retrying the request or accepting its reply, the [survivor check](../../crates/tools/fube-cluster/src/fm/node_lifecycle.rs)
matches the pending configuration against the catalog and each live
placement, including Node instance, replica lifetime, role, endpoints
and epoch. A survivor's drop report invalidates the operation even if
its Node session is still connected. The delayed reply cannot restore
the dropped survivor or clear the original member's `pending_remove`.

The [process case](../../crates/tools/fube-cluster/src/tests/restart.rs)
holds a valid replay, kills the surviving Secondary app and waits for
its Node to report the drop before delivering the replay. The removal
stays `unknown` and SQLite rejoin remains blocked. Model cases cover
NodeDown, app loss and changed identities for either survivor.

### R5ai. Survivor loss before restart handoff

The [R5j supervisor checks](#r5j-configured-secondary-inventory) now
include both surviving application processes. An app can exit while its
Node stays connected and FM still reports `Running`. The SQLite reservation
records the failed Node's history, not evidence that the survivors are live.

The [supervisor](../../crates/tools/fube-cluster/src/restart/ra.rs)
matches each survivor's admitted profile to its Node metadata and uses
the [same live process check](../../crates/tools/fube-cluster/src/profile.rs)
as recovered Hosting. The app must be a live direct child of that Node,
lead its own process group and execute from the recorded runtime root.
The supervisor checks before and after loading, before transfer admission
and again after the grant write and store close, before installing the
replacement incarnation.

The [process cases](../../crates/tools/fube-cluster/src/tests/restart.rs)
withhold FM processing of the drop. They reject a different live app
and exercise both sides of the [transfer boundary](#r5e-interrupted-stateless-handoff):

- A Secondary app exits before transfer. Repeated preparation and launch
  are refused. The exact unpublished reservation can still be abandoned.
- The Primary app exits while an admitted transfer is suspended. Resuming
  returns `unknown` without installing or launching the replacement.
  Replaying the command returns the same outcome; abandonment is blocked.

### R5aj. Survivor loss before recovered Hosting release

The replacement can finish `NodeUp`, upload its historical drop and
commit deletion while FM still reports a failed survivor as `Running`.
As in OpenSF `Hosting2/ApplicationHostManager.cpp::OnApplicationHostUnregistered`,
the lifetime of a registered app is distinct from its Node session.
Completing inventory does not prove both survivor apps are still live.

For a configured SQLite rejoin the [supervisor](../../crates/tools/fube-cluster/src/restart/ra.rs)
checks the reconciled drop, bound survivor membership, Node sessions,
replica lifetimes and live app ownership at two points:

- Before `PrepareRecoveredHosting`, a failed check prevents creation of
  the replacement Hosting activation.
- After the exact `app-request.json` arrives, a failed check prevents
  `LaunchRecoveredApp`. Hosting may exist, but no app has started.

Both checks precede the [manager's](../../crates/tools/fube-cluster/src/manager.rs)
transition from `Withheld` to `Issued`. On failure the supervisor sends
`Stop` on the replacement's original control pipe. The command remains
`unknown`. Only observed exit and cleanup allow explicit
[re-fencing](#r5f-re-fencing-a-failed-replacement-child).

The [process cases](../../crates/tools/fube-cluster/src/tests/restart.rs)
hold each permission while a survivor app exits, before FM processes
its drop. They verify the original listener and cleanup receipt, no
replacement app or profile, and no further restart with a missing survivor.

### R5ak. Survivor loss before recovered profile publication

After `LaunchRecoveredApp`, the replacement can register its runtime
while a survivor app exits. OpenSF `Hosting2/FabricRuntimeManager.cpp::OnApplicationHostUnregistered`
removes registrations for the lost host. A new registration on another
Node says nothing about the survivor's runtime.

The [supervisor](../../crates/tools/fube-cluster/src/manager.rs) validates
`recovered-host.json` against the original listener and observes the live
replacement app. It retains that owner **before** checking both survivors
again. If either check fails, it sends `Stop` instead of
`PublishRecoveredProfile`. Launch permission stays `Issued`, but FM has
no admitted profile and cannot start a rebuild. The retained owner is
needed to [fence both process groups](#r5g-loss-after-hosting-release);
the report alone is insufficient.

The [process case](../../crates/tools/fube-cluster/src/tests/restart.rs)
waits for the replacement's registration report, then kills the Primary
app before the supervisor reads it. It checks that no profile is published,
the cleanup receipt identifies the observed app and the original command
still returns `unknown` after explicit re-fencing.

### R5al. Survivor loss before recovered profile admission

The replacement Node writes `profile.json` before FM admits the profile.
OpenSF `Hosting2/ServiceTypeStateManager.cpp::OnApplicationHostClosed`
unregisters service types and raises a separate host-closed event for RA.
The replacement's profile cannot prove that both survivors are still live
while a host loss is awaiting processing.

For a configured SQLite rejoin the [manager](../../crates/tools/fube-cluster/src/manager.rs)
matches the published metadata to the retained host and verifies the live
replacement app. It checks both survivors again immediately before
`admit_profile`. Failure stops the replacement without changing the
listener metadata or either peer route. The slot stays at `Metadata`
with the observed host retained for [re-fencing](#r5g-loss-after-hosting-release).

The [process case](../../crates/tools/fube-cluster/src/tests/restart.rs)
kills the surviving Secondary app after FM reads the published profile.
It verifies that neither survivor receives a peer update, rebuild is
refused and replay still returns `unknown` after re-fencing.

### R5am. Survivor loss before peer updates

Profile admission identifies the replacement app, not a replica. As in
[R5k](#r5k-configured-secondary-rejoin-and-rebuild), creating an Idle
still requires a separate request from the surviving Primary. Before
writing each `PeerUpdate`, the [supervisor](../../crates/tools/fube-cluster/src/restart.rs)
checks the reconciled drop, membership and both original Node and app
owners, including the survivor that will not receive this update.

Failure stops the replacement before recording a pending update or
sending the command. The admitted profile remains the cleanup identity.
No earlier route change is rolled back. Unlike a failure before profile
admission, [interrupted binding](#r5l-interrupted-secondary-peer-rebinding)
requires both live survivors to re-fence the replacement. Stopping both
replacement process groups does not satisfy that requirement.

The [process cases](../../crates/tools/fube-cluster/src/tests/restart.rs)
kill the Secondary app before the first update and the already connected
Primary app before the second. They verify the original routes or the
single confirmed connection respectively. Neither case permits ordinary
`node_down`, re-fencing, another launch or rebuild. Replay returns the
same `unknown` result even after FM observes the loss.

### R5an. Survivor loss before peer receipt acceptance

The [survivor Node](../../crates/tools/fube-cluster/src/node/peers.rs)
installs its listener before writing the `PeerUpdate` receipt. The
receipt identifies the Node session and route change, not a live app.
As in [R5ak](#r5ak-survivor-loss-before-recovered-profile-publication),
runtime registration can be lost independently of Node connectivity.

After validating the receipt, the [supervisor](../../crates/tools/fube-cluster/src/restart.rs)
rechecks both survivors before changing its route, clearing `pending_peer`
or sending `DialPeer`. Failure stops the replacement. The supervisor
retains the previous route and the pending recipient together: the old
route alone cannot describe what the survivor installed. No update is
resent and any earlier confirmed connection remains recorded.

The [process cases](../../crates/tools/fube-cluster/src/tests/restart.rs)
kill the Primary app while its own receipt awaits acceptance and, in a
separate run, while the Secondary's receipt awaits acceptance. They
verify the exact pending receipt, no connection to that listener and
no further route changes after FM processes the loss. Replay remains
`unknown`; re-fencing and rebuild stay blocked.

### R5ao. Survivor loss during peer connection confirmation

By the time the [replacement Node](../../crates/tools/fube-cluster/src/node.rs)
receives `DialPeer`, the supervisor has accepted the survivor's route
update and cleared `pending_peer`. The Node writes `peer-connected`
after connecting to the listener. That connection can succeed even if
a survivor app has exited and FM still reports `Running`.

The [supervisor](../../crates/tools/fube-cluster/src/restart.rs) checks
both survivor apps while waiting for the connection receipt and again
after matching its deployment, session, Node PID, peer and address.
Failure stops the replacement without undoing installed routes. Peer
binding remains incomplete, so neither another peer update nor a rebuild
can proceed.

The [process cases](../../crates/tools/fube-cluster/src/tests/restart.rs)
kill the surviving Secondary app with the first receipt withheld or the
second receipt ready. In the first case the second route stays unchanged;
delivering the original receipt late does not change the `unknown` result.
In the second, both routes are installed but the rejoin does not complete.
Neither case permits [re-fencing](#r5l-interrupted-secondary-peer-rebinding)
without both survivors.

### R5ap. Survivor loss before explicit rebuild

Rejoin and rebuild are separate operations. As in
[R5k](#r5k-configured-secondary-rejoin-and-rebuild), a closed FT needs
an explicit request to create an Idle. A completed rejoin does not prove
that both survivor apps are still live when that request arrives.

For a new configured SQLite rebuild, the [manager](../../crates/tools/fube-cluster/src/manager.rs)
checks the predecessor, reconciled drop and completed peer binding on
the proposed FM update. Before committing that update or sending
`AddReplica`, the [supervisor](../../crates/tools/fube-cluster/src/restart/ra.rs)
checks both survivor Node sessions, replica identities and live apps
against the replacement's peer bindings. A failed check discards the
proposal, including its operation ID. It does not stop the rejoined Node
or change its completed restart result. A duplicate of an admitted build
returns its retained outcome without authorizing another build.

The [process cases](../../crates/tools/fube-cluster/src/tests/restart.rs)
kill either survivor app before FM processes the drop. Both the typed
command and `rebuild_replica` refuse the build. The deleted replica
description remains intact, no repair starts and the replacement app
stays live without a replica. Healthy rejoin cases also check that the
manager alone can replay an admitted rebuild but cannot start one.

### R5aq. Survivor loss during Idle copy

An admitted rebuild owns an `InBuild` Idle, not a third vote. OpenSF
`fm/FailoverUnitMessageProcessor.cpp::AddReplicaReplyProcessor` requires
an up, in-build replica and an available reconfiguration Primary. Fube's
configured SQLite scenario also requires the other original survivor:
the two members that authorized the rebuild are still the voting set.

During progress and operation waits, the [supervisor](../../crates/tools/fube-cluster/src/lib.rs)
checks both bound survivor apps while the [current Idle](../../crates/tools/fube-cluster/src/fm/node_lifecycle.rs)
awaits its build reply. Losing either owner makes the rebuild `unknown`
before FM needs to receive a drop report. This stops retries and blocks
late build replies and membership admission. It neither declares a Node
down nor permits [destination-loss cancellation](#r5s-node-loss-during-idle-copy).
The original rejoin remains complete.

The [process cases](../../crates/tools/fube-cluster/src/tests/restart.rs)
hold the Primary's copy stream, pause one survivor Node and kill its app.
FM still reports that survivor as `Running` when the rebuild becomes
`unknown`. With the Secondary paused, releasing copy produces a real
successful `AddReplicaReply`. Even before the drop report, FM leaves
the Idle in build and the configuration epoch unchanged.

### R5ar. Survivor loss before build reply acceptance

The Primary can finish copy and send a successful `AddReplicaReply`
before either survivor app exits. The [R5aq ownership scan](#r5aq-survivor-loss-during-idle-copy)
can precede that exit too. OpenSF `fm/FailoverUnitMessageProcessor.cpp::AddReplicaReplyProcessor`
checks Primary availability when processing the reply, not just when
issuing the build.

For a configured SQLite Idle still in build, the [manager](../../crates/tools/fube-cluster/src/manager.rs)
checks both [bound survivor sessions and live apps](../../crates/tools/fube-cluster/src/restart/ra.rs)
on the proposed message update. If either check fails, the rebuild
becomes `unknown` without recording the Ready reply or its replication
endpoint. Neither the local observation nor the canonical replica
advances past `InBuild`. The manager does not declare a Node down.

The [process cases](../../crates/tools/fube-cluster/src/tests/restart.rs)
hold a successful reply for the exact Idle, pause the Primary or Secondary
Node and kill its app. They deliver the reply before another supervisor
scan or drop report. Retries and membership admission stay blocked, and
the later drop does not change the retained rebuild outcome.

### R5as. Survivor loss after Ready Idle acceptance

OpenSF `fm/ReconfigurationTask.cpp::ReconfigSecondary` starts a
reconfiguration to move an available Idle into the current configuration.
Accepting `AddReplicaReply` alone does not give the Idle a vote.

Before proposing that change for a configured SQLite rebuild, the
[manager](../../crates/tools/fube-cluster/src/manager.rs) checks both
original survivor sessions and live apps again. If either owner is lost,
the rebuild becomes `unknown`. Unlike [R5ar](#r5ar-survivor-loss-before-build-reply-acceptance),
FM retains the accepted Ready reply and its replication endpoint. It
does not advance the epoch, change the voting set or send
`DoReconfiguration`.

The [process cases](../../crates/tools/fube-cluster/src/tests/restart.rs)
accept a real Ready reply, pause the Primary or Secondary Node and kill
its app. FM attempts admission before another supervisor scan or drop
report. The Idle stays Ready in both the placement and catalog, and the
later drop does not change the accepted reply or rebuild outcome.

### R5at. Survivor loss before admission send

OpenSF `fm/PendingTask.cpp:131–136` checks for an active reconfiguration
Primary before generating `DoReconfiguration`. In the embedded SQLite
scenario, FM prepares the action before committing the admission epoch.
Either survivor app can exit while the action waits for that commit.

The [queued action](../../crates/tools/fube-cluster/src/manager/commit.rs)
retains both [original links and app owners](../../crates/tools/fube-cluster/src/restart/ra.rs).
It rechecks them after commit, immediately before starting the send.
Failure retires the unsent action and marks the admission and rebuild
`unknown`. Unlike [R5as](#r5as-survivor-loss-after-ready-idle-acceptance),
the new epoch and proposed membership are already committed. FM preserves
them and the last observed Ready Idle, without claiming a completed
role change or treating the Primary's Node link as failed.

The [process cases](../../crates/tools/fube-cluster/src/tests/restart.rs)
interrupt the queue between commit and send, pause either survivor Node
and kill its app. Resuming the queue blocks retries and a matching late
completion before the drop report arrives. The original rejoin stays
complete. A send already started is outside this check.

### R5au. Survivor loss during admission catch-up

OpenSF `ra/FailoverUnit.cpp::CatchupCompleted` advances from Phase 2
catch-up to Phase 3 deactivation. Completing catch-up is not an FM
membership acknowledgement. Once the Primary receives `DoReconfiguration`,
the [R5at send check](#r5at-survivor-loss-before-admission-send) can no
longer withhold that request.

While a configured SQLite admission awaits its reply, the
[supervisor](../../crates/tools/fube-cluster/src/lib.rs) continues to
check both bound survivor apps during progress and operation waits.
Loss of either owner makes admission and rebuild `unknown`, blocking
retries and late completion. FM preserves the committed configuration
and last observed Ready Idle. It does not cancel the Primary's runtime
work or [mark the destination down](#r5y-destination-loss-during-admission-catch-up).

The [process cases](../../crates/tools/fube-cluster/src/tests/restart.rs)
hold the Primary's quorum wait and match its `Catchup` request to the
committed configuration. They pause either survivor Node and kill its
app before FM sees the drop. When the Secondary app exits, releasing
the Primary's wait cannot restore the rebuild's authority.

### R5av. Survivor loss during admission deactivation

OpenSF `ra/FailoverUnit.cpp::CheckPhase3DeactivateProgress` waits for
up members of the previous configuration. In this 3/2 admission the
[Primary RA](../../crates/libs/fube-ra/src/reconfiguration.rs) needs
the original Secondary's `DeactivateReply`. The Ready Idle was not a
previous voter and cannot supply that acknowledgement.

The [process cases](../../crates/tools/fube-cluster/src/tests/restart.rs)
pause the Secondary Node before delivery, then match the Primary's
`Deactivate` request to FM's committed configuration. They kill either
survivor app while withholding its Node's drop report. The
[R5au ownership check](#r5au-survivor-loss-during-admission-catch-up)
marks admission and rebuild `unknown` while the Primary still waits
and the exact destination replica remains open as an Idle.

After Primary app loss, the Secondary can still commit `Deactivated`
for that request. This does not establish membership completion. FM
retains the committed epoch and Ready Idle observation, rejects retries
and late success, and does not declare the destination down.

### R5aw. Survivor loss during admission activation

OpenSF `ra/FailoverUnit.cpp::CheckPhase4ActivateProgress` waits for
up Ready members of the current configuration. The [Primary RA](../../crates/libs/fube-ra/src/reconfiguration.rs)
needs both `ActivateReply` messages. The original Secondary can already
have acknowledged activation when its app exits.

The [process cases](../../crates/tools/fube-cluster/src/tests/restart.rs)
hold the destination twice: before it processes `Activate` (still an
open Idle), and after it commits the request but while its app changes
role. At each boundary they kill either survivor app before its Node
can report the loss. The destination can finish activation after the
supervisor fences the admission. Its local `Complete` does not change
FM's last observation of the Ready Idle.

### R5ax. Survivor loss during the final runtime update

Even after both peers acknowledge activation, OpenSF
`CheckPhase4ActivateProgress` distinguishes the local replicator update
from remote progress. The [process cases](../../crates/tools/fube-cluster/src/tests/restart.rs)
hold the Primary's final configuration callback at `End`, with both
peers at `Complete` for that exact request. Losing either survivor app
still makes the admission and rebuild `unknown`. After Secondary app
loss the Primary can finish the update and send a successful
`DoReconfigurationReply`. FM rejects that late success.

### R5ay. Survivor loss before admission reply acceptance

OpenSF `FinishPhase4Activate` completes the local reconfiguration before
sending `DoReconfigurationReply`. A successful reply can therefore be
in transit when an app exits. The [embedded FM](../../crates/tools/fube-cluster/src/manager.rs)
rechecks both bound survivor apps when processing the reply for a
pending SQLite admission. A previous supervisor scan and two connected
Nodes do not establish current ownership.

The [process cases](../../crates/tools/fube-cluster/src/tests/restart.rs)
hold the exact successful reply, kill either app, and deliver the reply
before another supervisor scan or drop report. FM retains the committed
epoch, the Ready Idle and the restart inventory. It neither records a
final reply nor retries the unknown operation. A successfully accepted
admission instead retires the inventory; a subsequent loss follows the
[post-rebuild path](#r5q-primary-loss-after-rebuild).

This completes **R5 for the embedded FM and supported volatile SQLite
restart profiles**. It does not qualify persisted service reopen, warm
host adoption, separate FM recovery or the full P5 crash and storage
fault matrix.

## 9. Port sequence and evidence gates

These define delivery gates. P1's implementation/evidence is described in the
[store profile](RaStore.md). The [minimal P2 foundation](RaProtocolFoundation.md)
demonstrates selected commit/failure/unknown/cancellation invariants; full P2
and P3–P5 remain incomplete, not completed cluster test results.
They refine the [cluster milestones](PureRustCluster.md#12-delivery-milestones-and-acceptance-evidence).

| Stage | Deliverable and required evidence |
|---|---|
| P1: store seam | Memory and SQLite backends share insert/conflict/update/delete/not-found, snapshot, capacity, concurrency, close and failure tests. Reopen verifies durable content; migration/foreign-store failures are explicit. |
| P2: entity infrastructure | Minimal selected-pair slice implemented: staged state, durable/memory-only transitions, postcommit actions, definite failure/unknown fences and cancellation barriers. Broader lifecycle, multi-entity dependencies and recovery remain staged. |
| P3: stateless RA | Complete protocol catalog and first-pair source-stream codec oracle now exist. Broader codecs/native traces and all stateless handlers with Hosting, registration, Open/Close/Abort, fault/report and endpoints remain required. Drive the real Rust runtime through M1, including finite leases and independently observed process cleanup. |
| P4: stateful control | Port the native FM–RA and RA–RA message choreography alongside action-specific configuration, build/remove, progress/epoch, catch-up/cancel and endpoint/revocation rules for M2/M3. Require codec/trace conformance, real nonzero data/copy ACKs, separate previous/current quorum evidence and safe primary-transfer barriers. |
| P5: durable RA restart | Integrate the recovery protocol with M4: process exit, commit/effect crash windows, replayed commands, fresh incarnation, FM reconciliation and actual volatile rebuild. No saved Primary resurrection or warm adoption. |
| Protocol completion: cross-cutting | Qualify every RA-owned path, including those gated out of initial profiles. Account for legacy and non-RA entries without implementing the other endpoint. P3–P5 alone do not establish protocol parity. |

Durable storage can be exercised early without enabling restart recovery.
Until P5 is qualified, keep the cluster's existing fresh-RA/fenced-cleanup
behavior; do not advertise recovered serving or alter its initial profile.

Port relevant native tests with their state-machine preconditions and expected
effects, not only their names. Native [store tests][native-store-tests] already
share a test body across implementations; use that pattern. Retain a traceable
mapping from native scenario to Rust test or explicit unsupported capability.
Do not equate passing store tests with complete RA parity.

Minimum fault coverage includes crashes before durable commit, after commit
before effect, after effect before completion, and after completion before FM
receives it; duplicate/late control; tombstone pressure; disk-full/read-only/
corrupt database; long reader/checkpoint contention; blocked writer while
local lease polling and callback deadlines continue; and interrupted teardown.
After a crash, inspect committed rows and independently probe app state and
owned process absence. Database contents or FM events alone cannot pass.

Use [the existing test/CI tiers](PureRustCluster.md#13-testing-and-compiler-free-ci):
model/store tests, native-free multi-process acceptance and independent native
interoperability. Acceptance consumes verified prebuilt executables; it must
not build Rust or install/start native SF. Any bundled or dynamic SQLite
runtime dependency must be declared in producer artifacts and the consumer
profile. Power-loss/filesystem guarantees require separate qualification beyond
ordinary process termination.

### RA port roadmap

Prioritize missing RA decisions over additional launcher scenarios. The
following order is independent of the historical cluster stages below.
P1–P5 still govern qualification. The source comparison used OpenSF
`da1d4462b71355cb8efc2df2f2f02e80dc24c020` under
`src/prod/src/Reliability/Failover/ra/`; it does not change the
[pinned conformance baseline](#2-native-implementation-baseline).

| Order | RA work and current gap | Required behavior and evidence |
|---|---|---|
| R1. [Startup and reporting](#r1-startup-and-replica-reporting) | Shared RA and configured startup transport support empty and closed volatile inventory. The model adds persisted StandBy and InDrop singletons, activation, registration, reopen and close retries. Launchers still bootstrap fresh-empty. | Extend to persisted Hosting/RAP execution and live Node admission. Separate node readiness, upload completion and serving authority. |
| R2. [RAP faults](#r2-rap-faults) | One-way `RAReportFault` reaches the live RA from the owned application session. Stateless and volatile Primary callbacks exercise Drop and Abort. | [R8b](#r8b-live-persisted-restart) exercises Restart for the local persisted singleton, not client-initiated restart or host replacement. |
| R3. Replica lifecycle | [R3a](#r3a-missing-and-closed-getlsn) handles missing and closed `GetLSN` targets. [R3b](#r3b-closed-deactivate-and-replacement) and [R3c](#r3c-closed-activate-and-createreplica-retries) cover closed peer configuration and volatile Idle replacement races. [R3d](#r3d-primary-changes-during-creation-and-activation) covers volatile Idle Drop and pending I/S redirection. | Qualify persisted rebuild and broader in-flight membership changes separately. |
| R4. Reconfiguration | Live swaps, failover, [R4a phase-0 abort](#r4a-phase-0-demotion-abort), [R4b phase-1 data-loss reporting](#r4b-phase-1-data-loss-reporting), [R4c volatile Secondary restart](#r4c-volatile-secondary-restart-during-failover), [R4d multi-survivor recovery](#r4d-multiple-survivors-after-declared-loss), [R4e same-epoch loss updates](#r4e-secondary-loss-during-promotion), [R4f higher-epoch Primary returns](#r4f-higher-epoch-primary-returns), [R4g candidate loss](#r4g-candidate-loss-during-active-promotion) and [R4h later Dropped instances](#r4h-later-dropped-instances-during-promotion). | Live replacement builds, persisted restart and deployed multi-survivor recovery remain separate. |
| R5. [Durable restart](#8-restart-protocol-and-safety-boundary) | [R5a](#r5a-local-store-load-and-fixups) loads committed entities. [R5b](#r5b-bound-restart-and-node-incarnation) reserves the incarnation. [R5c](#r5c-supervisor-fenced-startup-preparation) fences the old owners. [R5d](#r5d-reserved-stateless-rejoin) reconciles embedded stateless inventory. [R5e](#r5e-interrupted-stateless-handoff) retains ownership across cancelled waits. [R5f](#r5f-re-fencing-a-failed-replacement-child) re-fences failed pre-Hosting children. [R5g](#r5g-loss-after-hosting-release) covers a live-observed registered app. [R5h](#r5h-loss-before-live-app-observation) distinguishes withheld from issued launch permission. [R5i](#r5i-volatile-singleton-inventory) reconciles a lost volatile singleton. [R5j](#r5j-configured-secondary-inventory) qualifies 3/2 Secondary preparation. [R5k](#r5k-configured-secondary-rejoin-and-rebuild) rejoins and explicitly rebuilds it. [R5l](#r5l-interrupted-secondary-peer-rebinding) re-fences interrupted peer updates. [R5m](#r5m-configured-primary-loss) rebuilds a failed Primary as a Secondary after promotion. [R5n](#r5n-interrupted-former-primary-rejoin) preserves promotion across interrupted uploads and peer binding. [R5o](#r5o-loss-after-rejoin-before-rebuild) handles repeated loss before rebuild. [R5p](#r5p-loss-of-a-rebuilt-secondary) handles a second loss after admission. [R5q](#r5q-primary-loss-after-rebuild) qualifies a rebuilt Secondary as candidate or voter after Primary loss. [R5r](#r5r-repeated-primary-loss) repeats promotion after restoration. | Separate FM and persisted RAP reopen remain separate. Never restore saved access or adopt an old host. |
| R5. Interrupted rebuild | [R5s](#r5s-node-loss-during-idle-copy) retires a failed copy before retry. [R5t](#r5t-node-loss-before-build-reply-acceptance) fences late build success. [R5u](#r5u-ready-idle-loss-before-admission) retires a Ready Idle before admission. [R5v](#r5v-destination-loss-after-activation) reconciles a delayed or lost final reply after activation. [R5w](#r5w-destination-loss-during-activation) handles loss during the Secondary role callback. [R5x](#r5x-destination-loss-before-activate-commits) reconciles the earlier Idle epoch. [R5y](#r5y-destination-loss-during-admission-catch-up) refreshes both quorums during catch-up. [R5z](#r5z-destination-loss-during-deactivation) preserves the survivor's deactivation barrier. [R5aa](#r5aa-destination-loss-before-first-admission-delivery) retires an Idle when the down retry arrives first. [R5ab](#r5ab-destination-loss-before-catch-up-installation) covers failed and late catch-up installation. [R5ac](#r5ac-idle-cleanup-after-survivor-activation) separates delayed cleanup from final runtime completion. [R5ad](#r5ad-failed-idle-cleanup-after-survivor-activation) retries failed cleanup without replaying activation. [R5ae](#r5ae-failed-final-update-after-idle-cleanup) retries only the failed final update. [R5af](#r5af-lost-final-down-admission-reply) replays a committed down admission. [R5ag](#r5ag-lost-explicit-removal-reply) gates rejoin on FM acceptance of the removal replay. | Require explicit removal before rejoining a failed member. |
| R5. Survivor loss during rejoin | [R5ah](#r5ah-survivor-loss-during-explicit-removal) rejects removal after survivor loss or replacement. [R5ai](#r5ai-survivor-loss-before-restart-handoff) checks live survivor apps before handoff. [R5aj](#r5aj-survivor-loss-before-recovered-hosting-release) rechecks survivors before Hosting preparation and app launch. [R5ak](#r5ak-survivor-loss-before-recovered-profile-publication) withholds profile publication after app launch. [R5al](#r5al-survivor-loss-before-recovered-profile-admission) blocks admission of an already published profile. [R5am](#r5am-survivor-loss-before-peer-updates) checks both survivors before each peer update. [R5an](#r5an-survivor-loss-before-peer-receipt-acceptance) keeps sent updates pending on survivor loss. [R5ao](#r5ao-survivor-loss-during-peer-connection-confirmation) blocks connection confirmation after survivor loss. | Both survivors must remain live through peer binding. |
| R5. Survivor loss during rebuild | [R5ap](#r5ap-survivor-loss-before-explicit-rebuild) rejects a new rebuild without undoing rejoin. [R5aq](#r5aq-survivor-loss-during-idle-copy) stops build retries and rejects late copy success. [R5ar](#r5ar-survivor-loss-before-build-reply-acceptance) rechecks both apps before accepting the Ready Idle. [R5as](#r5as-survivor-loss-after-ready-idle-acceptance) preserves the Ready Idle without starting membership admission. [R5at](#r5at-survivor-loss-before-admission-send) withholds the queued send without rolling back the committed epoch. [R5au](#r5au-survivor-loss-during-admission-catch-up) and [R5av](#r5av-survivor-loss-during-admission-deactivation) cover catch-up and deactivation. [R5aw](#r5aw-survivor-loss-during-admission-activation) and [R5ax](#r5ax-survivor-loss-during-the-final-runtime-update) cover activation and the final runtime update. [R5ay](#r5ay-survivor-loss-before-admission-reply-acceptance) checks live owners at FM reply acceptance. | Complete for the embedded volatile profile. Both survivors must remain live through FM acceptance. |
| R6. Remaining RA dependencies | [R6a](#r6a-independent-fm-and-fmm-generations) separates generations and LFUM uploads. [R6b](#r6b-independent-node-registration-and-initial-uploads) separates startup readiness. [R6c](#r6c-remote-fm-service-epoch-check) checks remote FM epochs. [R6d](#r6d-live-manager-routing) binds live manager links. [R6e](#r6e-application-and-fabric-upgrades) covers upgrades and cancellation, [R6f](#r6f-partition-notifications-and-servicebusy) partition status, [R6g](#r6g-client-queries-and-faults) client operations and [R6h](#r6h-health-and-resource-reporting) reporting. | Complete for the bounded RA endpoints. Deployment adapters, persisted service execution and native handler/interoperability qualification are separate gates. |
| R7. Persisted lifecycle | [R7a restart](#r7a-persisted-singleton-restart) and [R7b StandBy promotion](#r7b-persisted-standby-primary-promotion) extend the singleton store model. [R7c rebuild](#r7c-persisted-idle-and-secondary-rebuild) and [R7d activation](#r7d-persisted-secondary-activation) cover a 2/1 destination. [R7e build](#r7e-persisted-primary-idle-build) and [R7f removal](#r7f-persisted-primary-idle-removal) cover its Primary. [R7g admission](#r7g-persisted-secondary-admission) joins them. [R7h recovery](#r7h-persisted-pair-recovery) and [R7i redirect](#r7i-persisted-candidate-redirect) reconfigure a reopened pair. [R7j](#r7j-interrupted-pair-recovery) through [R7m](#r7m-repeated-redirects-and-recovery) cover interrupted and repeated rounds. | [Complete for the bounded RA/store model](#r7n-model-qualification). |
| R8. Live persisted execution | [R8a](#r8a-fresh-local-persisted-primary) through [R8e](#r8e-live-secondary-admission) open, restart, promote and build a live persisted pair. [R8f](#r8f-singleton-app-host-crash) through [R8k](#r8k-live-candidate-redirect) recover singleton and pair app hosts under explicit FM control. [R8l](#r8l-interrupted-live-progress) through [R8s](#r8s-repeated-and-redirected-interruptions) recover interrupted rounds through activation and End. | [Complete for bounded app-host recovery](#r8t-live-qualification). Independent Node process loss is outside this scope. |
| R9. [Logical FM transport](ExternalRaDispatch.md#r9-logical-fm-transport) | [R9a-b](ExternalRaDispatch.md#r9a-b-typed-operations-on-configured-links) complete the configured FM, bootstrap and peer contract and native fixture checks. [R9c-d](ExternalRaDispatch.md#r9c-d-independent-progress-and-route-authority) cover bounded receipt scheduling and opt-in ordinary FM route recovery. | [R9e](ExternalRaDispatch.md#r9e-completed-copy-with-an-unsent-result) and [R9f-g](ExternalRaDispatch.md#r9f-g-later-recovery-cases) complete the live volatile scope: exact replacement build and late End replay, coordinated transfer and 3/2 failover with peer links intact. No implicit resend, FM discovery or Node restart. |
| R10. [Replay after peer exit](#r10-replay-after-peer-exit) | R10a-c implement fenced replay, peer replacement and attach-before-start for the logical profile. | [R10d](ExternalRaDispatch.md#r10d-qualify-physical-loss) covers abrupt Primary or Secondary Node process loss, two embedded logical survivors, fresh Idle rebuild, admission and transfer to the replacement. |
| R11. Persisted Node restart | [R11a-b](#r11a-b-persisted-singleton-node-loss) recover a stable 1/1 Primary. [R11c](#r11c-persisted-secondary-node-loss) rejoins a configured 2/1 Secondary. [R11d](#r11d-persisted-primary-node-loss) promotes the surviving Secondary and rebuilds the former Primary. | [R11e](#r11e-interrupted-persisted-startup) covers abandoned startup and a second singleton process loss. The supervisor and FM must survive. |
| R11. Interrupted rejoin | [R11f](#r11f-interrupted-secondary-rejoin) covers copy and pre-Activate loss. [R11g](#r11g-secondary-loss-during-rejoin-activation), [R11h](#r11h-secondary-loss-before-activatereply-acceptance) and [R11i](#r11i-secondary-loss-during-primary-refresh) cover Secondary loss during role change, with a withheld reply and during Primary refresh. | Primary loss during [refresh](#r11j-primary-loss-during-rejoin-refresh), [with a withheld reply](#r11k-primary-loss-before-activatereply-acceptance), [during the Secondary callback](#r11l-primary-loss-during-secondary-activation), [before Activate delivery](#r11m-primary-loss-before-activate-delivery) or [during copy](#r11n-primary-loss-during-unfinished-rejoin-copy). Recover the failed election after [app loss](#r11o-recovery-after-the-copy-election-faults) or [candidate Node loss](#r11p-candidate-node-loss-during-the-copy-election). |
| R11. Interrupted redirect | [R11q](#r11q-redirect-sender-node-loss) recovers the sender after it commits `ChangeConfiguration` at E/E2. Earlier losses cover a [withheld reply](#r11r-candidate-node-loss-before-getlsnreply-acceptance), [pending peer status](#r11s-candidate-node-loss-during-peer-status), [undelivered query](#r11t-candidate-node-loss-before-getlsn-delivery) and [pending local status](#r11u-candidate-node-loss-during-local-status). | Keep the former Primary open. At E/E3, FM selects it only after a committed redirect; otherwise retry the returning candidate first. |
| R11. Interrupted election retry | [R11v](#r11v-candidate-node-loss-at-retry-commit) covers an issued retry. Earlier losses cover [before issuance](#r11w-candidate-node-loss-before-retry-issuance), [peer binding](#r11x-candidate-node-loss-during-peer-binding) and [pending upload acknowledgment](#r11y-candidate-node-loss-before-upload-acknowledgment). | Preserve the exact E/E1 or E/E2 row. Only explicit FM confirmation that E2 was never issued permits E2 for the replacement. |
| R12. [Failed repair Idle retirement](#r12-failed-repair-idle-retirement) | A fresh FM Add replaces a removed repair Idle on the same Node ID in volatile 3/2. | [Both Primary histories](ExternalRaDispatch.md#r12-failed-repair-idle-retirement) retain the two voters and their epoch until separate admission. |
| R13. [FM takeover during repair Idle retirement](#r13-fm-takeover-during-repair-idle-retirement) | Recover the original removal after cancellation, during RAP removal or with an unsent success. | [Logical takeover](ExternalRaDispatch.md#r13-fm-takeover-during-repair-idle-retirement) requires the exact fenced Idle and two live voters. |
| R14. [Repeated repair Idle failure](ExternalRaDispatch.md#r14-repeated-repair-idle-failure) | Two replacements exit before admission at the same epoch, each with FM takeover. | [Executor coverage](../../crates/libs/fube-ra/tests/entity/repair_idle.rs) rejects the previous Idle's FM retry and late RAP success while the next removal is pending. |
| R15. [Repair Idle link loss without exit proof](ExternalRaDispatch.md#r15-repair-idle-link-loss-without-exit-proof) | Both links close during copy or after Ready while the Node and application remain live. | The cluster rejects incomplete exit evidence. Physical fencing remains a host responsibility, not an RA inference. |
| R16. [Written removal reply without FM acceptance](ExternalRaDispatch.md#r16-written-removal-reply-without-fm-acceptance) | Retry a completed removal on a drained Primary and recover again if the regenerated reply is unsent. | `RemoteRemoval` keeps the successful RAP operation distinct from the FM retry ticket. |
| R17. [Interrupted removal retry before activation](ExternalRaDispatch.md#r17-interrupted-removal-retry-before-activation) | Recover two unsent removal results across candidate revocation before or after retry execution. | Require the revoked candidate's applied command and a fresh exact retry. Matching reply bodies alone cannot authorize recovery. |
| R18. [Repeated removal retries before activation](ExternalRaDispatch.md#r18-repeated-removal-retries-before-activation) | Recover repeated interruptions of the same removal while one reply slot remains. | Require the entire proven FIFO prefix. A full queue blocks further takeover without discarding any result. |
| R19. [Failed RAP removal during FM takeover](ExternalRaDispatch.md#r19-failed-rap-removal-during-fm-takeover) | Reconcile InDrop after a RAP error before or during negotiation. | Only the activated FM retries the pending removal. Dropped inventory is not success. |
| R20. [FM takeover before the first repair Idle removal](ExternalRaDispatch.md#r20-fm-takeover-before-the-first-repair-idle-removal) | Reconcile a drained Primary's Ready Idle with the two surviving voters after physical exit. | The successor uses the FM's Add acceptance record, not inventory readiness, to choose the first removal descriptor. |
| R21. [Unsent Add reply after repair Idle exit](ExternalRaDispatch.md#r21-unsent-add-reply-after-repair-idle-exit) | Reconcile the held Add result for the exact fenced Idle. | R24 replaces the original synthetic Add retry with FM-directed removal. |
| R22. [FM takeover during unfinished repair copy](ExternalRaDispatch.md#r22-fm-takeover-during-unfinished-repair-copy) | Report the opened InBuild Idle in LFUM without cancelling copy. | Only the active successor's `RemoveReplica` starts RAP cleanup. A cancelled callback is not removal success. |
| R23. [FM retry of a pending Idle removal](ExternalRaDispatch.md#r23-fm-retry-of-a-pending-idle-removal) | Report InDrop as Dropped/down after cancellation or RAP error, then retry the pending FM removal. | The FM's down descriptor identifies the lifetime; the Primary retains the opened RAP endpoint. Inventory is not a removal ACK. |
| R24. [FM removal instead of Add replay](ExternalRaDispatch.md#r24-fm-removal-instead-of-add-replay) | The successor sends `RemoveReplica` for a down repair Idle with a held Add success. | Committed removal makes the Add obsolete. A delayed Add cannot admit the Idle or acknowledge removal. |
| R25. [FM-owned repair retirement](ExternalRaDispatch.md#r25-fm-owned-repair-retirement) | Use the FM's pending Dropped/down request across all volatile 3/2 retirement cases. | A fresh FM command retries unfinished RAP work. No host-local retry is needed. |
| R26. [Idempotent Idle removal](#r26-idempotent-idle-removal) | Echo the incoming descriptor when the Idle is absent, including after successful RAP removal. | Validate the original RAP result and each retry echo by operation, not by equality of successive replies. |
| R27. [Redirect before dispatch](#r27-redirect-before-dispatch) | R27a aligns volatile failover with SF. R27b allows logical handover after a drained recommendation. | R27c covers both survivor orders and real unequal progress across FM route loss. Kuberic owns the accepted decision. |
| R28. [Persisted three-replica recovery](#r28-persisted-three-replica-recovery) | R28a covers stable inventory, R28b admission and writes, R28c Primary app-host loss, R28d return by partial or full copy, R28e repeated loss and quorum refusal. | Complete for the bounded local app-host profile. Independent Node process loss and interrupted reconfiguration remain outside this scope. |

For each increment, port native state-machine cases with the same starting
state, inputs, timers, committed state and outgoing actions. Use a scripted
counterpart to drive loss, replay and stale incarnations. Test failed and
unknown commits before enabling the corresponding Node/Hosting/RAP path.
Neither fixture serialization nor a passing end-to-end scenario replaces
normalized native/Rust handler traces.

#### R1. Startup and replica reporting

**R1a implemented: [ordinary-FM model/store](../../crates/libs/fube-ra/src/replica_upload.rs).**
`Executor::process_node_up_ack` accepts a quiescent set of committed closed
volatile FTs. It rejects unsupported versions, upgrades and live replicas
before publishing activation, generations and pending membership together.
Drain outstanding work and effects before retrying `Capacity`. Local deletion
excludes an FT. Pending lifetimes cannot be replaced before acknowledgment.

`take_initial_replica_up` returns one due batch of canonical dropped entries
or an empty final report. Defaults are 32 entries, 20 ms between batches,
30 s for report retry and 15 s for empty-final retry. The caller polls and
delivers; taking a batch does not clear it. `Command::ReplicaUpReply` reserves
the whole reply group before dispatch. Its ticket joins both lists, but each
successful FT commit stands independently. Retry only unresolved entries.
`replica_upload_status` distinguishes zero pending FTs from final completion.
The [executor cases](../../crates/libs/fube-ra/tests/entity.rs) cover private
creation, stale instances, partial replies, mixed lists, commit veto, late
resolution and closing during a commit.

**R1b implemented: [configured startup dispatch](../../crates/libs/fube-node/src/control/wire/targets/startup.rs).**
`Targets::bootstrap_ra` borrows the sole executor handle before live dispatch.
The RA builds `NodeUp` from committed records, not caller-supplied inventory.
As in `LocalStorageInitializer.cpp:120–142` and
`common/NodeUpOperationFactory.cpp:40–68`, a closed application FT sets
`any_replica_found` but contributes no open package. A locally deleted FT
still counts here even though it is excluded from `ReplicaUp`.

The driver pins the local incarnation, ordinary FM, generation and physical
link through registration, retries and final completion. It waits for each
reply group's ticket and sends committed Remove/Delete replies before
returning success. Timeout, cancellation or rejection after acquisition
retires the link; an accepted store operation remains with the executor.
The [loopback cases](../../crates/libs/fube-node/src/control/wire/targets/tests/startup.rs)
exercise both TCP directions, partial ACK and retry, deleted-only inventory,
loss of the empty final ACK, wrong generation, exclusive ownership and
cancellation. These are scripted FM exchanges, not an FM implementation.

**R1c implemented: [persisted StandBy model](../../crates/libs/fube-ra/src/standby.rs).**
`StandbyDiscovery` takes post-fixup Down records for ordinary-FM persisted
1/1 services and their original store keys. It shares the R1a report
scheduler, not the deployed bootstrap path. `NodeUp` advertises the lowest
version instance per package (`common/NodeUpOperationFactory.cpp:151–182`).
Saved endpoints and LSNs are not carried into reopen.

| Event | RA decision |
|---|---|
| Deactivated `NodeUpAck` | Leave the instance Down, report immediately and issue no reopen. |
| Activated `NodeUpAck` | Propose the next instance per FT. The storage adapter encodes the update; the model owns the original store operation. Only a confirmed write releases that FT's reopen intent. A definite veto permits retry; uncertainty retains the same operation. Start initial upload tracking only after all instance commits. |
| Successful matching reopen | Report the new instance as StandBy Up, never Ready. A prior Primary role is not writer authority. |
| Slow reopen | On the first 15-second timer tick **strictly after** the five-minute reopen wait, request outstanding uploads once. While reopen is pending, report StandBy Down with the pre-reopen instance. Normal report retries remain independent. |
| Old Down ACK after reopen | Retire the initial upload for that FT, not the newer Up stage. A final ACK can finish discovery while a non-final Up retry is still owed. |

The [model/store cases](../../crates/libs/fube-ra/tests/standby/mod.rs)
translate `Test.StateMachine.LastReplicaUp.cpp:296–362,416–433` and
`Test.StateMachine.Node.PendingReplicaUploadStateProcessor.cpp:195–220`.
They exercise the original store ticket through a veto or late resolution,
the multi-FT commit barrier, both ACK orders and independent final retries.
The supplied record encoder and trusted RAP completion inputs are model
boundaries, not a production recovery format or actual app-host reopen.

**R1d implemented: [mixed inventory and activation](../../crates/libs/fube-ra/src/mixed.rs).**
Before registration, `StandbyDiscovery::with_volatile` borrows the exclusive
closed-FT executor. Both sources must share the local incarnation and
ordinary FM, with disjoint FT identities and record keys. The combined
`NodeUp` reports presence from either source and packages only from the
persisted records. After the initial instance commits, closed volatile
replicas are immediately eligible for the dropped list. A deferred StandBy
still counts toward `IsLast` even before it can appear in the normal list.

`submit_reply` validates both lists before applying any StandBy ACK.
`finish_reply` waits on the original volatile metadata jobs, including
after cancellation or timeout. Successful entries stay retired across
a sibling commit failure. Only the combined owner consumes a final ACK.
Processed-list deletion may independently produce a Remove/Delete reply.
Dropping the mixed owner after `NodeUpAck` stops executor admission: the
volatile subset cannot resume as the complete node. The caller still owns
executor and store shutdown.

`NodeActivateRequest` is ignored before owner readiness. Afterwards the RA
replies with the request sequence without waiting for reopen. Only a newer
sequence can supersede deactivation. Eligible Down replicas each require one
durable instance increment; replay cannot duplicate it, reset report timers
or restore acknowledged entries. A subsequent Up report remains required
even if discovery already completed. See `Node.NodeDeactivationMessageProcessor.cpp:43–60`,
`Node.NodeDeactivationState.cpp:23–76`, `Node.NodeDeactivationStateProcessor.cpp:56–74`
and `Test.StateMachine.NodeActivationDeactivation.cpp:186–210,343–353`.

**R1e implemented: [persisted dropped-list instructions](../../crates/libs/fube-ra/src/standby_delete.rs).**
For the same replica ID, a normal-list ACK of the pre-reopen instance
cannot clear the newer Up stage. A `ReplicaUpReply` **dropped-list**
entry for that old instance instead requests deletion of the current one
(`ReconfigurationAgent.cpp:3325–3410`). The model admits the recorded
pre-reopen or current instance, not a foreign identity or epoch.

| Local state | Committed deletion and next action |
|---|---|
| Deactivated and Down | `QueuedDelete`: persist deleted, Down and `InDrop`, without a RAP request. On activation, persist the next instance in `ForceDelete`, obtain registration and send Abort instead of reopening. |
| Reopening without registration | Force deletion closes metadata immediately on commit. This does not prove service disposal. |
| Registered during reopen or already open | Persist `ForceDelete` before issuing `ReplicaClose` with Abort. A matching successful completion requires a separate `Closed` commit. Late reopen callbacks cannot restore the replica. |

Feed trusted registration through `registered` before a drop can race an
in-flight RAP reopen. Drive `delete_updates` through `submit_delete` and
`poll_delete` on the original key. The adapter encodes the explicit local
stage, not a new wire state. Only the first successful deletion commit
retires that FT's report. `IsLast` waits for all original reply jobs, not
subsequent physical cleanup. Neither mode emits `DeleteReplicaReply`.
The [model/store cases](../../crates/libs/fube-ra/tests/standby/delete.rs)
cover mixed-list failure, retry, unknown outcomes and both registration
branches, following `Test.StateMachine.ReplicaUpReply.cpp:336–470` and
`FailoverUnit.cpp:3830–3860,4916–5023,5472–5542,6001–6021`.

**R1f implemented: [restored InDrop and failed reopen](../../crates/libs/fube-ra/tests/standby/recovery.rs).**
`StandbyDiscovery::from_post_fixup` takes the local `InDrop` marker and
`LocalReplicaDeleted` bit separately from the replica description. Both
variants are open FTs for `NodeUp` package selection. Activation increments
the instance via `delete_updates`, not `submit_reopen`. The initial upload
waits for these writes as well as StandBy increments. Pass the commit
observation time to `poll_delete` as for `poll_reopen`.

| Post-fixup state | Before activation | After activation and registration |
|---|---|---|
| InDrop, deleted | No upload for this FT | `ForceDelete` sends Abort; committed closure remains silent. |
| InDrop, not deleted | Report Dropped with the old instance | `Drop` sends Drop. A slow close can report Dropped at the deferred deadline. Committed closure schedules a fresh Dropped report. |

For an already closed FT, a processed-list Dropped ACK requires a metadata
delete and produces `take_delete_reply` only after commit. A dropped-list
instruction uses ForceDelete and never produces this reply. An old Down or
InDrop ACK can retire discovery without retiring the newer Dropped stage.
See `LocalStorageInitializer.cpp:119–145`, `FailoverUnit.cpp:3815–3956,4043–4046,5072–5101,5472–5542`
and `ReconfigurationAgent.cpp:3344–3408`.

`reopen_requests` exposes registered retries of the **same** committed
instance. Reopen has independent warning and drop thresholds (10 and
40,320 failures by default). The final attempt carries Abort; RAP must
echo it. Host crash requires fresh registration. `reopen_health` exposes
the latest modeled warning, clear or close transition. Terminal failure
means RAP already closed the replica: persist `Dropped` before reporting
it, without another RAP close. A veto retains this proposal; an unknown
result retains its original ticket, not permission to start another write.
See `RetryableErrorStateThresholdCollection.cpp:49–54`,
`ReconfigurationAgent.cpp:3819–3828` and `FailoverUnit.cpp:5144–5370`.

**R1g implemented: [existing-replica registration](../../crates/libs/fube-ra/src/standby_registration.rs)
and [persisted close retries](../../crates/libs/fube-ra/src/standby_delete.rs).**
Supply one `registration_result` per serialized lookup after Hosting version
selection. `registered` also accepts a trusted registration notification.
Unlike new Open, a disabled service type or unknown error is retryable;
only `ApplicationInstanceDeleted` is immediately fatal. A failed usage
increment leaves registration pending without counting a lookup failure.
After a failed lookup or host crash, a RAP reply cannot itself establish
registration. Lookup and RAP failure counts are independent.

| Operation | Native warning / drop defaults | At drop threshold |
|---|---|---|
| Registration for StandBy | `INT_MAX` / `INT_MAX` | Same as fatal lookup: commit `Dropped` without RAP. Warning wins a tie. |
| Registration for InDrop | 240 / 1,920 | Finish close without RAP. Commit `Closed` if locally deleted, otherwise `Dropped`. |
| RAP close, not deleted | 10 / 40,320 | Escalate to `ForceAbort`, preserving the obligation to report Dropped on closure. |
| RAP close, locally deleted | 10 / 40 | Escalate to `ForceAbort`, preserving local deletion and suppressing FM reports. |

With registration, commit the escalation before retrying Abort on the
same instance. A host crash releases registration before the threshold
decision: retry lookup below the limit, or commit closure directly at
the limit. Neither path creates a `DeleteReplicaReply` or proves physical
cleanup. `registration_health` and `close_health` expose the latest modeled
warning or clear for each operation. A successful RAP close clears a
warning under the current thresholds only after its terminal write commits.

The [retry cases](../../crates/libs/fube-ra/tests/standby/retry.rs) follow
`Hosting.FindServiceTypeRegistrationErrorList.cpp:66–93`,
`ServiceTypeRegistrationWrapper.cpp:245–332`,
`RetryableErrorStateThresholdCollection.cpp:21–40,63–75`,
`FailoverUnit.cpp:5072–5140,5198–5209,5372–5418`,
`Test.StateMachine.cpp:2874–2963` and `Test.StateMachine.Close.cpp:759–854`.

**Remaining scope.** [R5a](#r5a-local-store-load-and-fixups) supplies the
reporting model from committed records. Outside [R5d](#r5d-reserved-stateless-rejoin)
the launchers still complete their fresh-empty exchange before constructing
the Node; do not send it again. [Lifecycle reporting](../../crates/libs/fube-ra/src/lifecycle.rs)
in the live executor still tracks Down and Dropped only. Upgrades, real
Hosting registration and usage leases for this profile, deployed persisted
RAP requests, health delivery and mixed startup remain gated.
Preserve these native rules as the profile expands:

1. **Process `NodeUpAck` per owner.** Validate generation, version, upgrade
   and activation inputs. Schedule jobs over the owner's FTs and complete
   the group before marking that owner's NodeUpAck processed and starting
   pending upload tracking (`NodeUpAckProcessor.cpp:37–154`). Do not wait
   for final report ACK to finish this group.
2. **Track pending replicas and build reports.** Keep the pending FT set,
   deferred-upload timer and completion state per owner. Mark a batch final
   only after NodeUpAck processing, before completion and when it covers
   every pending FT. Send an empty final report when none remain. Retry
   until acknowledged; request deferred uploads only once after the reopen
   wait (`Node.PendingReplicaUploadState.cpp:30–107`).
3. **Join both reply lists.** Process normal and dropped entries through
   serialized FT jobs. Keep upload accounting distinct from clearing an
   Up, Down or Dropped stage (`FailoverUnit.cpp:5734–5788`). Consume
   `IsLast` only after successful group completion while the RA is open,
   with no pending replicas (`ReconfigurationAgent.cpp:3287–3346`).
   A stale reply must not clear a newer obligation.
4. **Qualify the boundary.** Port `Test.Unit.Node.PendingReplicaUploadState.cpp`
   and `Test.StateMachine.Node.PendingReplicaUploadStateProcessor.cpp` cases.
   Cover empty and mixed batches, partial ACKs, changed instances, delayed
   commits, failed/unknown commits, duplicate or lost final replies and
   closing during processing. Then extend [Node admission](../../crates/libs/fube-node/src/local.rs)
   and [dispatch](ExternalRaDispatch.md) together. Until then reject unsupported
   batches before transfer. R1 alone enables neither deployed restart nor
   persisted reopen.

#### R2. RAP faults

[Hosting](../../crates/libs/fube-hosting/src/ipc/server.rs)
accepts actor 12 `RAReportFault` only as one-way traffic.
[Node](../../crates/libs/fube-node/src/local/rap_intake.rs) decodes the
FT, local replica, native fault and activity, checks the original session
and host/runtime, and binds the command to the current registration
acquisition. Activity is diagnostic, not authority or an ACK token.

The [RA lifecycle handler](../../crates/libs/fube-ra/src/lifecycle.rs)
rechecks the acquisition, node incarnation, FT and exact replica ID and
instance inside the serialized FT job. This profile rejects mismatched
identities rather than asserting on a newer instance. As in
`infrastructure.FailoverUnitEntityTraits.cpp:281–391`, a fault can arrive
while Open is pending or after the epoch advances. Missing, closed, Down
or closing replicas and invalid or unknown fault codes cause no close.
In particular, a retry cannot override an in-progress Delete.

`ReconfigurationAgent.cpp:3742–3773` selects non-force Abort for permanent
faults and Drop for transient volatile faults. The existing commit, RAP
close retry, usage release and terminal reporting paths apply. No fault
reply, host termination, FM placement or automatic rebuild is implied.
Local-only stateful owners retain their existing reporting boundary.
Persisted transient faults require [Restart](#r7a-persisted-singleton-restart);
the [local singleton](#r8b-live-persisted-restart) does not substitute Drop.

The [executor cases](../../crates/libs/fube-ra/tests/entity/fault.rs)
cover identity, store veto, duplicate and delete races, close retry and
FM/peer reporting. The [owned-process cases](../../crates/samples/hosting-local-app/tests/lifecycle.rs)
use actual partition callbacks during stateless Open and from a serving
volatile FM Primary. They check disposal and continued host connectivity.
The stateless case holds the original IPC messages to deliver the fault
before the Open reply; the Primary uses the normal inbox. See
`Test.StateMachine.Close.cpp:315–349,386–395,466–480`. This is not
`ClientReportFaultRequest` or a native interoperability qualification.

#### R3a. Missing and closed GetLSN

The [RA responder](../../crates/libs/fube-ra/src/swap.rs) follows
`ReconfigurationAgent.cpp:2419–2491,3547–3576` for the ordinary-FM
volatile singleton-partition profile. The configured peer, target node
incarnation, partition, service sizes and generation must still match.
An older current epoch cannot rewrite a tombstone.

| Local record | Work before replying | Peer response |
|---|---|---|
| Absent | Reserve bounded node work without creating a worker or writing a record. | Echo the requested FT and replica with `NotFound` and default deactivation information (`000:-1`). |
| Closed, different replica ID | Commit the requested current epoch only. | Same `NotFound` echo, not a deletion of the never-created replica. |
| Closed, same replica ID | Same epoch commit; retain local replica instance, previous epoch, deletion and report state. | Success with local node, requested instance, None/None roles, Dropped **Up** and no LSNs. The native constructor defaults to Up; this is not a `ReplicaUp` report. |

The last case sends the base `ReplicaReplyMessageBody` without a derived
scope. The [codec](../../crates/libs/fube-ra/src/protocol/configuration.rs)
defaults an absent scope only for Dropped success. A present but malformed
scope is not absence. The [native oracle](../../tests/ra_protocol/README.md)
checks that the native derived reader accepts this base-only body in both
directions. This is stream/schema evidence, not a native RA process trace.

The candidate preserves the configuration roles of a confirmed Dropped
member, marks it Down and excludes it from progress. The candidate
normalizes a `NotFound` echo to unknown progress, not confirmed deletion.
Neither result contributes a read vote or shrinks the quorum denominator.
Planned handoff and [volatile failover](#r4c-volatile-secondary-restart-during-failover)
handle unknown progress after selection. See `FailoverUnit.cpp:519–621,2970–3008`,
`Replica.cpp:308–314,406–419` and
`Test.StateMachine.GetLsn.cpp:155–175`. The [store cases](../../crates/libs/fube-ra/tests/entity/get_lsn.rs)
and [peer loopback](../../crates/libs/fube-node/src/control/controlled/tests.rs)
cover veto, retry, stale epochs, identity and missing-FT routing.

#### R3b. Closed Deactivate and replacement

`Deactivate` does not create an FT. The [serialized worker](../../crates/libs/fube-ra/src/entity.rs)
checks the bound peer, owner, generation, epoch and committed phase before
choosing a path. A missing FT gets no reply. During Open or Close, a retry
cannot take ownership of the operation; `RetryClose` still drives RAP.
After closure, normal and forced requests use the same
[metadata handler](../../crates/libs/fube-ra/src/reconfiguration.rs).

| Event | Committed result and reply |
|---|---|
| Closed, stored replica ID in the configuration | Commit the requested current epoch, retaining local previous epoch, ID and instance. Reply with the local node and the **requested** instance. The native identity-only constructor defaults to None/None, Ready, Up. |
| Closed, stored ID absent | Commit the current epoch without a reply. Neither a changed ID nor omission installs a replacement. |
| Live S/N or forced volatile close completes | The original close completion sends Dropped/Down after the close commit. A subsequent request is a new metadata operation, not a replay of that RAP completion. |
| Live survivor deactivated without close | Send the identity-only reply. It does not confer serving authority. |

Only existing bounded service-description updates are admitted. The
Primary checks the outstanding phase, source, replica ID, instance and
current epoch for both reply forms. A Ready/Up descriptor acknowledges
deactivation, not Open or physical disposal. A pending volatile restart
still marks the member Dropped. [Dispatch](../../crates/libs/fube-node/src/control/dispatch/eligibility.rs)
rechecks the committed identity and epoch before sending a retained reply.

A closed `GetLSN` or `Deactivate` can advance the minimum acceptable epoch
without changing the last installed membership. [Replacement](../../crates/libs/fube-ra/src/peer.rs)
checks both: a stale Create cannot roll back the epoch, and a tombstone
update cannot supply a promoted Primary's history. An unchanged lifetime
retains its original applied close and usage-release proof across an
epoch-only update. Host loss alone never supplies that proof.

See `ReconfigurationAgent.cpp:671–699,2495–2548,2673–2681`,
`FailoverUnit.cpp:1101–1234`, `common/ReplicaDescription.h:18–30` and
`infrastructure.FailoverUnitEntityTraits.cpp:17–40,156–275`. The
[store races](../../crates/libs/fube-ra/tests/entity/deactivate.rs),
[peer loopback](../../crates/libs/fube-node/src/local.rs) and
[owned Idle scenario](../../crates/samples/hosting-local-app/tests/lifecycle.rs)
cover commit veto, missing IDs, queued recreation, obsolete replies and
late predecessor traffic. Persisted restart and general reconfiguration
supersession remain gated.

#### R3c. Closed Activate and CreateReplica retries

`Activate` and `Deactivate` share the [closed FT handler](../../crates/libs/fube-ra/src/reconfiguration.rs).
Neither creates a missing FT, interrupts a pending Open/Close or sends a
RAP request for a closed replica. After the epoch commit, `ActivateReply`
echoes the requested instance **only** for the stored replica ID. It uses
the local node and identity-only None/None, Ready/Up descriptor. No new
deactivation history, endpoint or access right follows from this ACK.

The same-Primary and handoff paths accept this form only for an outstanding
up, Ready Secondary with matching peer, replica ID, instance and current
epoch. The receiver keeps the member's existing roles, endpoints and LSNs.
The other activation ACKs and final RAP configuration commit are still
required. See `ReconfigurationAgent.cpp:2683–2735,2984–3014` and
`FailoverUnit.cpp:1230–1335`.

For an admitted volatile Idle `CreateReplica`, the serialized worker uses
the committed lifetime, not a remembered replacement request:

| State and request | RA action |
|---|---|
| Opening or Closing | Ignore the retry. The original operation still owns completion. |
| Open Idle, same owner and history, strictly higher ID and instance | Commit Drop of the existing Idle. Do not send a creation reply or open a successor. |
| Reportable closed FT, equal instance | Send the existing replica's dropped `ReplicaUp`. No peer reply. |
| Reportable closed FT, older instance | Also send `StaleRequest` to the current requester using the stored FT description and incoming replica, even when the replica ID differs. |
| Locally deleted FT | Suppress the dropped report. Older instances still receive `StaleRequest`. |

Recreation requires a fresh authorized resend and the existing deletion,
release and history checks. The bounded profile does not adopt a lower
epoch after deletion, restart persisted replicas or change the original
coordinator during Open. Failed/unopened lifetimes do not acquire a new
FM reporting capability. See `ReconfigurationAgent.cpp:2244–2323,4313–4343`,
`Test.StateMachine.cpp:3500–3515,3928–3947` and the
[creation](../../crates/libs/fube-ra/tests/entity/create_replica.rs),
[activation](../../crates/libs/fube-ra/tests/entity/activate.rs) and
[hosted Idle](../../crates/samples/hosting-local-app/tests/lifecycle.rs) cases.

#### R3d. Primary changes during creation and activation

For an open volatile Idle, `CreateReplica` compares the data-loss number
and high 32 configuration bits (the Primary epoch), not the full CC.
A configuration-only increment from the original peer with matching
history replays the committed Open result without changing CC. A newer
Primary epoch or data-loss number for the **same** local lifetime instead
commits Drop, including a request to rebuild as Secondary. The close,
disposal proof and dropped report belong to the original runtime and epoch.
The request neither transfers creation ownership nor queues another Open.
See `ReconfigurationAgent.cpp:2335–2416` and
`Test.StateMachine.cpp:6750–6795`.

For a pending Idle-to-Secondary (`I/S`) role update the native sequence is
different (`Test.StateMachine.Reconfiguration.cpp:148–164`):

1. `GetLSN` from a bound, retained `S/S` advances CC and preserves the
   existing PC and roles. A completion for the old CC cannot finish I/S.
2. `Activate` must match that query's sender and FT, promote that same
   Secondary and retain all replica lifetimes. Deactivation history must
   belong to the new Primary epoch and may precede CC. The commit retires
   the status query and retries the original RAP role update at the new CC.
3. Only the matching RAP success commit installs the new roles, clears PC
   and sends `ActivateReply` to the new Primary. Node rechecks the target
   against committed membership before dispatch. No new Open, registration
   or access grant follows from the redirect.

See `FailoverUnit.cpp:624–645,878–901,3427–3441` and
`ReconfigurationAgent.cpp:2757–2788,3960–3986`. The
[RA cases](../../crates/libs/fube-ra/tests/entity/activate.rs) exercise
store veto, uncertain completion and late callbacks; the
[Node loopback](../../crates/libs/fube-node/src/local.rs) checks reply
ownership. This does not enable arbitrary sender changes, unqueried
promotion, persisted Restart, or supersession of Primary catch-up.

#### R4a. Phase-0 demotion abort

During a planned 2/1 or 3/2 handoff, the ordinary FM can send a newer
`DoReconfiguration` returning the Primary to the original node. The
[abort handler](../../crates/libs/fube-ra/src/abort_demote.rs) admits the
next Primary epoch with the original PC, same service and replica
lifetimes, and the proposed Primary down as `S/S`. It does **not** remove
that member from either quorum or install the newer CC on receipt.

The RA commits `AbortDemote`, then sends `CancelCatchupReplicaSet` for
the original demotion epoch and runtime. Repeated FM messages wait;
the configuration retry timer resends cancellation. A late
`UpdateConfigurationReply` cannot resolve the abort. Hosting routes a
separate `CancelCatchupReplicaSetReply` with an empty remote vector and
no flags. RAP fences the requested epoch even when cancellation arrives
first, drains outstanding configuration and catch-up work, and does not
restore revoked access on cancellation.

| Matching RAP result | Committed state | Subsequent FM request |
|---|---|---|
| Success | Revert all current roles to PC, clear progress and keep the old epoch fence. | Ignore an old swap replay. A fresh return starts phase 2 catch-up without `GetLSN`. |
| `RAProxyDemoteCompleted` | The original node is Secondary. Do not forward on the cancellation reply. | An exact original FM replay can forward the swap. A fresh return requires phase 1 `GetLSN` and both read quorums. |
| Other error or no reply | Remain in abort. | Retry cancellation, not the old demotion. |

The same phase 1 rule applies if the demotion completed before the abort
request arrived. A remaining up Secondary must acknowledge deactivation
and activation before final RAP configuration completion. An FM reply
is not a grant of write access. These are [entity and store cases](../../crates/libs/fube-ra/tests/entity/abort_demote.rs)
and [runtime callback cases](../../crates/libs/fube-runtime/src/stateful_review_tests.rs),
not a deployed multi-process abort scenario or new FM recovery policy.
See `FailoverUnit.cpp:720–734,821–845,1355–1405,1507–1546,2552–2564,3543–3577,3748–3749`
and `Test.StateMachine.DoReconfiguration.cpp:167–182,235–270`.

#### R4b. Phase-1 data-loss reporting

The [phase-1 handler](../../crates/libs/fube-ra/src/data_loss.rs) counts PC
and CC separately. Each needs `ceil(members / 2)` known progress results.
Dropped and `NotFound` members still count toward the denominator, but
neither supplies progress. A Down replica that is not Dropped is still
unresolved. The progress timeout can end the wait for extra up responders;
it cannot turn a missing response into evidence of loss.

When a failover lacks a read quorum and neither deficient set has outstanding
responses, the RA commits `DataLoss` before sending `DatalossReport`. A PC
deficit alone does not trigger a report after the data-loss version has
advanced beyond PC. A forwarded planned swap never reports loss.
`NotFound` resolves the query without supplying progress. Duplicate or
late replies cannot turn that result into a vote.

The high-priority one-way report retains both FT epochs and the service.
It includes only CC members, with previous roles set to None and their
observed progress, including the unknown-LSN sentinel. A retry or exact
FM replay sends the report again. **There is no ACK.** A transport write
or configuration-counter increment cannot retire the report. Node checks
queued reports against the committed FT before sending.

An ordinary FM `DoReconfiguration` must advance the data-loss version
for the same configuration, service and replica identities. The qualified
single-survivor cold configuration and [R4d](#r4d-multiple-survivors-after-declared-loss)
restart phase 1 with fresh RAP progress. Otherwise `DataLossDeclared`
stops reporting without promoting a replica or granting access. The scenario
FM consumes reports without authorizing loss; [explicit cold recovery](MinimalFmCluster.md)
is still a separate operator decision.

See `FailoverUnit.cpp:2968–3089,3470–3484,3774,4138–4151`,
`Replica.cpp:159–186,406–419` and the [entity tests](../../crates/libs/fube-ra/tests/entity/data_loss.rs).

#### R4c. Volatile Secondary restart during failover

After both read quorums and history-first selection, the [selected local
Primary](../../crates/libs/fube-ra/src/swap.rs) restarts an up, Ready CC
Secondary if it returned `NotFound`, did not answer before the optional
wait expired, or is behind and cannot catch up from the retained log.
A last LSN exactly one before the Primary's first retained LSN is still
catchable. A redirect to a better candidate does not start any closes.

The committed catch-up request projects each restart target Down to RAP
without changing PC or CC roles. The RA sends forced `Deactivate` with
empty previous roles and invalid deactivation history. It retries across
catch-up, deactivation and activation instead of sending ordinary phase
messages to that target. Phase 3 still requires a PC read quorum and
all other up survivors' replies. Final RAP completion waits for both the
remaining activations and resolution of every restart.

An open volatile receiver checks the original membership, epoch, sender
and local lifetime before closing. It preserves deactivation history and
replies only after the close commits. A matching successful reply, including
a closed receiver's identity echo, commits the Secondary Down/Dropped.
An absent FT cannot reply. FM can instead confirm Dropped in a same-epoch
`DoReconfiguration` with otherwise identical intent. Neither path changes
the in-flight RAP request, removes the member, or initiates a rebuild.

See `FailoverUnit.cpp:1128–1170,1596–1609,2275–2350,2566–2593,3130–3186`,
`Replica.cpp:201–215`, the [candidate cases](../../crates/libs/fube-ra/tests/entity/data_loss.rs)
and [receiver cases](../../crates/libs/fube-ra/tests/entity.rs). This is
model/store evidence, not deployed failover qualification. [R4h](#r4h-later-dropped-instances-during-promotion)
handles a later Dropped instance, not a live replacement or persisted restart.

#### R4d. Multiple survivors after declared loss

After a committed `DatalossReport` decision, the [RA](../../crates/libs/fube-ra/src/data_loss.rs)
can resume a volatile failover with at least two Ready survivors but fewer
than a PC read quorum. The original Primary and all other lost members
must be Down/Dropped. FM must preserve the original candidate, service,
configuration version, PC and replica lifetimes. A higher data-loss version
alone cannot start an unsolicited multi-survivor promotion.

An unknown `GetLSN` result is not a survivor or proof of a drop. If FM
has not confirmed it Dropped, retain the original evidence in
`DataLossDeclared`. A matching follow-up can confirm the drop at the
declared version. The commit releasing fresh queries discards all old
progress. A peer accepts the higher-version query only from the candidate
that previously queried the same lifetime. Even a zero progress wait
does not bypass outstanding responses in a deficient set.

The candidate compares fresh progress and deactivation histories. If none
completed the previous catch-up, compare known LSNs after declared loss.
A better peer produces `ChangeConfiguration`, not a local promotion.
Otherwise the RAP catch-up result determines what happens next:

| RAP result | Required completion |
|---|---|
| Success, unchanged last LSN | Preserve eligible survivors through ordinary deactivation, activation and final RAP configuration. |
| `RAProxyStateChangedOnDataLoss` with valid progress | Commit the new deactivation LSN and [force restart](#r4c-volatile-secondary-restart-during-failover) every up Ready remote member, even if previously caught up. Wait for all drops before final RAP configuration. |
| Other error | Remain in catch-up. Do not dispose of peers or report success. |

The [paired executor and store cases](../../crates/libs/fube-ra/tests/entity/survivors.rs)
exercise 5/3, 5/5 and 7/4 membership, including delayed drop confirmation,
redirection and failed or uncertain commits. See `FailoverUnit.cpp:735–820,1967–2025,2094–2176,3009–3089`
and `Test.StateMachine.ReplicaChangeRoleFailure.cpp:351–358`. RAP completions
are scripted. This does not add FM loss policy, automatic rebuild, a
write-quorum override or process-level multi-survivor qualification.

#### R4e. Secondary loss during promotion

An ordinary FM `DoReconfiguration` can [update a volatile failover](../../crates/libs/fube-ra/src/failover_update.rs)
without restarting it. Keep the epoch, service, ordered membership, roles
and replica lifetimes fixed. A Ready S/S goes Down first, even if the
initial update says Dropped. A subsequent Dropped observation resolves
that Down member. Neither transition removes a quorum member. A replay
of the original Up request cannot resurrect it. [R4c](#r4c-volatile-secondary-restart-during-failover)
still requires explicit drop confirmation for a pending restart.

| Phase | Effect of the committed update |
|---|---|
| GetLSN | Stop querying the Down member. An unanswered query still blocks a deficient read quorum. Progress received before loss counts until Dropped, but a Down member cannot be elected. Wait if only Down members have the highest eligible LSN. |
| Catch-up | Refresh the RAP vector with `CATCH_UP`. Neither an old-vector completion nor an overlapping no-flags refresh reply proves catch-up. |
| Deactivate or Activate | Recheck the phase using the remaining up peers and the original PC quorum. While peers are pending, refresh RAP without flags. Its reply cannot satisfy a peer ACK. |
| Final RAP update | Send `END_RECONFIGURATION` with the updated vector. Only the matching completion releases the FM result. After completion, replay that result without changing it. |

The [Node dispatcher](../../crates/libs/fube-node/src/control/dispatch/eligibility.rs)
retires obsolete peer requests before send. The [entity cases](../../crates/libs/fube-ra/tests/entity/failover_update.rs)
cover progress ordering, replay, failed and uncertain commits and stale
completions. The [loopback case](../../crates/libs/fube-node/src/local.rs)
holds a `GetLSN` across the Down commit. See `FailoverUnit.cpp:1355–1505,1596–1728,2178–2203,2726–2825,2968–3008`.
The [later Dropped instance](#r4h-later-dropped-instances-during-promotion)
case is separate. Neither update authorizes a different Primary or automatic repair.

#### R4f. Higher-epoch Primary returns

The [return handler](../../crates/libs/fube-ra/src/abort_demote.rs) distinguishes
an unchanged Ready Primary from a demoted replica whose configuration again
says `P/P`. Let `e0` be the completed configuration and each following
epoch advance both the Primary and configuration counters by one. The
ordinary FM must keep the original PC, data-loss version, service, roles
and replica lifetimes.

* **Missed swap.** In healthy 2/1 or 3/2 membership, the old Primary never
  received `e0/e1`. FM sends `e0/e2` with the proposed Primary Down as `S/S`.
  There is no demotion to cancel. Commit the new epoch and start phase 2
  catch-up without `GetLSN`, using committed endpoints rather than FM-supplied
  progress. The remaining up Secondary, if any, still owes deactivation and
  activation. A late `e0/e1` cannot start demotion.
* **Failed redirect.** After actual demotion, the [R4a](#r4a-phase-0-demotion-abort)
  return at `e0/e2` queries progress. The remaining 3/2 survivor may report
  deactivation history from `e1`. If selected by `ChangeConfiguration`,
  only that peer may query the former Primary at `e0/e3`. A subsequent FM
  return at `e0/e4` with both Secondaries Down starts phase 1 again, whether
  the peer query was absent, pending or answered. The commit retires the
  old sender and progress. A Down member without progress still blocks a
  deficient quorum; a confirmed drop can resolve it to `DatalossReport`.

See `FailoverUnit.cpp:624–698,1355–1458,1754–1848` and
`Test.StateMachine.DoReconfiguration.cpp:185–219,273–281`. The
[entity/store cases](../../crates/libs/fube-ra/tests/entity/abort_demote.rs)
cover both paths, replay, mismatched ownership and failed or uncertain
writes. These cases do not qualify arbitrary higher-epoch changes during
catch-up, a deployed swap failure or restoration of write access.

#### R4g. Candidate loss during active promotion

If the candidate fails before FM accepts the promotion, FM can send
`e0/e2` to another surviving Secondary instead of treating `e1` as a
completed configuration. The [RA](../../crates/libs/fube-ra/src/supersession.rs)
keeps the `e0` PC and the `e1` CC membership. The failed candidate
becomes a Down/Dropped Secondary, not a removed voter. Only a surviving
Secondary can become Primary. The service, data-loss version and all
replica lifetimes must match.

Survivors need not have reached the same phase. A replica that committed
deactivation, started RAP activation or completed activation locally
retains the full previous vector, including PC-only entries omitted from
its stable CC. The next candidate commits the higher epoch before asking
for fresh local and peer progress. On a peer, the new `GetLSN` retires
the old activation retry and fences its late result. Neither transition
discards committed deactivation history.

An intermediate deactivation epoch can outrank an older history even
at equal LSN. If selection produces `ChangeConfiguration`, the queried
survivor can accept FM's next Primary epoch and run its own progress
round. No query or redirect is itself authority to promote. Both read
quorums, catch-up, survivor activation and final RAP completion still apply.

See `fm/ReconfigurationTask.cpp:325–354`, `fm/FailoverUnit.cpp:878–895`
and `ra/FailoverUnit.cpp:624–643,1729–1752,1931–2025,3427–3440`.
The [paired 4/2 executor cases](../../crates/libs/fube-ra/tests/entity/survivors/supersession.rs)
cover asymmetric activation, redirection, stale callbacks, invalid
membership and failed or uncertain commits. This does not implement
candidate failure detection, fence a live writer, replace a replica
instance or enable a new scenario-manager recovery policy.

#### R4h. Later Dropped instances during promotion

Native FM rejects a higher **Up** instance in a volatile `ReplicaUp`,
but a dropped report can advance its recorded instance. During ordinary
volatile failover, a same-epoch FM `DoReconfiguration` can therefore
[advance a lost S/S instance](../../crates/libs/fube-ra/src/failover_update.rs).
The predecessor must already be Down or pending forced restart. Keep the
Node incarnation, replica ID, package version and both roles fixed. The
successor must be Down/Dropped, with no service endpoint and no new
replication address.

The commit retires the old query, restart and phase acknowledgements.
Keep the last observed LSN if known, with first LSN zero (no retained
catch-up capability). The slot remains in PC and CC but provides no
progress vote. Refresh RAP with the new instance; a late completion for
the old vector cannot finish the phase. A remaining Secondary can learn
the new identity on `Deactivate`, its retry or `Activate`, including
while the previous activation callback is outstanding. Subsequent FM
replies and data-loss reports use the committed instance.

See `fm/ReplicaUpdateTask.cpp:177–209,302–340`, `fm/FailoverUnit.cpp:1279–1347,1524–1547`,
`ra/FailoverUnit.cpp:1596–1728` and `ra/Replica.cpp:272–309`. The
[candidate/store cases](../../crates/libs/fube-ra/tests/entity/failover_update.rs)
and [paired survivor cases](../../crates/libs/fube-ra/tests/entity/survivors/instance.rs)
use scripted RAP completions. This is not disposal proof or permission
to open a new replica. A live replacement still requires explicit build
and admission; persisted StandBy/InBuild restart is not enabled here.

#### R6a. Independent FM and FMM generations

`Executor::new_with_fmm_session` opts the [RA executor](../../crates/libs/fube-ra/src/generation.rs)
into a second fixed source and generation. As in OpenSF
`GenerationStateManager::GetGenerationState`, `IsForFMReplica` selects
the proposed, receive and send generations. A matching update advances
receive only after reserving an upload. A reply advances send only for
that owner's current receive generation. A stale correlated reply retires
only its own upload, even when the managers share a Node and generation.

`StartUploadLfum` and `ReconfigurationAgent::AnyReplicaFound` answer
different questions. Ordinary FM excludes the FM service from both
the inventory and the presence flag. FMM receives only the FM service
entry, but **any** local entry sets its presence flag. Each owner polls
and claims its own snapshots under the shared executor capacity limit.
The [entity tests](../../crates/libs/fube-ra/tests/entity/fmm_generation.rs)
use the reserved FM service GUID to exercise this split, not an FM service host.

The [wire helpers](../../crates/libs/fube-ra/src/protocol/generation.rs)
follow `RebuildContext::CreateGenerationUpdateMessage`: FMM sends a
bodyless `GenerationUpdate`, ordinary FM sends its service epoch.
`FederationWrapper` rewrites the actor for an FMM upload or rejection,
not for a correlated proposal reply. The [codec cases](../../crates/libs/fube-ra/tests/protocol.rs)
check both the actor and the generation domain.

This is not `NodeUpAck`, initial replica upload completion or serving
authority. The [dual-manager transport](#r6d-live-manager-routing) is opt-in. A local FM
and FMM bypass the [remote FM epoch check](#r6c-remote-fm-service-epoch-check).

#### R6b. Independent node registration and initial uploads

The [dual-owner executor](../../crates/libs/fube-ra/src/replica_upload.rs)
accepts `NodeUpAck` in either order for empty or closed volatile inventory.
As in OpenSF `NodeUpOperationFactory`, FMM's `NodeUp` reports the presence
of any local FT but includes no packages. Ordinary FM excludes the FM
service. The [bounded codecs](../../crates/libs/fube-ra/src/protocol/bootstrap.rs)
select the destination actor explicitly; `NodeUpAck` still targets RS.

`NodeUpAckProcessor` and `NodeDeactivationMessageProcessor` distinguish
activation from readiness. FM activation can advance both activation
sequences. It cannot acknowledge FMM registration. FMM's acknowledgement
updates only its own generation and startup state, cannot initiate a
fabric upgrade and does not enable ordinary FM commands.

`replica_upload_status_for` and `take_initial_replica_up_for` select the
manager's pending set, retry timer and final acknowledgement. FMM reports
only the FM service FT. An empty final report still carries the owner
flag. Before scheduling any deletion, the executor checks the source,
generation domain, body flag and FT ownership across both reply lists.
Only successful completion of that owner's jobs while open can consume
the final flag. An outstanding reply group may overlap the other owner's
`NodeUpAck` because those jobs touch disjoint closed FTs. Unrelated
private work and undrained effects still block startup.

The [model and store tests](../../crates/libs/fube-ra/tests/entity/fmm_startup.rs)
cover identical sources and generations, activation ordering, mixed
inventory, wrong-owner replies and failed or uncertain metadata deletion.
The reserved GUID exercises ownership, not a running FM service.
Persisted FM-service reopen and FMM lifecycle commands remain gated.
Existing single-FM callers keep the ordinary profile.

#### R6c. Remote FM service epoch check

OpenSF `GenerationStateManager::PreProcessGenerationUpdateFromFM` orders
the initial lookup against `AddPrimary`. If a remote ordinary FM sends
an update and the local map contains the FM service FT, the
[dual-owner executor](../../crates/libs/fube-ra/src/generation.rs)
returns `CheckingFmReplica`. Its job runs behind earlier work on that
FT and rechecks the source and proposal under the generation lock.
A superseding proposal produces `Rejected` with the new proposal.

As in `GenerationUpdateProcessor`, a closed FT or an equal or older
incoming epoch permits the ordinary LFUM upload. A strictly newer epoch
on a non-closed FT returns `FmReplicaPending` instead. Neither generation
advances and no upload starts. Only an open replica with FMM registration
can start [ForceAbort](../../crates/libs/fube-ra/src/lifecycle.rs).
An unopened or already closing replica does not get another close.
The original check's `resolve` observes the same write after uncertainty.

ForceAbort is not deletion. The committed close requests a dropped
`ReplicaUp` report to FMM. Only a matching FMM acknowledgement of that
report can retire the metadata through this path. Closure does not replay
the generation update: a fresh FM broadcast can now start LFUM without
including the FM service FT, independently of the drop acknowledgement.

The [executor cases](../../crates/libs/fube-ra/tests/entity/fm_epoch.rs)
follow `Test.StateMachine.Rebuild.cpp`'s `FMReplicaDropPositiveTest` and
`FMReplicaDropNegativeTest`, including sender and epoch distinctions.
They add proposal supersession, failed and uncertain writes, duplicate
close prevention and stale report replies. The volatile Primary with the
reserved GUID models the FT decision, not persisted FM service Hosting
or an implementation of FM rebuild.

#### R6d. Live manager routing

The [Node transport](../../crates/libs/fube-node/src/control/wire.rs)
binds a separate `Role::NodeToFmm` / `Role::Fmm` channel for startup
and generation work. A target's configured role must agree with its
generation domain. An ordinary link cannot become a master link when its
generation advances. The master channel does not admit `AddInstance`,
reconfiguration or general node controls.

`Targets::bootstrap_ra` drives one manager's exclusive exchange at a time.
`Ingress::generation_ra` processes the original typed invocation and retains
an [FM epoch check](#r6c-remote-fm-service-epoch-check) across polls.
FMM sends a bodyless update. A rejection goes to the requesting manager,
but the correlated proposal reply still uses the native FM factory actor.
`LfumUploadState` tracks both managers' requests independently and retains
the original executor, manager, source, generation and frozen inventory on retry.

The [TCP cases](../../crates/libs/fube-node/src/control/wire/targets/tests/startup/managers.rs)
use the same Node instance and generation for both scripted managers.
They reconcile separate closed records, complete FMM's upload while FM's
reply is withheld, and reject an ordinary FM acknowledgement on the FMM
channel. A retry cannot switch managers or pick up a changed Node description.
This is Rust transport evidence, not a native FM/FMM deployment. The
existing launchers and `ControlledNode` still use the ordinary FM profile.

#### R6e. Application and Fabric upgrades

The [upgrade coordinator](../../crates/libs/fube-ra/src/upgrade.rs) follows
`Upgrade.UpgradeMessageProcessor.cpp`, `Upgrade.ApplicationUpgrade.cpp`,
`Upgrade.FabricUpgrade.cpp` and `Upgrade.FabricUpgradeStalenessChecker.cpp`.
It orders requests per application or Fabric instance. Stale requests and
duplicates in progress do not start work. A completed duplicate replays its
reply. An equal-instance cancel is acknowledged without cancelling the
current upgrade. A newer cancel can interrupt download, analysis or validation,
but cannot acknowledge cancellation while the upgrade can still close replicas.
A newer application upgrade waits for already-issued version jobs. Fabric
rollback during close requires an FM retry.

Admission captures the committed FT set and the package versions under one
lock. A later create uses the higher requested or accepted package instance.
Hosting downloads just the affected packages. Its analysis identifies which
runtimes to close. Each version update and any close intent share the FT's
commit; a failed write is retryable and an uncertain one retains its ticket.
Application apply waits for required closes, deleted types and outstanding
`ReplicaDown` acknowledgements. A delete-only upgrade needs no download.

For Fabric, Hosting validation decides whether replicas must close. The
executor blocks creates before closing them. Downgrades to code without
deactivation support clear that history after close. Completion requires the
observed Fabric version, not just a successful call. An upgrade originating
from ordinary `NodeUpAck` requests registration again rather than sending a
node upgrade reply. FMM cannot initiate it.

The [transport](../../crates/libs/fube-node/src/control/wire/operations.rs)
hands an original `Incoming` to `process_ra_operation`. Pass each returned
`HostingUpgrade` to the host and call `complete_hosting_upgrade` with the
same attempt and its actual result. The host must honor `is_cancelled`.
Poll `Waiting` with `poll_upgrade`, process `TerminateHosts` against the
listed registrations, and send only a terminal reply via `upgrade_reply`.
The [tests](../../crates/libs/fube-ra/tests/entity/upgrade.rs) script these
dependencies. The RA does not install Fabric binaries, deploy packages,
restart the machine or reopen persisted replicas.

#### R6f. Partition notifications and ServiceBusy

`hosting_partition_status` accepts increasing Hosting sequences per partition.
The [pending lists](../../crates/libs/fube-ra/src/hosting_events.rs) share
one outgoing sequence. Disabled service types precede enabled types, then
partitions. Each `capture_partition_notification` returns the complete
disabled set, including an empty set after the last enable. Retry with a
new sequence until the matching `PartitionNotificationReply` clears the
pending flag, **not** the set. The pinned native FM has no evidenced
counterpart. The [TCP cases](../../crates/libs/fube-node/src/control/wire/targets/tests/startup/operations.rs)
drive that endpoint independently. `ServiceBusy` is a bodyless notification
with no semantic reply or command progress.

#### R6g. Client queries and faults

The [client adapter](../../crates/libs/fube-node/src/control/client.rs)
accepts internal single-node queries, not the gateway's name-based request
or a forwarded/parallel query. The [executor](../../crates/libs/fube-ra/src/operations.rs)
filters committed records by application, optional manifest and partition.
Closed, nondeleted records remain visible as Dropped. Detail work captures
the original FT and runtime acquisition. The caller must query that RAP host;
`detail_reply` rejects a changed owner or a result for another replica.
Host PID, public activation ID and reconfiguration wall time are not
invented when unavailable in the local profile.

`ClientReportFaultRequest` is separate from one-way `RAReportFault`.
It rejects force on a transient fault or ad-hoc service, transient faults
on volatile replicas, wrong replica IDs and invalid non-force states.
Permanent faults use Abort and forced removal uses Obliterate. Retain the
correlated request context and resolve its original ticket before replying.
The response acknowledges the committed decision, not physical disposal.

#### R6h. Health and resource reporting

The [reporting adapter](../../crates/libs/fube-ra/src/reporting.rs) publishes
health only after commit, with distinct stateful replica and stateless
instance identities. `take_health_reports` transfers coalesced properties
to the health sink. Clears have a five-minute TTL. Stuck reconfiguration
reports suppress unchanged progress and clear on phase change. Only an
actual RAP user API failure counts toward role-transition error and restart
thresholds; volatile restart escalation drops the replica.

`report_resources` accepts Resource Monitor samples for exclusive processes
only. It reports memory in MB and CPU rounded up to millionths of a core.
Secondary and stateless loads include the node-specific projection.
The existing `ReportLoad` path validates runtime ownership. Raw samples
are available separately through `take_resource_traces` at the configured
trace interval. The [behavior cases](../../crates/libs/fube-ra/tests/entity/operations.rs)
cover status ordering, request failures, stale detail work, health transitions
and resource accounting. No external Health Manager or Resource Monitor
service is implemented here.

#### R7a. Persisted singleton restart

The [persisted model](../../crates/libs/fube-ra/src/standby_restart.rs)
accepts `transient_fault` on an open, registered replica after node activation.
The caller authenticates the fault against the original runtime. The model
checks the partition, Node incarnation, replica ID and instance. Restart
is neither Drop nor Delete: stop sending Up, issue an identity-only
`ReplicaClose` with no flags and retain the existing replica ID.

* `restart_closes` retries the same lifetime. Close warnings and escalation
  use the existing close policy. Exhaustion requires a committed ForceAbort
  or terminal drop, not a successful restart. After a host-crash error,
  `restart_host_down` requires a separate trusted Hosting notification.
* On successful close, use `submit_stored_reopen` and `poll_reopen`.
  Only the committed instance increment releases the old StandBy Down report
  and new registration work. A veto leaves the increment retryable.
  Uncertainty retains the original ticket.
* The successor requires fresh registration and `StatefulServiceReopen`.
  Success reports StandBy Up, not Ready. A late Down ACK cannot retire
  that Up. Restart does not reset initial upload completion.

See `ReconfigurationAgent.cpp:670–745,3742–3773`, `ReplicaCloseMode.h:45–68,136–168`,
`FailoverUnit.cpp:3815–3830,4916–5003,5372–5418,5472–5542` and
`Test.StateMachine.ReplicaLifecycle.cpp:1970–1975`.

#### R7b. Persisted StandBy Primary promotion

On a reopened persisted 1/1 singleton, `reconfigure_primary` accepts an
ordinary FM `DoReconfiguration` for the exact lifetime, `P/P InBuild Up`,
with the last CC as PC and the next Primary epoch at unchanged data-loss
version. FM supplies intent, not progress or endpoints. Drive
`primary_updates` through `submit_stored_primary` and `poll_primary`.
Each commit releases one retryable [model action](../../crates/libs/fube-ra/src/standby_primary.rs):

| Committed input | `primary_action` |
|---|---|
| FM intent | Retire the StandBy Up obligation and request `ReplicatorGetStatus`. |
| Initialized progress | Enter InBuild and send `UpdateConfiguration` with `CATCH_UP`. |
| Matching catch-up success and endpoints | Record Ready and send `END_RECONFIGURATION`. |
| Matching final success | Clear PC and replay `DoReconfigurationReply` on duplicate intent. |

`primary_completion` checks the epoch, local lifetime, flags and replica
vector. A failed callback leaves its action retryable. A transient fault
can interrupt a committed phase, but cannot replace an unresolved write.
The [lifecycle tests](../../crates/libs/fube-ra/tests/standby/lifecycle.rs)
include repeated restart, close escalation, veto and uncertainty, and
SQLite close/reopen at each of the four commits. Reload preserves the
epoch fence but clears the unfinished singleton role transition, progress,
endpoints and registration. It reports Down StandBy even after final success.

See `Test.StateMachine.Reconfiguration.cpp:131–145`, `FailoverUnit.cpp:624–695,735–820,2358–2405`
and `ReconfigurationAgent.cpp:2142–2237`. This is a serialized RA/store
model with trusted callbacks, not a deployed persisted service, proof
of application-data recovery, or a grant of runtime access.

#### R7c. Persisted Idle and Secondary rebuild

The [destination model](../../crates/libs/fube-ra/src/standby_rebuild.rs)
accepts a local persisted 2/1 singleton partition with an Idle or Secondary
replica and known deactivation history. Supply `StandbyLoad::Rebuild` to
`from_post_fixup` or load a committed record. Before `node_up_ack`, call
`bind_rebuild_primary` with an independently authenticated Primary. The
binding is fixed for the model lifetime and is **not** restored on load.
Use the existing reopen and registration steps, including `submit_stored_reopen`.

`create_replica` checks the bound peer, generation, partition, service,
replica lifetime and epoch. On an open StandBy it proposes a role change
through `ReplicaOpen`, not another `StatefulServiceReopen`. The wire
description is InBuild Idle. The durable transition distinguishes:

| Primary request | Local result |
|---|---|
| `N/I` | Clear PC and take the Primary's deactivation history. |
| `S/S` for a configured Secondary | Save CC as PC if needed, become `S/I`, and keep the old history. |
| `S/S` for an Idle outside the configuration | Stay `N/I` and keep the old history. Do not invent a previous vote. |

Drive `rebuild_updates` through `submit_stored_rebuild` and `poll_rebuild`.
`rebuild_action` exposes only committed work. A matching successful
`rebuild_open_reply` commits the Idle endpoint before `CreateReplicaReply`.
This reply is not proof of completed copy. Reopening retry thresholds
apply; exhaustion commits Abort because the StandBy is already open.

If an available Idle receives `CreateReplica` for a newer Primary epoch,
including an increased data-loss version, restart at the old epoch. Only
a fresh request naming the reopened instance can start the next rebuild.
Forced `Deactivate` likewise initiates Restart, without changing history
or sending a normal `DeactivateReply`.

Local aggregate format 3 extends the format-2 fields with deactivation
epoch and catch-up LSN under the same FT key. It is used only for open
2/1 rebuild destinations and their InDrop transitions. The latter retain
no usable history and resume disposal. Closed tombstones still use format
2. Both shapes require canonical encoding. No other store is migrated.

See `ReconfigurationAgent.cpp:2325–2415,2550–2597`,
`FailoverUnit.cpp:189–305,5150–5179,5220–5355` and
`Test.StateMachine.cpp:6318–6360,6796–6833,6860–6924`.

#### R7d. Persisted Secondary activation

For an `S/S` rebuild, the bound Primary confirms the build with a Ready
`Deactivate`. `deactivate_rebuild` commits the deactivation history and
replies with the local identity, keeping the runtime Idle. A new Idle
instead requires explicit `I/S` admission at the next configuration epoch.
Both paths validate the two members and endpoints before `activate_rebuild`
releases a no-flags RAP `UpdateConfiguration`. Only an exact successful
`rebuild_activation_reply` and final write clear PC and release the Ready
Secondary `ActivateReply`. A duplicate replays committed work. A veto
retains the proposal and an uncertain write retains its original ticket.

The [model and SQLite cases](../../crates/libs/fube-ra/tests/standby/rebuild.rs)
cover both paths, stale identities, retries, data-loss restart, forced
restart and reload without peer adoption. See `FailoverUnit.cpp:878–901,931–997,1028–1100`
and `ReconfigurationAgent.cpp:2617–2680,2773–2848`. The Primary and RAP
are scripted in these cases. [I/S admission](#r7g-persisted-secondary-admission)
and [recovered S/S rebuild](#r7h-persisted-pair-recovery) retain the remote
member across restart; a standalone format-3 destination does not. This does not run a copy,
enable mixed startup for the peer profile or confer runtime access.

#### R7e. Persisted Primary Idle build

`StandbyLoad::BuildPrimary` describes the sole configured member of a
persisted service with target two and minimum one. Pin one destination
Node incarnation with `bind_build_peer` before `node_up_ack`. Reopen the
Primary and complete the [single-member P/P promotion](#r7b-persisted-standby-primary-promotion)
at unchanged sizes. Only the final commit enables `add_replica`. A saved
Primary role, a StandBy Up report or a successful status query is insufficient.

The [Primary model](../../crates/libs/fube-ra/src/standby_build.rs) accepts
an ordinary FM `AddReplica` for an up N/I InBuild target at the exact
stable epoch. Submit `build_updates` via `submit_stored_build` and poll
the original operation with `poll_build`. A veto leaves the proposal
retryable. An uncertain write releases no `build_action` and cannot be
replaced by a second write.

| Committed transition | `build_action` |
|---|---|
| Add accepted | `CreateReplica` with the Primary's catch-up epoch and LSN. |
| Exact successful peer reply | RAP `BuildIdle` for the opened InBuild replica and its replication endpoint. |
| Peer creation failure | Return the error to FM without starting a copy. |
| Exact successful RAP build | `AddReplicaReply` with Ready **Idle**, not a Secondary or a vote. |

Failed RAP builds wait for FM retry. `REReplicaAlreadyExists` first
requires a no-flags `RefreshConfiguration` containing only the configured
Primary. Keep the original Idle alongside that request; the refresh is
not copy completion. Replayed Add requests cannot recreate a Ready Idle.

Local aggregate format 4 stores the Primary, its deactivation history
and at most one remote Idle under the original FT key. On load, validate
the entire row and discard remote Idles as in `UpdateStateOnLocalReplicaDown`.
Do not replay the old copy, removal or FM result. A new Node needs a fresh
peer binding, registration, promotion and FM request.

#### R7f. Persisted Primary Idle removal

`remove_replica` acknowledges absent, still-creating and failed creations
without RAP removal. For an opened, building or Ready Idle, first commit
InDrop, then issue `RemoveIdle` for the actual opened instance. A late
build success cannot override removal. Only a matching successful removal
and its final commit release `RemoveReplicaReply`. An FM Add for a higher
instance of the same replica ID first retires the predecessor; FM must
retry to create the successor. Neither removal nor a retry proves disposal
on the destination.

The [paired model and SQLite cases](../../crates/libs/fube-ra/tests/standby/build.rs)
use the actual destination `CreateReplica` handler with scripted Hosting
and RAP results. They cover failed and uncertain commits, duplicate control,
stale callbacks, higher instances and reload during build, Ready Idle and
removal. See `ReconfigurationAgent.cpp:1848–2140,2850–2938,4027–4150`,
`FailoverUnit.cpp:315–364,427–518,5592–5608` and `Test.StateMachine.cpp:5575–5615`.
This is not a deployed copy or persisted multi-member configuration.

#### R7g. Persisted Secondary admission

A committed Ready Idle joins the 2/1 configuration only on an explicit FM
`DoReconfiguration` for `P/P` and `I/S`. The [admission checks](../../crates/libs/fube-ra/src/standby_membership.rs)
require the same owners and service, the stable epoch as PC and exactly
one configuration increment without a Primary or data-loss change. FM
may omit progress and endpoints but cannot replace the committed values.

| Committed boundary | Next action |
|---|---|
| Primary accepts admission | Retire the Idle slot. Send RAP `CATCH_UP` with both members, without a new `GetStatus`. |
| Primary completes catch-up | Set IC to CC and send `Activate` with the existing deactivation history. |
| Destination accepts `Activate` | Send the no-flags RAP configuration. Clear PC and reply to the Primary only after successful completion commits. |
| Primary accepts the exact peer `ActivateReply` | Send RAP `END_RECONFIGURATION`. |
| Primary commits successful END | Clear PC and IC and release the two-member FM reply. |

Format 5 stores the local aggregate, the other configured member, the
intermediate epoch and deactivation history. In this profile IC roles equal
CC roles when IC is set. Unlike a format-4 Idle, the remote member survives
local restart. `ReplicaUp` reports the local StandBy first and the remote
member second. Each node reports only its own committed configuration,
which can differ while activation is in flight. Reload never replays
work, binds a peer or permits singleton promotion of the pair.

The [paired tests](../../crates/libs/fube-ra/tests/standby/membership.rs)
exercise both RA handlers, failed and uncertain writes and SQLite reload
at five transition boundaries. See `Test.StateMachine.cpp:5397–5419` and
`FailoverUnit.cpp:959–997,2716–2825,4015–4121,5592–5608`. Hosting and RAP
remain scripted; resuming a recovered pair needs fresh FM and peer control.

#### R7h. Persisted pair recovery

The [paired recovery model](../../crates/libs/fube-ra/src/standby_recovery.rs)
starts from stable format-5 P/S membership. Both replicas must reopen and
register. On each side call `bind_recovery_peer` with the independently
authenticated StandBy peer: same node ID, replica ID, role and package,
non-regressing node incarnation and **higher** replica instance. Neither
the saved remote description nor binding alone initiates a rebuild.

1. FM sends `DoReconfiguration` to the previous Primary for `P/P` and
   `S/S` InBuild Up, with the last CC as PC and the next Primary epoch
   without data loss. Commit the intent before querying local RAP status.
   The model serializes local status and peer `GetLSN`. The Secondary
   commits its epoch before querying RAP and returning progress.
2. Require matching deactivation history and both last LSNs at or above
   the saved catch-up LSN. If the Secondary is ahead, commit a redirect
   and return `ChangeConfiguration` with **only** its LSNs. Otherwise
   commit the local InBuild transition and issue `CATCH_UP`. Success
   records the new Primary endpoints, catch-up history and IC.
3. `CreateReplica` opens the Secondary as `S/I`. Its reply supplies the
   new Idle endpoint for RAP `BuildIdle`, not a completed build. After
   build success send `Deactivate` with a Ready `S/S` description. The
   destination commits the new history, then replies. `Activate` still
   requires the destination's RAP role change and durable completion.
   The Primary waits for that reply and a committed END before replying to FM.

The existing Primary and rebuild submit/poll APIs own the writes. Format 5
keeps the same layout. During destination deactivation the saved roles are
`S/S/I` (PC/IC/CC): the intermediate vote is Secondary while the runtime
is still Idle. On reload both sides report their own committed roles, not
pending work, saved LSNs or registrations. The replica-only binding requires
a stable pair; interrupted pairs need [both reports](#r7j-interrupted-pair-recovery).

The [paired cases](../../crates/libs/fube-ra/tests/standby/pair.rs) cover
SQLite restart, redirect, interruption after deactivation, successful
completion, transient restart and failed or uncertain writes. See
`FailoverUnit.cpp:624–695,2094–2156,2204–2299,2360–2489,2596–2694,4153–4191`.
The model does not execute a real copy, select a replacement on FM's
behalf, recover a missing member or grant application access.

#### R7i. Persisted candidate redirect

After R7h returns `ChangeConfiguration`, FM can send a new
`DoReconfiguration` to the recovered Secondary. For `e0/e1` in the first
round, require `e0/e2` with exactly one more Primary epoch increment,
unchanged data-loss version, the same two reopened lifetimes and InBuild
`S/P` and `P/S` roles. FM may omit the selected LSNs or echo the exact
earlier answer. Neither supplies progress for `e2`.

The [new candidate](../../crates/libs/fube-ra/src/standby_recovery.rs)
retires its earlier `GetLSNReply` and commits the new intent before RAP
status. The former Primary accepts the new `GetLSN` only from the bound
peer after committing its redirect. It retires that redirect, keeps the
original PC and commits `e2` before querying RAP. Each side retains its
original write through uncertainty. No stale `e1` completion can advance
the new round.

If the former Primary is now ahead, return another `ChangeConfiguration`
with only its progress and restore CC roles to PC. Otherwise the new
Primary catches up and rebuilds the former Primary. The latter moves
through `P/N/I` on creation, `P/S/I` on deactivation and `P/N/S` while
RAP activation is pending. Only the committed peer reply and final END
allow FM completion. Formats 5 and 6 preserve these roles for reporting, not
resumption of a partially completed round.

The [paired tests](../../crates/libs/fube-ra/tests/standby/redirect.rs)
cover stale intent and status, veto and uncertainty, redirect back and
SQLite reload before and after role reversal. See FM
`FailoverUnitMessageProcessor.cpp:529–659`, `FailoverUnit.cpp:878–895`
and RA `FailoverUnit.cpp:189–225,624–695,3427–3441,3543–3578,4153–4191`,
`Test.StateMachine.cpp:7922–7947`. [R7m](#r7m-repeated-redirects-and-recovery)
extends this exchange without an automatic failover loop.

#### R7j. Interrupted pair recovery

After both replicas reopen, call `bind_interrupted_peer` on each side
with the other node's independently authenticated StandBy `FailoverUnitInfo`.
The [membership checks](../../crates/libs/fube-ra/src/standby_membership.rs)
compare the two reports: same service, partition and CC, reciprocal node
and replica identities, matching package versions and one replica-instance
increment per side. The old remote description cannot authorize a route.
Neither reload nor binding dispatches work.

For ordinary recovery FM must explicitly request `P/P` and `S/S` InBuild Up for the reopened
instances at the next Primary epoch without data loss. The reports
determine which previous configuration (PC) the model will accept:

| Committed state at interruption | PC for the new round |
|---|---|
| Both replicas entered the first recovery but catch-up has not committed | Keep the original PC. The unfinished CC only fences the epoch. |
| Primary committed catch-up but still lists the peer InBuild | Keep the original PC. Use [R7k](#r7k-unequal-deactivation-histories) to distinguish a pending deactivation from a lost acknowledgment. |
| Both committed deactivation, or the destination has started but not completed RAP activation | Keep the original PC. An `S/S/I` destination retains its intermediate vote through `GetLSN`; its Idle runtime still needs a fresh build. |
| Secondary cleared PC on successful activation; Primary still reports IC equal to CC | Use the activated CC as the new PC. This covers admission, ordinary recovery and redirected promotion before final END. |

The Primary clears its old IC when committing the new FM intent. Both
nodes query fresh progress and verify the expected deactivation histories.
No prior status, build, activation or END completion is replayed. The
[paired cases](../../crates/libs/fube-ra/tests/standby/interrupted.rs)
exercise SQLite restart windows and an uncertain PC replacement.
This is a bounded RA model, not FM report collection or quorum selection.

See RA `FailoverUnit.cpp:624–645,931–970,1737–1752,3427–3441`,
`Test.StateMachine.Rebuild.cpp:176–186` and FM
`InBuildFailoverUnit.cpp:177–209,479–521,634–640`,
`ReconfigurationTask.cpp:325–354`.

#### R7k. Unequal deactivation histories

In the first `P/P` and `S/S` recovery round, Primary catch-up can commit
before the destination receives `CreateReplica` or commits `Deactivate`.
The Primary's local [format 6 record](../../crates/libs/fube-ra/src/storage_load.rs)
adds the peer's last confirmed deactivation epoch and catch-up LSN to
format 5. The row returns to format 5 when the Primary commits the
deactivation reply or commits a new FM intent with evidence of shared
history. Older format-5 records still load,
but cannot establish a missing prior history.

After restart, both StandBy reports must agree on the original PC and
the interrupted CC. The Primary reports IC equal to CC and an InBuild
peer. The destination's report distinguishes two cases:

| Destination evidence | Selection after fresh status and `GetLSN` |
|---|---|
| No IC, local `S/N/S` or `S/N/I`, remote Primary InBuild | Require the exact prior history. The newer completed Primary epoch wins even if the peer reports a larger LSN. Rebuild the peer before activation. |
| `S/S/I`, IC equal to CC, remote Primary Ready | `Deactivate` committed but its acknowledgment was lost. Require the new history on both replicas and compare their last LSNs normally. |

Each replica must have reached its own catch-up LSN. The older tail
is not evidence of committed progress in the newer epoch. Only this
unequal-history case permits `CreateReplica` below the peer's reported
tail, never below its confirmed catch-up LSN. The build and deactivation
commits still gate activation and END. This model does not execute the
copy or reconcile application data.

The [paired cases](../../crates/libs/fube-ra/tests/standby/interrupted.rs)
hold LSNs fixed across the deactivation boundary and check that neither
catch-up nor redirect escapes an uncertain selection write. See
`FailoverUnit.cpp:735–820,1967–2025,2094–2156,2178–2201`.

#### R7l. Interrupted redirected builds

When FM has redirected the build, the candidate was the **Secondary in PC**.
Before `CreateReplica` both reopened replicas can report a current Primary
role. The [report comparison](../../crates/libs/fube-ra/src/standby_membership.rs)
requires exactly one consistent assignment of candidate and destination,
using reciprocal identities, PC votes, IC and the saved peer states.
Neither a single Primary role nor a saved route proves ownership.

| Former Primary's local PC/IC/CC | Recovery after both reopen at the same CC |
|---|---|
| `P/N/P` before creation, `P/N/I` during open or build | Keep PC. If the candidate has committed catch-up, check the former Primary against its own earlier history, not the candidate's new one. |
| `P/S/I` with IC equal to CC | Deactivation committed, even if the reply was lost. Compare fresh progress against the shared history; a higher tail can redirect back. |
| `P/N/S` awaiting RAP activation | Keep PC and shared history. Do not replay the old activation. |
| `N/N/S` after activation | The activated CC supplies the next PC, even if the candidate never committed END. |

While PC is retained, FM must request `S/P` and `P/S` to continue with
the redirected candidate. A fresh `GetLSN` advances the destination's
epoch without rewriting its votes. See RA `FailoverUnit.cpp:189–225,624–645,931–970,3427–3441`
and FM `InBuildFailoverUnit.cpp:177–209,479–521,634–640`.

#### R7m. Repeated redirects and recovery

Each `ChangeConfiguration` advertises only the selected peer's progress.
The sender restores CC roles to PC. The next candidate must have answered
the previous query; it accepts a new FM intent for exactly one more
Primary increment, unchanged data-loss version and the original voters.
FM may echo that answer or omit it. Neither replaces the new status and
`GetLSN` exchange. The sender accepts the next query only after committing
its redirect. See FM `FailoverUnitMessageProcessor.cpp:529–659`,
`FailoverUnit.cpp:878–895` and RA `FailoverUnit.cpp:3543–3578,4153–4191`.

Format 6 retains the peer's **last confirmed** history across new attempts
until deactivation is confirmed. A second local catch-up cannot substitute
its own previous LSN for the peer's floor. A retained destination IC from
an earlier round is not confirmation for the current one.

The [redirect cases](../../crates/libs/fube-ra/tests/standby/redirect.rs)
alternate candidates through five FM epochs. The
[interruption matrix](../../crates/libs/fube-ra/tests/standby/interrupted.rs)
reopens SQLite at admission END and nine boundaries for each candidate,
including pending Idle open and build. Separate cases repeat host loss
with and without a lost deactivation acknowledgment.

#### R7n. Model qualification

R7 is complete for the serialized RA/store model: persisted singleton
restart and promotion, 2/1 build, removal, admission and FM-directed
recovery with both members present. Committed state controls publication;
reload restores neither pending work nor serving authority. The paired
restart cases require matching CC and one instance increment on each
side. Missing members, divergent CCs and data-loss selection are outside
this model.

The OpenSF comparisons and scripted Hosting, RAP and peer outcomes are
not native handler interoperability, power-loss testing or proof of
application-data recovery.

#### R8a. Fresh local persisted Primary

The [opt-in Hosting profile](HostingLocalActivation.md#fresh-local-persisted-primary)
admits `OpenLocalPrimary` only for a fresh persisted singleton. The manifest,
digested type, Node and RA must agree on persistence and target/minimum 1/1.
Registration is not readiness. The normal committed Open path binds the
original runtime and sends `ReplicaOpen`; the application constructs its
own transactional replicator. Neither FM `AddPrimary` nor peer creation
acquires this capability.

OpenSF `ra/FailoverUnit.cpp:4760-4779,5472-5513,5592-5624` distinguishes
Close from Drop. Ordinary persisted Close sends only replica identity and
no flags. Successful Close or loss of the opened host commits Down StandBy,
not a tombstone. `Phase::Ready` denotes an open FT here, **not** a serving
replica. The same replica ID and instance survive without endpoints, runtime
or progress. As in `ra/ServiceTypeRegistrationWrapper.cpp:128-147`, Down
releases registration but retains package usage. Terminal Node teardown
returns that exact acquisition once; it does not acknowledge an FM report.

The [live fixture](../../crates/samples/rust-txn-app/tests/persisted_singleton.rs)
commits a TStore value through the application's public endpoint and reads it
back before Close. It verifies that the KTL container survives physical host
cleanup and that SQLite reload produces a Down StandBy inventory entry. It
does **not** reopen application data or prove crash recovery.

#### R8b. Live persisted Restart

The same ExeHost can report a transient fault on the exact registered
lifetime. As in [R7a](#r7a-persisted-singleton-restart), Restart is an
in-memory close intent. It sends identity-only `ReplicaClose` with no
Drop or Abort flags. It cannot be requested as an ordinary local Close or
loaded as a durable close mode. A RAP crash error alone is not a Hosting
exit. Confirmed host loss leaves the local profile Down, without launching
another process.

Only a matching successful Close and the **committed instance increment**
release the old registration, the previous StandBy Down observation and
the next lookup. The new registration reuses the original package usage.
A definite busy store refusal can retry the retained completion; uncertainty
holds the original ticket. Until `StatefulServiceReopenReply` succeeds,
LFUM reports the previous instance Down even after registration (OpenSF
`ra/FailoverUnit.cpp::TryGetConfigurationInternal`). Reopen uses the existing
replica registration policy and `Reopening` retry thresholds. An ordinary
Open reply, a stale lifetime or mismatched retry flags cannot complete it.

The [live restart case](../../crates/samples/rust-txn-app/tests/persisted_singleton.rs)
recovers the committed TStore marker and version through rebuild or replay
notifications in `OpenMode::Existing`. The process and replica ID stay the
same. StandBy Up has a replication endpoint but no service endpoint; RAP
denies both read and write access. This is not an FM report ACK, promotion,
Node restart, or process-crash recovery.

#### R8c. Live singleton promotion

After R8b, only an ordinary FM `DoReconfiguration` for the exact reopened
lifetime and current generation can initiate promotion. The [live handler](../../crates/libs/fube-ra/src/persisted_primary.rs)
shares the [R7b](#r7b-persisted-standby-primary-promotion) intent and
progress checks. Keep the original FM vector for exact retries, separate
from the local descriptions built from RAP results. The previous epoch
must equal the committed epoch, the new configuration number advances by
`0x1_0000_0001`, and the data-loss number cannot change.

1. Commit the P/P intent before `ReplicatorGetStatus`. Do not update the
   replicator epoch while sampling StandBy progress.
2. Commit the initialized progress and InBuild state before the singleton
   `UpdateConfiguration(CATCH_UP)`. Acknowledge the matching RAP endpoint
   notification without treating it as a configuration completion.
3. Commit catch-up success and the actual endpoints before issuing
   `END_RECONFIGURATION`. RAP controls partition access, not the RA phase
   or the presence of a service address.
4. Commit final success and clear the previous configuration before releasing
   `DoReconfigurationReply`. Exact retries replay the committed action or
   final result. A new Restart invalidates the old promotion.

The [executor cases](../../crates/libs/fube-ra/tests/entity/fault.rs)
hold each write and exercise stale completions, an uncertain final commit
and persisted role-failure escalation. The [transactional fixture](../../crates/samples/rust-txn-app/tests/persisted_singleton.rs)
submits a native-shaped FM message through configured ingress. After a
busy catch-up write it observes `ReconfigurationPending` for writes, then
reads the recovered TStore value and commits another write after promotion.
It replays the FM request without another role change. This is a real
application and RAP with a fixture FM, not a deployed FM or an election.

#### R8d. Live persisted Idle build

The [persisted pair profile](HostingLocalActivation.md#persisted-pair-build)
starts with one voting member at target/minimum 2/1. The original Node
incarnations are bound before opening. As in [R7e](#r7e-persisted-primary-idle-build),
only a completed single-member promotion enables `AddReplica`. Neither
opening a Primary nor discovering a peer requests a build. The ordinary
FM must name the exact up N/I InBuild replica at the stable epoch and
current generation.

The [live peer handler](../../crates/libs/fube-ra/src/peer.rs) commits the
Primary's Idle slot before issuing `CreateReplica` with the catch-up epoch
and LSN. The destination opens a new persisted Idle through Hosting and RAP.
Its reply proves only local Open. The Primary commits the exact InBuild
replication endpoint before RAP `ReplicatorBuildIdleReplica`, and commits
successful copy before returning a Ready **Idle** `AddReplicaReply`.
It replays the result on the same FM request without another copy. Failed
builds wait for FM retry. `REReplicaAlreadyExists` requires a no-flags
Primary-only configuration refresh and another FM request, not an inferred
successful build.

Both Nodes use the existing [aggregate encodings](../../crates/libs/fube-ra/src/storage_load.rs):
format 3 retains the Idle's deactivation history, and format 4 records the
Primary's history and at most one remote Idle. Reload discards the remote
session; a stored endpoint never authorizes an automatic build.

The [two-process fixture](../../crates/samples/rust-txn-app/tests/persisted_singleton/pair.rs)
uses codec-backed FM and peer ingress with real application IPC and data
transport, independent SQLite stores and separate KTL directories. It
checks the copied TStore markers and versions through rebuild/replay
notifications, not a client read on the Idle. The Idle has no service
endpoint or vote, and its partition denies reads and writes. These are
fixture control messages, not deployed FM or Federation interoperability.

#### R8e. Live Secondary admission

Copy completion is not a membership decision. The original FM must submit
`DoReconfiguration` for the promoted P/P and the exact Ready Idle as I/S.
The [shared admission check](../../crates/libs/fube-ra/src/standby_membership.rs)
requires the prior CC as PC and a single configuration increment without a
Primary or data-loss change. Retain the FM vector for exact replay, but use
the committed endpoints and progress for RAP and peer messages.

The [live handlers](../../crates/libs/fube-ra/src/reconfiguration.rs) follow
the [R7g sequence](#r7g-persisted-secondary-admission). Each transition
commits before releasing its action:

1. The Primary retires the Idle slot and sends two-member `CATCH_UP`.
   Matching success sets IC to CC and releases `Activate` with the original
   deactivation history. There is no new Primary election or status query.
2. The bound destination validates the source, generation, history and
   replica descriptions, then sends a no-flags RAP configuration. Only
   committed success clears PC and releases `ActivateReply`.
3. The Primary requires the exact stable Secondary reply before sending
   `END_RECONFIGURATION`. The final commit clears PC and IC and releases
   the two-member FM reply. Duplicate requests replay the current action
   or completed reply, not the copy.

Both SQLite stores use format 5 from their respective admission commits.
Unlike remote Idles, configured peers survive ordinary Close and reload.
Neither saved addresses nor progress grant authority to a new runtime.
The [paired executor cases](../../crates/libs/fube-ra/tests/entity/persisted_build.rs)
hold both owners' writes and reject stale history and acknowledgments.
The [live fixture](../../crates/samples/rust-txn-app/tests/persisted_singleton/pair.rs)
observes a new Primary commit at the same version on the active Secondary,
which still rejects client writes. Both cleanly stopped Nodes reload their
own StandBy and the other configured member. This is not crash recovery.

#### R8f. Singleton app-host crash

The [process fixture](../../crates/samples/rust-txn-app/tests/persisted_singleton/crash.rs)
kills the 1/1 Primary ExeHost after a TStore commit, without a service
Close. The surviving supervisor observes exit and RA commits Down StandBy.
Neither observation alone transfers ownership. [Hosting](HostingLocalActivation.md#persisted-singleton-host-replacement)
must retire IPC, drain the process group, reap its leader and release usage.
The original executor must shut down and SQLite must be exclusively reopened.

The [restart binding](../../crates/libs/fube-ra/src/restart.rs) compares
the entire stored FT with the retired one **before** writing the new Node
incarnation or fixing up inventory. An activated `NodeUpAck` from the
surviving ordinary FM at the bound generation proposes a replica instance
increment (OpenSF `ra/FailoverUnit.cpp:3795-3866,3935-3946`). Commit it
before launching the fresh host. Registration drives `StatefulServiceReopen`
on the original KTL directory, not a new Primary Open.

The replacement denies client reads and writes until a new [R8c promotion](#r8c-live-singleton-promotion)
for the new Node and replica instances. The fixture then reads the original
commit version and writes another value. This is an embedded supervisor and
fixture FM, not a deployed initial `ReplicaUp` exchange, independent Node
process crash, escaped-descendant recovery or power-loss qualification.

#### R8g. Configured pair app-host crashes

The [paired crash case](../../crates/samples/rust-txn-app/tests/persisted_singleton/crash.rs)
kills both ExeHosts after observing a new replicated TStore commit on the
active Secondary. Each surviving supervisor independently fences its own
host, reloads its bound SQLite store and follows [R8f](#r8f-singleton-app-host-crash)
through activated `NodeUpAck` and `StatefulServiceReopen`. Both new hosts
recover the same commit version from their own KTL storage.

The [handoff](../../crates/libs/fube-ra/src/restart.rs) in R8g accepts stable
format-5 P/S membership, not a copied Idle or interrupted admission.
[R8l](#r8l-interrupted-live-progress) adds a separate interrupted case.
Each side retains its CC and last Primary deactivation history. Only the
local replica advances to a new incarnation and StandBy Up with a fresh
replication endpoint. The saved remote Ready description is historical:
it has no endpoints or progress and cannot select a route.

After a generation update, each ordinary-FM LFUM inventory distinguishes
the new local StandBy from the old remote member. The trusted fixture
supplies the authenticated source separately from that inventory to
[`bind_persisted_recovery_peer`](../../crates/libs/fube-ra/src/standby_recovery.rs)
on the opposite Node. Both directions check the FM generation, partition,
service, stable roles and advancing Node and replica instances. This is
local composition, not an RA-to-RA LFUM message. Binding neither rewrites
CC nor initiates a build. Singleton promotion remains invalid, and both
hosts deny client reads and writes.

#### R8h. Live pair progress

The [live executor](../../crates/libs/fube-ra/src/live_recovery.rs) retains
the bound StandBy description separately from the saved CC. Only ordinary
FM `DoReconfiguration` for the two fresh P/P and S/S InBuild lifetimes,
the last CC as PC, and one Primary epoch increment without data loss starts
the round. The binding is scoped to the local replica instance and FM
generation. Neither FM nor LFUM supplies progress.

1. The candidate commits the proposed configuration before querying RAP
   with `ReplicatorGetStatus`. As in [R7h](#r7h-persisted-pair-recovery),
   the fixture serializes that status and the identity-only peer `GetLSN`.
2. The destination commits the epoch and peer incarnation before its own
   RAP status query. It returns progress and its deactivation history.
   A repeated `GetLSN` replays the answer without resampling the log.
3. Require the exact peer, epoch and history and both last LSNs at or above
   the catch-up floor. Commit the decision before releasing either the
   `ChangeConfiguration` redirect (only the ahead peer's progress) or
   the Phase 2 work. A redirect is not permission to promote the peer.

**Phase 2 cannot serialize rebuild behind catch-up.** The scripted R7h
model supplies a successful catch-up completion before `CreateReplica`.
In a real 2/1 pair, the InBuild Secondary counts toward the write quorum
but cannot vote yet. OpenSF `ra/FailoverUnit.cpp:2272-2300,2437-2489,3667-3740`
resends replica lifecycle work alongside `UpdateConfiguration(CATCH_UP)`.
The live candidate therefore issues both that RAP update and S/S
`CreateReplica` with the **existing** deactivation history. It does not
publish a new catch-up LSN, finish reconfiguration or grant writes.

The [process cases](../../crates/samples/rust-txn-app/tests/persisted_singleton/crash.rs)
exercise both real status calls, stale history rejection and lost-answer
replay. Actual recovered progress reaches Phase 2 with writes pending.
A separate case scripts a higher last LSN in the peer reply to check
redirect and exact FM retry, not divergent KTL logs.

#### R8i. Live rebuild during catch-up

The [live rebuild handler](../../crates/libs/fube-ra/src/live_rebuild.rs)
keeps the original 2/1 configuration and both reopened lifetimes. Unlike
fresh Idle creation, the destination already has an open service and
replicator. `CreateReplica` must match the bound candidate, S/S identity,
epoch and pre-catch-up deactivation history after `GetLSN`. The destination
commits S/I before RAP `ReplicaOpen` resumes the Idle role. Only its
committed success releases `CreateReplicaReply`.

1. The candidate commits the Idle reply before `ReplicatorBuildIdleReplica`.
   Copy success leaves the peer InBuild. The Phase 2 `Deactivate` advertises
   that peer as Ready **only in the message**, with the existing history.
2. The destination commits S/S/I (PC/IC/CC) and replies with identity only.
   Only that acknowledgment lets the candidate commit Ready S/S and send
   a no-flags configuration refresh while the original catch-up waits.
3. The refresh reply must match the Ready vector. The `CATCH_UP` reply must
   match its own invocation and actual candidate progress. Either can arrive
   first. Only after both succeed does the candidate commit its Primary
   endpoints, IC and new catch-up history and send Phase 3 `Deactivate`.
   Format 6 retains the peer's previous history until confirmation.

See OpenSF `ra/FailoverUnit.cpp:400-511,736-818,1174-1199,2596-2638` and
`ra/ReconfigurationAgent.cpp:2369-2398,2614-2679`. The
[process fixture](../../crates/samples/rust-txn-app/tests/persisted_singleton/crash.rs)
loses and replays both peer replies without a second Open or build, checks
that both applications still reject writes and reloads both SQLite
inventories. The destination remains Idle; there is no final FM reply.

#### R8j. Recovered pair activation

The [live activation handler](../../crates/libs/fube-ra/src/live_activation.rs)
finishes the first recovery round when the original Primary wins. It
keeps the initial FM request separate from the Ready configuration built
from the reopened replicas and RAP results.

1. Phase 3 `Deactivate` carries the new Primary history and endpoints.
   The destination checks the same owners, epoch and selected last LSN,
   commits that history and replies while still Idle.
2. `DeactivateReply` identifies the replica but does not echo history.
   A delayed Phase 2 reply can therefore release `Activate`. It cannot
   release End. If `Activate` overtakes Phase 3, the destination validates
   and installs the same new history with its S/S transition before the
   no-flags RAP role update. A later `Deactivate` cannot undo activation.
3. Only matching RAP success commits stable Secondary membership and
   releases `ActivateReply`. The candidate retains the unconfirmed peer
   history until this exact reply. It then commits the transition to End
   before issuing `END_RECONFIGURATION`. Only successful End and the final
   stable membership commit release `DoReconfigurationReply`. Exact retries
   replay the pending action or committed result.

See OpenSF `ra/FailoverUnit.cpp:878-900,1199-1254,2703-2825` and
`ra/ReconfigurationAgent.cpp:2646-2679,2770-2836`. The [process cases](../../crates/samples/rust-txn-app/tests/persisted_singleton/activation.rs)
exercise both acknowledgment orders, lost replies and stale inputs. The
recovered Primary reads the pre-crash TStore version and commits a new
write. Its ActiveSecondary observes the same version and still refuses
client writes. Both SQLite inventories reload stable P/S roles without
previous or intermediate membership. This is app-host recovery with the
original supervising processes and a fixture FM, not deployed Node restart.

#### R8k. Live candidate redirect

The [live executor](../../crates/libs/fube-ra/src/live_recovery.rs) follows
the [R7i selection rules](#r7i-persisted-candidate-redirect). After answering
`GetLSN`, the reopened Secondary can accept a new ordinary-FM
`DoReconfiguration` for S/P and P/S. Keep the original PC, both bound
lifetimes and the data-loss version. Advance CC by exactly one Primary
increment. FM can omit progress or echo the exact earlier answer; neither
replaces a new RAP status query.

The new candidate commits the intent before sampling status. Only after
committing `ChangeConfiguration` can the former candidate accept the
next `GetLSN` from its bound peer. It retains its PC roles and history,
commits the new epoch and samples RAP again. If it is now ahead, report
only its progress in another `ChangeConfiguration` using the attempted
CC roles, even though the stored roles reverted to PC.

Otherwise the new Primary rebuilds its P/S peer during catch-up. The
former Primary goes through `P/N/I` on Idle open and `P/S/I` on Phase 2
confirmation, still on old history. The same refresh, catch-up, activation
and End barriers apply as in R8i and R8j.

The [process cases](../../crates/samples/rust-txn-app/tests/persisted_singleton/pair.rs)
script higher peer LSNs on the wire for one redirect or a redirect back.
They use real RAP progress for the winning round, replicate a new TStore
write and reload both stable SQLite memberships. They do not establish
recovery from divergent logs or a crash during the reconfiguration.

#### R8l. Interrupted live progress

The [process fixture](../../crates/samples/rust-txn-app/tests/persisted_singleton/crash.rs)
withholds `GetLSNReply` after both reopened hosts have sampled progress.
It kills both apps again and repeats the fenced handoff on each Node.
For original PC `e0` and unfinished CC `e1`, each SQLite record retains
`e0/e1`, P/P and S/S roles, the InBuild peer and the pre-round deactivation
history. Neither the pending query nor the frozen answer survives.

As in [R7j](#r7j-interrupted-pair-recovery), the two inventories must agree
before a new round. Each Node checks its own committed view against the
other's authenticated LFUM report: same service, PC and CC, no IC, matching
roles, and reciprocal identities with newer Nodes and exactly one replica
instance increment. The saved peer has no endpoints or progress. Binding
does not issue work or grant access.

Only a new ordinary-FM request for the fresh owners at `e0/e2` starts
progress selection. Reusing `e1` or installing it as PC is rejected.
Both hosts query RAP again before rebuild, activation and End. The new
Primary reads the pre-crash value and replicates another write. This case
does not cover different CCs at interruption, a partially built Idle,
unequal histories or loss of the supervising processes.

#### R8m. Interrupted Idle rebuild

The [paired cases](../../crates/samples/rust-txn-app/tests/persisted_singleton/pair.rs)
kill both app hosts after Idle open with `CreateReplicaReply` withheld,
or after copy with Phase 2 `Deactivate` withheld. Neither side has
committed IC or new catch-up history. The candidate still lists an
InBuild S/S peer. The destination reopens as StandBy and reports S/N/I
(PC/IC/CC), not an active Secondary. The [binding checks](../../crates/libs/fube-ra/src/standby_recovery.rs)
accept this difference only for the original Secondary with the same PC
vote and the reciprocal fresh lifetimes required by R8l.

FM must request S/S InBuild, not Idle. The [live selection](../../crates/libs/fube-ra/src/live_recovery.rs)
checks the first `GetLSNReply` against the actual reopened S/I role.
If the peer later becomes a candidate and redirects back, it has reverted
to its PC role and the next query requires S/S instead. Neither a previous
copy nor a delayed message can confirm the new build. Both paths repeat
status, copy, deactivation, activation and End before a new write replicates.
The redirect-back case scripts peer progress as in R8k. Mid-copy log
recovery and interrupted redirected builds are not qualified here.

#### R8n. Lost Phase 2 Deactivate reply

Both app hosts can be lost after the destination commits Phase 2
`Deactivate` but before the candidate receives `DeactivateReply`.
The candidate still lists its peer InBuild and has no IC. The destination
reports S/S/I (PC/IC/CC), with a P/P/P peer. Its intermediate vote records
the completed deactivation, not a successful catch-up. Both sides still
have the original deactivation history.

The [live RA](../../crates/libs/fube-ra/src/live_recovery.rs) reconstructs
the intermediate roles from the saved membership on reopen. A new FM
request retains PC. The next `GetLSN` advances CC without advancing IC.
The [membership checks](../../crates/libs/fube-ra/src/standby_membership.rs)
require IC to be a whole Primary increment above PC, no later than CC,
with unchanged data-loss version. Only another successful build and
Phase 2 `Deactivate` replace the destination's intermediate vote. An old
reply cannot release the new Ready-vector refresh.

The [process cases](../../crates/samples/rust-txn-app/tests/persisted_singleton/pair.rs)
withhold the reply and also repeat host loss during the next progress
round. Both recover through fresh FM intent, status, copy, activation,
End and a replicated TStore write. These cases cover the original
Primary and Secondary, not a redirected build or unequal histories.

#### R8o. Interrupted Ready refresh

The [live report comparison](../../crates/libs/fube-ra/src/standby_membership.rs)
accounts for the ordering difference from R7: copy and a Phase 2 vote
precede catch-up. With no candidate IC, a Ready peer requires the
destination's matching IC at CC, local Idle with a Secondary vote and
an InBuild Primary. The same vote is valid opposite an InBuild peer if
the reply was lost. An earlier IC is not evidence for a Ready peer.

The [fixture](../../crates/samples/rust-txn-app/tests/persisted_singleton/crash.rs)
stops pumping Node dispatch after the acknowledgment commits but before
the Ready refresh reaches RAP. The old history survives. One successful
RAP result alone is also memory-only; the [barrier test](../../crates/libs/fube-ra/src/live_rebuild.rs)
exercises both orders. A fresh round starts with two InBuild descriptions.

#### R8p. Live unequal histories

After **both** RAP results commit, the candidate reports IC at CC and a
Ready peer. The destination's view of the candidate distinguishes a
missing Phase 3 message from a missing reply:

| Destination report | Required history on the next `GetLSNReply` |
|---|---|
| Idle, IC at CC, Primary InBuild | The candidate's format-6 record must supply the exact older peer history. |
| Idle, IC at CC, Primary Ready | Phase 3 committed. Require the candidate's new history, even if it never received the acknowledgment. |

Both last LSNs must reach their own catch-up floors. Only the latest
completed Primary epoch competes on LSN. The same scripted higher wire
tail therefore loses in the first case and can redirect in the second.
The [live rebuild](../../crates/libs/fube-ra/src/live_rebuild.rs) sends the
candidate's **prior** catch-up history in `CreateReplica` and Phase 2
`Deactivate`. For unequal histories the epoch must match the destination's
saved vote, and the LSN cannot regress or exceed the candidate's selected
progress. Open and copy do not install it. The destination commits it on
matching deactivation; only the reply confirms it on the candidate.
The next catch-up records this confirmed floor before advancing again.
See OpenSF `ra/FailoverUnit.cpp:878-900,1989-2025,2410-2480`.

#### R8q. Interrupted activation

An undelivered `Activate` leaves the destination Idle with its Phase 3
vote. A committed Activate awaiting RAP instead leaves it Secondary with
no IC but the original PC. Both retain the old PC for fresh FM selection.
Neither an identity-only `DeactivateReply` nor a pending role change
proves activation. A new owner cannot replay the old role callback.

#### R8r. Interrupted End

Only successful Secondary activation clears its PC. When that stable
report meets the candidate's matching IC and Ready vector, the shared
CC becomes the new PC. This covers a lost `ActivateReply`, a pending
`END_RECONFIGURATION` and initial admission interrupted before End.
The candidate retains format 6 until the stable reply or a new FM intent
backed by the matching report. If End already committed but the FM reply
was lost, both owners reopen from stable membership, not a cached result.

#### R8s. Repeated and redirected interruptions

The [binding checks](../../crates/libs/fube-ra/src/standby_recovery.rs)
compare both orientations of the authenticated reports and require one
candidate. After a redirect both owners can report a current Primary role.
The original PC votes distinguish the S/P candidate from its P/P peer.
Until activation clears PC, a new FM round retains S/P and P/S, even
when the former Primary has already reached P/S/I.

A second interruption during progress or copy can leave the candidate
without IC and the destination with an earlier vote. Retain the candidate's
saved peer history through that window. The retained vote alone does not
prove catch-up. A fresh Phase 2 vote can confirm the previously completed
history even if its reply is lost. The [process cases](../../crates/samples/rust-txn-app/tests/persisted_singleton/pair.rs)
also stop before Idle Open and build dispatch, repeat crashes across
multiple epochs, and redirect back after shared history is established.

#### R8t. Live qualification

R8 is complete for the embedded persisted 1/1 and configured 2/1 profiles
with surviving supervisors and explicit fixture FM control. Run
`cargo test -p rust-txn-app --test persisted_singleton -- --test-threads=2`.
The crash cases replace real ExeHosts, reload separate RA SQLite stores,
reopen KTL/TStore in Existing mode and check that StandBy cannot serve.
Completed pair recoveries read the saved version, replicate a new commit
to the ActiveSecondary and reload stable membership on both sides.

Pair recovery requires both owners, matching CC, an authenticated report
per lifetime and no data loss. The wire progress variations do not create
divergent application logs. Mid-copy storage failure, missing members,
independent Node or FM process loss, power loss, deployed Federation and
native handler interoperability are not qualified by R8.

#### R9. Logical FM transport

R9 changes which component can fail: keep the Node, RA and application
alive while the ordinary FM route disappears. Start with the volatile
replacement Idle, not combined FM and R8 app-host loss. Follow the
[native recovery trace](NativeRaProtocol.md#fm-route-loss-and-recovery)
and [R9a-R9g acceptance order](ExternalRaDispatch.md#r9-logical-fm-transport).
The FM still supplies explicit intent. A new route neither starts a build
nor makes an Idle a voter. The [live recovery matrix](../../crates/tools/fube-cluster/src/node/report_tests/controlled/logical.rs)
uses `LogicalNode` with a host barrier before generation updates, then
correlated inventory and an exact retry before activation. Configured
links keep their original drain requirements. This is not a port of FM
rebuild or Federation.

#### R10. Replay after peer exit

**Complete for bounded volatile 3/2 `LogicalNode` recovery.** Keep the two
surviving Nodes, RAs and applications alive. Unlike R9, terminate the old
Primary or Secondary and its Node before recovery. Separate three decisions:
the host confirms and commits the loss, Fube validates whether the completed
native configuration permits exact replay, and the FM separately authorizes
any replacement. A disconnected peer is not necessarily a dropped member.

Follow the [R10a-d acceptance order](ExternalRaDispatch.md#r10-replay-after-peer-exit):
prove the exception for one held `DoReconfigurationReply`, expose fenced
peer replacement and attach-before-start, then qualify process loss,
survivor fencing, data continuity and cleanup. This does not recover the
lost Node's state or extend persisted, configured-link or multi-loss recovery.

#### R11a-b. Persisted singleton Node loss

R8f cannot run after abrupt Node exit: there is no surviving executor to
commit Down StandBy, drain Hosting or hand over its snapshot. For a stable
persisted 1/1 Primary the original supervisor instead captures a
[live watch](HostingLocalActivation.md#persisted-singleton-node-loss).
The FM must survive and retire the exact old incarnation and route.

**R11a.** After physical fencing, `RestartBinding::open_crashed_singleton`
requires the saved Node incarnation and the one canonical Ready FT to match
the observed Node and complete Primary description **before** reservation.
Reject stale evidence, other memberships and unfinished operations. Follow
[UpdateStateOnLFUMLoad][native-fixup]: reserve a fresh Node, commit Down
StandBy with the old replica instance and epoch, and clear endpoints and
progress. [SQLite tests](../../crates/libs/fube-ra/tests/entity/storage_load/restart.rs)
check rejection before mutation, fixup and refusal to reuse the old proof.
Do not retry a partially committed reservation with that proof.

**R11b.** The [process case](../../crates/samples/rust-txn-app/tests/persisted_singleton/process.rs)
launches the Node in a child test process with its own transactional
ExeHost. Kill the Node after a TStore commit. The surviving supervisor
hosts the fresh Node and drives the [R8f](#r8f-singleton-app-host-crash)
activation, committed replica increment and Existing-mode reopen. Reads
and writes fail until a new FM `DoReconfiguration`; then verify the
original version, a later commit and exact reply replay.

This does not recover a lost supervisor or FM or adopt an old app. See
[R11e](#r11e-interrupted-persisted-startup) for another crash during startup.
It is not power-loss or deployed NodeUp/ReplicaUp qualification.

#### R11c. Persisted Secondary Node loss

Keep the 2/1 Primary, its application and the original CC alive. The
Secondary returns **before any change to membership**. This is OpenSF
`ra/Test.StateMachine.cpp:6487-6507` (`BuildSecondary_EndToEnd`), not the
[R8h](#r8h-live-pair-progress) election between two StandBy owners.
Follow `fm/PendingTask.cpp:131-172`, `ra/ReconfigurationAgent.cpp:1848-2010`
and `ra/FailoverUnit.cpp:400-511`. No new epoch, history, replica ID or
data-loss decision is needed.

1. The [live watch](HostingLocalActivation.md#persisted-secondary-node-loss)
   pins the original work directory. After fencing, compare the exact
   stable format-5 record, including the saved Primary and deactivation
   history, before reserving a Node incarnation. Reopen as StandBy.
2. [Match the two inventories](../../crates/libs/fube-ra/src/standby_recovery.rs)
   from the same ordinary-FM generation. The Primary must still have the
   original Secondary bound. Only the Secondary advances its Node and
   replica instances. Neither binding grants a vote or starts copying.
3. [Explicit FM AddReplica](../../crates/libs/fube-ra/src/live_rejoin.rs)
   names the new InBuild Secondary. Commit that replacement before
   sending the Primary RAP configuration update and `CreateReplica`.
   The destination retains its previous Secondary role while opening
   Idle. Wait for **both** the exact update and creation replies before
   Build. A retired remote may need a cleanup-only Build attempt; retry
   the identical FM request, not a new allocation.
4. Copy success sends `Activate`, not `AddReplicaReply`. Only the
   committed Secondary role reply permits the Primary to commit Ready,
   reply to FM and refresh its current replication configuration. The FM
   result is not proof of the RAP refresh. Exact retries replay outstanding
   work or the completed result without another Open or role change.

The [process case](../../crates/samples/rust-txn-app/tests/persisted_singleton/rejoin.rs)
kills the Secondary Node after a replicated TStore write, verifies the
original version on Existing reopen and retains the same KTL stream ID.
A write submitted without quorum stays pending through a lost activation
reply, then replicates along with a subsequent write. This demonstrates
retained-log rejoin, not a missing **committed** suffix: the unchanged
two-voter membership cannot commit while the Secondary is absent.
[Lagging-history Partial copy](../../crates/libs/fube-store/tests/support/persistence.rs)
is separate lower-layer evidence. [Executor tests](../../crates/libs/fube-ra/tests/entity/persisted_build.rs)
cover rejected and unknown commits, the opposite reply order and stale
configuration. See [R11f](#r11f-interrupted-secondary-rejoin) for a second
loss while rebuilding this same configured Secondary.

#### R11d. Persisted Primary Node loss

The [surviving Secondary](../../crates/libs/fube-ra/src/persisted_failover.rs)
can promote **before the lost Primary's storage is available**. Require a
stable persisted 2/1 pair, matching committed membership and deactivation
history, and [physical loss evidence](HostingLocalActivation.md#persisted-primary-node-loss)
from the original supervisor. The old write quorum was two. Its one-member
read quorum intersects every acknowledged write. This does not authorize
promotion of a lone survivor of a larger configuration. See OpenSF
`fm/FailoverUnitConfiguration.h:67-68` and `fm/ReconfigurationTask.cpp:176-351`.

1. Retire the old peer route. Require explicit FM `DoReconfiguration`
   with the original CC as PC, one Primary epoch increment, unchanged data
   loss version, Ready S/P and Down P/N. Do not convert Down to Dropped.
2. Commit the proposed configuration before `ReplicatorUpdateEpochAndGetStatus`.
   Require real initialized progress at or above the last catch-up LSN.
   Keep both PC descriptions through `CATCH_UP` and `END_RECONFIGURATION`.
   The new CC contains only the survivor, satisfying minimum one. Commit
   its new deactivation history and stable membership before releasing the
   final FM reply. [Executor cases](../../crates/libs/fube-ra/tests/entity/persisted_build.rs)
   cover a stale vector, insufficient progress, rejected End and uncertain
   completion. A retry cannot substitute for the outstanding commit.
3. Only now does the fixture reopen the lost Node's SQLite and KTL stores.
   Its StandBy reports the old CC; the new Primary reports its completed
   one-member CC. Match both at the same generation. Only the returning
   Node and replica instances advance, not the replica ID. Never elect the
   former writer from its saved role. FM `AddReplica` builds a nonvoting
   Idle. A **separate** admission advances the configuration version and
   activates the Secondary through the existing R8e path.

The [process cases](../../crates/samples/rust-txn-app/tests/persisted_singleton/failover.rs)
kill the Primary Node after a replicated TStore commit, read it on the
survivor and commit a new write before opening the old store. Verify
Existing reopen, lost creation and Ready replies, one Idle Open and Build,
the missing commit and a subsequent replicated write. The original KTL
stream contains a `CopyFinished` boundary between the missing and live
writes. A second case injects a locally flushed, unreplicated barrier with
the offline V2 writer after fencing. It requires exactly one `TruncateTail`
at the shared LSN before copying the new suffix. This is a constructed
divergent log, not a live partition or an application transaction undo.
FM loss, repeated loss of the former Primary during Build and data-loss
epochs remain gated.

#### R11e. Interrupted persisted startup

Distinguish a retained startup that never released Hosting from a replacement
that already launched an application. Both require a strictly newer
generation from the same FM and a fresh Node incarnation. Neither reuses
an earlier `NodeUpAck`, runtime, endpoint, progress sample or FM result.

**Before launch.** `PersistedReopen::restart_before_launch` consumes the
original owner, joins an already submitted replica update and compares the
exclusive store's Node counter and exact FT with the last committed state.
Before activation or while an increment is only proposed, keep the replica
instance. After a committed singleton increment, retain it as the new Down
instance; the next activation increments again. A stable pair can retry
only before the increment commits: the surviving peer must still see the
exact next replica instance. Never recover from an unknown write by
resubmitting it or by manufacturing a successful result.

**After launch.** The [replacement watch](HostingLocalActivation.md#interrupted-persisted-startup)
must be captured while the new singleton Node and application are alive.
`open_interrupted_singleton` validates the new physical fence's inventory
before any mutation. The original Ready proof cannot authorize this load.
Follow the [R7b promotion commits](#r7b-persisted-standby-primary-promotion)
and [native load fixup][native-fixup]:

| Observation before the second loss | Accepted durable state |
|---|---|
| Committed Opening, before Existing Open | Exact Opening row or its completed StandBy, not a promotion. |
| Open StandBy | Exact StandBy, including its replication address. |
| StandBy plus tracked explicit FM promotion | Unchanged StandBy or the matching Status, Catchup, End or completed promotion. Require the exact next epoch, roles, instance, service and phase-specific progress and endpoint fields. |

Preserve the committed epoch even for an unfinished promotion. Fix up to
Down StandBy and require fresh activation, Existing reopen and explicit
promotion before serving. [Process cases](../../crates/samples/rust-txn-app/tests/persisted_singleton/process.rs)
kill two successive Node owners at all six live boundaries, verify the
acknowledged TStore version and commit a later write. The pre-launch
case also abandons an increment observer. [SQLite cases](../../crates/libs/fube-ra/tests/entity/storage_load/restart.rs)
reject stale generations, changed rows, untracked promotion, FM-supplied
progress and failed increment submission. The R11c and R11d process cases
exercise abandoned pair startup before launching the replacement.

This is not recovery of an unobserved replacement, a failed supervisor
or an incomplete initial store reservation.

#### R11f. Interrupted Secondary rejoin

Keep the [R11c](#r11c-persisted-secondary-node-loss) Primary and CC alive.
The returning Secondary has opened Idle (S/I with PC equal to CC) and the
Primary has reached Build or is waiting for Activate. Unlike R12 this is
still the **same configured replica**, not a fresh allocation. Follow the
removal and retry ordering in OpenSF `ra/Test.StateMachine.cpp:6409-6440`;
those cases use `DoReconfiguration` during catch-up, whereas this stable
CC uses `AddReplica`.

1. [Observe the opened Idle](HostingLocalActivation.md#persisted-secondary-node-loss)
   before delivering Activate. Fence both processes again. Match the exact
   Node counter, format-5 record, Primary and history before clearing the
   temporary S/I and P/P roles. Reopen the same replica as Secondary
   StandBy. Require a newer FM generation, not a new configuration epoch.
2. Exchange fresh acknowledged inventories. The Secondary checks the
   Primary's InBuild description against its observed predecessor, including
   the old replication endpoint. The Primary checks its prior rejoin round,
   binding and the exact next replica instance. No old completion can drive
   the new round.
3. The first [FM Add](../../crates/libs/fube-ra/src/live_rejoin.rs) requests
   RAP removal of the **old** Idle only. Cancellation, failure or a stale
   reply is not success. After exact completion, wait for the same FM Add
   again. Commit the new incarnation before configuration update and peer
   creation. Resume the R11c Build, Activate and refresh barriers.

The [process cases](../../crates/samples/rust-txn-app/tests/persisted_singleton/interrupted_rejoin.rs)
kill the replacement at first Build dispatch (which can be cleanup only),
during Partial or Full copy Apply, and after successful copy before
Activate delivery. Verify refused writes until activation and refresh,
then a replicated write. [Executor cases](../../crates/libs/fube-ra/tests/entity/persisted_build.rs)
cover late Build, failed and mismatched removal, replay and an uncertain
replacement commit.

**Constructing lag.** The unchanged pair cannot commit a suffix with one
voter absent. Write and verify the entire dictionary while both voters are
live. Only the original Secondary uses `--retain-prefix` to keep the
suffix out of its checkpoints. After fencing it, verify that its last
checkpoint predates key 9, then cut the KTL logical stream at the end of
that commit frame. This is an offline fixture operation, not a live
rollback. Neither the provider files nor SQLite change.

On Existing reopen verify the suffix is missing. Enable secondary commit
Apply acknowledgment for this attempt only and hold the
[dictionary notification](../../crates/samples/rust-txn-app/src/store.rs)
for key 12. Kill the Node while the Primary is still in Build. Inspect
only sparse copies of the fenced logs: `OverlayLog::resume` reconciles
shared and dedicated writes, and the catalog uses absolute paths. Set
the originals aside under the directory lock and restore them before the
next Existing Open. After rejoin, compare all Secondary rows with the
Primary and check the original commit versions, including keys 7, 8 and 9.

**Partial copy.** The interrupted log must contain key 12's commit but
not key 13's, and no new `CopyFinished`. The next owner replays the first,
copies the remainder and records exactly one `CopyFinished` before live
writes, without tail rollback or stream replacement.

**Full copy.** Before writing keys 12 and 13, drive two checkpoint
intervals on the Primary and wait for each new `StateManager.cpt` to be
published. This moves the log head past the retained prefix and keeps
the held commit in the log suffix, not the provider snapshot. The
first replacement receives checkpoint state and starts applying the log
suffix. Interrupt it
before [KTL alias publication](../runtime/FubeTxn.md#durable-full-copy-log-replacement).
The staged `_Copy` log contains the held commit, but the base alias still
names the original log. The next owner opens Existing as StandBy and
recovers only the original prefix. The same-CC FM retry removes the old Idle
and builds again; it discards the abandoned `_Copy`, publishes a different
stream with the original as `_Backup`, and records one `CopyFinished`
before live writes. Verify both copied checkpoint rows and the suffix at
their acknowledged TStore versions.

RA process coverage does not cut between the alias moves or between log
and provider publication.

#### R11g. Secondary loss during rejoin activation

OpenSF `ReconfigurationAgent::ActivateMessageProcessor` calls
`FailoverUnit::StartActivate` before sending RAP `UpdateConfiguration`.
The new configuration can be durable while the application is still
changing role. `Replica::UpdateStateOnLocalReplicaDown` clears pending
message state and restores a persisted replica as StandBy, not Ready.

Keep the R11f opened Idle observation. Before delivery, pin the surviving
Primary's exact same-CC Activate, including both incarnations, endpoints
and deactivation history. After fencing, accept only the original record
or the exact format-5 record produced by that command. Without a tracked
Activate, require the original record. Neither record proves a role
callback completed or an ActivateReply reached the Primary.

Kill the replacement Node inside `ActiveSecondary` change-role. Reopen
Existing as StandBy with a new instance. Match the Primary's **InBuild**
description against the original Idle, not the local Ready record. Repeat
the FM-directed cleanup and rebuild in R11f. Verify that the old attempt
cannot vote and that a write replicates after fresh activation and refresh.

#### R11h. Secondary loss before ActivateReply acceptance

OpenSF `FailoverUnit::ActivateCompleted` requires a matching replica
instance and pending reply. For an InBuild Secondary, activation must
be pending and the reply must report Ready. As in `BuildSecondary_EndToEnd`,
only acceptance releases the Primary's configuration refresh and FM
`AddReplicaReply`.

Let the replacement finish its role change and emit a successful
`ActivateReply`. Withhold the reply and kill that Node. Local Ready
does not replace the R11g Idle watch: the surviving Primary still has
the InBuild instance. Reopen and rebuild as in R11g. During the next
activation, reject the retired source and ignore the old reply body
even on the current route. Only the new instance can complete the Add.

#### R11i. Secondary loss during Primary refresh

OpenSF `FailoverUnit::FinishDeactivationInfoUpdate` marks the Secondary
Ready and requests a replicator configuration update. `ActivateCompleted`
also releases the FM Add reply without waiting for that update. Kill the
Secondary after the Primary commits Ready but before it processes the
refresh completion. Do not infer FM acceptance from either action.

Reuse the original Idle watch. A Ready predecessor in the Primary's
inventory requires the exact committed Activate record on the returning
Node. That record also permits the earlier InBuild report in R11g-h;
the Idle record alone never permits Ready. Check both inventories and
the Primary's prior round in a newer generation.

Follow `ReconfigurationAgent::AddReplicaMessageProcessor` for a newer
instance of a configured Secondary: update the replication configuration
and send CreateReplica, **without** removing an Idle. Join both results
before Build. A delayed Ready-vector refresh from the predecessor cannot
satisfy the new update. Preserve the CC and verify replication after the
new instance activates and the Primary refreshes.

#### R11j. Primary loss during rejoin refresh

Reverse the R11i loss after `ActivateCompleted` commits the configured
Secondary as Ready. The final RAP refresh and the FM Add reply are
independent of that commit. Capture the Primary's new membership before
loss; an observation from before the rejoin still names the old instance.

For this bounded case require a live, fully activated returning Secondary
and the exact Primary report, CC, endpoints and shared deactivation
history. The Primary's LFUM description omits progress. Do not restore
progress from the lost owner or treat the local Ready role as authority.
Fence the Primary and retire the rejoin route before following the
explicit R11d FM promotion, status, catch-up and End barriers. Reopen
the former Primary only as StandBy, then rebuild and separately admit it.

The [process case](../../crates/samples/rust-txn-app/tests/persisted_singleton/failover.rs)
reopens the Secondary after app-host loss, then kills the Primary Node
with the refresh outstanding. Reject the pre-rejoin report, read the
original commit on the promoted Secondary and commit a new write before
opening the old Primary's store. Check the returning incarnation on both
creation and activation replies, then verify copy and live replication.

#### R11k. Primary loss before ActivateReply acceptance

Withhold the activated Secondary's successful reply. The Primary has
completed Build and is waiting for ActivateReply; its configured peer
and the FM's candidate are still InBuild. OpenSF
`ReconfigurationTask::ReconfigPrimary` considers up CC members, not
just Ready replicas. `SwapPrimary` changes roles, not replica state.
The FM sends S/P InBuild; RA `UpdateLocalReplicaStatesAndRoles` keeps
the survivor's local Ready state. Never infer activation from InBuild.

Require the live Secondary's completed same-CC Activate and the fenced
Primary's matching report, including the exact endpoint, instance and
history. Follow R11j's explicit failover and progress barriers. On
Existing reopen, retain the old Primary's InBuild description in LFUM.
The promoted survivor checks that exact prior state, while the returning
Node must see a Ready Primary in the new one-member CC. Build and
admit the former Primary separately.

#### R11l. Primary loss during Secondary activation

OpenSF `DoReconfigurationMessageProcessor` accepts a newer configuration
on the open replica even while the previous Activate awaits RAP.
`FailoverUnit::DoReconfiguration` clears the old sender and Phase 1
requests local progress. The earlier role completion cannot answer that
request or send ActivateReply to the lost Primary.

Fence the Primary while the returning Secondary's `ActiveSecondary`
callback is pending. Require the exact committed same-CC Activate and
the Primary's InBuild report. This is not a stable Secondary report.
Only the explicit higher-epoch S/P InBuild command supersedes activation.
If RAP is busy, retry status after the callback finishes; require fresh
progress, catch-up and End before serving. Reconcile the old InBuild
inventory and restore the pair as in R11k.

#### R11m. Primary loss before Activate delivery

Withhold Activate after successful Build. The surviving configured
Secondary is still S/I InBuild with PC equal to CC. Require its exact
opened rejoin, the fenced Primary's post-Build InBuild report and matching
deactivation history. A fresh Idle, an earlier incarnation or an unfinished
Build is not this case.

OpenSF `UpdateLocalReplicaStatesAndRoles` takes the roles from the FM
command without making the replica Ready. Promote directly from Idle
under the higher-epoch S/P InBuild command. Keep InBuild through status
and the catch-up request; only successful catch-up marks the Primary
Ready (`FailoverUnit.cpp:755-764`). Require End before serving. A late
Activate cannot revive the old route. Restore the former Primary as in
R11k.

#### R11n. Primary loss during unfinished rejoin copy

Hold Partial or Full copy Apply as in R11f and fence the Primary during
Build. Its InBuild description identifies the opened S/I destination,
not a completed copy. Distinguish two FM orderings:

* **Election first.** An explicit S/P InBuild reconfiguration can
  request status. OpenSF `SecondaryReplicator.UpdateEpochAsyncOperation`
  faults an unfinished copy; `ReplicatorGetStatusMessageHandler` ignores
  failed progress. Do not start catch-up, publish an endpoint or count
  the interrupted prefix as a vote.
* **Both owners fenced before election.** Reopen both stores Existing
  as StandBy, retaining the Primary's InBuild and the Secondary's Ready
  descriptions of one another. Require reciprocal, acknowledged fresh
  inventories for the exact next instances and the original CC. Use the
  ordinary paired status and GetLSN election, then copy from the complete
  log, activate and finish End. Never roll back an issued failover epoch
  to enter this path.

The [process cases](../../crates/samples/rust-txn-app/tests/persisted_singleton/copy_loss.rs)
exercise both orderings for both copy modes. A transient fault can start
Restart before the status error arrives. On the joint restart path,
verify Partial replays the held commit and Full discards the unpublished
copy log. Check every restored dictionary version, the new `CopyFinished`
boundary and a replicated write.

#### R11o. Recovery after the copy election faults

Keep the original PC at E. The failed candidate B has committed E/E1
with S/P and the old Primary A Down P/N. A still has its stable E
record with B InBuild. Neither the status failure nor host retirement
can clear PC, publish progress or roll CC back to E.

1. Fence both hosts before re-opening Existing. Match the acknowledged
   inventories, exact next instances, opposite saved lifetimes and the
   single failed Primary increment. Both live replicas are StandBy.
2. OpenSF `ReconfigurationTask::ReconfigPrimary` retains PC during a
   reconfiguration. Retry B at E/E2 with A up in PC only. A accepts the
   GetLSN at E2 because B's inventory established E1. Compare fresh
   progress and shared deactivation history. Require A's higher tail
   for this case, not a fabricated vote or a singleton promotion.
3. `FinishPhase1GetLSN` reverts B's roles to PC and sends
   `ChangeConfiguration` with only A's progress. FM `ChangeConfigurationProcessor`
   switches to A at E/E3. Repeat status and GetLSN before the ordinary
   paired build, activation and End. No change to the data-loss version.

The [process cases](../../crates/samples/rust-txn-app/tests/persisted_singleton/copy_loss.rs)
retire B's application after the failed status or transient Restart,
then verify the exact Down StandBy record before reopening. They use
the real Partial and Full copy tails, reject a non-winning LSN and replay
the frozen redirect. Verify the original commit versions, completed copy
and a new replicated write.

#### R11p. Candidate Node loss during the copy election

The candidate Node can die without retiring its application or committing
Down StandBy. Before dispatch, the supervisor records the exact FM
`DoReconfiguration` against the opened S/I watch. Use the same identity-only
S/P InBuild and P/N Down vector as live failover. Do not accept an Activate
and a promotion as competing explanations for the same observation.

After physical fencing and a newer FM generation, compare the entire
record **before** LFUM fixup. OpenSF `FailoverUnit::UpdateStateOnLFUMLoad`
and `Replica::UpdateStateOnLocalReplicaDown` reset runtime progress and
mark the local replica Down StandBy without forgetting the configuration.

* If the command was never dispatched, the original S/I row still has
  PC equal to CC. Clear only those temporary build roles as in R11n.
  Tracking alone cannot advance the epoch.
* If status failed or transient Restart began, the exact S/P row retains
  E/E1 and the Down PC Primary. An untracked Idle watch cannot reopen it.
  Use the R11o inventory, redirect and rebuild sequence, not an election
  from E. A later status success or another replica instance cannot match
  this row.

The [process cases](../../crates/samples/rust-txn-app/tests/persisted_singleton/copy_loss.rs)
kill the candidate before dispatch or after the failed Partial or Full
copy election. Both Nodes reopen Existing, recover the original dictionary
versions and replicate a new write. Neither a missing store nor declared
data loss is covered.

#### R11q. Redirect sender Node loss

After R11o's second election, B sends `ChangeConfiguration` selecting A.
OpenSF `FailoverUnit::FinishPhase1GetLSN` constructs that message with
the attempted CC roles. `RevertConfiguration` restores the PC roles and
clears progress, **not** the E/E2 epoch. The message is not the record
to reopen.

1. Observe B after the redirect commits and before the next FM command.
   Fence B's Node and application. Require its exact S/S StandBy record
   with A P/P StandBy, no IC and the original history. Reopen B Existing
   under a newer generation. A stays open with its completed `GetLSN`
   answer and B's old S/S InBuild description.
2. Match both acknowledged inventories at E/E2, A's unchanged lifetime,
   B's fenced predecessor and the exact next replica instance. Replace
   only B's route. Neither incarnation can replay the old progress query.
3. FM `ChangeConfigurationProcessor` can retain A's selected LSNs. Accept
   no progress or the exact echo on the new E/E3 `DoReconfiguration`,
   never a vote from that echo. Query both owners again before catch-up,
   rebuild, activation and End.

The [process cases](../../crates/samples/rust-txn-app/tests/persisted_singleton/copy_redirect.rs)
kill B after a real Partial or Full copy redirect. They check the surviving
owner, reject stale epochs and inconsistent reports, recover the committed
dictionary versions and replicate a new write.

#### R11r. Candidate Node loss before GetLSNReply acceptance

At E/E2, A has answered B's `GetLSN` but the reply has not reached B.
Unlike R11q, B has **not** reverted to PC. Its durable row is B S/P
StandBy with A P/N StandBy. A still reports P/P with B S/S InBuild.
Both records retain E as PC and neither publishes progress.

1. Pin B while the query is outstanding, then fence the Node and app.
   Match the exact pre-redirect record before reopening Existing. The
   pre- and post-redirect watches are not interchangeable. Bind A's
   unchanged instance and B's exact replacement using fresh, acknowledged
   inventories. A's old answer cannot be replayed to either sender.
2. OpenSF `ReconfigurationTask::ReconfigPrimary` requires an available
   PC Primary or an up CC member. `ReplicaDescription::IsAvailable`
   requires Ready, not just up. A is StandBy and only B is in CC.
   With no `ChangeConfiguration`, FM retries B at E/E3. A accepts the
   replacement's next `GetLSN` and samples RAP again.
3. Only the fresh higher tail from A causes B to redirect and revert.
   FM selects A at E/E4 without changing PC or data-loss version. Repeat
   both status queries before the paired rebuild, activation and End.

The [process cases](../../crates/samples/rust-txn-app/tests/persisted_singleton/copy_redirect.rs)
withhold the real reply for Partial and Full copy, reject direct promotion
and stale progress, and verify the recovered versions and a new replicated
write.

#### R11s. Candidate Node loss during peer status

A has committed B's `GetLSN` at E/E2, but RAP has not returned status
when B dies. OpenSF `FailoverUnit::ProcessGetLSNMessage` updates CC and
records the sender without entering local Phase 1. `CopyCCToPC` preserves
the existing PC. Under `TryGetConfigurationInternal`, A therefore reports
P/P StandBy with no Primary authority, not InBuild. B still has the
pre-redirect S/P record from R11r.

Bind the replacement for a retry only. A pending request cannot support
a completed redirect, even if the incoming inventory claims reverted
roles. After rebinding, ignore the old RAP completion before the next
command; after the new query commits, the epoch also fences the old
completion. Only B's E/E3 query can obtain a fresh answer for selection.
Use the R11r redirect and E/E4 recovery sequence.

The [process cases](../../crates/samples/rust-txn-app/tests/persisted_singleton/copy_redirect.rs)
pause A's application, not its Node, for Partial and Full copy. Kill B
after A dispatches status, then resume the application after both fresh
inventories are bound. Verify the late completion produces no peer reply,
the original versions survive and a new write replicates.

#### R11t. Candidate Node loss before GetLSN delivery

B committed E/E2 and sent `GetLSN`, but A never received it. OpenSF
`FailoverUnit::ProcessGetLSNMessage` advances the receiver's epoch on
receipt, not on send. A therefore still reports stable E, N/P StandBy
and the original N/S InBuild peer. B reopens with S/P and A P/N at E/E2.

1. Require A's original E1 binding to the fenced candidate, no local
   query round and the same unchanged A lifetime. Match the stable unit
   exactly to B's PC. Check both replica increments: from A's saved
   InBuild peer to the observed candidate, then to its replacement.
   This exception is for a copy election retry only, not a committed
   redirect or an ordinary rejoin.
2. Binding the acknowledged reports does not advance A. Reject the
   undelivered E2 query from either sender. Only a new FM retry at E/E3
   lets B query A. A copies stable E to PC and commits E/E3 directly,
   without inventing an intermediate progress reply. Use fresh status,
   redirect and recover at E/E4 as in R11r.

The [process cases](../../crates/samples/rust-txn-app/tests/persisted_singleton/copy_redirect.rs)
withhold the actual query for Partial and Full copy, fence B, and check
A's epoch before and after the new query. They reject inconsistent roles,
epochs and lifetimes, restore the original versions and replicate another
write.

#### R11u. Candidate Node loss during local status

B has committed the E/E2 retry but its local RAP status is outstanding.
The durable S/P StandBy and P/N StandBy record is identical to R11t:
the local LSNs used to start `GetLSN` belong to the live round only.
Allow the pending election watch after that commit, not from the E/E1
reopen or peer binding. No saved progress or serving endpoint is valid.

OpenSF `FailoverUnit::UpdateStateAndSendGetLSNMessage` schedules peer and
local requests in the same phase. Fube's bounded pair path requests local
status first. This case covers the ordering where A has received no
query. Keep A at stable E and use R11t's retry, not a direct promotion.

The [process cases](../../crates/samples/rust-txn-app/tests/persisted_singleton/copy_redirect.rs)
pause B's application before the retry, observe the committed status
request, then kill B's Node without a local result. For Partial and Full
copy, reject the old FM request and require fresh status at E/E3, a real
redirect and recovery at E/E4. Verify the original versions and a new
replicated write.

#### R11v. Candidate Node loss at retry commit

OpenSF FM `ReconfigurationTask::ReconfigPrimary` advances the configuration
epoch while retaining PC in an unfinished reconfiguration. The surviving
FM has issued E/E2 to B. B can die before its RA commits that command or
after it commits but before the supervisor observes the result. Neither
case permits FM to reuse E2.

Observe B after the E1 recovery binding. Retain both A's Down P/N record
and the distinct live StandBy bound from A's acknowledged inventory.
Track the exact E2 command before dispatch. After fencing B, match the
entire SQLite record against just two possibilities:

* **E/E1:** the remote row still identifies A's Down predecessor. Reopen
  that record unchanged except for normal restart fixup. Match A's live
  instance against the watch, not the Down row. Both sides must verify
  the tracked E2 command before using it as an epoch fence.
* **E/E2:** the row names the bound A as P/N StandBy. Use R11u's ordinary
  retry binding. The E1-only binding must reject this inventory.

In both cases A stays at stable E until B's next query. The new E/E3
command must name B's replacement. Neither the old request nor a new
request reusing E2 can supply progress. Follow R11t through E/E4.

The [process cases](../../crates/samples/rust-txn-app/tests/persisted_singleton/copy_redirect.rs)
kill B with the retry queued before RA submission for Partial and Full
copy. A Full copy case also withholds the post-commit observation.
They reject an untracked watch, changed peer and skipped epoch, restore
the original versions and replicate a new write.

#### R11w. Candidate Node loss before retry issuance

B dies after binding the reopened A but before FM issues the retry.
The E/E1 row is identical to the queued-command case in R11v. Neither
that row nor the absence of a tracked request proves that E2 is unused.
OpenSF FM `ReconfigPrimary` advances the epoch when it changes the
configuration, not when a peer binds or a new Node generation starts.

1. Retain the bound E1 watch. After retiring B, require the surviving FM
   to confirm its exact E/E1 unit in the newer restart session. A tracked
   retry and this confirmation are mutually exclusive. Reopen only the
   original E/E1 row; a committed E/E2 row must reject the confirmation.
2. Match the same historical and live A instances and both B increments
   as in R11v. Rebind from fresh acknowledged inventories without starting
   any work. A remains at stable E.
3. Only the new FM request naming the replacement can issue E/E2. Reject
   a request for the fenced B or a jump to E/E3. Collect fresh status on
   both replicas, redirect to A and finish recovery at E/E3 as in R11o.

The [process cases](../../crates/samples/rust-txn-app/tests/persisted_singleton/copy_redirect.rs)
kill the bound candidate before dispatch for Partial and Full copy.
They distinguish unissued, queued and committed retries, verify the
original versions and replicate another write.

#### R11x. Candidate Node loss during peer binding

Both StandBy uploads have been acknowledged. B dies before either peer
route is installed or while just one Node has bound its peer. A is
still at stable E and B has committed E/E1. As in R11w, the surviving
FM must explicitly confirm that E2 was never issued.

1. Before B binds, validate A's authenticated inventory against B's
   reopened membership using the same checks as route installation.
   Retain A's live StandBy and the inventory generation in the supervisor
   watch. This read-only operation neither installs a route nor allows
   the watch to track an issued retry. If B already bound A, use R11w's
   bound watch.
2. Fence B, reopen its exact E/E1 row and exchange fresh inventories.
   If A already bound B, check that route and its generation. Otherwise
   validate the fenced B against A's original Build observation before
   checking the replacement. Never install a temporary route to the
   dead B. Both paths require the same live A and consecutive B replica
   instances.
3. Use R11w's unissued-retry binding. Only an explicit E/E2 command for
   the replacement starts the new status exchange and redirect.

The [process cases](../../crates/samples/rust-txn-app/tests/persisted_singleton/copy_redirect.rs)
cover Partial and Full copy before either route exists, plus both
one-sided binding orders. They reject invalid inventory and premature
reconfiguration, recover the original versions and replicate a new write.

#### R11y. Candidate Node loss before upload acknowledgment

A's stable E inventory is acknowledged. B has claimed its E/E1 inventory
for upload, but the reply has not arrived. OpenSF
`GenerationStateManager::ProcessLFUMUploadReply` advances send only when
the reply matches the receive generation. Observing an upload is not
that acknowledgment.

1. Match B's claimed ordinary-FM upload by local ID, FM source, receive
   generation and exact committed membership. Validate A's authenticated
   inventory as in R11x. Capture an unbound watch without retiring the
   upload, advancing send, binding a route or accepting a retry.
2. Fence B and require R11w's explicit FM confirmation of E/E1. The
   pending upload belongs to the lost executor. Reopen Existing and
   require fresh acknowledged inventories on both Nodes before binding.
   A remains at E until the replacement's E/E2 query.

The [process cases](../../crates/samples/rust-txn-app/tests/persisted_singleton/copy_redirect.rs)
withhold the acknowledgment for Partial and Full copy. Replay it while
the replacement owns the same numeric upload ID in a newer generation.
Verify that it cannot retire the new upload or enable binding, then
complete recovery, check the original versions and replicate a new write.
Loss before upload claim, loss of A and repeated interruptions remain
separate.

#### R12. Failed repair Idle retirement

**Volatile 3/2 `LogicalNode`, not persisted restart.** After
[R10](#r10-replay-after-peer-exit) removes A.1 or promotes B, voters B and C
remain at epoch E. The replacement A.2 opens as an Idle but dies before
admission. B retains its `RemoteIdle` as removal evidence, not a live member.
An Add for A.3 on the same Node ID misses the exact Node instance lookup.
Simply appending A.3 would leave two records for E: the unchanged Primary selects only
the Ready, unremoved Idle, but the promoted Primary counts both at
[admission](../../crates/libs/fube-ra/src/reconfiguration.rs).

**R12a. [FM Add](../../crates/libs/fube-ra/src/peer.rs)** preserves
exact-instance retries. On a miss after completed Secondary removal or
Primary failover, RA looks for a repair Idle with the same Node ID and
current unit. It uses normal creation if absent and rejects ambiguity.
Replacement requires:

- The same service, unit and two-voter membership, the exact new peer
  binding and strictly higher Node instance, replica ID and replica instance.
- An FM-owned Add, successful peer Open, successful FM-requested removal
  with a Dropped descriptor and no remaining entry for that Node in the
  current configuration. An unopened cleanup echo is not sufficient.

RA removes only A.2 in tentative state, runs normal `create_remote`
validation and publishes A.3's FM request and operation with the replacement.
A rejected or deferred Add preserves A.2's replayable result. A manual
create cannot replace the FM-owned repair. Older units, unrelated peers,
exact stale-message checks and the one-fresh-Idle admission rule are unchanged.

**R12b. Qualification.** [Executor cases](../../crates/libs/fube-ra/tests/entity/repair_idle.rs)
cover both Primary histories. They reject replacement during Build, while
Ready but unremoved, after pending or failed removal, and after unopened
cleanup. They check wrong bindings, non-increasing identities and late A.2
Open, Build, removal and FM messages without mutation. Only A.3 can pass
admission through catch-up and the final reply. See the
[six process cases](ExternalRaDispatch.md#r12-failed-repair-idle-retirement).

#### R13. FM takeover during repair Idle retirement

RAP may cancel a running build without replying to the first removal.
Waiting for a reply before inventory then blocks the successor indefinitely.
Report InDrop as Dropped/down while keeping removal pending. After the
generation exchange and activation, the successor FM retries the exact
`RemoveReplica`. [RA](../../crates/libs/fube-ra/src/peer.rs) rechecks the
retained request and peer at execution. A late successful completion wins
over the retry, which then echoes the request for the absent Idle.

`RemoteRemoval` retains the applied FM operation independently of the RAP
completion and the successor's replay ticket. The [takeover cases](ExternalRaDispatch.md#r13-fm-takeover-during-repair-idle-retirement)
require all three before exposing a regenerated reply. The R12 gates for
replacing the retired Idle and admitting a new voter are unchanged.

#### R26. Idempotent Idle removal

Follow `ReconfigurationAgent::RemoveReplicaMessageProcessor` and
`ReplicatorRemoveIdleReplicaReplyHandler` in OpenSF. The first successful
RAP completion returns the opened replica's Dropped description. Once
removed, the Idle is absent from membership. A valid `RemoveReplica`
retry returns the incoming description, without another application
removal. This can be Ready, InBuild without an endpoint, or the FM's
Dropped/down record. Preserve authority, epoch, lifetime and voter guards.

Keep volatile removal evidence separate from the wire response. A held
result requires the exact peer-exit grant and proof of successful RAP
completion. Validate each result against its own operation, including
interrupted FIFO prefixes. Only the applied successor command's echo
can supersede the held result. Add and configuration equality requirements
are unchanged.

After stale-message checks, FM clears only a matching pending removal on
success. It must not infer the original RAP result from the echo, require
the original endpoint on a retry, or treat receipt as destination deletion.
Qualify ordinary retries, both Primary histories, repeated takeover,
late messages after rebind and rejection of conflicting evidence. See
[the downstream proposal](https://github.com/youyuanwu/kuberic/pull/247).

#### R27. Redirect before dispatch

[youyuanwu/kuberic#249](https://github.com/youyuanwu/kuberic/pull/249)
loses the FM, not a replica Node as in R11q. In a volatile 3/2 service,
A has exited, B recommended C at E1, and FM accepted E2 before C received
`DoReconfiguration`. E0 is still the last completed membership.

1. **R27a: election and wire semantics.** Follow OpenSF
   `ra/FailoverUnit.cpp:1355-1383,2902-2917,4153-4188` and
   `fm/FailoverUnitMessageProcessor.cpp:529-660`. Report attempted CC roles
   with PC roles None and only C's range. Revert B without rolling back E1.
   Only a repeated E1 request replays that result; a delayed E1 report at
   E2 is stale. Keep E0 as PC, advance CC by `0x1_0000_0001`, and carry C's
   range in E2. A down member's `[0,-1]` is not progress. SF issues fresh
   queries but can count supplied LSNs (`ra/FailoverUnit.cpp:2971-3011`).
   Fube deliberately requires fresh local and peer results for this pair.
   Keep election evidence separate from the successful final reply, which
   contains only current members, no PC and invalid LSNs.
2. **R27b: [logical route only](ExternalRaDispatch.md#r27-drained-redirect-handover).** Admit a drained, successful
   recommendation from the original open Ready Secondary. Recheck the
   exact admission, failed Primary, live peer, progress, restored roles,
   grant and bindings at upload and activation. Reject queued, held,
   in-flight or uncertain delivery, unresolved lifecycle work, data loss,
   planned swaps and persisted replicas. Do not relax ordinary rebind or
   treat the recommendation as a completed promotion.
3. **R27c: process qualification.** The [process cases](../../crates/tools/fube-cluster/src/node/report_tests/controlled/logical/process/redirect.rs)
   use real B/C progress of 0/1, both survivor orders, one acknowledged
   LFUM per survivor, explicit E1 replay and a fresh E2 election at C.
   Verify B catches up and participates in the next write without reopening.
   Kuberic owns the accepted decision, exit proof, comparison of both
   histories and dispatch barrier. Neither LFUM nor its ACK is a vote.

#### R28. Persisted three-replica recovery

Start with a stable persisted A/B/C configuration, target 3, minimum 2.
After A exits, FM can propose B or C, not a one-member configuration.
OpenSF `fm/ReconfigurationTask.cpp:204-249,323-353` starts a new PC
from the stable CC and removes down members only above minimum. During
an existing reconfiguration it retains PC instead. For the first loss:

| Configuration | Members | Read quorum | Write quorum |
|---|---|---|---|
| PC | A, B, C | 2 | 2 |
| CC | B, C | 1 | 2 |

These are configuration counts, not service sizes
(`fm/FailoverUnitConfiguration.h:64-68`, `fm/FailoverUnit.cpp:1579-1591`).
The two surviving responses are necessary for PC even though one meets
the CC read threshold. The 2/1 single-survivor path in
[`persisted_failover.rs`](../../crates/libs/fube-ra/src/persisted_failover.rs)
cannot authorize this transition.

1. **R28a: stable storage and StandBy inventory.** OpenSF
   `ra/FailoverUnit.h:566-577` persists the replica list and one local
   deactivation history. `ra/FailoverUnit.cpp:3962-3998,4015-4118,5592-5608`
   and `ra/Replica.cpp:233-270` distinguish configured peers from Idles
   and the saved Down lifetime from the proposed reopen. Fube format 7
   stores the local aggregate, two configured remotes and local history.
   Accept only a stable P/S/S CC, no PC or IC. Clear runtime evidence on
   load and preserve the full vector across reopen, report and ACK.
   Formats 5/6 and their pair-specific interruption proofs stay separate.
   This is the discovery model, not live admission or permission to promote.
2. **R28b: fresh admission and writes.** OpenSF
   `fm/ReconfigurationTask.cpp:410-426` can admit available Idles together
   once minimum is reachable. Fube's `Settings::persisted_quorum` requires
   two pre-bound peers per owner. Start a new local Primary at history
   `(CC, 0)`, not a StandBy promotion. Require two explicit FM `AddReplica`
   builds and both Ready Idles before one `DoReconfiguration` at CC + 1.
   Use the committed endpoints, not FM placeholders. A Primary-only RAP
   refresh after `AlreadyExists` has one pending owner and never completes
   copy. Require catch-up, both committed `Activate` replies and End.
   Each Secondary saves format 7 before its ACK; the Primary saves it
   before the final reply. Format 8 preserves the preceding build/admission
   vector and history; interrupted admission is rejected on load, not
   treated as stable. The [three-executor cases](../../crates/libs/fube-ra/tests/entity/persisted_build/quorum.rs)
   use modeled RAP replies. The [local Node profile](HostingLocalActivation.md#persisted-quorum-admission)
   verifies real transaction replication. The Primary denies writes
   before admission, even with two Ready Idles. After admission A and B
   can commit without C, but A alone cannot acknowledge the same write
   while B is paused.
3. **R28c: first Primary app-host loss.** After A's app exits, retire
   the original Node and FM route. Both survivors independently match
   its final Down StandBy inventory, generation and deactivation history
   against their completed admission. [Binding](../../crates/libs/fube-ra/src/persisted_quorum.rs)
   retires the route to A; it returns an intent, not permission to
   start RAP without FM dispatch. Keep A Down/Ready P/N in PC, not Dropped.
   Use fresh local status and peer `GetLSN`, independent PC/CC counts,
   and deactivation history before comparing progress. SF takes the newest
   primary epoch among replicas at or beyond their catch-up LSN and removes
   older epochs (`ra/FailoverUnit.cpp:1990-2026,2094-2158,2178-2200,2971-3056`).
   The executor case redirects B to C at 7/8 and repeats both queries at
   E2. Supplied progress cannot substitute for a response. A survivor
   outside the retained catch-up range needs a separate rebuild; do not
   send the volatile forced-drop action. Require catch-up, PC deactivation,
   a full Ready Secondary activation reply and End. Format 9 stores the
   stable two-member CC at unchanged 3/2 sizes with the new catch-up
   history. Format 8 remains non-reopenable during the election. The
   [live case](../../crates/samples/rust-txn-app/tests/persisted_singleton/quorum.rs)
   kills A's application process, retains A's Node for retirement evidence,
   reads the prior committed version at B and observes C apply a new write.
4. **R28d: former Primary return.** Reopen A's exact retired format-7
   record as StandBy under a new Node and replica instance. Before
   [binding the three owners](../../crates/libs/fube-ra/src/quorum_return.rs),
   acknowledge their LFUM uploads in a common newer generation. Compare
   A's old P/S/S with the fenced predecessor and B/C's completed P/S,
   including the live endpoints and the agreed catch-up history. No
   upload, ACK or binding starts copy. Explicit `AddReplica` builds A
   as Idle; even a successful copy leaves B and C as the only voters.
   A separate `DoReconfiguration` at CC + 1 retains P/P and S/S and
   adds I/S. Use the committed vector for catch-up and Deactivate, not
   FM placeholders. The Primary epoch did not change, so preserve the
   election's deactivation history. Wait for C's Deactivate reply, both
   activation commits and End (`ra/FailoverUnit.cpp:781-818,2596-2647,3092-3123`).
   The [process cases](HostingLocalActivation.md#persisted-quorum-admission)
   distinguish suffix replay from checkpoint replacement and require A's
   vote on the next write. This does not resume interrupted format-8 work.
5. **R28e: repeated loss and quorum refusal.** Retire the old election
   on each owner's committed Secondary update or Primary End, not on
   copy completion. The next loss must match the latest completed CC
   and return history before retiring the old peer bindings. After A
   rejoins, kill B's app host, elect A at its new incarnation with fresh
   A/C progress, compare every committed TStore version and replicate
   another write to C. Separately, with C offline and A lost, B rejects
   a reduced FM vector. Even with a zero progress wait and an explicit
   retry, B cannot meet the PC read quorum alone. It remains in `GetLSN`,
   with the service still ActiveSecondary and writes denied.

#### Action inventory and ownership

The [catalog](NativeRaProtocol.md) counts 66 distinct boundary actions and
67 directions (`DoReconfiguration` also travels peer-to-peer). The
[registry](NativeRaRegistry.csv) marks 60 selected: 52 of 58 FM/common and
all eight peer actions. Rust has factories for **61 distinct actions** because
`ChangeConfigurationReply` also has a codec but is deprecated and rejected
by native RA. These counts measure neither handler coverage nor parity.

| Without a Rust factory | RA obligation |
|---|---|
| Legacy `ReplicaDown` and `ReplicaDropped` pairs (4) | Preserve the absence of current RA senders and reply dispatch. Use `ReplicaUp` for current reporting. |
| `GFUMTransfer` (1) | Former FMM/common saved state to the new FMM. Retain the catalog entry; no RA handler or FM rebuild implementation. |

### Bounded cluster evidence

The original stage numbers identify existing scenarios, not the RA backlog.
See [singleton lifecycle](MinimalFmCluster.md#singleton-lifecycle-completion-and-fresh-recreation)
for the initial volatile 1/1 profile. These results do not qualify every
native handler branch.

| Historical stage | Status and remaining scope | Completion gate |
|---|---|---|
| 1. Finish singleton lifecycle | Implemented for the bounded volatile 1/1 profile: Abort/ForceAbort reporting, closed-AddPrimary handling, supported DeleteReplica branches and explicitly authorized fresh-lifetime recreation. Broader lifecycle profiles remain separate. | Preserve native close/report/ACK semantics and exact original accounting. Reporting and metadata completion cannot substitute for disposal proof or relabel lost volatile data as recovered empty state. |
| 2. Complete node-wide coordination | Bounded implementation: broader P2 multi-entity execution; NodeActivateRequest/Reply, NodeDeactivateRequest/Reply, NodeUpdateServiceRequest/Reply, ServiceTypeEnabled/Disabled and their replies, existing registration notifications and complete ReportLoad codecs/forwarding. ReplicaEndpointUpdated/Reply codecs and helper integrate with bounded planned-swap publication in stage 5. | Preserve sequence/version checks and action-specific completion barriers. Deactivation replies follow required replica closure, not admission; ReportLoad remains best-effort without an invented per-report ACK. Keep one FT per deployed Node; qualify multiple FTs in RA model/store tests. |
| 3. Ordinary-FM generation and upload | Core live-session handshake/inventory/upload is implemented. The [LFUM alignment plan](#lfum-alignment-plan) and [current evidence](MinimalFmCluster.md#live-session-lfum-upload) distinguish shared RA coverage from test-FM/process admission. | Preserve proposed/receive/send generations, per-entity commit barriers and independent upload ownership. Only a reply matching current receive advances send generation; neither upload ACK nor startup/report ACK grants runtime authority. |
| 4. Build and remove remote replicas | Bounded original two-node volatile Idle creation, nonempty copy/continuing replication, FM Add/build, pending/failed/opened Primary removal and same-lifetime retry/replay are implemented. The [original-session destination Delete contract](MinimalFmCluster.md#complete-original-session-destination-delete-contract) covers normal/force and opening/closing/closed/failed/absent/lost targets and separate original cleanup proofs. Close/Drop/Abort and host-loss reporting retain native stage/ACK distinctions. [Explicit fresh replacement](MinimalFmCluster.md#explicit-fresh-idle-replacement) now rebuilds one successor after original successful build, Primary removal and normal Delete/disposal. Remaining: broader replacement/lifecycle/report profiles, active configuration/reconfiguration/removal and native interoperability qualification. | Copy completion grants no active membership or serving; AddReplicaReply completes FM build and Ready/Idle is not ActiveSecondary. Only RemoveReplicaReply clears Primary pending-remove. Destination Delete independently joins its semantic reply with original cleanup evidence. Neither metadata/report ACK nor cleanup proof authorizes a successor: the bounded replacement requires a separate explicit FM request and destination-local disposal/drain admission. Original history and stale-incarnation fences survive replacement. |
| 5. Implement reconfiguration | Immutable configured initial admission and [Primary app-host failover](MinimalFmCluster.md#immutable-configured-primary-failover) now use per-member GetLSN/history, separate PC/CC read quorums, history-first selection, ChangeConfiguration and per-survivor Deactivate/Activate commits before final RAP/FM completion. [Explicit configured repair](MinimalFmCluster.md#immutable-configured-primary-repair) restores one missing member at unchanged sizes and enables repeated live-session failover/repair. [Standalone Secondary-loss repair](MinimalFmCluster.md#standalone-secondary-app-host-loss-repair) preserves the healthy Primary and native minimum/history rules through committed removal and fresh readmission. [Pre-replacement Primary-loss supersession](MinimalFmCluster.md#primary-loss-during-secondary-removal) retains original PC/CC during pending Secondary removal; [sequential restoration](MinimalFmCluster.md#sequential-restoration-after-supersession) repairs its two known losses through partial/full admission, including Ready-Idle-first combined removal/admission at minimum. Named profiles retain healthy two-member retirement/replacement/planned transfer and [explicit 3/2 repair](MinimalFmCluster.md#post-failover-third-replica-repair) with [repeated cycles](MinimalFmCluster.md#repeated-live-session-primary-failover-and-repair). Repeated/reverse healthy planned transfer uses the latest completed membership, including after qualified repair. Remaining: general multi-loss repair, spare-node placement, broader interrupted recovery/supersession and deployed qualification of R4a/R4b. | Preserve native phase ordering, separate previous/current quorum obligations, catch-up/cancellation, old-primary fencing and endpoint publication. The deprecated ChangeConfigurationReply is rejected, never an RA progress gate. Repair retains original Node/RA/store/Channels and physically retires predecessor owners; it neither adopts lost runtimes nor recovers persisted state. Current source-stream and native-free evidence is not complete original-handler/interoperability qualification. |

Stage 2 is implemented within those explicit bounds; see
[node-wide coordination](MinimalFmCluster.md#node-wide-coordination-stage-2).
The coordinator includes accepted entries with private creation/close commits,
retains reply capacity through multi-entity completion, binds service jobs to
their owned group and suppresses group success after an updated job's failed
commit. Native 900-second close deadlines and 15-second checks terminate only
captured original hosts, once per monitor; termination is not closure proof.
Status work keeps native five-second minimum starts, 30-second retries,
current-sequence acknowledgments and independent history cleanup.

#### Configurable replica-set sizes plan

**S1-S4d are implemented: minimum-preserving Primary failover, configurable
standalone sizes and explicit replacement on a statically preconfigured spare,
including below-target restoration and two sequential spare cycles, plus a
qualified repeated/reverse healthy 3/2 planned handoff from the latest completed membership.
The 3/2 volatile restart-required path closes/drops a Secondary before native
handoff completion, followed by separately requested static-spare rebuild.
Fixed 3/2 also qualifies application-crash failover/removal after completed
healthy handoff, same-original-Node fresh repair and another handoff.
Healthy fixed-3/2 handoff also qualifies generation/LFUM rollover at its
committed phases without replacing native completion or writer authority.
Follow-on transitions remain separately gated.**
Configurability means choosing service sizes at creation; live resizing is a
separate capability. Do not introduce another size-specific execution profile.

Current shared RA/Node/runtime admission accepts general sizes satisfying
`1 <= minimum <= target <= 64`; 64 is a fube resource bound, not an SF rule.
Both launchers use the same parameterized Hosting/profile contract and shared
size/pool validation. A static pool can contain more Nodes than desired members;
unused placements have empty LFUM inventory and no replica vote.
Standalone requires explicit sizes, compares resolved package
sizes before acquiring its run directory and admits normal active deletion
only for an exact completed current membership. This does not make every
lifecycle branch generic: healthy planned transfer is qualified at 2/1 and 3/2,
and broader LFUM overlaps/repair retain their separately qualified profiles. Configured failover
retains the down former Primary as a CC Secondary when removal would violate
minimum. Shared RA distinguishes that ordinary failover from interrupted
Secondary removal using the committed transition and incoming epoch, not just
the former Primary's role.

Source baseline: Service Fabric
`3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d`:

- `ServiceModel/reliability/failover/ServiceDescription.cpp:249-258` permits
  positive stateful minimum no greater than target, including equality.
- `fm/FailoverUnit.cpp:1036-1048` swaps the former Primary to Secondary;
  `fm/ReconfigurationTask.cpp:325-344` removes down CC members only while
  CC exceeds minimum. The failed Primary has no unconditional exemption.
- `ra/FailoverUnitProxy.cpp:1393-1455` checks configured CC size against
  minimum separately from available PC/CC majority. Minimum is not the number
  of acknowledgements required for each write.
- `fm/ReconfigurationTask.cpp:357-418` accounts for Ready Idles during
  removal/admission and desired target separately from current membership.
- `ra/FailoverUnit.cpp:269-297` gives a fresh Idle the creating Primary's
  deactivation history; copy completion is not active membership.

| Increment | Scope and dependencies | Completion gate |
|---|---|---|
| S1. Minimum-preserving Primary failover (implemented) | Shared RA admits a retained down former Primary without confusing it with Secondary-removal supersession. Test FM swaps Primary/Secondary roles before removing down members only above minimum. RA/FM regressions first failed against the old implementation; removal above minimum and interrupted-removal paths remain covered. | Real 3/3 and 4/4 process cases preserve minimum, retain nonempty data and acknowledge a new majority-backed write after final reconfiguration, including a lost final reply and exact replay. Another Secondary loss cannot acknowledge a new operation. RA tests hold survivor/final commits, reject changed identities/invalid retained state or interruption epochs, preserve LFUM/runtime ownership and replay completion without another Open. |
| S2. Configurable standalone sizes (implemented) | Explicit target/minimum feed shared ingress and the parameterized Hosting package contract, also used by the configured local cluster. Resolved package/native descriptions must agree with immutable service sizes. Variable original topologies include a peerless singleton; successors retain the same declared sizes. Active deletion retains exact lifetime/current-epoch/completed-configuration fences, including refusal during unfinished failover. | Standalone processes cover 1/1, 2/1, 3/3, 4/2, 4/3, 4/4 and 5/3 with initial build/admission, lost-reply replay, stable LFUM, Primary failover where applicable, normal deletion/replay and owned shutdown. Local-cluster cases share Hosting validation and extend stable LFUM across configured sizes, retaining existing failover/repair qualification. Missing/invalid sizes and package/native-description mismatches reject before the corresponding work; shared model/package tests include 64/64, not 64 processes. |
| S3. Placement and replacement at minimum (implemented) | Known pool size is independent of target: standalone lists every other preconfigured Node; local cluster accepts `--nodes` / `Cluster::with_node_pool`. Initial membership uses target placements, leaving spares unopened. Explicit FM AddReplica builds a fresh Idle on an unused bound Node with the surviving Primary's compatible history. The existing shared RA removal/admission transition retains the down member in PC, removes it from CC and admits the Ready Idle without changing sizes. | Both launchers qualify 3/3 and 4/4 after either Primary or Secondary app-host loss, with preconfigured spares, stable membership/empty-spare LFUM, lost build/final-reply replay, nonempty copy, unchanged survivor owners and independent cleanup. Another original Secondary loss can still commit only with the replacement's real vote; losing that spare prevents a fresh write. RA models cover rejected/premature/changed-owner intent, fresh Open and survivor/final commit barriers, store veto and frozen LFUM. FM models fence further losses during build/admission. Dynamic joining, automatic placement and new spare-repair LFUM overlaps are not enabled. |
| S3a. Below-target spare restoration (implemented) | After above-minimum Primary failover removes the lost owner, identify its exact processed predecessor from the completed transition. Build on one unused static placement and reuse shared RA's existing unchanged-size Ready-Idle admission. PC contains the surviving target-minus-one membership; CC restores target without adding the removed owner back. | Both launchers qualify 3/2, 4/2, 4/3 and 5/3 with nonempty copy, lost build/final-reply replay, unchanged survivor owners, real replacement votes, loss-of-quorum and owned cleanup. RA models hold each survivor/final commit and reject premature or changed-owner admission; FM models require completed failover/deletion and fence each further loss during build/readmission. Arbitrary partial membership and new spare-repair LFUM overlaps remain gated. |
| S3b. Sequential static-spare cycles (implemented) | Start each explicit cycle from the latest completed membership, archive prior repair/deletion ownership, and exclude only exact processed predecessors removed by completed spare cycles from new-loss accounting. Shared RA distinguishes a completed CC used by a later ordinary failover from explicitly preserved interrupted-removal PC; shared Node forwards bound stale remote intent for native RA handling. | Both launchers qualify two cycles on target-plus-two pools at 3/3, 4/4, 3/2, 4/2, 4/3 and 5/3, including another Primary loss, another original Secondary and loss of the first replacement. Each cycle covers nonempty copy, lost build/final replies, old-request/reply fencing, unchanged survivors and owned cleanup; the second spare supplies a real final quorum vote. FM models fence each further loss; RA model/store tests preserve replay, old PC during interruption, private/failing commits and runtime ownership. More than two cycles are not process-qualified; automatic placement, dynamic joins, old-placement reuse and new spare-repair LFUM overlaps remain outside scope. |
| S4. Healthy 3/2 planned handoff (implemented) | Extend native P/S, S/P choreography with the unchanged S/S member, preserving 2/1. Shared RA validates unchanged exact membership, binds continuation to the former Primary and uses timed PC/CC read quorum plus deactivation-history/highest-LSN selection, without failover-only catch-up-capability redirection. Secondary activation commits metadata without an extra RAP request; all ACKs precede final RAP/FM completion. Shared mesh ingress admits the exact native peer continuation; launchers remain explicit-intent/process owners. | Both launchers qualify nonempty data, lost final reply/replay, old-writer fencing, immutable sizes, unchanged runtime/process owners and the remaining Secondary's actual quorum vote. Standalone covers either original Secondary as candidate and denies a fresh write after both Secondaries close. Shared model/store tests cover unequal/delayed progress, history selection, metadata-only activation with absent/pending/completed GetLSN, malformed identities/source and private/failed/unknown commits. FM records early endpoint updates without publishing readiness. S4a adds sequential handoff; S4b replaces the original restart-required gate with volatile Close/drop and separately requested spare rebuild. S4d adds healthy fixed-3/2 transfer-generation/LFUM overlap. Other sizes, abort and broader overlaps remain separately gated or unqualified. |
| S4a. Repeatable latest-membership handoff (implemented) | Each fresh handoff derives PC, roles, endpoints and exact lifetimes from the latest completed admission, repair or swap, not the original configuration. Retain that baseline during a new GetLSN query; clear prior query ownership when starting a new swap. Bound FM/peer ingress delegates current-role/source/epoch validation to shared RA, including the legacy two-member path. The test FM archives completed repair/swap owners and explicitly selects a current Secondary through `Cluster::transfer_primary_to(one_based_destination)`; repeating the same destination replays the current transition. | Shared model/store tests exercise candidate, former-Primary and unchanged-Secondary roles across repeated epochs, absent/pending/completed GetLSN, failed new-intent commits and stale RAP callbacks/requests. Both launchers qualify 2/1 repeats and 3/2 A-B-A-C with fresh writes after each transfer, lost final replies, stale earlier intent/completion fencing, unchanged owners, old-writer rejection and actual quorum/no-quorum. Local 3/2 cases transfer to and back from a freshly repaired Primary/Secondary placement or spare; standalone transfers after two 3/2 spare cycles and a completed generation round. Membership remains unchanged within each transfer. Abort, restart-required recovery, other sizes and concurrent transfer-generation/LFUM overlaps remain outside this increment. |
| S4b. Volatile Secondary restart-required handoff (implemented) | Replace S4's original restart gate with SF's missing/unknown/uncatchable Ready-Secondary handling. Preserve PC/CC quorum membership, project restart-pending members down to RAP and retry force Deactivate with invalid history. Shared Node/Hosting closes the exact volatile lifetime; committed DeactivateReply marks it down/Dropped without same-handoff rebuild. A subsequent explicit FM build/removal/admission restores target on a static spare. | Both launchers qualify a 3/2 missing-progress handoff with nonempty data, lost native final completion/replay, old-writer fencing, real disposal and unchanged survivors. The explicit spare subsequently supplies an actual quorum vote; losing it denies another fresh ACK. Model/store tests cover unknown/uncatchable progress, former-Primary and unchanged-Secondary Close, identity/history/source fencing, failed/unknown commits and normal metadata deletion. Shared progress-wait configuration retains SF's 30-second default. Persisted restart, same-handoff volatile rebuild, other restart-required sizes, swap abort and concurrent generation/LFUM overlap remain separately gated or unqualified. |
| S4c. Application crash after completed handoff (implemented) | Use the latest completed membership for shared RA failover/progress admission and closed volatile replacement, preserving interrupted-removal PC/history. The thin test FM admits a completed healthy swap as the next failover baseline and retains earlier transition receipts. Native completion remains authoritative. | Both launchers qualify fixed 3/2, either first candidate and loss of the new Primary, former Primary or unchanged Secondary. Explicit fresh-host repair on the same original Node restores target, then another handoff uses the rebuilt identity/history. Cases preserve nonempty writes, replay lost completion, fence earlier replies/Delete, retain Node/RA and survivor owners, prove predecessor cleanup and genuine quorum/no-quorum, and finish owned teardown. Model/store cases cover missing progress, malformed ownership/history and failed/unknown commits. Unfinished handoffs, broader sizes, persisted reopen, concurrent generation/LFUM and Node/FM restart remain outside this increment. |
| S4d. Healthy planned-handoff LFUM overlap (implemented) | Keep shared RA's generic committed inventory; the thin FM freezes the prior successful membership and explicit healthy fixed-3/2 transfer intent. Validate native demotion/continuation, queried Secondary PC, candidate GetLSN/catch-up, activation IC and stable completion views. Bound peer generations are a receive lower bound, not implicit local generation updates. Shared transport ignores stale peer messages without closing the original bound Channel; malformed envelopes/foreign incarnations remain fatal and fixed-FM refusal is unchanged. | Both launchers qualify either first candidate with held public demotion/Primary-role/final-RAP callbacks, missing actual progress, staggered updates, superseding uploads and delayed older ACKs across activation. Upload completion cannot supply progress, any Secondary's matching activation or final RAP/FM completion. Lost final reply replays at the new generation; nonempty writes, old-writer fencing, original owners, actual quorum/no-quorum and owned teardown remain checked. Shared model/store tests cover reverse/latest-membership views and failed/unknown commit barriers. Handoff crashes/abort, other sizes, restart-required/spare-pool overlaps, redirection and durable restart remain separate. |
| Follow-on size-dependent transitions | Migrate remaining named-profile production paths and their tests to shared size/membership invariants as each transition is qualified. General planned transfer, broader test-FM LFUM overlap admission and live service-size updates need their own source-derived gates; S2 does not enable them implicitly. | Fixed sizes may remain test inputs, not general production admission rules. Keep unsupported functionality explicit and preserve native wire contracts. |

Backward compatibility for runner configuration, launcher profile names and
size-specific aliases/defaults is not required for this work. Update dependent
callers and tests rather than adding a legacy configuration path. This does
not relax native SF message or public runtime/data-replicator contracts.

Reliability validation/execution remains in shared RA/Node/Hosting; the FM
supplies explicit membership intent and launchers own transport/processes.
Use public runtime/data-replicator contracts for tests, not engine hooks.
Each increment requires focused shared model/store tests, real-process checks
for its admitted launchers, formatting/linting and updated current-status docs.
This plan does not enable dynamic resizing, restart recovery, arbitrary
multi-loss recovery or native FM/Federation interoperability.

#### LFUM alignment plan

The local CLI runs the scenario FM in `fube-fm`, with bounded controller
management IPC and unchanged native Node exchanges. Live-session
`LFUMUpload` reports inventory for a generation update. It neither replaces
[startup reporting](#r1-startup-and-replica-reporting) nor requires the
scenario FM to implement SF rebuild. The overlap cases below are additional
qualification, not prerequisites for R1.

Source baseline: Service Fabric
`3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d`. The
[current contract/source map](MinimalFmCluster.md#live-session-lfum-upload) is
the implementation reference; this table tracks remaining work, not release
history. **Repeated cycles, repair-Secondary deactivation with held role/uploads
cancelled fixed-3/2 original-Node repair copy/build and pre-replacement removal
supersession at 5/3 with 3/2 refusal are qualified in both launchers.
Broader interruption and restoration overlaps remain separate work.**

SF queues inventory reads over the owner's entity set, rather than enabling
LFUM one reconfiguration lineage at a time. Keep that generic shared RA path.
Extend the test FM only to validate known identities and admitted intent; do not
move RA policy, reconstruction or writer selection into either launcher.

| Work item | Prerequisite and scope | Completion gate |
|---|---|---|
| Contract closure (alongside A/B) | Preserve generic reads and independent uploads; close remaining common-layer scheduling/closing gaps against SF before claiming complete LFUM parity. Fube uses the configured retry base interval; SF additionally applies configurable additive jitter. | Port/qualify the native retry-delay bounds without resampling the body or weakening request ownership. Test accepted snapshot/upload work during closing and failed/unknown commit barriers. Retain explicit unsupported transport/restart profiles rather than implying native Federation recovery. |
| A. Broader interrupted live-session repair | Both launchers qualify repeated cycles, native deactivation during fresh Secondary activation and fixed-3/2 original-Node repair copy/build cancellation. Pre-replacement Secondary-removal supersession additionally qualifies LFUM at 5/3 and no-quorum refusal at 3/2, from undelivered removal, committed deactivation and local completion awaiting its final FM reply. Shared RA's existing history/quorum/phase policy remains unchanged; the FM validates only known committed views and retained explicit intent. Remaining: broader interruption sizes/lineages and LFUM during subsequent sequential restoration, Secondary-loss repair/cancellation or spare replacement. | Retain original PC/CC and independent IC, including query-only survivor views, across older uploads/retries and stale/duplicate/lost replies. Missing actual progress or quorum cannot be supplied by inventory ACK. Every native activation and final RAP/FM completion remains required. Preserve original owners, survivor data and independent physical cleanup; no successor, automatic repair or old-runtime adoption. A completed generation must not permanently veto separately requested existing restoration after native completion and processed predecessor deletion. |
| B. Transfer and candidate-redirection overlaps | S4d qualifies healthy fixed-3/2 transfer-generation/LFUM overlap in both launchers, with either original Secondary as first candidate. Shared model/store coverage includes reverse/latest-membership phase views. Broader sizes, repeated/repaired/spare-pool process overlaps, restart-required handoff and candidate redirection remain separate qualifications; inventory support alone does not enable them. | Preserve demotion/continuation, timed GetLSN quorum/history selection, catch-up, every Secondary's metadata activation and final RAP barriers. Completed demotion reports the previous Primary correctly; redirection reverts CC roles to PC. Frozen uploads and stale ACKs remain independently owned; stale peer generations cannot destroy the bound session. ACK cannot finish transfer or make FM's final configuration ready; preserve separate native early-endpoint publication and old-writer fencing. |

For each increment, update the source-derived scenario mapping and run the
shared model/store tests plus real-process acceptance for each admitted
launcher/profile. Cover accepted work completing while RA begins closing,
multi-entity barriers, failed/unknown commits, capacity and independent cleanup
where applicable. Use public runtime/data-replicator contracts for application
barriers, not engine-specific hooks. Codec/schema/helper evidence, normalized
original C++ handler traces and native FM/Federation interoperability are
different evidence tiers: close missing native evidence alongside each enabled
contract, rather than treating the final process test as full SF parity.

#### Supported replica choreography

The endpoint helper preserves the native separation from FM message state.
Its timeout and pending/completed/reset behavior now integrate with real RAP
endpoint updates and FM replies in the bounded planned-Primary-transfer path.
Native invariants still require active reconfiguration; ordinary singleton Open
does not fabricate a reconfiguration to publish a fresh endpoint.

The bounded stage-4
[peer Idle profile](MinimalFmCluster.md#peer-created-idle-replica-stage-4-increment)
uses fresh startup and the original fixed FM generation. Primary RA issues
CreateReplica to the exact original peer; destination RA commits before
registration/Open and before publishing the native reply with its real
replication endpoint. Idle remains InBuild and non-serving. The reply records
remote Open only; separate `Cluster::build_idle_replica()` explicitly requests
real RAP build/copy. Its original-session semantic completion proves the
copy/application-ACK barrier, including nonempty state and retry results;
continuing writes are also applied and ACKed on the destination. The Idle stays
non-serving and unconfigured. Manual copy infers no AddReplicaReply. Separate
`Cluster::add_idle_replica()` now sends native FM AddReplica, automatically
continues peer Open into RAP build, and emits AddReplicaReply only after matching
build success. Primary/FM bookkeeping becomes Ready/Idle, while the actual
destination remains Idle/InBuild. Lost replies retry/replay the original
request/result without another Open/build; creation failures require cleanup,
ordinary build errors retain pending retry, and Close/removal fence late success.
No active membership, catch-up quorum or quorum change is inferred from Idle
build. Restart/FMM remain gated; LFUM coverage follows its separate plan above.
Explicit `Cluster::remove_idle_replica()`
now abandons that opened original Idle through
ReplicatorRemoveIdleReplica/Reply, fencing late build completion and retaining
terminal incarnation tombstones. Failed-build retries instead use RAP's
nonterminal cleanup before rebuilding; no successful build implicitly requests
removal. Neither path disposes the destination service or changes membership.
FM `remove_idle_replica_via_fm()` also cancels the original pending creation:
native InCreate removal replies with the original InBuild descriptor and no RAP
call. A late destination Open remains an owned non-serving lifetime, not deletion
or permission to build; if Open wins at the Primary, post-Open RAP removal applies.
An original failed creation now marks FM to-be-dropped/pending-remove while
retaining its Add error. Its original descriptor is echoed by the Primary's
absent-after-abort path without RAP. Semantic completion clears pending-remove,
not the failed Add outcome or the independent destination cleanup obligation.
`delete_idle_replica_via_fm()` now separately authorizes normal deletion of the
already-opened original abandoned destination. Its matching DeleteReplicaReply
and original disposal/committed-Close/exact-usage-release receipt are independent
barriers; only their join completes destination cleanup. Native FM does not wait
for Primary RemoveReplicaReply to schedule destination Delete, and deletion
cannot clear pending-remove. Reply-loss retry/replay, held provider/service
disposal, delayed peer traffic and real copied-data deletion preserve original
ownership and healthy Primary serving. No new wire shape or active membership
is introduced. For the original unanswered FM Add, normal Delete can now precede
destination CreateReplica: the native missing-FT tombstone/reply joins an
independently validated applied-Delete absence sidecar, with zero Open/Close,
lookup or usage history. Completion explicitly says `never_created`, not
`disposed`; late creation is ignored and cannot acquire a lifetime. Lost replies,
commit barriers, independent Primary pending-remove and public original-child
acceptance preserve that distinction. Registered in-flight Open now follows
native Delete/Close cancellation and retries until the original callback and
resources drain; returned controls are aborted before the service, not discarded.
That branch requires genuine disposal proof, never absence, and retains the
independent Primary pending-remove and commit barriers. Controlled provider/service
holds, lost replies, late traffic and original child adapters exercise it.
Pre-registration Opening now follows native immediate Close without runtime
registration, preserving the original 1/1 FT description. Applied creation/Delete
lineage and drained late lookup/acquisition ownership produce a distinct
`pre_open_cancelled` proof, never disposal or zero-history absence. Native
reply/proof joins, held real acquisitions, late registration and public original
child adapters preserve the independent cleanup/removal barriers.
Known pre-Open registration failure now supports normal closed Delete without
RAP Close, joining applied original failure/lookup/creation and separate Delete
lineage with exact drained local ownership. The failed Add/error survives;
`failed_registration` completion is neither runtime disposal, pre-Open
cancellation nor zero-history absence. Controlled real Hosting/process/Channel
acceptance selects the existing native Drop=1 policy; production defaults are
unchanged. Late offers/registration/Create, reply replay and commit/owner
barriers are qualified separately from native C++ handler execution.
Terminal runtime Open failure now joins original-runtime Abort/final-release
reply provenance, Applied failure, exact original usage release and separate
Applied closed Delete without RAP Close. `failed-open-deletion.json` remains
distinct from successful-Close and no-runtime proofs. FM freezes the Add error;
`failed_open` completion retains that failure and independent pending-remove.
Actual provider/service disposal holds, lost-reply replay, late Create/Add and
healthy Primary writes use the existing native dynamic Open Drop=1 policy for
controlled Node/process/Channel qualification, without changing production
defaults.
The original opened Idle's AppHostDown now retains native ReplicaDown stage,
sends the dropped wire entry immediately and retries at the existing 30-second
interval. FM requires its original Add and live destination node session,
returns the processed ACK list and tracks closed metadata Delete separately
from disposal. Pending versus acknowledged Add and independent owner/commit
barriers have model/store coverage; actual two-child acceptance kills the
destination app, holds Primary removal, loses/replays ACK and metadata replies
and verifies healthy Primary writes. Historical Add replies remain retained
without restoring readiness. No cleanup sidecar or replacement is fabricated.
Normal Close started from the original opened Idle now retains its origin
through Closing; AppHostDown can supersede it without converting partial
provider/service cleanup or late Close replies into disposal proof.
Controlled owned-Node/process/Channel acceptance holds real provider/service
cleanup, kills the app and verifies existing report/ACK/metadata and independent
Primary removal/write behavior. Close/loss/ACK commit barriers and both race
outcomes have model/store coverage. No child-node Close-control feature,
wire shape, retry cadence or native handler qualification is added.
Successful normal Close now records a distinct Applied terminal origin and
uses the native down-stage/dropped-list report, processed ACK and closed
metadata deletion without HostDown or a second RAP Close. Actual original
disposal/usage proof remains stable and independently observable before ACK
and after metadata replay; it is not FM retirement/replacement authority in
this terminal-report flow. Held provider/service disposal and the real native
30-second lost-ACK retry have controlled Node/process/Channel coverage, with
separate completion/ACK commit tests and continued Primary writes/removal.
Normal opened-Idle Drop now uses OnDropped/ReplicaDropped stage instead,
with dropped-description ACK eligibility before and after the first retry.
Committed original Close/Drop intent and matching successful RAP completion
remain separate from disposal proof, FM ACK/closed metadata deletion and
Primary pending-remove. Held provider/service disposal, actual 30-second
lost-ACK retry, stable proof/metadata replay and original Primary writes have
controlled Node/process/Channel coverage; intent/completion/ACK commits, both
ACK lists, late relabeling and excluded origins have model/store coverage.
Matching HostDown during the original committed opened-origin Drop now supersedes
it through AppHostDown/ReplicaDown. Late RAP replies cannot certify disposal;
successful Drop committing first retains ReplicaDropped and genuine disposal
proof. Held provider/service process loss, an actual 30-second lost-ACK retry,
metadata replay, independent Primary removal/writes and separate
intent/loss/ACK commit/race barriers qualify this bounded extension.
Normal non-force Abort now uses RAP Abort (`flags=4`) and native
OnDropped/ReplicaDropped reporting after actual cleanup and committed completion.
Node/RA share original opened-peer lineage admission; local-only, initial-Open
and arbitrary closed lifetimes remain rejected. Abort cannot supersede pending
closure merely because registration disappeared or relabel closed report state.
Actual original disposal/accounting proof remains independent of FM ACK/closed
metadata deletion and Primary pending-remove. Held provider/service Abort
disposal, actual lost-ACK retry, stable proof/metadata replay and Primary writes
have controlled Node/process/Channel coverage; admission, both ACK lists and
intent/completion/ACK commit barriers have model/store coverage.
The original-session Delete matrix is now complete within the volatile fixed
profile: normal Delete waits/retries across existing closure, closed Delete is
metadata-only, errors escalate through real Abort, and explicit force uses native
Obliterate/owned-host termination or no-registration/closed completion.
Locally deleted FTs retain message stage None; no synthetic report is left by
Delete-error ForceAbort or loss during normal Delete. Native replies join
original disposal, absence, cancellation, known failure or positive owned-process
loss independently of Primary pending-remove. Actual applied histories survive
later app exit with the same Node owner, never owner adoption; creation races
can supply the actual stronger cleanup fact without rewriting the Add outcome.
Unproved metadata and original owner loss stay incomplete/unknown.
The consolidated model/store and actual process/Channel matrix includes held
cleanup, force supersession, no-runtime force, proof conflicts, commit uncertainty
and reply replay. HostDown during Abort and failed/ForceAbort reporting outside
explicit Delete, broader unknown/foreign identities, broader replacement and recovery
remain separate gates. No wire schema, timer or native handler qualification changes.
These cases do not establish startup reporting or complete remote replica
lifecycle coverage.

Stage-two codec evidence contains 101 bidirectional cases, 73 types/233 fields,
105 bundle files and 26 native truncation rejections. Native-derived model/store
and actual native-free process/IPC tests do not supply complete normalized C++
handler traces or native FM/Federation interoperability.

## 10. Limits and remaining implementation choices

SQLite solves local transactions, not state-machine correctness, app-data
durability, distributed fencing, FM recovery or cluster consensus. Do not use
its success to weaken runtime leases, quorum rules or native profile admission.

P1 selects the binding/build policy, opaque record format, finite budgets and
supervised writer-failure policy in the [store profile](RaStore.md). The selected
entity envelope is implemented in [the minimal P2 seam](RaProtocolFoundation.md);
broader entity codecs, general live executor restart and explicit migration remain unimplemented.
Add atomic batch semantics only where real cross-record invariants require
them. Preserve all RA-owned message contracts without porting the FM.
Broader native RA feature parity, persisted
service storage, warm app adoption, transparent FM restart and native database
migration require separate qualification beyond message preservation.

Follow the [RA port roadmap](#ra-port-roadmap) for the
remaining dependency order and the P1–P5/M1–M4 gates for qualification.
This design document itself supplies no runnable cluster commands or evidence
of the unimplemented stages.

[native-store]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/ra/Storage.Api.IKeyValueStore.h#L16-L64
[native-adapter]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/ra/Storage.LocalStoreAdapter.cpp#L205-L245
[native-config]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Store/StoreConfig.h#L177-L182
[native-factory]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Store/StoreFactory.cpp#L75-L105
[native-local]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Store/TSLocalStore.cpp#L795-L805
[native-entity-map]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/ra/Infrastructure.EntityMap.h#L226-L288
[native-actions]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/ra/Infrastructure.EntityJobItem.h#L228-L278
[native-fields]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/ra/FailoverUnit.h#L566-L577
[native-load]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/ra/LocalStorageInitializer.cpp#L34-L93
[native-fixup]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/ra/FailoverUnit.cpp#L3962-L3996
[native-dependencies]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/ra/IReconfigurationAgent.h#L68-L80
[native-store-tests]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/ra/Test.Functional.Storage.KeyValueStore.cpp#L24-L35
[native-rs-messages]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/common/RSMessage.cpp
[native-message-metadata]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/ra/Communication.MessageMetadataTable.cpp
[native-replica-up]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/common/ReplicaUpMessageBody.h
[sqlite-wal]: https://www.sqlite.org/wal.html#performance_considerations
