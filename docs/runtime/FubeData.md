# Fube Data: classic V1 replicator design

**Goal:** align `fube-data` with Service Fabric's V1 replication components
while keeping one serialized Rust engine per replica. Refactor the existing
crate in place, preserving its public API, transport and runtime integration.

[ReplicatorState](../../crates/libs/fube-data/src/replicator_state.rs)
owns lifecycle transitions and role eligibility. [ReplicationQueueManager](../../crates/libs/fube-data/src/replication_queue_manager.rs)
owns queue policy. [SecondaryCopyReceiver](../../crates/libs/fube-data/src/secondary_copy_receiver.rs)
and [SecondaryReplicationReceiver](../../crates/libs/fube-data/src/secondary_replication_receiver.rs)
track their own delivery and ACK progress. [SecondaryReplicator](../../crates/libs/fube-data/src/secondary_replicator.rs)
coordinates both receivers and primary changes. [AckSender](../../crates/libs/fube-data/src/ack_sender.rs)
schedules replies.

[PrimaryReplicator](../../crates/libs/fube-data/src/primary_replicator.rs) owns
write admission, pending completions and the catch-up operation.
[ReplicaManager](../../crates/libs/fube-data/src/replica_manager.rs) evaluates
membership, quorum and catch-up progress. [ReplicationSession](../../crates/libs/fube-data/src/replication_session.rs)
tracks one peer's progress. [CopySender](../../crates/libs/fube-data/src/copy_sender.rs)
manages its snapshot and build completion. Both use [ReliableOperationSender](../../crates/libs/fube-data/src/reliable_operation_sender.rs)
for delivery and retries. The [engine owner](../../crates/libs/fube-data/src/engine.rs)
coordinates [provider jobs](../../crates/libs/fube-data/src/provider_jobs.rs).
[OperationDelivery](../../crates/libs/fube-data/src/operation_delivery.rs)
shares one bounded capture budget between the two service streams.

## Scope and authority

The replicator supports volatile and persisted providers with explicit service
acknowledgments (ACKs). The cluster decides membership, placement, roles and epochs. The
replicator moves operations between replicas and tracks their progress.
The service owns application state. A quorum ACK does not guarantee disk
durability or commit an upper-layer transaction.

## Component ownership

```text
FabricReplicator                 Public control and state views
└── Engine                       Event ordering, resources and shutdown
    ├── ReplicatorState          Lifecycle and role/epoch admission plans
    ├── Replicator control       Drain, provider barriers and role transfer
    ├── ProviderJobs             Callback start, typed results and retirement
    ├── OperationDelivery        Stream lifetime, permits and ACK deadlines
    ├── ReplicationQueueManager  Transferable history and queue policy
    └── Active role
        ├── PrimaryReplicator
        │   └── ReplicaManager   Membership, quorum and catch-up
        │       └── ReplicationSession per peer
        │           ├── ReliableOperationSender
        │           └── CopySender during build
        └── SecondaryReplicator
            ├── SecondaryCopyReceiver
            ├── SecondaryReplicationReceiver
            └── AckSender
```

Primary and secondary are alternative roles. Each component owns its protocol
state and rules, not a separate task or lock. The engine routes events and
runs bounded work. It should not decide quorum, copy boundaries or ACK policy.
Both roles reuse the [ordered queue](../../crates/libs/fube-data/src/queue.rs).

### Execution and completion

[Hosted construction](../../crates/libs/fube-data/src/engine_construction.rs)
binds the runtime's execution and partition services without querying the
provider. The first Opened progress query or first primary initializes
progress. Only unit tests can bind an already-open standalone replica.

The [owner loop](../../crates/libs/fube-data/src/engine_loop.rs) selects one
event, applies it and publishes the resulting state under the same admission
lock as Stop. It releases that lock before delivering [replies](../../crates/libs/fube-data/src/engine_replies.rs)
and starting user callbacks. An accepted write's identity is delivered before
the next Stop check. A control reply awaiting disposal does not block other
events. Shutdown cancels and joins the callback tasks and waits for actual
capture disposal before retiring the provider and transport.

### Runtime/replication boundary

`fube-runtime` validates cluster commands and supplies partition access.
The [public facade](../../crates/libs/fube-data/src/fabric_replicator.rs) and
[runtime adapter](../../crates/libs/fube-data/src/hosting.rs) share one engine.
Only the adapter can apply cluster configuration, build or remove replicas.
Diagnostics grant no authority.

### Production boundary

The dependency direction is `fube-runtime → fube-data → fube-core / furpc`.
Production replication needs no native SF libraries. [Transactional replication](FubeTxn.md)
uses the public V1 contracts, not engine internals.

## Replication behavior

### Owned API and provider obligations

The primary checks write access before assigning a sequence number. The
service applies the accepted operation locally before waiting for quorum.
Canceling that wait does not undo the write. On a secondary, the service
acknowledges each operation after applying it, not merely after receiving it.
An acknowledged operation still occupies a capture slot while the service
holds it. Releasing the last reference wakes blocked delivery.

### Configuration, quorum and retention

Current and previous configurations share sessions but vote separately.
The replica manager admits replacement routes together before retiring voters.
Even a previous quorum of one can require a remote replica's apply ACK.
Commitment, catch-up and release of retained history are separate decisions.
Only one catch-up can be pending on a primary. Cancellation wakes the engine
without waiting for network traffic, and retirement cancels the pending wait.

StartCopy, copy and replication use independent send windows. Progress expands
a window; repeated stalls shrink it. Receipt stops payload retries. If only
application progress is missing, the sender requests an ACK on its timer.

### Copy horizon and build completion

The primary queue manager chooses which operations belong in the initial
snapshot and which follow through replication. Classic copy uses the greater
of current commitment and committed progress saved at configuration changes,
not live votes from the previous configuration alone. Only an
explicitly capable provider can copy through the latest assigned operation.

RAP supplies the validated service's `HasPersistedState` at construction,
independently of that horizon (`ComStatefulServicePartition.cpp:164-187`).
Volatile builds establish copy on the ordinary StartCopy ACK and pass `None`
to `get_copy_state`. For persisted builds:

1. StartCopy starts one secondary `get_copy_context` enumeration. A normal
   replication ACK alone cannot establish the build. The first context
   operation, even a null end marker, establishes it.
2. The primary passes a live [ordered stream](../../crates/libs/fube-data/src/copy_context_receiver.rs)
   to `get_copy_state`. Forward copy can start before context EOS. Empty
   operations and empty segments remain data.
3. The reverse sender retries until `CopyContextAck` covers the contiguous
   prefix, including EOS. These receipts require no service ACK and cannot
   vote for replication or complete the forward build. Secondary context
   errors travel in the combined ACK.

Reverse context has a separate per-engine queue with the same operation
and byte limits as the forward budget. A provider waiting for context can
already hold a full forward GetNext reservation. Unread context retains its
charge until consumption or cleanup. The [public RAP tests](../../crates/libs/fube-runtime/tests/replication_sdk.rs)
exercise this path between Rust providers, not a mixed-native persisted build.

The service can consume replication while copy is still open. Providers that
install a snapshot in place, such as `MemoryProvider`, read copy first.
Replication preserves operation order and drains earlier ACKs before crossing
an original operation epoch.

Copy end-of-stream lets the service flush and acknowledge its final batch.
The copy sender owns enumeration and reserves capacity before each GetNext.
It freezes the replication tail at the final item. The owner checks both
actor and session identity before accepting a callback result.
Build success requires both copy and replication progress. A replication ACK
cannot count toward quorum while the replica's snapshot is unacknowledged.
A completed idle build releases its copy slot but retains replication history
until configuration adoption or removal.

The secondary sends combined ACKs immediately, without a batch timer. An ACK
request cannot select a primary. Replies stay on the admitted connection;
only a cluster-projected primary can be contacted before receiving traffic.

### Role changes

The [control coordinator](../../crates/libs/fube-data/src/replicator_control.rs)
validates each transition before changing state. Only a live secondary exposes
operation streams. Idle-to-active retains them, even during a pending secondary
UpdateEpoch. That update drains its frozen receive boundary without completing
a second role change or restoring the old idle role. Promotion to primary drains
outstanding replication. Removal cancels work without requiring a finished
copy. Demotion creates fresh streams and retains committed queue history
within the secondary's capacity without applying those operations again.
Retired streams and late ACKs cannot affect a new role.

## Verification

With the `qualification` feature, `Settings::drop_replication_from` can
simulate one-way loss from an exact transport actor (partition, replica
and incarnation). Only replication packets are discarded before queue
admission; copy and control are unaffected. The default is no loss. The
[R27 fixture](../cluster/ExternalRaDispatch.md#r27-drained-redirect-handover)
uses this to keep a lagging Secondary responsive without overriding progress.

For each component, compare against the [native V1 source][sf], test its
decisions without a network, then verify integration through the public API.
Use [native interoperability tests](../Development.md#volatile-classic-v1-replication)
in both replication directions before claiming compatibility.

## Executed qualification

### Engine ownership (2026-12-24)

All 17 `native-data` scenarios passed at `6100d32` on a five-node Linux
x86-64 onebox running SF 11.8.121.4. This covered both mixed-native
replication directions, no-write moves, copy cancellation, epoch
interruption, quorum interruption and provider data loss. The independent
CI evidence validator passed locally, and teardown verified the owned
container, volume and network absent. The overlapping idle activation and
epoch drain is covered separately by a [deterministic regression](../../crates/libs/fube-data/src/engine_tests.rs).

### Component refactor (2026-12-24)

All 17 `native-data` scenarios passed locally at `73f29f9` against SF
11.8.121.4 on a five-node Linux x86-64 onebox. Both replication directions
passed, including four no-write primary moves per direction. The local
evidence validator passed and teardown verified the original resources absent.

The first deployment passed 16/17: SF rejected removal of an `InBuild`
replica with `FABRIC_E_INVALID_REPLICA_STATE`. A fresh deployment of the
unchanged bundle passed the complete profile. This does not qualify the
separate Rust-only or full legacy profiles.

### Furpc native-data qualification (2026-11-20)

All 17 scenarios passed at `154b4f1` on Linux x86-64 with SF 11.8.121.4,
volatile state, explicit service ACKs and trusted clear loopback. This is
historical evidence, not qualification of the redesign. See the [full report][report]
and [earlier implementation and audit notes][archive].

[sf]: https://github.com/microsoft/service-fabric/tree/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Replication
[report]: https://github.com/youyuanwu/fube/blob/42cd315227b50c21495d48f3ef7485031c293ad0/docs/runtime/FubeData.md#furpc-native-data-qualification-2026-11-20
[archive]: https://github.com/youyuanwu/fube/blob/42cd315227b50c21495d48f3ef7485031c293ad0/docs/runtime/FubeData.md
