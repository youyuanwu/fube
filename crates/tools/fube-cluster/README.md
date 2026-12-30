# Bounded native-free FM cluster

The CLI supervises a separate `fube-fm` child and, by default, two child processes
running the existing local RA/Hosting/runtime. FM records persist in a private
SQLite store; live sessions and operation owners remain in memory.
The default stateless mode supports the fixed
`ClusterStatelessApp/ClusterService/Code/ClusterStatelessType` package. This is
not native Federation interoperability, full M1, general crash recovery or a general
service host. Node failures and cold rejoins use the explicit controls below;
there is no automatic failure detector or restart policy.

The reusable native wire, retained-effect/timer and semantic-ACK adapter lives
in [`fube_node::control`](../../libs/fube-node/src/control/mod.rs). This launcher
still owns profile admission, parent controls and physical cleanup. Sharing
that adapter does not by itself provide a standalone container Node.

## FM process boundary

```text
fube-cluster -- JSON management over stdin/stdout --> fube-fm
      |                                                |
      +-- owns Node processes <-- native reliability --+
                     |
                owns app hosts
```

Building this package's binaries also builds `fube-fm`. The controller locates
it beside `fube-cluster`; use `--fm-executable /absolute/path/to/fube-fm` to select
another build. The supervisor prepares the package and private static launch
manifest, starts FM, then starts and binds the exact original Nodes. Only the
supervisor owns Node process capabilities, peer-connect controls and final
physical cleanup. The extracted manager owns the ledger, native FM Channels,
message dispatch, retries and explicit membership intent. It drives native work
even while the controller is not polling. Reliability execution remains in
shared Node/RA/Hosting.

The supervisor-to-FM process interface uses newline-delimited JSON, with requests
bounded to 64 KiB and status-bearing responses to 8 MiB including the newline.
These response limits are separate from unchanged native message limits.
Request IDs strictly increase and reply IDs must match.
For example, `{"id":1,"operation":{"action":"status"}}` requests a snapshot;
`{"id":2,"operation":{"action":"command","command":{"op":"create","action":"create","node":1}}}`
submits an ordinary retained command after Node attachment. Results distinguish
rejection, pending native work and actual native completion. Native requests and
semantic replies are unchanged: this IPC is not a new SF message or serving
authority. Protocol stdout is separate from diagnostic stderr. Malformed,
oversized, truncated or miscorrelated traffic fails explicitly; uncertain
exchanges are not retried on a new FM.

Supervisor-to-Node commands use the shared typed
[`NodeControl` protocol](src/process_control.rs), serialized in an envelope with
the exact launch session and capability. Admission, stop, peer dialing,
host replacement and peer fencing/rebinding are enum variants, not positional
text arguments. Node frames are bounded to 256 bytes including the newline;
FM and Node interfaces share cancellation-safe framing that retains partial
input across polls. Complete Node frames are decoded once and checked against
the owning launch before [typed dispatch](src/node.rs). Profile, replica-owner
and [fencing checks](src/node/peers.rs) remain domain validation. These private
process messages are not native SF reliability traffic.

The first executable profile is same-host, fresh-start and statically configured.
`fube-fm --config <deployment/fm.json>` consumes the supervisor's versioned list
of private Node launch files. Its attachment and physical-cleanup validation
still use source-bound local Node metadata/receipts. It is not yet a general
listener for independently configured `fube-node` deployments. The controlled
[planned FM restart](#planned-fm-only-restart) below is the only supported
FM reconnect/reopen path; lost-store rebuild, automatic placement and replicated
FM service remain outside this profile.
EOF closes the FM's Channels, not the Node processes. FM loss leaves the original
writer running, marks controller observations uncertain and rejects further
management work; the supervisor still cleans its owned Nodes. Abnormal FM exit
prevents a clean deployment handoff even if local Node cleanup succeeds.
Normal shutdown first stops FM intent/retries, fences prior ordered native
ingress and joins the FM process, then stops all Nodes before awaiting any
sibling's cleanup. The fence is not reconfiguration completion. FM returns the
exact predecessor cleanup owners as well as current metadata; the supervisor
still verifies actual replacement receipts and physical retirement, including
a repair interrupted before its fresh host was admitted by FM.

Library qualification can continue to use `Cluster::start()` with the same
manager embedded for precise message/commit fault scheduling.
`Cluster::start_with_fm(path).await` uses process management IPC instead.
`begin_generation_round().await` works with either owner; the older synchronous
`begin_generation_handshake()` is embedded-only. Direct peer/runtime test
controls are not exposed as FM management actions.

## Planned FM-only restart

Separate-FM deployments support an explicit, planned restart while their original
Nodes, RA instances and application hosts remain alive:

```json
{"op":"restart-manager","action":"restart-fm"}
```

The equivalent library API is `Cluster::restart_fm("restart-manager").await`.
Embedded FM restart is not enabled. The operation retains progress and process
owners across caller cancellation; `drive()` or a semantic operation wait resumes
the same restart. Repeating the operation ID observes its original outcome, never
restarts another process. While restart owns progress, lifecycle controls are
fenced; status and shutdown remain available.
Only the initial read-only admission rejection can release this fence on failure.
Once inventory/restart effects may have started, failed or uncertain reconciliation,
suspension, close or process cleanup keeps the restart owner fenced, even without
a successful handoff response.

Admission requires healthy, quiescent stateless/singleton deployments or a completed
active replicated membership. Pending/unknown commits, generation uploads,
creation/deletion, node controls, service updates and reconfiguration reject before
stopping FM. Retired replica records, Idle-only builds, prior NodeDown/rejoin and
host-repair/removal/deletion histories are conservatively excluded from this first
slice rather than being silently forgotten.

Completed service updates clear the durable service-level pending flag only after
all required current replicas confirm the current version. A configuration reply
does not credit replica service versions. If a healthy completed membership lacks
those confirmations, the original FM first requests exact current-generation LFUM
inventory and persists each reporting Node's own confirmed version before
suspension. One Node's report never credits another replica. This also covers
completed legacy two- and three-replica memberships without inventing ACKs.

The supervisor first obtains attempt-bound Node receipts proving that local
execution and original protocol obligations drained. Live Hosting usage and local
retry timers are retained, not mistaken for unfinished execution or destroyed.
FM then fences prior ordered ingress, positively closes its store/Channels and
exits normally. Only after reaping that exact process does the supervisor authorize
each original Node to accept one replacement FM connection. Reconnect receipts bind
the original deployment, session, Node instance, PID and restart attempt. PIDs and
metadata never reconstruct process-control capabilities.

The replacement FM exclusively opens the existing identity-bound SQLite database;
it never falls back to creating or reinitializing a store. It loads Node, Service,
FU and persisted `Generation` records in one snapshot, retaining original revisions
for subsequent conditional writes. The clean handoff carries actual host metadata,
terminal command history and the last genuine completed configuration reply, not
a serialized Ledger or uncommitted tasks. That historical reply must match the
loaded membership and does not establish current serving state.
Reconstructed per-Node service expectations retain the exact local replica package
incarnation, rather than copying another Node's package instance from the shared
service description. Service-update management payloads use the qualified native
codec inside their bounded private JSON envelope.

All Node observations/endpoints initially remain Unknown. The replacement requests
fresh LFUM snapshots at the **persisted current generation**, validating exact Node,
service, epoch, membership, replica lifetime and endpoints against the loaded
catalog. Placement/recovery actions remain gated until every configured Node has
reconciled, including empty spares. No new replica, data-loss epoch, NodeUp success
or lifecycle ACK is invented from the database or handoff. Reconnection does not
repeat fresh empty-Node bootstrap for an already running RA.

This follows native FM's distinction between
[loading an intact catalog](https://github.com/microsoft/service-fabric/blob/51a7703a1f83749a9234d3ceb4296d8622e42cca/src/prod/src/Reliability/Failover/fm/FailoverManager.cpp#L230-L438)
and lost-store rebuild. Native nonempty-store load can complete without starting
`RebuildContext`; the all-Node inventory gate here is an additional conservative
requirement of this static composition. Generation changes in ordinary explicit
generation rounds now persist before their proposals/updates are released.

This is not crashed-FM recovery, arbitrary old-database adoption, full LFUM rebuild,
replicated role authority or durable RA/application storage. A failed post-close
restart stays fenced and retains cleanup owners; it cannot retry into a fresh
deployment. Normal shutdown still independently stops and verifies the original
Nodes/hosts before publishing a clean deployment handoff.

## Explicit NodeDown and restart

Recovery is always [Manual](#manual-scenario-controls), for both library and
foreground use. No recovery-mode flag is needed. Legacy scheduling and the
`--manual-recovery` opt-in flag have been removed. Private FM manifests must
explicitly declare `recovery_mode: "manual"`; missing or Legacy policies reject
rather than silently reinterpreting old intent. Use a fresh deployment after
the original owner has completed cleanup.

The supervisor accepts these ordinary foreground commands:

```json
{"op":"report-node1-down","action":"node-down","node":1}
{"op":"restart-node1","action":"restart-node","node":1}
```

Node numbers select an existing configured placement, including an unused spare.
The [driver](src/restart.rs) implements `Cluster::node_down` and
`Cluster::restart_node` for both embedded and separate FM ownership. The private
[management interface](src/management.rs) carries incarnation-bound fencing
evidence; it does not add a native RA NodeDown action.

`node-down` requires the original owned Node to have exited. It drains/reaps that
owned process group and independently observes that the recorded application
group cannot serve. It rejects a still-live Node and cannot kill or adopt a
process reconstructed from a PID. Socket closure alone remains **Unknown**.
This fence covers the owned Node/application groups, not escaped or unowned
processes.
The event records **Down** only for the exact deployment/session/Node incarnation.
Duplicate evidence is idempotent; stale evidence cannot take down a successor.

The [FM node lifecycle](src/fm/node_lifecycle.rs) records confirmed loss.
Explicit `reconfigure-partition` intent projects it into native replica
descriptions and sends ordinary DoReconfiguration to a surviving RA when
completed membership and surviving quorum permit it.
It does not wait for the dead RA's reply or manufacture deletion/disposal
receipts. Same-Primary removal and Primary failover preserve configured sizes
and complete through shared RA/RAP. The Down acknowledgment reports whether
replica reconfiguration is not requested, unnecessary or blocked; it is not recovery
completion.

`restart-node` requires a previously confirmed NodeDown and cannot stop a live
owner. Submit `stop-node`/`kill-node` and `node-down` first.
Replicated rejoin requires completed survivor metadata
describing the old member as down or removed. It then creates a
higher Node instance, fresh session/capability, private directory and
runtime/replica identities. FM remains alive. The new RA starts empty and must
complete NodeUp/final empty inventory. Surviving Nodes
[replace only the fenced peer incarnation](src/node/peers.rs), retaining their
own processes, applications and current serving authority. Old Links,
invocations and unsent peer obligations never retarget.

Explicit `rebuild-replica` issues a fresh AddInstance for stateless recovery.
For replicated volatile recovery it builds a fresh Idle from the surviving Primary and admits it
through normal configuration completion. The restarted replica is not
automatically promoted back to Primary. `node_controls` exposes retained command
completion, while `configuration.ready` and `repair.ready` describe the native
recovery boundaries. Repeating an operation ID never restarts another process;
changing its command content rejects.

Ordinary no-data-loss recovery requires one failed member, stable completed membership and sufficient
surviving quorum for minimum-preserving failure metadata. A down member can
remain at minimum until a copied replacement is admitted. Active transition/LFUM
overlaps, other multiple-failure shapes, singleton/all-copy volatile loss,
persisted-state adoption, crashed-FM restart and automatic placement/restart are not
enabled. The single-survivor exception is [explicit cold recovery](#explicit-cold-quorum-loss-recovery).
Blocked recovery is explicit; minimum is never lowered and empty data
is never presented as recovered data. An unused Node can rejoin without creating
a replica.

Shutdown retains physical Node-fencing evidence separately from graceful
RA/Hosting receipts in the [deployment handoff](src/interlock.rs). An unreported
owner loss still prevents a clean handoff. The
[executable restart cases](src/tests/restart.rs) cover live-node rejection,
external termination, stateless recreation, Primary/Secondary data rebuild,
repeated explicit restart, unchanged survivors and stale evidence.

**SQLite RA restart (library only).** With an embedded FM and either
`ServiceProfile::Stateless` or `ServiceProfile::StatefulSingleton`,
use `Cluster::start_with_ra_store()` instead of `start()` to give each
original RA a private SQLite store. After explicit stop or kill and
`node_down(node)`, `prepare_ra_restart(node)` rechecks both process groups
and the FM's committed receipt before reserving a fresh incarnation and
loading the [startup model](../../../docs/cluster/RustRaPort.md#r5c-supervisor-fenced-startup-preparation).
This is not a dry run: it writes the reservation and FT fixups. Repeating
the call observes the same operation. The returned model is read-only;
no NodeUp is sent, and the old Node stays Down. Before transfer, use
`abandon_ra_restart(node, &reserved)` with the exact `local_node()` value
to discard the preparation. The next reservation will be newer.

After preparation, call `restart_node_infrastructure(node)` or submit the
library `restart-node` command with a new operation ID. A new child claims
the reserved incarnation and the original database once. It must reconcile
the [exact initial inventory](../../../docs/cluster/RustRaPort.md#r5d-reserved-stateless-rejoin)
before starting Hosting. Both profiles refuse the fresh-empty shortcut
and the combined `restart_node` operation. For stateless services, use a
separate `rebuild_replica` request to create a replacement instance.

For a [volatile singleton](../../../docs/cluster/RustRaPort.md#r5i-volatile-singleton-inventory),
the database contains replica metadata, **not application data**. After
losing the sole Primary, the Node can rejoin but its replica stays absent.
Neither `create_partition` nor `rebuild_replica` can restore that service
without a surviving copy.

**Configured replica restart.** For exactly three embedded
`ServiceProfile::Stateful { target: 3, minimum: 2 }` Nodes, `start_with_ra_store()`
also supports rejoining a failed [Secondary](../../../docs/cluster/RustRaPort.md#r5k-configured-secondary-rejoin-and-rebuild)
or [Primary](../../../docs/cluster/RustRaPort.md#r5m-configured-primary-loss). Both survivors must remain live.

1. After `node_down`, save the exact `node_failures[].predecessor`, call
   `reconfigure_partition` with it and wait for completion. If the Primary
   failed, this must promote a surviving Secondary before preparation.
2. Call `prepare_ra_restart` and then `restart_node_infrastructure` on
   the failed placement. The new Node reconciles the historical drop and
   connects to both survivors. Its replica is still **absent**.
3. Submit `rebuild_replica` with the saved predecessor and the rejoined
   placement. Wait for completion before treating it as a voting Secondary.

The promoted Primary stays in charge. Rebuilding the former Primary does
not transfer the writer back. The combined `restart_node` shortcut and
spare destinations are not supported by this SQLite path.

If [a survivor app exits after preparation](../../../docs/cluster/RustRaPort.md#r5ai-survivor-loss-before-restart-handoff),
its live Node session is not enough to permit handoff. Before transfer
admission, `abandon_ra_restart` can retire the exact unpublished reservation.
After admission, a failed command stays `unknown` and the reservation
cannot be reused, even if the replacement never launched.

If [a survivor exits during recovered startup](../../../docs/cluster/RustRaPort.md#r5aj-survivor-loss-before-recovered-hosting-release),
the supervisor checks both survivors before preparing Hosting, launching
the replacement app and [publishing its profile](../../../docs/cluster/RustRaPort.md#r5ak-survivor-loss-before-recovered-profile-publication).
It checks again [before FM admits the published profile](../../../docs/cluster/RustRaPort.md#r5al-survivor-loss-before-recovered-profile-admission).
A failed check stops the replacement Node. `profile.json` can remain on
disk even though no peer routes changed and rebuild is blocked. After
launch, the supervisor must have observed the live replacement app and
both process groups must stop before `refence_ra_restart` can fence that
attempt. Re-fencing does not replace the missing survivor or authorize
another restart.

After profile admission the supervisor checks both survivor apps
[before each peer update](../../../docs/cluster/RustRaPort.md#r5am-survivor-loss-before-peer-updates),
[before accepting its receipt](../../../docs/cluster/RustRaPort.md#r5an-survivor-loss-before-peer-receipt-acceptance)
and [while confirming the connection](../../../docs/cluster/RustRaPort.md#r5ao-survivor-loss-during-peer-connection-confirmation).
If either app has exited, the replacement stops. An update can remain
pending even when the survivor has installed its listener. After
`DialPeer`, even two connection receipts do not prove a successful rejoin.
Do not resend an update or start a rebuild. The restart stays `unknown`: neither
`node_down` nor `refence_ra_restart` can complete this interrupted rejoin
with a missing survivor.

If [a survivor app exits after rejoin](../../../docs/cluster/RustRaPort.md#r5ap-survivor-loss-before-explicit-rebuild),
the completed restart stays `complete`, but `rebuild_replica` is refused
even if FM still shows both survivors as `Running`. The rejoined Node
stays live without a replica. No build was admitted, so there is no
operation to cancel or restart attempt to re-fence.

If a survivor app exits [during Idle copy](../../../docs/cluster/RustRaPort.md#r5aq-survivor-loss-during-idle-copy),
[before FM accepts the build reply](../../../docs/cluster/RustRaPort.md#r5ar-survivor-loss-before-build-reply-acceptance)
or [after acceptance but before membership admission](../../../docs/cluster/RustRaPort.md#r5as-survivor-loss-after-ready-idle-acceptance),
the admitted rebuild becomes `unknown` when the loss is observed. The
completed restart stays `complete`. FM retains an already accepted Ready
Idle and its replication endpoint, but the Idle is not a voter. Do not
report the destination down or cancel the build on the basis of a
survivor loss.

If a survivor app exits [after FM commits admission but before it sends
`DoReconfiguration`](../../../docs/cluster/RustRaPort.md#r5at-survivor-loss-before-admission-send),
FM keeps the committed epoch but withholds the queued request. Both the
configuration and rebuild are `unknown`. The catalog's proposed Secondary
role is not proof that the destination left its Ready Idle role.

After the Primary receives `DoReconfiguration`, both original survivor
apps must remain live through [catch-up](../../../docs/cluster/RustRaPort.md#r5au-survivor-loss-during-admission-catch-up),
[deactivation](../../../docs/cluster/RustRaPort.md#r5av-survivor-loss-during-admission-deactivation),
[activation](../../../docs/cluster/RustRaPort.md#r5aw-survivor-loss-during-admission-activation),
the [final runtime update](../../../docs/cluster/RustRaPort.md#r5ax-survivor-loss-during-the-final-runtime-update)
and [FM reply acceptance](../../../docs/cluster/RustRaPort.md#r5ay-survivor-loss-before-admission-reply-acceptance).
If either exits, the rebuild and configuration become `unknown` without
rolling back the epoch or cancelling work already running on the Nodes.
The destination may show local `Complete` while FM still records a Ready
Idle. Even a successful late reply cannot admit it. Do not use the
destination-down retry path: it requires both original survivors.

If the [rejoined Node exits before rebuild](../../../docs/cluster/RustRaPort.md#r5o-loss-after-rejoin-before-rebuild),
call `node_down` for that incarnation, then repeat step 2 with a new
operation ID. Do not repeat `reconfigure_partition` or use
`refence_ra_restart` for a completed rejoin. Step 3 still needs the
original failed replica, not a replica ID reserved by an absent Node.

If the rejoined Node dies in step 3 **before membership admission starts**,
call `node_down` and save **this Idle's** predecessor. This covers loss
[during copy](../../../docs/cluster/RustRaPort.md#r5s-node-loss-during-idle-copy),
[with the build reply in flight](../../../docs/cluster/RustRaPort.md#r5t-node-loss-before-build-reply-acceptance)
and [after FM accepts the Ready Idle](../../../docs/cluster/RustRaPort.md#r5u-ready-idle-loss-before-admission). Submit
`cancel_rebuild("cancel-copy", "build")`, where `"build"` is the pending
rebuild operation ID. Wait for `"cancel-copy"` to complete. Then repeat
steps 2 and 3 with new operation IDs and the Idle's predecessor. There
is no new membership removal or `delete_cancelled_repair` on the dead
Node. This requires both survivors and a known pending rebuild. A Ready
Idle does not vote. Once FM starts `DoReconfiguration`, this cancellation
path no longer applies.

If the destination dies [after FM starts admission but before first delivery](../../../docs/cluster/RustRaPort.md#r5aa-destination-loss-before-first-admission-delivery),
[during catch-up](../../../docs/cluster/RustRaPort.md#r5y-destination-loss-during-admission-catch-up),
[during deactivation](../../../docs/cluster/RustRaPort.md#r5z-destination-loss-during-deactivation),
[before committing Activate](../../../docs/cluster/RustRaPort.md#r5x-destination-loss-before-activate-commits),
[while applying Activate](../../../docs/cluster/RustRaPort.md#r5w-destination-loss-during-activation)
or [after activation during step 3](../../../docs/cluster/RustRaPort.md#r5v-destination-loss-after-activation),
call `node_down` and save that incarnation's predecessor. Keep calling
`drive()` until `configuration.reply` contains the Primary's successful
reply for the pending admission epoch. The retry marks only the failed
destination down. If it arrives first or [during catch-up installation](../../../docs/cluster/RustRaPort.md#r5ab-destination-loss-before-catch-up-installation),
the Primary also requests cleanup of any unadopted Idle session.
[Cleanup can still be pending after survivor activation](../../../docs/cluster/RustRaPort.md#r5ac-idle-cleanup-after-survivor-activation).
For a [failed cleanup](../../../docs/cluster/RustRaPort.md#r5ad-failed-idle-cleanup-after-survivor-activation),
check the matching `retained_work.remote_idles[].removal` on the Primary.
A nonzero `result` is the last failed attempt; keep driving the same admission.
If cleanup succeeded but the [final update failed](../../../docs/cluster/RustRaPort.md#r5ae-failed-final-update-after-idle-cleanup),
`retained_work.local_replica.configuration` stays in `End` with a nonzero
`error`. The Primary retries only that update.
If the [final reply is lost](../../../docs/cluster/RustRaPort.md#r5af-lost-final-down-admission-reply),
keep driving the pending admission. The Primary replays its committed
reply without repeating cleanup. Wait for FM to accept it before removal.
During catch-up, both quorums still require both survivors.
The surviving Secondary must still acknowledge deactivation and activation,
and the Primary must finish its runtime update. The original rebuild stays
`unknown`: the reply confirms membership history, not a live replica.
Use the saved predecessor to explicitly remove the down Secondary with
`reconfigure_partition`, wait for completion, then repeat steps 2 and 3.
If the [removal reply is lost](../../../docs/cluster/RustRaPort.md#r5ag-lost-explicit-removal-reply),
keep driving the same removal operation. Two current members do not prove
completion. Wait for FM to accept the replay before preparing restart.
If [a survivor drops during removal](../../../docs/cluster/RustRaPort.md#r5ah-survivor-loss-during-explicit-removal),
the operation becomes `unknown`. A delayed success reply cannot authorize
rejoin, even if the survivor's Node is still connected.
If SQLite still holds the earlier Idle epoch, keep that record intact.
The supervisor verifies the intervening admission and removal before
allowing the next rejoin.

If the [rebuilt Secondary fails after step 3 completes](../../../docs/cluster/RustRaPort.md#r5p-loss-of-a-rebuilt-secondary),
call `node_down` and repeat all three steps with new operation IDs. Save
the **new** predecessor for this failure. The previous replica no longer
identifies the member to remove or rebuild.

If the [Primary fails after step 3 completes](../../../docs/cluster/RustRaPort.md#r5q-primary-loss-after-rebuild),
the rebuilt Secondary can be promoted or remain the other voter. Use
the failed Primary's predecessor for all three steps. Both survivors
must match the latest completed membership and stay available.

For [another Primary loss after restoration](../../../docs/cluster/RustRaPort.md#r5r-repeated-primary-loss),
wait for the first rebuild to complete, then start a new cycle with
the current writer's `node_down` and fresh operation IDs. The former
writer is eligible for promotion as a rebuilt Secondary, not by virtue
of having been Primary.

If a wait is interrupted, repeat the **same** command or drive the original
operation using `wait_operation` or `drive`. For the direct API, repeat
the same infrastructure call. The supervisor retains one transfer and
reports a frozen snapshot with `ra_restart` while other controls are fenced.
An `unknown` outcome after transfer admission does not authorize another
launch. Use `shutdown()` to drain owners. See [interrupted handoff](../../../docs/cluster/RustRaPort.md#r5e-interrupted-stateless-handoff).

For a replacement child that exited **before FM profile admission** or
[during configured Secondary peer rebinding](../../../docs/cluster/RustRaPort.md#r5l-interrupted-secondary-peer-rebinding), retain the
`NodeInstance` from `cluster.prepare_ra_restart(node).await?.local_node().clone()` and call
`cluster.refence_ra_restart(node, &failed).await` under the same supervisor.
This [explicit fence](../../../docs/cluster/RustRaPort.md#r5f-re-fencing-a-failed-replacement-child)
does not kill the child or restart it. Only after it succeeds can you
prepare a higher incarnation, submit a new restart operation, then explicitly
rebuild using the original replica predecessor.

For an [interrupted former-Primary rejoin](../../../docs/cluster/RustRaPort.md#r5n-interrupted-former-primary-rejoin),
keep the promoted writer and the original `node_failures[].predecessor`.
Do not repeat promotion. If the child committed deletion but its reply
was lost, the next Node completes an empty upload before peer rebinding.
Neither an empty upload nor rejoining recreates the replica.

During rebinding the two survivors may have accepted different Node
incarnations. The supervisor checks each route separately. A missing
acknowledgement for an issued peer update blocks re-fencing; if the
original receipt arrives later, repeat the fence, not the launch.

[Hosting preparation and app launch](../../../docs/cluster/RustRaPort.md#r5h-loss-before-live-app-observation)
are separate. The supervisor can re-fence a child that was still waiting
for app launch permission. Once it attempts to send permission, it must
have observed the registered app live and must verify that both process
groups have stopped. A crash in between blocks replacement, even if the
app left metadata on disk.

The [transient quorum regression](src/tests/quorum.rs) pauses both Secondary
application processes in a 3/2 replica set, verifies that an admitted write cannot
commit, then resumes the original processes and checks request completion and
replication. Node/FM owners and configuration epochs remain unchanged. This is
temporary ACK-quorum unavailability, not cold Node-loss or data-loss recovery.

## Explicit cold quorum-loss recovery

Configured volatile N/M profiles support recovery when all but one member of
the latest completed configuration are physically fenced, including its Primary,
leaving one live Secondary. The configured target/minimum remain immutable;
membership may already be partially restored. `recover-partition-data-loss`
explicitly accepts potential data loss and requires the partition plus an exact
`node_failures[].predecessor` for every failed current member. It rejects
unproved/stale/duplicate losses, multiple survivors, complete copy loss,
persisted services and active recovery/inventory work.

```json
{"op":"recover","action":"recover-partition-data-loss","partition":"<existing-partition-uuid>","losses":[{"node":1,"node_instance":123,"replica":1,"incarnation":456},{"node":3,"node_instance":124,"replica":3,"incarnation":457}]}
```

Use actual status identities. FM advances the data-loss epoch and submits
ordinary DoReconfiguration. RA obtains real local GetLSN progress and RAP
invokes the application's actual `OnDataLoss`; the driver never invokes the
callback or manufactures its result. Successful `false` means the provider
did not change state during the callback, not refusal or proof that no history
was lost. Successful `true` reconciles the replicator to the provider's retained
progress. Callback errors or missing completions cannot complete recovery.

Wait for the operation's `data_loss_resolved` phase. This completes survivor
promotion/reconciliation, **not** replica restoration: the outcome reports
`replica_recovery: "not_requested"`. When minimum exceeds one, the service still
denies writes. Separately restart the failed Nodes with `restart-node`, then
submit one `rebuild-replica` per loss. Each fresh Idle receives real copy and
enters membership through normal RAP/peer/FM completion; merely returning a
Node or completing `OnDataLoss` never starts a replacement. Reconfiguration may
admit copied members below minimum; writes remain blocked until the unchanged
minimum and actual write quorum are met. Minimum one permits survivor writes
after reconciliation, without requiring a replacement first.

Further cycles use the latest completed membership and fresh failure identities.
Each accepted recovery advances the data-loss epoch. Replay of an earlier
operation returns its original outcome without another callback or replacement;
a new operation carrying old loss identities rejects. Existing operation,
failure-history, serialization and process-resource bounds still apply.

The [process regression](src/tests/quorum.rs) covers changed/unchanged callbacks,
both original 3/2 Secondary survivors and embedded/separate FM. Generalized cases
include 2/1, 2/2, 4/1, 4/2, 4/4 and repeated 5/3 recovery, with writes between
copy admissions. It seeds twenty acknowledged writes; qualification-only arming
retains five on the changed path and preserves current history on the unchanged
path. Arming itself does not mutate data. Checks include exact retained
values/history/retry identities, minimum-gated writes, fresh owners, unchanged
survivor/FM processes and replica convergence. Models cover the 64-member bound
and partially restored membership. This is Rust-cluster evidence, not native
FM/Federation interoperability, multi-survivor reconciliation or persisted recovery.

The fixture policy and callback report use shared, strict
[`provider::fixture` DTOs](../../libs/fube-data/src/provider/fixture.rs), enabled
by the data crate's `qualification` feature. The driver's policy file in the
selected application's work directory is `local-data-loss.json`:

```json
{"retain_through":5}
```

`DataLossPolicy` rejects scalar policies, unknown fields and invalid boundary
types; the provider also validates the boundary against its current tail.
There is no legacy scalar-file reader. Only the actual `OnDataLoss` callback
consumes the policy. Its `DataLossObservation` carries the real `changed`
result and a typed `ProviderSnapshot`; it is diagnostic evidence, not recovery
approval. Source-bound status exposes these through
`retained_work.app_observation.data_loss` and typed copied-provider observations.
Native receipts not modeled by control projections remain opaque JSON.

## Manual scenario controls

Manual mode never initiates failover or replacement from a timer, transport
closure, host-loss report or returning Node. Explicit `node-down` verifies
physical fencing and records the failure; `restart-node` admits fresh Node/RA
infrastructure with empty inventory, without recreating any service replica.
For a replicated member, first complete explicit survivor reconfiguration so
the surviving RAs describe its old incarnation as down before rebinding peers.
Background FM driving still processes reports and advances/retries work that a
command has already authorized.

`stop-node` requests graceful termination through the original Node's private
control capability. It waits for normal exit and Node-group retirement; a stop
deadline does not silently escalate to a kill. `kill-node` explicitly forces
cleanup through the retained `OwnedApp`, never a process reconstructed from a
status PID. Both report physical Node-group completion only: neither reports
NodeDown, proves application-group fencing, nor recreates a replica. Submit
`node-down` separately to validate the complete failure evidence.

```json
{"op":"kill-1","action":"kill-node","node":1}
{"op":"down-1","action":"node-down","node":1}
```

The matching Rust methods are `stop_node(op, node)` and `kill_node(op, node)`.
Their operation IDs share the supervisor's retained control history: replaying
an old stop/kill after rejoin cannot target the successor.

The current service definitions, partition IDs, sizes and Node pool remain
preconfigured. These controls do not add a dynamic service/partition catalog.
Read `nodes[].partition` and the exact `node_failures[].predecessor` from status.
For app-host failure, the predecessor is the affected Node's current
`node`, `node_instance`, `replica` and `incarnation`.

| Action | Additional fields | Boundary |
| --- | --- | --- |
| `create-partition` | `partition`, `node` | Create the profile's initial Primary/instance. Configured replicated creation includes the original Secondary builds and initial configuration. |
| `reconfigure-partition` | `partition`, `predecessor`, optional `operation` | Explicit survivor reconfiguration for confirmed NodeDown or supported Primary app-host failover; `operation` identifies a pending Secondary-removal rebuild to supersede before replacement. No replica creation. |
| `recover-partition-data-loss` | `partition`, `losses` (distinct exact predecessors) | Explicit potential-data-loss acceptance for configured volatile recovery with one surviving Secondary. Real callback/reconciliation only; no replacement creation. |
| `rebuild-replica` | `partition`, `predecessor`, destination `node` | Create/copy a fresh replacement and complete native configuration admission, or recreate a stateless instance on its fresh rejoined Node. |
| `cancel-rebuild` | `operation` | Cancel the identified pending rebuild through native removal. Existing original-Node 3/2 app-host repair cancellation is supported; Node-rejoin/spare cancellation remains gated. |

Every command carries an `op` identifier, uses the existing FM operation ledger,
and has identical Rust/library and foreground semantics. The corresponding
library methods are `create_partition`, `reconfigure_partition`, `recover_partition_data_loss`,
`rebuild_replica` and `cancel_rebuild`. A predecessor is a strictly decoded
object with `node`, `node_instance`, `replica` and `incarnation`; node number
alone cannot select a historical failure. Changed content under an existing
operation ID rejects. Pending completion is bound to the original
configuration/replica owner, not whatever later recovery happens to be ready.

`recover_partition_data_loss` returns `OperationOutcome` directly, including
typed `potential_data_loss_accepted`. Use `wait_operation_typed` and compare
`OperationPhase::DataLossResolved`, not string phases or JSON result fields.
No JSON-returning compatibility overload is provided for this method.

Rust callers can construct `Command::new(op, CommandAction::...)` or a
payload-bearing `CommandRequest`, then use `execute_request` for a typed
`OperationOutcome`. `wait_operation_typed` and `status_typed` expose typed
operation states/phases and independent configuration, repair and cleanup
facts. The JSON command DTO is the external wire schema; only that
boundary uses action strings. Status projections preserve opaque native receipt
fields rather than decoding them through the native binary codec.

`supersede_rebuild(op, partition, failed_primary, rebuild_operation)` uses
`reconfigure-partition` with `operation`. It binds the exact failed Primary
and original removal owner before any replacement starts. Both read quorums
and original live Node/RA sessions remain required; lost transport authority
cannot be revived. The old rebuild ends `superseded` with `superseded_by`
identifying the new operation. Waiting on it reports a terminal error, not
readmission. Wait on the new operation for actual native failover completion.

```json
{"op":"supersede-primary","action":"reconfigure-partition","partition":"<existing-partition-uuid>","predecessor":{"node":1,"node_instance":123,"replica":1,"incarnation":456},"operation":"remove-secondary"}
```

For example, after reporting and reconfiguring a failed member:

```json
{"op":"restart-1","action":"restart-node","node":1}
{"op":"rebuild-1","action":"rebuild-replica","partition":"<existing-partition-uuid>","node":1,"predecessor":{"node":1,"node_instance":123,"replica":1,"incarnation":456}}
```

Use actual status identities, not the illustrative values above. Rebuilding
requires a freshly admitted same-Node incarnation or an explicitly selected
unused admitted spare, a completed failure configuration and a surviving
majority. At `minimum == target`, manual reconfiguration retains the fenced
down member; removal and replacement admission are combined after real copy.
Primary and Secondary whole-Node scenarios are covered at 3/3 and 4/4 without
reopening surviving hosts. This remains a one-failure, stable-membership
profile, except for separately authorized [single-survivor cold recovery](#explicit-cold-quorum-loss-recovery);
general interrupted/multiple-failure recovery remains gated.
A returning singleton cannot turn lost volatile data into an
empty "recovered" Primary.

Operation status distinguishes `building`, `admitting`, `ready` and native
removal, with failure/unknown outcomes explicit. `create-partition` distinguishes
opening from initial-membership completion. Cancellation does not imply
destination deletion or disposal.

Use `wait_operation(op, budget).await` for the retained semantic outcome rather
than repeatedly polling readiness JSON. It drives embedded FM work or polls
the separate FM, returns completed commands (including recorded NodeDown), and
reports rejection, failure, cancellation, uncertainty and deadlines explicitly.
An ordinary wait deadline does not cancel or replay the command. Timed-out
separate-FM status observations retain their original request ID and partial
write/read state for the next poll. If a deadline interrupts an embedded native
send/reply handoff, control authority becomes Unknown and its original Links
are retired; no completion or reconnect is invented.

For a replicated manual scenario:

```text
kill_node("kill-1", 1)
node-down("down-1", 1)
reconfigure_partition("reconfigure-1", partition, exact_predecessor)
wait_operation("reconfigure-1", budget)
restart-node("restart-1", 1)
rebuild_replica("rebuild-1", partition, exact_predecessor, 1)
wait_operation("rebuild-1", budget)
```

Read the exact predecessor from the reported failure's status. The manual
stateless, Primary/Secondary 3/3 and 4/4 scenarios use public process controls
and semantic waits; application-data observations remain separate from command
completion. Additional lifecycle/protocol scenarios retain compatibility coverage.

For an app-host failure, keep the original Node/RA sessions alive: do not
report `node-down` or restart Node infrastructure. Drive observations until the
exact predecessor's native loss report and closed-replica deletion are
processed. Primary loss requires `reconfigure_partition` and its
`wait_operation` before `rebuild_replica` on the original Node. Secondary loss
uses `rebuild_replica` directly; that operation authorizes same-Primary removal,
fresh-host copy and native admission together. Original-Node app-host repair
still requires one missing member and every other member live; Secondary
removal at minimum remains blocked.

The [Manual app-host scenarios](src/tests.rs) cover repeated Primary/Secondary
repair, no unsolicited failover or fresh-host creation, and lost build/final
replies. They wait on the exact operation, not global `repair.ready`; data
continuity and physical predecessor retirement are checked independently.
Existing lifecycle/protocol and unsupported-recovery scenarios retain
compatibility and boundary coverage under the same Manual scheduling policy.

For supported original-Node 3/2 Primary repair before admission, submit
`cancel_rebuild("cancel", "rebuild")` and wait on `"cancel"`. Only the matched
native RemoveReplicaReply completes cancellation; waiting on `"rebuild"` then
reports cancellation, never restored membership. Replaying the cancellation ID
does not resend removal: the authorized native retry driver owns that progress.
`delete_cancelled_repair` still independently authorizes destination deletion,
and its native reply and disposal receipt cannot complete Primary removal.
The Manual fixture covers a cancelled public copy stream and a completed build
with a withheld reply, including older LFUM uploads and stale build traffic.

Manual LFUM overlap scenarios also authorize each Primary failover and rebuild
before rolling generations, including repeated recovery and repair deactivation.
Upload acknowledgments, local role completion and fresh-host readiness cannot
settle those operations; final native configuration completion remains required.
Native deactivation during admission can drain the replica's resources without
completing its rebuild. Generation/upload observations remain separate from
operation waits, and older frozen uploads retain their original reply owners.

The [foreground CLI fixture](tests/foreground.rs) exercises the Manual 3/3
Primary sequence with bounded `status` polling for exact operation IDs.
Status includes FM `operations` and the supervisor's retained `node_controls`;
the CLI does not add a `wait-operation` action. Infrastructure-only restart
leaves the replica absent, and replaying old kill/restart IDs cannot target its
successor. After explicit rebuild, a write with another Secondary physically
fenced proves that the replacement supplies a real quorum vote. Existing
Existing foreground lifecycle scenarios use the same Manual default.

Existing repair/replacement helpers reuse the same ledger/native repair
primitives. `restart_node` remains a bundled library convenience workflow;
`restart_node_infrastructure` is the process-only primitive. Existing foreground
`restart-node` always uses the process-only primitive. The library convenience
workflow explicitly authorizes its reconfiguration/rebuild through shared controls.
It can also fence a live owner as part of that explicitly requested workflow;
the foreground infrastructure-only command cannot.

The bundled library restart result exposes `rebuild_operation` when it
authorizes restoration, so its actual recovery can also be awaited by operation
ID instead of global repair readiness.

### Recovery migration coverage

Stable post-handoff Primary/Secondary repair and static spare replacement now
use Manual scoped controls, including sequential spare cycles and restoration
after a completed handoff drops a member. A predecessor already replaced on a
spare cannot authorize another reconfiguration or rebuild. The shared spare
primitive also binds explicit intent to its selected current loss, including
when another operation tries to join a pending build.

| Family | Classification and boundary |
| --- | --- |
| Stable app-host/Node recovery, post-handoff repair, sequential spares, supported cancellation and LFUM overlaps | Manual coverage using exact predecessors and operation waits. Native copy/configuration and physical cleanup remain independent evidence. |
| Healthy planned transfers and lifecycle/protocol fixtures | Explicit native workflows under the same Manual policy. Transfer configuration observations do not authorize or complete a scoped rebuild. |
| Primary loss during pending Secondary removal and subsequent two-lineage restoration | Explicit operation-bound supersession before replacement, both read quorums, and separate original-placement rebuilds in minimum-preserving order. |
| Cancellation during admission or Secondary/spare repair; other interrupted/multi-loss, data-loss and persisted recovery | Existing unsupported-profile gates remain unchanged. |

Manual is the only policy. These migrations reuse existing native progress;
there is no alternate automatic scheduler or recovery engine.

## Store interface

`fube_cluster::store::FmStore` declares the provider-independent transactional
typed-record boundary, shared as `fube_ra_store::transaction::TransactionalStore`.
It supports exact reads, ordered type/key enumeration, private insert/update/delete,
revision checks and atomic commit with retained unknown-outcome observation.
`FailoverManagerStore` supplies typed codecs, revision-checked updates and grouped
service/FU transactions above it; concrete providers sit below it. A failed
typed mutation cannot subsequently commit, and unknown commits retain the original
observer rather than replaying native work.
Typed reads and enumeration include the transaction's staged writes without
inventing committed revisions. Staged handles can be updated or deleted only in
their originating transaction; committed handles retain exact revision checks.
Committed mutation handles are valid only for their originating store and its
adapter clones; detached record decoding grants no mutation authority.
Grouped service/FU insertion requires the complete, unique referenced FU set.
An interrupted grouped insertion leaves the transaction rollback-only.

The manager owns a canonical catalog of native-shaped `model::FailoverUnit`
records with embedded FM Replica records, plus separate NodeInfo and ServiceInfo
records. New membership intent uses that catalog; retained requests/replies and
per-Node observations exist only for exact asynchronous completion/retry/cleanup
correlation. Diagnostics expose catalog counts under `fm_records`. Process handles,
local cleanup proofs, Channels and retry `Instant`s are not stored records.
Desired service changes and membership proposals do not advance per-replica
service-update versions; only matching replica/service completion does.
Service updates serialize with creation/deletion on each placement. An update
acknowledged on an empty placement cannot credit a later replica lifetime.
Node activation/deactivation records the requested target and sequence separately
from confirmed completion, before releasing the native request. NodeUp and
replayed NodeUpAck preserve that logical Node policy across incarnations; a
successor cannot complete an operation owned by its fenced predecessor.

Record keys follow native granularity: `(FailoverUnitType, partition UUID)`,
`(NodeInfoType, Node ID)` and `(ServiceInfoType, service name)`. The schema-versioned
JSON envelope contains the FM fields; nested native descriptions retain their
qualified binary encoding. This is logical-model alignment, not native database
or serialized-record compatibility. Store revisions remain outside payloads.
The current profile does not implement native upgrade/PLB/rebuild behavior;
matching a record shape does not enable those features.

`fube_ra_store::transaction::Store` supplies memory and SQLite implementations.
Both use per-record snapshot isolation with overlapping-write/ABA conflict
checks; SQLite atomically persists the changed records and store revision in a
separate format/owner from RA records. The typed adapter is qualified against
real SQLite commit/reopen as well as its focused scripted-boundary cases.
Embedded and separate FM deployments create a fresh local database at
`deployment/fm-store/records.sqlite`, bound to the deployment and FM identity.
Existing databases are never silently adopted or reinitialized. Focused library
qualification can inject memory or controlled providers.

The manager follows native FM's retained update/commit-job/action lifecycle:
it retains a proposed catalog and its correlated operation state separately from
the published view, commits changed records with their original store revisions,
then submits the new view and releases the retained native actions. Service/FU
creation is one transaction. Completion observations also cross this boundary;
even NodeUpAck is withheld until the corresponding Node record commits.
Definite failure publishes/releases nothing. Admitted native reports remain
retained message tasks and are reevaluated against the published state on a later
progress turn, matching native FM's failed-task restoration; stateless peers need
not retransmit a consumed completion. Unknown commit keeps its original observer
and fences conflicting work, without replaying the mutation.
Cancellation preserves staging, commit and already-started action futures for
the next manager progress turn. `fm_store` status exposes that retained work.
If a bootstrap caller expires while its commit is pending, the original reply
handoff is reported as retired, not delivered. Committed metadata and a live
Node session remain valid; a fresh correlated request can receive its own reply.
Idle-requested diagnostics are part of retained operation-state publication,
not an assignment that depends on the initiating observer returning.
Direct runtime test controls cannot race a retained FM update.

Admission remains serialized by the existing scenario manager; this does not add
native FM's concurrent per-FU scheduling. Unchanged catalog operations need no
store commit. Native's explicit `SkipPersistence` optimization is not enabled:
changed supported records take the persisted path. Close suppresses undispatched
actions, drains admitted work and positively closes the store before clean
deployment handoff.
Constructor ownership is tracked independently of the cached provider. A failed
initializer without a returned store/positive cleanup witness fences clean
handoff and replacement for that FM owner; an empty provider cache is not proof
that its database lease was released.

This follows the native
[FU commit owner](https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/fm/FailoverUnitCache.cpp#L525-L554),
[postcommit action release](https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/fm/CommitJobQueue.cpp#L62-L77)
and [grouped service/FU transaction](https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/fm/Store.cpp#L462-L545).
General FM crash recovery, replicated-store role authority and lost-store
reconstruction remain gated. Only the explicit
[planned FM handoff](#planned-fm-only-restart) reopens and reconciles an intact store.
Persisting FM metadata does not make the volatile RA/application data durable.
The existing RA `KeyValueStore` API and its backends are unchanged.

## Service profiles

An explicit `--stateful-singleton` variant admits the existing
`hosting-local-app` volatile package and one fresh 1/1 Primary lifetime per node.
The two nodes host independent singleton partitions, not two replicas or an HA
configuration. Stateless remains the default.

`--stateful --target-replica-set-size N --min-replica-set-size M` /
`ServiceProfile::Stateful { target: N, minimum: M }` creates one volatile
partition with N initial members, with **immutable** settings satisfying
`1 <= M <= N <= 64`. The ceiling is an implementation resource limit, not
an SF replica-set-size rule; existing message, metadata and output budgets
remain enforced. Process qualification covers up to five replicas, not every
size up to that ceiling.

`--nodes K` / `Cluster::with_node_pool(config, K)` supplies a larger static
pool, with `N <= K <= 64`; omitting it uses N Nodes. Every pool member is
prebound, but initial build/admission uses only the first N placements.
Unused Nodes do not Open a replica or supply a vote.

`--remote-replica-progress-query-wait-ms` /
`Config::remote_replica_progress_query_wait_ms` passes SF's ordinary
`RemoteReplicaProgressQueryWaitDuration` to shared RA (default 30,000 ms).
Zero skips only the optional wait for additional responses, never read quorums.

Send the existing `create` command for node1. Driving the cluster automatically
builds the original Secondary destinations, one at a time, then admits all
successful Idles through unchanged-Primary reconfiguration. Target/minimum
are present from the first AddPrimary/CreateReplica, and neither the settings
nor the service update version changes during admission. Minimum and
configuration-derived quorum remain separate: opening the Primary alone
does not bypass native write-access checks.

For N > 1, the create operation remains pending until every exact peer
activation and final RAP/FM configuration completion; `nodes[0].observed`
can already say `running` for the local Primary. Poll `configuration.ready`
or the retained create result, not registration or transport completion.
Status exposes `replica_set: { target, minimum, immutable: true }`.
For N = 1 the normal AddPrimary completion settles creation.

After completed initial membership, explicit repair or qualified healthy 3/2
planned handoff, a matched Primary app-host loss requires explicit
`reconfigure-partition` intent for no-data-loss failover on the original live
Node/RA sessions. Available
Secondaries need not all have identical progress. RA collects per-member
GetLSN/history, checks separate PC/CC read quorums, selects using deactivation
history before LSN and can redirect the FM candidate with ChangeConfiguration.
All required surviving Deactivate/Activate commits and final RAP/FM completion
precede endpoint publication. FM-link loss alone cannot authorize promotion.
Configured sizes and service version remain unchanged. The former Primary
becomes a down CC Secondary; down members, including that former Primary, leave
CC only while its count exceeds minimum. At 3/3 and 4/4, a surviving majority
can therefore acknowledge writes after genuine failover completion without
shrinking membership below minimum. A retained down member supplies no vote.

After completed failover and processed predecessor deletion,
`Cluster::repair_primary_replica().await` explicitly restores one missing member
at the unchanged target/minimum. All other members must remain live. Continue
`drive()` and poll `repair.ready`: fresh host ownership and Ready/Idle copy
completion alone are not active membership. Physical predecessor cleanup gates
a fresh host/incarnation; native creation, copy, every surviving S/S Deactivate
and Secondary Activate commit precede final RAP/FM completion. The same live
Node/RA/store/peer Channels support repeated failover/repair cycles.

For fixed 3/2 original-Node Primary repair, `Cluster::cancel_repair_build()`
abandons the fresh Idle before active admission, including a pending copy or a
completed build whose reply was lost. Native RemoveReplica cancels outstanding
RAP build work and retries removal; only RemoveReplicaReply completes that
obligation. `Cluster::delete_cancelled_repair()` independently deletes the exact
destination. Poll `repair.replicator_removed`, `destination_deleted` and `disposed`
separately; none means `repair.ready`. Generation/LFUM rollover can overlap this
cancellation/deletion, retaining earlier upload owners and stale-reply fences.
Late AddReplica replies/retries cannot restart the cancelled build, admit it,
activate another host or authorize a successor. Normal shutdown independently
reaps the fresh app host and drains/removes its group/root. Cancellation during
active admission, Secondary-loss repair, spare repair and subsequent recovery
remain separate profiles.

`Cluster::repair_secondary_replica(node).await` explicitly repairs one matched
Secondary app-host loss on its original live Node, without moving or reopening
the healthy Primary. Native same-Primary removal must finish before fresh-host
replacement, real copy and readmission. Target/minimum and service version
remain unchanged. Poll `repair.ready`; `removed` and `built` are intermediate
states, not restored redundancy. Repeated Secondary repair can precede Primary
failover/repair.

SF does not remove a down Secondary at minimum without a ready spare.
The original-node repair APIs therefore reject repair when minimum equals target;
they never lower minimum or invent a spare placement. Multiple losses also
reject a new repair. A further loss during repair makes it unknown and blocks
host replacement/completion. Before any replacement starts, a matched Primary
app-host loss during pending Secondary removal can instead supersede removal:
it retains the original PC and CC set (including the failed Primary as down S),
checks both read quorums and completes normal GetLSN/history/catch-up and
survivor phase commits. `repair.state` becomes `superseded`, not ready; the new
Primary can serve. Submit `supersede_rebuild` naming the pending removal
operation and exact failed Primary; observation alone cannot start this transition.
After its operation completes, explicitly restore the two known
losses with separate `rebuild_replica` operations: above minimum, repair the down CC
Secondary (old Primary) first, then the previously removed placement. At minimum,
rebuild the already-removed placement first: a fresh Ready Idle permits combined
down-Secondary removal and Idle admission without shrinking CC below minimum.
Then rebuild the old Primary's placement to restore target. For superseded 4/3,
rebuild the removed Node 2 predecessor, wait for that operation, then rebuild
the old Primary on Node 1. Each fresh-host/copy/admission cycle must finish
before the next starts. `repair.ready` is per-cycle;
`repair.target_restored` identifies full target and `repair.remaining_lost`
lists the remaining placements. CC removal still obeys minimum/Ready-Idle
accounting, and another loss fences restoration rather than enabling recovery.
FM-link loss and interruption during copy/readmission do not authorize this
bounded exception. Minimum counts configured CC members, not Ready survivors;
data-plane writes still require their actual quorum.

After pre-replacement Secondary removal intent is admitted,
`Cluster::begin_generation_handshake()` supports its 5/3 Primary-loss supersession
and 3/2 no-quorum refusal. Known removal/supersession intent and completed
membership validate inventory without reconstructing membership or electing a
writer from LFUM. Earlier upload/retry bodies, per-survivor PC/IC/CC, native
GetLSN/quorum, every activation and final RAP/FM completion retain their owners.
Rounds can cross undelivered removal, committed deactivation and local completion
with its final FM reply lost. No replacement starts; subsequent explicit existing
restoration still requires native completion and exact predecessor deletion.
A completed generation is not a permanent restoration veto. LFUM during that
restoration, broader sizes/lineages and spare repair overlaps remain separate.

With a preconfigured spare, `Cluster::replace_replica_on(node).await` explicitly
selects an unused one-based placement after one processed member loss/deletion
and completed membership/failover. It builds through the shared native
Open/copy path, then combines down S/N removal and fresh I/S admission when
the lost member is still configured. If completed failover already removed the
old Primary, it instead adds the Ready Idle to the surviving membership.
PC contains exactly that preceding membership; CC never falls below minimum. Poll
`repair.ready`, not `host_ready` or `built`. Both launchers qualify this at
3/3 and 4/4 after Primary or Secondary app-host loss, including stable LFUM
with empty spare inventory, lost build/final reply replay and actual replacement
votes after another original Secondary loss. Additional 3/2, 4/2, 4/3 and 5/3
cases restore target from target-minus-one membership after Primary failover,
with the same copy/replay/ownership checks and actual quorum/no-quorum writes.
Survivor hosts/runtimes stay unchanged, and physical cleanup is independent.
Sequential replacements use the latest completed membership, retaining prior
repair/deletion history without counting removed predecessors as new losses.
Both launchers qualify two cycles on target-plus-two pools, including another
Primary loss, an original Secondary loss and loss of the first replacement.
Each cycle replays lost build/final replies and fences stale earlier-cycle
requests/replies; the final write requires the second spare's actual vote.
A new cycle requires completed configuration and processed deletion of its
exact new predecessor. Further loss during unfinished repair fences completion.
Automatic placement, dynamic joining, old-placement reuse and spare-repair
generation overlaps remain gated; more than two cycles are not process-qualified.
The original-node repair APIs retain their target-sized topology qualification;
a larger pool does not implicitly enable recycling original placements or
replacement after every possible partial-membership transition.

The configured profile still rejects resize and healthy Secondary retirement.
Repeated healthy planned transfers are qualified at 2/1 and 3/2 as described below;
other sizes remain gated. Host replacement is explicit, never automatic.
Insufficient read quorum blocks failover without declaring data loss. Additional
loss during an in-flight transition makes its ownership unknown, not successful,
except for the bounded pre-replacement Primary-loss supersession above.
Another configured failover requires completed repair; general multi-loss repair,
broader interrupted/superseding recovery and FM restart remain unsupported.
[Explicit Node restart](#explicit-nodedown-and-restart) uses its own
confirmed-failure and cold-rejoin contract.
The named profiles below remain
separate qualification paths, including their historical size transitions and
repeated failover/repair.
See [native mapping and acceptance](../../../docs/cluster/MinimalFmCluster.md#immutable-configured-initial-membership).
See [configured failover evidence and limits](../../../docs/cluster/MinimalFmCluster.md#immutable-configured-primary-failover).
See [configured repair evidence and limits](../../../docs/cluster/MinimalFmCluster.md#immutable-configured-primary-repair).
See [Secondary-loss repair semantics and limits](../../../docs/cluster/MinimalFmCluster.md#standalone-secondary-app-host-loss-repair).

`--stateful-three` / `ServiceProfile::StatefulThree` is a separate, fixed
three-node volatile profile. Create only the original node1 Primary. Then call
`Cluster::add_idle_replica_on(2)` and `add_idle_replica_on(3)` in either order.
Drive until `status()["idle_build"]["ready"]` is true; each entry in `builds`
retains its own native AddReplica request/reply and retry ownership.
`Cluster::activate_idle_replica()` then admits both built Idles in one healthy
1-to-3 DoReconfiguration, with target/minimum 3/2. Poll `configuration.ready`.
The APIs, not additional stdin commands, own build/configuration admission.

Both exact peer Activate replies and the final RAP EndReconfiguration must
complete before the FM configuration is ready. Both destinations copy actual
nonempty data and remain non-writers. A fresh write needs the Primary plus one
Secondary, not both; missing members never restore the historical singleton
quorum. Source-bound process tests also lose/replay build and final configuration
replies, preserve all original owners/one Open each and verify independent
three-child cleanup. The bounded Primary app-host failover and explicit repair
below are supported, as is generation upload from stable completed membership
or original healthy same-Primary Secondary admission, and repeated healthy planned
transfers as described below. General replacement/retirement, broader in-flight configuration upload,
data loss and node/runtime adoption remain gated for this profile.
See [source mapping and limits](../../../docs/cluster/MinimalFmCluster.md#healthy-three-replica-service).

Once that original 3/2 configuration is complete, a matching native terminal
report for node1's Primary automatically starts one no-data-loss failover to
node2, provided both original Secondaries remain available. FM-link loss alone
cannot authorize it. Original per-peer listeners/Channels connect the surviving
RAs directly; no new process/runtime/service Open or replica build is substituted.
Actual local/remote GetLSN must return matched initialized progress and compatible
history before promotion/catch-up. Native S/S Deactivate is metadata-only, not
Close or disposal; its committed reply precedes Activate and final RAP/FM
completion. Poll `configuration.kind=primary_failover` and `configuration.ready`.
Only the exact new-Primary completion publishes its service endpoint.

The resulting current membership is node2 Primary plus node3 Secondary, still
with desired target/minimum 3/2 and write quorum two. Original nonempty data
continues on those owners. There is no automatic replacement of node1 or quorum
fallback if another member is lost. Lost final replies replay without another
promotion/Open; repeated old-Primary loss reports cannot undo the new endpoint.
This first-cycle example qualifies Primary **app-host** loss with its RA/Node
alive. [Node process recovery](#explicit-nodedown-and-restart) is separate;
FM restart, mismatched-history repair and data-loss recovery are not implied.
See [the SF flow and evidence](../../../docs/cluster/MinimalFmCluster.md#three-replica-primary-app-host-failover).

After completed failover and the old Primary's processed native loss/deletion,
`Cluster::repair_primary_replica().await` explicitly starts one repair on node1.
Continue `drive()` and poll `status()["repair"]["ready"]`. The original Node/RA,
store and peer Channels remain owned; the original dead app must be reaped,
its process group drained, acquisitions released and Hosting directory removed
before a new app host, registration and runtime can be installed. The old IPC
gate is never revived. This is fresh volatile creation/copy, not persisted Open,
runtime adoption or reuse of the lost replica's data/identity.

The new Primary owns native AddReplica -> CreateReplica/Reply -> RAP build ->
AddReplicaReply for a strictly newer node1 replica ID/incarnation. Actual
nonempty copy precedes same-Primary reconfiguration from two to three current
members. Desired target/minimum stays 3/2; service version and data-loss epoch
do not change. Actual catch-up, committed S/S metadata Deactivate, both Activate
replies and final RAP/FM completion restore 1P+2S. Lost replies replay the same
operation. The new Primary and surviving Secondary never reopen; old reports
and Delete traffic cannot retire the fresh owner. After repair one Secondary
can be lost while writes continue; losing both still prevents acknowledgments.
Shutdown verifies old and new app cleanup even if repair is interrupted before
FM admits the new host. This is explicit app-host repair, not automatic
placement or whole-node/FM restart.
See [source mapping and qualification](../../../docs/cluster/MinimalFmCluster.md#post-failover-third-replica-repair).

Once repair completes, another loss of the current Primary app can repeat this
flow. FM uses latest committed membership and the lowest ready Secondary
placement as candidate; both current Secondaries' matched progress/history are
still required. Call `repair_primary_replica()` after each failover to restore
1P+2S at unchanged 3/2. Poll `repair.ready` for that cycle, not an older completed
configuration. Each replacement uses a strictly newer identity and physically
cleans its exact predecessor; the same Node/RA/store/peer sessions remain alive.
Three real-process cycles, repeated lost replies, stale predecessor traffic and
interrupted-second-repair cleanup are qualified. Concurrent repair/failover,
lagging-history selection, data loss and whole-node/FM recovery remain gated.
See [repeated-cycle SF mapping and limits](../../../docs/cluster/MinimalFmCluster.md#repeated-live-session-primary-failover-and-repair).

`--stateful-peer-idle` is a separate fresh-start, fixed-generation opt-in:
node1 alone receives FM AddPrimary; node2 is the bound remote volatile Idle
for the **same partition**, with a distinct replica identity.
After the Primary is ready, `Cluster::add_idle_replica().await` lets FM own the
complete native AddReplica -> CreateReplica/Reply -> RAP build -> AddReplicaReply
sequence. It returns `pending`; poll `status()["peer_idle"]["fm"]` for
`state=ready`/`ready=true`. Only the actual AddReplicaReply completes FM build,
not the separate child `peer_idle.built`/`ready` observations.
The Primary/FM remote description becomes Ready/Idle; the destination still
stays Idle/InBuild, non-serving and unconfigured.
FM retains and retries the original AddReplica every 10 seconds, backing off to
60 seconds after the first minute. Duplicate creation/build requests preserve
the original lifetime; Ready duplicates resend the reply without another build.
Peer creation/Open failure preserves the failed FM outcome and automatically
marks the original replica `to_be_dropped` with a frozen pending-remove obligation;
RAP build errors remain pending and retry through nonterminal cleanup.
Local explicit removal cancels the FM add obligation and fences late success,
without claiming FM RemoveReplicaReply or destination disposal. Original session
loss yields unknown, never recovery or transparent adoption.

`Cluster::activate_idle_replica().await` is the separate opt-in same-Primary
configuration path after successful FM Idle build. It sends native
DoReconfiguration with a versioned service-size update to target/minimum 2/1.
Real RAP catch-up, peer Activate/Reply, secondary role callbacks and the final
RAP EndReconfiguration precede DoReconfigurationReply. Poll root
`configuration.ready`; neither an Idle build nor peer activation completes FM.
The destination becomes ActiveSecondary, not another Primary or a new
application listener. The original Primary endpoint remains unchanged.
Current two-member and previous singleton quorum obligations stay distinct:
loss of the Secondary cannot acknowledge a fresh write from the old singleton.
Exact original requests retry/replay without repeating Open/build/role work.
Outside the explicit retirement/replacement and planned transfer below,
Idle removal/replacement, node/service mutations, generation upload and
additional configurations remain gated; owner
shutdown remains available. See the [source mapping and acceptance boundaries](../../../docs/cluster/MinimalFmCluster.md#same-primary-active-configuration-stage-5-increment).

`Cluster::retire_secondary_replica().await` explicitly retires the **healthy
original ActiveSecondary**, keeping the same Primary. Native 2-to-1
DoReconfiguration retains the two-member previous quorum until real RAP Catchup
succeeds, then Deactivate drops/closes the original Secondary before replying.
Final RAP EndReconfiguration and committed native FM completion remove the
retired member. Poll `configuration.kind=same_primary_retirement` and
`configuration.ready=true`; `peer_idle.state=retired_secondary` is not active
membership. No synthetic Idle RemoveReplica/Reply completes this path.
Explicit `delete_idle_replica_via_fm()` must still join its semantic reply with
independent original disposal/usage-release proof before
`replace_idle_replica()` can build the one fresh successor.
`activate_idle_replica()` then reactivates that built Idle through real RAP.
`configuration.history`/`idle_predecessor` preserve the predecessor results.
Original processes, factory/runtime owners and Primary endpoint stay unchanged.
Host loss never authorizes retirement or restores singleton quorum; second
replacement, concurrent supersession and restart stay gated.
See the [source mapping and evidence limits](../../../docs/cluster/MinimalFmCluster.md#healthy-configured-secondary-retirement-and-replacement).

`Cluster::transfer_primary().await` explicitly transfers Primary from node 1
to the first active Secondary after completed healthy 2/1 or 3/2 active admission.
Use `Cluster::transfer_primary_to(one_based_destination).await` to select a
current Secondary for another transfer, including reverse transfer and 3/2
handoff after completed original-node or static-spare repair. Both APIs retry
their current transition; selecting the same destination does not create another
epoch. Every new transfer uses the latest completed membership and current
Primary, ignoring removed placements and retaining earlier repair/swap results.
The legacy 2/1 path also accepts its supported replacement.
Native phase-0 RAP demotion/write revocation must finish
before peer DoReconfiguration continuation. The candidate then obtains actual
local RAP and peer GetLSN progress, promotes/catches up, activates the demoted
member and any unchanged Secondary, and completes final RAP configuration and its committed FM reply.
GetLSN uses SF's bounded wait, separate PC/CC read quorums and deactivation
history before comparing LSNs; equal progress is not required. The selected
swap candidate does not use failover's catch-up-capability redirection.
Secondary activation commits metadata and ACKs without another RAP round trip;
the old Primary's actual demotion already completed in phase 0.
The native default PC=CC path skips phase-3 Deactivate; no member reopens
or rebuilds. Existing data and node/app/factory/runtime owners remain intact.
Poll `configuration.kind=planned_primary_transfer` and `ready=true`.
Only the exact new-Primary reply publishes the selected node's endpoint;
the old endpoint is withdrawn while pending, and its retained listener rejects
writes after real demotion. Proxy endpoint ACKs and optional native 30-second
ReplicaEndpointUpdated/Reply publication remain distinct from final completion.
Prior requests/replies remain in `configuration.history`; current swap
phase/error is in `nodes[].retained_work.local_replica.swap`.
Lost replies replay the retained continuation/completion without another Open.
Both launchers qualify 2/1 repeats and 3/2 A-B-A-C, with fresh numbered
application writes after each transfer, old-message fencing and actual
quorum/no-quorum checks. Local 3/2 cases also transfer to and back from a
freshly repaired original placement or spare after Primary or Secondary loss.
Completed generation rounds do not permanently disable transfer; concurrent
generation/LFUM overlap is qualified for healthy fixed-3/2 handoff on the three
original Nodes, with either first candidate. Use `begin_generation_handshake()`
during demotion, GetLSN, catch-up, activation or final RAP work. The thin FM
validates committed phase inventory against the prior successful membership
and explicit intent. Upload ACK cannot replace progress, any Secondary's
matching activation or final RAP/FM completion. Superseded upload receipts
remain independent, and generation-stale peer messages do not close the
original Channel. Process cases retain all owners, fence old writers, replay
lost final completion at the new generation and check real quorum/no-quorum.
See [phase coverage and limits](../../../docs/cluster/MinimalFmCluster.md#generation-rollover-during-healthy-planned-handoff).
After a completed healthy 3/2 handoff, a matched new-Primary app-host crash can
start native failover; a former-Primary or unchanged-Secondary crash uses
same-Primary removal. Explicit `repair_primary_replica()` or
`repair_secondary_replica(node)` rebuilds on the same original Node after exact
predecessor cleanup, without a spare pool. Both first candidates and all three
lost roles are process-qualified, followed by another handoff to the rebuilt
member, stale earlier traffic, preserved owners/data and real quorum/no-quorum.
Earlier swap completion remains historical evidence, never automatic failback
or serving authority. Unfinished/unknown handoffs and other post-handoff sizes
remain gated or unqualified; the legacy 2/1 new-Primary loss still yields unknown.
Swap abort, Node restart during an unfinished handoff, FM restart and full native
handler/interoperability qualification remain gated.
Missing, unknown or uncatchable Secondary progress follows SF's volatile
restart path: shared RA projects the member down to RAP, sends force Deactivate
with invalid history, and commits its successful Close/DeactivateReply as
down/Dropped before final completion. It is not activated or reopened.
The 3/2 process case then explicitly calls `replace_replica_on(4)` to build and
admit an unused static spare, preserving survivor owners and proving the
replacement's real quorum vote. Native completion, dropped reporting, normal
metadata Delete and original-owner disposal remain separate barriers.
Persisted restart, in-handoff volatile rebuild, other restart-required sizes,
swap abort and restart-required generation/LFUM overlap remain unqualified or gated.
See the [source mapping and acceptance boundaries](../../../docs/cluster/MinimalFmCluster.md#healthy-planned-primary-transfer).

`Cluster::remove_idle_replica_via_fm().await` lets FM cancel its original pending
creation, retire failed creation or abandon the original opened Idle through native RemoveReplica/Reply,
whether unbuilt, building, built or failed build.
If the Primary RA has not accepted CreateReplicaReply, native InCreate removal
retires creation bookkeeping and immediately replies with the exact original
FM descriptor (InBuild=1, empty replication endpoint), without RAP removal.
`completion=creation_cancelled` distinguishes this from the post-Open
`completion=replicator_removed` path. If Open wins the race, the existing RAP
cancellation/removal path still applies. Poll `peer_idle.fm_removal` (also root `idle_removal`) for
`state=removed`/`pending_remove=false`; diagnostic `peer_idle.state=removed`
does not complete FM. The frozen request retries on the same 10/60-second
cadence. RA retains ordinary RAP errors for retry and replays successful replies
on duplicate FM requests without another removal. A lost reply leaves FM pending.
Removal cancels any FM add and fences delayed/queued AddReplicaReply and build
success. Unresolved original-owner loss yields unknown, not recovery. Destination
service/data and registration remain intact; no remote deletion, active membership
or automatic removal after successful build is inferred. A late destination Open
is ignored by the Primary and cannot start build; any resulting destination
service remains owned until explicit cleanup or shutdown. Manual pre-Open,
broader down/arbitrary-unknown cleanup and replacement outside the explicit
fresh-Idle slice below remain gated.

`Cluster::replace_idle_replica().await` explicitly authorizes **one fresh Idle**
after the original successful FM build, matched Primary RemoveReplicaReply,
normal non-force destination DeleteReplicaReply and independently verified
original runtime disposal/committed Close/exact usage release. Both original
node/app sessions must remain live. It is not automatically enabled by deletion,
and does not admit failed/absent/host-lost predecessors or app adoption.
The new replica ID/incarnation exceed the original IDs, with a new service/
replicator lifetime on the same resident factory/processes. The normal native
Add/Create/build sequence recopies nonempty Primary state and continues
replication; poll `idle_build.ready` for semantic completion. The successor
remains Idle/InBuild, non-serving and unconfigured.
Repeated calls retry/observe that same successor; a second replacement is gated.
`status()["idle_predecessor"]` retains original Add/Remove/Delete outcomes and
disposal proof, while the ordinary Idle status fields follow the successor.
Old messages/proofs cannot retire or complete the new lifetime. The successor
supports explicit normal removal/deletion with its own matching proof.
See the [source mapping and evidence limits](../../../docs/cluster/MinimalFmCluster.md#explicit-fresh-idle-replacement).

`Cluster::delete_idle_replica_via_fm().await` separately authorizes native
`DeleteReplica(force=false)` on the **original destination**,
after FM abandonment has been requested. It need not wait for
`RemoveReplicaReply`: native FM schedules destination Delete independently of
Primary pending-remove. Poll `peer_idle.fm_deletion` (also root `idle_deletion`).
`destination_deleted=true` records the matching canonical dropped
DeleteReplicaReply; `disposed=true` records the independent original-node
disposal/committed-Close/exact-usage-release receipt for an opened lifetime.
The reply and matching cleanup proof together produce
`state=deleted`/`complete=true`. Child observations or transport writes cannot
complete either barrier. The original Delete retries on native 10/60-second
cadence until its semantic reply, without another Close, Open or acquisition.
Destination deletion never clears pending-remove; only RemoveReplicaReply does.
Destination-owner loss leaves unresolved cleanup unknown, while Primary-owner
loss does not undo independently owned destination deletion.
The app host/package remain resident and `reusable=false`; no replacement is
authorized. Normal Delete produces no terminal ReplicaUp report. Delayed
original CreateReplica is ignored by the deleted tombstone and cannot reopen
the Idle. Original-session closing/closed/lost and explicit force deletion now
follow the complete bounded contract below; foreign identities and replacement
remain gated.
An original failed Add keeps its error even if an already-opened destination is
explicitly deleted; semantic deletion clears to-be-dropped, and joined disposal
clears destination-cleanup-required, separately from pending-remove.

The original-session Delete subprofile also covers normal Delete during an
existing Close/Drop/Abort, closed metadata, host loss and Delete-error escalation
to ForceAbort. Normal Delete waits/retries rather than superseding another
close; a later closed Delete sends no second RAP call. Error escalation sends
real RAP Abort on the existing retry and cannot report a locally deleted FT.

`delete_idle_replica_via_fm_with_force(true)` explicitly authorizes native force
for that same original target. Open force uses Obliterate/termination of the
original acquired app host, including superseding held cleanup. Without adopted
registration it finishes closure without killing the factory; closed/missing
force uses normal metadata Delete. Retries retain the original descriptor and
any explicitly escalated force flag.

`completion=host_lost` joins the native metadata reply with `host-loss.json`:
positive original-process exit, original Applied Delete intent, closed/deleted
unfenced RA state and fully drained original ownership. It sets
`host_lost=true`, **not** `disposed=true`. Original applied disposal/no-runtime/
failure histories remain valid after later app exit while the same Node owns
them, and take precedence over host-loss classification.
Unsolicited terminal reports still supply no operator-delete/reuse authority;
explicit Delete can join the original retained cleanup fact after such a report.
Metadata without proof stays incomplete with `cleanup_state=unproved`; losing
the original Node session leaves `state=unknown`.
All outcomes preserve independent Primary pending-remove, `reusable=false`,
historical Add errors and no recovery/replacement permission.
See the [complete bounded contract and acceptance matrix](../../../docs/cluster/MinimalFmCluster.md#complete-original-session-destination-delete-contract).

For the original **unanswered FM Add**, deletion also admits a destination
that has no FT yet. RA commits the native missing-FT deleted tombstone and
returns the canonical dropped reply, with the constructor's zero target/minimum
and invalid package/LSNs, without registration lookup, RAP Open/Close or usage.
A distinct `absence.json` sidecar carries the original Node's applied Delete
command/RA-operation lineage and committed never-opened metadata. It is
published only after original local work drains, with zero Open/Close history.
FM joins that independently validated proof with the matching native reply and
reports `completion=never_created`, `never_created=true`, `disposed=false`.
An opened lifetime instead reports `completion=disposed`. Neither an absence
observation alone nor a semantic reply alone completes cleanup. No runtime
disposal or release receipt is invented for a service that never existed.
The actual app host/package remain resident; `created_lifetime=false` and
`reusable=false` distinguish metadata deletion from a created/reusable service.
Late original CreateReplica is ignored without a dropped report or Open.
First admission also permits the original registered in-flight Open with its
committed runtime/usage ownership. Delete commits Closing, cancels RAP Open and
retries Close after the original callback drains, on the unchanged 15-second
Node cadence. A control returned after cancellation is retained for cleanup
and aborted before the service, never opened or published as Ready.
This branch freezes disposal as required: retries cannot downgrade it to
never-created absence. Held real Open and independently held provider/service
disposal, late traffic, reply replay and actual child adapters qualify the path.
The original unanswered FM Add also admits pre-registration Opening. Native
InCreate/no-registration Delete commits the tombstone/reply without RAP Close;
late lookup offers release their exact acquisitions without RuntimeOpen.
The distinct `pre-open-cancellation.json` proof binds original creation and
applied Delete lineage, and is published only after local lookup/usage drain
with no runtime route. Its join with DeleteReplicaReply reports
`completion=pre_open_cancelled`, `pre_open_cancelled=true`, `disposed=false`,
`never_created=false`, `created_lifetime=false`, `reusable=false`.
The FT retains its original 1/1 description, unlike missing-FT absence.
Observed pre-registration cancellation cannot downgrade to zero-history absence
on retry; registration winning the race instead requires genuine disposal.
Unobserved original creation retains the appropriate actual-outcome proof.
Held real lookup ownership after the native reply, late registration/traffic,
reply replay and actual child adapters qualify these separate barriers.
The original known pre-Open registration failure also supports normal closed
Delete without RAP Close. `failed-registration-deletion.json` binds the actual
applied registration failure/lookup/creation lineage and separate applied
Delete, and publishes only after original local ownership drains without a
runtime route. FM freezes the failed Add error and joins that receipt with
DeleteReplicaReply: `completion=failed_registration`,
`failed_registration=true`, with disposal/absence/pre-Open-cancellation flags
false, no created runtime lifetime and no reuse. The failed Add/error and
Primary pending-remove remain independent. Deleted metadata retires only the
matching failed-create report placeholder, not a runtime cleanup obligation.
Actual Hosting/process/Channel acceptance uses an existing dynamic Drop=1
registration policy for qualification, without changing production defaults.
Late registration/Create, lost replies and commit/lineage guards are covered.
Terminal runtime Open failure has a separate `failed-open-deletion.json`
receipt: the original runtime's error reply follows Abort/final release, then
the Applied terminal Open completion, exact original usage release and separate
Applied closed Delete must all match. No RAP Close is fabricated. FM freezes
the failed Add error and joins that receipt with DeleteReplicaReply, reporting
`completion=failed_open`, `failed_open=true`, `disposed=true`. Other cleanup
origin flags remain false. Failed Add and Primary pending-remove stay independent;
no reuse is granted. Actual process/Channel tests hold provider/service disposal
and fail the initial Idle role callback within RAP Open, using the existing
dynamic Open Drop=1 threshold for qualification only. Production defaults and
native wire schemas are unchanged.
Host loss (including later registration failure after runtime loss),
unproved cleanup histories, arbitrary targets,
future incarnations and replacement are not authorized by this branch.

The separate original **opened Idle app-host-loss** path sends native
ReplicaDown-stage/dropped-list ReplicaUp on its still-live destination node
session. FM requires its frozen original Add and returns the entry in the
processed ACK list. RA commits closed metadata Delete and sends
DeleteReplicaReply without RAP Close; FM retries that metadata request with
the original Idle descriptor. The unchanged native report retry is 30 seconds.
Status records `lost`/`destination_lost`, clears current readiness and retains
the historical Add reply/error. `native_replica_deleted` is metadata only:
there is no disposal/absence/failure cleanup receipt, completed physical
cleanup, reuse or replacement. Primary pending-remove needs its own reply,
and explicit FM Primary-side removal remains available after loss.
Actual two-child acceptance kills the original destination app, holds Primary
removal, exercises stale ACK and metadata reply replay, and verifies
continued Primary writes. Pending-Add and commit/owner cases have separate
model/store coverage.
Normal RAP Close/Drop now preserves the original committed opened Idle's origin
through Closing. AppHostDown can supersede that pending Close/Drop and use the same
loss path, without treating partial provider/service cleanup or a late Close
reply as disposal. Successful Close/Drop winning first instead leaves later
HostDown stale; completed Drop keeps ReplicaDropped stage and its disposal proof.
Controlled owned-Node/process/Channel tests hold real provider/service disposal,
kill the app, and verify metadata reply replay, late traffic and independent
Primary removal/writes. The pending-Drop provider-held case also exercises
the native 30-second deadline and explicitly fires its retained lost-ACK retry
while both original Nodes/peer/FM links progress.
Separate opened-origin/loss/ACK commit barriers and both races for each mode are
covered by model/store tests. No child-node Close-control feature is added.
Opening loss, Abort/ForceAbort loss and broader unknown targets remain
gated; no wire schema or native handler qualification is added.

Successful normal Close of that original opened Idle now uses the same native
ReplicaDown-stage/dropped-list report and processed ACK/closed metadata Delete,
without requiring HostDown. Only a matching Applied successful normal RAP Close
with the retained opened origin enables it. Real disposal and exact original
usage release remain independently certified by `Node::instance_disposal()`;
ACK/metadata replay does not replace or change that proof or issue another
Close. The app host/runtime/factory stay resident. FM records lost volatile
state, not a reusable placement: even a valid retirement sidecar is not reuse
authority in this terminal-report flow, and Primary pending-remove needs its
own reply. Controlled process/Channel tests hold provider/service disposal,
check the native 30-second deadline, fire the retained lost-ACK retry, replay
metadata replies and retain healthy Primary writes. Initial-Open, failed or other-mode Close
does not gain this down-stage reporting authority.

Normal `CloseMode::Drop` of that original opened Idle now uses
**ReplicaDropped stage**, not ReplicaDown, while sending the same canonical
ReplicaUp dropped entry. Only committed opened-origin intent and matching
successful RAP completion enable this path. A non-dropped down/Ready ACK
cannot clear it, even before the first retry. The processed-list ACK/closed
metadata Delete and original disposal/usage proof remain independent, with
no second RAP Close, Primary pending-remove completion or reuse/replacement
authority. A later Drop cannot supersede an already-closing Close or relabel
its closed Down report. Controlled provider/service disposal, native retry-deadline
checks and timer-fired lost-ACK retry, stable proof/metadata replay and healthy
Primary writes are
covered separately from intent/completion/ACK commit and both-list ACK tests.
Matching HostDown during opened-origin Drop now uses ReplicaDown instead and
cannot turn partial cleanup or late RAP replies into disposal proof.
Initial-Open and failed/ForceAbort reporting remain gated.
No new wire types, child-node control operation or native handler qualification
is added; see the [bounded Drop guide](../../../docs/cluster/MinimalFmCluster.md#normal-opened-destination-drop-reporting).

Normal non-force `CloseMode::Abort` now supports that original opened Idle too.
It sends RAP Abort (`flags=4`) and reports **ReplicaDropped stage** only after
matching successful cleanup and Applied completion. Shared Node/RA admission
requires original opened-peer lineage; local-only Idles, initial Open and
arbitrary closed origins remain rejected. Non-force Abort cannot supersede a
pending close, even without runtime registration, or relabel a closed report.
The existing original disposal/usage proof remains independently available
before ACK and stable through metadata replay, without a fabricated Close
callback. Strict dropped-description ACKs, the unchanged 30-second retry,
metadata deletion and independent Primary removal/no-reuse boundaries are
preserved. Controlled real provider/service disposal verifies actual Abort,
lost-ACK retry and stable proof/metadata replay; model/store tests cover
admission, both ACK lists and intent/completion/ACK commit barriers.
HostDown during Abort, failed/ForceAbort reporting and broader replacement remain
gated. No new child-node control feature or native handler qualification is
added; see the [bounded Abort guide](../../../docs/cluster/MinimalFmCluster.md#normal-opened-destination-abort-reporting).

After an original CreateReplicaReply error, the Primary retains only a failed
observation/tombstone (`creation_aborted=true`), not live creation/build authority.
FM sends the original Add descriptor, never fields from the failed reply.
Native absent-after-abort RemoveReplica echoes that descriptor without RAP;
`completion=failed_creation_retired` clears only pending-remove. The FM add stays
`state=failed` with its original error. `cleanup_required=false` then means
Primary/FM bookkeeping is complete; `to_be_dropped` and
`destination_cleanup_required` remain true, and `destination_deleted` stays false.
The normal 10/60-second retry path sends the frozen removal; calling
`remove_idle_replica_via_fm()` explicitly resends it immediately. Reply loss,
stale success and original-owner loss cannot turn failure into Ready or grant
replacement. Ordinary successful build never schedules removal automatically.

The earlier manual path remains separate: `Cluster::create_idle_replica().await` submits a trusted
local Primary-RA command and returns `pending`. Poll `status()["peer_idle"]`
for the committed CreateReplicaReply observation (`open`, not built/serving).
Retrying this API retains the exact original remote lifetime.
After Open, `Cluster::build_idle_replica().await` explicitly requests actual
Primary-to-Idle copy through RAP. It returns `pending`; poll `peer_idle.built`
for the original runtime's semantic build completion. The joined destination
application pump applies copied values/retry results and continuing replication
before explicit operation ACKs. Pending retries reuse the request; native errors
remain in `peer_idle.build.result/detail`. Retrying a failed build resends the
original request: RAP first performs nonterminal `BuildRetryCleanup`, with no
successful build reply, then a later retry can rebuild that same incarnation.
Close fences late completions. Destination data observations under
`nodes[1].retained_work.app_observation.idle_data` are diagnostics, not authority.
`Cluster::remove_idle_replica().await` explicitly abandons the opened original
Idle, whether build has not started, is pending, succeeded or failed. It returns
`pending`; poll `peer_idle.state` for `removed`. Repeat pending calls to retry
cancellation/cleanup through the original RAP session. An in-flight build is
cancelled first, not acknowledged as removed. Only the matching semantic
`ReplicatorRemoveIdleReplicaReply` completes removal; frame writes do not.
Errors remain visible in `peer_idle.removal.result/detail` and are retryable.
RAP normalizes only SF's replica-does-not-exist error to successful absence.
Removal intent fences late build replies, and terminal tombstones reject delayed
builds/recreation of this incarnation. Completed removal retries are idempotent.
This is not automatic after successful build, not retry cleanup and not remote
DeleteReplica: the destination service, copied data, registration and usage stay
owned until normal shutdown. The removal descriptor's `state=3` is the Primary's
native InDrop wire view; the destination remains Idle/InBuild and non-serving.
Both actual activations use the deployment-wide package version `1.0:1.0:1`;
their physical package sequence, acquisition, runtime and process owners remain
independently generated. Existing profiles keep their generated package versions.

Each child publishes a separate one-use peer listener; only the original
capability-bearing parent stdin command lets node1 dial after both original
children are admitted. CreateReplica and CreateReplicaReply are high-priority
one-way RA messages, with native GenerationHeader and exact PToP NodeInstance
headers on a separate bounded Channel, never an FM relay.
Peer ingress also checks the configured shared partition and exact target
node/replica/incarnation before first-FT admission, for both request and reply.
Node2 runs
`--stateful-lifecycle --data-replicator`; its real Open returns Idle/InBuild,
an actual replication endpoint, no service endpoint and denied read/write access.
Peer receipts and pending commands remain bounded independently of FM work.
The originally bound Idle drains package notification/status work through its
original FM session; that background path grants no FM creation/promotion authority.
Normal original-Idle deletion is separately admitted as described above.
Peer loss does not dispose an application, fabricate a reply or reconnect.
This profile admits CLI `create` on node1, `status`, and `quit` only; it rejects
new FM generations, mutation of the fixed service, and node2 FM creation.
Build completion still leaves Idle/InBuild metadata, no service endpoint and
denied access. There is no quorum addition, serving secondary, failover,
replacement, or recovery. Removal
before peer Open through the local API remains gated; both original owners retain
normal cleanup.

Build both executables, then run:

```sh
fube-cluster --root /absolute/private/profile-root \
  --app /absolute/cluster-stateless-app
```

For initial stateful FM control:

```sh
fube-cluster --root /absolute/private/stateful-profile \
  --app /absolute/hosting-local-app --stateful-singleton
```

Use `create`, `status`, `delete`, `activate`, `deactivate` and `quit` in this variant. `AddPrimary`/`AddPrimaryReply`
use the native shared ReplicaMessageBody/ReplicaReplyMessageBody schemas and
distinct actions; no local Open observation becomes an FM acknowledgment.
FM stays pending until the exact original semantic Primary/Ready reply.
The original creating-primary request retries under native default per-replica
10/60-second minimum/maximum action intervals, without changing identity or
reopening the replica. Dynamic FM configuration is not enabled by this profile.
Independently send `write\n` then `read\n` to the reported application endpoint.
The bounded fixture accepts fixed nonzero public mutations (`write` and the
optional continuing `write-more`), applies each
admitted sequence before awaiting quorum completion, and returns progress/value.
It rejects writes before runtime/engine role, epoch, readiness and access agree.
This is volatile singleton acknowledgment, not durability or replicated copy.

Normal stateful `delete` is admitted only after the original Primary creation
completes. It sends native `DeleteReplica(force=false)` and waits for the
matching `DeleteReplicaReply` plus original Node disposal/accounting proof.
Lost replies retry the same lifetime with native 10/60-second action intervals.
Normal Delete produces no terminal ReplicaDown/ReplicaDropped-report ACK.
The deleted tombstone remains retained. A subsequent explicit `create`, only
after both deletion inputs match, opens fresh empty volatile data under higher
replica/instance identities while retaining the original node/app host.
Live replacement/adoption, promotion, `DoReconfiguration`, copy/build, FMM and
recovery remain explicitly gated. `quit` uses the original
owned local cleanup path, retaining terminal stateful reporting as pending
escrow rather than manufacturing ReplicaUp acknowledgments.

Unexpected original singleton app-host loss (including lease fencing) now sends
non-final ReplicaUp with a canonical dropped entry while RA retains native
ReplicaDown stage. FM replies in the processed list and status becomes `lost`,
with no endpoint; it does not become `absent` or reusable. The stateful report
retry uses the native default 30-second interval, stopping only after committed
semantic processing or independently authorized deletion.

Native ACK processing can delete the already closed FT and send
DeleteReplicaReply; `native_replica_deleted` is metadata completion, **not**
original-runtime disposal or recovered volatile data. Missing native cleanup
replies can trigger normal DeleteReplica retries for that same closed lifetime.
`loss_reported` and native deletion never supply a retirement receipt or permit
recreation. Graceful `CloseMode::Close` of the original FM singleton while its
FM session remains live now uses that same Down-stage/dropped-payload reporting
and ACK path, after real RAP disposal and committed exact usage release.
Positive Node disposal proof remains separate from metadata acknowledgment;
FM still records lost volatile state, not recovery or reusable absence.
Valid unsolicited disposal sidecars cannot retire that loss or break its live
session; malformed/cross-owner proofs still reject.
This enables no new CLI operation or local-only-profile authority.
Normal `CloseMode::Drop` now also reports that original FM singleton, but uses
native **ReplicaDropped stage**, not Down. It sends the same canonical dropped
ReplicaUp entry after committed real RAP cleanup and exact release; only a
dropped description can clear its stage. Existing retry/ACK, metadata deletion
and independent disposal boundaries are unchanged. A late Drop does not relabel
an already-closing/closed Down lifetime.
Abort/ForceAbort now report through ReplicaDropped stage after RAP Abort and
committed exact release. Abort retains non-force close admission. Closed
AddPrimary sends the original canonical dropped report without relabeling the
stage or allocating a use; deleted tombstones suppress that report.
Native force DeleteReplica terminates the exact original host via Obliterate
and reports only after HostDown, without graceful disposal/reuse proof.
The CLI's `delete` remains normal; no force/reset escape is introduced.
See [singleton lifecycle completion and fresh recreation](../../../docs/cluster/MinimalFmCluster.md#singleton-lifecycle-completion-and-fresh-recreation).
See [source semantics and qualification limits](../../../docs/cluster/MinimalFmCluster.md#unexpected-singleton-app-host-loss).

The root is operator-owned and private (0700). Its parent must already exist.
All materialized packages, runtime roots, node controls and scratch stay beneath
it. Only trusted numeric-loopback communication is supported. There is no
arbitrary package or executable input in the FM protocol.
The supplied fixed app executable is bounded to 256 MiB. EOF also requests
orderly shutdown (including after operation-identity capacity is exhausted).

After the `ready` JSON line, stdin accepts one JSON object per line:

```json
{"op":"create-1","action":"create","node":1}
{"op":"inspect-1","action":"status"}
{"op":"delete-1","action":"delete","node":1}
{"op":"shutdown","action":"quit"}
```

Create/delete return `pending` after submission, not serving success. Issue a
new status operation to observe later progress. Retry an identical operation ID
to retrieve its retained outcome; reuse with different content is rejected.
Status operation retries return their original snapshot. At most 64 operation
identities are retained without eviction, with 64-KiB input lines, bounded 8-MiB
output objects and strict
unknown-field rejection. Each node has one current instance lifetime.
In the stateless profile only, after verified deletion, create again with a **new operation ID** on the same
live node; replica and RA-instance IDs both strictly increase. Old completed
operation retries retain their original lifetime/endpoint. Loss or unproved
cleanup does not enable recreation. A reported endpoint is numeric loopback; independently send
exactly `identity\n` and read its bounded JSON/newline identity response.

`activate`/`deactivate` use the same node/operation format and native sequence
contracts. Deactivation waits for committed replica closure, with the native
900-second original-host termination deadline; activation does not reopen lost
volatile data or establish serving. A newer opposite intent supersedes pending
work. Node intent and programmatic `Cluster::update_service` requests retry at
the native default five-second FM scan interval. Status includes current intent,
pending control, type status, service-update version and load receipt presence.
Real service-description/load IPC and node-wide barriers are described in
[stage-two coordination](../../../docs/cluster/MinimalFmCluster.md#node-wide-coordination-stage-2).
General endpoint publication outside the bounded planned swap, multi-FT
deployment and FMM remain gated.

The programmatic `Cluster::begin_generation_handshake()` starts the bounded
ordinary-FM GenerationProposal/Reply and GenerationUpdate/Reject round.
It requires admitted nodes without pending lifecycle/control requests:
two stateless/independent singleton sessions, stable completed 3/2 membership,
original FM-owned Idle creation/build in the immutable 3/2 profile after each
participating RA commits its creation request,
the original healthy same-Primary Secondary admission after each RA commits
its configuration request, or the first original 3/2 Primary app-host failover
with both original healthy survivors.
The first explicit post-failover 3/2 repair also uploads committed fresh-build
and same-Primary configuration views.
Healthy fixed-3/2 planned handoff on three original Nodes admits rollover
during demotion, GetLSN, catch-up, Secondary activation, final RAP End and
local completion awaiting its final FM reply; either first candidate is qualified.
This is opt-in, not a CLI command or a change to default bootstrap. Proposed,
receive and send generations remain distinct; only receive changes on a
matching Update. The round waits at `awaiting_upload`, `complete=false`:
the RA queues per-entity committed-inventory reads, then sends native correlated
LFUMUpload/Reply on the same session. Only a reply matching current receive
generation advances send generation. The test FM validates and retains every
exact original inventory in `generation_handshake.uploads`; all processed reports set `phase=complete`,
`complete=true` and allow new-generation mutations/service updates.
Lost replies retry the frozen metadata after the native 30-second interval,
without blocking owner shutdown or reopening replicas. Repeated accepted
GenerationUpdate messages start fresh snapshots and independent upload owners,
even for the same generation; a sibling ACK cannot cancel their sends/retries.
Inventory uses the current committed service description. Existing Primary data
and original node/app/runtime ownership remain intact. During initial build the
Primary reports its admitted remotes as InBuild/Ready according to committed
build completion; each destination reports only its own InBuild Idle. PC/IC
remain invalid. Ordinarily admitted control and build completions remain independent
of upload ACKs. Automatic configuration waits for reconciliation; explicit
configuration admission does not. Both
launchers qualify this with a held real application copy operation and superseding
generations, without reopening replicas. Retry qualification drives
the shared upload state at explicit deadlines over real correlated Channels;
separate process cases retain the original node/app/runtime owners. Each call is
a bounded live-session round for stateless/independent singleton or bounded 3/2
profiles; a later explicit call starts above the completed round's generation.
The shared RA now reports its committed replica-store view without a
build/failover lineage allowlist, retaining IC separately from CC and applying
SF's previous/current-Primary reporting rules. Model/store tests include
configured repair/removal, planned transfer, redirected failover and failed
operations. The first explicit 3/2 Primary repair is now also qualified in both
launchers: ordinary replica creation demands shared Node/Hosting activation,
configuration commits before held build-upload ACKs, and fresh Secondary role
completion can precede a later LFUM ACK without changing frozen inventory.
Final RAP completion, membership and quorum retain their independent owners.
This is not application-data upload, unknown-partition reconstruction,
broader reconfiguration/transfer overlap qualification, nonempty NodeUp,
full ReplicaUp batching, FM/FMM recovery or durable restart. Replicated acceptance withholds
correlated replies, renegotiates a newer generation, rejects the late stale
completion and preserves all original owners, data and membership.
First-failover acceptance holds real Primary role and final RAP completion while
uploading the committed query-only/candidate/completed survivor views. GetLSN
copies old CC to PC; Deactivate sets IC=CC and survivor Activate clears IC.
Closed former-Primary metadata is canonical or omitted after deletion. Stale
upload ACKs neither finish promotion nor change quorum authority. Healthy
planned-handoff acceptance additionally freezes demotion/continuation views,
withholds real progress and retains an older upload across Secondary activation.
The stale ACK cannot advance current send or finish native activation/final RAP;
generation-stale peer replies preserve the original Channels. A lost final FM
completion still requires exact request replay at the new generation.
Broader transfer/redirection overlaps and restart remain separate work.
Initial-admission acceptance holds actual Secondary role completion across two
generation updates. LFUM retains committed PC roles/epochs, Primary phase-4 IC
and Secondary invalid IC; completion later clears PC/IC without changing the
frozen uploads. The test FM only validates known inventory and does not infer a
writer or finish reconfiguration from an upload.
See the [source mapping and remaining gates](../../../docs/cluster/MinimalFmCluster.md#live-session-lfum-upload).

Native NodeUp/Ack and the final empty ReplicaUp/Reply precede RA construction.
FM learns the actual generated package version from the original node's bounded
private startup metadata, not a lifecycle ACK. Required Add/Remove and selected
report/type exchanges use existing native factories, full schemas, generation
and recipient actors. Native PToP header 0x8013 carries exact sender/recipient
NodeInstance (pinned SF `3988b451`, `Federation/PToPHeader.h`,
`PToPActor.h`, `Transport/MessageHeaderId.h`). No incarnation field is invented
inside NodeUp. A one-use launch capability on the original child's stdin admits
one original Channel/session; it is local trusted admission, not authentication
for an untrusted multi-user network or evidence of readiness. No reconnect is
provided.

Link loss leaves desired authority retained and observation unknown; the app can
still be serving. Stop uses independent original-child control. Nodes retain
their original Activation/app capabilities, perform real disposal/physical
cleanup, close executor/store and publish source-bound receipts. The foreground
reaps its original child/group handles and independently verifies app/runtime
absence. Unsupported/staged effects and semantic obligations are counted,
retained and never acknowledged merely because a write or send pass finished.
Original external-effect escrow is 32 slots; reply receipts, scheduling
completions and semantic pending maps have separate finite bounds.

Deletion joins the exact semantic RemoveInstance/DeleteReplica reply with a bounded local `retirement.json`
from the original Node. That receipt requires original-runtime service disposal,
the exact Applied Close command, original Hosting acquisition release and drained
predecessor replica work. A written frame, Closed snapshot, Remove response,
zero usage count or missing PID is not a substitute. Missing proof keeps delete
pending; old/cross-owner receipts cannot authorize another lifetime. Known
retired native traffic is ignored without acknowledging current work or closing
its healthy original link.

The app host/factory/package/runtime and retained partition tombstones remain
under their original owners. Only the service instance and its listener retire
between cycles; the public stateless instance ID equals the fresh ReplicaId,
not the separate RA incarnation. The FM and nodes never restart for recreation.
Unproved pending-Open cleanup may remain nonreusable. All existing finite
operation/message/escrow limits remain; this is not unlimited-cycle operation.

**Always reuse the same profile root for this ownership domain.** An exclusive
lock and atomically published dirty marker precede startup. Only verified
original cleanup and physical removal publish a clean predecessor handoff,
matching the separate authority marker and retaining both source-bound cleanup
receipts. A pre-activation child may explicitly prove no Activation was acquired;
missing/abruptly lost children cannot supply that receipt.
Owner/node loss or missing proof leaves the marker dirty and refuses relaunch;
there is no force/reset option. A different root is a different ownership/trust
domain, not a supported way around uncertain old authority. Do not remove the
small interlock files to bypass failed cleanup.

## Qualification contract

No nested Cargo invocation, native fixture or implicit build happens in tests.
Build workspace binaries before archiving. The existing nextest configuration
explicitly includes the fixed sample app. Tests resolve binaries at runtime from
the remapped target, and create unique private fixtures under the normal
temporary parent. No custom developer variables are required by the archive
consumer. Optional explicit overrides for local runs are:

```sh
export FUBE_CLUSTER_APP="$CARGO_TARGET_DIR/debug/cluster-stateless-app"
export FUBE_CLUSTER_STATEFUL_APP="$CARGO_TARGET_DIR/debug/hosting-local-app"
export FUBE_CLUSTER_NODE_EXE="$CARGO_TARGET_DIR/debug/fube-cluster"
export FUBE_CLUSTER_TEST_ROOT="/absolute/task-owned/runs"
cargo test --locked -p fube-cluster -- --test-threads=1
```

Missing prebuilt executables/invalid parents are failures, not passing skips.
The same archived group must run after extraction elsewhere, with the original
producer target unavailable. Unit tests
protect exact semantic identities, bootstrap/catalog admission, duplicate and
capacity behavior. Real executable-node tests fault the original Channel and
original OwnedApp capability, checking uncertainty with a live endpoint, stale
generation rejection, phase-eligible terminal completion, semantic report retry
until actual RA stage clearance, sibling isolation, partial-start rollback, lost-node
receipt refusal and clean-vs-dirty relaunch. The CLI test launches the real
foreground executable and both real nodes; its endpoint oracle is captured from
original launch/activation metadata before create. It verifies all actual app
identity fields and monotone lifetimes, rejects a swapped sibling, completes two
lifetimes per node while checking original process start identities and sibling
contact, observes disposal and independently checks final process/runtime
removal. Consumer tests reject serialized stale/cross-owner retirement proofs
and check both Remove/proof arrival orders. Dirty lost-owner fixtures intentionally retain
their failed-handoff domain and evidence. These tests are native-free evidence, not
deployed native FM/Federation qualification.
Stateful tests additionally exercise the real foreground FM/RA processes,
acknowledged public write/readback, dropped AddPrimaryReply with original-lifetime
retry, native retry-interval boundaries, FM normal deletion with both disposal
barriers, a lost DeleteReplicaReply, independent sibling contact and explicitly
requested fresh-data recreation after verified normal deletion. Same-session
predecessor frames and old receipts cannot retire the successor. The
archive includes both fixed app binaries; no consumer-side build fallback exists.
Owned app-crash/lease-loss compositions additionally exercise real FM channels,
native processed-versus-dropped reply semantics, a lost ACK with a checked native
30-second deadline and explicitly fired timer, metadata-only DeleteReplicaReply
and unaffected sibling data.
They retain their selected trusted construction premises rather than claiming
full native handler execution or unexpected-loss CLI/Federation parity.
The same composition covers graceful Close with separately held provider and
service disposal, no premature report/release, original-host survival and both
listener releases, stale/duplicate/lost ACKs and unchanged original disposal
proof. Close uses native ReplicaDown stage. Normal Drop additionally exercises
native ReplicaDropped stage, non-dropped ACK rejection, public access fencing,
both disposal barriers and the actual lost-ACK retry. Model tests preserve
already-closing/closed Down lifetimes and stage-eligible ACKs before the first
retry. Abort/ForceAbort additionally cover both real disposal barriers and
original-host survival; force Delete covers actual original-host termination
without manufactured destructor receipts. Closed AddPrimary resends cross the
same live channel without another acquisition or stage relabeling.
