# Native reliability boundary catalog

## Provenance and reading rules

Native source baseline: **3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d**,
verified with `git rev-parse HEAD` in the read-only local checkout
`/data/code/reference/service-fabric`. This is source research, not a
native execution result or deployed-binary interoperability claim.

All source references below are relative to `src/prod/src/`, unless prefixed
`root:`. Every linked file is pinned to that revision. The short directories
`common/`, `ra/`, and `fm/` mean `Reliability/Failover/{common,ra,fm}/`.
Links identify files; accompanying line ranges identify the specific evidence.
No inference of sender, recipient, or completeness is made from action names.

**Status:** source inventory complete. The [foundation codecs and bounded
entity seam](RaProtocolFoundation.md) plus [stateless removal/close/reporting](RaStatelessRemoval.md)
and [opening/node registration reporting](RaStatelessOpening.md)
plus [stateless Drop/FM-resend replacement/direct description helpers](RaStatelessReplacement.md)
are implemented with source-baseline
native-stream evidence; complete handlers/runtime/traces remain staged.
The inventory alone does not establish protocol implementation.
`AddInstance`/`AddInstanceReply`, `RemoveInstance`/`RemoveInstanceReply` and
`ReplicaUp`/`ReplicaUpReply` and
`ServiceTypeNotification`/`ServiceTypeNotificationReply` are the original eight
selected action codecs. The [minimal FM profile](MinimalFmCluster.md) adds full
`NodeUp`/`NodeUpAck` schema closure and fixed fresh-empty bootstrap.
Distinct `AddPrimary`/`AddPrimaryReply` and `DeleteReplica`/`DeleteReplicaReply`
factories reuse the native schemas for the bounded volatile singleton profile.

The [registry](NativeRaRegistry.csv) marks **60 of 66 boundary actions selected**:
52 of 58 FM/common actions and all eight peer actions. Of the six unselected
actions, deprecated `ChangeConfigurationReply` has a codec but is not an RA
progress gate. This accounts for **61 distinct actions with Rust factories** and
five actions without factories. See [RA ownership and remaining work](RustRaPort.md#action-inventory-and-ownership):
the catalog includes legacy and common-layer actions, not a requirement to
port the FM. The catalog still has 67 directional contracts.
DoReconfiguration's peer-swap direction now has bounded healthy-transfer
execution; broader failover, abort, closed/unknown and interoperability branches
remain gated.
The [three-member Primary app-host failover](MinimalFmCluster.md#three-replica-primary-app-host-failover)
also reuses FM DoReconfiguration/Reply, GetLSN/Reply and Deactivate/Activate pairs
with real RAP completion, without enabling data-loss or node/FM restart paths.
The bounded entity seam alone does not implement Hosting or authorize serving.
The implementation mapping below supplies actual Rust mappings and evidence
as each phase lands. A native test anchor is a reference to existing source, not a
claim that the test was run.

The minimal trusted native-free FM adapter now connects these selected stateless
exchanges to real local RA/Hosting/RAP and independent application contact.
Its bootstrap completes the final empty ReplicaUp/Reply before Node admission;
other rebuild/FMM and unsupported families remain staged. The historical entity
seam mapping below does not itself describe that separate runnable profile.
The [R1a executor and R1b configured startup profiles](RustRaPort.md#r1-startup-and-replica-reporting)
separately exercise ordinary-FM `NodeUpAck` over closed volatile FTs,
bounded `ReplicaUp` batches and the final `ReplicaUpReply` commit barrier.
Neither enables deployed nonempty startup or persisted reopen.
The [R1c–R1g models](RustRaPort.md#r1-startup-and-replica-reporting)
combine StandBy Down/Up reports and dropped volatile and persisted entries
using that same schema. They model committed instance increments, deferred
reporting, activation after deactivated startup and `ReplicaUpReply`
dropped-list `QueuedDelete`/`ForceDelete`, restored `InDrop` close modes
and retryable or terminal registration, reopen and close failures. Trusted
outcomes do not enable persisted reopen through Hosting/RAP. The separate
[R8a profile](RustRaPort.md#r8a-fresh-local-persisted-primary) exercises
a fresh local persisted singleton Open and shutdown, and
[R8b](RustRaPort.md#r8b-live-persisted-restart) exercises same-host
transient Restart, not deployed startup. [R8c](RustRaPort.md#r8c-live-singleton-promotion)
uses the ordinary FM `DoReconfiguration` and reply codecs to promote
that reopened singleton without a peer election.
[R8f](RustRaPort.md#r8f-singleton-app-host-crash) reuses the ordinary
`NodeUpAck` and `StatefulServiceReopen` boundaries for a fenced singleton
app-host replacement. [R8g](RustRaPort.md#r8g-configured-pair-app-host-crashes)
applies this separately to both members of a stable 2/1 pair. The fixture
uses ordinary-FM LFUM evidence for local peer binding, not a new peer
message or deployed persisted startup.
[R8h](RustRaPort.md#r8h-live-pair-progress) uses the existing FM
`DoReconfiguration`, peer `GetLSN`/`GetLSNReply` and local
`ReplicatorGetStatus` contracts. The committed decision emits either
`ChangeConfiguration` or concurrent Phase 2 catch-up and `CreateReplica`,
not a final `DoReconfigurationReply`.
[R8i](RustRaPort.md#r8i-live-rebuild-during-catch-up) distinguishes the
Phase 2 `Deactivate` carrying prior history after copy from the Phase 3
`Deactivate` carrying the new catch-up history. The identity-only peer
reply is not a RAP refresh or `CATCH_UP` completion.
[R8j](RustRaPort.md#r8j-recovered-pair-activation) retains that same
`DeactivateReply` schema. `Activate` carries the new history even if the
earlier reply was delayed. The stable `ActivateReply` and successful RAP
End are separate prerequisites for the final FM reply.
[R8k](RustRaPort.md#r8k-live-candidate-redirect) requires a new FM
`DoReconfiguration` after `ChangeConfiguration`, not a peer continuation
or `ChangeConfigurationReply`. The next `GetLSN` round retains PC and
advances the Primary epoch, including when FM selects the original owner again.
[R8l](RustRaPort.md#r8l-interrupted-live-progress) retains the same PC
after both app hosts die during `GetLSN`. Fresh LFUM reports identify
the replacement lifetimes; the interrupted CC fences the new FM epoch
but does not supply a completed configuration or a progress vote.
[R8m](RustRaPort.md#r8m-interrupted-idle-rebuild) distinguishes the
destination's S/I `GetLSNReply` from the S/S InBuild description in FM
intent and `CreateReplica`. A lost create reply or a completed copy does
not substitute for the next round's build and `DeactivateReply`.
[R8n](RustRaPort.md#r8n-lost-phase-2-deactivate-reply) retains the
destination's S/S/I report when the Phase 2 reply is lost. Its IC can
precede CC after another `GetLSN`; it does not prove that the candidate
processed the reply or completed catch-up.
[R8o](RustRaPort.md#r8o-interrupted-ready-refresh) through
[R8s](RustRaPort.md#r8s-repeated-and-redirected-interruptions) reconcile
the two fresh LFUM views without adding a wire action or history field.
`GetLSNReply` must match the peer's confirmed history. `CreateReplica`
and Phase 2 `Deactivate` carry the candidate's prior history; Phase 3
carries the newly completed catch-up. Only the Secondary's stable report
permits using the activated CC as PC after host loss before End.

The [same-Primary configuration increment](MinimalFmCluster.md#same-primary-active-configuration-stage-5-increment)
adds DoReconfiguration/Reply and peer Activate/Reply, including inherited
configuration bodies, exact actors/generation/priority and action dispatch.
The healthy configured-Secondary extension adds Deactivate/Reply and six
independent cases for the inherited force/deactivation body, dropped reply and
literal action headers. [Closed Deactivate](RustRaPort.md#r3b-closed-deactivate-and-replacement)
uses the same reply schema with a fresh identity-only Ready/Up descriptor,
distinct from the Dropped/Down descriptor on volatile close completion.
[Closed Activate and CreateReplica retries](RustRaPort.md#r3c-closed-activate-and-createreplica-retries)
reuse the existing peer schemas. Identity-only ActivateReply preserves
known endpoints and progress; a stale CreateReplica reply echoes the
requested replica, not the one reported to FM.
Healthy planned transfer adds GetLSN/Reply and six
independent cases, preserving the reply's inherited base and deactivation scope.
Live-session LFUM adds its full metadata body and correlated bodyless reply.
Healthy three-member admission adds three-element configuration vectors for
DoReconfiguration, Activate and DoReconfigurationReply without new schemas.
Bounded Primary failover adds a three-element non-force Deactivate vector.
The [explicit post-failover repair](MinimalFmCluster.md#post-failover-third-replica-repair)
reuses these codecs for fresh-incarnation creation/copy and committed S/S
deactivation/activation; it adds no native schema or action. Its separate
original-owner/process tests are not native handler or Federation evidence.
The [repeated live-session extension](MinimalFmCluster.md#repeated-live-session-primary-failover-and-repair)
uses latest committed membership/history for subsequent cycles, retaining native
epoch/incarnation fencing and the same codecs. Three-cycle process acceptance
and repeated survivor commit-barrier tests add no wire schema or action.
The [immutable configured initial-membership extension](MinimalFmCluster.md#immutable-configured-initial-membership)
also reuses existing AddPrimary, AddReplica, CreateReplica, DoReconfiguration
and Activate codecs. It propagates fixed creation-time sizes and generalizes
healthy membership vectors/activation accounting, not native action/schema
counts or the scope of native interoperability evidence.
The [configured failover extension](MinimalFmCluster.md#immutable-configured-primary-failover)
adds ChangeConfiguration candidate reporting and explicit rejection of its
deprecated legacy reply, never a reply-driven RA progress gate. Per-member
GetLSN/history and Deactivate/Activate accounting now cover immutable sizes.
The [configured repair extension](MinimalFmCluster.md#immutable-configured-primary-repair)
reuses existing fresh-incarnation creation/copy and same-Primary configuration
contracts, with per-survivor Deactivate/Activate commits and repeated-cycle
epoch/identity fencing. It introduces no native schema or action.
The [Secondary-loss repair extension](MinimalFmCluster.md#standalone-secondary-app-host-loss-repair)
also reuses those contracts: same-Primary removal obeys minimum, required live
phase-3/4 commits precede fresh-owner copy/readmission, and retained deactivation
history supports later Primary failover without inventing a new wire exchange.
The [pre-replacement Primary-loss supersession](MinimalFmCluster.md#primary-loss-during-secondary-removal)
also reuses those exchanges, preserving the interrupted PC and CC member set,
including the failed P/S, with exact newer-epoch queries and stale-reply fencing.
It adds no schema/action and does not qualify general interrupted recovery.
The [sequential restoration extension](MinimalFmCluster.md#sequential-restoration-after-supersession)
also reuses normal removal, fresh CreateReplica/copy and one-member admission
at unchanged target/minimum. Partial membership, closed predecessor history
and per-cycle completion do not introduce a wire schema or private runtime seam.
Its Ready-Idle-first path combines down-Secondary removal with copied Idle
admission at minimum, reusing the same configuration vectors and final reply
contract; it adds no native action or schema.
The maintained source-stream oracle now has 213 inputs, 93 types/280 fields,
217 bundle files and 65 native truncation rejections. C16 includes the FMM bodyless branch,
eight upgrade/cancel actions, the partition pair, `ServiceBusy` and the separate
client fault pair. It retains the previous 182 inputs including the
`DatalossReport` action with the existing configuration body and the
[closed and missing GetLSN replies](RustRaPort.md#r3a-missing-and-closed-getlsn).
This retains the previous 181-case and 179-case gates and the preceding
173-case failover gate and its 84 types/255 fields, 177 bundle files and
53 native truncation rejections, the
172-case healthy three-member gate, the
169-case LFUM gate and the
163-case planned-transfer gate. The preceding retirement
gate's 157 inputs, 82 types/250 fields, 161 bundle files and 45 rejections remain
preserved.
The preceding activation gate's 151 inputs, 81 types/248 fields,
155 bundle files and 43 native truncation rejections remain preserved. The preceding deletion
gate's 139 inputs, 77 types/240 fields,
143 bundle files and 39 native truncation rejections remain preserved. The preceding opened-Idle
removal gate's 138 inputs, 142 bundle files and 38 rejections remain preserved.
The preceding FM-build gate's
131 inputs, 135 bundle files and 36 native truncation rejections remain preserved.
The preceding peer gate's
124 inputs, 77 types/240 fields, 128 bundle files and 34 native truncation
rejections remain preserved. The preceding generation gate's 116 inputs, 75 types/237 fields,
120 bundle files and 31 native truncation rejections remain preserved.
The preceding stage-two gate's 101 inputs, 73 types/233 fields,
105 bundle files and 26 native truncation rejections remain preserved, including
all prior 58 inputs (and the original 36). The current gate executes
53 native truncation rejections and Rust proper-prefix rejection for every new
nonempty root fixture. A bodyless proposal is exactly zero bytes.
It is not deployed native
FM/Federation evidence; see the [oracle disclosure](../../tests/ra_protocol/README.md).

### Reconciled counts

* **119 initialized RSMessage registry entries**, all classified in
  [NativeRaRegistry.csv](NativeRaRegistry.csv): 29 RA-to-FM factories, 27 FM-to-RA factories,
  8 RA-to-RA factories, 30 common-to-FM, 22 FM-to-common,
  1 resolver, 1 common-to-RA, 1 RA-to-common.
* **66 required boundary actions**: the 64 explicit RA factory entries plus
  common registration `NodeUp`/`NodeUpAck`. This includes retained legacy,
  deprecated, no-op and sender-only definitions rather than silently deleting
  them. **67 directional contracts** because `DoReconfiguration` is also
  actually sent RA-to-RA during swap continuation.
* **53 other initialized entries** explicitly classified by actual paths:
  administration, resolution, token-change, client-to-RA query/fault, and common
  image reporting. They are not RA–FM/RA–RA state-machine exchanges.
* **2 additional header-only declarations**, `DropReplica`/`DropReplicaReply`,
  have no initializer/accessor in the pinned registry; `DropReplicaAction`
  actually sends `DeleteReplica`. They are accounted for separately below,
  not counted as initialized actions.

Registry evidence: [RSMessage.cpp:32–250][registry],
[RSMessage.h:24–173,245–298,333–334][registry-h]. Factory names are metadata,
not proof of actual direction: `GenerationProposalReply` and `GFUMTransfer`
are correlated request replies, while `DoReconfiguration` has two senders.

## Dispatch, identity, headers, and common processing

### Header contracts

| Contract | Native evidence and exact meaning |
|---|---|
| Factory headers | [RSMessage.cpp:288–299][registry] adds Actor, Action, HighPriority and sets `Idempotent=true`; constructor defaults at [RSMessage.h:13–21][registry-h]. Registry `true` means **default high priority**, not a request/reply or idempotence flag. |
| Actor values | [Transport/Actor.h:38–41][actor]: FMM=10, FM=11, RA=12, RS=13. The registry actor is the **destination actor**, not the sender identity. |
| Header schemas | [ActorHeader.h:21–24][actor-header] = `actor_:Actor::Enum`; [ActionHeader.h:26–29][action-header] = `action_:wstring`; [HighPriorityHeader.h:25–27][priority-header] = `bool`; [TimeoutHeader.h:30–33][timeout-header] = `TimeSpan`; [FabricActivityHeader.h:35–38][activity-header] = `ActivityId`. IDs: [MessageHeaderId.h:24–32,55,67][header-ids] Actor=0x8001, Action=0x8002, HighPriority=0x8009, Generation=0x8018, FabricActivity=0x8020. |
| Generation | [common/GenerationHeader.h:11–42,62–64][generation-header] serializes `(GenerationNumber generation_, bool isForFMReplica_)`; `ReadFromMessage` asserts presence. [GenerationNumber.h:56–60][generation-number] = `(int64 generation_, Federation::NodeId owner_)`. It is not a single counter or transport-session generation. |
| FM/FMM routing | [FederationWrapper.cpp:162–195,394–414][federation] rewrites Actor to FMM on FMM sends/requests. [ra/Communication.FMTransport.h:118–135][fm-transport] chooses FM/FMM by owner; owner of FM-service FT is FMM. Ordinary FM is not interchangeable with FMM. |
| FM→RA partition messages | [fm/SendMessageAction.cpp:28–47][fm-send] adds `(FM.Generation, body.FT.IsForFMReplica)` GenerationHeader. `AddInstance`, `AddPrimary` and `DeleteReplica` are Actor RA, high priority true, with this header. |
| RA→RA partition messages | [ra/Infrastructure.SendMessageActions.h:53–88][send-actions] and [GenerationStateManager.cpp:23–27][generation-state] unconditionally add the **sender RA's send generation for that owner**, then send to a specific NodeInstance. Includes both CreateReplica and CreateReplicaReply, and peer `DoReconfiguration`. FederationWrapper preserves it. Missing peer generation is not a zero/default header: [MessageHandler.cpp:237–244,815–822][handler] uses the presence-asserting native reader. |
| RA→FM entity replies | [ra/Communication.FMTransport.h:45–63][fm-transport], [ra/Infrastructure.MessageUtility.h:15–23][message-utility] construct body/factory headers and entity transport-test property; **these helpers do not add GenerationHeader**. Do not invent a mandatory generation header on `AddInstanceReply`, `AddPrimaryReply` or `DeleteReplicaReply` from symmetry with the request. |
| Generation handshake | All four factories at [RSMessage.cpp:177–180][registry] default priority=true. Proposal and Update target RA=12 and carry GenerationHeader. Proposal is bodyless and uses BroadcastRequest ([rebuild:85–88][rebuild]); [ReliabilitySubsystem.cpp:383–386][rs] replies on the original context with Actor FM=11, **no GenerationHeader and no FMM actor rewrite**. UpdateReject is a separate one-way direct GenerationNumber body, Actor FM=11/no GenerationHeader; its actual FMM SendToFMM path rewrites actor=10 and remains gated in the selected ordinary-FM profile ([generation-state:272–282][generation-state]). |
| Transport wrapper details | [FederationWrapper.cpp:31–75,176–230][federation] supplies route timeouts, validates target node incarnation on direct sends, and may set `Idempotent=false` on direct P2P. The test-only partition property is not another serialized body field. Activity headers are optional for trace correlation ([ra/MessageHandler.cpp:32–41][handler]); don't require one merely because a message has an activity ID in logging. |

### RA admission and metadata

[ra/Communication.MessageMetadataTable.cpp:21–85][metadata] defines:

* `N`: target RA, creates=false, process-during-node-close=false, staleness=None.
* `NC`: target RA, creates=false, close=true, staleness=None.
* `F`: target FT, creates=false, close=false, staleness=FTFailover.
* `FC`: target FT, creates=true, close=false, staleness=FTFailover.
* `D`: deprecated; default metadata is deprecated=true
  ([Communication.MessageMetadata.h:30–36][metadata-type]).
* `RR`/`OP`: correlated registration/rebuild reply or request bypassing the
  ordinary RA metadata dispatcher, explicitly traced below.
* `—`: not an RA receive action in the pinned metadata table.

`FC` means an **empty map entry may be allocated**, not that a replica has been
committed or runtime-created. Decode, owner readiness, get-or-create and job
construction are at [MessageHandler.cpp:44–93][handler]. Unknown/deprecated
actions, lifecycle mismatch or queue-full are rejected before enqueue
(:144–183). The one-way receiver accepts its transport context before semantic
processing because higher layers retry (:214–244). This is **not**
`AddInstanceReply` or any other semantic completion.

Lifecycle is rechecked on queue execution (:450–463). FT work rechecks
generation under the entity lock, except generation zero
([MessageContext.h:96–153][message-context]); it also runs FT staleness checks.
The pinned implementation invokes the same staleness predicate twice; this
does not define two different versions of the contract.

FT failover checks at
[infrastructure.FailoverUnitEntityTraits.cpp:17–35,135–283][traits]:

* No existing FT: permit the creating handler to decide.
* Open/close pending rejects ordinary traffic; RemoveInstance/DeleteReplica/ReplicaUpReply
  are exceptions to pending-open/pending-close checks. This is separate from
  **node closing** metadata: both remain `FC`, close=false.
* Closed+locally-deleted create intent (`AddInstance`, `AddPrimary`,
  `CreateReplica`) is treated like absence.
* Default: reject older current epoch and, for an open FT, absent replica or
  older instance using the body replica's NodeId.
* AddReplica/RemoveReplica require **equal** epoch.
* CreateReplicaReply compares primary epoch.
* RemoveInstance/DeleteReplica skip generic epoch/instance comparison and
  have their own force/identity/epoch checks in DeleteLocalReplica.
* A newer instance for the same replica ID is a coding assertion except for
  CreateReplica, AddPrimary, GetLSNReply.

Source is the transport context `FromInstance` (:237 in [MessageHandler][handler]),
retained in MessageContext. This can identify a peer reply target; it does
not bind a later [one-way FM result](#fm-route-loss-and-recovery) to the
command's connection. The common checks
do **not** contain a blanket “source must be current FM/current primary”
predicate: generation, body node/epoch/instance, phase and per-handler rules
are the evidenced checks. Do not claim cryptographic source authentication
or invent a stronger native source check here.

FM admission is [FailoverManager.cpp:873–981][fm]: read status and readiness;
GenerationUpdateReject is accepted during rebuild, LFUMUpload/ChangeNotification
on the request path are exceptions to readiness. Partition bodies are decoded
before task scheduling. [FailoverUnitMessageTask.cpp:94–230][fm-task] rejects
missing FT except ReplicaDropped/DeleteReplicaReply, stale configuration/data
loss epochs, and absent/older replica instances. It passes actual `from` to
the cache/task; individual algorithms add their own checks. Replies must not
be replaced with route acknowledgments.

### FM route loss and recovery

**The build result belongs to the partition, not the FM connection.**
The following traces concern the ordinary FM. The cited source files in
OpenSF `da1d4462b71355cb8efc2df2f2f02e80dc24c020` match the Microsoft
baseline above by Git blob ID. This is historical source and test-case
evidence, not observed behavior of deployed SF 11.x.

1. **Finish locally.** RAP's IPC completion enters FT processing without
   an FM sender ([MessageHandler:335-384][build-ipc]). The RA checks its
   role or permitted swap, remote instance, Up and InBuild. For a fresh
   `None -> Idle`, success makes the remote Ready at the Primary and
   queues `AddReplicaReply`. Other roles can require activation or
   deactivation. `REReplicaAlreadyExists` marks a configuration refresh pending
   and suppresses the reply; it is not success
   ([RA:4027-4092][build-callback], [FT:427-517][ft]).
2. **Route a new one-way message.** The [action:14-50][fm-action]
   holds a manager ID, message type and body. The [queue:23-44][action-queue]
   executes in order once. [FMTransport:46-63,122-134][fm-transport]
   selects the manager; [FederationWrapper:31-139,233-274][federation]
   looks up the FM Primary at send time. Without a valid location it starts
   resolution and **drops this send**. Selected route errors invalidate
   the matching cached location without replaying the action. A higher lookup
   version can move the Primary within one generation.
3. **Check at the FM.** An FM with read access can accept LFUM requests
   before accepting ordinary one-way results ([FM:873-923][fm]).
   Dispatch is not a commit.
   After [staleness checks:194-224][fm-task], the
   [processor:64-142][fm-processor] requires an Up, InBuild target and an
   available reconfiguration Primary. Success installs endpoints and Ready;
   a duplicate then fails the InBuild check. Failure can schedule removal.

**Reload and rebuild are different.** An ordinary FM that loads a nonempty
FT cache need not start rebuild ([FM:214-279,415-438][fm]).

| Path | Evidence and outcome |
|---|---|
| Existing FM state | Outside reconfiguration, [pending work:121-171][pending] can issue `AddReplica` again for an eligible Up, InBuild Idle. For the same instance already Ready, the [Primary:1848-1949][build-retry] constructs success from its current description without another copy. InCreate or InBuild can instead resend peer creation, RAP work or activation. This is not general idempotence. |
| FM rebuild from local failover unit maps (LFUMs) | [Rebuild tests:163-201][fm-idle-tests] combine a Primary reporting an Up Ready Idle with that Idle reporting itself Up InBuild, in both orders. The result is **Ready Idle**, not a voter, without replaying `AddReplicaReply`. Two InBuild views remain InBuild. These cases use persisted partitions. |

The [merge:357-453][fm-idle-merge] prefers Ready Primary roles and takes
endpoints from the self-report. For equal replica instances it keeps the
higher [state][states] and ANDs the Up flags. During
[reconstruction:548-621][fm-idle-merge] a missing reporting Node means
Down, and a Down volatile replica becomes Dropped. Do not generalize this
to arbitrary conflicting identities, histories or absent members.

**Generation is a separate barrier.** A proposal can raise proposed
generation; an accepted matching update sets receive and starts per-FT
inventory work ([GenerationStateManager:253-330,355-449][generation-state]).
The [upload:14-40][lfum-operation] retains its body across
[request attempts:34-135][send-receive]. The FM can even reply when
already ready with no rebuild in progress, echoing the body's generation
in the header ([FM:2620-2647][fm]). The RA advances send only on a
matching receive generation. That ACK does not prove global agreement,
build acceptance or membership.

During rebuild the [FM broadcasts and retries pending Nodes:301-361][rebuild].
[`RebuildContext::NodeDown`:264-280][rebuild] removes a pending Node
only when the down notification covers that instance or a newer one.
This changes who owes inventory, not which replicas voted.
Peer messages use send generation and can fall below a receiver's floor.
The [RA:1355-1465,3667-3774][ft] can refresh an ongoing reconfiguration
and retry by phase. When no longer reconfiguring, the same epoch can mean
continue the swap, send the completed reply or recommend a different
configuration, depending on the recorded result. Neither reconnection nor
an epoch match completes a promotion. See the stricter
[R9 replay contract](ExternalRaDispatch.md#r9-logical-fm-transport) and
[R10 peer-exit checks](ExternalRaDispatch.md#r10-replay-after-peer-exit).
Neither native branch makes a closed socket proof of loss.

## Required boundary exchange inventory

Each row accounts for **each action separately** even where request/reply share
a row. Schema identifiers are expanded in the schema sections. `RA` as actor
always means the recipient is RA; `FM*` means registry Actor FM, rewritten to
FMM when sent to the FM-service owner. `reply:` is a correlated reply path,
not re-dispatch to the actor advertised in its registry factory.

All rows retain full native semantics as staged obligations. `C1` denotes the
selected first codec pair; `C2` denotes removal/reporting codecs and bounded
stateless execution; `C3` denotes service-type notification codecs and bounded
node coordination; `C4` denotes bounded fresh volatile AddPrimary control;
`C5` denotes distinct normal DeleteReplica/Reply codec evidence; `S` means
other staged protocol work; `C6` denotes stage-two node-control/load and
codec-only endpoint contracts; `L`
means retained legacy contract; `D` means native explicit rejection; `G` means
an observed pinned-source endpoint gap. `C7` is generation-handshake-only codec
selection, not LFUM upload or complete stage three. `C8` selects only the
CreateReplica/CreateReplicaReply peer codecs, not build/copy or AddReplica.
`C9` adds AddReplica/Reply codecs and bounded original-Idle FM build orchestration.
`C10` adds RemoveReplica/Reply codecs, original pending/failed FM creation cleanup
and opened-original-Idle FM removal.
`C14` adds ordinary-FM LFUMUpload/Reply codecs and bounded live-session inventory
reconciliation; it does not qualify full FM rebuild or restart.
C1/C2/C3/C4/C5/C6/C7/C8/C9/C10/C11/C12/C13/C14 have the mapping below;
the other contracts remain staged.

### Rust implementation and test mapping

| Inventory class | Rust mapping at catalog delivery | Required delivery/admission gate |
|---|---|---|
| C1: AddInstance/AddInstanceReply | Public schemas/headers: [protocol.rs](../../crates/libs/fube-ra/src/protocol.rs); selected [entity execution](../../crates/libs/fube-ra/src/entity.rs), [native opening policy](RaStatelessOpening.md) and [Drop/FM-resend replacement/direct description helpers](RaStatelessReplacement.md). [Protocol tests](../../crates/libs/fube-ra/tests/protocol.rs), [entity tests](../../crates/libs/fube-ra/tests/entity.rs), [native source-stream gate](../../tests/ra_protocol/README.md). | Current 139 bidirectional native-stream/schema-adapter cases (77 types/240 fields), retaining all original 36 cases (43 types/129 fields), and selected entity barriers. No new IPC wire codec; description work is a trusted local RAP obligation. Full Hosting/transport/native trace qualification and excluded lifecycle branches remain required; no deployed capability admission. |
| C2: RemoveInstance/RemoveInstanceReply, ReplicaUp/ReplicaUpReply | [Native-shaped schemas](../../crates/libs/fube-ra/src/protocol.rs), [native helper closure](../../crates/libs/fube-ra/src/lifecycle.rs), [stateless mappings and limits](RaStatelessRemoval.md), [original singleton loss](MinimalFmCluster.md#unexpected-singleton-app-host-loss), [graceful Close](MinimalFmCluster.md#graceful-singleton-close-reporting), [normal Drop](MinimalFmCluster.md#normal-singleton-drop-reporting) and [singleton lifecycle completion](MinimalFmCluster.md#singleton-lifecycle-completion-and-fresh-recreation). | Selected stateless removal/close/reporting plus one-FT non-final FM singleton AppHostDown/Close/Drop/Abort/ForceAbort/Obliterate and closed-AddPrimary delivery. Native ReplicaDown versus ReplicaDropped stages, canonical dropped payload, processed-list ACK and closed metadata deletion remain distinct. Dropped-stage ACKs require a dropped description; later closes cannot relabel closed Down lifetimes. Real RAP disposal is independent of metadata ACKs; force host termination supplies no graceful disposal/recovery proof. Commit/unknown, original accounting and real app/lease/held-disposal/channel tests preserve those boundaries. Full upload/batching/FMM, GC/restart and broad lifecycle remain staged. Distinct DeleteReplica action codecs are C5; bounded RemoveReplica is C10. |
| C3: ServiceTypeNotification/ServiceTypeNotificationReply | [VersionedServiceType, ServiceTypeInfo, ServiceTypeNotification and distinct factories/decoders](../../crates/libs/fube-ra/src/protocol.rs), [bounded node ledger](../../crates/libs/fube-ra/src/notification.rs#L1-L421), [behavior/evidence limits](RaStatelessOpening.md#shared-node-registration-notifications), [protocol tests](../../crates/libs/fube-ra/tests/protocol.rs), [independent native-stream/helper cases](../../tests/ra_protocol/README.md). | Request Actor FM=11/no generation; reply Actor RA=12/actual FM GenerationHeader; both priority=false. Generic receive-generation lower-bound admission precedes key+instance-only ack. Native UTF-16-unit startup-C-locale identity accepts non-ASCII names and retains actual returned spelling. Dynamic work/retry timers and captured sends preserve native-visible histories. Schema/helper evidence does not establish live Hosting/FM delivery or full original-handler execution. |
| C4: AddPrimary/AddPrimaryReply | Shared native ReplicaMessageBody/ReplicaReplyMessageBody with distinct factories/decoders; source-derived RA network command, original reply lineage, initial `(CC epoch,0)` deactivation info, commit/unknown barriers and duplicate/stale behavior. [Minimal FM stateful control](MinimalFmCluster.md#initial-stateful-fm-control), [disposal-gated fresh recreation](MinimalFmCluster.md#singleton-lifecycle-completion-and-fresh-recreation), RA model/protocol tests and the 124-case native stream/schema-adapter oracle retaining all prior 116 cases, including all six AddPrimary cases. | Volatile 1/1 Primary lifetimes with actual FM/RA/RAP, independent acknowledged public write/readback and native 10/60-second same-lifetime retry. Explicit fresh recreation follows normal deletion plus original disposal/accounting proof, resetting deactivation/report state and creating empty data under new replica/instance identities. Terminal loss stays nonreusable. Live replacement/adoption, description changes, reconfiguration, FMM and recovery remain staged. No full original-native-handler trace or native FM interoperability claim. |
| C5: DeleteReplica/DeleteReplicaReply | [protocol.rs](../../crates/libs/fube-ra/src/protocol.rs): `DeleteReplica = RemoveInstance` retains native DeleteReplicaMessageBody base/derived scopes; `DeleteReplicaReply = AddInstanceReply` retains native ReplicaReplyMessageBody. Distinct `delete_replica_message`/`decode_delete_replica` and `delete_replica_reply_message`/`decode_delete_replica_reply` use literal actions. [Focused protocol tests](../../crates/libs/fube-ra/tests/protocol.rs) and [native-stream oracle](../../tests/ra_protocol/README.md) add seven cases to all prior 51, including normal force=false volatile 1/1 Primary fields and success/StaleRequest reply values. | Request Actor RA=12/high priority=true/actual FM GenerationHeader; reply Actor FM=11 (FMM=10 schema owner supported)/high priority=true/no mandatory generation. Rust rejects every proper prefix of all five new bodies; native executes two additional truncation rejections. Codec evidence does not execute original handlers, authorize force deletion, recreation/reconfiguration, FMM or recovery, or establish native FM interoperability. Separate [minimal FM composition](MinimalFmCluster.md) validates bounded singleton lifecycle and normal original-Idle destination deletion: semantic reply joins original disposal/accounting for an opened lifetime or distinct applied-Delete absence proof for the unanswered FM Add, independently of Primary pending-remove. No new wire shape or replacement authority is introduced. |
| C6: NodeActivateRequest/Reply, NodeDeactivateRequest/Reply, NodeUpdateServiceRequest/Reply, ServiceTypeEnabled/Disabled and both replies, ReplicaEndpointUpdated/Reply, ReportLoad | [node_control.rs](../../crates/libs/fube-ra/src/protocol/node_control.rs) supplies all thirteen distinct literal-action factories/decoders and complete load closure. [Protocol tests](../../crates/libs/fube-ra/tests/protocol.rs) and [source-stream qualification](../../tests/ra_protocol/README.md#stage-two-node-controlload-and-endpoint-codecs) add 43 independent inputs while retaining every prior case and adapter. | All thirteen native factory defaults are priority=false. FM→RA requests and type-status/endpoint replies retain actual GenerationHeader; RA→FM replies/status/load/endpoint sends do not invent generation. Node replies and endpoint sends preserve FM/FMM codec ownership; status/load send to ordinary FM only. This row qualifies codecs, not complete native handlers/FM parity. Bounded execution is separately implemented with one FT per real Node and multi-FT RA model/store coordination; production remains ordinary FM only. Live endpoint publication is deferred to stage 5. |
| C7: GenerationProposal/Reply, GenerationUpdate/Reject | [generation.rs](../../crates/libs/fube-ra/src/protocol/generation.rs) supplies bodyless proposal, reply `(proposed,current,error:i64)`, update `(fm_service_epoch:Epoch)` and direct GenerationNumber rejection. [Protocol tests](../../crates/libs/fube-ra/tests/protocol.rs) and [native-stream qualification](../../tests/ra_protocol/README.md#generation-handshake-only-codecs) add 15 inputs, two types/four fields, preserving every prior 101 case. | Exact native action/actor/high-priority/default/header asymmetry; correlated proposal context is distinct from one-way Update/Reject. Ordinary FM Update requires its epoch body; only the [explicit FMM route](RustRaPort.md#r6d-live-manager-routing) accepts the bodyless update. C14 separately supplies bounded live-session LFUM completion. GFUMTransfer, full rebuild and recovery remain staged. Update receive-generation progress alone does not advance send generation; upload pending is not LFUM completion. |
| C8: CreateReplica/CreateReplicaReply | [peer.rs](../../crates/libs/fube-ra/src/protocol/peer.rs) retains RAReplicaMessageBody's base/derived scopes and nested ReplicaDeactivationInfo, plus a distinct literal-action reply alias of ReplicaReplyMessageBody. Both builders/decoders carry GenerationHeader. [Protocol tests](../../crates/libs/fube-ra/tests/protocol.rs) and [native-stream qualification](../../tests/ra_protocol/README.md#first-peer-creation-codecs) add eight cases, two types/three fields, retaining all prior 116 cases. | Both Actor RA=12/priority=true, not FM replies. This codec evidence alone does not enable build/copy, quorum, serving, GetLSN, Deactivate or Activate. C9 separately connects bounded FM build orchestration to actual RAP copy. Full original-native-handler/runtime interoperability remains staged. |
| C9: AddReplica/AddReplicaReply | [protocol.rs](../../crates/libs/fube-ra/src/protocol.rs) supplies distinct literal-action factories/decoders over native ReplicaMessageBody/ReplicaReplyMessageBody. [Native-stream qualification](../../tests/ra_protocol/README.md#fm-addreplicareply-codecs) adds seven cases without new schema fields. [Primary peer state](../../crates/libs/fube-ra/src/peer.rs), [bounded FM ledger](../../crates/tools/fube-cluster/src/fm.rs) and actual-process acceptance cover original-session creation, copy, failure, lost replies, removal races and [one explicit fresh replacement](MinimalFmCluster.md#explicit-fresh-idle-replacement) after normal deletion/disposal. | Native metadata F, not a creating FT command. Request RA=12/high priority/actual generation; reply FM=11 (FMM=10 codec owner only)/high priority/no mandatory generation. Ready in the Primary/FM view remains an unconfigured Idle, not an ActiveSecondary. Fixed-generation, one original two-node partition only; broader replacement, reconfiguration, recovery and native-runtime interoperability remain staged. C10 adds bounded FM removal. |
| C10: RemoveReplica/RemoveReplicaReply | Distinct [protocol factories/decoders](../../crates/libs/fube-ra/src/protocol.rs) reuse ReplicaMessageBody/ReplicaReplyMessageBody, not inherited DeleteReplica scopes. [Native-stream qualification](../../tests/ra_protocol/README.md#fm-removereplicareply-codecs) adds eight cases, including the exact original-descriptor echo shared by InCreate and absent-after-abort cleanup. [RA](../../crates/libs/fube-ra/src/peer.rs) and [FM ledger](../../crates/tools/fube-cluster/src/fm.rs) retain frozen removal intent, retry errors and replay successful replies. | Metadata F cannot create an FT. Original pending/failed FM creation completes locally with the exact InBuild descriptor and no RAP; the opened Idle uses RAP cancellation/removal and a Dropped descriptor. Failed Add preserves its error/to-be-dropped obligation and automatically marks pending-remove; only RemoveReplicaReply clears that flag. Lost replies, late CreateReplicaReply/build/AddReplicaReply and original-owner Close/loss cannot fabricate completion or resurrect the Idle. Destination deletion uses the independent bounded C5 path, including registered/pre-registration Opening, known pre-Open registration failure and definitive runtime Open failure with distinct original-owner proofs; other failed/unknown absent-lifetime and down/arbitrary-unknown cleanup, replacement, active membership and native-runtime interoperability remain gated. |
| C11: DoReconfiguration/Reply, Activate/Reply | [Configuration codecs](../../crates/libs/fube-ra/src/protocol/configuration.rs), [bounded RA choreography](../../crates/libs/fube-ra/src/reconfiguration.rs), production Node/Hosting IPC and [same-Primary acceptance](MinimalFmCluster.md#same-primary-active-configuration-stage-5-increment). Native inherited base/derived scopes and complete configuration/reply vectors retain source-stream evidence. | Explicit P/P and I/S upshift, including the disposal-backed successor; real RAP Catchup/secondary update/EndReconfiguration and semantic FM reply, with durable phase barriers and separate previous/current quorum evidence. No primary transfer, arbitrary supersession, GetLSN, FMM, recovery or original-handler/interoperability parity. |
| C12: Deactivate/Reply and healthy configured-Secondary replacement | Native inherited ConfigurationMessageBody plus force/deactivation scope, exact peer factories and [healthy retirement/replacement acceptance](MinimalFmCluster.md#healthy-configured-secondary-retirement-and-replacement). | Healthy original P/P, S/N retirement: two-member previous and singleton current catch-up, real peer Drop/Close and commit before dropped DeactivateReply, final RAP EndReconfiguration/commit and current-only FM reply. Explicit normal Delete plus independent original disposal gates one fresh Idle and reactivation. Force/restart, loss repair, broader supersession and original-handler/interoperability qualification remain gated. |
| C13: planned Primary transfer, GetLSN/Reply and endpoint publication | [Session-only swap state](../../crates/libs/fube-ra/src/swap.rs), native peer DoReconfiguration continuation/GetLSN codecs, real Node/Hosting RAP status/endpoint adapters and [original-process acceptance](MinimalFmCluster.md#healthy-planned-primary-transfer). | Healthy 2/1 and 3/2 P/S, S/P (plus S/S) transfer preserves committed demotion before continuation, timed PC/CC read quorums, history-first selection without failover-only redirection, catch-up, metadata-only Secondary activation and final RAP commit before native FM completion. Repeated/reverse latest-membership transfer includes qualified repaired lifetimes and fences earlier callbacks/requests/replies. Both launchers qualify 2/1 repeats, 3/2 A-B-A-C and post-repair transfer with fresh writes, lost replies, old-writer fencing, unchanged survivors and actual quorum/no-quorum; standalone includes two spare cycles and completed generation rollover. Missing/unknown/uncatchable progress now follows native force Deactivate with invalid history: project the member down to RAP without reducing quorum, commit its volatile Close/DeactivateReply as down/Dropped in CC, then complete with remaining activations and final RAP. Both launchers additionally qualify 3/2 missing-progress handoff and a subsequent explicit static-spare build/removal/admission, including genuine disposal and replacement votes. Shared model/store tests cover former-Primary and unchanged-Secondary closure, unknown/uncatchable progress and failed/unknown commits. Native 30-second endpoint publication and exact ACK remain separate from completion; the progress-query wait independently retains SF's 30-second configurable default. Existing 2/1 coverage retains no failback on new-Primary loss. [R3a](RustRaPort.md#r3a-missing-and-closed-getlsn) distinguishes missing and closed GetLSN targets without granting a read vote. Persisted restart, same-handoff volatile rebuild, other restart-required sizes, swap abort, concurrent transfer-generation/LFUM overlaps and original-handler/interoperability parity remain gated or unqualified. |
| C14: LFUMUpload/LFUMUploadReply | [Native body/factories](../../crates/libs/fube-ra/src/protocol/generation.rs), [queued entity inventory reads](../../crates/libs/fube-ra/src/generation.rs), [current contract/process evidence](MinimalFmCluster.md#live-session-lfum-upload) and [alignment plan](RustRaPort.md#lfum-alignment-plan). Replicated inventory uses the same native wire schema. | Ordinary-FM shared RA generically projects committed replica-store and separate IC roles, with no LFUM lineage allowlist or upload-pending control gate. Independent uploads own fresh read jobs, frozen requests/retries and correlated completion; only a reply matching current receive advances send. Closed/deleted reporting, cleared LSNs and current/previous-Primary rules follow the committed view. Process coverage includes stable/build/admission, two live 3/2 failover/repair cycles and native deactivation of a held repair Secondary. Stale/current upload replies during replica Closing cannot complete Close/deactivation or unfinished repair, dispose held resources or grant a lost replica's vote. The test FM freezes the latest completed membership/fresh identities. Initial/repair configuration and local Secondary completion can precede ACK without changing frozen inventory or finishing final RAP. Copy/build interruption, removal supersession and LFUM overlaps during the separately qualified healthy 2/1 or 3/2 planned swap remain separate qualification. Whole-RA shutdown of accepted snapshot jobs, nonempty NodeUp/initial ReplicaUp reconciliation, FM/FMM rebuild, restart and full original-handler/interoperability evidence remain gated/unqualified. |
| S: common-layer saved state | `GFUMTransfer` is an FMM-to-FMM alternative to the generation proposal reply, not an RA handler. | Do not synthesize a global inventory from the local map. |
| L: retained legacy | No Rust wire implementation asserted; retained current/native legacy behavior must be tested explicitly. | Preserve source-baseline old action definitions/handling versus current ReplicaUp replacement distinctions. |
| C15: configured no-data-loss Primary failover | [Per-replica RA progress/selection](../../crates/libs/fube-ra/src/swap.rs), [FM candidate redirection](../../crates/tools/fube-cluster/src/fm.rs), ChangeConfiguration factories and source-stream fixtures. | Immutable target/minimum; separate PC/CC quorum, history-first selection, selected-member-only LSN report, newer Primary epoch and per-survivor commit accounting. Models qualify differing progress/history; process evidence and remaining limits are [separate](MinimalFmCluster.md#immutable-configured-primary-failover). |
| D: deprecated ChangeConfigurationReply | Native-shaped codec only; the adapter records/logs explicit rejection without an RA state command. | Not a progress/ACK gate or successful no-op. |
| C16: node upgrades and cancellation, partition notifications, ServiceBusy | [Native schemas](../../crates/libs/fube-ra/src/protocol/operations.rs), [RA decisions](RustRaPort.md#r6e-application-and-fabric-upgrades) and [scripted TCP counterparts](../../crates/libs/fube-node/src/control/wire/targets/tests/startup/operations.rs). The native-stream gate also checks the client fault pair separately. | Host download, analysis, validation and install are external actions. Only verified completions progress the RA. `ServiceBusy` has no response. Client queries and health/resource sinks are distinct from FM traffic. |
| G: PartitionNotification source endpoint gap | C16 implements the RA sender and reply processing only. | The native FM counterpart is still not evidenced; a scripted peer is not an FM implementation. |
| Nonboundary / declaration-only names | Explicit CSV classification and exclusion evidence; no invented RA exchange. | Registry/header reconciliation must remain complete. |

The C2 AppHostDown/Close increments preserve the distinction between native ReplicaDown
stage and the dropped wire list. FM returns that dropped report in the
processed list; RA's committed acknowledgment can then send DeleteReplicaReply
for an already closed FT without creating disposal/recovery proof.
The source-pinned [loss guide](MinimalFmCluster.md#unexpected-singleton-app-host-loss)
records the exact FM/RA handlers, default retry and fixed-profile restrictions.
The [graceful Close guide](MinimalFmCluster.md#graceful-singleton-close-reporting)
adds real disposal evidence without treating native ACKs as disposal receipts.
The [normal Drop guide](MinimalFmCluster.md#normal-singleton-drop-reporting) adds
native ReplicaDropped-stage delivery through that same wire action, with
dropped-description ACK and no-relabeling checks.
At stage one, the 14 selected actions, 58 stream cases and 59-type/199-field
closure were unchanged; C6 extends the current oracle as documented above.
The [singleton lifecycle completion](MinimalFmCluster.md#singleton-lifecycle-completion-and-fresh-recreation)
extends the same schemas with Abort/ForceAbort, closed-AddPrimary, native
force Delete/tombstone behavior and disposal-gated fresh recreation. The
additional model/process evidence does not change codec counts or establish
full native handler execution.
The original opened peer Idle now uses the same AppHostDown down-stage/dropped
report and processed-list ACK, followed by closed metadata Delete without RAP.
Only loss observed in the original open peer lifetime, or a normal Close/Drop that
committed from that opened lifetime, gains RA report authority;
FM requires its frozen original Add and exact live destination session/lineage.
Known pending Add can join this loss report, never serving/build success.
The existing immediate-send/30-second retry and 10/60-second metadata Delete
retry preserve loss independently from Primary pending-remove and disposal.
Historical Add replies remain retained while current Idle readiness becomes
lost; no cleanup receipt, recovery or replacement is fabricated.
Actual two-child app-process loss, stale/lost ACK, metadata reply replay and
healthy Primary writes are qualified separately from model/store commit/owner
barriers and native C++ handler execution. See the
[opened destination loss guide](MinimalFmCluster.md#unexpected-opened-destination-app-host-loss).
For normal Close/Drop in flight, native [RA:1144-1181,3903-3924][ra-main] and
[FT:4831-4840,5422-5424,4948-5014][ft] allow volatile AppHostDown to supersede
Close/Drop and ignore its late reply after closure. The Rust RA retains actual
opened-origin Close/Drop lineage only after its intent commit, not for initial Open
or Abort/ForceAbort. Held real provider/service disposal followed by
process loss uses the existing report/ACK/metadata path without a disposal
receipt. Controlled Node/process/Channel acceptance and separate three-stage
commit/race tests add no wire types or native handler execution claim.
Successful normal Close now uses [FT:5472-5511][ft]'s OnReplicaDown path for
the original opened peer Idle as well, without requiring AppHostDown.
Only the matching Applied successful RAP Close records that terminal origin;
failure/initial-Open/other-mode cleanup remains gated. The real runtime's
disposal-before-reply and exact original usage-release proof remain distinct
from ReplicaUp's processed ACK and closed metadata Delete/reply, with no second
RAP Close or release. FM records lost volatile state and preserves independent
Primary removal and no-reuse gates; a retirement sidecar is not replacement
authority in this flow. Held provider/service disposal, actual 30-second
lost-ACK retry, metadata reply replay and stable original proof have controlled
Node/process/Channel coverage, separately from completion/ACK commit tests and
native C++ handler execution.

Normal Drop now extends that original opened-peer profile through
[FT:5472-5544][ft]'s OnDropped path and
`FMMessageState.cpp:99-113`'s ReplicaDropped stage, not ReplicaDown.
Both use ReplicaUp's canonical dropped entry. The existing
[FT:5734-5753][ft] ACK gate requires a dropped description, before or after
the first report; the processed-list ACK and closed metadata Delete/reply do
not replace actual original-runtime disposal/accounting proof or complete
Primary pending-remove. A later Drop cannot supersede an in-flight Close or
relabel its closed Down report. Matching AppHostDown during committed
opened-origin Drop now replaces that pending mode and selects ReplicaDown,
not ReplicaDropped. If successful Drop commits first, later HostDown stays
stale and does not alter its original stage or disposal proof.
Partial disposal and late RAP replies after loss never certify cleanup.
Initial-Open and failed/ForceAbort reporting remain gated.
Intent/loss/ACK commit failures and uncertainty, both race outcomes, real held
provider/service process loss and an actual lost-ACK retry cover this extension.
Intent/completion/ACK commit barriers, both ACK lists,
non-dropped ACK rejection and controlled provider/service disposal/lost-ACK
retry/metadata replay add lifecycle evidence only. See the
[opened destination Drop guide](MinimalFmCluster.md#normal-opened-destination-drop-reporting).

Normal non-force Abort now extends the original opened-peer profile as well.
`ReplicaCloseMode.h` selects RAP Abort (`flags=4`) without ForceAbort's
force-close admission; [FT:4781-4842,5472-5544][ft] preserves native admission
and OnDropped/ReplicaDropped-stage reporting. Node and RA share original
opened-peer lineage checks, rejecting local-only, initial-Open and arbitrary
closed origins. An unavailable runtime cannot turn Abort into forced closure;
closed no-ops cannot relabel a prior report or certify disposal.
Matching Applied RAP success and exact original usage release precede report
work; actual original-runtime Abort/final-release proof stays independent of
the processed ACK/closed metadata Delete and Primary pending-remove.
Strict dropped-description ACKs, both ACK lists, intent/completion/ACK commit
barriers and controlled real provider/service Abort disposal/lost-ACK retry/
metadata replay extend lifecycle evidence, not wire schemas or native handler
qualification. HostDown during Abort, failed/ForceAbort reporting and
broader replacement remain gated. See the
[opened destination Abort guide](MinimalFmCluster.md#normal-opened-destination-abort-reporting).

The [complete original-session Delete subprofile](MinimalFmCluster.md#complete-original-session-destination-delete-contract)
now covers normal/force Delete of the original opening, closing, closed, failed,
absent or lost Idle. [RA:777-834][ra-main] selects Delete for closed FTs and
Obliterate for open force; [FT:4781-4842,4916-5070][ft] supplies wait/supersession,
no-registration completion and exact original-host termination.
`FMMessageState.cpp:99-113,148-176,336-342` keeps deleted FTs at stage None:
Delete-error ForceAbort and loss during normal Delete cannot leave a synthetic
report obligation. Closed Delete retries reply without another RAP call.
Metadata success still joins distinct original disposal, absence, cancellation,
known failure or positive owned-process-loss evidence. Historical applied facts
survive later app exit, never Node-owner adoption; unproved metadata and owner
loss remain incomplete/unknown. Host loss is not graceful disposal and no
Delete outcome authorizes replacement or clears Primary pending-remove.
Model/store and original process/Channel matrices qualify these bounded paths,
including held disposal, force supersession, no-runtime force, proof conflicts,
commit uncertainty and reply replay. The codec oracle remains 139 cases;
native C++ handlers, full FM/Federation interop, recovery and broader profiles
are separate qualification.

### Stage-two native codec contracts and execution boundary

The pinned [RSMessage.cpp:52–55,111–112,130,210–219][registry] initializers use
ordinary factory defaults for all thirteen C6 actions, not the high-priority
defaults of AddPrimary/DeleteReplica. Node activation/deactivation requests
serialize signed sequence then embedded `isFromFmm`; their separate native
request/reply classes are all extracted, even where Rust reuses an identical
wire shape. Service update retains the full ServiceDescription request and
the `(serviceName, uint64 serviceInstance, uint64 serviceUpdateVersion)` reply.
Enabled/disabled bodies retain multiple full ServiceTypeIdentifiers and uint64
sequence, while their replies contain only sequence.

Actual request GenerationHeaders are added by
[NodeCache.cpp:1915–1923][node-cache],
[DeactivateNodesContext.cpp:366–379][deactivate-context] and
[UpdateServiceContext.cpp:99–110][update-context]. Status replies add
`(FM.Generation, isMaster_)` at [FailoverManager.cpp:2457–2465][fm].
Endpoint replies use [SendMessageAction.cpp:28–47,239–245][fm-send].
The RA send paths [FMTransport:28–63,118–135][fm-transport],
[ServiceTypeUpdateProcessor:236–258][service-update] and
[ReconfigurationAgent:3719–3725][ra-main] add no invented generation.
Owner-capable node replies/endpoint sends support FM/FMM as wire contracts,
but the bounded execution profile does not enable FMM.

The complete ReportLoad graph preserves legacy `reports_`, modern
`reportsNew_` and primitive StopwatchTime `senderTime_`. ReportLoadInfo's
`isStateful_` and LoadOrMoveCostDescription's `isReset_` are deliberately
**absent** from their native field macros. `NodeLoads` retains the native map's
ArrayPair scope, raw 16-byte NodeId key and object-array LoadMetricStats value;
stats preserve both doubles, unsigned value/count and signed primitive time.
Empty, combined legacy/modern, legacy-only and modern-only roots are qualified.
Production may emit an empty legacy vector without deleting its wire schema.

The 43 new inputs cover initialized empty/nondefault roots for every new
action, all literal actions, negative/high-bit activation sequences, FM/FMM
headers/owners, multiple types, legacy metrics and modern node-map stats.
Rust compares decoded fields and production factories against native-produced
headers/body values, writes independently constructed bodies and the actual
native stream re-decodes them. Native constructors with unspecified scalars
are explicitly initialized; deterministic Rust defaults are not native
empty-constructor guarantees. The previous 58 inputs, 59 types/199 fields,
62 bundle files and eleven native rejection cases remain preserved.

**Live `ReplicaEndpointUpdated` publication is deferred to stage 5**, not
implemented as an immediate serving acknowledgment. Pinned
[EndpointPublishState.cpp:130–155][endpoint-state] derives its timeout from
current reconfiguration duration and asserts publication pending requires
active reconfiguration. Codec/owner coverage alone cannot establish those
state-machine preconditions. The bounded production choice is one FT per real
Node; multi-FT RA model/store coordination is separate execution evidence.
No full original-native-handler trace, deployed native FM interoperability or
unbounded cluster capability is claimed here.

Offline catalog integrity tests live in
[`test_ra_catalog.py`](../../tests/offline/cluster/test_ra_catalog.py).
They run without native source. The explicit `audit_source(native_path)` also
reconciles all initialized actions, header declarations and RA metadata against
the exact pinned checkout; it does not build native code.

### Partition commands and reconfiguration

| Actions; actor; direction | Actual sender → receiver; metadata; schema | Semantic completion, preconditions, retry; native tests; status |
|---|---|---|
| `AddInstance`; RA; FM→RA. `AddInstanceReply`; FM*; RA→FM | [fm/SendMessageAction.cpp:125–131][fm-send], [fm/Replica.cpp:632–649][fm-replica] → [ra/MessageHandler.cpp:475–485][handler], [ReconfigurationAgent.cpp:1639–1724][ra-main]; FC; `ReplicaMessageBody`. Reverse: RA :894–902,1645–1719 → [FM:960–967][fm], [fm/FailoverUnitMessageProcessor.cpp:22–43][fm-processor]; `ReplicaReplyMessageBody`; —. | Stateless InBuild work generated by [PendingTask.cpp:180–201][pending]; throttled retry [Replica.cpp:661–667][fm-replica]. Actual success means runtime open completed or identical ready instance already exists, not request admission/store insertion. Detailed decision table below. Tests [Test.StateMachine.cpp:3552–3605,5529–5538,6836,7195–7197][ra-tests], [AddFailoverUnitChecks:95–115][add-check-tests], [FM StateMachineTask.Test.cpp:474][fm-tests]. **C1**. |
| `RemoveInstance`; RA; FM→RA. `RemoveInstanceReply`; FM*; RA→FM | [fm/SendMessageAction.cpp:135–150][fm-send] → [MessageHandler.cpp:486–496][handler], [RA:1726–1729,777–829][ra-main]; FC; `DeleteReplicaMessageBody` (not bare ReplicaMessageBody). Reverse [RA:698–706][ra-main] → [FM:961][fm], [fm-task:151–154][fm-task]; `ReplicaReplyMessageBody`. | Closed identity/epoch update precedes own guards; lower instance accepted. Closed always Delete, open force Obliterate; captured Delete completion selects RemoveInstanceReply, not generic force success. [PendingTask.cpp:38–45,184–195][pending] retries until removal. Actual stateless removal [Close:367–384][close-tests]; shared helper [DeleteReplica:214–275,347–415][delete-tests] includes misleadingly named nonforce DeleteReplica inputs. [Port mappings](RaStatelessRemoval.md). **C2**; complete lifecycle/runtime remains staged. |
| `AddPrimary`; RA; FM/FMM→RA. `AddPrimaryReply`; FM*; RA→owner | [fm-send:163–169][fm-send] → [handler:497–507][handler], [RA:1731–1821][ra-main]; FC; `ReplicaMessageBody`. Reverse [RA:906–917,1771–1819][ra-main] → [FM:963][fm], [fm-processor:46–62][fm-processor]; `ReplicaReplyMessageBody`. | Persisted FM replica rebuild may require TryDropFMReplica; create uses Primary role and empty replica deactivation info. Ready duplicate replies; newer requested replica closes old local replica first; closed/stale handling includes dropped report. FM requires creating-primary, up and matching node instance. PendingTask :165–175 retries. Tests [Rebuild:188–217][rebuild-tests], [ReplicaLifecycle:1342][lifecycle-tests]. **C4** for the volatile singleton profile, including closed/stale reporting and explicitly requested fresh lifetimes after normal deletion/disposal proof. Persisted rebuild, live replacement/adoption, FMM and broader choreography remain staged. |
| `AddReplica`; RA; FM→primary RA. `AddReplicaReply`; FM*; primary RA→owner | [fm-send:173–179][fm-send] → [handler:508–518][handler], [RA:1823–2051][ra-main]; F; `ReplicaMessageBody`. Reverse [RA:1893,2905,2935,4089][ra-main], [FailoverUnit.cpp:1345–1352][ft] → [FM:962][fm], [fm-processor:64–89][fm-processor]; `ReplicaReplyMessageBody`. | Equal epoch; local primary/allowed swap build, open/up and remote replica incarnation/state gates. Primary first sends CreateReplica to peer, then RAP build; build/activation completion controls FM reply. FM only completes an up InBuild replica with reconfiguration primary available; failures can drop replica. Tests [Reconfiguration:61–117][reconfiguration-tests], [ReplicaLifecycle:1342][lifecycle-tests]. **C9** selects codecs and original volatile Idle build; secondary/reconfiguration/replacement branches remain staged. |
| `RemoveReplica`; RA; FM→primary RA. `RemoveReplicaReply`; FM*; primary RA→owner | [fm-send:183–189][fm-send] → [handler:519–529][handler], [RA:2044–2140,3098–3135][ra-main]; F; `ReplicaMessageBody`. Reverse [RA:2077,2103,2137,4148][ra-main] → [FM:964][fm], [fm-processor:201–214][fm-processor]; `ReplicaReplyMessageBody`. | Equal epoch and primary/local-open checks; removes remote idle replica from primary/replicator, **not** synonym for deleting that replica on its node. InCreate and absent-after-abort cleanup echo FM's original descriptor without RAP; opened/up uses RAP removal. PendingTask :124–130 retries pending removals. **C10** selects original pending/failed creation and opened-Idle removal; native down/arbitrary-not-found/reconfiguration branches remain gated. |
| `DeleteReplica`; RA; FM/FMM→replica RA. `DeleteReplicaReply`; FM*; RA→owner | [fm-send:193–217][fm-send] → [handler:541–551][handler], [RA:2239–2242,776–834][ra-main]; FC; `DeleteReplicaMessageBody`. Reverse [RA:696–709][ra-main] → [FM:965][fm], [fm-task:167–170,207][fm-task], [fm-processor:224–255][fm-processor]; `ReplicaReplyMessageBody`. | Tombstone creation, own replica ID, force/epoch behavior; force uses Obliterate, normal uses Delete. Closed stale state still updates identity according to UpdateInstanceForClosedReplica. Reply can be processed when FM FT absent. Tests [DeleteReplica][delete-tests], [Close:346–350][close-tests]. **C5** distinct codec evidence plus bounded singleton normal/force and missing/closed tombstone semantics, and normal opened/opening/never-created original-Idle destination deletion independent of pending-remove. Physical disposal, pre-Open cancellation and zero-history absence have distinct original-owner proof joins. Force host termination has no graceful disposal/reuse proof; fresh singleton recreation requires verified normal deletion, while peer replacement remains gated. Reconfiguration, FMM and recovery remain excluded. Original-handler execution remains separate qualification. |
| `DoReconfiguration`; RA; **FM/FMM→RA and old-primary RA→new-primary RA**. `DoReconfigurationReply`; FM*; RA→owner | FM [fm-send:153–159][fm-send]; peer [RA:3435–3451][ra-main], [FT:3497–3541][ft] → [handler:530–540][handler], [RA:2142–2238][ra-main]; FC; **`DoReconfigurationMessageBody : ConfigurationMessageBody`**. Reverse [FT:3487–3495][ft] → [FM:974–976][fm], [fm-task:187–190][fm-task]; `ConfigurationReplyMessageBody`. | Peer swap continuation carries phase0Duration, full FT/config/service fields. Closed/missing FT becomes tombstone and reports dropped, not a successful live replica. Open must actually have local replica and matching incarnation. FT phase algorithms drive reply after completion; peer continuation does **not** redirect final reply to peer. Retry [FT:3710–3791][ft]; tests [DoReconfiguration:41–169][doreconfig-tests], [Reconfiguration:61–117][reconfiguration-tests]. **C11** enables only the ordinary-FM unchanged-Primary 1-to-2 configuration; peer swap, FMM, missing/closed and broader reconfiguration remain staged. Preserve both actual directions. |
| `ChangeConfiguration`; FM*; RA→owner. `ChangeConfigurationReply`; RA; owner→RA | [FT:3457–3468][ft] → [FM:969–972][fm], [fm-task:179–182][fm-task], [fm-processor:531–662][fm-processor]; `ConfigurationMessageBody`. Reverse [fm-send:229–236][fm-send]; `FailoverUnitReplyMessageBody`; **D** at [metadata:46][metadata], rejected [handler:161–165][handler]. | Request reports candidate/configuration information, processed only in suitable reconfiguration/source state by FM; ChangeConfigurationReply is **not** an RA progress gate in this baseline. C15 implements bounded candidate reporting/new-epoch routing and explicitly records deprecated-reply rejection. Tests [DoReconfiguration:137–154,221][doreconfig-tests]. **C15 / D**. |
| `DatalossReport`; FM*; RA→owner; no dedicated reply action | [FT:2968–3089,3470–3484,4138–4151][ft] → [FM:969–972][fm], [fm-task:175–178][fm-task], [fm-processor:663–end][fm-processor]; `ConfigurationMessageBody`; —. | [R4b](RustRaPort.md#r4b-phase-1-data-loss-reporting): unresolved read-quorum loss after all required replies. Carries FT, CC members with PC roles cleared, and service. High priority, no generation header. [FT:3774][ft] retries until the data-loss version advances. Neither a write nor a generic fault acknowledgment is a declaration. FM policy stays external. |
| `ServiceBusy`; RA; FM/FMM→RA; no semantic reply | [fm/FailoverUnitJobQueue.cpp:42–56][busy] → [metadata:49][metadata], [handler:316–319][handler]; N; **empty** body. | Queue-throttled FM notification. **C16** preserves the native no-op, not a substitute for any command reply. |

### Replica reporting and retained old actions

| Actions; actor/direction | Actual sender → receiver; metadata; schemas | Completion/retry/owner semantics; native test/status |
|---|---|---|
| `ReplicaUp`; FM*; RA→FM/FMM. `ReplicaUpReply`; RA; owner→RA | [Communication.FMMessageBuilder.cpp:22–40,75–87][fm-builder], [Node.PendingReplicaUploadStateProcessor.cpp:124–135][upload-processor], [FT:4739][ft] → [fm/CommonJobQueue.cpp:35–38][fm-queue], [FM:2328–2337][fm], [ReplicasUpdateOperation.cpp:144–201,343–421][replicas-update]. Reverse :410–421 → [handler:262–265][handler], [RA:3287–3408][ra-main]; NC. **Both use `ReplicaUpMessageBody`**. | Carries normal **and dropped** `vector<FailoverUnitInfo>`, last flag, FM/FMM flag. Reply lists are per-FT semantic processing/deletion instructions, not merely echoed received IDs. FM validates owner vs FM-service FT, waits for NodeUp incarnation, commits final node ReplicaUploaded before last=true reply. RA handles both lists and only acknowledges last after all entity work succeeds and RA is open. Retried by FMMessageRetry plus pending-upload processor. Tests [ReplicaUpReply:208–309][replicaup-tests], [LastReplicaUp:296–456][last-tests], [ReplicaUploadAcknowledgement:164][ack-tests]. **C2** for codecs and one-FT non-last removal reporting/ack; [R6b](RustRaPort.md#r6b-independent-node-registration-and-initial-uploads) for independent initial uploads of closed volatile inventory, not live FMM execution. |
| `ReplicaEndpointUpdated`; FM*; RA→owner. `ReplicaEndpointUpdatedReply`; RA; owner→RA | [fm-builder:38–39][fm-builder] → [FM:955–958][fm], [fm-task:139–142][fm-task], [fm-processor:310–358][fm-processor]. Reply [fm-send:239–245][fm-send] → [handler:552–562][handler], [RA:1630–1637][ra-main]; F. `ReplicaMessageBody` / `ReplicaReplyMessageBody`. | Endpoint-publish state and incarnation/epoch gates; reply stops the corresponding endpoint publication stage, not all FT work. Tests [EndpointPublish][endpoint-tests]. **C6 codecs and C13 bounded planned-swap publication**, requiring active reconfiguration. |
| `ReplicaDropped`; FM*; legacy RA→owner. `ReplicaDroppedReply`; RA; owner→legacy RA | Retained FM receive [FM:955–958][fm], [fm-task:113–114,135–138][fm-task], [fm-processor:269–308][fm-processor]; `ReplicaMessageBody`. Reply [fm-send:220–227][fm-send]; `ReplicaReplyMessageBody`. **No direct current RA sender** of this action found; `SendReplicaDroppedMessage` directly constructs **ReplicaUp** with a dropped FT list ([FT:4720–4742][ft]); pending FM retry stages also use the ReplicaUp builder. **No RA metadata/dispatch for ReplicaDroppedReply**, despite residual [RA:1601–1612][ra-main] processor. | Keep distinction: current dropped reporting uses dropped entries inside ReplicaUp, not this old action. Native FM missing-FT behavior is retained. Incoming legacy reply is unknown to current RA and rejected rather than processed by residual method. **L**, not declared `Deprecated` by native metadata. Current semantic replacement tests [ReplicaUpReply:233–250][replicaup-tests]. |
| `ReplicaDown`; FM*; legacy RA→owner. `ReplicaDownReply`; RA; owner→legacy RA | Retained FM receive [fm-queue:39–42][fm-queue], [FM:2340–2351][fm]; `ReplicaListMessageBody`. Reply [fm/ReplicaDownOperation.cpp:126–137][down-operation]; `ReplicaListMessageBody`. No current direct RA sender/receive metadata found; builder [fm-builder:29–35][fm-builder] routes down stage through ReplicaUp. | Do not label the symbolic FMMessageStage::ReplicaDown or scenario helper `ProcessReplicaDownReply` as a wire action: current replies arrive as ReplicaUpReply. **L**, not native Deprecated metadata. Current tests [ReplicaUpReply:252–309][replicaup-tests]. |

ReplicaUp **owner/flag nuances are source-specific**: batched builder and
empty-final sender populate isFromFMM from target owner
([fm-builder:85–86][fm-builder], [upload-processor:133–134][upload-processor]).
The direct `SendReplicaDroppedMessage` helper instead constructs
`(empty normal list, dropped list, false, false)` at [FT:4735][ft], while its
TransportUtility still routes to the FT owner. This is the actual pinned
constructor behavior, not an implied license to normalize every send site.
The receive side's pending-stage termination is also semantic:
[FT:5734–5788][ft] requires Dropped state to clear dropped stage, down state
and applicable instance checks to clear down stage, and exact instance to
clear up stage. A delayed “up” reply cannot clear a newer down/dropped stage.

### Required RA–RA lifecycle (not Federation membership)

All eight explicitly registered peer actions have Actor **RA**, default high
priority=true, and the per-owner send GenerationHeader supplied by
SendMessageToRAAction. The same entity job/FTFailover checks apply to them.
They exchange **replica reliability state**, independently of the transport
used to deliver them. The ninth peer direction, `DoReconfiguration` swap
continuation, is already included above.

#### First peer creation: codec and completion boundary

Only CreateReplica/CreateReplicaReply are selected (`C8`); the other six peer
factories remain unselected. The wire gate has 124 inputs, 77 types/240 fields,
128 bundle files and 34 native truncation rejections. Every preceding
generation/stage-two fixture is retained unchanged.

[RAReplicaMessageBody.h:10–34][ra-replica-body] inherits ReplicaMessageBody's
`(FailoverUnit, Replica, Service)` scope, then adds a **nested** deactivation
object in its next scope. [ReplicaDeactivationInfo.h:44,63–64][deactivation-info]
writes `(Epoch deactivationEpoch_, int64 catchupLSN_)`; Epoch order is
configuration then data loss. Native [default construction calls Clear:15–17,54–58][deactivation-info-impl]:
zero InvalidEpoch and catchupLSN=-1, not a synthesized valid epoch or zero LSN.
The public Rust API is `CreateReplica { replica: Derived<AddInstance>,
deactivation: ReplicaDeactivationInfo { epoch, catchup_lsn } }`, constructed by
`CreateReplica::new(body, info)`. Its private Serde wire adapter deliberately
writes `Inline<AddInstance>` followed by
`Derived<CreateReplicaOptions { info: ReplicaDeactivationInfo }>`. Deriving
Serde directly on the public shape would move the scope boundary onto the base
instead of the info; flattening the info would also change native shape.

The reply is `CreateReplicaReply = AddInstanceReply` with literal peer action,
not AddPrimaryReply or AddReplicaReply. Both peer builders take
`(&body, &GenerationHeader)`; both decoders return `(body, GenerationHeader)`.
Native [RA:3453–3468,3504–3528][ra-main] routes requests and semantic replies
through the same SendMessageToRAAction. Its per-owner **send** generation is
mandatory in both directions. No missing-header fallback, actor FM/FMM
rewrite or reply-generation omission is borrowed from the FM reply helpers.
Both owner flags are preserved by the codec without enabling FMM execution.

The source metadata is CreateReplica **FC** and CreateReplicaReply **F**
([metadata:78,82][metadata]), both process-during-node-close=false and
FTFailover-staleness checked. Pending Open/Close does not admit ordinary peer
traffic. Creating an entry, accepting a transport context or emitting an Open
request is not semantic creation completion.

Native [FT:5250–5370][ft] completes actual RAP Open first: Idle becomes
**InBuild=1**, not Ready; OpenPending clears, local open becomes true, and
service/replication endpoints are updated. [RA:887–931][ra-main] then returns
CreateReplicaReply to the recorded sender. Initial creation carries the
Primary's deactivation epoch/catchup LSN (fresh Primary commonly CC epoch/0);
the codec preserves arbitrary signed values without converting primary epochs.
[FT:330–346][ft] accepts the actual opened package version, even if different
from requested. A version equality policy is not implied by the native schema.

The complete native Primary receiver [RA:2851–2939][ra-main] immediately starts
RAP build after successful creation, and later sends AddReplicaReply to FM.
That is an explicitly **excluded continuation** in this first increment:
CreateReplicaReply is not AddReplicaReply, a build/copy receipt, quorum
admission or serving permission. C9 now implements that bounded FM continuation
separately, without broadening the original C8 codec claim. The native-stream/schema-adapter evidence
executes neither that handler nor a production Federation session.

#### Bounded FM-driven Idle build

`Cluster::add_idle_replica()` sends native AddReplica to the original Primary.
RA publishes its original request before peer CreateReplica, then its actual
Open observation/build obligation before RAP BuildIdleReplica. Only matching RAP
success sets the Primary-side Idle description Ready and sends AddReplicaReply;
the destination still reports Idle/InBuild, denied access and no service endpoint.
FM requires that native reply, not child telemetry or a frame-write receipt.

Equal original FT epoch, normal FM/generation and remote incarnation are required.
FM retries the frozen AddReplica on the native 10/60-second action cadence.
Pending create retries resend CreateReplica; pending/failed build retries use
the existing RAP path and nonterminal retry cleanup. Ready duplicates resend
the same AddReplicaReply without another build or local Open. Native Create
failure returns an error reply; ordinary RAP build errors do not finish FM add.
The bounded profile retains failed creation's original observation for error
replay and required FM removal, rather than authorizing fresh replacement.

Close/removal fences late build completion and queued FM success replies.
Local explicit removal cancels the FM add obligation before any later reply can
mark it Ready; cancellation is not a RemoveReplicaReply or destination disposal.
FM creation errors automatically mark original pending-remove/to-be-dropped,
retaining the failed Add outcome independently of Primary-side cleanup.
Source-baseline serializer receipts and native-free real-process acceptance do
not qualify full native handlers, Federation or recovery.

#### Bounded FM-driven Idle removal

`Cluster::remove_idle_replica_via_fm()` sends RemoveReplica to the original
Primary for its original pending/failed FM creation or an opened manual/FM-owned Idle.
The original request is frozen and retried on the native 10/60-second cadence.
After Open, RA publishes InDrop intent before dispatching RAP removal, cancelling an
in-flight build first and retaining ordinary errors for retry. Terminal success
emits RemoveReplicaReply with the RAP Dropped descriptor. A duplicate request
after removal [echoes its incoming descriptor](RustRaPort.md#r26-idempotent-idle-removal)
without another user removal. RA retains a session-only incarnation tombstone
as evidence rather than authorizing replacement.

Only the matching original Primary/FT/remote-incarnation success clears FM's
pending-remove obligation ([fm-processor:201–214][fm-processor]). Diagnostic RAP
success or a transport ACK is insufficient. Removal cancels any FM add obligation
and fences late build/AddReplicaReply, including queued outbound success. An
unresolved removal becomes unknown on original-session loss; no reconnect or
recovery follows. For post-Open removal, the destination remains Idle/InBuild with copied data,
registration and usage intact. No DeleteReplica or active-configuration
completion is implied. Arbitrary-unknown/down cleanup, replacement
and reconfiguration remain gated.

Before the Primary accepts CreateReplicaReply, native
[RA:2092–2106][ra-main] completes InCreate removal locally and echoes FM's
exact InBuild=1/empty-endpoint descriptor without an InDrop transition or RAP
call. The bounded original FM request is required; a session-only tombstone
fences late CreateReplicaReply success/error and build completion. This means
creation bookkeeping was cancelled, not that the destination never opened.
An already dispatched CreateReplica can Open before or after cancellation;
the original destination remains owned until explicit cleanup or shutdown.
If Open wins at the Primary, the existing RAP branch applies instead.
FM accepts success for the matching pending lifetime. The original-session
profile labels an InBuild echo `completion=creation_cancelled`; that wire
shape alone does not establish whether RAP previously removed an Idle.

An original CreateReplicaReply error aborts creation in
[RA:2898–2910][ra-main], removing its native entry through AbortAddIdleReplica
([FT:348–352][ft]). The bounded RA retains a failed observation/tombstone for
error replay and original-incarnation fencing, not live creation authority.
FM follows [fm-processor:64–89][fm-processor]: preserve the Add error,
mark to-be-dropped and freeze pending-remove. Its RemoveReplica uses the original
FM descriptor; failed reply endpoints/state/version do not redefine that request.
The absent-replica branch [RA:2070–2080][ra-main] echoes it without RAP.
Only the exact semantic reply clears pending-remove and reports
`completion=failed_creation_retired`; the Add stays failed and
`destination_cleanup_required` remains true. Original-session loss leaves unknown
instead of granting recovery, replacement or disposal. Destination DeleteReplica
is a separate original-opened-Idle path, not completion of this removal.
Other failed/unknown absent-lifetime cleanup and ApplicationInstanceDeleted-driven application/service
deletion remain gated.
The existing echo codec fixture covers this identical wire shape; separate
controlled-peer/native-free process tests qualify the failure/removal sequence.

For an already-opened original abandoned destination,
`Cluster::delete_idle_replica_via_fm()` uses the existing C5 inherited bodies
with force=false. Native PendingTask :124-157 schedules it independently of
Primary pending-remove; DeleteReplicaReply processes dropped/deleted metadata,
not RemoveReplicaReply's independent flag. RA uses IsStateful (not initial
Primary ownership) to select DeleteReplicaReply after committed normal Delete.
Its exact original disposal/committed-Close/usage-release receipt remains a
separate input. Only both complete cleanup; neither grants peer recreation.
Real application-process/Channel tests hold provider/service disposal, replay a
lost Delete reply, preserve pending-remove until its own reply and reject
late-creation/build resurrection. No new codec shape or native C++ handler trace
is claimed.

For the original unanswered FM Add whose destination has no FT, the same C5
path commits a native missing-FT deleted tombstone without lookup or RAP.
TryCreateFailoverUnit [RA:4279–4293][ra-main] constructs from ID/consistency/service
([FT:49–73][ft]); UpdateInstanceForClosedReplica [FT:366–391][ft] installs the
identity/epoch. The reply retains constructor-default previous epoch and zero
target/minimum, not FM's 1/1 Add description, plus native None/Dropped/down metadata.
A separate original-node applied-Delete absence sidecar certifies zero Open/Close
history, no usage/runtime and drained committed state. Only its join with the
matching semantic reply reports `completion=never_created`; `disposed=false`
and no runtime retirement receipt remain explicit. Native closed/equal-instance
Create [RA:2283–2323][ra-main] cannot open it; locally deleted metadata suppresses
the dropped report [FT:4015–4037,4720–4738][ft]. Actual original app/Channel tests
lose/replay Delete, deliver held late Create and preserve a writable Primary with
zero destination Open/acquisition. Production child-adapter/sidecar acceptance
also completes Delete before original peer binding and independent Remove reply.
Registered in-flight original Idle Open also uses normal C5 Delete, after
committed registration/usage ownership. [FT:4916–5028][ft] clears Open-pending
and starts Close; [RA:3782–3828][ra-main] ignores its late Open reply.
`ra/ReconfigurationAgentProxy.cpp:451–568` cancels incompatible work without
acknowledging Close until the old operation drains and RA retries.
The existing runtime retains a cancelled Open's returned control for
replicator-before-service Abort through public interfaces. The native
DeleteReplicaReply still joins genuine original-runtime/committed-Close/usage
release proof; frozen admission forbids never-created fallback on retry.
Real held Open, provider/service disposal, native Close retry, lost-reply replay,
late traffic and original child-adapter tests cover this branch without new
wire types, native C++ execution or interoperability claims.
Pre-registration original Opening uses [FT:4980–5028][ft]'s immediate Close
without ServiceTypeRegistration, retaining the created 1/1 FT description.
Late lookup results release their exact unused registration/usage offers without
RuntimeOpen. A separate original-node `pre-open-cancellation.json` receipt
binds actual creation and applied Delete lineage, and publishes only after all
lookup/acquisition work drains with no runtime route. Its native reply join
reports `pre_open_cancelled`, never runtime disposal or zero-history absence.
Observed target admission remains frozen on retry; registration winning a race
still requires genuine disposal. Held actual acquired lookup ownership after
the native reply, late registration/traffic, commit barriers, reply replay and
real child adapters qualify these source-derived semantics, not native handler
execution or a new wire schema.
Known pre-Open registration failure now uses closed Delete
([FT:5212–5235,5610–5657][ft], [RA:777–834][ra-main]).
Its original native error is retained only before runtime/usage adoption;
later registration failure after runtime loss does not qualify.
Distinct applied failure/creation/lookup and Delete command/ticket lineage,
original-owner liveness and drained local accounting are carried in
`failed-registration-deletion.json`. FM freezes/matches the failed Add error
and joins the receipt with the canonical native reply, reporting
`failed_registration`, never disposal, cancellation or missing-FT absence.
Deleted metadata suppresses only the corresponding failed-create report
placeholder. Actual owned-Node/production-adapter/process/Channel acceptance
uses the native dynamic registration Drop=1 threshold for qualification,
without changing production defaults or adding a child policy-control feature.
Terminal runtime Open failure follows [FT:5212-5235][ft]: RAP has already
closed the failed lifetime, so the subsequent closed Delete issues no RAP Close.
The original Node separately captures the error reply after actual Abort/final
release, its Applied terminal failure, exact original lookup/acquisition release
and Applied Delete. Drained original ownership produces
`failed-open-deletion.json`, not a successful-Close receipt or no-runtime proof.
FM freezes the failed Add error and joins that proof with DeleteReplicaReply,
reporting `failed_open` with genuine disposal while retaining the Add failure
and independent Primary pending-remove. Held provider/service disposal and
actual process/Channel acceptance use the existing dynamic Open Drop=1 policy
for qualification only; production defaults remain unchanged.
The complete original-session Delete contract above now includes closing/closed/
lost and explicit force paths. Unproved ownership and foreign/later incarnations
never become absence or disposal; general reporting, broader replacement and recovery
remain separate gates. Trusted-local cleanup/loss DTOs add no wire shape or
native C++ handler qualification.

The separate [explicit fresh-Idle replacement](MinimalFmCluster.md#explicit-fresh-idle-replacement)
reuses these action codecs for one newer incarnation after successful original
FM build, Primary RemoveReplicaReply and normal destination Delete joined with
genuine disposal. Native `fm/FailoverUnit.cpp:718-739`, `fm/Replica.cpp:555-585`,
[RA:1855-2038,2244-2324,4094-4148][ra-main] and [FT:315-363][ft]
define placement reuse, closed-newer creation and completed Primary removal.
Both original sessions remain live; destination-local physical/drain admission
is independent from native metadata completion. Stale predecessor FM/peer/RAP
traffic cannot complete or delete the successor, and original results/proof are
retained. Real copy/continuing ACKs leave the successor Idle/non-serving.
No new wire action, active configuration, host-loss replacement, restart or
native handler/interoperability evidence is introduced.

| Actions and actual direction | Sender → receiver; metadata; schema | Preconditions, semantic completion and retry; native tests; status |
|---|---|---|
| `CreateReplica`; primary/old-primary RA→remote replica RA. `CreateReplicaReply`; remote RA→requesting RA | [FT:2437–2480][ft] chooses an up, InCreate, remote configuration replica while local is Primary or swapping out; [RA:3453–3468][ra-main] builds request → [handler:565–575][handler], [RA:2245–2423][ra-main]; **FC**; `RAReplicaMessageBody` (ReplicaMessageBody base + DI). Reply [RA:918–929,2260,2314,2408][ra-main] → [handler:611–621][handler], [RA:2851–2939][ra-main]; **F**; `ReplicaReplyMessageBody`. | Upgrade/deactivation admission check may reject as RANotReadyForUse or silently defer upgrading node; local newer replica closes old first, closed equal/older instance reports dropped/StaleRequest; allowed requested role Idle/Secondary. Creates locally as Idle, records requesting FromInstance for eventual reply; primary-epoch change may require restart/drop and rebuilding. Ready duplicate may reply immediately; initial reply follows actual open. On primary, require open local Primary/allowed swap build, up/exact remote instance. Native success advances InCreate→InBuild and triggers RAP build; **CreateReplicaReply is not AddReplicaReply**. Failure is sent to FM for idle add and aborts creation. [FT:3710–3720,2437–2506][ft] retries lifecycle while state remains pending. Tests [ReplicaLifecycle:1342][lifecycle-tests], [Rebuild:219–248][rebuild-tests], [Reconfiguration:61–117][reconfiguration-tests]. **C8** selects codecs/Idle-open boundary. [R3d](RustRaPort.md#r3d-primary-changes-during-creation-and-activation) distinguishes same-Primary replay from volatile Drop; persisted Restart remains staged. |
| `GetLSN`; primary-candidate RA→other replica RA. `GetLSNReply`; replica RA→requesting RA | [FT:2204–2268][ft] phase1 send, [RA:3418–3433][ra-main] generic request helper → [handler:576–586][handler], [RA:2425–2492][ra-main]; **FC**; `ReplicaMessageBody`. Reply [RA:3541–3577][ra-main] normal/not-found helper and :2476–2484 closed base-only variant → [handler:622–632][handler], [RA:2942–2957][ra-main], [FT:519–645][ft]; **F**; `GetLSNReplyMessageBody : ReplicaReplyMessageBody` (closed variant base only). | Missing FT returns **NotFound without durable FT insert**, despite creating empty entry permission. Closed same replica replies Success+Dropped using **requested instance**, not newer local instance, for older-peer compatibility; closed different replica returns NotFound. Open replica updates epoch/PC as needed, records FromInstance and asks RAP status. Reply accepted only Success/NotFound, local open/not-closing, phase1, known replica RAReplyPending and exact instance. NotFound marks unknown LSN; Dropped updates durable dropped state; otherwise deactivation epoch/catchup progress used. Phase1 quorum/LSN selection drives continuation, not a generic ack. Retry via pending message stage until phase progress clears it. Tests [Test.StateMachine.GetLsn.cpp:110–189][getlsn-tests], [GetLSNReply.cpp:70–90][getlsn-reply-tests]. **S**. |
| `Deactivate`; coordinating primary/old-primary RA→other replica RA. `DeactivateReply`; other RA→requesting RA | [FT:2409–2434,2566–2593,2649–2700][ft] (deactivation-info update, forced restart, phase3); [RA:3487–3503][ra-main] → [handler:587–597][handler], [RA:2495–2682][ra-main]; **F**; `DeactivateMessageBody : ConfigurationMessageBody` + isForce/DI. Reply [RA:691,2540,2675][ra-main] → [handler:633–643][handler], [RA:2960–2989][ra-main], [FT:1110–1239][ft]; **F**; `ReplicaReplyMessageBody`. | Closed FT updates CC epoch and replies with incoming replica instance if matching replica ID exists in list. Open requires actual open/not-InCreate, local NodeInstance member and nonstale incarnation/config. Force is remote restart/deactivate, **does not** use normal deactivation-epoch protocol; persisted vs nonpersisted close differs. Normal traffic updates DI and intermediate/previous configuration, may close excluded S/N replica and reply only after close. Successful reply drives DeactivateCompleted/phase progress; non-success does not clear pending. Phase3 sends only remote up RAReplyPending, not creating, not still building unless ToBeDeactivated, not restarting. Retry stops on message-stage/phase transitions/quorum conditions, not delivery receipt. [Reconfiguration:61–117][reconfiguration-tests], [GetLsn tests:137–155][getlsn-tests]. **S**. |
| `Activate`; coordinating primary/old-primary RA→other replica RA. `ActivateReply`; other RA→requesting RA | [FT:2828–2875][ft], [RA:3470–3484][ra-main] → [handler:598–608][handler], [RA:2685–2849][ra-main]; **F**; `ActivateMessageBody : ConfigurationMessageBody` + DI. Reply [RA:2726,2844,3982][ra-main] → [handler:644–654][handler], [RA:2992–3021][ra-main], [FT:1242–1357][ft]; **F**; `ReplicaReplyMessageBody`. | Remote CC member, up, RAReplyPending, not create/still-build/restart at send. Closed receiver echoes incoming instance for matching replica ID after updating epoch. Open receiver requires local open/not-closing, membership/instance; cannot be activated as Primary; always considers DI update after staleness gates. Pending RAP role update is retried and **sender FromInstance updated** because coordinator may change. Role/config change may require RAP UpdateConfiguration before reply; unchanged local case can complete immediately. Successful ActivateReply clears appropriate pending stage and checks phase4 or finishes build/AddReplicaReply; does not by itself mean whole partition reconfigured. Tests [Reconfiguration:61–117,148–end][reconfiguration-tests], [DoReconfiguration:156–169][doreconfig-tests]. **C11** enables the exact original built Idle's same-Primary activation; **R3c** adds closed handling. [R3d](RustRaPort.md#r3d-primary-changes-during-creation-and-activation) redirects pending I/S after the new coordinator's `GetLSN`, retaining the RAP membership and fencing old completions. |

### Common registration, rebuild and generation ownership

| Actions; actor/direction | Actual sender → receiver; metadata; schemas | Semantic completion, retry, native evidence/status |
|---|---|---|
| `NodeUp`; FM*; common node→FM/FMM. `NodeUpAck`; RS registry actor; correlated owner→common→RA | [ReliabilitySubsystem.cpp:588–596][rs], [common/NodeUpOperation.cpp:14–50][nodeup] → [FM:1077–1079,1739–1769][fm]. Ack is consumed by `SendReceiveToFMOperation` then `RA.ProcessNodeUpAck` [RA:1501–1528][ra-main], [NodeUpAckProcessor.cpp:37–154][nodeup-processor]; OP. `NodeUpMessageBody` / `NodeUpAckMessageBody`. | Independent FM/FMM request operations/readiness. NodeUp carries packages/node/anyReplicaFound; ack carries upgrades, FabricVersionInstance, activation bool+sequence, GenerationHeader. Update receive/send/proposed generations; process all owner FTs before setting ready and pending replica upload. FMM cannot initiate fabric upgrade via NodeUpAck. Retry [SendReceiveToFMOperation.cpp:34–129][send-receive] until **expected ack action**; wrong-action/transport success is not completion. Tests [NodeUpAckProcessing][nodeup-tests], [Test.Unit.NodeUpOperationFactory.cpp][nodeup-factory-tests]. **S**, required despite common rather than RA factory. [R6b](RustRaPort.md#r6b-independent-node-registration-and-initial-uploads) covers per-owner registration and readiness in the executor. |
| `GenerationProposal`; RA; FM/FMM→common RA actor preprocessor. `GenerationProposalReply`; FM registry actor; correlated RA/common→proposer | [fm/RebuildContext.cpp:76–95][rebuild] → [ReliabilitySubsystem.cpp:318–388][rs] → [GenerationStateManager.cpp:295–311][generation-state]; RR, bypass metadata. Request **empty** + GenerationHeader; reply `GenerationProposalReplyMessageBody`. | New generation updates per-owner proposed generation. Reply records requested and highest current proposed generation plus ErrorCode. FM consumes via multi-reply context (:132–239 in RebuildContext), retries/restarts proposal if greater generation found or decode fails. Replies are not normal one-way FM messages; Actor FM=11 is retained on the original reply context, with no GenerationHeader. **C7 handshake codecs**, not LFUM upload or full rebuild; [Rebuild tests:250–end][rebuild-tests]. |
| `GFUMTransfer`; FM registry actor; **former FMM/common saved state→new FMM**, correlated alternative to GenerationProposalReply | Saved state created [FM:737–771][fm]; actual send [RS:374–380][rs] when FMM proposal and savedGFUM exist; receive [rebuild:167–186][rebuild] → [FM:2545–2608][fm]; RR; `fm::GFUMMessageBody`. | Clears savedGFUM after handing to reply; restores global state and completes update/recover rather than normal LFUM rebuild. Contains NodeInfo vector and **full fm::FailoverUnit**, not a FailoverUnitInfo list. Neither “RA requests GFUM” nor ordinary RA peer lifecycle. **S**, within required registration/rebuild inventory. |
| `GenerationUpdate`; RA; FM/FMM→RA. `GenerationUpdateReject`; FM*; RA→proposer/owner | [rebuild:282–314][rebuild] → [handler:258–261][handler], [RA:4200–4214][ra-main], [generation-state:46–287][generation-state]; N. **FM body `GenerationUpdateMessageBody`; FMM body empty.** Reject body `GenerationNumber`; send :272–282 → [FM:2610–2618][fm], [rebuild:368–387][rebuild]. | Receive generation only updates if proposed generation matches. FM path may first examine/abort stale FM-service local replica using FMServiceEpoch, under FT lock, before LFUM snapshot; FMM handles its separate domain. Reject restarts generation negotiation, not a generic negative ack. Retry broadcast until pending-node LFUM progress completes. **C7 ordinary-FM handshake codecs**, with bounded live-session LFUM completion in **C14**. [R6a](RustRaPort.md#r6a-independent-fm-and-fmm-generations) adds explicit bodyless FMM codecs and separate executor generations. [R6c](RustRaPort.md#r6c-remote-fm-service-epoch-check) covers the remote epoch job, ForceAbort and FMM drop reporting in the executor, not full rebuild. [Rebuild:250–end][rebuild-tests]. |
| `LFUMUpload`; FM*; RA/common→owner. `LFUMUploadReply`; RA registry actor; correlated owner→common→RA | [generation-state:359–end][generation-state], [RS:599–646][rs], [common/RALFUMUploadOperation.cpp:14–39][lfum-operation] → [FM:2620–2647][fm], [rebuild:389–end][rebuild]. OP. Request `LFUMMessageBody`; reply **empty** plus echoed request generation+FM/FMM GenerationHeader. | FMM LFUM contains at most FM-service FT; ordinary FM LFUM excludes it. Body generation/node/list/anyReplicaFound all matter. Retry operation expects LFUMUploadReply; RA advances **send generation only when reply generation equals receive generation** ([generation-state:318–337][generation-state]). **C14** covers ordinary-FM live-session inventory. [R6a](RustRaPort.md#r6a-independent-fm-and-fmm-generations) covers owner-specific executor snapshots and correlated ACKs; [R6d](RustRaPort.md#r6d-live-manager-routing) covers both managers over Rust TCP, not full rebuild. [Rebuild tests][rebuild-tests]. |

### Node/service controls, upgrades, load

| Actions; actor/direction | Sender → receiver; metadata; body | Semantic completion/retry/test; staged obligation |
|---|---|---|
| `ServiceTypeEnabled` / `ServiceTypeDisabled`; FM; RA→FM. `ServiceTypeEnabledReply` / `ServiceTypeDisabledReply`; RA; FM→RA | [Node.ServiceTypeUpdateProcessor.cpp:236–258][service-update] → [fm-queue:43–50][fm-queue], [FM:2363–2465][fm]. Reply :2457–2465 → [handler:277–284][handler], [service-update:277–end][service-update]; N. `ServiceTypeUpdateMessageBody` / `ServiceTypeUpdateReplyMessageBody`. | Vector of ServiceTypeIdentifier plus sequence; node/service updates and node sequence commit precede FM reply; RA removes only corresponding pending update at matching sequence; stale replies do not stop newer retry. FM only, not FMM. [ServiceTypeEnabledDisabled:164–306][service-type-tests]. **C6 codecs; execution evidence separate**. |
| `ServiceTypeNotification`; FM; RA→FM. `ServiceTypeNotificationReply`; RA; FM→RA | [FMTransport:65–74][fm-transport] called by Hosting service-type map → [fm-queue:31–34][fm-queue], [FM:2478–2513][fm]. Reply → [handler:308–311][handler], [RA:1326–1334][ra-main]. N; `ServiceTypeNotificationRequestMessageBody` / `ServiceTypeNotificationReplyMessageBody`. | Full versioned type/code-package identity; reply contains only processed infos, pending infos continue retry. Distinct from enabled/disabled sequence protocol. Both factories priority=false; request normal FM/no generation, reply RA/actual FM generation. [ServiceTypeNotification:158–311][service-notification-tests]. **C3** codecs; live node/runtime integration remains staged. |
| `PartitionNotification`; FM; RA→FM. `PartitionNotificationReply`; RA; intended FM→RA | Actual RA send [service-update:261–275][service-update]; full-source search finds **no FM receive branch and no reply construction** in this baseline. FM one-way fallthrough [FM:1014–1058][fm] has no PartitionNotification. RA receive [handler:312–315][handler], [service-update:287–325][service-update]; N. Request `PartitionNotificationMessageBody`; reply decoded as `ServiceTypeUpdateReplyMessageBody`. | Disabled partition list plus sequence; RA retries/removes by sequence. Native RA tests synthesize the reply [PartitionEnabledDisabled:220–306][partition-tests]. **G**: sender/receiver contract required, but a working native FM endpoint is not evidenced. This is an explicit known source gap, not an omitted or invented handler. |
| `NodeActivateRequest`; RA; FM/FMM→RA. `NodeActivateReply`; FM*; RA→sender owner | [fm/NodeCache.cpp:1912–1923][node-cache] → [handler:267–270][handler], [Node.NodeDeactivationMessageProcessor.cpp:21–29,42–59][activation]; N. Request `NodeActivateRequestMessageBody`; reply `NodeActivateReplyMessageBody`; send :117–126 → [fm-queue:51–54][fm-queue], [FM:1288–1296][fm]. | Request serializes int64 sequence then owner bool. Must have that owner's NodeUpAck readiness. FM activation can update both FM/FMM local activation state; FMM activation only itself. Activate reply immediate after state request (including stale-request ack), not proof all reopened replicas are serving. [NodeActivationDeactivation:176–273][activation-tests]. **C6 codecs; execution evidence separate**. |
| `NodeDeactivateRequest`; RA; FM/FMM→RA. `NodeDeactivateReply`; FM*; RA→sender owner | [fm/DeactivateNodesContext.cpp:366–379][deactivate-context] → [handler:271–274][handler], [activation:31–40,42–96][activation]; N. Request `NodeDeactivateRequestMessageBody`; reply `NodeDeactivateReplyMessageBody`; [Node.NodeDeactivationState.cpp:117–170][activation-state] → [fm-queue:55–58][fm-queue], [FM:1277–1285][fm]. | Owner/sequence readiness checks. Reply **after all replicas are closed**, with state/sequence rechecks; not immediate admission. Closing monitor and sequence staleness at :195–204. Retry owned by FM deactivation context. [NodeActivationDeactivation:212–250][activation-tests]. **C6 codecs; execution evidence separate**. |
| `NodeUpdateServiceRequest`; RA; FM/FMM→RA. `NodeUpdateServiceReply`; FM*; RA→owner | [fm/UpdateServiceContext.cpp:99–110][update-context] → [handler:304–307][handler], [RA:1285–1324,3139–3230][ra-main]; N. Request `NodeUpdateServiceRequestMessageBody`; reply `NodeUpdateServiceReplyMessageBody`; [FM:1034–1036,2352–2361][fm]. | Enumerates owner FTs, validates service identity/instance/update-version, finishes multi-entity work then replies. Reply is service name/instance/update-version, no generic ErrorCode. [UpdateServiceDescription:318–344,393–403][update-tests]. **C6 codecs; execution evidence separate**. |
| `NodeUpgradeRequest`; RA; FM→RA. `NodeUpgradeReply`; FM; RA→FM | [fm/Upgrade.cpp:483–486,179–216][upgrade] → [handler:287–290][handler], [RA:1418–1465][ra-main]; N. `UpgradeDescription` (ApplicationUpgradeSpecification), **not the administrative UpgradeRequestMessageBody wrapper**. Reply [FMTransport:76–85][fm-transport] → [FM:1022–1024,2274–2299][fm]; `NodeUpgradeReplyMessageBody`. | RA ready, app-upgrade table open; atomic version-table/FT enumeration under upgrade lock; version/instance-aware upgrade processing and completed-instance reply replay. Reply includes application ID, instance and full ReplicaUp body. FM context retries pending nodes. [Upgrade.UpgradeMessageProcessor.cpp:324–474][upgrade-processor], [Test.Unit.UpgradeMessageProcessor.cpp][upgrade-tests]. **C16**. |
| `CancelApplicationUpgradeRequest`; RA; FM→RA. `CancelApplicationUpgradeReply`; FM; RA→FM | [fm/ApplicationUpgradeContext.cpp:200–211][application-upgrade-context] → [handler:291–294][handler], [RA:1469–1488][ra-main]; N. `UpgradeDescription`. Reply [FMTransport:98–107][fm-transport] → [FM:1030–1032,2313–2326][fm]; `NodeUpgradeReplyMessageBody`. | [UpgradeMessageProcessor:245–322][upgrade-processor] acknowledges equal-instance cancellation without stopping active work. A newer cancellation must be safe before replying. [Test.StateMachine.CancelUpgradeContext.cpp][cancel-tests]. **C16**. |
| `NodeFabricUpgradeRequest`; RA; FM→RA. `NodeFabricUpgradeReply`; FM; RA→FM | [upgrade:425–428,179–216][upgrade] → [handler:296–299][handler], [RA:1337–1397][ra-main]; N. `FabricUpgradeSpecification`. Reply [FMTransport:87–96][fm-transport] → [fm-queue:59–62][fm-queue], [FM:2259–2272][fm]; `NodeFabricUpgradeReplyMessageBody`. | RA readiness and FabricVersionInstance staleness classifier; upgrade-not-required returns matching semantic reply, upgrade-required enters upgrade state machine, incompatible unexpected case ignored/test-asserted. [Test.Unit.Upgrade.FabricUpgradeStalenessChecker.cpp][fabric-check-tests]. **C16**. |
| `CancelFabricUpgradeRequest`; RA; FM→RA. `CancelFabricUpgradeReply`; FM; RA→FM | [fm/FabricUpgradeContext.cpp:289–300][fabric-upgrade-context] → [handler:300–303][handler], [RA:1399–1416][ra-main]; N. `FabricUpgradeSpecification`. Reply [FMTransport:109–118][fm-transport] → [FM:1026–1028,2300–2311][fm]; `NodeFabricUpgradeReplyMessageBody`. | Ready/version/instance-aware cancellation; reply is FabricVersionInstance, not bool/ErrorCode. Upgrade/cancel processor retains old/new instance ordering. [CancelUpgradeContext][cancel-tests], [UpgradeMessageProcessor tests][upgrade-tests]. **C16**. |
| `ReportLoad`; FM; RA→FM; no dedicated reply | [RA:3693–3725][ra-main] forwards local RAP report after decode → [FM:1018–1020,2516–2543][fm]; `ReportLoadMessageBody`; —. | Best-effort reports include legacy reports vector, modern LoadOrMoveCostDescription vector and sender StopwatchTime; do not reduce to a single metric or interpret a route ack as reliable per-report completion. Local IPC source is RAMessage ReportLoad, different registry. Resource usage conversion is adjacent. [Test.StateMachine.ResourceMonitorProcessing.cpp][load-tests]. **C6 complete codecs; execution evidence separate**. |

Additional completion details:

* **ChangeConfiguration retry:** after choosing a different primary,
  [FT:2884–2915][ft] captures the request description/list and sends it.
  An equal-epoch retried DoReconfiguration while result is ChangeConfiguration
  resends ChangeConfiguration ([FT:1364–1379][ft]). FM changes epoch/primary
  and may enqueue a fresh DoReconfiguration
  ([fm-processor:624–660][fm-processor]); it also emits the legacy
  ChangeConfigurationReply, but current RA rejects that deprecated action.
  Do not make the deprecated reply a required RA retry-completion gate.
* **NodeUpdateService completion:** [RA:3207–3230][ra-main] suppresses reply
  if any entity actually marked updated has a failed commit, waiting for FM
  retry. Unchanged/no-FT work still can reply; “received request” is not an
  unconditional semantic ack.
* **GenerationProposal admission:** common preprocessing still invokes
  [RA:4189–4198][ra-main]; when RA is not open, the body error becomes
  RANotReadyForUse rather than silently reporting successful participation.
  LFUMUpload at [rebuild:389–end][rebuild] consumes reports only for active
  matching generation and pending-node incarnation. Processing failure suppresses
  ACK; nonpending/different-generation uploads and an already-ready FM may return
  an echoed reply without consuming inventory or completing another round.

## Serialized schema graph

Field order below is the **macro order**, never member declaration order,
constructor parameter order, JSON order or trace-text order. A colon `base +`
means inherited serialization **runs before a distinct derived type scope**.
[Common/FabricSerializationHelper.h:264–294][serialization] calls
`__super::Write/Read`, then StartType, then the declared fields, then EndType.
The primitive macro at :4310–4320 writes the primitive directly, without
introducing a FabricSerializable object scope.

**Width distinction:** C++ enum declarations do not establish serialized
width. [Common/FabricSerializationHelper.h:44–62][serialization] serializes
**scalar enum fields as LONG64**, including ReplicaRole, ReplicaStates, partition kind,
metric weight, policy kind, Actor and ErrorCodeValue. ErrorCode therefore
becomes the enum's **signed 64-bit primitive serialization**, even though its
stored C++ enum/HRESULT value is 32-bit. Negative HRESULTs are sign-extended;
do not zero-extend their u32 bit patterns. Integer serialization is the native
stream's compression, not a fixed eight-byte error payload.

Rust replica roles and states use the shared
[`NativeReplicaRole`/`NativeReplicaState`](../../crates/libs/fube-core/src/protocol/replica.rs)
types, with explicit signed-i64 serialization and lossless `Unrecognized(code)`
wire values. Admission still rejects unsupported values. These native roles are
not the public SDK `ReplicaRole`; conversion is explicit and checked, and the
valid native `Unknown=0` is distinct from an unrecognized numeric code.

RA bootstrap URI classifiers use shared
[`NativeUriType`/`NativeUriHostType`](../../crates/libs/fube-core/src/protocol/uri.rs),
matching the native path-form and host domains rather than generic
absolute/relative URL categories or application-host activation kinds. Both
retain signed LONG64/numeric JSON and lossless unknowns. The ten-field URI
record, including opaque components, signed port and counted path segments,
is unchanged; this adds no parser, normalization, routing or bootstrap admission.

RA bootstrap application-upgrade specifications use shared
[`NativeUpgradeType`](../../crates/libs/fube-core/src/protocol/upgrade.rs)
for native `ServiceModel::UpgradeType`: Invalid=0, Rolling=1,
Rolling_ForceRestart=2 and Rolling_NotificationOnly=3. It retains signed
LONG64/numeric JSON and lossless unknowns. The specification default stays
Rolling, matching the native constructor; its twelve-field order is unchanged.
Bootstrap admission still rejects every nonempty application-upgrade list,
regardless of the upgrade type. Naming these values does not enable upgrades.

RA/RAP consistency-unit descriptions use the shared
[`NativePartitionKind`](../../crates/libs/fube-core/src/protocol/partition.rs)
for `FABRIC_SERVICE_PARTITION_KIND`: Invalid=0, Singleton=1, Int64Range=2 and
Named=3. This is not the service-description partition-scheme domain. The enum
retains signed LONG64/numeric JSON and lossless unknown codes; consistency-unit
defaults remain Singleton. Runtime converts the description's kind/range/name
to the payload-bearing SDK `PartitionKind` through a checked boundary, while
existing lifecycle range checks and local RA/Node Singleton profile restrictions
remain authoritative. RAP queries still ignore nonidentity request fields;
typing does not turn them into lifecycle admission or mutate the live context.

RAP deployed-replica query details use shared
[`NativeServiceKind` and `NativeServicePartitionAccessStatus`](../../crates/libs/fube-core/src/protocol/service.rs).
These represent public `FABRIC_SERVICE_KIND` and
`FABRIC_SERVICE_PARTITION_ACCESS_STATUS`, not RAP-internal access-state enums.
Service kinds are Invalid=0, Stateless=1 and Stateful=2; access codes remain
Invalid=0, Granted=1, ReconfigurationPending=2, NotPrimary=3 and NoWriteQuorum=4.
Both preserve signed LONG64/numeric JSON and lossless unknowns. Explicit SDK
access conversion only encodes the existing diagnostic result; it grants no
access. SDK contracts, including `native_value()`, and each query branch's
missing/stale/NotReady defaults remain unchanged.

Service-description correlation schemes, metric weights and placement policy
kinds use shared `NativeServiceCorrelationScheme`, `NativeServiceLoadMetricWeight`
and `NativePlacementPolicyType` from the same module. They retain signed
LONG64/numeric JSON and lossless unknowns without interpreting or enabling new
placement behavior. The current Rust record defaults stay Invalid/Zero/Invalid;
native C++ correlation/metric constructors instead select Affinity/Low, a
pre-existing distinction not changed by this typing. Scaling pointer tags remain
unchanged.

`NativeMoveCost` uses separate **u32** serialization for native
`ServiceDescription::defaultMoveCost_`, which is a `uint`, not a LONG64 enum
field. It retains numeric JSON and `Unrecognized(u32)`, including the unsigned
upper half, without adding newer SDK costs. RA service defaults stay Low=1;
explicit model/test-host defaults stay Zero=0. Runtime converts the unchanged
SDK Zero/Low/Medium/High profile to the same reserved `_MoveCost_` load metric.
Unknown service-description values do not authorize additional reporting costs.

Runtime `RAReportFault` bodies use shared
[`NativeFaultType`](../../crates/libs/fube-core/src/protocol/fault.rs):
Invalid=0, Transient=1 and Permanent=2, with signed LONG64/numeric JSON and
lossless unknown wire codes. SDK `FaultType` instead uses Permanent=1 and
Transient=2; explicit conversion follows native `FaultType::FromPublicAPI`.
Representing Invalid does not admit a report: runtime rejects it before fault
stage creation or coalescing, including after a prior Permanent report.
Fault retry payload ownership, duplicate coalescing, Permanent supersession and
the original generation/lease fences remain unchanged. The owned Hosting
session now delivers [one-way RAP faults](RustRaPort.md#r2-rap-faults)
to the serialized RA lifecycle handler. This local action does not add an
FM or peer factory. Persisted Restart remains gated.

Runtime health-report state fields use shared
[`NativeHealthState`](../../crates/libs/fube-core/src/protocol/health.rs):
Invalid=0, Ok=1, Warning=2, Error=3 and native Unknown=65535. Unknown is distinct
from an unrecognized numeric code; both retain signed LONG64/numeric JSON wire
values. Explicit SDK conversion leaves the public `HealthState` unchanged,
and outbound reports still admit only Ok/Warning/Error. Invalid rejection stays
after the existing TTL/sequence/target checks on the internal reporting path;
public SDK validation and exact HM result correlation/error handling are unchanged.

Health entity pointers and HM result/sequence-stream kinds share
`NativeHealthReportKind` (`FABRIC_HEALTH_REPORT_KIND`, not the separate
`FABRIC_HEALTH_ENTITY_KIND`). Expected reply kinds come from the typed
`HealthEntity`, not a parallel numeric tag. Entity pointer type information stays
four-byte native enum data, with a matching LONG64 body kind; HM scalar kind
fields retain signed LONG64/numeric JSON and lossless unknowns. Naming the other
native report kinds does not enable their entities or sequence streams: only the
existing Replica/Instance/Partition reports are emitted. Cardinality is checked
before exact result identity, then the native per-report error.

RAP flags, query operations and API metadata use shared
[`fube-core::protocol` types](../../crates/libs/fube-core/src/protocol/rap.rs).
`NativeProxyFlags` and `NativeReplicatorOperation` are lossless bitmasks;
`NativeServiceOperation` is single-choice, as in native
`ServiceOperationManager::GetQueryInformation`. Replicator `NONE=1` is an idle
marker, distinct from `INVALID=0`, and is removed when reporting active builds.
`NativeApiName` and `NativeInterfaceName` are separate lossless scalar enums;
`NativeApi` replaces internal numeric pairs and `NativeApiDescription` preserves
the native API/interface/opaque-metadata field order. All retain numeric JSON and
signed LONG64 encoding. Request/reply admission still uses each action's original
allowed mask; `difference(allowed).is_empty()` checks unknown bits without
silently truncating them. This typing does not expand supported RAP actions,
recovery profiles or native interoperability claims.

Hosting contexts use shared
[`NativeApplicationHostType`, `NativeServicePackageActivationMode` and
`NativeActivityType`](../../crates/libs/fube-core/src/protocol/hosting.rs).
Host types describe nonactivated, single-code-package, multi-code-package and
in-process activation; container/activator booleans remain independent.
The activation mode is shared with RA/RAP service descriptions. Checked native
environment-name parsing preserves case-insensitive names, without enabling
other host types or exclusive execution. These scalars retain signed LONG64 and
numeric JSON, including unrecognized codes; original single-code-package and
SharedProcess admission remains authoritative. Activity kinds remain diagnostic
metadata, including unknown values, not cleanup or recovery permission.

This scalar rule does not override `ArrayUtility`: a vector of a type marked
`DEFINE_AS_BLITTABLE` without a specific array utility is serialized as raw
byte array, `count * sizeof(T)` ([serialization:134–164,4997–5001][serialization]).
In particular `vector<NodeDeactivationIntent::Enum>` in GFUM is this array
case, not repeated scalar LONG64. Serializable object vectors instead use
`DEFINE_USER_ARRAY_UTILITY` and WriteSerializableArray.

### Body roots (all boundary actions)

Each root's member declarations in the cited header give the C++ types; nested
schemas are listed below. `FT`, `R`, `SD`, `DI`, `E` abbreviate
FailoverUnitDescription, ReplicaDescription, ServiceDescription,
ReplicaDeactivationInfo, ErrorCode.

| Body type | Exact serialized fields and definition |
|---|---|
| ReplicaMessageBody | `(FT fudesc_, R replica_, SD service_)` [common/ReplicaMessageBody.h:51–56][replica-body]. |
| ReplicaReplyMessageBody | `(FT fudesc_, R replica_, E errorCode_)` [common/ReplicaReplyMessageBody.h:37–43][replica-reply]. **No ServiceDescription field.** |
| DeleteReplicaMessageBody | `ReplicaMessageBody base + (bool isForce_)`; [common/DeleteReplicaMessageBody.h:10,52–55][delete-body]. |
| RAReplicaMessageBody | `ReplicaMessageBody base + (DI deactivationInfo_)`; [common/RAReplicaMessageBody.h:10,32–34][ra-replica-body]. |
| ConfigurationMessageBody | `(FT fudesc_, vector<R> replicas_, SD serviceDesc_)`; [common/ConfigurationMessageBody.h:62–68][config-body]. Declaration order differs. |
| ConfigurationReplyMessageBody | `(FT fudesc_, vector<R> replicas_, E errorCode_)`; [common/ConfigurationReplyMessageBody.h:42–48][config-reply]. |
| DoReconfigurationMessageBody | **ConfigurationMessageBody base + `(TimeSpan phase0Duration_)`**, default MaxValue; [common/DoReconfigurationMessageBody.h:10–22,42–45][doreconfig-body]. Dropping base or derived scope loses protocol fields. |
| ActivateMessageBody | `ConfigurationMessageBody base + (DI deactivationInfo_)`; [common/ActivateMessageBody.h:10,33–36][activate-body]. |
| DeactivateMessageBody | `ConfigurationMessageBody base + (bool isForce_, DI deactivationInfo_)`; [common/DeactivateMessageBody.h:10,38–43][deactivate-body]. |
| GetLSNReplyMessageBody | `ReplicaReplyMessageBody base + (DI deactivationInfo_)`; [common/GetLSNReplyMessageBody.h:10,32–35][getlsn-body]. **Closed GetLSN success path sends a base ReplicaReplyMessageBody** ([RA:2476–2484][ra-main]); normal/NotFound helper sends derived (:3554–3577). Preserve default/missing derived-scope behavior as a native conformance case, not a fabricated all-default derived fixture. |
| FailoverUnitMessageBody | `(FT fudesc_)`; [common/FailoverUnitMessageBody.h:29–33][ft-body]. Defined family, not the current AddInstance body. |
| FailoverUnitReplyMessageBody | `(FT fudesc_, E errorCode_)`; [common/FailoverUnitReplyMessageBody.h:33–38][ft-reply]. Used retained ChangeConfigurationReply. |
| ReplicaUpMessageBody | `(vector<FailoverUnitInfo> replicaList_, vector<FailoverUnitInfo> droppedReplicas_, bool isLastReplicaUpMessage_, bool isFromFMM_)`; [common/ReplicaUpMessageBody.h:56–76][replicaup-body]. Owner bool is meaningful both directions. |
| ReplicaListMessageBody | `(map<FailoverUnitId, ReplicaDescription> replicas_)`; [common/ReplicaListMessageBody.h:36–40][replicalist-body]. Retained ReplicaDown pair. |
| NodeUpMessageBody | `(NodeDescription nodeDescription_, vector<ServicePackageInfo> packages_, bool anyReplicaFound_)`; [common/NodeUpMessageBody.h:103–108][nodeup-body]. |
| NodeUpAckMessageBody | `(vector<UpgradeDescription> upgrades_, FabricVersionInstance fabricVersionInstance_, bool isNodeActivated_, int64 nodeActivationSequenceNumber_)`; [common/NodeUpAckMessageBody.h:54–61][nodeupack-body]. |
| GenerationProposalReplyMessageBody | `(GenerationNumber proposedGeneration_, GenerationNumber currentGeneration_, ErrorCode error_)`; [common/GenerationProposalReplyMessageBody.h:42–47][proposal-body]. |
| GenerationUpdateMessageBody | `(Epoch fmServiceEpoch_)`; [common/GenerationUpdateMessageBody.h:31–35][genupdate-body]. FMM sends no body. |
| LFUMMessageBody | `(GenerationNumber generation_, NodeDescription node_, vector<FailoverUnitInfo> failoverUnitInfos_, bool anyReplicaFound_)`; [common/LFUMMessageBody.h:51–57][lfum-body]. |
| fm::GFUMMessageBody | `(GenerationNumber generation_, vector<fm::NodeInfo> nodes_, fm::FailoverUnit failoverUnit_, int64 endLookupVersion_, SD serviceDescription_)`; [fm/GFUMMessageBody.h:77–85][gfum-body]. |
| ServiceTypeUpdateMessageBody | `(vector<ServiceTypeIdentifier> serviceTypes_, uint64 sequenceNumber_)`; [common/ServiceTypeUpdateMessageBody.h:38–43][type-update-body]. |
| ServiceTypeUpdateReplyMessageBody | `(uint64 sequenceNumber_)`; [common/ServiceTypeUpdateReplyMessageBody.h:25–29][type-reply-body]. Also PartitionNotificationReply receive type. |
| ServiceTypeNotificationRequestMessageBody / ReplyMessageBody | Both `(vector<ServiceTypeInfo> infos_)`; [request:29–32][type-notification-body], [reply:29–32][type-notification-reply-body]. Rust `ServiceTypeNotification { infos: ObjectArray<Vec<ServiceTypeInfo>> }`, reply alias, distinct actions/factories. |
| PartitionNotificationMessageBody | `(vector<PartitionId> disabledPartitions_, uint64 sequenceNumber_)`; [common/PartitionNotificationMessageBody.h:38–42][partition-body]. PartitionId alias is defined in common types; no FM receive implementation was found. |
| NodeActivateRequestMessageBody / NodeDeactivateRequestMessageBody | `(int64 sequenceNumber_, bool isFromFmm_)`; [activate:32–36][nodeactivate-body], [deactivate:35–39][nodedeactivate-body]. |
| NodeActivateReplyMessageBody / NodeDeactivateReplyMessageBody | `(int64 sequenceNumber_)`; [activate:28–31][nodeactivate-reply-body], [deactivate:24–28][nodedeactivate-reply-body]. |
| NodeUpdateServiceRequestMessageBody | `(SD serviceDescription_)`; [common/NodeUpdateServiceRequestMessageBody.h:37–40][service-request-body]. |
| NodeUpdateServiceReplyMessageBody | `(wstring serviceName_, uint64 serviceInstance_, uint64 serviceUpdateVersion_)`; [common/NodeUpdateServiceReplyMessageBody.h:41–47][service-reply-body]. |
| UpgradeDescription | `(ApplicationUpgradeSpecification specification_)`; [common/UpgradeDescription.h:50–53][upgrade-body]. |
| NodeUpgradeReplyMessageBody | `(ApplicationIdentifier applicationId_, uint64 instanceId_, ReplicaUpMessageBody replicas_)`; [common/NodeUpgradeReplyMessageBody.h:43–49][upgrade-reply-body]. Both node application upgrade and cancel replies. |
| FabricUpgradeSpecification | `(FabricVersion fabricVersion_, uint64 instanceId_, UpgradeType::Enum upgradeType_, bool isMonitored_, bool isManual_)`; [ServiceModel/FabricUpgradeSpecification.h:48–59][fabric-upgrade-body]. |
| NodeFabricUpgradeReplyMessageBody | `(FabricVersionInstance versionInstance_)`; [common/NodeFabricUpgradeReplyMessageBody.h:55–59][fabric-upgrade-reply-body]. Also cancel reply. |
| ReportLoadMessageBody | `(vector<ReportLoadInfo> reports_, vector<LoadOrMoveCostDescription> reportsNew_, StopwatchTime senderTime_)`; [common/ReportLoadMessageBody.h:54–59][load-body]. |
| GenerationUpdateReject | Body is directly `GenerationNumber` as constructed [generation-state:272–274][generation-state]. |
| Bodyless | ServiceBusy, GenerationProposal, LFUMUploadReply; FMM's GenerationUpdate only. A bodyless request/reply is not a body object containing an empty status. |

### Full AddInstance / AddInstanceReply nested field/type contract

This subsection is sufficient to identify **all serialized reachable types**
for the selected pair, including nonempty policy/scaling collections.
Primitive field values are still encoded by FabricSerialization, not a
fixed-width packed C struct.

1. **FailoverUnitDescription** [common/FailoverUnitDescription.h:71–80][ft-description]:
   `FailoverUnitId failoverUnitId_`,
   `ConsistencyUnitDescription consistencyUnitDescription_`,
   `Epoch ccEpoch_`, `Epoch pcEpoch_`,
   `int32 targetReplicaSetSize_`, `int32 minReplicaSetSize_`.
   * [FailoverUnitId.h:106–109][ft-id]: `(Guid guid_)`.
   * [ConsistencyUnitDescription.h:90–97][cu-description]:
     `(ConsistencyUnitId consistencyUnitId_, int64 lowKeyInclusive_,
     int64 highKeyInclusive_, wstring partitionName_,
     FABRIC_SERVICE_PARTITION_KIND partitionKind_)`.
     [ConsistencyUnitId.h:202,220][cu-id]: `(Guid guid_)`.
   * [Epoch.h:60,71–72][epoch]: `(int64 configurationVersion_, int64 dataLossVersion_)`.
     **Configuration before data loss**, opposite constructor parameter order.
2. **ReplicaDescription** [common/ReplicaDescription.h:119–164][replica-description],
   exact 12-field order:
   `(Federation::NodeInstance federationNodeInstance_, int64 replicaId_,
   int64 instanceId_, ReplicaRole::Enum currentConfigurationRole_,
   ReplicaRole::Enum previousConfigurationRole_, bool isUp_,
   int64 lastAcknowledgedLSN_, int64 firstAcknowledgedLSN_,
   ReplicaStates::Enum state_, ServicePackageVersionInstance packageVersionInstance_,
   wstring serviceLocation_, wstring replicationEndpoint_)`.
   * [ServiceModel/federation/NodeInstance.h:46,97–100][node-instance]:
     `(NodeId id_, uint64 instanceId_)`.
   * [NodeId.h:249–253][node-id] uses `FABRIC_SERIALIZE_AS_BYTEARRAY`,
     not `FABRIC_FIELDS`. It wraps `LargeInteger`; [Common/LargeInteger.h:189–194][large-integer]
     layout is **uint64 high_, uint64 low_**. The macro writes `sizeof(NodeId)`
     bytes ([serialization:118–132][serialization]); preserve byte order/layout
     according to native executed fixture evidence, not UUID text.
   * Version closure is item 4 below.
3. **ServiceDescription** [ServiceModel/reliability/failover/ServiceDescription.h:200–206,227–254][service-description],
   exact 25-field order:

   | # | Member | C++ type |
   |---|---|---|
   | 1 | name_ | wstring |
   | 2 | instance_ | uint64 |
   | 3 | type_ | ServiceTypeIdentifier |
   | 4 | applicationName_ | wstring |
   | 5 | packageVersionInstance_ | ServicePackageVersionInstance |
   | 6 | partitionCount_ | int32 |
   | 7 | targetReplicaSetSize_ | int32 |
   | 8 | minReplicaSetSize_ | int32 |
   | 9 | isStateful_ | bool |
   | 10 | hasPersistedState_ | bool |
   | 11 | initializationData_ | vector<byte> |
   | 12 | isServiceGroup_ | bool |
   | 13 | serviceCorrelations_ | vector<ServiceCorrelationDescription> |
   | 14 | placementConstraints_ | wstring |
   | 15 | scaleoutCount_ | int32 |
   | 16 | metrics_ | vector<ServiceLoadMetricDescription> |
   | 17 | defaultMoveCost_ | uint32 |
   | 18 | replicaRestartWaitDuration_ | TimeSpan |
   | 19 | quorumLossWaitDuration_ | TimeSpan |
   | 20 | updateVersion_ | uint64 |
   | 21 | placementPolicies_ | vector<ServicePlacementPolicyDescription> |
   | 22 | standByReplicaKeepDuration_ | TimeSpan |
   | 23 | servicePackageActivationMode_ | ServicePackageActivationMode::Enum |
   | 24 | serviceDnsName_ | wstring |
   | 25 | scalingPolicies_ | vector<ServiceScalingPolicyDescription> |

4. **Type/version closure**:
   * [ServiceTypeIdentifier.h:85,93–94][service-type-id]:
     `(ServicePackageIdentifier packageIdentifier_, wstring serviceTypeName_)`.
   * [ServicePackageIdentifier.h:69,77–78][package-id]:
     `(ApplicationIdentifier applicationIdentifier_, wstring servicePackageName_)`.
   * [ApplicationIdentifier.h:51,58–59][app-id]:
     `(wstring applicationTypeName_, ULONG/u32 applicationNumber_)`.
   * [ServicePackageVersionInstance.h:64,67–68][package-version-instance]:
     `(ServicePackageVersion version_, uint64 instanceId_)`.
   * [ServicePackageVersion.h:49,52–53][package-version]:
     `(ApplicationVersion appVersion_, RolloutVersion value_)`.
   * [ApplicationVersion.h:38,57][app-version]: `(RolloutVersion value_)`.
   * [RolloutVersion.h:44,62–63][rollout-version]:
     `(ULONG/u32 major_, ULONG/u32 minor_)`.
5. **Nonempty service collections**:
   * [ServiceCorrelationDescription.h:38,51–52][correlation]:
     `(wstring serviceName_, FABRIC_SERVICE_CORRELATION_SCHEME scheme_)`.
   * [ServiceLoadMetricDescription.h:49,65–68][metric]:
     `(wstring name_, FABRIC_SERVICE_LOAD_METRIC_WEIGHT weight_,
     uint32 primaryDefaultLoad_, uint32 secondaryDefaultLoad_)`.
   * [ServicePlacementPolicyDescription.h:47,60–61][placement]:
     `(wstring domainName_, FABRIC_PLACEMENT_POLICY_TYPE type_)`.
   * [ServiceScalingPolicyDescription.h:72–75][scaling-policy]:
     `(ScalingTriggerSPtr trigger_, ScalingMechanismSPtr mechanism_)`.
     This order is opposite member declarations. These are **polymorphic**
     pointers with native Fabric type information, not plain enums.
   * [ScalingTrigger.h:48–68][scaling-trigger] base `(ScalingTriggerKind::Enum kind_)`;
     [AveragePartitionLoadScalingTrigger.h:73–78][partition-trigger] derived
     `(wstring metricName_, double lowerLoadThreshold_, double upperLoadThreshold_,
     uint32 scaleIntervalInSeconds_)`;
     [AverageServiceLoadScalingTrigger.h:78–84][service-trigger] derived same
     plus `(bool useOnlyPrimaryLoad_)`.
   * [ScalingMechanism.h:44–64][scaling-mechanism] base
     `(ScalingMechanismKind::Enum kind_)`;
     [InstanceCountScalingMechanism.h:60–64][instance-mechanism] derived
     `(int32 maximumInstanceCount_, int32 minimumInstanceCount_, int32 scaleIncrement_)`;
     [AddRemoveIncrementalNamedPartitionScalingMechanism.h:58–62][partition-mechanism]
     derived `(int32 maximumPartitionCount_, int32 minimumPartitionCount_, int32 scaleIncrement_)`.
     Activators/kind/type-information definitions are in these base headers
     and matching `.cpp` files; a selected unsupported polymorphic shape must
     be explicitly unsupported, never silently replaced by an empty list.
6. **ErrorCode**, reply only: [Common/ErrorCode.h:80–96][error] uses
   `FABRIC_PRIMITIVE_FIELDS_01(value_)`: **only ErrorCodeValue::Enum**, **not**
   `message_`, thread ID, read flag or overwrite-check bookkeeping.
   [Common/FabricSerializationHelper.h:4310–4320][serialization] makes it a
   primitive adapter, not an object containing a diagnostic string.
7. **Scalar/container adapters:** TimeSpan uses primitive `(int64 ticks_)`
   ([Common/TimeSpan.h:146,157][timespan]); Guid uses primitive GUID
   ([Common/Guid.h:130][guid]). String Write/Read uses the stream String
   representation with character count
   ([serialization:4923–4958][serialization]), byte vectors use byte array
   (:4968–4994), serializable vectors use array utilities (:183–229,4997–5032),
   maps write count then key/value entries (:4429–4498).
   Shared polymorphic pointers use stream WritePointer/ReadPointer with
   `T::FabricSerializerActivator` (:4613–4697).
   The type information is **raw enum kind bytes of sizeof(kind)**,
   separately from the enum's LONG64 field:
   [ScalingTrigger.cpp:41–79][trigger-implementation],
   [ScalingMechanism.cpp:41–69][mechanism-implementation].
   The native stream implements serializable framing at
   `src/prod/shared/serialization/src/FabricSerializableStream.cpp:320–728`,
   signed 64-bit primitive at :1043–1052 and String at :1130–1147.
   These exact native paths, rather than a parallel handwritten format,
   are the selected-pair native-oracle source requirements.

### Selected-pair defaults, enum values, and error values

* `ReplicaMessageBody()`/`ReplicaReplyMessageBody()` default-construct their
  members ([replica-body:15–16][replica-body],
  [replica-reply:15–16][replica-reply]); they do not carry a private “valid”
  or success-substitution discriminator.
* FT default: zero epochs and target/min=0
  [FailoverUnitDescription.cpp:12–17][ft-description-cpp].
  Epoch default `(0,0)` ([epoch:13–16][epoch]).
  Consistency description default keys=0, empty name, singleton
  ([cu-description:16–19][cu-description]); GUID/ID default constructors
  remain the native defaults.
* Replica default ([ReplicaDescription.cpp:12–24][replica-description-cpp]):
  replicaId=instanceId=**-1**, current/previous roles None, state Ready,
  isUp=true, first/last LSN=**-1**, empty locations, package version
  **ServicePackageVersionInstance::Invalid**. InvalidReplicaId=-1,
  UnknownLSN=-2 ([common/Constants.cpp:37,47][constants]); invalid LSN=-1
  [prebuilt/sdk/FabricTypes.h:94][fabric-types]. Unknown and invalid LSN
  are not interchangeable.
* Role enum [ReplicaRole.h:13–20][role]:
  Unknown=0, None=1, Idle=2, Secondary=3, Primary=4.
  State enum [ReplicaStates.h:12–18][states]:
  StandBy=0, InBuild=1, Ready=2, Dropped=3.
* Service default [ServiceDescription.cpp:27–46][service-description-cpp]:
  scalar counts/instance/update=0, strings/collections empty, stateful,
  persisted, service-group=false, scaleout=0, move cost LOW,
  all three wait durations **TimeSpan::MinValue**, activation SharedProcess.
  Service's default package version is **default-constructed**, unlike
  ReplicaDescription's explicit Invalid version.
* [RolloutVersion.cpp:12–19][rollout-defaults]: default=**1.0**, Invalid=0.0.
  [ApplicationVersion.cpp:12–18][app-defaults],
  [ServicePackageVersion.cpp:15–22][package-defaults],
  [ServicePackageVersionInstance.cpp:15–20][version-defaults]:
  version default propagates 1.0 rollout components; Invalid propagates 0.0,
  instance=0. **Do not collapse all package defaults to Invalid.**
* Error default Success/S_OK=0 ([ErrorCode.cpp:19–25][error-cpp],
  [ErrorCodeValue.h:18][errors]). Internal values are tied to the pinned
  enum sequence, not public SDK error-name guesses:
  `RANotReadyForUse=0x80071d19` (-2147017447),
  `StaleRequest=0x80071d4a` (-2147017398),
  `RAServiceTypeNotRegistered=0x80071d18`,
  `RAProxyCouldNotOpenStatelessService=0x80071d1f`.
  Derivation: FIRST_INTERNAL_ERROR_CODE_MINUS_ONE =
  FABRIC_E_LAST_RESERVED_HRESULT−188, increment through enum
  ([errors:336–338,503–513,553][errors];
  [FabricTypes.h:120][fabric-types] last reserved=0x80071d4b).
  Other genuine open/Hosting failures are propagated rather than translated
  to generic command statuses; these four are not an exhaustive error domain.
* Public partition/correlation/metric/policy enums are the SDK definitions
  [prebuilt/sdk/FabricTypes.h:391–397,538–569,1436–1444][fabric-types]:
  partition Invalid=0/Singleton=1/Int64Range=2/Named=3;
  metric weight Zero=0/Low=1/Medium=2/High=3;
  move cost Zero=0/Low=1/Medium=2/High=3;
  correlation Invalid=0/Affinity=1/AlignedAffinity=2/NonAlignedAffinity=3;
  placement Invalid=0/InvalidDomain=1/RequiredDomain=2/
  PreferredPrimaryDomain=3/RequiredDomainDistribution=4/
  NonPartiallyPlaceService=5.
* Activation [ServicePackageActivationContext.h:10–16][activation-mode]:
  SharedProcess=0, ExclusiveProcess=1. Scaling trigger
  [ScalingTriggerKind.h:12–17][trigger-kind]:
  Invalid=0, AveragePartitionLoad=1, AverageServiceLoad=2. Mechanism
  [ScalingMechanismKind.h:12–17][mechanism-kind]:
  Invalid=0, PartitionInstanceCount=1, AddRemoveIncrementalNamedPartition=2.
* TimeSpan extrema are signed int64 min/max
  ([Common/TimeSpan.cpp:13–14][timespan-implementation]);
  don't replace MinValue with zero or -1.

### Additional schema closure for all other boundary bodies

All fields are in serialized order. Nested scalar enums retain their declared
native values; there is no license to omit fields because they are “FM data”.

| Type | Ordered schema and source |
|---|---|
| ReplicaDeactivationInfo | `(Epoch deactivationEpoch_, int64 catchupLSN_)`; [common/ReplicaDeactivationInfo.h:44,63–64][deactivation-info]. |
| FailoverUnitInfo | `(SD serviceDescription_, FT failoverUnitDescription_, Epoch icEpoch_, bool isReportFromPrimary_, vector<ReplicaInfo> replicas_, bool isLocalReplicaDeleted_)`; [common/FailoverUnitInfo.h:80–94][ft-info]. |
| ReplicaInfo | `(ReplicaDescription replicaDescription_, ReplicaRole::Enum icRole_)`; [common/ReplicaInfo.h:68–72][replica-info]. |
| ServicePackageInfo | `(ServicePackageIdentifier packageId_, ServicePackageVersionInstance versionInstance_)`; [NodeUpMessageBody.h:35–39][nodeup-body]. |
| NodeDescription | `(wstring nodeUpgradeDomainId_, vector<Uri> nodeFaultDomainIds_, map<wstring,wstring> nodePropertyMap_, map<wstring,uint32> nodeCapacityRatioMap_, map<wstring,uint32> nodeCapacityMap_, FabricVersionInstance versionInstance_, wstring nodeName_, wstring nodeType_, wstring ipAddressOrFQDN_, ULONG/u32 clusterConnectionPort_, ushort/u16 httpGatewayPort_)`; [common/NodeDescription.h:75–89][node-description]. |
| FabricVersionInstance | `(FabricVersion version_, uint64 instanceId_)`; [Common/FabricVersionInstance.h:46,52–53][fabric-version-instance]. |
| FabricVersion | `(FabricCodeVersion codeVersion_, FabricConfigVersion configVersion_)`; [Common/FabricVersion.h:50,58–59][fabric-version]. |
| FabricCodeVersion / FabricConfigVersion | `(uint32 majorVersion_, minorVersion_, buildVersion_, hotfixVersion_)` / `(wstring value_)`; [code:55,61–64][fabric-code-version], [config:44,50][fabric-config-version]. |
| ApplicationUpgradeSpecification | `(ApplicationIdentifier applicationId_, ApplicationVersion applicationVersion_, uint64 instanceId_, UpgradeType::Enum upgradeType_, bool isMonitored_, vector<ServicePackageUpgradeSpecification> packageUpgrades_, wstring applicationName_, vector<ServiceTypeRemovalSpecification> removedTypes_, bool isManual_, map<ServicePackageIdentifier,ServicePackageResourceGovernanceDescription> spRGSettings_, map<ServicePackageIdentifier,CodePackageContainersImagesDescription> cpContainersImages_, vector<wstring> networks_)`; [ServiceModel/ApplicationUpgradeSpecification.h:91–103,127–138][app-upgrade]. |
| ServicePackageUpgradeSpecification | `(wstring packageName_, RolloutVersion packageRolloutVersion_, bool isCodePackageInfoIncluded_, vector<wstring> codePackageNames_)`; [ServiceModel/ServicePackageUpgradeSpecification.h:40–47][package-upgrade]. |
| ServiceTypeRemovalSpecification | `(wstring packageName_, RolloutVersion packageRolloutVersion_, set<wstring> typeNames_)`; [ServiceModel/ServiceTypeRemovalSpecification.h:41–46][type-removal]. |
| ServicePackageResourceGovernanceDescription | `(bool IsGoverned, uint32 notUsed_, uint32 MemoryInMB, double cpuCores_)`; [ServiceModel/ServicePackageResourceGovernanceDescription.h:58–69][resource-governance]. `notUsed_` is still serialized. |
| CodePackageContainersImagesDescription | `(vector<wstring> containersImages_)`; [ServiceModel/CodePackageContainersImagesDescription.h:33–36][images-description]. |
| ServiceTypeInfo | `(VersionedServiceTypeIdentifier versionedServiceTypeId_, wstring codePackageName_)`; [common/ServiceTypeInfo.h:34–38][type-info]. Rust `ServiceTypeInfo { versioned, code_package }`. |
| VersionedServiceTypeIdentifier | `(ServiceTypeIdentifier id_, ServicePackageVersionInstance servicePackageVersionInstance_)`; [ServiceModel/VersionedServiceTypeIdentifier.h:36,55–57][versioned-type]. Rust `VersionedServiceType { id: ServiceType, version: VersionInstance }`. |
| ReportLoadInfo | `(FailoverUnitId failoverUnitId_, ReplicaRole::Enum replicaRole_, vector<LoadMetric> loadMetrics_)`; [common/ReportLoadInfo.h:72–78][report-load-info]. `isStateful_` member is **not** serialized. |
| LoadMetric | `(wstring name_, uint32 value_)`; [Reliability/LoadBalancing/LoadMetric.h:36–41][load-metric]. |
| LoadOrMoveCostDescription | `(Guid failoverUnitId_, wstring serviceName_, bool isStateful_, vector<LoadMetricStats> primaryEntries_, vector<LoadMetricStats> secondaryEntries_, map<NodeId,vector<LoadMetricStats>> secondaryEntriesMap_)`; [Reliability/LoadBalancing/LoadOrMoveCostDescription.h:89–104][load-description]. `isReset_` is not serialized. |
| LoadMetricStats | `(wstring name_, uint32 lastReportValue_, uint32 count_, double weightedSum_, double sumOfWeight_, StopwatchTime lastReportTime_)`; [Reliability/LoadBalancing/LoadMetricStats.h:46–57][load-stats]. |
| fm::NodeInfo | `StoreData base + (NodeInstance nodeInstance_, DateTime lastUpdated_, bool isUp_, bool isReplicaUploaded_, bool isNodeHealthReportedDuringDeactivate_, bool isNodeStateRemoved_, NodeDescription nodeDescription_, wstring actualUpgradeDomainId_, uint64 sequenceNumber_, fm::NodeDeactivationInfo deactivationInfo_, int64 healthSequence_, bool isNodeHealthReportedDuringUpgrade_, bool isPendingDeactivateNode_, bool isPendingFabricUpgrade_, vector<ApplicationIdentifier> pendingApplicationUpgrades_, DateTime nodeUpTime_, DateTime nodeDownTime_)`; [fm/NodeInfo.h:41–58,191–217][node-info]. DisabledPartitions/stale-cache members are not in the 17-field list. |
| fm::NodeDeactivationInfo | `(NodeDeactivationIntent::Enum intent_, NodeDeactivationStatus::Enum status_, vector<wstring> batchIds_, int64 sequenceNumber_, vector<NodeDeactivationIntent::Enum> intents_, DateTime startTime_)`; [fm/NodeDeactivationInfo.h:27–33,114–128][node-deactivation-info]. Pending safety-check wrappers are not serialized here. |
| fm::FailoverUnit | `StoreData base + (FT failoverUnitDesc_, wstring serviceName_, FailoverUnitFlags::Flags flags_, int64 lookupVersion_, DateTime lastUpdated_, vector<fm::Replica> replicas_, int64 updateVersion_, int64 healthSequence_, FailoverUnitHealthState::Enum currentHealthState_, wstring extraDescription_, DateTime reconfigurationStartTime_, DateTime placementStartTime_, int64 lastQuorumLossTime_)`; [fm/FailoverUnit.h:279–292,423–474][fm-ft]. |
| fm::Replica | `(ReplicaDescription replicaDesc_, ReplicaFlags::Enum flags_, DateTime lastUpdated_, uint64 serviceUpdateVersion_, int64 lastBuildTime_, DateTime lastUpDownTime_)`; [fm/Replica.h:215,294–308][fm-replica-h]. |
| fm::StoreData | Base derives FabricSerializable but declares **no FABRIC_FIELDS**; operationLSN and persistenceState are not an inherited on-wire payload; [fm/StoreData.h:12–37][store-data]. |
| Common::Uri | `(UriType::Enum type_, wstring scheme_, wstring authority_, UriHostType::Enum hostType_, wstring host_, int32 port_, wstring path_, wstring query_, wstring fragment_, vector<wstring> pathSegments_)`; [Common/Uri.h:87,110–119][uri]. UriType AuthorityAbEmpty=0/Absolute=1/Rootless=2/Empty=3; UriHostType None=0/IPv4=1/IPv6=2/RegName=3 (:13–20). Node fault domains are full Uri objects, not a lone URI string. |
| Common::ActivityId | `(Guid guid_, uint64 index_)`; [Common/ActivityId.h:69–73][activity-id]. Applies to optional FabricActivityHeader. |
| TimeSpan / DateTime / StopwatchTime | Primitive int64 ticks, no object wrapper; [TimeSpan.h:146–157][timespan], [DateTime.h:77–85][datetime], [StopwatchTime.h:51–60][stopwatch]. |
| FailoverUnitFlags::Flags | Primitive `(int32 value_)`, not LONG64 enum; [common/FailoverUnitFlags.h:60–64][ft-flags]. Flags None=0/Stateful=1/Persisted=2/NoData=4/ToBeDeleted=8/SwappingPrimary=16/Orphaned=32/Upgrading=64 (:16–26). |
| PartitionId | `typedef FailoverUnitId PartitionId`; [ServiceModel/reliability/failover/PartitionId.h:10][partition-id], therefore its Guid schema above, not an assumed bare Guid. |

Additional enum schema references:

* [NodeDeactivationIntent.h:12–19,31][deactivation-intent]:
  None=0, Pause=1, Restart=2, RemoveData=3, RemoveNode=4; explicitly blittable
  for vectors.
* [NodeDeactivationStatus.h:14–21,33][deactivation-status]:
  SafetyCheckInProgress=0, SafetyCheckComplete=1, DeactivationComplete=2,
  ActivationInProgress=3, None=4.
* [common/ReplicaFlags.h:12–27][replica-flags]: integer bitmask enum,
  None=0 through ToBeDroppedForNodeDeactivation=0x1000, with each native
  bit named there (retained GFUM field).
* [fm/FailoverUnitHealthState.h:14–29][ft-health]: native values 0–12,
  Invalid through PlacementStuckAtZeroReplicaCount (retained GFUM field).
* [ServiceModel/UpgradeType.h:12–20][upgrade-type]:
  Invalid=0, Rolling=1, Rolling_ForceRestart=2, Rolling_NotificationOnly=3.

Scalar adapters, aliases and enum declarations are in the pinned definitions
referenced above. Detailed scalar widths/SDK values and platform-specific
primitive representation are conformance inputs, not evidence that native
code ran. See the selected-pair section for the precise nested types that the
first codec must cover.

## Exact selected stateless entity requirements

### Native AddInstance decision flow

1. The source FM creates AddInstance only for a **stateless** FT replica in
   **InBuild**, after deletion/to-be-dropped branches; PendingTask :180–201.
   AddInstanceAction targets that replica's FederationNodeInstance and uses
   `CreateReplicaMessageBody(true)`. This selects the service package **target
   version for that node upgrade domain**, and the 4-argument body constructor
   overrides **both** service and replica package versions
   ([Replica.cpp:632–648][fm-replica], [ReplicaMessageBody.h:27–36][replica-body]).
2. RA must be open, owner-ready (post-NodeUpAck), decode the **whole body**,
   validate generation and FT staleness before execution. An empty map entry
   is permitted by FC but not durable state or runtime success.
3. [RA:4313–4345][ra-main] rejects fabric-upgrading node **silently** (no error
   reply), and owner-deactivated node with **RANotReadyForUse** echoing incoming
   FT/replica. Native tests [AddFailoverUnitChecks:95–115][add-check-tests].
4. Create missing FT from incoming FT ID/consistency description/service;
   update service description when valid; mark upload knowledge
   ([RA:1658–1662,4279–4293][ra-main]). A bounded slice cannot skip identity/
   epoch/service-version checks merely because no Hosting adapter exists.
5. If local FT **Open**:
   * incoming replica ID greater than local: start Drop close of old replica,
     **no AddInstance success**, retained replacement payload or automatic reopen.
     Actual close finish consumer [RA:671–706][ra-main] does not reopen Drop;
     a later FM resend is required;
   * same instance: if local **Ready**, enqueue Success reply using local
     FT/replica; if not ready, no success; return;
   * other cases do not gain a newly invented success path.
6. If local FT **Closed**:
   * incoming instance greater: require local role None; create role None with
     default ReplicaDeactivationInfo, start native open retry;
   * equal instance: send dropped-state notification, not success;
   * incoming instance older: send dropped-state notification **and**
     AddInstanceReply **StaleRequest**, with current FT and requested replica.
   Entire flow [RA:1664–1724][ra-main].
7. [RA:750–773][ra-main] calls EnableUpdate and native StartCreateLocalReplica.
   Role None is explicitly stateless (test-assert not stateful)
   [FT:300–305][ft]. Open retry requires readiness and resolves registration
   before deferred RAP request [RA:850–879][ra-main],
   [FT:5143–5194][ft]. RAServiceTypeNotRegistered means **continue retry**,
   not immediate successful instance or generic failed request.
8. Native success sets local state **Ready** for stateless and clears open
   pending after actual RAP open success
   [FT:5250–5335][ft]. FinishOpenLocalReplica selects AddInstanceReply for
   stateless [RA:883–902][ra-main]. The bounded seam accepts trusted simulated
   raw RAP completion, not live Hosting/RAP proof; its own Add store commit
   must not turn into this success.
   Fatal open errors propagate the native error path; retry-threshold behavior
   is at [FT:5209–5279][ft], not a fixed “any error is StaleRequest” rule.
9. FM receives ReplicaReplyMessageBody, ignores if replica missing/not
   InBuild/not Up; otherwise CompleteBuildReplica. Success records endpoints,
   package version and Ready; failure marks dropped
   [fm-processor:22–43,92–136][fm-processor]. An AddInstanceReply is not merely
   an operation-ticket disposition.

### Native entity execution and tests

* Map get-or-create allocates an empty entry without persistence
  [Infrastructure.EntityMap.h:51–84][entity-map].
* Private write-state and commit description are handled through the locked
  entity; execute list acquires entity lock, processes handlers, then starts
  commit and only after EndCommit invokes FinishProcess/actions
  [EntityJobItemListExecutorAsyncOperation.h:48–163][entity-executor].
  Specifically [Infrastructure.EntityState.h:84–107][entity-state] clones the
  current snapshot for write lock acquisition; committed readers retain the
  published snapshot. [Infrastructure.LockedEntityPtr.h:171–181][locked-entity]
  places the proposed snapshot in the commit description. Durable update
  cannot be downgraded by a subsequent EnableInMemoryUpdate (:185–209).
* Map's durable path serializes proposed state, awaits entry commit, then
  calls `UpdateMapOnCommitComplete(error.IsSuccess())`
  [entity-map:228–286][entity-map]. On failure that function returns without
  replacing state; on success it deletes/sets committed data
  (:339–369). Memory-only path skips store and updates the map (:230–236).
  In-memory inserts are forbidden (:178).
* Job actions run only if handler was not dropped and commit succeeded;
  otherwise they are cancelled. Native queue actions execute **while the
  entity lock is held**, justified by native set-membership ordering; this is
  not permission for arbitrary callbacks under the Rust store lock.
  [Infrastructure.EntityJobItem.h:232–292][entity-job].
* Commit failures can cause fail-fast for job descriptions that require it,
  excluding RAStoreNotUsable/ObjectClosed/NotPrimary
  [entity-job:295–314][entity-job]. Do not claim every native failure is merely
  a returned error, or every native error means an unknown commit outcome.
* [Infrastructure.StateMachineActionQueue.cpp:23–56][action-queue] prevents
  consuming a queue twice and separates PerformAction/CancelAction.
  This supports executor-local at-most-once dispatch, **not** network exactly-once.

Focused source test anchors:

| Invariant | Native tests |
|---|---|
| Empty map allocation not persistence; failed insertion stays Created | [Test.Unit.Infrastructure.EntityMap.cpp:512–535][entity-map-tests]. |
| Failed delete stays Inserted; failed update keeps old values | [EntityMap tests:564–589][entity-map-tests]. |
| Explicit in-memory update changes memory; does not rewrite persisted field | [EntityMap tests:591–598,1019–1025][entity-map-tests]. |
| Read lock retains old snapshot while write work changes/commits | [EntityMap tests:1193–1215][entity-map-tests]. |
| Single writer violation asserts | [EntityMap tests:1175–1182][entity-map-tests]. |
| Commit failure cancels action queue | [Test.Unit.Infrastructure.EntityJobItem.cpp:474–490][entity-job-tests]. |
| Queue execution still holds entity lock | [EntityJobItem tests:492–506][entity-job-tests]. |
| Work completion occurs after lock release, even failure path completes work | [EntityJobItem tests:532–542,555–571][entity-job-tests]. |
| New same-entity work remains unscheduled until current entity lock released | [Test.Unit.Infrastructure.EntityScheduler.cpp:249–282][scheduler-tests]. |
| Fail-fast policy and closing/not-primary exclusions | [EntityJobItem tests:443–472][entity-job-tests]. |
| Selected request stale epoch, incarnation, closed older instance, open/close transition | [Test.StateMachine.cpp:3552–3605][ra-tests]. |
| Selected request node-not-ready no reply | [Test.StateMachine.cpp:5529–5538][ra-tests]. |

**Evidence boundary:** these native tests were read, not executed.
Unknown store completion, caller cancellation ownership, retaining an
operation ticket/fence until resolution, and eventual progress after actual
outcome are **the foundation's Rust execution requirements**, tested by
[the selected entity barriers](../../crates/libs/fube-ra/tests/entity.rs), not
claims established by a similarly named native test. The native definite
commit-result publication/effect ordering above is the source grounding.

## Whole-registry exclusions, aliases, and native endpoint gaps

The accompanying CSV lists all 119 initializers with line, actual actor,
classification and evidence key. Its 53 nonboundary entries reconcile as:

* `ChangeNotification`, `ChangeNotificationAck`, `ChangeNotificationChallenge`:
  common token-range update operation ([ChangeNotificationOperation.cpp:20–77][change-operation])
  ↔ [FM:1914–1968][fm]; not RA replica lifecycle.
* Create/Update/UpdateSystem/DeleteService and application create/delete/update:
  ServiceAdminClient/common request operations ↔ FM common queue
  ([ServiceAdminClient.cpp:380–529][admin], [fm-queue:106–141][fm-queue]).
  Reply action/actor asymmetries are preserved: DeleteApplicationReply,
  CreateApplicationReply and UpdateApplicationReply use **common-to-FM
  factories even when actually returned as correlated FM replies**.
* ServiceTableRequest/ServiceTableUpdate: resolver request/broadcast
  ([ServiceResolverImpl.cpp:72][resolver], [FM:2221–2256][fm],
  [fm/FMServiceLookupTable.cpp:224][lookup]); actor ServiceResolver for update,
  not a peer RA configuration.
* DeactivateNode/ActivateNode, DeactivateNodes, NodeDeactivationStatus,
  RemoveNodeDeactivation, NodeStateRemoved, RecoverPartitions/Partition/
  ServicePartitions/SystemPartitions: common **administrative** operations,
  not NodeActivate/DeactivateRequest RA state-machine exchanges. FM
  dispatch [FM:1089–1124][fm], processing :1161–1573; callers
  [admin:220–285,805–862,1290–1294,1546–1561][admin].
* QueryRequest/QueryReply: common FM query and separately a **client→RA**
  query path, which reuses action but replaces routing actor; actual RA
  dispatch [handler:411–414][handler] and responses
  [Query.QueryUtility.cpp:50–76][query-utility]. Not RA↔FM protocol merely
  because both implement the same action name.
* ReportFaultRequest/Reply: actual actions **ClientReportFaultRequest /
  ClientReportFaultReply**, actors RA/RS, client→RA request-response
  [handler:415–418][handler], [RA:1592][ra-main].
  Not RAP's local RAReportFault nor RA→FM DatalossReport.
* ApplicationUpgradeRequest/Reply are wire actions **UpgradeRequest /
  UpgradeReply**, common administration ↔ FM
  [fm-queue:122–125][fm-queue], [FM:1694–1736][fm].
  FabricUpgradeRequest/Reply similarly administrative; distinct
  from NodeFabricUpgradeRequest/Reply.
* ServiceDescriptionRequest/Reply, ResetPartitionLoad/Reply,
  ToggleVerboseServicePlacementHealthReporting/Reply: common administrative
  operations ([admin:986–1102][admin], [FM:1129–1139,1634–1670,2861–2919][fm]).
  Native ResetPartitionLoad and Toggle handlers actually build replies
  using the **request** factory at :2903 and :2917; their separate Reply
  definitions have no production references in the reliability tree.
* AvailableContainerImages: common ReliabilitySubsystem→FM image reporting,
  [RS:528–542][rs] → [FM:1042–1044,2957–end][fm];
  body [AvailableContainerImagesMessageBody.h:37–41][images-body]
  `(wstring nodeId_, vector<wstring> availableImages_)`.
  This is explicit common adjunct reporting, not an omitted RA handler.
* `DropReplica`/`DropReplicaReply`: only static declarations
  [RSMessage.h:333–334][registry-h]. No initializer or accessor; actual
  [DropReplicaAction at fm-send:193–199][fm-send] sends **DeleteReplica**.
  Do not mint two new wire actions from header declarations.
* PartitionNotification's missing FM endpoint and retained ReplicaDown/
  ReplicaDropped receive-only remnants are documented above. Only
  ChangeConfigurationReply is explicitly `Deprecated` in RA metadata.

Replacing Federation delivery changes none of the required 66 action
contracts, the peer continuation direction, generation domains, body fields,
or semantic retry completion. The native `#pragma region Federation messages`
label in metadata denotes a transport path; it does not remove reliability
ownership of GetLSN/CreateReplica/Deactivate/Activate.

## Native documentation and verification provenance

Native reference docs are plain Markdown: [root README.md:5–6,40–105][native-readme],
`docs/README.md:1` calls docs a placeholder; architecture navigation is
`docs/architecture/README.md`. README documents `./runbuild.sh` (Docker-based
full native build) and approximately 70 GB build space. RA production target
is `objects_FailoverRA`, test subdirectory at
[ra/CMakeLists.txt:192–195][ra-cmake]. The Boost executable uses
`${exe_FailoverRA.Test}` and explicitly includes EntityMap/EntityJobItem tests
([ra/test/CMakeLists.txt:8–10,72–75][ra-test-cmake]). These facts are not a
request to build the full reference tree.

The inventory's native research did not execute full RA/FM native tests.
The later [codec producer/consumer](../../tests/ra_protocol/README.md) compiles
and executes only the native serialization subset, with disclosed schema and
platform adapters. No full SF tree build, running FM/RA or publication is claimed.

## Explicit remaining evidence limits

1. Source inventory/classification is complete; **protocol implementation is
   not**. The bounded mappings above do not establish complete RA handler,
   lifecycle or runtime coverage. Non-RA endpoints are cataloged for context.
2. PartitionNotification has an actual RA sender and RA reply handler, but no
   evidenced FM receiver/reply producer at the pinned revision. Native RA
   synthetic tests do not establish this missing endpoint.
3. Base-only closed GetLSNReply has executed source-stream evidence: native
   derived decoding preserves the base and defaults the missing deactivation
   scope. This is not an end-to-end production C++ handler qualification.
4. The selected pair now has executed native-produced inputs and native decoder
   field comparisons through the source-baseline stream/schema-adapter oracle,
   including nonempty/inherited scaling and malformed inputs. Full original
   production C++ RA classes/handlers and independently pinned deployed-binary
   interoperability remain unverified, separate evidence gates.

[registry]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/common/RSMessage.cpp#L32-L250
[registry-h]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/common/RSMessage.h
[actor]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Transport/Actor.h
[actor-header]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Transport/ActorHeader.h
[action-header]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Transport/ActionHeader.h
[priority-header]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Transport/HighPriorityHeader.h
[timeout-header]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Transport/TimeoutHeader.h
[activity-header]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Transport/FabricActivityHeader.h
[header-ids]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Transport/MessageHeaderId.h
[generation-header]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/common/GenerationHeader.h#L11-L42
[generation-number]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/GenerationNumber.h
[federation]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/FederationWrapper.cpp
[fm-transport]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/ra/Communication.FMTransport.h#L45-L63
[fm-send]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/fm/SendMessageAction.cpp#L28-L47
[send-actions]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/ra/Infrastructure.SendMessageActions.h#L53-L88
[message-utility]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/ra/Infrastructure.MessageUtility.h
[handler]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/ra/MessageHandler.cpp#L44-L93
[metadata]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/ra/Communication.MessageMetadataTable.cpp#L21-L85
[metadata-type]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/ra/Communication.MessageMetadata.h
[message-context]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/ra/MessageContext.h#L96-L153
[traits]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/ra/infrastructure.FailoverUnitEntityTraits.cpp#L135-L283
[fm]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/fm/FailoverManager.cpp
[fm-task]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/fm/FailoverUnitMessageTask.cpp
[ra-main]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/ra/ReconfigurationAgent.cpp#L1639-L1724
[build-callback]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/ra/ReconfigurationAgent.cpp#L4027-L4092
[build-ipc]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/ra/MessageHandler.cpp#L335-L384
[fm-action]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/ra/Infrastructure.SendMessageActions.h#L14-L50
[build-retry]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/ra/ReconfigurationAgent.cpp#L1848-L1949
[fm-idle-tests]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/fm/Rebuild.Test.cpp#L163-L201
[fm-idle-merge]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/fm/InBuildFailoverUnit.cpp
[fm-replica]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/fm/Replica.cpp
[fm-processor]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/fm/FailoverUnitMessageProcessor.cpp
[pending]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/fm/PendingTask.cpp
[ft]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/ra/FailoverUnit.cpp
[busy]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/fm/FailoverUnitJobQueue.cpp
[fm-builder]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/ra/Communication.FMMessageBuilder.cpp
[upload-processor]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/ra/Node.PendingReplicaUploadStateProcessor.cpp
[fm-queue]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/fm/CommonJobQueue.cpp
[replicas-update]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/fm/ReplicasUpdateOperation.cpp
[down-operation]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/fm/ReplicaDownOperation.cpp
[rs]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/ReliabilitySubsystem.cpp
[nodeup]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/common/NodeUpOperation.cpp
[nodeup-processor]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/ra/NodeUpAckProcessor.cpp
[send-receive]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/common/SendReceiveToFMOperation.cpp
[rebuild]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/fm/RebuildContext.cpp
[generation-state]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/ra/GenerationStateManager.cpp
[lfum-operation]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/common/RALFUMUploadOperation.cpp
[service-update]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/ra/Node.ServiceTypeUpdateProcessor.cpp
[activation]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/ra/Node.NodeDeactivationMessageProcessor.cpp
[activation-state]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/ra/Node.NodeDeactivationState.cpp
[node-cache]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/fm/NodeCache.cpp
[deactivate-context]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/fm/DeactivateNodesContext.cpp
[update-context]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/fm/UpdateServiceContext.cpp
[upgrade]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/fm/Upgrade.cpp
[upgrade-processor]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/ra/Upgrade.UpgradeMessageProcessor.cpp
[application-upgrade-context]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/fm/ApplicationUpgradeContext.cpp
[fabric-upgrade-context]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/fm/FabricUpgradeContext.cpp
[serialization]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Common/FabricSerializationHelper.h
[replica-body]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/common/ReplicaMessageBody.h#L15-L56
[replica-reply]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/common/ReplicaReplyMessageBody.h#L15-L43
[delete-body]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/common/DeleteReplicaMessageBody.h
[ra-replica-body]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/common/RAReplicaMessageBody.h
[config-body]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/common/ConfigurationMessageBody.h
[config-reply]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/common/ConfigurationReplyMessageBody.h
[doreconfig-body]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/common/DoReconfigurationMessageBody.h#L10-L45
[activate-body]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/common/ActivateMessageBody.h
[deactivate-body]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/common/DeactivateMessageBody.h
[getlsn-body]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/common/GetLSNReplyMessageBody.h
[ft-body]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/common/FailoverUnitMessageBody.h
[ft-reply]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/common/FailoverUnitReplyMessageBody.h
[replicaup-body]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/common/ReplicaUpMessageBody.h#L56-L76
[replicalist-body]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/common/ReplicaListMessageBody.h
[nodeup-body]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/common/NodeUpMessageBody.h
[nodeupack-body]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/common/NodeUpAckMessageBody.h
[proposal-body]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/common/GenerationProposalReplyMessageBody.h
[genupdate-body]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/common/GenerationUpdateMessageBody.h
[lfum-body]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/common/LFUMMessageBody.h
[gfum-body]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/fm/GFUMMessageBody.h
[type-update-body]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/common/ServiceTypeUpdateMessageBody.h
[type-reply-body]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/common/ServiceTypeUpdateReplyMessageBody.h
[type-notification-body]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/common/ServiceTypeNotificationRequestMessageBody.h
[type-notification-reply-body]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/common/ServiceTypeNotificationReplyMessageBody.h
[partition-body]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/common/PartitionNotificationMessageBody.h
[nodeactivate-body]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/common/NodeActivateRequestMessageBody.h
[nodedeactivate-body]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/common/NodeDeactivateRequestMessageBody.h
[nodeactivate-reply-body]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/common/NodeActivateReplyMessageBody.h
[nodedeactivate-reply-body]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/common/NodeDeactivateReplyMessageBody.h
[service-request-body]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/common/NodeUpdateServiceRequestMessageBody.h
[service-reply-body]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/common/NodeUpdateServiceReplyMessageBody.h
[upgrade-body]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/common/UpgradeDescription.h
[upgrade-reply-body]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/common/NodeUpgradeReplyMessageBody.h
[fabric-upgrade-body]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/ServiceModel/FabricUpgradeSpecification.h
[fabric-upgrade-reply-body]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/common/NodeFabricUpgradeReplyMessageBody.h
[load-body]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/common/ReportLoadMessageBody.h
[ft-description]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/common/FailoverUnitDescription.h#L71-L80
[ft-description-cpp]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/common/FailoverUnitDescription.cpp
[ft-id]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/ServiceModel/reliability/failover/FailoverUnitId.h
[cu-description]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/ServiceModel/reliability/failover/ConsistencyUnitDescription.h
[cu-id]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/ServiceModel/reliability/failover/ConsistencyUnitId.h
[epoch]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/ServiceModel/reliability/failover/Epoch.h
[replica-description]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/common/ReplicaDescription.h#L119-L164
[replica-description-cpp]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/common/ReplicaDescription.cpp
[role]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/common/ReplicaRole.h
[states]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/common/ReplicaStates.h
[node-instance]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/ServiceModel/federation/NodeInstance.h
[node-id]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/ServiceModel/federation/NodeId.h
[large-integer]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Common/LargeInteger.h
[service-description]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/ServiceModel/reliability/failover/ServiceDescription.h#L200-L254
[service-description-cpp]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/ServiceModel/reliability/failover/ServiceDescription.cpp
[service-type-id]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/ServiceModel/ServiceTypeIdentifier.h
[package-id]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/ServiceModel/ServicePackageIdentifier.h
[app-id]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/ServiceModel/ApplicationIdentifier.h
[package-version-instance]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/ServiceModel/ServicePackageVersionInstance.h
[package-version]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/ServiceModel/ServicePackageVersion.h
[app-version]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/ServiceModel/ApplicationVersion.h
[rollout-version]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/ServiceModel/RolloutVersion.h
[correlation]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/ServiceModel/reliability/failover/ServiceCorrelationDescription.h
[metric]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/ServiceModel/reliability/failover/ServiceLoadMetricDescription.h
[placement]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/ServiceModel/ServicePlacementPolicyDescription.h
[scaling-policy]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/ServiceModel/reliability/failover/ServiceScalingPolicyDescription.h
[scaling-trigger]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/ServiceModel/reliability/failover/ScalingTrigger.h
[partition-trigger]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/ServiceModel/reliability/failover/AveragePartitionLoadScalingTrigger.h
[service-trigger]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/ServiceModel/reliability/failover/AverageServiceLoadScalingTrigger.h
[scaling-mechanism]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/ServiceModel/reliability/failover/ScalingMechanism.h
[instance-mechanism]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/ServiceModel/reliability/failover/InstanceCountScalingMechanism.h
[partition-mechanism]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/ServiceModel/reliability/failover/AddRemoveIncrementalNamedPartitionScalingMechanism.h
[error]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Common/ErrorCode.h#L80-L96
[error-cpp]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Common/ErrorCode.cpp
[errors]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Common/ErrorCodeValue.h
[timespan]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Common/TimeSpan.h
[guid]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Common/Guid.h
[constants]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/common/Constants.cpp
[fabric-types]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/prebuilt/sdk/FabricTypes.h
[rollout-defaults]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/ServiceModel/RolloutVersion.cpp
[app-defaults]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/ServiceModel/ApplicationVersion.cpp
[package-defaults]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/ServiceModel/ServicePackageVersion.cpp
[version-defaults]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/ServiceModel/ServicePackageVersionInstance.cpp
[deactivation-info]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/common/ReplicaDeactivationInfo.h
[deactivation-info-impl]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/common/ReplicaDeactivationInfo.cpp
[ft-info]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/common/FailoverUnitInfo.h
[replica-info]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/common/ReplicaInfo.h
[node-description]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/common/NodeDescription.h
[fabric-version-instance]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Common/FabricVersionInstance.h
[fabric-version]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Common/FabricVersion.h
[fabric-code-version]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Common/FabricCodeVersion.h
[fabric-config-version]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Common/FabricConfigVersion.h
[app-upgrade]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/ServiceModel/ApplicationUpgradeSpecification.h
[package-upgrade]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/ServiceModel/ServicePackageUpgradeSpecification.h
[type-removal]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/ServiceModel/ServiceTypeRemovalSpecification.h
[resource-governance]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/ServiceModel/ServicePackageResourceGovernanceDescription.h
[images-description]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/ServiceModel/CodePackageContainersImagesDescription.h
[type-info]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/common/ServiceTypeInfo.h
[versioned-type]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/ServiceModel/VersionedServiceTypeIdentifier.h
[report-load-info]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/common/ReportLoadInfo.h
[load-metric]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/LoadBalancing/LoadMetric.h
[load-description]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/LoadBalancing/LoadOrMoveCostDescription.h
[load-stats]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/LoadBalancing/LoadMetricStats.h
[node-info]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/fm/NodeInfo.h
[node-deactivation-info]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/fm/NodeDeactivationInfo.h
[fm-ft]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/fm/FailoverUnit.h
[fm-replica-h]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/fm/Replica.h
[store-data]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/fm/StoreData.h
[entity-map]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/ra/Infrastructure.EntityMap.h#L228-L286
[entity-executor]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/ra/Infrastructure.EntityJobItemListExecutorAsyncOperation.h
[entity-job]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/ra/Infrastructure.EntityJobItem.h
[action-queue]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/ra/Infrastructure.StateMachineActionQueue.cpp
[entity-map-tests]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/ra/Test.Unit.Infrastructure.EntityMap.cpp
[entity-job-tests]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/ra/Test.Unit.Infrastructure.EntityJobItem.cpp#L443-L571
[ra-tests]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/ra/Test.StateMachine.cpp
[add-check-tests]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/ra/Test.StateMachine.AddFailoverUnitChecks.cpp
[fm-tests]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/fm/StateMachineTask.Test.cpp
[delete-tests]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/ra/Test.StateMachine.DeleteReplica.cpp
[lifecycle-tests]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/ra/Test.StateMachine.ReplicaLifecycle.cpp
[rebuild-tests]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/ra/Test.StateMachine.Rebuild.cpp
[doreconfig-tests]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/ra/Test.StateMachine.DoReconfiguration.cpp
[reconfiguration-tests]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/ra/Test.StateMachine.Reconfiguration.cpp
[close-tests]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/ra/Test.StateMachine.Close.cpp
[replicaup-tests]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/ra/Test.StateMachine.ReplicaUpReply.cpp
[last-tests]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/ra/Test.StateMachine.LastReplicaUp.cpp
[ack-tests]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/ra/Test.StateMachine.ReplicaUploadAcknowledgement.cpp
[endpoint-tests]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/ra/Test.StateMachine.EndpointPublish.cpp
[endpoint-state]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/ra/EndpointPublishState.cpp
[nodeup-tests]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/ra/Test.StateMachine.NodeUpAckProcessing.cpp
[nodeup-factory-tests]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/ra/Test.Unit.NodeUpOperationFactory.cpp
[service-type-tests]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/ra/Test.StateMachine.ServiceTypeEnabledDisabled.cpp
[service-notification-tests]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/ra/Test.StateMachine.ServiceTypeNotification.cpp
[partition-tests]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/ra/Test.StateMachine.PartitionEnabledDisabled.cpp
[activation-tests]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/ra/Test.StateMachine.NodeActivationDeactivation.cpp
[update-tests]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/ra/Test.StateMachine.UpdateserviceDescription.cpp
[upgrade-tests]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/ra/Test.Unit.UpgradeMessageProcessor.cpp
[cancel-tests]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/ra/Test.StateMachine.CancelUpgradeContext.cpp
[fabric-check-tests]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/ra/Test.Unit.Upgrade.FabricUpgradeStalenessChecker.cpp
[load-tests]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/ra/Test.StateMachine.ResourceMonitorProcessing.cpp
[change-operation]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/ChangeNotificationOperation.cpp
[admin]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/ServiceAdminClient.cpp
[resolver]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/ServiceResolverImpl.cpp
[lookup]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/fm/FMServiceLookupTable.cpp
[query-utility]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/ra/Query.QueryUtility.cpp
[images-body]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/common/AvailableContainerImagesMessageBody.h
[native-readme]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/README.md
[ra-cmake]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/ra/CMakeLists.txt
[ra-test-cmake]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/ra/test/CMakeLists.txt
[getlsn-tests]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/ra/Test.StateMachine.GetLsn.cpp
[getlsn-reply-tests]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/ra/Test.StateMachine.GetLSNReply.cpp
[trigger-implementation]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/ServiceModel/reliability/failover/ScalingTrigger.cpp#L41-L79
[mechanism-implementation]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/ServiceModel/reliability/failover/ScalingMechanism.cpp#L41-L69
[activation-mode]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/ServiceModel/ServicePackageActivationContext.h#L10-L16
[trigger-kind]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/ServiceModel/reliability/failover/ScalingTriggerKind.h#L12-L17
[mechanism-kind]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/ServiceModel/reliability/failover/ScalingMechanismKind.h#L12-L17
[timespan-implementation]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Common/TimeSpan.cpp#L13-L14
[uri]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Common/Uri.h#L87
[activity-id]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Common/ActivityId.h#L69-L73
[datetime]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Common/DateTime.h#L77-L85
[stopwatch]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Common/StopwatchTime.h#L51-L60
[ft-flags]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/common/FailoverUnitFlags.h#L16-L64
[partition-id]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/ServiceModel/reliability/failover/PartitionId.h#L10
[entity-state]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/ra/Infrastructure.EntityState.h#L84-L107
[locked-entity]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/ra/Infrastructure.LockedEntityPtr.h#L171-L209
[scheduler-tests]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/ra/Test.Unit.Infrastructure.EntityScheduler.cpp#L249-L282
[deactivation-intent]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/ServiceModel/reliability/failover/NodeDeactivationIntent.h#L12-L31
[deactivation-status]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/ServiceModel/reliability/failover/NodeDeactivationStatus.h#L14-L33
[replica-flags]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/common/ReplicaFlags.h#L12-L27
[ft-health]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/fm/FailoverUnitHealthState.h#L14-L29
[upgrade-type]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/ServiceModel/UpgradeType.h#L12-L20
