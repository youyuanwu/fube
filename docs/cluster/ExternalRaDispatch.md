# Fube RA dispatch contract and configured transport

**Status: native core and caller-driven `ControlledNode` implemented.
Two-node Hosting/RAP qualification covers selected FM handovers and refusals.**
The contract follows the [Fube RA port design](RustRaPort.md#native-reliability-message-preservation)
and [native message catalog](NativeRaProtocol.md). The Rust sketches
describe the target API, not a complete available implementation.
[R9 logical FM transport](#r9-logical-fm-transport) is opt-in through
`LogicalNode`. An explicit exact retry can supersede a qualified
unsent build, repair Idle removal or final configuration result. For a
fenced repair Idle, [R24](#r24-fm-removal-instead-of-add-replay) instead
retires the obsolete Add on committed removal intent. [R10](#r10-replay-after-peer-exit)
adds a bounded exception for one fenced peer after volatile 3/2 failover
or removal.

## Decision

**Fube defines the reliability contract.** The Reconfiguration Agent (RA)
decides which actions to issue. The dispatch core preserves their logical
destinations, ordering, retry rules and completion conditions. A transport
profile delivers those actions. An embedding host supplies authority and
routes within that profile; it cannot redefine what an action means or
what counts as success.

```text
       local::Node: fube-ra, Hosting, lease, application / RAP IPC
                | committed effects       ^ admitted commands
                v                         |
       fube-node::control: native dispatch core
                | logical actions         ^ delivery observations, replies
                v                         |
       one transport profile per Node
          +-- configured links: Adapter or ControlledNode
          |      +-- host: discovery, authority, routing, supervision
          +-- LogicalNode: owned ordinary FM route, configured peers
```

The Failover Manager (FM) owns membership and intent. `local::Node` remains
the sole consumer of RA effects and executes Hosting and RA proxy (RAP)
work. Application copy and replication stay on their own connections.
The first implementation preserves the [standalone runner's fixed-source
profile](ExternalFmContainerNode.md#connections-and-addresses) and existing
recovery refusals. It adds no new crate, wire fields, persistent outbox,
Federation implementation or restart support.

## Native dispatch contract

This is the common boundary inside `fube-node::control`, not a second
public queue. A future transport must be able to implement it without
creating a `Link`, acquiring a `RebindPermit` or emulating a host's
handover procedure.

### Destinations and scope

```rust
enum ManagerId { Fm, Fmm }
enum Destination { Manager(ManagerId), Peer(NodeInstance) }
enum ActionScope {
    Node,
    Entity { partition: PartitionId, epoch: Option<Epoch> },
    Batch,
}

struct Offer {
    id: ActionId,
    destination: Destination,
    kind: ActionKind,
    scope: ActionScope,
}
```

- A [manager action][sf-actions] selects the ordinary FM or Failover
  Manager Master (FMM), not a socket or the sender of an earlier command.
  Keep readiness, proposed/receive/send generations, inventory and report
  obligations independent per manager. Never fall back from FMM to FM.
  A peer action targets the exact RA-selected `NodeInstance`. Use the
  [appropriate domain's send generation][sf-generation] for peer headers;
  do not add a generation to ordinary FM one-way messages.
- Scope describes the native work, not the number of transport attempts.
  For a [batched `ReplicaUp`][sf-batch], Fube owns the normal and dropped
  lists, final-upload flag, manager and [per-entity sequence numbers][sf-sequence].
  A write cannot clear the batch. Apply native reply rules to each
  reported lifetime; a stale completion cannot clear a newer report.
  The host cannot split, merge or acknowledge a batch.
- The live profile supports the ordinary FM and existing single-entity
  reporting. Reject unsupported manager or batch operations explicitly
  before dispatch. Representing these variants does not enable FMM,
  multi-partition reporting or FM-service replica execution.

### Ordering and ownership

Release effects only after the authorizing transition commits. Preserve
[enqueue order within a committed action sequence][sf-order], including
across local, peer and FM work. Record the sequence and position before
splitting work into queues. A later action becomes eligible only after
earlier actions have been handed off in order and any required native
barriers have completed. A handoff is not a socket write or semantic ACK.
Do not serialize unrelated entities or require network completions in
enqueue order unless the protocol requires it.

The core owns the immutable action and applies native validity checks
before handoff. A profile reports what happened to an attempt; only the
core and RA can decide whether to retire, retry, regenerate or supersede
the underlying work. Keep these lifetimes distinct:

| Lifetime | Identity and completion |
|---|---|
| Native obligation | Entity or node state, manager domain and protocol stage. Ends on the action-specific transition, ACK or supersession. Some one-way results require no ACK. |
| Logical action or request | One owner-local `ActionId` and typed payload. A regenerated action gets a fresh ID. A retry of a frozen request retains its body and operation identity. |
| Delivery attempt | One route selection, attempt ID and deadline. Settle at most once. A local write is not proof of remote processing. |
| Correlated exchange | One request attempt and its original response context. A late response cannot complete another attempt. |

For example, a [local failover-unit map (LFUM) upload][sf-upload] freezes one inventory. A
[native request retry][sf-request] can resolve the logical manager again
and start a **new** correlated attempt. It never moves an in-flight
request onto a different connection. Only the matching current receive
generation can advance send generation. A stricter profile may refuse
to retry across a binding change.

### Transport profiles

| Event | Configured links (initial) | Native SF behavior to accommodate in a future profile |
|---|---|---|
| FM location unknown | Defer the offer and retain bounded work. | [Federation can drop a one-way send and start resolution][sf-routing]. Regeneration depends on the action. |
| Possible submission, no proof of delivery | Block FM rebinding on uncertainty. | Report routing loss without treating it as a semantic ACK or a universal Node failure. |
| Manager location changes | Fence and drain the original binding. | Resolve the current logical manager. A location change alone does not imply a new generation or rebuild. |
| Peer unavailable | Retain eligible work for the exact incarnation. | [Send or route to the exact incarnation][sf-peer]; native state determines later resends. |

Profile selection is a construction-time capability, not a per-message
host override. No profile may invent completion, bypass admission or
retarget an attempt. The right column is a portability requirement, not
permission to discard work in the configured profile.

## Why split the adapter?

The [configured adapter](../../crates/libs/fube-node/src/control/mod.rs)
is the first routing policy over the native core. It is shared by the
[local cluster](../../crates/tools/fube-cluster/src/node.rs) and the
[standalone runner](../../crates/tools/fube-node-runner/src/lib.rs).
An embedding API can reuse the same native checks without running
`Adapter` as a parallel consumer on the same Node.

Consider a Primary building a replacement Idle:

1. The host admits the authorized FM's `AddReplica` through native ingress.
   The RA commits its transition and selects an exact `PeerCreateReplica`
   destination. The transport resolves that incarnation.
2. The peer's `CreateReplicaReply` lets the RA request `BuildIdle` locally.
   RAP and the application perform the build. The external dispatcher
   neither receives that local action nor manufactures its completion.
3. The committed result produces `AddReplicaReply`. If the FM route is
   absent, the Idle can be ready while delivery is still pending. A later
   write does not prove FM acceptance. Only the FM can decide to admit the
   Idle through a separate `DoReconfiguration`.

Exposing `Executor::take_effects` would bypass local execution. Exposing only
`Node::take_external_up_to` would miss the build reply. Replacing a live
adapter would lose timers, ACK tracking and retired peer identities.

## Configured transport profile

Before live dispatch, [RA startup](RustRaPort.md#r1-startup-and-replica-reporting)
can use `Targets::bootstrap_ra` for an exclusive executor with empty or
closed volatile inventory. The startup driver alone receives on that FM link.
It handles batched reports separately from the live single-FT report slot.
Do not run `bootstrap_fresh` as well, race another receiver, or interpret
startup completion as serving authority. Existing launchers use only
`bootstrap_fresh`; neither launcher reloads an RA store.

For [dual-manager startup and generation exchanges](RustRaPort.md#r6d-live-manager-routing),
construct the executor with `new_with_fmm_session`. Keep the ordinary
`Role::Node` / `Role::Fm` link and configure `Role::NodeToFmm` / `Role::Fmm`
with `for_fm_replica = true` on a separate link. Use separate `Targets`
sets if the managers share a Node ID. Run `bootstrap_ra` once per owner,
then pass each original incoming frame and link to `Ingress::generation_ra`.
Poll `Retained` on the same executor and link. Call `LfumUploadState::advance_ra`
for each link and pass each `receive` result to `complete_ra` on that
executor. Neither manager can acknowledge or retry the other's upload.
This opt-in path does not attach a second manager to `ControlledNode`.

[`control::ControlledNode`](../../crates/libs/fube-node/src/control/controlled.rs)
is Fube's caller-driven API for configured links.
The remaining binding, queue, closure and handover rules in this profile
are not prerequisites for every implementation of native dispatch.

Call `ControlledNode::new(node, ingress, description, &fm_link)` after
fresh bootstrap and RA peer binding, before submitting ordinary commands.
The local identity, peer set, FM identity and generation must match.
On refusal `AttachError` returns the original Node for cleanup. On success
the caller gets the owner and initial `BindingId`. The host keeps link
handles for receiving frames; the owner retains the registered physical
sessions. It owns dispatch, generation exchanges and
`LfumUploadState` for that Node's lifetime. Expose neither `&Node` nor
`&mut Node`: even a shared reference permits peer replacement and taking
inventory. Forward only scoped lifecycle and authority operations and
read-only observations. No raw drains, reset or detach from live work.
Existing callers using `Adapter` need not migrate to this API to use the
shared implementation.

```rust
// Selected methods. The configured profile uses PendingAction as offer metadata.
enum Admission { Accepted, Retained(Box<Incoming>) }

impl ControlledNode {
    fn drive(&mut self) -> Result<()>;
    fn collect(&mut self, now: Instant) -> Result<()>;
    fn pending(&self) -> PendingWork;
    fn advance(&mut self, now: Instant) -> Result<()>;
    fn offers(&self) -> Vec<PendingAction>;
    fn start_send(&mut self, id: ActionId, binding: BindingId, until: Instant)
        -> Result<()>;
    async fn next_event(&mut self) -> Result<ControlEvent>;
    fn admit_peer(&mut self, binding: BindingId, frame: Incoming) -> Result<Admission>;
    fn admit_fm(&mut self, binding: BindingId, frame: Incoming) -> Result<Admission>;
    fn begin_fm_drain(&mut self, expected: BindingId, until: Instant) -> Result<()>;
    fn revoke_fm(&mut self, expected: BindingId, until: Instant) -> Result<()>;
    fn prepare_fm_rebind(&mut self, expected: BindingId, target: FmSession)
        -> Result<RebindPermit>;
    fn cancel_fm_rebind(&mut self, expected: BindingId) -> Result<()>;
    fn rebind_fm(&mut self, permit: RebindPermit, candidate: Link)
        -> Result<BindingId>;
    fn activate_fm(&mut self, expected: BindingId) -> Result<()>;
    fn register_peer(&mut self, peer: &NodeInstance, link: Link) -> Result<BindingId>;
    fn retire_peer_link(&mut self, expected: BindingId, until: Instant) -> Result<()>;
    fn replace_peer_after_fencing(&mut self, old: &NodeInstance, new: Placement)
        -> std::result::Result<(), PeerReplacementError>;
    fn begin_shutdown(&mut self, until: Instant);
}
```

Prefer pull-based offers over calling a host transport trait from RA code.
The host can wait for discovery, interleave local work and serialize route
changes without holding an RA lock. It need not implement a wire codec.
Fube keeps the [FM](../../crates/libs/fube-node/src/control/wire/fm_client.rs)
and [peer](../../crates/libs/fube-node/src/control/wire/peer_client.rs)
clients private. The offer is read-only metadata; only the owner has the
payload. An `ActionId` identifies one action within one owner lifetime,
not an RA operation, wire correlation ID or durable replay key.

The host establishes links and selects routes. The owner retains each
registered `Link` and issues an opaque, owner-local `BindingId` for its
role, exact remote incarnation and physical Channel lifetime. Construction
returns the initial FM ID. IDs are never reused, even for a reconnect to
the same address and incarnation. Admission and sends resolve the ID
inside the owner; callers cannot substitute a link at dispatch time.

One turn of the host loop:

1. Drive local work and collect receipts. Poll `next_event` for completed
   sends, generation exchanges, uploads and link closures, including
   during a drain.
   `collect` accounts for existing work without issuing commands, firing
   timers or starting sends. Preserve original due times across deferral.
2. Process pending authority and peer changes before scheduling new work.
   Inspect `pending()` together with host-held input and session tasks.
3. Advance eligible native timers and uploads. The owner derives route
   availability from the current grant, binding, mode and link liveness.
   Admit bounded incoming work. A connected candidate is not an active FM.
4. Select an offer with an authorized route, recheck the binding and call
   `start_send`. With no route, leave it untouched and wait for a relevant
   event or deadline. Race `next_event` against ingress and the next drive
   or timer deadline; release the waiter before calling another `&mut self`
   method. Never await network progress exclusively in the drive loop.

`start_send` reserves one attempt. Before its first poll, `next_event`
rechecks the deadline, binding and native eligibility. `NotSubmitted`
releases that reservation without recording ACK debt. The same absolute
deadline reaches furpc encoding, readiness, submission and write settlement.
An error before the byte service is called returns `Err`, releases the
provisional ACK reservation and leaves the action and link intact.
`Written` settles the local write only. After possible submission,
`WriteFailed` records uncertainty against the specific binding and retires
its link. The typed client cannot prove retraction after submission.
Poll through the owner's
`Closed` event before attempting replacement; link loss alone is not a
successful join.

### Ingress and receipt accounting

Use [shared ingress](../../crates/libs/fube-node/src/control/ingress.rs).
First resolve the active binding, then check FM and peer one-way frames
with `Incoming::prepared_on` against **that registered link**. This check
alone only proves where a frame arrived, not that the route is current.
Derive the sender from the registered link. Today's
`peer_incoming` takes a separate caller-supplied identity; do not carry
that split into the new API. Repeat both checks for retained frames.
Preserve deprecated `ChangeConfigurationReply`
rejection. Both admission paths read the owner's mode: `begin_shutdown`
sets the existing `stopping` policy, disables handover and stops new
generation exchanges. FM drain is a distinct mode, not shutdown.

Reserve observation capacity **before** submitting a peer command or
semantic ACK. On acceptance, associate the returned command ID with its
expected receipt in the same call. On capacity refusal, release the
reservation and return `Retained` with the intact frame bound to the same
link. `Accepted` transfers responsibility, not proof of application.
Do not resubmit an accepted command because its receipt is delayed.
Report peer command failures separately from transport failures.

Collect all three sources from [local execution](../../crates/libs/fube-node/src/local.rs):

| Source | Handling |
|---|---|
| Command receipts | Settle tracked commands, timer submissions and applied ACKs. A submitted command is not yet applied. |
| Effect receipts | Classify supported `LocalResponse` FM and peer messages. Local writes and callbacks are not external offers. |
| External work | Retain `ExternalPending` reports, timers and cleanup obligations exactly once. Their effect receipts are observations, not additional sends. |

Once a command batch is removed from the Node, `Adapter::commands` accounts
for **every** ID in order before returning the first non-peer error.
Release a failed command's tracking slot, record its failure and preserve
the underlying obligation; never treat failure as an applied ACK. A later
successful ACK in the batch must still reach its own owner.

### Generation and inventory progress

**Serialize native decisions, not network waits.** `admit_fm` transfers
input synchronously. Preserve arrival order on each binding through the
[RA generation decision](../../crates/libs/fube-ra/src/generation.rs):

1. Reserve bounded exchange capacity before consuming input. For a
   `GenerationProposal`, retain the original link and [consuming request
   context](../../crates/libs/fube-node/src/control/wire/bootstrap/server.rs).
   While decoding or applying the proposal, hold subsequent FM input.
   Recording the proposal as `Accepted` is not the native decision.
2. Once the RA has updated `proposed` and produced its reply, the next
   `GenerationUpdate` can run even if the reply write is pending. Never
   let an update observe the pre-proposal value or a later proposal
   overtake an earlier update. A failed decision does not open the gate
   as if it succeeded.
3. On capacity refusal return `Retained` with the original frame. The host
   must retry that head before reading another FM frame on the binding.
   After a decision, keep its response, `GenerationUpdateReject` one-way
   write or upload separately owned. Delayed or cancelled I/O never
   repeats a native decision.

`ControlledNode` takes each LFUM inventory,
freezes the request and owns retry and completion through `LfumUploadState`.
Poll these exchanges with their original deadlines independently of offers,
receipt capacity and one another. In particular, a retained update must
not prevent an earlier upload reply from freeing capacity. Waiting for an
event must not consume the exchange or its result on cancellation. Count
every outstanding exchange in `pending()`, including older uploads even
when the current generation's `upload_pending` is false.

### Ordering and capacity

After the core's ordered handoff, initially preserve the two reply FIFOs
(one FM, one shared across peers),
separate external work and one active **offered** send. Generation traffic
and LFUM use separate bounded capacity. Offer only eligible heads. Do not
bypass an unavailable peer within its FIFO. Give already collected eligible
queues turns; do not impose a global order across destinations.
Preserve native dependencies such as a report retry waiting for its command
receipt and a service notification write preceding work completion.

The [shared core](../../crates/libs/fube-node/src/control/dispatch/core.rs)
collects an ordered prefix. Each reply FIFO holds up to 32 actions. Check
the destination before removing each receipt. A held FM reply does not
block peer or local receipts, or hide another FM result if it fits.
At a full destination, leave that receipt and the suffix on the Node.
External actions cannot pass their uncollected observations. Neither
route loss nor a down flag authorizes discarding a native action.

`ControlledNode` backpressures ordinary FM admission at 30 occupied
positions and peer admission at 31, leaving room for peer and local
progress. Charge the destination FIFO plus pending Node commands and the
larger of completed commands or uncollected effects (including RA output
and the current RAP write). A command can emit multiple effects: admission
is not permission to overflow a FIFO. Generation exchanges use separate
capacity; completion traffic and authorized recovery replay do not compete
for ordinary FM admission. Configured replay still requires its drain.
At the shutdown deadline report remaining obligations, not a false drain.

### Send lifecycle

`start_send` rechecks owner, queue position, committed native state, target,
link role and physical lifetime. `Manager(Fm)` is a logical destination, not
permission to use any FM link. Only `rebind_fm` can change the FM binding;
an RA generation update does not replace a physical Channel. Invalidate
offers for a changed binding; never reassign their payloads.

A stale action may be retired only by its native validity rule. A busy
owner, invalid claim or wrong link does not consume work. Keep ordinary
FM one-way headers unchanged. `Adapter` uses the RA's **send** generation
for peer headers. `Link::advance_generation` preserves a monotonic receive
floor, but a higher link generation must not change the outgoing header.

Record a unique attempt and retain its link, deadline and send future in
the owner **before** polling I/O. Authorization is checked at claim time,
after any discovery wait. Neither claiming nor a first poll returning
`Pending` proves submission or non-submission. Serialize revocation with
claims, disable the route and retire the physical link immediately. Treat
an active attempt as possibly submitted until settlement; never continue
it on a different link. The receiver must still check authority and intent.

Dropping the `next_event` waiter leaves the attempt owned and
pollable. The host must keep polling it even when no new route is available.
Settle it once against the original action, attempt and link lifetime
before returning an observation. The host cannot supply a
fabricated completion. Reject late or duplicate completions without
advancing another action.

| Observation | Controlled Node disposition |
|---|---|
| No route or no room | No attempt. Keep the offer bounded and pending. |
| Definite pre-submission refusal or proven retraction | Release the attempt, not the action. Revalidate before any retry; surface permanent encoding or profile errors. |
| Complete local write | Finish only the transport step. Retain required protocol obligations. |
| FM failure or timeout after possible submission | Keep the original item in `Uncertain`. Never offer it again or bypass it. Block ordinary FM sends and rebinding; surface a terminal delivery error. The host owns process shutdown. |
| Peer write failure | Retire the link, report uncertainty and retain the original peer obligation pending native revalidation or fencing. Do not infer peer death. |

**ACK state is not attempt state.** The core sets `report_pending`
and `notification_pending` before awaiting a write. Reserve provisional
tracking before I/O so a matching applied ACK can arrive before local
write observation. On write or ambiguity retain only the unacknowledged
portion; do not recreate a cleared obligation. On proven non-submission
remove only this attempt's reservation, preserving any earlier pending
report or retry. For service notifications the RA and dispatch core use
the same native service-type comparison and package version instance.
Different spelling under native comparison, rollout version or code
package does not invalidate a matching ACK. ACK processing never resolves
an uncertain transport attempt for handover in this profile.

[furpc commitment rules](../transport/design/Furpc/Operations.md#observation-and-cancellation)
apply. A typed `OneWayClient` future does not expose a native commitment
observer. A cancelled wait, `Closed` or elapsed deadline cannot certify
retraction. Treat unknown submission as ambiguous unless a preflight
failure or native operation proves otherwise. Bound shutdown by one
absolute deadline; report unresolved deliveries separately from physical
application cleanup.

### Delivery and recovery

The configured profile retains unsent work. There is no public
`drop_reply`, retarget or synthetic ACK operation.

| Class | Who makes progress after loss? |
|---|---|
| `AddReplicaReply` | The FM can [regenerate eligible pending work][sf-pending]. A ready Primary can answer an exact `AddReplica` retry from committed state. The receiving FM still checks current intent, epoch, target lifetime and build state. |
| `DoReconfigurationReply`, `ChangeConfiguration` | The FM may retry the request. The RA distinguishes continuation, completion and a recommendation to change the candidate. An epoch match alone is not success. |
| `ReplicaUp`, service notifications and type status | Fube retains the native reporting stage, timers and retry rules. A matching applied ACK or native supersession clears the corresponding obligation, not a write. Route-dependent captures and report retries wait for an authorized FM; local cleanup timers do not. |
| Other one-way actions, including load reports | Preserve existing handling. Do not infer a loss or retry policy from the word "report". |
| Generation exchange and LFUM upload | Keep generation handling in ingress and `LfumUploadState` outside the offer queues. Preserve each upload's frozen body, original source, correlation and retry deadline. Only a matching current reply can advance send generation. |
| Peer requests and replies | Native RA transitions and retries determine eligibility. A host can resolve only the exact RA-selected incarnation. |

### FM owner change

Keep [host authority](MinimalFmCluster.md#fm-authority-extension) distinct
from native generation. `FmAuthority` checks must be bounded, nonblocking
and safe to repeat under the admission lock. Publish policy changes through
`with_generation_state`; never wait for discovery under that lock. An
authorized candidate may negotiate, not issue ordinary commands. A host
can require a new generation and [LFUM reconciliation](MinimalFmCluster.md#live-session-lfum-upload)
on takeover. These are not gates on every live generation update or on
the standalone runner.

For a host requiring a drained predecessor, **draining is not revocation**.
Use the following owner transitions. The host revalidates the exact grant,
assignment and identities after each wait. A handover request alone does
not extend the predecessor's authority.

1. **Draining.** `begin_fm_drain` checks the expected binding and sets an
   absolute deadline. Stop new FM intent and fresh route-dependent captures.
   While still granted, send existing obligations and results of already
   accepted work only to the predecessor. Allow their matching replies
   and ACKs, needed retries, local callbacks and cleanup to progress. Do
   not reuse the shutdown allow-list wholesale: it also permits deletion
   and removal. Account for held input; never silently discard a frame
   to pass the barrier. No traffic to the successor yet.
2. **Fenced.** On revocation or link loss, or once the predecessor drains,
   `revoke_fm` disables old ingress and sends and starts [link closure](#link-closure).
   Settle attempts and collect again. Before connecting, `prepare_fm_rebind`
   requires confirmed closure and the full initial drain below. It issues
   a single-use permit bound to this owner, fenced ID and exact target
   session. Loss alone does not forbid takeover if already drained.
   If a required send or ACK cannot finish, refuse takeover.
3. **Rebind.** `rebind_fm` checks the permit against the current transition,
   recorded closure, installation predicate below and exact authorized
   candidate. The permit is not a retained grant. The host must separately
   establish its own drain and operation evidence. Recheck at installation,
   not just before waiting for a connection. On failure the matching
   permit is consumed and the predecessor stays fenced. If connection
   setup is abandoned, call `cancel_fm_rebind` with the fenced binding ID.
   Both paths preserve outstanding work and the activation hold. Retry
   with a fresh `prepare_fm_rebind`; a stale permit cannot consume a
   newer preparation. Reconnecting to the same FM also requires this
   barrier, not a new RA generation.
4. **Negotiating.** Allow only the approved generation and inventory
   exchanges and any explicitly supported recovery replay. Keep ordinary
   offers disabled. The host checks replay against committed intent;
   the owner checks native admission.
5. **Active.** `activate_fm` rechecks the current binding, native source
   and host grant. The host requests activation only after its profile's
   prerequisites succeed, including submission of any required exact
   replay, not on `Retained`. A new socket alone never enables control.

#### Initial drain and installation predicates

**Initial drain and ordinary installation** require all of
[`fm_quiescent`](../../crates/libs/fube-node/src/control/mod.rs), including
empty FM and peer FIFOs. Also require no undrained command or effect
receipts, active or uncertain attempts, generation exchanges, uploads or
pending closure. Preserve the existing idle timer exemptions. The host
accounts for held input and session tasks. Neither `execution_quiescent()`
nor an empty offer list suffices. A delayed RAP callback or peer reply
can still produce a result: require a committed outcome or explicitly
supported continuation. Unknown evidence blocks the switch.

**Activation continuation installation** is a separate predicate, not a
relaxation of `fm_quiescent`. A [native activation retry](../../crates/libs/fube-ra/src/reconfiguration.rs)
can refill the peer FIFO while the host connects. At a successful full
initial drain, the owner may record the retained activation request,
partition, epoch, exact replica and peer bindings, predecessor and
authorized successor. Only for this transition:

1. Freeze subsequent matching `PeerActivate` retries in FIFO order.
   `admit_peer` may accept matching `ActivateReply` frames into a bounded
   owner-held buffer with their original binding IDs, without submitting
   them to the RA. Show both in `pending()`. Capacity refusal returns
   `Retained`; host-held input still blocks installation.
2. At installation require the recorded activation to remain current.
   Check every ordinary drain condition **except** that the peer FIFO
   may contain only these unattempted retries and the owner may hold only
   these verified replies. Compare the full retry request and match replies
   to expected peer, replica lifetime and unit. Any unrelated item, hidden
   receipt, changed binding or predecessor FM result blocks installation.
   Do not pop items to make the predicate pass.
3. Keep the hold through negotiation and any `Retained` replay. After
   successful submission of the exact `DoReconfiguration` replay and
   `activate_fm`, revalidate each item against current native state and
   its original peer binding before release. Never exempt an FM result.

#### Link closure

`revoke_fm` and `retire_peer_link` immediately fence the specified binding.
The owner retains its exact `Link` and polls
[`Link::closed(until)`](../../crates/libs/fube-node/src/control/wire.rs)
through `next_event`, within the original deadline. Only success after
[session shutdown](../../crates/libs/fube-node/src/control/wire/session.rs)
records `Closed(binding_id)` in the owner. `retire()`, `!is_live()` and a
host notification are not closure evidence. Dropping a waiter does not
cancel the owned join. An error or timeout blocks reuse; a late completion
for another ID cannot release the fence. Closure settles neither ambiguous
sends nor semantic obligations.

On confirmed peer closure the owner removes only unsubmitted held
`ActivateReply` frames from that physical binding. It does not advance the
RA, release unrelated frames or forward the old input. During a continuation
the host may register a fresh link for that same peer incarnation after
the join. Exact replay and native activation retries still have to obtain
the peer's completion. Changing incarnation requires the separate fence.

#### Recovery evidence

Expose read-only native evidence where needed: the retained request,
completion or recommendation, replica identities, roles, endpoints and
available progress. For a completed promotion, the current epoch can
belong to the swap rather than the earlier admission. Do not require the
host to reconstruct this distinction from private stages. Missing history
is not evidence of success.

`ControlledNode::pending_fm_replies()` borrows the collected ordinary FM
response FIFO, including deferred, in-flight and uncertain entries. It does
not collect, revalidate or schedule work. Peer responses, external escrow
and uncollected Node receipts are separate. `FmReplyRef::action()` gives
the existing ID, operation, payload scope and kind; `entity()` gives the
original dispatch entity. Look up the ID in `pending().in_flight` and
`pending().uncertain` for current delivery state, not attempt history.

`matches_add_replica`, `matches_remove_replica` and
`matches_reconfiguration` compare the effect
variant and entire typed result, including replica order. A remove result
can have the same body type as an add result. Neither `ChangeConfiguration`
nor `DataLossReport` is a successful configuration reply. These checks
are evidence only, not native replay, FM acceptance or authority to retire
a reply. A sole visible result can still hide later receipts before
collection or behind a full destination. Check both receipt counts.

A drain is not proof of origin. `Dispatched` does not identify an FM
session, and `fm_session()` at collection time cannot identify who caused
a delayed result. If a later design requires retiring an unsent result by
origin, capture source, generation and link lifetime at **command admission**
and prove the association through peer and RAP completion. Until then
refuse that operation. Do not tag every RA effect for this host policy.

### Peer link registration and replacement

`register_peer` accepts a live peer-role link for the configured local
Node and exact remote `NodeInstance`, only in a vacant slot. Reject a
second live link even if both endpoints match. `retire_peer_link` checks
the expected ID and disables claims and ingress before starting closure.
For a host that permits same-incarnation reconnect, require confirmed
closure, settled attempts and a fresh grant before issuing a new ID.
Recheck native eligibility for unsent work; never replay an ambiguous
attempt or relabel a retained frame. Retiring a link does not retire the
peer incarnation.

Changing the incarnation requires additional steps:

1. **Host:** prove predecessor termination, authorize an exact replacement
   and verify the removal epoch. Freeze traffic for the slot, request
   retirement of any old link and account for retained frames, commands
   and attempts. Neither socket closure nor address reuse proves termination.
2. **Owner:** in one non-awaiting `replace_peer_after_fencing` call, reject
   an unclosed predecessor link or active attempt, validate the replacement
   placement and prepare the new ingress mapping. Reserve the retired
   identity slot before calling the [RA replacement operation](../../crates/libs/fube-ra/src/peer.rs).
   The RA checks outstanding work and requires completed configuration
   with the old peer down or removed. On refusal leave the queues and
   binding unchanged. On success install the fence, retire unsent work
   for exactly that incarnation and publish the prepared ingress mapping
   without another fallible step. Ignore late effects for the fenced peer
   while still accounting for original command receipts.
3. **Host:** keep the slot disabled while awaiting
   [target replacement](../../crates/libs/fube-node/src/control/wire/targets.rs).
   Recheck the assignment and call `register_peer` for the new incarnation.
   Failure or cancellation after the RA changes is terminal; never resume
   with mixed bindings or redirect old work.

Match `control::controlled::PeerReplacementError` rather than parsing
diagnostic strings. Only `Busy` permits retry within the original deadline.

| Refusal | Host action |
|---|---|
| `Busy` | Finish link retirement or drain pending commands, held input or a send. Native RA `Capacity` also maps here. |
| `RetiredPeerLimit` | The 64-entry fence history is full for this Node lifetime. Do not retry or prune it. |
| `InvalidPlacement(reason)` | Correct the predecessor or replacement placement. |
| `NotActive` | Reassess shutdown, FM handover or failed link closure before proceeding. |
| `Rejected(failure)` | Inspect the original non-capacity RA refusal. Do not retry as a capacity wait. |

### Local supervision after attachment

Attach after fresh bootstrap and before ordinary work. The owner can
`start` the application after attachment. `local_status()` borrows the
actual runtime root (absent before acquisition), package registration,
the lifetime replacement count and the last 32 physical replacement
records, oldest first. Copy a needed path before cleanup. `pending_commands`
counts local commands, not completed command receipts or dispatch work.
Neither registration nor a PID establishes replica readiness.

Normal shutdown uses `begin_shutdown`, replica `close` while the host is
live, then `terminate` and `try_close_executor` with the remaining budget.
Only a pre-close refusal (producers still running, local work or retained
Hosting usage) returns `Ok(false)`. Drive releases, collect and retry.
Once executor close starts, a timeout or failure is an error. `Ok(true)`
does not settle FM work, join links, close the shared store or prove
physical cleanup. Check those independently.

On terminal local failure, stop new input and dispatch and call
`fence_failure()` before waiting. This idempotent Node-lifetime fence
withdraws the current lease and forbids successor activation, even from
previously accepted work. It is **not** FM revocation, an RA store fence,
replica deletion or proof of process exit. Keep driving owned completions,
releases, termination and joins; report unresolved cleanup at the deadline.
Ordinary host replacement only retires the old host gate. Never apply the
terminal fence to normal graceful close or a recoverable link loss.

## Implementation and acceptance

**D1 implemented in the existing adapter.** [Regression tests](../../crates/libs/fube-node/src/local.rs)
cover command-batch error handling, peer send generation with a newer link,
and rejection of stale `ChangeConfiguration` recommendations independently
of `DoReconfigurationReply`.

**D2 implemented: [logical action metadata](../../crates/libs/fube-node/src/control/dispatch.rs).**
`ManagerId` reuses the native protocol's `Owner`. `Adapter::pending_actions`
returns a read-only snapshot of adapter-owned outbound work in Node handoff
order. Each receipt occupies one position, including local-only work;
an external obligation and its receipt share that position. IDs remain
stable when queue collection is deferred or another peer is retired.
The snapshot excludes local work, timers and uncollected Node receipts.
It is neither the `offers()` interface nor a quiescence check.
Existing transport scheduling is unchanged.

**D3 implemented: [native dispatch core](../../crates/libs/fube-node/src/control/dispatch/core.rs).**
The core collects Node receipts, [revalidates replies](../../crates/libs/fube-node/src/control/dispatch/eligibility.rs),
advances native timers and tracks semantic ACKs without owning any links.
`Adapter` supplies time and route availability, retains one physical
write and reports its action ID on success. Dropping an `advance` waiter
does not drop that write. The next call settles it on the original link
before scheduling more work, even if the caller supplies no route.
Peer retirement refuses an in-flight send to that incarnation. These
changes do not enable FM takeover or expose public claims and completions.

**D4 implemented: controlled transport.** [Bindings and handover](../../crates/libs/fube-node/src/control/controlled/bindings.rs)
and [ingress](../../crates/libs/fube-node/src/control/controlled/incoming.rs)
share the same owner. [Loopback cases](../../crates/libs/fube-node/src/control/controlled/tests.rs)
exercise the RA, wire sessions, ordered generation decisions, LFUM,
backpressure, failed writes, peer fencing, same-FM reconnect and grant
revocation. They do not establish application-level takeover or native
Federation interoperability. Neither launcher switches profiles.

**D5: [configured two-node process fixture](../../crates/tools/fube-cluster/src/node/report_tests/controlled.rs).**
The cluster test process owns two `ControlledNode`s, an in-memory FM ledger
and loopback links. Each Node hosts a separate `hosting-local-app` child.
The fixture writes before copy, observes the Idle's copied provider state
and checks physical application, store and link cleanup. Its preconfigured
successor changes both FM incarnation and generation. Both Nodes negotiate
and acknowledge their own LFUM before the successor uses ordinary control.

| Interruption | Observed result |
|---|---|
| `AddReplicaReply` written but withheld from the ledger | The successor rejects a changed lifetime and recovers success by exact `AddReplica` replay. One peer create and one application build callback occur. |
| `ActivateReply` delayed across the initial drain | The owner holds it through negotiation. A changed configuration and early activation fail. Exact replay permits continuation, with one Secondary role callback and no reopen. |
| Peer link lost while `ActivateReply` is held | The original join retires that frame without counting a vote. Reconnecting the same incarnation and replaying the configuration completes activation. |
| Primary's public copy-state enumeration held | Even a drained transport cannot authorize handover during copy. After release, the ready Idle and unsent build reply coexist; the reply remains queued and blocks takeover. |
| Final `UpdateCurrentReplicaSetConfiguration` held at `End` | Handover fails during the callback and remains blocked by the successful but undelivered configuration reply after release. |

All successful paths commit a second write and observe it on the active
Secondary. The distinction is whether the predecessor's delivery was
settled, not just whether RAP finished. This does not qualify arbitrary
FM rebuild, promotion, Node restart, replacement Pod orchestration or
discarding an unsent reply. The fixture does not run Kubernetes, a native
FM or separate Node processes.

**D6 hardening.** The fixture also rejects a failed candidate link with
the peer completion still held, then repeats preparation and negotiation.
Loopback and adapter cases cover cancelled permits, grant revocation,
absolute send deadlines, rejected encoding and native notification ACKs.

**D7: local supervision and FM evidence.** Loopback cases cover exact
typed comparisons, FIFO backlog, cancellation, uncertainty, bounded
replacement history and executor timeout. Process cases attach before
startup, fence during registration and serving, and compare a lost
Secondary's accepted replacement with and without the terminal fence.
Only the unfenced owner launches a successor. The fenced owner can finish
physical cleanup without claiming semantic completion of the pending Open.
These are upstream checks, not qualification of a downstream owner switch.

### Native core acceptance cases

Exercise the core without Kubernetes or physical `Link` objects. These
are Fube's acceptance criteria, independent of downstream adoption.

| Case | Required result |
|---|---|
| One committed sequence contains local, peer and manager work | Observe ordered handoff, even across queues. Delay one write and allow unrelated entities to progress. An abandoned transition releases no actions. |
| FM and FMM messages share a generation number | Preserve the domain. Reject unsupported FMM traffic without changing ordinary FM state or issuing a send. |
| Unsupported multi-entity report | Refuse before transfer; never silently process only the first entity. Before enabling batches, qualify mixed normal/dropped entries, final upload, partial ACK and superseded sequence numbers. |
| Frozen logical request, two simulated attempts | Preserve the body and operation ID, use distinct correlation contexts and reject a late first response as completion of the second. |
| One-way routing loss versus configured deferral | A simulated routing loss does not clear a native obligation. The configured profile retains an unsent action and admits no host-directed discard. |

### Controlled Node acceptance cases

| Interruption | Required result |
|---|---|
| Full mixed batch with a failed command before a tracked ACK | Report the error and process every receipt once. Only the matching applied ACK clears work. |
| Missing FM or peer at a FIFO head | Preserve order and bounds. Other collected queues and cleanup timers get turns; drain succeeds or reports the blocker by its deadline. |
| Revoke after a pending poll, cancel the waiter, inject late completion | No second send. Uncertain FM work blocks even a same-incarnation reconnect. Reject wrong-link and duplicate completions. |
| ACK before write observation; proven refusal of a retry | Do not resurrect cleared work or erase an older obligation. No new ACK debt for an unsent report. |
| Delay a proposal decision, then its reply write | An update cannot overtake the decision. Once `proposed` is recorded, the pending write does not block the update or cause a second decision. |
| Retained generation update while LFUM capacity is full | Prior uploads can complete independently. Retry the intact input before a later proposal; preserve proposal correlation and reject routing. |
| Handover with queued reply and outstanding report | A still-authorized predecessor can receive the reply and return the ACK. Loss before clearance blocks; a drained loss permits negotiation. A predecessor FM result during connection setup fails the final check. |
| Activation retry during successor connection | Ordinary quiescence stays false. Only the recorded continuation passes installation. A mixed FIFO or changed peer fails without consuming work. Hold through `Retained` until exact replay submission and activation. |
| Retire FM link and cancel the closure waiter | Rebinding fails until the original join succeeds. Timeout, another binding's completion and `!is_live()` are insufficient. |
| Two peer links for the same incarnation | Reject a second registration and frames from the unregistered link. After reconnect reject the old ID for sends and old frames even under the new ID. |
| Same-address peer replacement | Reject old frames and receipts as successor evidence. Exercise outstanding RA work, fence exhaustion and cancellation mid-rebind. |
| Receive or link generation ahead of send | Emit the RA send generation without lowering the link's receive floor. |

For the initial profile, [Fube's exact `AddReplica` replay](../../crates/libs/fube-ra/src/peer.rs)
is sufficient. [Native SF][sf-build] can answer from the current ready
replica for the same instance after admission and service-description
processing, without comparing the entire original request. Widening the
accepted differences requires a separate `fube-ra` change with positive
and stale-request cases, not a dispatcher rewrite of the request.

## R9. Logical FM transport

**A second profile, selected only at fresh attachment.**
Configured links can encounter a circular wait: after FM loss a live
Primary can finish copy, but its unsent `AddReplicaReply` needs an active
route. The configured
[rebind checks](../../crates/libs/fube-node/src/control/controlled/bindings.rs#L292-L423)
require the reply to drain before installing that route. A longer timeout
or reusing the generation cannot break the cycle.

Keep configured links as the default, including their refusal cases.
Do not weaken `rebind_fm`, switch profiles during an outage, or expose
reply deletion. Follow [SF's logical destination and independent RA
execution](NativeRaProtocol.md#fm-route-loss-and-recovery), **not** its
permission to lose a one-way send during resolution. R9 retains bounded
volatile work and requires explicit reconciliation. It promises neither
durability across Node loss nor exactly-once network delivery.

### R9a-b. Typed operations on configured links

**R9a complete for configured links:** the [wire contract](../../crates/libs/fube-node/src/control/wire/contract.rs)
generates request constructors and intake for 20 FM commands, plus typed
sends and `FmReport` or `ManagerReport` decoding for 24 one-way results
and reports. The same rows drive bounded raw body checks. All configured roles share
route definitions between router registration and envelope validation,
including the narrower FMM allowlists. Existing `NodeRequest` constructors
and `FmReport` variants are unchanged.

Application and Fabric upgrade requests and cancellations have distinct
rows even when their bodies are identical. Only Fabric uses high priority
among these upgrades. Hosting progress is not a reply. Upgrade and partition
operations check headers before decoding the body and remain FM-only.
`NodeClient::service_busy` sends an empty, high-priority notification for
either manager with no semantic reply. It cannot clear a partition retry;
only the current `PartitionNotificationReply` can do that. The scripted
counterpart does not resolve the [native FM endpoint gap](NativeRaProtocol.md#required-boundary-exchange-inventory).

`NodeUp`, `LFUMUpload` and `GenerationProposal` have explicit
[client codecs](../../crates/libs/fube-node/src/control/wire/bootstrap.rs)
and [server handlers](../../crates/libs/fube-node/src/control/wire/bootstrap/server.rs).
The contract pairs each method with its reply actor and action. Immediate
handlers use the same consuming reply slot as deferred handlers.
`Incoming::bootstrap_method()`
and `is_generation_update()` identify the original admitted route, even
if the raw message view changes. Neither grants reply authority. Only the
original consuming slot can answer; the typed client checks the exact
method, source and generation. `GenerationUpdate` remains one-way with
an epoch body from FM and no body from FMM.

Nine peer rows bind each RA effect to its wire action, body and typed
receiver. Peer sends require the original peer link, exact target
`NodeInstance` and ordinary RA send generation, not the link's latest
generation. `DoReconfiguration` has two directions: an FM command and a
peer swap continuation. Identical bytes cannot authorize crossing links.
Shutdown admits only typed peer replies. The deprecated
`ChangeConfigurationReply` has a codec and rejection path, not a command
handler. The registry check covers all 60 selected actions, both directions
of `DoReconfiguration` and that single rejection. It does not prove native
handler interoperability or enable logical handover.

These ordinary-FM operations all use high priority:

| Action | Receiver and body | Generation | Invocation |
|---|---|---|---|
| `AddReplica` | RA, `AddReplica` | FM header | One-way command |
| `AddReplicaReply` | FM, `AddReplicaReply` | None | New one-way result |
| `NodeUp` | FM, `NodeUp` | None on send | Request; `NodeUpAck` to RS with generation header |
| `LFUMUpload` | FM, `LfumUpload` | In body | Request; only its original response context can return `LFUMUploadReply` to RA with empty body and generation header |
| `GenerationProposal` | RA, empty | FM header | Request; `GenerationProposalReply` to FM without generation header. The reply actor stays FM even for an FMM proposal. |

Use existing [protocol bodies](../../crates/libs/fube-ra/src/protocol.rs),
`fubst` and `furpc`. Check rows against the [native registry](NativeRaRegistry.csv)
and [header contracts](NativeRaProtocol.md#header-contracts); a catalog
entry is not permission to enable a handler. Distinguish Add from Remove
despite shared Rust types, and FM from peer `DoReconfiguration` despite
the shared action. Keep source, binding and generation available to
admission. Neither a decoded variant nor an action named `Reply` grants
authority to answer a correlated call.

**R9b complete for configured links.** The
[native fixture gate](../../tests/ra_protocol/README.md#configured-node-wire-qualification-r9b)
exercises every configured one-way route and both sides of all three
correlated methods. It supplements the independent factory, malformed
input and role tests. The raw decoder now distinguishes the empty FMM
`GenerationUpdate` from FM's required epoch body. A cancelled LFUM
caller's late reply cannot complete a newer upload on the same link.
These are wire and correlation checks, not FM takeover evidence.

### R9c-d. Independent progress and route authority

**R9c complete for configured links.** [Bounded prefix collection](#ordering-and-capacity)
preserves [committed order and barriers](#ordering-and-ownership). Node
tests cover mixed batches, hidden receipts, exact retry and generation
negotiation through LFUM completion with held FM results. The
[two-app pressure case](../../crates/tools/fube-cluster/src/node/report_tests/controlled.rs)
withholds 30 activation replies, observes backpressure, waits past the
Primary's initial lease and completes peer creation and one RAP build.
The successful result follows all 30 original actions. Both hosts shut
down without writing those replies. This tests an unsent FIFO head, not
progress through an uncertain write or authority to move results.

**R9d implemented for ordinary FM routes.** Attach a fresh, bootstrapped
Node with [`LogicalNode::new`](../../crates/libs/fube-node/src/control/controlled/logical.rs)
instead of `ControlledNode::new`. It keeps the same Node, effect consumer
and core. Give it the initial Node-side FM link and stop reading that
link. Fube owns FM frames, including one retained admission, connection
attempts and joins. Peers retain their configured exact bindings. FMM
traffic is never redirected.

Call `drive(now)` for local execution, collection and retries. Poll
`next_event()` for FM input, sends, negotiation and closure. A `Received`
event means ownership, not application. Use `control()` for read-only
observations and eligible offers, `start_send` for a selected offer and
`LogicalNode::pending()` for a drain check that includes the route.
Discovery and the `FmAuthority` grant remain host responsibilities.

1. `revoke_fm(id, until)` fences the exact lifetime. Keep polling for
   `ControlEvent::Closed(id)` and any outstanding write outcome.
2. `grant_fm(previous, session, address, until)` reserves a new binding ID
   before dialing. The deadline covers connection through reconciliation.
   Revoke by the new ID, even during dial. A revoked in-progress dial
   finishes under its original deadline; a late successful link is fenced
   and joined. A failed dial leaves the joined predecessor disconnected.
3. On `Connected`, the candidate negotiates via the native generation
   messages. `route()` exposes progress. `activate_fm(id)` requires
   reconciliation and a current grant. A held FM result permits
   negotiation but **blocks activation** unless the exact replay below
   has completed. Never activate on submission alone.

| Route state | Permitted progress |
|---|---|
| Disconnected / resolving | Fence the old binding immediately. Join and settle its attempts by binding ID. Continue local work and eligible traffic to exact peer incarnations. Wait for discovery outside RA admission. |
| Connecting | After confirmed closure, dial the authorized candidate. Recheck the grant after waits. Reject late completions, frames and revocations for another lifetime, even at the same address. |
| Negotiating | A proposal does not switch authority. Defer an update during unresolved local execution. An accepted update changes receive authority without draining held logical results. |
| Uploading | Require the matching LFUM exchange, not just equal generations or a cleared flag. After loss only the same exact session can retry an outstanding frozen inventory. |
| Reconciling | No ordinary control or sends to FM. After the host probe, permit one matching retry or the [R24](#r24-fm-removal-instead-of-add-replay) removal for a fenced repair Idle. |
| Active | Enable ordinary control only for the revalidated binding. The FM still decides whether to accept a result. |

Loss at any stage fences that binding without rolling back an accepted
update. Poll cancellation must not cancel an owned write or join. Never
move an attempt to another route. A possibly submitted write blocks
affected recovery until settled; a known write is not FM acceptance.
Retry an eligible frozen request with fresh correlation, not by moving
its response context. Preserve independent report ACKs. The
[loopback cases](../../crates/libs/fube-node/src/control/controlled/tests/logical.rs)
cover grant revocation during dial and LFUM completion, join ordering,
stale and late ACKs, negotiation loss, timeout, uncertain write refusal,
offline peer traffic and successful activation after a correlated retry.
They do not qualify a running native FM or a live application takeover.

### R9e. Completed copy with an unsent result

**Implemented for a live volatile Primary.** The
[replay gate](../../crates/libs/fube-node/src/control/controlled/logical/replay.rs)
accepts exactly one successful held result, not a prefix of a mixed
queue. Keep polling `drive` and `next_event` during recovery.

1. Lose the FM during a volatile replacement build. Let the same Primary
   finish it. Hold the **unsubmitted** successful result with its original
   action ID, scope and order. Track the original `AddReplica` admission
   through peer creation and RAP completion; the callback's operation ID
   alone does not identify the FM command. Collect the result before and
   after confirmed closure in separate runs. Never flush it on reconnect.
2. Connect independently of copy. For this recovery case, wait for the
   original successful build before applying the update that captures the
   Primary's inventory. Bound that wait separately from wire I/O. Do not
   freeze an incomplete view and reinterpret it after a late callback.
3. Require the successor's fresh round, correlated uploads and recovery
   probe. Kuberic checks both voters' agreement, the Primary's Ready Idle
   and the matching opened InBuild Idle self-report. Unlike native full
   rebuild, this is **not sufficient**: the FM must retry the exact retained
   `AddReplica` from committed intent.
4. Revalidate the candidate, Primary, partition, epoch, service, target
   Node and replica lifetimes, retained request, successful build and
   absence of removal. Call `authorize_replay` with the candidate binding
   and original `ActionId`, then send the retry on that FM link. The
   [RA replay branch](../../crates/libs/fube-ra/src/peer.rs#L945-L985)
   can regenerate the reply without another `BuildIdle`. Never submit an
   incomplete build as a replay: other branches can start work again.
5. Only the core may supersede the held action. Bind the admitted retry
   (source, generation, binding and Node command ID) to its RA ticket and
   match the [emitted operation ID](../../crates/libs/fube-ra/src/entity.rs#L3324-L3332)
   to that ticket. Require an applied command and a successful result for
   the same native obligation.
   `Retained`, matching bytes or the FM session at collection prove none
   of this. Until `activate_fm`, both receipts remain observable and
   neither is eligible. Activation rechecks the binding, grant, committed
   snapshot and command evidence. The [core](../../crates/libs/fube-node/src/control/dispatch/core.rs)
   removes only the proven predecessor, exposing one fresh action for
   `start_send`. On ambiguity keep the work and refuse recovery.

The [live cases](../../crates/tools/fube-cluster/src/node/report_tests/controlled/logical.rs)
remove and delete the original Idle, verify disposal and build its fresh
replacement. They collect the result on either side of FM closure, hold
copy past a wire deadline, and check one copy per lifetime, one accepted
result, **no vote** until separate admission, data through promotion and
normal teardown. Changed instance, duplicate retry, revocation and two
identical replies from different operations fail closed. The configured
profile still refuses takeover during copy or with a late reply.

### R9f-g. Later recovery cases

**R9f implemented:** the same protocol handles late final `End` during
Secondary retirement, admission and planned transfer. Wait for the
successful RAP completion and compare the full stable configuration,
including endpoints and progress. A retired Secondary participates only
after confirmed close and acknowledged deletion; its LFUM omits the local
tombstone. An LFUM ACK does not replace the report ACK. For a transfer,
match the old Primary's original intent and committed forwarded
configuration to the promoted Primary's completed swap. Retry that
configuration as FM intent (`phase0_duration = i64::MAX`), not the earlier
admission or a fresh demotion. Direct writes survive while advertised
routing is withdrawn, with no repeated role change or allocation.

**R9g implemented with a host-coordinated barrier:** connect and propose
in either order, but wait for `inventory_ready()` on **all** participants
and drain transport-owned peer input before sending **any** generation
update. A local check cannot see a remote frame in transit. Complete the
original peer phases on their exact bindings at the old generation, then
negotiate inventories and explicitly replay the final result. Do not
relabel an old frame or infer completion from a role.

Live 3/2 failover interrupts the two survivors at unsent `GetLSNReply`,
`DeactivateReply` and `ActivateReply`, each in both arrival orders. A
healthy two-node planned transfer skips deactivation and covers the
other two interruptions. The [R9 3/2 case](../../crates/tools/fube-cluster/src/node/report_tests/controlled/logical.rs)
drops the old Primary's replica but keeps its Node and peer links alive
until teardown. These are loopback sessions with real application
children and a test FM ledger, not native FM, Federation or Kubernetes
qualification. Mixed-generation phase rescue and Node restart are outside
this profile.

## R10. Replay after peer exit

**Implemented for volatile 3/2.** In this profile, A.1 exits
with its application. The host confirms termination and commits the loss.
B and C complete the FM-directed removal of a Secondary or promotion of
B after Primary loss. The FM disappears before accepting B's unsent
`DoReconfigurationReply`. B and C must be able to finish recovery without
contacting A.1 or restarting either survivor.

At [FM revocation](../../crates/libs/fube-node/src/control/controlled/logical.rs)
retain every registered peer binding ID and whether it was live. The
[default replay gate](../../crates/libs/fube-node/src/control/controlled/logical/replay.rs)
still requires every configured peer to be live at revocation and remain
on that exact binding. A reconnect is not the same lifetime.

### R10a. Prove one predecessor is no longer required

Keep `authorize_replay(binding, action)` strict. Use
`authorize_replay_after_peer_exit(binding, action, closed, &predecessor)`
for **one** fenced `ingress::Placement`, not a survivor list or a permanent
change to peer membership. The host attests to physical termination and committed
loss for the exact Node and replica incarnations. Fube must independently
establish all of the following:

1. **Transport:** retain the association between the configured predecessor
   and its closed `BindingId` even if closure preceded FM revocation.
   Require confirmed join, settled attempts and no retained input, queued
   action or pending command needing that peer. EOF, a failed join or a
   missing binding record is insufficient. Every other configured peer
   must still have its original live binding from revocation.
2. **Native result:** the surviving Ready Primary's retained removal or
   failover request marks that exact predecessor down and Dropped. The
   committed transition completed successfully, the stable configuration
   no longer requires it as an active member, and the sole held, unsubmitted
   final reply matches that configuration and successful RAP completion.
   Preserve previous and current configuration quorum checks. A role,
   intermediate configuration or earlier admission cannot supply this proof.
3. **Lifetime:** bind the proof to the candidate FM binding, session and
   grant, original `ActionId`, partition, epoch, retained intent, completed
   result and exact peer identities. Recheck at authorization, retry
   admission (including deferred admission) and activation. Require the
   [R9 applied ticket and fresh result](#r9e-completed-copy-with-an-unsent-result)
   before superseding anything. On revocation or changed evidence, discard
   the permission, retain the held result and refuse activation.

R10 applies only to replay of the completed configuration. For a later
repair Idle, [R13](#r13-fm-takeover-during-repair-idle-retirement) covers
removal and [R21](#r21-unsent-add-reply-after-repair-idle-exit) covers an
already completed build. None of these exceptions excuses a missing
target during copy or a missing required survivor. They supply no peer
vote, report ACK, deletion proof or placement authority.

### R10b. Replace the fenced peer

Only after FM acceptance, commitment of the two-voter result and a separate
assignment of A.2 may B and C replace A.1. Call
`LogicalNode::replace_peer_after_fencing` only under active control with
no pending recovery grant or replay. Activation alone can leave the fresh
`DoReconfigurationReply` queued. The logical owner returns `Busy` until
local execution and receipts drain and no configuration reply remains
queued or in flight. A successful write still does not prove FM acceptance;
the host must check that separately. Reject missing or transitional membership
and any predecessor still Up, including a Ready Idle that cannot yet vote.

The logical owner then delegates to the
[configured owner](../../crates/libs/fube-node/src/control/controlled/bindings.rs#L228-L281)
and [RA](../../crates/libs/fube-ra/src/peer.rs#L404-L457), not mutable access
to the inner Node. Preserve the [replacement sequence and errors](#peer-link-registration-and-replacement):
drain work, confirm closure, require a newer instance of the same Node ID,
and update RA and ingress together. Only `Busy` is retryable within the
original deadline.

`register_peer` binds an already assigned incarnation; it cannot assign
one. Reject late A.1 traffic even at the same address. Never transfer a
held frame to A.2. Require explicit FM build and separate admission before
the new Idle can vote.

### R10c. Attach before application startup

Attach the bootstrapped Node, register peers, then call `LogicalNode::start`
with the [configured owner's contract](../../crates/libs/fube-node/src/control/controlled.rs#L482-L491).
The same owner must drive [cleanup](#local-supervision-after-attachment)
after partial startup, terminal failure and normal shutdown. This changes
the embedding API, not the native protocol.

### R10d. Qualify physical loss

The [process cases](../../crates/tools/fube-cluster/src/node/report_tests/controlled/logical/process.rs)
run A.1 in the standalone Node binary. B and C are embedded `LogicalNode`
owners so the fixture can stop at exact unsent actions. All three use real
application children. After an acknowledged write, force A.1 to exit as
Primary or Secondary. Verify the original Node and application process
groups have stopped, join both links and record `NodeDown` before asking
the test FM to reconfigure. No final report or deletion reply from A.1
is required. Keep B-C live and A.1 absent throughout recovery.

| Interruption or control | Required evidence |
|---|---|
| Lose FM before and after B collects the unsent final reply. For promotion also hold `GetLSNReply`, `DeactivateReply` and `ActivateReply` separately, in both survivor arrival orders. | Finish original peer phases before any generation update. Reconcile matching survivor inventories, apply the exact retry and accept one result. No new election, repeated role change or allocation. Read the acknowledged value and commit another write. |
| Replace A.1 through the public API on both survivors. Inject late A.1 traffic. | Reject stale identities, build A.2 once, prove no early vote, then admit it and verify data and teardown. Separately fail startup after attachment and check child and link cleanup. |
| Omit or mismatch the fence, leave A.1 live or the transition incomplete, lose B-C, change a survivor incarnation, leave an uncertain write or revoke the candidate. | Refuse recovery without consuming the held result. Exercise changes between authorization, admission and activation. Keep R9 all-links-live successes and configured-link refusals as controls. |

After Secondary loss, the unchanged Primary's RAP can use the first build
request to [clean up the retired remote](../../crates/libs/fube-runtime/src/remote_replicas.rs)
without a build reply. Retry the **same** `AddReplica` from the FM ledger,
not a new allocation. An exact retry while the volatile build is pending
preserves the original applied FM admission. After Ready, the replay
command must still supply its own applied ticket and matching new result.

The process cases lose the FM route a second time under both the promoted
and unchanged Primary. Interrupt either the unsent `AddReplicaReply` or
the replacement's `ActivateReply`. B and C now negotiate their second
successor while A.2 negotiates its first. Finish old-generation peer work
before any update and reconcile all three inventories. For build, require
the two voters to agree and compare the Primary's Ready Idle with A.2's
InBuild self-report. For admission, require all three active views to
agree. Reject the prior FM binding and A.1's exit proof. Only strict
all-peers-live replay applies to this round.

Require one actual copy and a separate configuration
before transferring Primary to A.2. Read the three committed writes there
and commit a fourth. The [embedded cases](../../crates/tools/fube-cluster/src/node/report_tests/controlled/logical.rs)
also exercise reported loss, partial startup and link rebinding. This is
not three independent logical Node processes, an FM process restart or
Kubernetes qualification.

## R12. Failed repair Idle retirement

The [six process cases](../../crates/tools/fube-cluster/src/node/report_tests/controlled/logical/process/retirement.rs)
extend [R10d](#r10d-qualify-physical-loss) for
[RA retirement on Add](RustRaPort.md#r12-failed-repair-idle-retirement).
They keep one FM generation and both survivors alive. Each cut runs with
B as the original Primary after Secondary loss and as the promoted Primary
after Primary loss. The standalone A.2 process launches in an Idle slot
in both histories, retaining its assigned Node and replica identities.

| A.2 process exit | Required removal behavior on B |
|---|---|
| Provider copy held after successful Open | Cancel the outstanding build without a success reply. Retry the same `RemoveReplica` to complete removal. |
| Successful `AddReplicaReply` received but not applied by FM | FM marks the original InBuild lifetime Dropped/down without adopting the endpoint. A late Add result cannot revive A.2. |
| Ready Idle accepted by FM before admission | FM marks the accepted lifetime Dropped/down, retaining its endpoint. Do not remove a voter. |

1. Fence A.2's assignment against admission. If admission already won or
   its outcome is uncertain, stop: a missing final reply does not restore
   the two-voter view. Verify Node and application exit independently of
   EOF, join the links and reject premature rebinding.
2. Keep A.2 bound while the FM requests removal at E. Lose the successful
   reply and replay the exact request. Require FM acceptance of B's matching
   Dropped result before reassignment. Neither local completion nor a
   successful rebind proves acceptance.
3. Assign fresh A.3 separately and [replace the peer](#r10b-replace-the-fenced-peer)
   on both survivors. Require one successful copy and one repair Idle for
   E. Keep B and C at E until a separate FM `DoReconfiguration` admits
   A.3 as Secondary at E+1. Verify one Secondary role transition, the
   acknowledged data and a subsequent committed write.

The fixture scripts FM cancellation and acceptance of the replayed removal
reply. It uses the existing Node and RAP operations, then transfers the
Primary role to A.3 to verify the acknowledged data and a new commit.
This is not persistent FM recovery. FM loss, partitions and further
replacement failures are outside this scope.

## R13. FM takeover during repair Idle retirement

The old FM has already fenced admission and B has applied its `RemoveReplica`
for A.2. The host retains that exact intent, proves A.2 and its application
have exited and joins the closed peer binding. Keep both voters alive at E
on their original peer link. The [process cases](../../crates/tools/fube-cluster/src/node/report_tests/controlled/logical/process/retirement.rs)
interrupt both R12 Primary histories at three points:

| FM loss | Before either survivor receives `GenerationUpdate` |
|---|---|
| Copy cancelled, no RAP removal result | Preserve InDrop for inventory. After activation the successor retries the pending `RemoveReplica` as in [R25](#r25-fm-owned-repair-retirement). |
| Removal callback in progress | Let that invocation finish in this case, then reconcile its held result. |
| Successful `RemoveReplicaReply` queued but unsent | Keep the original action. Neither reconnection nor an LFUM ACK authorizes delivery. |

For a completed removal with an unsent result:

1. Wait for both `inventory_ready()` checks and drain peer input. Require
   the successful RAP result and exactly one held reply matching the opened
   A.2 descriptor with state Dropped. Compare both acknowledged inventories
   with the two surviving voters at E. Do not infer removal from inventory.
2. Use `authorize_replay_after_peer_exit` with **A.2**, not A.1 from the
   original loss. The [logical owner](../../crates/libs/fube-node/src/control/controlled/logical/replay.rs)
   checks the closed binding, unchanged survivor, earlier loss, later Idle
   incarnation and FM and RAP operations. Retry the exact `RemoveReplica`
   on the candidate link. Substituting InBuild for Dropped fences the candidate
   and preserves the result for a later round.
3. Activation supersedes the original only with the applied retry's matching
   result. `replace_peer_after_fencing` remains busy while that result is
   queued. Require FM acceptance and a separate A.3 assignment before
   continuing R12 rebuild, admission and transfer.

This is logical route recovery with a scripted FM, not durable FM state
reconstruction. Missing exit evidence, unknown admission, an uncertain
write and survivor loss are not covered.

## R14. Repeated repair Idle failure

The [process fixture](../../crates/tools/fube-cluster/src/node/report_tests/controlled/logical/process/retirement.rs)
now retires A.2 and A.3 at the **same** survivor epoch E before assigning
A.4. Each failed Idle has its own process and application exit proof, joined
binding, FM removal intent, takeover and accepted result. For both original
and promoted Primaries, interrupt two cancellations, two pending removal
callbacks, or a cancellation and an unsent Ready-Idle removal in either
order. The latter cases include a rejected FM candidate; each new grant
still advances by one round.

Replaying the predecessor's exit receipt cannot fence the current process.
An old Ready reply cannot admit the newer Idle, and a retired binding cannot
authorize its result replay. Require one repair Idle at E,
strictly advancing Node and replica identities, and the same two voters
through both removals. Only a separate admission of A.4 advances to E+1.
Transfer the Primary to A.4, read the acknowledged state and commit another
write. This qualifies two successive failures, not an automatic retry policy.

## R15. Repair Idle link loss without exit proof

Closing both peer links does not establish NodeDown. The
[process cases](../../crates/tools/fube-cluster/src/node/report_tests/controlled/logical/process/retirement.rs)
join the links during held copy and after Ready, with both Primary histories.
They confirm the original Node and application are still live. Even a
matching receipt claiming both groups drained fails the supervisor's
physical check. The Primary retains the Idle, and the FM cannot assign a
replacement. Only after separately terminating the original owners and
confirming exit does the fixture proceed with R12 removal and reassignment.

The [cluster ledger](../../crates/tools/fube-cluster/src/fm/node_lifecycle.rs)
checks each new receipt against the deployment, session, Node incarnation,
application profile and both drain flags before recording loss. A recovered
application authorized to launch but not yet admitted requires its original
live-observed owner. The ledger cannot observe process exit: the
[supervisor](../../crates/tools/fube-cluster/src/restart.rs) must still
match the owned child PID and verify both process groups. `LogicalNode`
continues to rely on host attestation; a closed `BindingId` alone is not
permission to invoke the after-exit APIs.

## R16. Written removal reply without FM acceptance

`ControlEvent::Written` retires the action, not the FM's pending removal.
The [process cases](../../crates/tools/fube-cluster/src/node/report_tests/controlled/logical/process/retirement.rs)
lose the FM before it reads the removal reply for an unaccepted Add or
after it reads the reply for an accepted Add but before accepting removal.
Both Primary histories retain the fenced A.2 placement and the two voters at E.

1. Reconcile both inventories. The drained Primary has no held result to
   authorize or supersede. Activate it directly; the old action ID cannot
   be sent again. The successor retries the exact retained `RemoveReplica`
   as ordinary FM input. RA echoes the request under a new operation and
   action ID without repeating RAP removal.
2. In the Ready case, lose the successor before it sends that regenerated
   reply. Now there **is** an unsent action. Use the [R13 protocol](#r13-fm-takeover-during-repair-idle-retirement)
   with its ID. The [Node](../../crates/libs/fube-node/src/local.rs) checks
   the original FM operation, the same Idle's successful RAP operation and
   the later retry that emitted this result. A changed request fences the
   candidate without consuming the action.
3. Accept only the fresh matching reply before assigning A.3. A write of
   uncertain outcome is not a confirmed write and still blocks handover.

## R17. Interrupted removal retry before activation

An R13 candidate can disappear after submitting its exact `RemoveReplica`
retry but before `activate_fm`. The original reply and the retry's reply
then remain together, both unsent. The [logical owner](../../crates/libs/fube-node/src/control/controlled/logical/replay.rs)
revokes the grant but retains the submitted command ID, binding, generation,
original action, committed state and closed peer identity as evidence. It
can collect the retry's result after revocation.

1. Negotiate a strictly newer FM generation. Wait for both survivors to be
   inventory-ready and reconcile both inventories as in R13. Verify two
   `RemoveReplicaReply` actions for the same lifetime in FIFO order: the
   original RAP result followed by the retry's descriptor echo.
2. Call `authorize_interrupted_removal_after_peer_exit(binding, [original,
   retry], closed, &placement)` with the same physical exit evidence. The
   [dispatch core](../../crates/libs/fube-node/src/control/dispatch/core.rs)
   must match the second operation to the revoked candidate's applied
   command. Two ordinary duplicate replies, even with identical bodies,
   cannot supply that proof. Neither single-action API accepts the pair.
3. Send the exact removal on the new link. All three actions remain visible
   and ineligible until activation checks the new command and both original
   IDs. Only then does the core retire the pair and expose the fresh result.
   A rejected request preserves the pair for another candidate.

The [process cases](../../crates/tools/fube-cluster/src/node/report_tests/controlled/logical/process/retirement.rs)
cover revocation before local execution and after collection, plus refusal
of an unproven pair, under both Primary histories. R18 extends this case
to repeated interruptions of the same removal, not arbitrary reply queues
or build and configuration retries.

## R18. Repeated removal retries before activation

Pass **all** held action IDs in FIFO order to
`authorize_interrupted_removal_after_peer_exit`. The R17 pair remains
valid. For each additional takeover, negotiate a newer generation and
repeat the inventory and exit checks. The [logical owner](../../crates/libs/fube-node/src/control/controlled/logical/replay.rs)
retains the IDs proven before the last submission and the revoked
candidate's command ID. The new list must be exactly that prefix plus
the result of that command. The [core](../../crates/libs/fube-node/src/control/dispatch/core.rs)
checks increasing operation IDs, the same entity and lifetime, the
original RAP completion, each retry echo and the latest applied ticket. Activation retires
the entire verified prefix at once and exposes only the fresh reply.

`LogicalNode::MAX_INTERRUPTED_REMOVAL_ACTIONS` is one less than the
32-slot reply queue. With 31 held actions, the candidate can still submit
its retry and activate. If it loses the route with all 32 slots occupied,
another candidate cannot submit a retry, activate or replace the peer.
The Node retains every result; it does not evict one to make room.
The [process cases](../../crates/tools/fube-cluster/src/node/report_tests/controlled/logical/process/retirement.rs)
alternate interruption before execution and after collection, reject
partial and reordered lists, and exercise both outcomes for both Primary
histories.

## R19. Failed RAP removal during FM takeover

The Primary starts InDrop **before** calling RAP. A nonzero result
leaves that descriptor in inventory and emits no `RemoveReplicaReply`.
Reconcile the pending removal as in [R23](#r23-fm-retry-of-a-pending-idle-removal).
Only the activated successor retries the exact FM request. Only RAP
success removes the descriptor and produces the reply.

The [process cases](../../crates/tools/fube-cluster/src/node/report_tests/controlled/logical/process/retirement.rs)
fail removal before FM loss for an unaccepted Add and after the successor
proposal for an accepted Add, under both Primary histories. They hold the
retry to verify that a fresh FM operation owns the same removal and no
success is offered. [Executor cases](../../crates/libs/fube-ra/tests/entity/repair_idle.rs)
exercise repeated errors, changed lifetimes and cached success.

## R20. FM takeover before the first repair Idle removal

The Primary has sent a successful `AddReplicaReply` for A.2. A.2 exits
before admission, and the FM fails before cancelling the build or sending
`RemoveReplica`. The [process cases](../../crates/tools/fube-cluster/src/node/report_tests/controlled/logical/process/retirement.rs)
retain the exact NodeDown proof and exercise both Primary histories with
and without prior FM acceptance of the Add reply.

1. After both survivors drain, reconcile their inventories at E. The
   Primary still reports the opened Ready Idle. Check its exact identity,
   role and endpoint separately. Both inventories must agree on the same
   two Ready voters. The extra Idle neither votes nor proves FM acceptance.
2. No removal exists to retry locally and no Add reply remains queued.
   Activate the drained survivors without replay. A delayed Add reply
   cannot revive the fenced destination, start admission or authorize
   replacement.
3. The successor explicitly cancels the build and sends the first removal
   in its own generation. Use the [FM ledger's pending Dropped descriptor](../../crates/tools/fube-cluster/src/fm/node_lifecycle.rs):
   it contains the endpoint only if FM had accepted the Add. Require the matching
   Dropped reply before continuing R12 replacement and admission.

This case requires the earlier Add reply to have been written. It does
not authorize discard of an unsent reply or an unfinished copy.

## R21. Unsent Add reply after repair Idle exit

As in [R20](#r20-fm-takeover-before-the-first-repair-idle-removal), A.2
exits before admission or cancellation. This time B still holds the sole
successful `AddReplicaReply`. After verified Node and application exit,
retain the closed binding and reconcile the Ready Idle separately from
the two voters. The [Node](../../crates/libs/fube-node/src/control/controlled/logical/replay/evidence.rs)
checks the original FM request, successful RAP build and exact Ready
descriptor. Excluding only that descriptor must recover the completed
two-voter configuration from the earlier loss of A.1.

[R24](#r24-fm-removal-instead-of-add-replay) supersedes the original R21
Add retry. A down destination is no longer eligible for `AddReplica`.
The [live-copy replay](#r9e-completed-copy-with-an-unsent-result) is unchanged.

## R22. FM takeover during unfinished repair copy

A.2 has opened, but copy is still running when A.2 exits and the FM
fails. No `RemoveReplica` has been sent. OpenSF
`GenerationStateManager::GetLfumProcessor` calls
`FailoverUnit::TryGetConfigurationInternal`, which reports the remote
replicas of an open FT. A generation proposal does not cancel a build.

1. Verify physical exit and join the peer links. With the original
   survivor link intact, the [logical owner](../../crates/libs/fube-node/src/control/controlled/logical/replay/evidence.rs)
   can report the exact opened InBuild Idle alongside the two voters.
   Check its identity and endpoint, not a Ready or Dropped substitute.
   The other survivor reports just the voters. This exception does not
   apply to unresolved peer creation, reconfiguration or live copy.
2. Complete the generation exchange and activate with the build unchanged.
   Inventory neither admits the Idle nor starts cleanup. Only the active
   FM's `RemoveReplica` starts InDrop and sends `ReplicatorRemoveIdleReplica`
   to RAP (`ReconfigurationAgent::RemoveReplicaMessageProcessor`).
3. If the first call only cancels copy, the FM retries `RemoveReplica`.
   Wait for successful RAP completion and a matching `RemoveReplicaReply`
   before reassignment. Cancellation alone is not a removal result.

The [process cases](../../crates/tools/fube-cluster/src/node/report_tests/controlled/logical/process/retirement/takeover.rs)
hold copy across inventory and activation under both Primary histories.
The host still owns exit verification: closing a link is not NodeDown.

## R23. FM retry of a pending Idle removal

OpenSF `FailoverUnit::OnReplicaDown` marks a lost volatile Idle Dropped,
down and pending removal, clearing its non-member roles. With an available
Primary, `PendingTask` sends `RemoveReplica` for that lifetime. The
[FM record](../../crates/tools/fube-cluster/src/fm/node_lifecycle.rs)
and the [Primary's remote Idle](../../crates/libs/fube-ra/src/peer.rs)
are different views: RAP removes the opened replica using its retained
endpoint, not the FM's down descriptor.

If the FM fails after cancellation or a RAP error, repeat the generation
exchange. Following `Replica::GetDescription`, the Primary's
[LFUM](../../crates/libs/fube-ra/src/generation.rs) reports InDrop as
Dropped/down while retaining the Idle role. This is not a removal ACK.
The two voters remain unchanged; the FM's pending flag still requires
an exact `RemoveReplica` retry after activation. No host-local retry
is authorized for this request. Only successful RAP completion produces
`RemoveReplicaReply`; the FM checks the pending lifetime before clearing
the flag (`FailoverUnitMessageProcessor::RemoveReplicaReplyProcessor`).

The [process cases](../../crates/tools/fube-cluster/src/node/report_tests/controlled/logical/process/retirement/takeover.rs)
start with R22, lose the next FM after cancellation and another after a
failed removal, then finish with a fresh FM retry. Both Primary histories
retain the same two voters through these interruptions.

## R24. FM removal instead of Add replay

OpenSF `fm/PendingTask.cpp` sends `AddReplica` only for an up InBuild
replica. Once A.2 is down and pending removal, the successor sends
`RemoveReplica` to B instead. `AddReplicaReplyProcessor` ignores a delayed
success for a replica no longer up and InBuild.

1. After the [R21](#r21-unsent-add-reply-after-repair-idle-exit) inventory
   check, call `authorize_replay_after_peer_exit` with the sole held Add
   action, closed binding and exact placement. During reconciliation this
   permits only the successor's Dropped/down `RemoveReplica` with cleared
   roles for that lifetime. An Add retry, the old InBuild body or a changed
   incarnation fences the candidate without consuming the result.
2. Submission is not completion. The [dispatch core](../../crates/libs/fube-node/src/control/dispatch/core.rs)
   retires the unsent Add only when the matching Node command and RA removal
   operation have committed and the old result is obsolete. No Add is
   regenerated or sent. Revocation cancels the permission, not an already
   submitted command; the next candidate reconciles the committed state.
3. Activation can observe [InDrop](#r23-fm-retry-of-a-pending-idle-removal)
   or the matching successful RAP removal reply. Neither activation nor
   a delayed Add clears pending removal. Require FM acceptance of the
   matching `RemoveReplicaReply` before reassignment.

The [process cases](../../crates/tools/fube-cluster/src/node/report_tests/controlled/logical/process/retirement/takeover.rs)
exercise activation during and after RAP removal and route loss immediately
after submission under both Primary histories.

## R25. FM-owned repair retirement

All volatile 3/2 retirement cases now use the pending removal from the
[FM catalog](../../crates/tools/fube-cluster/src/fm/node_lifecycle.rs).
NodeDown clears the non-member role and marks the exact lifetime
Dropped/down. If FM accepted the Add, it retains the Ready endpoint;
otherwise the removal request does not acquire one from LFUM. RAP still
uses the opened Idle known to the Primary.

For [R13 cancellation](#r13-fm-takeover-during-repair-idle-retirement),
[R14 repeated loss](#r14-repeated-repair-idle-failure) and
[R19 errors](#r19-failed-rap-removal-during-fm-takeover), follow the
[R23 InDrop path](#r23-fm-retry-of-a-pending-idle-removal). There is no
host-local retry command. After inventory reconciliation and activation,
the successor sends the exact pending `RemoveReplica` in its own generation.
Each retry of unfinished work has a fresh FM operation. If successful RAP
completion won the race, RA echoes the incoming descriptor instead of
repeating removal. Neither path permits a stale lifetime to complete a
later repair at the same epoch.

## R26. Idempotent removal across FM handover

The [Primary RA](../../crates/libs/fube-ra/src/peer.rs) retains the original
RAP removal operation and Dropped description as evidence, not as the
response to a duplicate request. Once the Idle is absent, `RemoveReplica`
returns success with the request's replica description. This applies to
ordinary retries and to the successor's exact retry after physical exit.
An unknown, bound non-member can also be acknowledged without creating
an Idle or recording a RAP completion.

| Reply operation | Required successful description |
|---|---|
| Original RAP completion | Opened replica with state Dropped and the original replication endpoint |
| Later FM retry | Exact frozen request, including Ready with endpoint, InBuild without endpoint, or Dropped/down |

The [dispatch core](../../crates/libs/fube-node/src/control/dispatch/core.rs)
checks each result by its operation and preserves the same entity, lifetime,
FIFO prefix and applied command checks. An echo without RAP evidence cannot
authorize logical replay. Only removal allows different successive reply
bodies. Rebinding stays blocked until the fresh reply leaves the Node;
the host still requires FM acceptance and independent exit evidence.

The [process cases](../../crates/tools/fube-cluster/src/node/report_tests/controlled/logical/process/retirement/takeover.rs)
cover both Primary histories, including the frozen requests in
[youyuanwu/kuberic#247](https://github.com/youyuanwu/kuberic/pull/247).
The [FM](../../crates/tools/fube-cluster/src/fm.rs) checks success against
the pending lifetime after source and stale-message checks. It does not
use the echoed endpoint or state to infer application removal or deletion.

## R27. Drained redirect handover

When the first 3/2 failover candidate B has already sent its recommendation
for C, B retains an E1 result, not a completed promotion. The
[RA](../../crates/libs/fube-ra/src/redirect.rs) checks the completed E0
admission, attempted E1 roles, both progress samples, selected report and
reverted Secondary inventory. The [logical route](../../crates/libs/fube-node/src/control/controlled/logical.rs)
requires a joined FM predecessor, a newer grant, A's closed binding and
the original live B-C binding. Recheck the evidence before `GenerationUpdate`
and activation. A held, reserved or uncertain recommendation cannot use
this path. Ordinary `ControlledNode` rebind and held-result replay still
reject this stage.

Activation does not dispatch E2, replace A or change roles. An explicit
E1 request to B replays its recommendation. Only the higher-epoch FM
request to C begins the next election. The host must independently prove
A's exit, the accepted redirect and both survivors' histories before
dispatch; neither a local write nor LFUM proves FM acceptance.

The [R27c process fixture](../../crates/tools/fube-cluster/src/node/report_tests/controlled/logical/process/redirect.rs)
admits three empty replicas. B's qualification transport drops replication
from A's exact actor, not copy or control traffic. A and C acknowledge the
first write. After A exits, B reports LSN 0 and C reports `[1,1]` through
the ordinary RAP and peer exchange. Compare B's retained peer result with
C's reply, including deactivation history. Both LFUMs omit progress and
neither claims Primary: B reports A Dropped, C still has the old roster.

Connect, upload and activate in both survivor orders. Cross the Node retry
interval while disconnected, negotiating and active without an unsolicited
recommendation. Retry E1 explicitly and verify the delayed report cannot
change E2. C's new query must reach B before promotion. Read back the first
write at C, observe B applying it and then commit another write through
both replicas. The test replaces the FM routes with the decision retained
by the fixture; durable operator recovery remains Kuberic's responsibility.

## Downstream integration: Kuberic

For R9, migrate typed operations on configured links before opting fresh
pairs into logical routing. Preserve Kuberic's exact successor, fresh
generation, parent rechecks and inventory policy. Its
[serial negotiation](https://github.com/youyuanwu/kuberic/blob/4c36c3ff20e9ea0cd9c65211162e018aa38eecc0/kuberic-fm/src/recovery.rs#L572-L652)
waits for LFUM immediately after sending `GenerationUpdate`, with a
[three-second receive deadline](../../crates/libs/fube-node/src/control/wire.rs#L190-L192)
inside a [45-second recovery budget](https://github.com/youyuanwu/kuberic/blob/4c36c3ff20e9ea0cd9c65211162e018aa38eecc0/kuberic-fm/src/runtime.rs#L315-L319).
Coordinate readiness before starting that exchange or explicitly budget
the wait for copy. Delay discovery and copy independently, including a
copy that outlasts one receive deadline. These are integration constraints,
not SF constants.

### Logical recovery after pair exit

[youyuanwu/kuberic#242](https://github.com/youyuanwu/kuberic/pull/242)
describes the [downstream coordination](https://github.com/youyuanwu/kuberic/blob/490b3a1031b41e905c96793a33c407f61f3f1f37/docs/replica-manager/fm-handover.md#connection-lifecycle)
needed alongside R10. Kuberic owns termination evidence, loss and assignment
decisions, successor authority and source identity. Validate the dialer's
actual source address or independently verify Node identity; a logical
dial does not select a local IP. Keep Pod identities and Kubernetes policy
outside Fube.

1. Connect and propose to all required participants. Before **any**
   `GenerationUpdate`, require `inventory_ready()` everywhere and account
   for host-held and in-transit peer work. Bind readiness to the owner,
   round, intent and participant identities. Invalidate it on change.
2. Confirm **each Node consumed its LFUM ACK** for this candidate via the
   matching upload completion and transition to `Reconciling`. Sending
   the ACK is not proof. A second `GenerationProposal` is invalid outside
   `Negotiating`. These readiness signals are host coordination, not new
   RA wire messages.
3. Validate inventories and repair lineage. For a held result, wait for
   replay authorization before retrying. A drained Node has no action to
   supersede; it can activate directly, but restrict FM dispatch to the
   exact recovery intent until validated. Never classify a written result
   as unsubmitted. Commit the outcome before publishing routing.

Qualify delayed, duplicate and stale readiness signals and real pair loss
on fresh disposable pairs in isolated KinD. Keep configured links as the
default. [youyuanwu/kuberic#244](https://github.com/youyuanwu/kuberic/pull/244)
calls the [Fube R12](#r12-failed-repair-idle-retirement) scenario R11.
Kuberic owns physical exit proof, serialization of retirement against
admission, FM acceptance and a separate conditional allocation of A.3.
Fube's RA change alone does not enable downstream recovery.

### Configured links

[youyuanwu/kuberic#238](https://github.com/youyuanwu/kuberic/pull/238)
is a use case for `ControlledNode`, not the specification for the core.
Kuberic adapts its drive loop to Fube's offers, admission results, binding
IDs and completion evidence. It owns Kubernetes observation, validated
assignments, FM discovery, its successor grant and recovery probe, and
supervision of the disposable process pair. A watch event is not an RA
command. No Kubernetes dependency or per-action API call belongs in Fube.

Kuberic derives `offline_reply` and queue counts from bounded observations;
these are not Fube API fields or proof of origin. If Fube cannot establish
the evidence required for a recovery case, Kuberic must refuse it. New
native behavior needs separate Fube qualification, not a host override.
Downstream process and KinD scenarios should preserve exact completed-build
replay, activation replay ordering and refusal of active-copy and late-reply
takeover. Revoking a grant during a wait must prevent successor dispatch.

The [adoption proposal](https://github.com/youyuanwu/kuberic/pull/240)
requires qualification against the exact Fube candidate with **only**
`ControlledNode` after attachment. Adapter results are not switch evidence.
Revoke a lost FM binding before advancing, and negotiate through `admit_fm`
on the authorized candidate link. A proposal does not change the source;
the accepted update changes receive authority, and the matching LFUM reply
advances send generation. Suppress offline diagnostics if either receipt
count is nonzero at observation or publication, or delivery was attempted.
Never reconstruct provenance from a later sample.

[sf-actions]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/ra/Infrastructure.SendMessageActions.h#L14-L88
[sf-generation]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/ra/GenerationStateManager.cpp#L23-L41
[sf-batch]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/ra/Communication.FMMessageBuilder.cpp#L48-L86
[sf-sequence]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/ra/MessageRetry.FMMessagePendingEntityList.cpp#L137-L183
[sf-order]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/ra/Infrastructure.StateMachineActionQueue.cpp#L21-L53
[sf-upload]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/common/RALFUMUploadOperation.cpp#L14-L40
[sf-request]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/common/SendReceiveToFMOperation.cpp#L34-L141
[sf-peer]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/FederationWrapper.cpp#L199-L229
[sf-routing]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/FederationWrapper.cpp#L31-L105
[sf-pending]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/fm/PendingTask.cpp#L131-L171
[sf-build]: https://github.com/microsoft/service-fabric/blob/3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d/src/prod/src/Reliability/Failover/ra/ReconfigurationAgent.cpp#L1848-L1936
