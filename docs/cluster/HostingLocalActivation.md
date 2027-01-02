# Owned local Hosting activation

**Status:** bounded H4 local package/process activation is implemented. This is
not a deployed Rust node or serving-readiness qualification. The separate
[production local RA/RAP composition](StatelessRaRap.md) drives actual service
lifecycle through this same owned session. Native source semantics use Service Fabric
`3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d`; release-native regression uses the
separate Linux x86-64 SF **11.8.121.4** profile, not binaries asserted built from
that source. See [Hosting design](RustHosting.md) and
[registration/events](HostingRegistrationEvents.md) for the adjacent boundaries.

The separate [stage-two FM composition](MinimalFmCluster.md#node-wide-coordination-stage-2)
now carries native node intent, service-description updates and public load
reports through the original local session. Actor-12 admission includes
`ProxyUpdateServiceDescriptionReply`, `RAPReportLoad` and
[one-way `RAReportFault`](RustRaPort.md#r2-rap-faults); registration-only owners still
reject lifecycle sends. This does not enable reconfiguration, FMM, multi-FT
deployment, new data-engine hooks or recovered serving.

## Profile and package

The public [`local::Activation`](../../crates/libs/fube-hosting/src/local.rs#L92-L185)
defaults to one trusted local application, one SharedProcess service package, one
stateless singleton service/type with InstanceCount=1, and one ExeHost code
package. Linux trusted numeric-loopback/no-TLS IPC is required. There is no
cross-owner placement catalog: callers must not activate competing hosts for the
same native application/package/type/activation key. Multiple owners are not
permission to violate that placement limit.

The supported package is an ordinary caller-supplied application directory:

```text
package/
  ApplicationManifest.xml
  LocalService/
    ServiceManifest.xml
    Code/
      hosting-local-app
```

The [explicit minimal fixture](../../crates/samples/hosting-local-app/README.md)
uses `fube-runtime` and no native SF libraries. Its package templates are separate
from `rust-runtime-app/pkg`: the latter has stateful/config/data and other
unsupported content and is rejected, never silently filtered.

The [shared validator](../../crates/libs/fube-local-host/src/manifest.rs#L199-L446)
retains the [manifest profile](../runtime/ManifestTestHost.md#exact-supported-xml-subset):
allowlisted XML/attributes/namespaces, bounded literal parameters and whitespace
argv, Work or CodePackage working folder, optional fixed internal TCP endpoint
metadata, safe relative identifiers, executable regular Program and no code-tree
symlinks/nonregular files. Config/data, stateful replica lifecycle, multiple imports/code packages,
exclusive activation, setup/guest/DLL/container, unsupported policies/topology,
ImageStore downloads and resource governance are not enabled. Endpoint metadata
does not reserve ports. Inputs must stay trusted and immutable through copy;
this is not a hostile filesystem or malicious-same-user sandbox.

The existing run parent must resolve outside the source Code directory.
Canonical path checks reject equal or nested paths, including symlink aliases,
before reserving a root, and recheck separation before materialization.

### Unified Rust and native startup

The same `Activation::start` and owned-process supervisor launch either runtime.
Rust startup remains the default. Native SDK applications explicitly supply
`Options::native_runtime = Some(NativeRuntime::new(native_directory,
dependency_directory)?)`; the paths are canonicalized, never discovered from
inherited loader/cluster configuration. The shared native setup used by the
standalone test host supplies loader paths and private native data/object/log
configuration inside the owned run layout. It does not load SF libraries into
Hosting or enable another placement/security/lifecycle profile.

Native SDK requests use the existing `NativeClientLocal` deadline policy because
they omit propagated per-request deadlines. Rust defaults remain `Propagated`;
host/PID/package/session admission, finite authority, bounded decoding and task
ownership remain identical. Native library/version/ABI compatibility is the
caller's responsibility; the [native runner](../runtime/RustTestHost.md) checks
the selected SF 11.8.121.4 pins before launching its fixture.

### Opt-in volatile stateful registration

Set `Options::profile` to
`fube_hosting::local::Profile::VolatileStatefulRegistration` before constructing
the owner. This admits exactly one `StatefulService` with `SingletonPartition`,
explicit target/minimum **1/1**, and one matching `StatefulServiceType` with
explicit `HasPersistedState="false"`. The remaining package, host/security and
process ownership restrictions above are unchanged. The default profile and
native test-host `Package::load` remain stateless-only; this is not automatic
profile detection or mixed-package admission.

Materialization preserves the stateful declaration in both the service manifest
and digested service-package XML. The real application attaches normally and
registers its stateful factory through actor 9 on the exact owned PID/package/
runtime/session. Lookup is a registration fact, not replica readiness. Native
type-registration messages carry the type identity/context, not a new
stateful-kind field; no wire schema is added.

The [separate minimal fixture](../../crates/samples/hosting-local-app/pkg-stateful)
registers `LocalStatefulType`; its `create_replica` records an observation and
returns an explicit unsupported-profile error if unexpectedly invoked.
Registration never calls it. This profile rejects the stateless local Node
composition and lifecycle sends on its returned `HostLease`, before any RAP
Open/Close is submitted. Lease renewal/withdrawal and explicit owned cleanup
remain available. No stateful RA/RAP lifecycle, primary role, application data,
config/data packages, replication or recovery is enabled.

The native-free `hosting-local-app` activation tests execute actual registration,
same-runtime lookup and renewal across multiple finite lease intervals, reject
undeclared registration and persisted admission, verify no replica callback, and
independently check reaping/group drainage/root removal. A separate authority
withdrawal test observes terminal expiry and cleanup. These are not deployed
native stateful qualification or M2 completion.

### Opt-in volatile stateful local lifecycle

`Profile::VolatileStatefulLifecycle` admits the same strict package, but requires
an original consumer gate before launch. Compose an unstarted `Activation` with
`fube_node::local::Node::new`, start/register it, then call `open_stateful` with
the matching package/service/version/node identity, a valid current epoch,
native Idle role **2**, InBuild state **1**, and target/minimum **1/1**.
This is trusted local authorization, not an implemented FM or peer request.
`add`, `add_from_fm` and `fm_work` do not enable stateful network control.

The original committed RA lookup/acquisition and `RuntimeOpen` effect drive
actor-12 `ReplicaOpen` on the admitted Hosting session. Existing application RAP
creates the replica, opens its service-returned public replicator control, and
selects IdleSecondary. The semantic one-way reply completes Open after the state update
commits. The RA's internal `Phase::Ready` means this Open completed; the native
replica stays **Idle/InBuild**, with no serving endpoint or write authority.
Only a local `LocalStatefulOpenReply` observation is produced, never a fabricated
`AddInstanceReply`, `AddPrimaryReply` or `CreateReplicaReply` network send.

Ordinary `close` drives the same committed actor-12 Close path. Runtime control
and service cleanup/final disposal precede semantic completion; the original H2
acquisition is released exactly once. Drop/Abort remain bounded cleanup options.
Duplicate/stale traffic cannot recreate the lifetime or release usage twice.
Replacement, reopen/adoption, primary/configuration/build/data-loss work and
persisted replicas reject. Finite leases, original store uncertainty fences and
independently verified process/group/reap/directory cleanup remain unchanged.
Local terminal state retains a typed `StatefulClosePending` reporting obligation
in `external_pending`, not a stateless `ReplicaUp` send or native FM/peer
completion. Those network handlers/choreography remain gated P4 work, not
synthesized ACKs; local quiescence/disposal does not acknowledge that escrow.

Native semantic authority remains pin
`3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d`:
`Reliability/Failover/ra/FailoverUnit.cpp:5250-5330` selects InBuild for Idle Open;
`ReconfigurationAgent.cpp:883-930` distinguishes stateless, Primary and peer
completion; `FailoverUnit.cpp:5472-5551` also owns terminal reporting. This local
profile reuses the existing proxy schemas/runtime, not
those network processors or a new wire protocol. The default lifecycle fixture
implements public SF-style stateful/control interfaces with a real owned loopback listener and
resource file; all data, quorum, copy/build and primary-only controls explicitly
fail. It is not a replication engine or M2 qualification.

The lifecycle tests observe native-free real Open/Close, public access denial,
control-listener release, a held service destructor, close-error Abort/disposal,
duplicate/stale traffic, original usage, lease loss during Opening/Open, and
physical cleanup. RA model tests separately hold actual commits and reject
foreign/Primary completions. Registration-only tests still prove no callback
and rejected lifecycle sends.

#### Opt-in real-data Idle lifecycle

The same package/profile also supports the explicit fixture argument
`--stateful-lifecycle --data-replicator`. It captures the normal runtime integration
at factory creation and constructs the existing `fube-data` engine during service
Open through `NativeRuntimeIntegration::create_replicator`, with the public
partition and a minimal observed in-memory provider. RAP invokes the actual
service-returned `RuntimeReplicator`; neither RA nor Hosting links application
objects or obtains private data-engine control.

The replica remains Idle/InBuild with no serving endpoint. Two valid public
`IStateReplicator` writes fail as NotPrimary and leave the engine's sequence
progress and owned-operation budgets unchanged. Tests observe the real engine's
Idle/non-ready state, exact native-shaped replication endpoint and actual
listener, duplicate/stale traffic and one original H2 acquisition.
Graceful Close, close-error Abort and direct ForceAbort release the listener and
join provider/service disposal before semantic Close and exact H2 release.
Separate held provider and service destructors retain the original Closing/use
obligation; the application remains locally leased while held.

Opening/Open lease-loss tests construct the actual engine before withdrawing
renewal. They independently observe its socket disappear and the waitable process
exit, without asserting a graceful provider/service destructor receipt. Physical
process-group drainage, reap and root removal remain separate checks.
The custom-control and registration-only modes stay unchanged. This adds no
Primary/configuration/build/copy, acknowledged data, FM/peer choreography,
recovery or native stateful/M2 qualification.

### Opt-in initial singleton Primary lifecycle

`Profile::VolatileStatefulPrimaryLifecycle` is a separate trusted-local profile
with the same strict volatile stateful 1/1 package constraints and mandatory
original-consumer-before-launch gate. The fixture argument `--stateful-primary`
selects normal real-data construction. `Node::open_stateful_primary` authorizes
one fresh Primary/InBuild lifetime with an invalid/absent previous configuration,
not promotion of an existing Idle replica. Registration-only and Idle admission
remain unchanged; FM AddPrimary, peer control, replacement, reopen/adoption,
configuration changes, persisted replicas and recovery still reject.

The original committed lookup/acquisition and `RuntimeOpen` drive the existing
RAP initial-Primary sequence through the service-returned public replicator.
At native source pin `3988b4518236d2d0a37f4d8bdcdf0a2093c5a61d`,
`Reliability/Failover/ra/ProxyActionsList.cpp:44-54` defines OpenPartition,
ReconfigurationStarting, OpenReplica, OpenReplicator, ChangeReplicatorRole,
ChangeReplicaRole, ReportAnyDataLoss and ReconfigurationEnding.
`ReconfigurationAgentProxy.cpp:300-449` selects that distinct New-mode path;
`FailoverUnit.cpp:5250-5330` makes the successful initial Primary Ready.
No blanket UpdateConfiguration, direct engine role setter or fabricated
data-loss completion substitutes for that sequence. This local profile rejects
state-changed-on-data-loss completion instead of enabling its upstream protocol.

RA accepts only matching original identity, role, epoch, native-shaped InBuild
reply and nonempty service/replication endpoints, then commits Primary/Ready
before publishing its local `LocalStatefulOpenReply`. This is not a native
AddPrimaryReply or FM acknowledgment. Model tests hold real commits, veto the
initial insert, reject foreign/late/invalid completions and verify exact usage
release after committed Close.

The fixture owns an actual joined numeric-loopback application listener.
Public writes before service role completion fail as ReconfigurationPending
without sequence consumption. Application requests additionally require runtime,
service, replicator and engine Primary roles, matching epoch, readiness and
public partition access. An independent client submits one fixed nonzero public
`IStateReplicator` mutation; the application applies the admitted sequence to its
provider before waiting for the separate quorum result. The client verifies
assigned/applied/committed progress and reads back the value. This is singleton
volatile acknowledgment, not a replicated secondary ACK or durability claim.

Real-process tests hold provider and service disposal independently, observe
access denial during retirement, join both listeners/resources before semantic
Close and exact H2 release, and retain `StatefulClosePending` external reporting.
Duplicate/stale traffic cannot reopen or resurrect endpoints. Opening/serving
lease loss independently checks both sockets and the waitable process exit,
then owned group drainage/reap/root removal; hard fencing does not fabricate
provider/service destructor receipts. Request-ledger retry/ambiguity semantics,
mixed/config/data packages, FM/peer choreography, copy/build, recovery and native
stateful/P4/M2 qualification remain outside this slice.

### Fresh local persisted Primary

`Profile::PersistedStatefulPrimaryLifecycle` is a separate trusted Rust
ExeHost profile. Use `Options::persisted_work_directory` with an absolute,
not-yet-created directory under an existing parent outside the code and
deployment trees. Hosting reserves it exclusively for `Fabric_Folder_App_Work`
and the `Work` working folder. The caller owns this directory even on
partial startup failure. `terminate()` removes only the temporary deployment;
never use the fresh profile to recover or reset an existing directory.

The package must declare `HasPersistedState="true"`, one SharedProcess
stateful singleton and target/minimum 1/1. Bind the original Node before
launch. `Node::open_stateful_primary` requires a fresh Primary/InBuild
description with matching package, no previous epoch, endpoints or progress.
Volatile profiles still require explicit `false`.

Use ordinary `Close` and drive until the [committed Down StandBy](RustRaPort.md#r8a-fresh-local-persisted-primary)
and execution quiescence. Full `quiescent()` still waits for Hosting usage.
Call `terminate`, drive and collect the release on `Ok(false)`, then retry
termination before closing the executor and store. Ordinary Close does not
authorize reopen, removal or promotion.

An authenticated transient `RAReportFault` from an open replica instead
drives [same-host Restart](RustRaPort.md#r8b-live-persisted-restart).
Hosting carries `StatefulServiceReopen` and its distinct reply on the
original IPC session. No new deployment or second usage acquisition is
needed. The `rust-txn-app` fixture opts into `--local-restart` on persisted
loopback only. Its diagnostic route observes recovery, not serving authority.

The reopened singleton accepts [explicit FM promotion](RustRaPort.md#r8c-live-singleton-promotion)
through `reconfigure_from_fm`. Hosting routes `ReplicatorGetStatus` and
the singleton catch-up and final `UpdateConfiguration` calls to the same
registered runtime. The ordinary volatile and peer profiles do not gain
singleton promotion or persisted admission.

### Persisted singleton host replacement

For [R8f](RustRaPort.md#r8f-singleton-app-host-crash), create the original
SQLite store with `RestartBinding::create_new`. Retain the owning Node
after app-host loss. Drive the committed Down StandBy and explicit teardown
as above, drain receipts and close the executor and store. Then call
`Node::prepare_persisted_restart` with the original binding and current FM
generation. It returns `PersistedStartup` and the reopened store.

Hosting transfers the locked directory handle once, only after physical
cleanup and delivery drain. Replacing the pathname, changing the package
manifest, or passing the directory to a fresh `Activation` cannot authorize
recovery. Keep the source package and caller-owned storage immutable during
handoff. Loss of the supervising process is not covered.

Use `local_node` and `registration` for the new NodeUp. After
`accept_node_up_ack`, await `commit_reopen` on the same owner (including
after cancellation). Only then call `into_node` and `start` with the same
package. The package version stays fixed; the host, IPC session, registration
and usage acquisition are new. Successful reopen grants no client access.

### Persisted singleton Node loss

For [R11a-b](RustRaPort.md#r11a-b-persisted-singleton-node-loss), the
original supervisor must receive `Node::persisted_singleton_report` over
its trusted launch channel **while the Node is alive**. Call
`PersistedSingletonWatch::observe` with the original options, owned Node
process status and FM binding. Check `ready()` against the intended
placement. The watch pins the locked work directory by device and inode,
and retains the exact package, version and two process group identities.
A report file alone cannot reconstruct the watch after exit.

After the surviving FM records NodeDown, call `prepare_after_node_down`
with the original Node's cleanup receipt and current binding. Both groups
must have no live members and the owned Node must be reaped. Hosting takes
the exclusive lock on the pinned directory and rechecks its path before
SQLite restart and again at launch. The watch transfers ownership once.
Use the same `PersistedStartup` sequence as above. The supervisor remains
responsible for the dead Node's temporary deployment; never remove the
persisted work directory as part of that cleanup.

### Interrupted persisted startup

For [R11e](RustRaPort.md#r11e-interrupted-persisted-startup), retain the
startup owner and the pinned directory until launch. If the FM retires an
unlaunched attempt, drop the caller's `Store` handle **without closing**
the store and consume `PersistedStartup::restart_before_launch` with a
newer generation from the same FM. Use the returned startup and store.
This requires exclusive ownership and an explicit Node context. A pair
cannot skip an already committed replica increment.

After `into_node` and `start`, obtain `Node::interrupted_singleton_report`
before driving Existing Open or once StandBy is open. Create a new
`PersistedNodeWatch` on the replacement's own launch channel. An Opening
watch cannot authorize promotion. Before sending `DoReconfiguration`,
use a StandBy watch and call `track_promotion` with the exact FM session
and intent. This records evidence only; it does not send the command.

On a second crash, retire that replacement's route, reap its process,
verify both groups and call `prepare_after_node_down` on **its** watch
with the newer FM generation. The original watch and old activation
receipt are not transferable. Reopen and promote as a new lifetime.

### Persisted pair build

`Profile::PersistedStatefulPair` requires explicit `HasPersistedState="true"`,
target/minimum 2/1, a common nonzero `service_package_version_instance`,
and a separate fresh `persisted_work_directory` for each application.
Bind one original peer per Node before opening. The single voting Primary
uses the same restart and promotion sequence as the 1/1 profile, without
resizing. The destination opens only on an admitted peer `CreateReplica`.

[FM-directed copy](RustRaPort.md#r8d-live-persisted-idle-build) uses the
application replicators, not the control channel. A Ready Idle reported
by the Primary remains an InBuild Idle at the destination until explicit
[membership admission](RustRaPort.md#r8e-live-secondary-admission). The
same owned runtime changes role to ActiveSecondary without another Open or
copy. The fixture checks the replicated value through local diagnostics;
the Secondary publishes no service endpoint and cannot accept writes.
This profile does not enable live removal or automatic recovery.

### Persisted quorum admission

`Profile::PersistedStatefulQuorum` selects a persisted 3/2 singleton
partition with a common nonzero package version instance and a separate
fresh work directory per host. Bind the other two Node incarnations on
each Node before opening. This is a fresh build, not the 2/1 restart
profile. The local Primary opens at `NoWriteQuorum`. Explicit FM
`AddReplica` requests build two Idles; neither copy grants write access.
Use one [three-member admission](RustRaPort.md#r28-persisted-three-replica-recovery)
for both I/S transitions. The fixed placements cannot be replaced during
admission, and a Primary-only RAP refresh cannot complete catch-up or End.

The [transaction fixture](../../crates/samples/rust-txn-app/tests/persisted_singleton/quorum.rs)
uses three application processes, real IPC and data transport, SQLite RA
stores and independent KTL logs. After both Secondaries apply a TStore
write, it closes C without changing membership and pauses B. The next
write remains pending until B resumes, then A and B report the same
committed version.

For [first Primary loss](RustRaPort.md#r28-persisted-three-replica-recovery),
observe A's app-host exit and committed Down StandBy, drain and retire A
and close its executor. Call `Node::bind_persisted_quorum_loss` on B and
C with the same retired Node and candidate. Compare both returned intents
before explicit FM dispatch. A's original Node is needed as evidence;
this is not independent Node process loss or interrupted-admission recovery.

For [R28d](RustRaPort.md#r28-persisted-three-replica-recovery), use the
retired A's `prepare_persisted_restart`, commit the new replica instance
and open Existing. A still reports its previous Primary role but cannot
serve. After all three LFUM uploads are acknowledged, call
`Node::bind_persisted_quorum_return` with B, C and A and their respective
inventories. It installs all three local bindings together and returns the
only admissible `AddReplica`. Send that request and then explicitly admit
the Ready Idle alongside both surviving voters. A retry refresh must keep
both voters, not reduce the configuration to B.

The partial-copy case verifies the missed TStore version was replayed
on A's original KTL stream. The full-copy case advances B through two
checkpoints while A is offline and verifies rebuilt rows and a replacement
stream. Both pause C and require B and A to commit a new write together.

Once the restored membership commits, the same loss procedure can elect
the reopened A after B's app host exits. The fixture verifies the new
election uses the restored epoch and replica instances. If only one
Secondary survives, neither an FM retry nor expiration of the progress
wait substitutes for a second response. The service remains non-writable.

### Persisted Secondary Node loss

For [R11c](RustRaPort.md#r11c-persisted-secondary-node-loss), use
`Node::persisted_node_report` and `PersistedNodeWatch::observe` with
the original `PersistedStatefulPair` options and explicit Node context.
Only the admitted Ready Secondary is eligible. Keep the Primary alive
and follow the [physical fencing and startup sequence](#persisted-singleton-node-loss)
on the failed side. Do not attach a peer from disk.

After Existing reopen, upload and acknowledge both LFUM inventories.
Call `Node::bind_persisted_rejoin` on each side with the same fenced
Secondary predecessor, the authenticated opposite Node and its inventory.
Drive both owners and dispatch FM `AddReplica` for the returned Secondary,
not a fresh Idle allocation. The Primary receives one configuration update
to exclude the old incarnation and a separate refresh after activation.

For [R11f](RustRaPort.md#r11f-interrupted-secondary-rejoin), capture a new
`Node::interrupted_secondary_report` after Idle Open and before delivering
Activate. Observe it with the replacement's actual process, Node context
and FM generation. On another loss, repeat physical fencing with that
watch and a strictly newer generation. An earlier watch or a changed
on-disk role cannot stand in for this evidence. Reconcile the new StandBy
against the same Primary's old InBuild member. The first FM `AddReplica`
retires the previous Idle session; retry that exact Add after successful
RAP removal to start the replacement. Do not remove the configured voter.

For [R11g](RustRaPort.md#r11g-secondary-loss-during-rejoin-activation),
call `PersistedNodeWatch::track_rejoin_activation` with the authenticated
Primary, generation header and exact Activate **before** delivery. Keep
the Idle watch through the role callback. Only the tracked configuration
can explain a changed record; it is not an acknowledgment. After loss,
follow the same fencing, StandBy and FM retry sequence as R11f.

Keep that watch even after the Secondary sends `ActivateReply`. If the
Primary still reports InBuild, follow R11f. If it accepted the reply
and reports Ready, [R11i](RustRaPort.md#r11i-secondary-loss-during-primary-refresh)
requires the matching Activate record on disk. Drain the old local
effects before rebinding. The next FM Add replaces the configured
instance without `RemoveIdle`; the old refresh cannot authorize Build.

### Persisted Primary Node loss

For [R11d](RustRaPort.md#r11d-persisted-primary-node-loss), capture the
same live watch on the admitted Primary. After FM records NodeDown and
the supervisor reaps the Node, call `bind_persisted_primary_loss` on
the surviving Secondary with that watch, process status and current
binding. Hosting verifies both process groups have stopped without
claiming the old work directory. Binding retires the peer but does not
start promotion. Drive the exact FM reconfiguration to completion.

Use `prepare_after_node_down` separately for the former Primary. It must
still claim the pinned work directory and match the complete SQLite
record before NodeUp. Reopen as StandBy, reconcile both acknowledged
inventories with `bind_persisted_return` on each side, then build and
admit the Idle under explicit FM control. Unlike R11c, the returning
replica no longer belongs to the current configuration.

For [R11j](RustRaPort.md#r11j-primary-loss-during-rejoin-refresh),
refresh the Primary watch after it commits the rejoined Secondary as
Ready. `persisted_node_report` can capture that membership while the
RAP refresh is pending. The previous report cannot identify the new
Secondary. Use the same physical fencing and explicit FM failover as
R11d; the survivor must have completed its own activation. After
promotion, bind the former Primary's new instance before forwarding
its creation or activation replies.

For [R11k](RustRaPort.md#r11k-primary-loss-before-activatereply-acceptance),
capture the Primary watch while it awaits `ActivateReply`. The surviving
Secondary has completed activation. Keep InBuild in the FM promotion
request and the former Primary's old inventory, not in the promoted
replica's live state.

For [R11l](RustRaPort.md#r11l-primary-loss-during-secondary-activation),
use the same InBuild watch while the Secondary's committed Activate is
still awaiting RAP. Do not substitute a stable Secondary report. After
fencing, deliver the new FM reconfiguration without waiting for a peer
reply. Retry that intent if the role callback kept RAP busy. Only status
for the new epoch can start catch-up.

For [R11m](RustRaPort.md#r11m-primary-loss-before-activate-delivery),
use the Primary watch captured **after Build**, while Activate is still
undelivered. The survivor must be the same configured Secondary opened
as S/I, not a new Idle allocation. Fence the old route and send the
S/P InBuild failover command directly. Do not deliver the old Activate
or synthesize a Secondary role change. Expect InBuild through status
and catch-up, then Ready at End.

For [R11n](RustRaPort.md#r11n-primary-loss-during-unfinished-rejoin-copy),
capture `Node::building_primary_report` during the same-CC Build. It
identifies the opened peer, not copy completion. A failed status or
transient restart after an FM election cannot authorize catch-up.
If both processes are fenced **before** that election, reopen the
Primary with this watch and the Secondary with its opened Idle watch.
After both StandBy uploads are acknowledged, use `bind_persisted_recovery_peer`
on each side and the paired FM recovery below. Neither stored role
authorizes a singleton promotion or a live peer route.

If the failed candidate already committed the higher epoch, follow
[R11o](RustRaPort.md#r11o-recovery-after-the-copy-election-faults).
Retire its app host and executor and use `prepare_persisted_restart`
with the committed Down StandBy. Do not reuse its pre-election Idle
watch. Reopen the former Primary with the Build watch. After both
uploads, bind the two fresh inventories and retry the failed candidate
with the former Primary up in PC only. A `ChangeConfiguration` selecting
the former Primary requires another explicit FM command and fresh
progress on both replicas.

For [R11p](RustRaPort.md#r11p-candidate-node-loss-during-the-copy-election),
retain the opened Idle watch **before** candidate Node loss. After
fencing the Primary, call `track_promotion` with the current FM session
and exact failover request before dispatch. If the candidate Node dies,
fence its Node and application too, then use `prepare_after_node_down`
with a newer FM generation. The store distinguishes an unchanged Idle
from a committed election. Only the latter preserves the higher epoch
and requires the R11o retry. Neither watch grants a vote.

For [R11q](RustRaPort.md#r11q-redirect-sender-node-loss), capture
`Node::redirected_secondary_report` after `ChangeConfiguration` and
before the next FM command. Fence that sender and its application, then
call `prepare_after_node_down` under a newer generation. Keep the former
Primary running. After both fresh uploads are acknowledged, call
`bind_persisted_redirect` on each Node with the fenced sender's previous
Node instance and the authenticated peer inventory. Only a new FM
`DoReconfiguration` for the fresh pair starts the next election.

For [R11r](RustRaPort.md#r11r-candidate-node-loss-before-getlsnreply-acceptance),
capture `Node::pending_copy_election_report` while the PC-only `GetLSN`
is outstanding. If the candidate dies with the reply withheld, use the
same fencing and fresh uploads as R11q, but call `bind_persisted_copy_retry`
on both Nodes. Retry the returning candidate under a new FM epoch. The
survivor's earlier reply is not a `ChangeConfiguration` decision.

For [R11s](RustRaPort.md#r11s-candidate-node-loss-during-peer-status),
use the same watch and retry binding if the former Primary has committed
`GetLSN` but still awaits RAP status. Its upload must report StandBy,
not an acting Primary. Do not wait for or forward the old completion;
the replacement's next query requests fresh status.

For [R11t](RustRaPort.md#r11t-candidate-node-loss-before-getlsn-delivery),
keep the original peer binding if `GetLSN` never reached the former
Primary. Fence the candidate using its pending election watch. Pass the
survivor's unchanged stable report and the replacement's E/E2 report to
`bind_persisted_copy_retry` on opposite Nodes. Do not replay the missed
query or rewrite either report. Only the next FM retry can advance the
survivor's epoch.

For [R11u](RustRaPort.md#r11u-candidate-node-loss-during-local-status),
`pending_copy_election_report` is also valid while the candidate waits
for local RAP status after committing E/E2. It is not valid at peer
binding alone. Fence the candidate and use the R11t sequence without
waiting for a local result or assuming a peer query was sent.

For [R11v](RustRaPort.md#r11v-candidate-node-loss-at-retry-commit),
capture `bound_copy_election_report` on the E/E1 candidate after binding
the former Primary. Call `track_promotion` with the current FM session
and exact E/E2 retry before dispatch. If the candidate dies, fence it
and retain that watch across `prepare_after_node_down`. After the fresh
uploads, use `bind_persisted_issued_retry` with the watch on both Nodes
if the replacement reports E/E1. For E/E2 use `bind_persisted_copy_retry`
as in R11u. Do not replace the stored epoch with the tracked one.

For [R11w](RustRaPort.md#r11w-candidate-node-loss-before-retry-issuance),
keep the same bound watch. If FM never issued the retry, call
`confirm_unissued_copy_retry` with the retired Node's new restart binding
and FM's retained E/E1 unit before `prepare_after_node_down`. Do not
infer this decision from a missing receipt. After both fresh uploads,
use `bind_persisted_unissued_retry` on each Node with that watch. Issue
E/E2 only for the replacement candidate.

For [R11x](RustRaPort.md#r11x-candidate-node-loss-during-peer-binding),
wait for both StandBy uploads to be acknowledged. If the candidate has
not bound its peer, call `unbound_copy_election_report` with the former
Primary's authenticated Node instance and inventory. This captures a
watch without installing a route. If the candidate has already bound
its peer, use `bound_copy_election_report`. Either way, follow R11w
after loss. The former Primary need not have installed its own route.

For [R11y](RustRaPort.md#r11y-candidate-node-loss-before-upload-acknowledgment),
the former Primary's upload is acknowledged but the candidate's reply
is pending. After `take_lfum_inventory`, pass the candidate's local
upload ID and the former Primary's authenticated instance and inventory
to `pending_copy_upload_report`. The watch does not acknowledge the
upload. On loss, follow R11w with fresh uploads; never transfer the
old reply to the replacement.

### Persisted pair host replacement

After stable P/S admission, [R8g](RustRaPort.md#r8g-configured-pair-app-host-crashes)
uses the [singleton teardown and restart sequence](#persisted-singleton-host-replacement)
independently on each Node. Both original stores must have been created
with their own `RestartBinding`. A replacement opens only its own directory,
as StandBy, with no peer binding. Do not call `bind_peer` with saved metadata.

After both reopens, call `Node::bind_persisted_recovery_peer` on each side
with the other Node's independently verified incarnation and matching
ordinary-FM inventory. This checks the local host registration and binds
one route. It does not restore an IPC session, promote a Primary or resume
replication. The supervising processes must survive both app-host losses.

[R8h](RustRaPort.md#r8h-live-pair-progress) requires an explicit FM
reconfiguration at the bound generation. Both StandBy hosts sample
progress without updating the runtime epoch. If the original Primary is
selected, RAP can change its role while writes remain
`ReconfigurationPending`: the peer still needs a rebuild for quorum.
The local role callback is not a successful FM reply.

[R8i](RustRaPort.md#r8i-live-rebuild-during-catch-up) resumes Idle on
the reopened Secondary through `ReplicaOpen`, without another service
Open, registration or usage acquisition. Keep driving both Nodes while
the candidate's RAP catch-up waits. The Phase 2 `DeactivateReply` permits
a no-flags configuration refresh, not activation. Neither that refresh
nor the eventual catch-up completion alone grants client writes.

[R8j](RustRaPort.md#r8j-recovered-pair-activation) uses the same resumed
runtime for the Idle-to-ActiveSecondary role change. The original Primary
waits for the committed `ActivateReply` before issuing RAP End. RAP controls
write access; the RA commits stable membership before replying to FM.
An exact activation retry does not open the service or repeat a completed
role change.

[R8k](RustRaPort.md#r8k-live-candidate-redirect) keeps both hosts on
StandBy across a redirect. A new FM selection and fresh progress on both
hosts can reverse their roles. The former Primary resumes as Idle in the
same runtime and cannot serve writes after becoming ActiveSecondary.

[R8l](RustRaPort.md#r8l-interrupted-live-progress) repeats the handoff
when both replacement hosts die during progress selection. Each supervisor
must drain and reap its own replacement before transferring the original
storage directory again. Neither the prior registration nor its status
result authorizes work on the next host.

[R8m](RustRaPort.md#r8m-interrupted-idle-rebuild) also reopens the
destination after Idle open or completed copy, before Phase 2 deactivation.
Its saved Idle role does not resume the runtime or grant access. A new
`CreateReplica` after progress selection resumes Idle on the new host.

[R8n](RustRaPort.md#r8n-lost-phase-2-deactivate-reply) retains the
intermediate Secondary vote if the destination committed deactivation
before host loss. The replacement still opens as StandBy. Neither the
vote nor the previous copy restores an active runtime role.

[R8o](RustRaPort.md#r8o-interrupted-ready-refresh) through
[R8s](RustRaPort.md#r8s-repeated-and-redirected-interruptions) repeat the
same fenced handoff before Ready refresh, during history transfer, and
through Secondary activation and Primary End. A committed RA action does
not prove RAP ran it. Even a previously activated Secondary reopens as
StandBy. Both new hosts need fresh control and runtime work before the
Primary can serve and replicate a new write. [R8 qualification](RustRaPort.md#r8t-live-qualification)
requires surviving supervisors, not independent Node process recovery.

### FM-authorized fresh Primary

`Profile::VolatileStatefulFmPrimary` separately admits the same strict volatile
1/1 package and original-consumer-before-launch gate. Local
`open_stateful_primary` does not authorize this profile; only
`add_primary_from_fm` accepts its matched fixed FM source/generation and issues
the distinct RA `AddPrimary` command. Registration-only, Idle and local Primary
profiles still reject FM Primary control.

The [minimal FM cluster](MinimalFmCluster.md#initial-stateful-fm-control) now
drives this path over actual native-shaped `AddPrimary`/`AddPrimaryReply` frames.
The RA retains original network reply responsibility across registration, Open,
retry and unknown store completion; a local observation is never serialized as
an FM reply. Native initial deactivation info is `(current configuration epoch,
0)`. Matching Ready duplicates reply from the retained FT without recreating
the lifetime or replacing its epoch. Closed/stale traffic retains typed dropped
reporting rather than synthesizing an ACK. Normal FM `DeleteReplica` now
drives committed real RAP Close and returns a native canonical
`DeleteReplicaReply` only after disposal. FM additionally requires the original
Node's Applied-Close/exact-H2-release proof. Normal Delete creates no terminal
report obligation. Original FM singleton AppHostDown now retains native
ReplicaDown stage and sends a canonical dropped ReplicaUp entry, including
lease-loss fencing. A committed eligible ReplicaUpReply clears that reporting
owner and can delete the already closed FT; it never creates original-runtime
disposal proof or permission to recreate. Graceful Close of that original FM
singleton now uses the same native Down-stage reporting after committed RAP
disposal and exact H2 release; independently joined Node disposal proof survives
metadata ACK processing. Normal Drop of the original FM singleton now reports
with native ReplicaDropped stage and requires a dropped-description ACK, with
the same real RAP cleanup/commit/exact-release boundaries. It cannot relabel an
already-closing/closed Down lifetime. Local-only FM reporting remains staged.
The [singleton lifecycle completion](MinimalFmCluster.md#singleton-lifecycle-completion-and-fresh-recreation)
adds Abort/ForceAbort and closed-AddPrimary reporting, native force Delete and
missing/closed tombstone handling. Explicit fresh recreation after verified
normal deletion uses the resident original host but new service/provider
objects, real Open(New), initial deactivation and exact new H2 acquisition.
Terminal loss/metadata completion cannot authorize FM reuse.
Stateful reconfiguration, live replacement/adoption, FMM and recovery remain
gated; local profiles still reject network deletion/recreation.

Real foreground/channel tests exercise exact semantic completion, a lost reply
and original-lifetime retry, public acknowledged write/readback, normal FM
deletion, lost deletion replies and physical cleanup. Held provider and service
disposal each prevent Close completion, deletion replies and usage release.
A separate real-process lease-loss test observes hard fencing and retained
down-stage reporting without claiming graceful destructor receipts. Real-channel
compositions exercise canonical processed-list ACKs, lost-ACK retry and
metadata-only deletion while independently checking sibling service.

## Ownership and usage

Construction validates options/capabilities without filesystem/process side
effects. `start` validates before reserving a unique root, materializes matching
native-shaped deployment files, records fresh host GUID/code and package
sequences/version instance, and launches the exact executable with cleared
environment. Shared mechanics live in `fube-local-host`; Hosting still forbids
unsafe code and has no production dependency on test-host, Runtime, Node or RA.
Native preflight/environment/scenarios remain test-host adapters
([launch](../../crates/libs/fube-hosting/src/local.rs#L200-L372),
[shared execve](../../crates/libs/fube-local-host/src/process.rs#L127-L243),
[materialization](../../crates/libs/fube-local-host/src/deployment.rs#L26-L153)).
Implicit ENOEXEC shell fallback is disabled; explicit trusted shebang
interpreters remain ordinary executable behavior.

**Keep the owner even on error.** `start`, registration observation and
`terminate` borrow it; failures never consume it. This example returns both owner
and observation, including partial launch failure:

```rust,ignore
fn start_local(
    options: fube_hosting::local::Options,
    package: &std::path::Path,
) -> Result<(fube_hosting::local::Activation,
             Result<(), fube_hosting::local::LocalError>),
            fube_hosting::local::LocalError> {
    let mut owner = fube_hosting::local::Activation::new(options)?;
    let observed = owner.start(package, "fabric:/Local", &[])
        .and_then(|()| owner.wait_registration(std::time::Duration::from_secs(5)));
    Ok((owner, observed))
}
```

`ObservationTimeout` is not command cancellation or rollback. The process,
admission and root remain accessible for continued observation or termination.
An actual configured registration deadline/failure revokes authority and retains
cleanup ownership. Do not return an error from your wrapper while inadvertently
dropping the owner. Drop is best effort, not a successful cleanup receipt or
durable recovery protocol
([observation](../../crates/libs/fube-hosting/src/local.rs#L444-L539),
[cleanup](../../crates/libs/fube-hosting/src/local.rs#L610-L712)).

The dedicated IPC listener withholds acceptance/dispatch until actual spawned
PID and complete package context are admitted. Host/runtime/type completion must
match that PID, package sequence, runtime and claimed single session. A second
connection cannot adopt it. These are trusted-loopback claims, **not OS peer
authentication**. Registration never authorizes service Open. Only the
[production local owner's](StatelessRaRap.md) committed RA `RuntimeOpen` permits
the actual RAP request; no direct factory,
Open, Close or Abort calls exist in Hosting
([suspended listener](../../crates/libs/fube-hosting/src/ipc.rs#L730-L735),
[acceptance barrier](../../crates/libs/fube-hosting/src/ipc.rs#L825-L839),
[actual-PID admission](../../crates/libs/fube-hosting/src/local.rs#L348-L372),
[completion](../../crates/libs/fube-hosting/src/local.rs#L444-L521)).

After registration, `acquire_usage` returns H2's complete `UsageIncrement`,
including any exact unresolved owner. Retain the nonclone acquisition and release
it through `release_usage`; dropping it does not decrement. Known terminal
process/session failure rejects new acquisitions without erasing previously
accepted owners; those must still be released. Supply monotonic 100ns observations
to `drive_deactivation` and periodic `scan_unused` explicitly.
There is no background scheduler. Admission starts unused without a timer;
last usage release schedules package idle teardown, and unused scans select the
application first. Current H2 sequence/usage guards, not each service Close reply,
decide idle teardown
([usage/driver](../../crates/libs/fube-hosting/src/local.rs#L540-L609)).

## Cleanup boundaries

`process_status`, `session_status`, `cleanup_status`, `residency`, `root`, `logs`
and `take_outputs` expose separate observations. `terminate` explicitly requests
teardown; `drive_deactivation` executes only admitted H2 final work. Both use the
same retained cleanup path:

1. Revoke lease authority and stop/join the dedicated IPC service.
2. Terminate/drain the owned group, preserving the waitable leader before any
   numeric PGID signal, then reap the direct child and join bounded log readers.
3. Check logical host/runtime retirement; failed logical cleanup remains an
   error, not assumed successful because the process died.
4. Remove exact declaration sources and release the exact admission.
5. Complete only current zero-usage H2 final work using exact cleaned premises.
   Package-first completion separately schedules application grace;
   application-first completion requires the whole owned package cascade.
6. Release the exclusive run directory only after those boundaries are known.

Explicit termination can kill/reap a process with live H2 usage, but returns
`Busy` and retains acquisition accounting and directory until the original
acquisition is released and cleanup retried. Directory failure retains the path.
Physical failure leaves H2 finals/entries intact. `finish_local_deactivation` is
an explicit trusted owner's completion premise, not H2 independently proving OS
cleanup. Failed/foreign/stale/duplicate completion cannot erase a current owner
([cleanup implementation](../../crates/libs/fube-hosting/src/local.rs#L610-L712),
[H2 completion](../../crates/libs/fube-hosting/src/residency.rs#L1357-L1599),
[process reservation/drain/reap](../../crates/libs/fube-local-host/src/process.rs#L302-L431)).

`take_outputs` transfers bounded local registration/status/obligation/operation
records. Transfer is not downstream acknowledgment; bare Activation has no live
RA/FM/HM consumer. The separate local Node owns its required RA/H2 consumers,
not FM/HM delivery. Required health/application reporting, FM-status completion
or deployed lifecycle reject at construction. Process termination is not
runtime/host unregister traffic, nor does an empty output lane mean serving
readiness. No native recovery or RA retry/incarnation policy is introduced.

## Budgets and limits

| Boundary | Bound |
|---|---|
| Registration observation / configured registration | Positive, at most 30s each; observer timeout does not retract launch |
| Startup dispatch barrier | 5s after listener creation |
| Runtime local lease | 2–30s, default 30s; Runtime polls every 1s |
| Physical process cleanup | Positive, at most 10s per attempt; IPC stop/join is a separate step |
| Launch argv/environment | At most 128 arguments plus argv0, 64 explicit environment values, 128KiB total |
| Logs | 4096 retained records / 1MiB; 16KiB line chunks, eviction counter; stopped readers drain at most another 1MiB each |
| XML / code | 1MiB per manifest; 4096 tree entries / depth64 / 512MiB |
| IPC | One admission/session, 5MiB logical scratch, 64KiB frames/replies, 256KiB decode/projection; 16 operation results |
| H2/core outputs | Finite existing default count/byte budgets; explicit capacity errors, no silent lost work |

These are logical payload/operation budgets, not RSS or real-time scheduling
guarantees. Mutations serialize through `&mut Activation`; there is no unbounded
activation command queue. Caller-owned output/acquisition storage needs its own
bounds. See [options](../../crates/libs/fube-hosting/src/local.rs#L51-L166),
[supervisor](../../crates/libs/fube-local-host/src/process.rs#L18-L206) and
[H2 limits](../../crates/libs/fube-hosting/src/residency.rs#L75-L119).

Group cleanup does not guarantee escaped descendants, helper-zombie adoption,
privilege-changing applications or abrupt owner/machine-death recovery.
Parent-death SIGKILL protects the direct child only. Directory cleanup assumes
trusted callers do not replace/move the owned root concurrently.

## Verification and qualification boundary

From the repository root:

```sh
env -u LD_LIBRARY_PATH -u FabricConfigFileName \
  cargo test --locked -p hosting-local-app --test activation -- --test-threads=1
cargo test --locked -p fube-local-host -p fube-test-host -p fube-hosting
cargo test --locked -p fube-node
cargo test --locked -p fube-ra --test hosting_events
cargo test --locked -p fube-runtime --lib
```

The [real fixture tests](../../crates/samples/hosting-local-app/tests/activation.rs#L84-L387)
run actual owned package/process/IPC registration, independently inspect native
library absence and verify reap/root absence. They cover fresh identity,
observation timeout, registration failure, launch error, crash, live lease
renewal, H2 package/application teardown, Busy ownership and directory retry.
[H2 completion tests](../../crates/libs/fube-hosting/tests/residency_completion.rs#L1-L254)
and [physical-failure tests](../../crates/libs/fube-hosting/src/local.rs#L720-L818)
cover retained finals and acquisition guards. Production capability gates stay
closed. No successful Rust service callback execution is claimed by this
registration-only fixture.

Run the seven [separate native regressions](../Development.md#standalone-native-runtime)
from fresh clean-source binaries after shared-mechanics changes. Bootstrap,
Close, Abort, manifest Close/Abort, leases and registration have distinct
unregister/forced-cleanup evidence; none substitutes for this native-free
package owner, production RA/RAP or deployed service readiness.
