# fube

Linux-only experimental native-wire Service Fabric client, transport, application runtime,
and standalone test host in Rust.

| Component | Purpose |
| --- | --- |
| [`fube-client`](crates/libs/fube-client) | Native clear-TCP FabricClient queries, naming, health, resolution, notifications, and ImageStore upload; no native SF library dependency. |
| [`fube-cli`](crates/tools/fube-cli) | Thin native application-package upload CLI with explicit unsecured-development opt-in. |
| [`fubst`](crates/libs/fubst) | Transport-independent bounded Fabric serialization, encoding/decoding, and Serde adapters. |
| [`furpc`](crates/libs/furpc) | Shared native Fabric TCP transport, immutable messages, Tower ingress and runner-owned RPC correlation. |
| [`fube-test-host`](crates/libs/fube-test-host) | Node-side stateless test-host subset, including manifest-based SharedProcess activation. |
| [`fube-runtime`](crates/libs/fube-runtime) | Owned async stateless/stateful application runtime; real SF placement/reconfiguration without native SF libraries in the application. Linux x86-64 only. |
| [`fube-data`](crates/libs/fube-data) | Owned volatile classic V1 replication, explicit acknowledgments, copy streams and native Fabric TCP peers. |
| [`fube-log`](crates/libs/fube-log) | [KTL logs](docs/runtime/FubeLog.md): sparse RVD containers, verified physical records, logical truncation, ring reuse and exclusive write resumption at the last flush marker. |
| [`fube-txn`](crates/libs/fube-txn) | [V2 transactional replicator](docs/runtime/FubeTxn.md) over the public classic replicator, with volatile replicas, [KTL restart](docs/runtime/FubeTxn.md#local-ktl-primary), [persisted secondary Build and rejoin](docs/runtime/FubeTxn.md#durable-secondary-build), [full](docs/runtime/FubeTxn.md#full-replica-backup) and [incremental](docs/runtime/FubeTxn.md#incremental-replica-backup) backups, and [in-place restore](docs/runtime/FubeTxn.md#in-place-replica-restore). |
| [`fube-store`](crates/libs/fube-store) | [TStore](docs/runtime/FubeStore.md) over V2, with [persistent checkpoints and lazy recovery](docs/runtime/FubeStore.md#persisted-provider-callbacks) and [standalone checkpoint files](docs/runtime/FubeStore.md#standalone-checkpoint-files). |
| [`fube-rc`](crates/libs/fube-rc) | [Reliable State Manager](docs/runtime/FubeStore.md#reliable-state-manager), [Dictionary](docs/runtime/FubeStore.md#reliable-dictionary), [Queue](docs/runtime/FubeStore.md#reliable-queue) and [Concurrent Queue](docs/runtime/FubeStore.md#reliable-concurrent-queue) with V2 transactions and [replica backup and restore](docs/runtime/FubeStore.md#reliable-state-backup-and-restore). |
| [`fube-ra-store`](crates/libs/fube-ra-store) | Bounded typed-record RA store seam with memory and bundled SQLite; no RA runtime/recovery integration. |
| [`fube-ra`](crates/libs/fube-ra) | Native reliability codecs and bounded entity/node coordination, composed with owned local Hosting/RAP; not native FM/Federation parity or restart recovery. |
| [`rust-runtime-app`](crates/samples/rust-runtime-app) | Listener-backed pure-Rust ExeHost fixture deployed by real SF nodes. |
| [`rust-txn-app`](crates/samples/rust-txn-app) | [Three-replica transactional onebox workload](docs/runtime/FubeTxn.md#onebox-workload) using the public V2 SDK. |
| [`stateless-test-app`](crates/samples/stateless-test-app) | Acceptance fixture using the **real native FabricRuntime** through published `mssf` bindings. |
| [`native-replicator-oracle`](crates/samples/native-replicator-oracle) | Isolated test-only native classic V1 reference peer; not a production dependency. |

The node-side `fube-test-host` is not an application runtime or a full SF node.
`fube-runtime` is a separate application-side component. The supported profile is
Linux x86-64, SF 11.8.121.4, trusted clear IPC, without TLS. The
[stateful RAP and stateless deployment](docs/runtime/RustStatefulRuntime.md#rap-refactor-2026-12-25)
passed on native nodes. [V1 replication](docs/runtime/FubeData.md#executed-qualification)
has separate source-bound evidence. See the
[application runtime profile](docs/runtime/RustStatelessRuntime.md) and
[standalone host profile](docs/runtime/ManifestTestHost.md).

See the [replication, storage and Reliable Collections roadmap](docs/runtime/Roadmap.md)
for completed milestones, priorities and acceptance checks.

## Build and test

Install the pinned Rust toolchain and Python 3.11+. `just` is optional. No
Protocol Buffers compiler or sibling checkout is needed.
Non-Linux Rust builds and Python tooling entrypoints are rejected. Native
qualification additionally requires Linux x86-64.

```sh
cargo build --locked --workspace
cargo test --locked -p fubst -p furpc -p fube-client -p fube-test-host
python3 -m tests.run --suite offline
```

[Development and test tiers](docs/Development.md) describe native-free tests,
standalone native-runtime acceptance, and live onebox qualification. CI runs
native-free tests on Linux, a separate Linux standalone-native job,
and two independent compiler-free Linux onebox workers with a strict
[complete-coverage aggregate](docs/Development.md#parallel-onebox-ci).

## Simple Linux onebox

Use a local Linux x86-64 Docker daemon with Compose v2+, Python, and iproute2:

```sh
just onebox-build
just onebox create dev
just onebox status dev
just onebox down dev
just onebox up dev
just onebox destroy dev --confirm dev
```

Without `just`, build with
`docker build -t sf-apps-onebox:11.8.121.4 -f docker/onebox/Dockerfile docker`
and run `python3 scripts/onebox_ctl.py ...`.

This is one privileged Ubuntu container with five local SF nodes, retained data,
and **unsecured loopback-only** gateways at `127.0.0.1:19000` (native TCP) and
`http://127.0.0.1:19080` (HTTP/Explorer). No app is implicitly deployed.
See [onebox prerequisites, lifecycle, and recovery](docs/UbuntuOnebox.md).

Upload a local package to native `fabric:ImageStore` on your own disposable
onebox:

```sh
cargo build --locked -p fube-cli
target/debug/fube --endpoint 127.0.0.1:19000 --unsecured application upload --path ./MyApp --timeout 300
```

Copy replaces the entire destination named `MyApp`; it does not provision or
create an application. [API, cancellation and evidence limits](docs/transport/RustFabricClient.md#native-imagestore-application-package-copy)
describe the native v1.2-only profile. Native SDK/Rust replacement, provisioning,
live application contact and deployed Data hashes qualified on SF 11.8.121.4;
repeated native SDK copy reliability is not claimed.

## Documentation

- [Rust FabricClient API and native qualification](docs/transport/RustFabricClient.md)
- [Native transport/TCP/TLS specification](docs/transport/Transport.md)
- [furpc transport architecture and contracts](docs/transport/design/Furpc/README.md)
- [furpc consumer composition and implementation locations](docs/transport/design/Furpc/Implementation.md)
- [Typed native client implementation](crates/libs/fube-client/src/furpc_client.rs)
- [FabricClient behavior](docs/transport/FabricClient.md) and [message formats](docs/transport/FabricClientMessageFormat.md)
- [Native FabricRuntime](docs/runtime/FabricRuntime.md) and [node-side host responsibilities](docs/runtime/FabricRuntimeHost.md)
- [Standalone test host](docs/runtime/RustTestHost.md) and [manifest execution](docs/runtime/ManifestTestHost.md)
- [Rust stateless application runtime: API, limits and native evidence](docs/runtime/RustStatelessRuntime.md)
- [Rust volatile empty-state stateful runtime: control-plane semantics and native evidence](docs/runtime/RustStatefulRuntime.md)
- [Fube Data: volatile classic V1 replication, provider contract and executed native profile](docs/runtime/FubeData.md)
- [Broader pure-Rust runtime design and capability tiers](docs/runtime/RustFabricRuntime.md)
- [Current SF/mssf API alignment: per-method shape, values, completion and limits](docs/runtime/SfApiAlignment.md)
- [Basic pure-Rust cluster design: FM, RA/Hosting, authority and qualification milestones](docs/cluster/PureRustCluster.md)
- [Standalone external-FM Node runner: configuration, native control and lifecycle limits](crates/tools/fube-node-runner/README.md)
- [Standalone external-FM Nodes: feature, configuration and usage](docs/cluster/ExternalFmContainerNode.md)
- [Fube RA dispatch design: native contract and configured transport profile](docs/cluster/ExternalRaDispatch.md)
- [Minimal native-free FM launcher: two owned nodes, explicit stateless placement and cleanup limits](docs/cluster/MinimalFmCluster.md)
- [Rust node-side Hosting: implemented H1 registration model, native map and remaining integration gates](docs/cluster/RustHosting.md)
- [Hosting factory registration and owned local node/RA events: APIs, gates and native evidence](docs/cluster/HostingRegistrationEvents.md)
- [Owned local Hosting activation: minimal native-free package, residency and cleanup limits](docs/cluster/HostingLocalActivation.md)
- [RA store P1: API, SQLite profile, cancellation and operational limits](docs/cluster/RaStore.md)
- [RA protocol foundation: catalog, native codec evidence and minimal P2 execution](docs/cluster/RaProtocolFoundation.md)
- [Native-derived RA stateless removal: close/report stages, tests and limits](docs/cluster/RaStatelessRemoval.md)
- [Native-derived RA stateless opening: retries, ownership and node notifications](docs/cluster/RaStatelessOpening.md)
- [Native-derived RA stateless replacement: Drop, FM resend and direct description helpers](docs/cluster/RaStatelessReplacement.md)
- [Migration provenance and repository boundaries](docs/Migration.md)

## License

MIT. The existing [fube license](LICENSE) is retained alongside the
[original imported-code notice](LICENSE.service-fabric-apps-rs).
