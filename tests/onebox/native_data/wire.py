"""V1 stale-frame qualification and independent delivery evidence."""
from __future__ import annotations

import hashlib
import json
import os
import re
import secrets
import struct
import subprocess
import sys
import time
from typing import TYPE_CHECKING
from urllib.parse import urlsplit
import uuid

from tests import ROOT
from tests.onebox.native_data import copy as copy_scenario
from tests.onebox.native_data.client import (
    MissingEvidence, assert_data, identity, native_snapshot, native_uuid, stable_data,
)
from tests.onebox.shared import observer
from tests.onebox.shared.commands import require, strict_json

if TYPE_CHECKING:
    from tests.onebox.native_data.workload import Qualification


def wire_endpoint(value: str) -> dict:
    require(type(value) is str and len(value) <= 4096, "bounded native-selected wire endpoint")
    match = re.fullmatch(r"([^/\s]+)/([a-fA-F0-9-]{36})-([0-9]+);([a-fA-F0-9-]{36})(;[^/;\s]*)?", value)
    require(match is not None, "native-selected wire endpoint actor schema")
    address, partition, replica, engine, suffix = match.groups()
    parsed = urlsplit("//" + address)
    require(parsed.hostname and parsed.port and not parsed.username and not parsed.password,
            "native-selected TCP listener required")
    return {"address": address, "host": parsed.hostname, "partition": native_uuid(partition),
            "replica": int(replica), "engine": native_uuid(engine), "suffix": suffix}


WIRE_CAPTURE_SECONDS = 20
WIRE_CAPTURE_PACKETS = 1024
WIRE_CAPTURE_BYTES = 512 * 1024
WIRE_CAPTURE_OUTPUT = 2 * 1024 * 1024

# Read-only, test-only observer in the original container/network namespace.
# PACKET_HOST on lo observes the destination ingress clone, not PACKET_OUTGOING.
# No expected probe bytes enter this helper; they are compared independently.
WIRE_CAPTURE = r"""
import ipaddress,json,os,select,signal,socket,struct,sys,time
def require(value, message):
    if not value: raise RuntimeError(message)
deadline=float(sys.argv[2]); token=sys.argv[3]
signal.signal(signal.SIGALRM,lambda *_: sys.exit("wire observer absolute deadline"))
signal.alarm(max(1,min(20,int(deadline-time.time()+1))))
with open("/proc/self/stat") as status: start=status.read().rsplit(") ",1)[1].split()[19]
with open("/proc/self/status") as status:
    cap_eff=next(line.split()[1] for line in status if line.startswith("CapEff:"))
proof={"pid":os.getpid(),"start_time":start,"token":token}
credentials={"euid":os.geteuid(),"egid":os.getegid(),
             "cap_eff":cap_eff}
sock=None
try:
    allowed=json.loads(sys.argv[1])
    require(type(allowed) is list and 1<=len(allowed)<=64,"wire observer endpoint bound")
    pairs=[]
    for pair in allowed:
        require(type(pair) is list and len(pair)==2,"wire observer endpoint pair")
        endpoints=[]
        for endpoint in pair:
            host,port=endpoint.rsplit(":",1)
            host=str(ipaddress.IPv4Address(host))
            require(port.isdigit() and 0<int(port)<65536,"wire observer numeric IPv4 endpoint required")
            endpoints.append((host,int(port)))
        pairs.append(endpoints)
    sock=socket.socket(socket.AF_PACKET,socket.SOCK_DGRAM,socket.htons(0x0800))
    sock.bind(("lo",0)); sock.setblocking(False)
    # Reset packet statistics before readiness; loss is never a successful trace.
    sock.getsockopt(263,6,12)
    ready={**proof,"classification":"destination_kernel_ingress","interface":"lo",
           "netns_inode":os.stat("/proc/self/ns/net").st_ino,"credentials":credentials,"allowed":allowed}
    print(json.dumps(ready),flush=True)
    packets=[]; total=0; seen=0; wire_bytes=0
    while True:
        remaining=deadline-time.time()
        require(remaining>0,"wire observer deadline")
        readable,_,_=select.select([sock,sys.stdin],[],[],remaining)
        # Drain the ready socket before honouring finish on stdin.
        if sock in readable:
            for _ in range(32769):
                try: packet,address=sock.recvfrom(65536)
                except BlockingIOError: break
                seen+=1; wire_bytes+=len(packet)
                require(seen<=32768 and wire_bytes<=16777216,"wire observer packet/wire byte bound")
                if address[2]!=0: continue
                if len(packet)<40 or packet[0]>>4!=4 or packet[9]!=6: continue
                ihl=(packet[0]&15)*4; size=struct.unpack_from("!H",packet,2)[0]
                require(20<=ihl<=60 and ihl+20<=size<=len(packet),"wire observer truncated IPv4/TCP")
                require(struct.unpack_from("!H",packet,6)[0]&0x3fff==0,"wire observer fragmented IPv4")
                src=socket.inet_ntoa(packet[12:16]); dst=socket.inet_ntoa(packet[16:20])
                sport,dport,sequence=struct.unpack_from("!HHI",packet,ihl)
                tcp=(packet[ihl+12]>>4)*4
                require(tcp>=20 and ihl+tcp<=size,"wire observer truncated TCP header")
                if not any(src==a[0] and dst==b[0] and (sport==a[1] or dport==b[1]) for a,b in pairs):
                    continue
                payload=packet[ihl+tcp:size]
                if not payload: continue
                total+=len(payload)
                require(len(packets)<1024 and total<=524288,"wire observer captured payload bound")
                packets.append({"local":src+":"+str(sport),"remote":dst+":"+str(dport),
                                "sequence":sequence,"payload_hex":payload.hex()})
            else: raise RuntimeError("wire observer drain bound")
        if sys.stdin in readable:
            require(os.read(sys.stdin.fileno(),16)==b"finish\n","wire observer finish protocol")
            break
    stats=sock.getsockopt(263,6,12)
    received,dropped=struct.unpack_from("II",stats)
    require(dropped==0,"wire observer kernel packet loss")
    print(json.dumps({"helper":proof,"classification":"destination_kernel_ingress","interface":"lo",
                      "netns_inode":ready["netns_inode"],"allowed":allowed,
                      "packets":packets,"payload_bytes":total,"seen_packets":seen,
                      "wire_bytes":wire_bytes,"kernel_drops":dropped}),flush=True)
except Exception as error:
    print(json.dumps({"helper":proof,"error":str(error),"credentials":credentials}),flush=True)
    sys.exit(1)
finally:
    if sock is not None: sock.close()
"""


STOP_CAPTURE_HELPER = r"""
import json,os,select,signal,sys
proof=json.loads(sys.argv[1])
try: fd=os.pidfd_open(proof["pid"])
except ProcessLookupError: sys.exit(0)
try:
    try:
        with open("/proc/"+str(proof["pid"])+"/stat") as status:
            start=status.read().rsplit(") ",1)[1].split()[19]
        with open("/proc/"+str(proof["pid"])+"/cmdline","rb") as command_file:
            command=command_file.read().split(b"\0")
    except FileNotFoundError: sys.exit(0)
    if start!=proof["start_time"] or (command!=[b""] and command[-2].decode()!=proof["token"]):
        raise RuntimeError("capture helper incarnation changed; refuse signal")
    if command!=[b""]: signal.pidfd_send_signal(fd,signal.SIGTERM)
    ready=select.poll(); ready.register(fd,select.POLLIN)
    if not ready.poll(10000): raise RuntimeError("original capture helper exit unconfirmed")
except ProcessLookupError: pass
finally: os.close(fd)
"""


class WireCapture:
    def __init__(self, allocation, allowed: list, evidence: dict):
        self.allocation, self.allowed, self.evidence = allocation, allowed, evidence
        self.container_id = allocation.verify()
        self.token = secrets.token_hex(32)
        self.helper = None
        self.process = None

    def __enter__(self):
        self.deadline = time.monotonic() + WIRE_CAPTURE_SECONDS
        self.process = subprocess.Popen(
            ["docker", "exec", "-i", self.container_id, "python3", "-c", WIRE_CAPTURE,
             json.dumps(self.allowed), str(time.time() + WIRE_CAPTURE_SECONDS), self.token],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, cwd=ROOT, bufsize=0)
        try:
            import select
            line = b""
            while not line.endswith(b"\n"):
                left = self.deadline - time.monotonic()
                if left <= 0 or not select.select([self.process.stdout], [], [], left)[0]:
                    raise MissingEvidence("destination wire observer readiness deadline")
                part = os.read(self.process.stdout.fileno(), 8193 - len(line))
                if not part:
                    raise MissingEvidence("destination wire observer exited before readiness: " + line.decode(errors="replace"))
                line += part
                require(len(line) <= 8192, "wire observer readiness byte bound")
            ready = strict_json(line.decode())
            proof = ready.get("helper", ready)
            require(type(proof.get("pid")) is int and proof["pid"] > 1
                    and type(proof.get("start_time")) is str and proof["start_time"].isdigit()
                    and proof.get("token") == self.token, "wire observer original helper identity")
            self.helper = {key: proof[key] for key in ("pid", "start_time", "token")}
            self.evidence["observer_ready"] = ready
            if "error" in ready:
                raise MissingEvidence("destination wire observer unavailable using existing credentials: " + ready["error"])
            require(ready.get("classification") == "destination_kernel_ingress" and ready.get("interface") == "lo"
                    and type(ready.get("netns_inode")) is int and ready["netns_inode"] > 0
                    and ready.get("allowed") == self.allowed, "wire observer readiness scope changed")
            require(self.allocation.verify() == self.container_id, "original wire observer allocation changed")
            return self
        except BaseException:
            self.__exit__(*sys.exc_info())
            raise

    def finish(self) -> dict:
        require(self.allocation.verify() == self.container_id, "original wire observer allocation changed")
        # communicate is bounded by the helper's finite output/absolute alarm;
        # it also joins the docker client before returning evidence.
        stdout, stderr = self.process.communicate(
            b"finish\n", timeout=max(.001, self.deadline - time.monotonic()) + 2)
        require(len(stdout) <= WIRE_CAPTURE_OUTPUT and len(stderr) <= 8192, "wire observer output bound")
        if not stdout:
            raise MissingEvidence("destination wire observer produced no receipt: " + stderr.decode(errors="replace"))
        result = strict_json(stdout.decode())
        self.evidence["observer_receipt"] = result
        if self.process.returncode != 0:
            raise MissingEvidence(f"destination wire observer failed: {result}; {stderr.decode(errors='replace')}")
        require(result.get("helper") == self.helper and result.get("allowed") == self.allowed
                and result.get("netns_inode") == self.evidence["observer_ready"]["netns_inode"],
                "wire observer process/namespace/scope changed")
        return result

    def __exit__(self, exc_type, error, traceback):
        if self.process is None:
            return
        try:
            if self.helper is not None:
                require(self.allocation.verify() == self.container_id, "original wire observer allocation changed; refuse signal")
                self.allocation.execute("python3", "-c", STOP_CAPTURE_HELPER, json.dumps(self.helper), timeout=12)
                self.evidence["observer_cleanup"] = "original helper pidfd exit confirmed"
            else:
                self.evidence["observer_cleanup"] = (
                    "no original helper receipt; no PID/name adoption or signal; finite absolute alarm remains")
        except BaseException as cleanup_error:
            self.evidence["observer_cleanup_error"] = str(cleanup_error)
            if error is None:
                raise
            error.add_note("wire observer cleanup unconfirmed; absolute alarm remains: " + str(cleanup_error))
        finally:
            if self.process.poll() is None:
                self.process.kill()
            self.process.communicate(timeout=3)


def wire_capture_scope(source: dict) -> list:
    own = wire_endpoint(source["rpc"]["replication_address"])["address"]
    peers = ([peer["address"] for peer in source["rpc"]["engine"].get("peers", [])
              if peer["configured"] and not peer["building"] and not peer["cleanup_required"]]
             if source["role"] == "Primary" else [source["rpc"].get("observed_primary")])
    require(1 <= len(peers) <= 64, "wire observer requires bounded existing native-selected peers")
    return [[own, wire_endpoint(peer)["address"]] for peer in peers]


def wire_delivery(reply: dict, own: dict, selected: dict, observation: dict | None) -> dict:
    delivery = reply.get("delivery")
    if not isinstance(delivery, dict) or reply.get("admission_only") is not False:
        raise MissingEvidence("exact invalid frame local socket acceptance missing (admission is insufficient)")
    require(delivery.get("classification") == "complete_local_socket_acceptance"
            and type(delivery.get("session")) is int and delivery["session"] > 0
            and delivery.get("remote_listener") == selected["address"], "wire completion session/listener mismatch")
    frame_hex = delivery.get("frame_hex")
    require(type(frame_hex) is str and re.fullmatch(r"(?:[a-f0-9]{2}){12,16384}", frame_hex) is not None,
            "wire completion exact bounded frame bytes required")
    frame = bytes.fromhex(frame_hex)
    require(type(delivery.get("frame_bytes")) is int and delivery["frame_bytes"] == len(frame)
            and struct.unpack_from("<I", frame)[0] == len(frame), "wire completion frame length mismatch")
    message_id = delivery.get("message_id")
    require(isinstance(message_id, dict) and native_uuid(message_id.get("guid")) != str(uuid.UUID(int=0))
            and message_id.get("index") == 1
            and frame.count(uuid.UUID(message_id["guid"]).bytes_le) == 1,
            "wire completion unique encoded message identity missing")
    local, remote = (urlsplit("//" + delivery.get(key, "")) for key in ("local", "remote"))
    own_socket, peer_socket = urlsplit("//" + own["address"]), urlsplit("//" + selected["address"])
    require(local.hostname == own_socket.hostname and remote.hostname == peer_socket.hostname
            and local.port and remote.port
            and (local.port == own_socket.port or remote.port == peer_socket.port),
            "wire completion actual socket tuple is not the selected session")
    if not isinstance(observation, dict):
        raise MissingEvidence("independent destination-wire evidence missing")
    require(observation.get("classification") == "destination_kernel_ingress"
            and observation.get("interface") == "lo"
            and type(observation.get("kernel_drops")) is int and observation["kernel_drops"] == 0
            and [own["address"], selected["address"]] in observation.get("allowed", [])
            and type(observation.get("seen_packets")) is int and 0 <= observation["seen_packets"] <= 32768
            and type(observation.get("wire_bytes")) is int and 0 <= observation["wire_bytes"] <= 16777216,
            "wire evidence is not loss-free destination ingress")
    packets = observation.get("packets")
    require(type(packets) is list and len(packets) <= WIRE_CAPTURE_PACKETS,
            "wire evidence packet bound")
    payload_bytes = 0
    chunks = []
    anchor = None
    for packet in packets:
        require(type(packet) is dict and type(packet.get("payload_hex")) is str
                and len(packet["payload_hex"]) <= 131072
                and re.fullmatch(r"(?:[a-f0-9]{2})+", packet["payload_hex"]) is not None
                and type(packet.get("sequence")) is int and 0 <= packet["sequence"] < 2**32,
                "wire evidence malformed TCP payload")
        payload = bytes.fromhex(packet["payload_hex"])
        payload_bytes += len(payload)
        require(payload_bytes <= WIRE_CAPTURE_BYTES, "wire evidence payload byte bound")
        if (packet.get("local"), packet.get("remote")) != (delivery["local"], delivery["remote"]):
            continue
        if anchor is None:
            anchor = packet["sequence"]
        offset = ((packet["sequence"] - anchor + 2**31) % 2**32) - 2**31
        require(abs(offset) <= WIRE_CAPTURE_BYTES, "wire evidence TCP sequence window bound")
        chunks.append((offset, payload))
    require(observation.get("payload_bytes") == payload_bytes, "wire evidence payload accounting mismatch")
    streams = []
    for offset, payload in sorted(chunks):
        if not streams or offset > streams[-1][0] + len(streams[-1][1]):
            streams.append((offset, bytearray(payload)))
            continue
        start, stream = streams[-1]
        overlap = min(len(payload), start + len(stream) - offset)
        require(stream[offset-start:offset-start+overlap] == payload[:overlap],
                "wire evidence conflicting TCP retransmission")
        stream.extend(payload[overlap:])
    matches = [(offset + stream.find(frame), stream) for offset, stream in streams if frame in stream]
    if len(matches) != 1 or matches[0][1].count(frame) != 1:
        raise MissingEvidence("exact invalid frame absent/ambiguous at destination for the completed socket tuple")
    offset, _ = matches[0]
    return {"classification": "destination_kernel_ingress_not_native_parse_or_rejection",
            "frame_sha256": hashlib.sha256(frame).hexdigest(), "frame_bytes": len(frame),
            "message_id": message_id, "session": delivery["session"],
            "local": delivery["local"], "remote": delivery["remote"],
            "first_tcp_sequence": (anchor + offset) % 2**32,
            "socket_completion": delivery["classification"]}


def wire_receipt(before: dict, source: dict, kind: str, reply: dict,
                 observation: dict | None = None) -> dict:
    require(reply.get("qualification_only") is True
            and reply.get("kind") == kind, "required real wire probe unavailable")
    own = wire_endpoint(source["rpc"]["replication_address"])
    sender = wire_endpoint(reply.get("from"))
    selected = wire_endpoint(reply.get("native_selected_peer"))
    target = wire_endpoint(reply.get("target"))
    require(own["partition"] == before["partition"] and own["replica"] == source["replica"]
            and own["engine"] == source["rpc"]["engine_incarnation"],
            "Rust sender endpoint does not match the independently deployed native identity")
    require({k: v for k, v in own.items() if k != "engine"}
            == {k: v for k, v in sender.items() if k != "engine"}
            and (sender["engine"] != own["engine"] if kind == "wrong_sender"
                 else sender["engine"] == own["engine"]), "wire probe changed the wrong sender identity fields")
    peers = source["rpc"]["engine"].get("peers") or []
    if source["role"] == "Primary":
        require(any(peer["address"] == reply["native_selected_peer"] and peer["configured"]
                    and not peer["building"] and not peer["cleanup_required"] for peer in peers),
                "wire destination was not an actual completed native-configured peer")
    else:
        require(source["rpc"].get("observed_primary") == reply["native_selected_peer"]
                and source["rpc"]["engine"]["copy_done"], "secondary probe lacks its actual completed primary session")
    candidates = [replica for replica in before["replicas"]
                  if replica["replica"] == selected["replica"] and selected["partition"] == before["partition"]]
    require(len(candidates) == 1 and candidates[0]["replica"] != source["replica"],
            "native-selected wire peer is not in the queried partition")
    destination = candidates[0]
    require(destination["role"] == ("ActiveSecondary" if source["role"] == "Primary" else "Primary"),
            "native-selected peer role mismatch")
    if destination["rpc"]["engine_kind"] == "rust":
        published = wire_endpoint(destination["rpc"]["replication_address"])
        # REFrom has actor/address only; its learned primary cannot include
        # the public-only transport suffix. Do not equate that with identity.
        require({key: value for key, value in published.items() if key != "suffix"}
                == {key: value for key, value in selected.items() if key != "suffix"},
                "Rust destination differs from the native-selected endpoint")
    else:
        # Native EndOpen's GUID/ephemeral port are RA-owned, not the oracle's
        # fixture incarnation or its configured port-zero bind request.
        bind = urlsplit("//" + destination["rpc"]["replication_bind_address"])
        require(bind.hostname == selected["host"], "native-selected peer listener host differs from native telemetry")
    require({k: v for k, v in target.items() if k != "engine"}
            == {k: v for k, v in selected.items() if k != "engine"}
            and (target["engine"] != selected["engine"] if kind == "wrong_target"
                 else target["engine"] == selected["engine"]), "wire probe changed the wrong destination fields")
    epoch = source["rpc"]["native_epoch"]
    projected = {"data_loss_number": epoch["data_loss_number"],
                 "configuration_number": epoch["configuration_number"] & ~0xFFFFFFFF}
    require(reply.get("native_epoch") == projected and type(reply.get("sequence")) is int
            and reply["sequence"] == source["rpc"]["engine"]["progress"]["assigned"] + 1
            and reply["sequence"] > 0, "wire probe native epoch/nonassigned nonzero candidate mismatch")
    sent = reply.get("sent_epoch")
    require(type(sent) is dict and set(sent) == {"data_loss_number", "configuration_number"}
            and all(type(value) is int and value >= 0 for value in sent.values())
            and ((sent["data_loss_number"], sent["configuration_number"])
                 < (projected["data_loss_number"], projected["configuration_number"])
                 if kind == "stale_epoch" else sent == projected), "wire probe did not exercise the requested epoch")
    delivery = wire_delivery(reply, own, selected, observation)
    return {"source_identity": identity(source), "destination_identity": identity(destination),
            "source_kind": source["rpc"]["engine_kind"], "destination_kind": destination["rpc"]["engine_kind"],
            "native_selected_peer": reply["native_selected_peer"],
            "wire_delivery": delivery,
            "address_evidence": "Rust native-configured session actor matches native partition/replica; "
                                "native listener host matches oracle bind telemetry (RA-owned GUID/port not invented)"}


def run(qualification: Qualification, evidence: dict) -> None:
    evidence.update(coverage=[], admission_is_not_rejection_evidence=True,
                    limitation="No native-primary packet spoofing. Rust probes use only existing native-selected sessions. "
                               "Complete local socket acceptance plus independent destination kernel ingress are required; "
                               "neither proves native parsing or rejection.")
    for primary_kind in (("rust", "native-classic-v1") if qualification.mixed else ("rust",)):
        group = {"primary_kind": primary_kind, "receipts": [], "positive_copy": {}}
        evidence["coverage"].append(group)
        current = qualification.converge(group)
        if current["primary"]["rpc"]["engine_kind"] != primary_kind:
            group["native_move"] = {}
            qualification.move(group["native_move"], primary_kind)
        # A demoted continuing secondary learns the new primary session
        # from real traffic, not merely from a role callback.
        group["session_establishing_write"] = qualification.writes(1, "wire-session")
        roles = ("Primary",) if primary_kind == "rust" and qualification.mixed else ("ActiveSecondary",)
        if not qualification.mixed:
            roles = ("Primary", "ActiveSecondary")
        for role in roles:
            kinds = ("stale_epoch", "wrong_sender", "wrong_target") if role == "Primary" else (
                "wrong_sender", "stale_copy_ack", "wrong_target")
            for kind in kinds:
                case = {"kind": kind, "rust_role": role, "samples": []}
                group["receipts"].append(case)
                baseline = qualification.converge(case)
                # Let already-completed ACK/queue housekeeping settle before
                # measuring a negative packet with no concurrent writer.
                def settled(value):
                    nonlocal baseline
                    try:
                        stable_data(baseline, value)
                    except RuntimeError:
                        baseline = value
                        return False
                    return True
                before = qualification.wait(accept=settled, capture=case)
                source = next((replica for replica in before["replicas"]
                               if replica["role"] == role and replica["rpc"]["engine_kind"] == "rust"), None)
                require(source is not None, "required Rust wire-probe source is not natively placed in this direction")
                case["before"] = before
                with WireCapture(qualification.allocation, wire_capture_scope(source), case) as capture:
                    status, reply = observer.request(source["address"], "test", {"wire_probe": kind},
                                            timeout=WIRE_CAPTURE_SECONDS - 4)
                    case["receipt"] = {"http_status": status, "reply": reply}
                    require(status == 200, f"required actual wire probe API failed: {kind}, HTTP {status}: {reply}")
                    observation = capture.finish()
                    case["peer_correlation"] = wire_receipt(before, source, kind, reply, observation)
                if qualification.mixed:
                    require(case["peer_correlation"]["destination_kind"] == "native-classic-v1",
                            "mixed negative probe did not actually target the native engine")
                for _ in range(3):
                    time.sleep(.2)
                    after = assert_data(native_snapshot(qualification.bundle, qualification.service), qualification.service, qualification.mixed)
                    case["samples"].append(after)
                    stable_data(before, after)
                    qualification.ledger.compare(after)
                case["negative_observation"] = "Native identities/roles/full epochs and actual provider ledger/state/engine progress unchanged."
                case["positive_write"] = qualification.writes(1, "after-wire-" + kind)
                require(case["positive_write"]["sequences"] == [before["primary"]["rpc"]["state"]["last"] + 1],
                        "negative packet consumed a real assignment or blocked the next matching write")
                qualification.converge(case)
        target_kind = "native-classic-v1" if primary_kind == "rust" and qualification.mixed else "rust"
        copy_scenario.run(qualification, group["positive_copy"], target_kind=target_kind)
