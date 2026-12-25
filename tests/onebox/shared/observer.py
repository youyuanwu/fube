"""Native stateful observations and placement commands for all onebox profiles."""

import http.client
from pathlib import Path
from urllib.parse import urlencode, urlsplit

from scripts.onebox_ctl import NODES
from tests.onebox.shared.commands import MAX_RESPONSE, require, run, strict_json
from tests.onebox.shared.polling import wait_condition


def _query(binary: Path, service: str, *args: str, timeout: float, limit: int = MAX_RESPONSE) -> dict:
    text = run(str(binary), "127.0.0.1:19000", service, *args, timeout=timeout)
    require(len(text) <= limit and len(text.splitlines()) == 1, "bounded singleton observation required")
    value = strict_json(text)
    require(isinstance(value, dict), "native observer must return an object")
    return value


def snapshot(binary: Path, service: str, *, limit: int = 2_000_000) -> dict:
    value = _query(binary, service, "--stateful", timeout=60, limit=limit)
    require(value.get("observer") == "fube-client" and value.get("service") == service
            and value.get("partition"), "native observer service identity")
    return value


def epoch_of(value: dict) -> tuple[int, int]:
    epoch = value["native_partition"]["epoch"]
    return epoch["data_loss"], epoch["configuration"]


def deployed(binary: Path, service: str, node: str, *, timeout: float = 30) -> dict:
    value = _query(binary, service, "--deployed-replicas", node, timeout=timeout)
    require(value.get("observer") == "fube-client" and value.get("node") == node
            and value.get("service") == service and value.get("fixture_contacted") is False
            and isinstance(value.get("deployed"), list)
            and all(isinstance(v, dict) and type(v.get("replica_id")) is int for v in value["deployed"]),
            "native replica inventory identity or shape")
    return value


def wait_absent(binary: Path, service: str, node: str, replica: int) -> dict:
    """Only the independent RA inventory can establish departure."""
    def check():
        value = deployed(binary, service, node)
        return value if all(v["replica_id"] != replica for v in value["deployed"]) else False
    return wait_condition(check, "native RA replica departure after owned cleanup", 90)


def move_primary(binary: Path, service: str, before: dict, target: str) -> dict:
    require(before["service"] == service and before["partition"]
            and any(r["node"] == target and r["role"] == "ActiveSecondary" and r["status"] == "Ready"
                    for r in before["replicas"]), "MovePrimary requires an observed ready secondary")
    reply = _query(binary, service, "--move-primary", target, timeout=75)
    require(reply.get("request") == "MovePrimary" and reply.get("partition") == before["partition"]
            and reply.get("target") == target and reply.get("constraints") == "enforced"
            and reply.get("native_request_completed") is True,
            "native MovePrimary did not confirm the owned partition/target with constraints enforced")
    return reply


def remove_replica(allocation, service: str, value: dict, replica: dict, *, timeout: float = 120) -> None:
    require(value["service"] == service and value["partition"] and replica in value["replicas"]
            and replica["node"] in NODES and type(replica["replica"]) is int and replica["replica"] > 0,
            "unbound native replica removal")
    allocation.sf("replica", "remove", "--node-name", replica["node"],
                  "--partition-id", value["partition"], "--replica-id", str(replica["replica"]),
                  timeout=timeout)


def request(address: str, operation: str | None = None, parameters: dict | None = None,
            timeout: float = 9) -> tuple[int, dict]:
    url = urlsplit(address)
    require(url.scheme == "http" and url.hostname and url.port and not url.username
            and not url.password and not url.query and not url.fragment
            and url.path.endswith("/service"), "owned data HTTP endpoint required (never Fabric TCP)")
    path = url.path if operation is None else url.path.rsplit("/", 1)[0] + "/" + operation
    if parameters:
        path += "?" + urlencode(parameters)
    connection = http.client.HTTPConnection(url.hostname, url.port, timeout=timeout)
    try:
        connection.request("GET", path)
        response = connection.getresponse()
        body = response.read(MAX_RESPONSE + 1)
        require(len(body) <= MAX_RESPONSE, "bounded data HTTP response")
        value = strict_json(body.decode("utf-8"))
        require(isinstance(value, dict), "data response must be an object")
        return response.status, value
    finally:
        connection.close()
