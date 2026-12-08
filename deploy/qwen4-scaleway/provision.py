#!/usr/bin/env python3
"""Provision the Qwen4-35B-A3B GPU VM on Scaleway for use behind `serverlessify proxy`.

Creates (idempotently, by name): a locked-down security group, one GPU server with a reserved
flexible IPv4 and a 200 GB SBS root volume, and a local env file holding the vLLM API key.
Never prints secrets. Resource ids land in ~/.config/serverlessify/qwen4-resources.json.

Usage: provision.py [--no-start]
"""
import json
import os
import pathlib
import re
import secrets
import subprocess
import sys
import time
import urllib.request

ZONE = "fr-par-2"
PROJECT = "d822ed0b-288e-4b00-b04a-c7315de3f382"  # Scaleway project "random" (hosts the other GPU box)
SERVER_TYPE = "RTX6000B-1-96G"  # RTX PRO 6000 Blackwell 96 GB; official vLLM recipe hardware
IMAGE = "ubuntu_noble_gpu_os_13_nvidia"  # GPU OS 12 has no image for the Blackwell RTX6000B types
NAME = "qwen4-35b-gpu"
SG_NAME = "qwen4-35b-sg"
ROOT_VOLUME = "sbs:200GB:15000"
TAGS = ["qwen4", "serverlessify"]

HERE = pathlib.Path(__file__).resolve().parent
CONF = pathlib.Path.home() / ".config" / "serverlessify"
ENV_FILE = CONF / "qwen4.env"
RESOURCES = CONF / "qwen4-resources.json"
RENDERED = CONF / "qwen4-cloud-init.yaml"


def scw(*args, expect_json=True):
    cmd = ["scw", *args] + (["-o", "json"] if expect_json else [])
    res = subprocess.run(cmd, capture_output=True, text=True)
    if res.returncode != 0:
        sys.exit(f"scw {' '.join(args[:3])} failed: {(res.stderr or res.stdout).strip()[:400]}")
    if not expect_json:
        return res.stdout
    out = res.stdout.strip()
    return json.loads(out) if out else None


def private_write(path: pathlib.Path, text: str) -> None:
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as fh:
        fh.write(text)


def load_env() -> dict:
    env = {}
    if ENV_FILE.exists():
        for line in ENV_FILE.read_text().splitlines():
            if "=" in line and not line.startswith("#"):
                key, value = line.split("=", 1)
                env[key.strip()] = value.strip()
    return env


def wait_for_tailnet_ip(timeout: int = 600) -> str | None:
    """The VM joins the tailnet from cloud-init; wait until this Mac sees it as an online peer."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        res = subprocess.run(["tailscale", "status", "--json"], capture_output=True, text=True)
        if res.returncode == 0:
            for peer in (json.loads(res.stdout).get("Peer") or {}).values():
                if peer.get("HostName") == "qwen4-35b-gpu" and peer.get("Online") and peer.get("TailscaleIPs"):
                    return peer["TailscaleIPs"][0]
        time.sleep(10)
    print("VM did not appear on the tailnet within the timeout", file=sys.stderr)
    return None


def main() -> None:
    start = "--no-start" not in sys.argv
    CONF.mkdir(mode=0o700, exist_ok=True)

    env = load_env()
    if "QWEN4_VLLM_API_KEY" not in env:
        env["QWEN4_VLLM_API_KEY"] = secrets.token_urlsafe(48)
        private_write(ENV_FILE, "".join(f"{k}={v}\n" for k, v in env.items()))
        print(f"generated vLLM API key -> {ENV_FILE} (0600)")

    ts_key = os.environ.get("TAILSCALE_AUTHKEY", "").strip()
    if not ts_key:
        sys.exit("set TAILSCALE_AUTHKEY (a Tailscale auth key): the VM has no public inbound and joins the tailnet at boot")
    pubkey = (pathlib.Path.home() / ".ssh" / "id_ed25519.pub").read_text().strip().replace("'", "''")
    template = (HERE / "cloud-init.yaml.tmpl").read_text()
    rendered = (
        template.replace("@@SSH_PUBKEY@@", pubkey)
        .replace("@@VLLM_API_KEY@@", env["QWEN4_VLLM_API_KEY"])
        .replace("@@TS_AUTHKEY@@", ts_key)
    )
    if re.search(r"@@\w+@@", rendered):
        sys.exit("unrendered placeholder left in cloud-init")
    private_write(RENDERED, rendered)

    sgs = scw("instance", "security-group", "list", f"zone={ZONE}", f"project-id={PROJECT}", f"name={SG_NAME}")
    if sgs:
        sg_id = sgs[0]["id"]
        print(f"reusing security group {sg_id}")
    else:
        created = scw(
            "instance", "security-group", "create", f"name={SG_NAME}", f"zone={ZONE}", f"project-id={PROJECT}",
            "inbound-default-policy=drop", "outbound-default-policy=accept", "stateful=true",
        )
        sg_id = (created.get("security_group") or created)["id"]
        print(f"created security group {sg_id}")
    existing = scw("instance", "security-group", "list-rules", f"security-group-id={sg_id}", f"zone={ZONE}") or []
    for rule in existing:
        if rule.get("direction") == "inbound" and rule.get("action") == "accept":
            scw("instance", "security-group", "delete-rule", f"security-group-id={sg_id}",
                f"security-group-rule-id={rule['id']}", f"zone={ZONE}", expect_json=False)
            print(f"removed inbound allow rule {rule['id']}")

    servers = scw("instance", "server", "list", f"zone={ZONE}", f"project-id={PROJECT}", f"name={NAME}")
    if servers:
        server = servers[0]
        print(f"reusing server {server['id']} state={server['state']}")
    else:
        args = [
            "instance", "server", "create", f"zone={ZONE}", f"project-id={PROJECT}", f"type={SERVER_TYPE}",
            f"image={IMAGE}", f"name={NAME}", f"root-volume={ROOT_VOLUME}", "ip=new",
            f"security-group-id={sg_id}", f"cloud-init=@{RENDERED}",
        ] + [f"tags.{i}={t}" for i, t in enumerate(TAGS)]
        created = scw(*args)
        server = created.get("server", created) if isinstance(created, dict) else created
        print(f"created server {server['id']} state={server['state']}")

    server = scw("instance", "server", "get", server["id"], f"zone={ZONE}")
    server = server.get("server", server)
    if start and server["state"] in ("stopped", "stopped in place"):
        scw("instance", "server", "start", server["id"], f"zone={ZONE}", "-w", expect_json=False)
        server = scw("instance", "server", "get", server["id"], f"zone={ZONE}")
        server = server.get("server", server)

    write_resources(server, sg_id, start)


def write_resources(server: dict, sg_id: str, start: bool) -> None:
    previous = json.loads(RESOURCES.read_text()) if RESOURCES.exists() else {}
    tailnet_ip = previous.get("tailnet_ip")
    if start:
        found = wait_for_tailnet_ip()
        if not found:
            sys.exit(f"VM did not join the tailnet; {RESOURCES.name} left unchanged")
        tailnet_ip = found
    ips = server.get("public_ips") or []
    public_ip = ips[0]["address"] if ips else (server.get("public_ip") or {}).get("address")
    private_write(RESOURCES, json.dumps({
        "zone": ZONE, "project_id": PROJECT, "server_id": server["id"], "server_name": NAME,
        "security_group_id": sg_id, "public_ip": public_ip, "tailnet_ip": tailnet_ip,
        "server_type": SERVER_TYPE, "served_model_name": "qwen4-35b", "vllm_port": 8000,
    }, indent=2) + "\n")
    print(json.dumps({"server_id": server["id"], "state": server["state"], "tailnet_ip": tailnet_ip, "zone": ZONE}))


if __name__ == "__main__":
    main()
