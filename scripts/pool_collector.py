#!/usr/bin/env python3
"""Write a JSON snapshot of self-hosted runner machines for the Runner Hosts page.

For runners that start one Docker container per job. Runs on a machine that can
reach every host: `local` uses this machine's docker, `ssh:<alias>` runs the same
read-only commands over ssh (BatchMode, keys only). A host's job containers are
those named `<prefix>-<repo>[-<lane>]-<id>`; `--lane` names the lane markers to
recognise (anything else is lane "default"). `--log` adds the last lines of a
scheduler log file on each host.

  python3 scripts/pool_collector.py --out ~/.cache/live-actions/pool.json \
      --prefix ci-job --host "Builder 1=local" --host "Builder 2=ssh:builder2" \
      --lane small --log /var/log/runner/dispatch.log

Mount the output folder into the server and set POOL_STATUS_PATH to the file.
Standard library only; no credentials are read or written.
"""
import argparse
import json
import os
import re
import shlex
import subprocess
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

REMOTE = r"""
export PATH=/usr/local/bin:/opt/homebrew/bin:$PATH
echo "@info"; docker info --format '{{.NCPU}}|{{.MemTotal}}'
ids=$(docker ps -q --filter name=%(prefix)s)
echo "@inspect"; [ -n "$ids" ] && docker inspect --format '{{.Name}}|{{.State.StartedAt}}|{{.HostConfig.NanoCpus}}|{{.HostConfig.Memory}}' $ids
echo "@stats"; [ -n "$ids" ] && docker stats --no-stream --format '{{.Name}}|{{.CPUPerc}}|{{.MemUsage}}' $ids
echo "@dispatch"; %(tail)s
true
"""

UNITS = {"b": 1, "kib": 1 << 10, "mib": 1 << 20, "gib": 1 << 30, "tib": 1 << 40,
         "kb": 10**3, "mb": 10**6, "gb": 10**9, "tb": 10**12}


def size(text):
    m = re.match(r"\s*([\d.]+)\s*([a-zA-Z]+)", text or "")
    return int(float(m.group(1)) * UNITS.get(m.group(2).lower(), 1)) if m else 0


def parse(name, out, prefix, lanes):
    host = {"name": name, "ok": True, "cpus": 0, "mem_bytes": 0, "reserved_cpus": 0,
            "reserved_mem_bytes": 0, "containers": [], "dispatch": []}
    section, by_name = None, {}
    for line in out.splitlines():
        if line.startswith("@"):
            section = line[1:]
            continue
        parts = line.split("|")
        if section == "info" and len(parts) == 2:
            host["cpus"], host["mem_bytes"] = float(parts[0] or 0), int(parts[1] or 0)
        elif section == "inspect" and len(parts) == 4:
            cname = parts[0].lstrip("/")
            rest = cname[len(prefix) + 1:] if cname.startswith(prefix + "-") else cname
            bits = rest.split("-")
            lane = next((b for b in bits[:-1] if b in lanes), "default")
            repo = "-".join(b for b in bits[:-1] if b != lane) or rest
            c = {"name": cname, "repo": repo, "lane": lane, "started_at": parts[1],
                 "cpu_limit": int(parts[2] or 0) / 1e9, "mem_limit_bytes": int(parts[3] or 0),
                 "cpu_percent": 0.0, "mem_used_bytes": 0}
            by_name[cname] = c
            host["containers"].append(c)
        elif section == "stats" and len(parts) == 3 and parts[0] in by_name:
            c = by_name[parts[0]]
            c["cpu_percent"] = float(parts[1].rstrip("%") or 0)
            c["mem_used_bytes"] = size(parts[2].split("/")[0])
        elif section == "dispatch" and line.strip():
            host["dispatch"].append(line.strip()[:300])
    host["reserved_cpus"] = round(sum(c["cpu_limit"] for c in host["containers"]), 2)
    host["reserved_mem_bytes"] = sum(c["mem_limit_bytes"] for c in host["containers"])
    host["containers"].sort(key=lambda c: c["started_at"])
    return host


def collect(name, target, args):
    # The log path is left unquoted on purpose so a leading ~ expands on the host.
    tail = f"tail -n {args.log_lines} {args.log} 2>/dev/null" if args.log else "true"
    script = REMOTE % {"prefix": shlex.quote(args.prefix), "tail": tail}
    if target == "local":
        cmd = ["sh", "-c", script]
    elif target.startswith("ssh:"):
        cmd = ["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=5", target[4:], script]
    else:
        return {"name": name, "ok": False, "error": f"unknown target {target!r}", "containers": [], "dispatch": []}
    try:
        res = subprocess.run(cmd, capture_output=True, text=True, timeout=20)
    except subprocess.TimeoutExpired:
        return {"name": name, "ok": False, "error": "timed out after 20s", "containers": [], "dispatch": []}
    if "@info" not in res.stdout:
        err = (res.stderr.strip().splitlines() or [f"exit {res.returncode}"])[-1][:200]
        return {"name": name, "ok": False, "error": err, "containers": [], "dispatch": []}
    return parse(name, res.stdout, args.prefix, set(args.lane))


def write(path, snapshot):
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=os.path.dirname(path) or ".", prefix=".pool-")
    with os.fdopen(fd, "w") as f:
        json.dump(snapshot, f)
    os.chmod(tmp, 0o644)
    os.replace(tmp, path)


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--out", required=True)
    p.add_argument("--host", action="append", required=True, metavar="NAME=local|ssh:ALIAS")
    p.add_argument("--interval", type=float, default=10)
    p.add_argument("--prefix", required=True, help="job container name prefix")
    p.add_argument("--lane", action="append", default=[], help="lane marker in container names")
    p.add_argument("--log", help="scheduler log file to tail on each host")
    p.add_argument("--log-lines", type=int, default=5)
    p.add_argument("--once", action="store_true")
    args = p.parse_args()
    hosts = [h.split("=", 1) for h in args.host]
    if args.log and not re.fullmatch(r"[~\w./-]+", args.log):
        p.error("--log must be a plain path")
    if any(len(h) != 2 for h in hosts):
        p.error("--host takes NAME=local or NAME=ssh:ALIAS")
    out = os.path.expanduser(args.out)
    with ThreadPoolExecutor(len(hosts)) as ex:
        while True:
            t0 = time.time()
            got = list(ex.map(lambda h: collect(h[0], h[1], args), hosts))
            write(out, {"collected_at": datetime.now(timezone.utc).isoformat(), "hosts": got})
            print(f"{time.strftime('%H:%M:%S')} pool: " + ", ".join(
                f"{h['name']} {len(h['containers'])} jobs" if h["ok"] else f"{h['name']} DOWN" for h in got),
                flush=True)
            if args.once:
                return
            time.sleep(max(1, args.interval - (time.time() - t0)))


if __name__ == "__main__":
    sys.exit(main())
