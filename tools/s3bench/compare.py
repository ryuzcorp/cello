#!/usr/bin/env python3
"""Compare Cello, celld and Workerd S3 costs on churn and hot workloads."""
import argparse
import concurrent.futures
import dataclasses
import http.client
import json
import math
import os
import re
import secrets
import shutil
import socket
import subprocess
import sys
import time
from pathlib import Path

import boto3
from botocore.config import Config

from runtimes import cluster, ports, process, wait_until
from count import summarize, iter_records, classify
from stored import inventory

HERE = Path(__file__).resolve().parent
APP = HERE / "app"
PROXY = HERE / "proxy.py"
# Pinned multi-arch (amd64+arm64) RustFS 1.0.5 store image.
STORE_IMAGE = ("rustfs/rustfs@sha256:"
               "b81d16a90ee25bd9511280127ca1471788c6e874cf0f0da759645f46b2dc1d74")
PREFIX = "cello-s3bench-"
USER = "s3bench"
REGION = "us-east-1"
OWNER_FAMILY = "v1/do/*/leader.json"
RESUME_RE = re.compile(r"cluster: s3bench-Agent/([0-9a-f]+) epoch \S+ resumes at \S+")


@dataclasses.dataclass
class State:
    direct: object
    out: Path
    store_port: int
    versions: dict[str, str]
    password: str


def latency(samples):
    ordered = sorted(samples)
    out = {}
    for p in (50, 95, 99):
        idx = min(len(ordered) - 1, math.ceil(len(ordered) * p / 100) - 1)
        out[f"p{p}_ms"] = round(ordered[idx], 2)
    return out


def _drive(lanes, timeout=12):
    """Run fixed workloads: one connection per lane, shared counter checks.

    lanes: list of lanes; a lane is a list of (port, path, delay, want)
    steps run in order on connections reused per port. want None skips
    the counter check. Returns ([[(n, ms), ...], ...], elapsed_s).
    """
    start = time.monotonic() + 0.2

    def run(steps):
        conns = {}
        try:
            out = []
            for port, path, delay, want in steps:
                conn = conns.get(port)
                if conn is None:
                    conn = conns[port] = http.client.HTTPConnection(
                        "127.0.0.1", port, timeout=timeout)
                time.sleep(max(0.0, start + delay - time.monotonic()))
                begun = time.perf_counter()
                conn.request("POST", path)
                res = conn.getresponse()
                body = res.read()
                ms = (time.perf_counter() - begun) * 1000.0
                if not 200 <= res.status < 300:
                    raise RuntimeError(f"{path}: {res.status} {body[:200]!r}")
                n = json.loads(body)["n"]
                if want is not None and n != want:
                    raise RuntimeError(f"{path}: counter {n}, want {want}")
                out.append((n, ms))
            return out
        finally:
            for conn in conns.values():
                conn.close()

    with concurrent.futures.ThreadPoolExecutor(len(lanes)) as pool:
        got = list(pool.map(run, lanes))
    return got, time.monotonic() - start


def _leaders(direct, bucket):
    out = {}
    pages = direct.get_paginator("list_objects_v2").paginate(Bucket=bucket)
    keys = [o["Key"] for p in pages for o in p.get("Contents", [])
            if o["Key"].endswith("/leader.json")]
    for key in keys:
        out[key] = json.loads(direct.get_object(Bucket=bucket, Key=key)["Body"].read())
    return out


def _version(binary):
    result = subprocess.run([str(binary), "--version"], capture_output=True,
                            text=True, timeout=10, check=True)
    return result.stdout.strip()


def _run_trial(args, st, tid, runtime, binary, nodes, scenario, delay):
    tout = st.out / tid
    tout.mkdir(exist_ok=False)
    bucket = "s3bench-" + tid
    st.direct.create_bucket(Bucket=bucket)
    proxy_port = ports(1)[0]
    endpoint = f"http://127.0.0.1:{proxy_port}"
    log = tout / "s3.jsonl"
    log.touch()
    retirement = args.workerd_retirement and runtime == "workerd" and scenario == "churn"
    proxy_env = {"PROXY_PORT": str(proxy_port),
                 "UPSTREAM": f"127.0.0.1:{st.store_port}", "LOG": str(log),
                 "DELAY_MS": str(delay)}
    with process([sys.executable, str(PROXY)], str(tout / "proxy.log"), env=proxy_env):
        def proxy_ready():
            with socket.create_connection(("127.0.0.1", proxy_port), timeout=2):
                pass
        wait_until(proxy_ready, timeout=20)
        s3_env = {"AWS_ENDPOINT_URL": endpoint, "S3_ENDPOINT": endpoint,
                  "AWS_ACCESS_KEY_ID": USER, "AWS_SECRET_ACCESS_KEY": st.password,
                  "AWS_REGION": REGION, "AWS_DEFAULT_REGION": REGION}
        with cluster(runtime, binary, nodes, tout / "cluster", bucket, endpoint,
                     s3_env, APP, 10 if scenario == "churn" else 60,
                     verbose=retirement) as clu:
            pub = tuple(clu.public_ports)
            if scenario == "churn":
                begin = log.stat().st_size
                lanes = [[(pub[i % nodes], f"/agent/{i}/write",
                           t * 0.8 + i * 0.6 / args.agents, t + 1)
                          for t in range(args.turns)] for i in range(args.agents)]
                got, elapsed = _drive(lanes)
                n_want = args.agents * args.turns
            else:
                _drive([[(pub[0], "/hot/write", 0, 1)]])
                begin = log.stat().st_size
                lanes = [[(pub[0], "/hot/write", 0, None)] * args.per_client
                         for _ in range(args.clients)]
                got, elapsed = _drive(lanes)
                n_want = args.clients * args.per_client
            flat = [e for lane in got for e in lane]
            if len(flat) != n_want:
                raise RuntimeError(f"{tid}: {len(flat)} writes, want {n_want}")
            if scenario == "hot" and sorted(n for n, _ in flat) != list(
                    range(2, n_want + 2)):
                raise RuntimeError(f"{tid}: hot counters incomplete or duplicated")
            after = log.stat().st_size
            time.sleep(13 if scenario == "churn" else 0.2)
            idle_end = log.stat().st_size
            cell_prefix = "v1/do/" if runtime == "workerd" else "cells/"
            stored = inventory(st.direct, bucket, cell_prefix)
            dormant = None
            if scenario == "churn" and runtime in ("cello", "celld"):
                dormant = clu.dormant_count()
                if dormant != args.agents:
                    raise RuntimeError(f"{tid}: dormant {dormant} != {args.agents}")
            steady = summarize(str(log), begin, after)
            idle = summarize(str(log), after, idle_end)
            wake = ret = forwards = None
            leaders = None
            if scenario == "churn":
                pre = before = marks = None
                if retirement:
                    pre = stored
                    before = _leaders(st.direct, bucket)
                    if len(before) != args.agents:
                        raise RuntimeError(f"{tid}: expected {args.agents} leader records, found {len(before)}")
                    marks = {p: p.stat().st_size
                             for p in sorted((tout / "cluster").glob("node-*.log"))}
                    if not marks:
                        raise RuntimeError(f"{tid}: retirement needs node logs")
                    time.sleep(129)
                    post = inventory(st.direct, bucket, cell_prefix)
                wb = log.stat().st_size
                woke, _ = _drive([[(pub[i % nodes], f"/agent/{i}/write",
                                            i * 0.6 / args.agents, args.turns + 1)]
                                           for i in range(args.agents)])
                wake = {"writes": len(woke),
                        "latency": latency([ms for w in woke for _, ms in w]),
                        "store": summarize(str(log), wb, log.stat().st_size)}
                if retirement:
                    if _leaders(st.direct, bucket) != before:
                        raise RuntimeError(f"{tid}: leader changed")
                    seen = set()
                    for path, mark in marks.items():
                        with path.open(encoding="utf-8") as handle:
                            handle.seek(mark)
                            seen.update(RESUME_RE.findall(handle.read()))
                    if len(seen) != args.agents:
                        raise RuntimeError(f"{tid}: {len(seen)} resumed of {args.agents}")
                    ret = {"pre": pre, "post": post, "leaders_same": True,
                           "idle": summarize(log, idle_end, wb), "resume_objects": len(seen)}
                    leaders = len(before)
                elif runtime == "workerd":
                    leaders = len(_leaders(st.direct, bucket))
                    if leaders != args.agents:
                        raise RuntimeError(f"{tid}: expected {args.agents} leader records, found {leaders}")
            elif runtime == "workerd" and nodes > 1:
                base = args.clients * args.per_client + 2
                seq, _ = _drive([[(pub[i % nodes], "/hot/write", 0, base + i)
                                  for i in range(12)]])
                seq = seq[0]
                direct = [ms for i, (_, ms) in enumerate(seq) if i % nodes == 0]
                forwarded = [ms for i, (_, ms) in enumerate(seq) if i % nodes != 0]
                forwards = {"direct": latency(direct), "direct_writes": len(direct),
                            "forwarded": latency(forwarded), "forwarded_writes": len(forwarded)}
                end = log.stat().st_size
                found = 0
                for record in iter_records(str(log), 0, end):
                    method, _, fam = classify(record)
                    if method == "PUT" and fam == OWNER_FAMILY \
                            and 200 <= record.get("status", 0) < 300:
                        found += 1
                if found != 1:
                    raise RuntimeError(f"{tid}: {found} owner PUTs, want 1")
                leaders = found
            return {
                "tool": "s3bench-compare", "trial": tid, "runtime": runtime,
                "version": st.versions[runtime], "scenario": scenario, "nodes": nodes,
                "delay_ms": delay, "agents": args.agents, "turns": args.turns,
                "clients": args.clients, "per_client": args.per_client,
                "writes": len(flat), "elapsed_s": round(elapsed, 4),
                "writes_s": round(len(flat) / elapsed, 2),
                "latency": latency([ms for _, ms in flat]),
                "cold_latency": latency([lane[0][1] for lane in got])
                if scenario == "churn" else None,
                "warm_latency": latency([ms for lane in got for _, ms in lane[1:]])
                if scenario == "churn" and args.turns > 1 else None,
                "steady": steady, "idle": idle,
                "log_cutoffs": {"steady_begin": begin, "steady_end": after,
                                "idle_end": idle_end},
                "dormant": dormant, "wake": wake, "forwarding": forwards,
                "leader_claims": leaders, "retirement": ret,
                "stored": stored,
            }


def main():
    parser = argparse.ArgumentParser(
        description="Compare Cello, celld and Workerd S3 costs on churn "
                    "and hot workloads over a pinned local RustFS store.")
    parser.add_argument("--out", required=True)
    parser.add_argument("--cello-bin", default=None)
    parser.add_argument("--celld-bin", default=None)
    parser.add_argument("--workerd-bin", default=None)
    parser.add_argument("--nodes", choices=["1", "3", "both"], default="both")
    parser.add_argument("--scenario", choices=["churn", "hot", "both"], default="both")
    parser.add_argument("--rounds", type=int, default=2)
    parser.add_argument("--agents", type=int, default=24)
    parser.add_argument("--turns", type=int, default=4)
    parser.add_argument("--clients", type=int, default=8)
    parser.add_argument("--per-client", type=int, default=12)
    parser.add_argument("--churn-delay-ms", type=int, default=100,
                        help="per-request proxy delay in churn trials")
    parser.add_argument("--hot-delay-ms", type=int, default=40,
                        help="per-request proxy delay in hot trials")
    parser.add_argument("--workerd-retirement", action="store_true",
                        help="extra 129 s Workerd storage-retirement check (churn only)")
    args = parser.parse_args()
    runtimes = [(n, Path(p).resolve()) for n, p in
                (("cello", args.cello_bin), ("celld", args.celld_bin),
                 ("workerd", args.workerd_bin)) if p]
    if not runtimes:
        print("compare.py: need a runtime binary", file=sys.stderr)
        sys.exit(2)
    for _, path in runtimes:
        if not (path.exists() and os.access(path, os.X_OK)):
            print(f"compare.py: no executable binary at {path}", file=sys.stderr)
            sys.exit(2)
    for key in ("rounds", "agents", "turns", "clients", "per_client",
                "churn_delay_ms", "hot_delay_ms"):
        minimum = 0 if key.endswith("_delay_ms") else 1
        if getattr(args, key) < minimum:
            parser.error(f"--{key.replace('_', '-')} must be >= {minimum}")
    for key in [k for k in os.environ if k.startswith("AWS_")]:
        del os.environ[key]
    missing = os.path.join(os.environ.get("TMPDIR", "/tmp"), "s3bench-no-aws-config")
    os.environ["AWS_CONFIG_FILE"] = missing
    os.environ["AWS_SHARED_CREDENTIALS_FILE"] = missing
    out = Path(args.out).resolve()
    password = f"{USER}-{secrets.token_hex(8)}"
    store_port = ports(1)[0]
    docker = shutil.which("docker")
    if not docker:
        parser.error("docker is required")
    if subprocess.run([docker, "ps", "-q", f"--filter=name=^/{PREFIX}"],
                       capture_output=True, text=True,
                       timeout=20, check=True).stdout.strip():
        parser.error(f"an existing {PREFIX}* harness is running")
    try:
        out.mkdir(parents=True)
    except FileExistsError:
        parser.error(f"output directory already exists: {out}")
    versions = {runtime: _version(binary) for runtime, binary in runtimes}
    name = f"{PREFIX}compare-{os.getpid()}-{secrets.token_hex(4)}"
    try:
        subprocess.run(
            [docker, "run", "-d", "--name", name, "-p",
             f"127.0.0.1:{store_port}:9000", "-e", f"RUSTFS_ACCESS_KEY={USER}",
             "-e", f"RUSTFS_SECRET_KEY={password}", STORE_IMAGE,
             "server", "/data", "--address", ":9000"],
            check=True, stdout=subprocess.DEVNULL, timeout=60)
        direct = boto3.client(
            "s3", endpoint_url=f"http://127.0.0.1:{store_port}", region_name=REGION,
            aws_access_key_id=USER, aws_secret_access_key=password,
            config=Config(retries={"total_max_attempts": 1},
                          s3={"addressing_style": "path"},
                          request_checksum_calculation="when_required",
                          response_checksum_validation="when_required"))

        def store_ready():
            try:
                direct.list_buckets()
            except Exception as error:
                raise AssertionError(str(error)) from error

        wait_until(store_ready, timeout=30)
        st = State(direct, out, store_port, versions, password)
        nodes = [1, 3] if args.nodes == "both" else [int(args.nodes)]
        scenarios = ["churn", "hot"] if args.scenario == "both" else [args.scenario]
        with (out / "results.jsonl").open("w", encoding="utf-8") as sink:
            for rnd in range(args.rounds):
                order = runtimes if rnd % 2 == 0 else runtimes[::-1]
                for scenario in scenarios:
                    delay = args.churn_delay_ms if scenario == "churn" \
                        else args.hot_delay_ms
                    for runtime, binary in order:
                        for node_count in nodes:
                            tid = f"r{rnd}-{scenario}-{runtime}-n{node_count}"
                            result = _run_trial(args, st, tid, runtime, binary,
                                                node_count, scenario, delay)
                            line = json.dumps(result, separators=(",", ":"))
                            print(line, flush=True)
                            sink.write(line + "\n")
                            sink.flush()
    finally:
        subprocess.run([docker, "rm", "-fv", name], stdout=subprocess.DEVNULL,
                       stderr=subprocess.DEVNULL, timeout=30)


if __name__ == "__main__":
    main()
