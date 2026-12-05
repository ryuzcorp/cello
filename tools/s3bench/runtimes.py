#!/usr/bin/env python3
"""Launch Cello, celld, and Workerd trial clusters for the s3bench compare.

No hard-coded paths or bwrap: the compare CLI passes every binary, and
each child starts from PATH plus the supplied fixture S3 creds only.
"""

import contextlib
import http.client
import json
import os
import secrets
import shutil
import socket
import subprocess
import time
from pathlib import Path

RUNTIMES = ("cello", "celld", "workerd")

_DEPLOY_TIMEOUT_S = 120
_NODE_READY_TIMEOUT_S = 90
_EXIT_TIMEOUT_S = 5
# Unmatched paths touch no storage, so the readiness poll adds no S3 traffic.
_PROBE_PATH = "/s3bench-no-such-route"
_NOT_FOUND_BODY = b"not found"


class NotReady(Exception):
    """A probe reached a node that is not serving the app yet."""


def ports(n):
    held = [socket.socket() for _ in range(n)]
    try:
        for sock in held:
            sock.bind(("127.0.0.1", 0))
        return [sock.getsockname()[1] for sock in held]
    finally:
        for sock in held:
            sock.close()


def wait_until(action, *, timeout=20):
    deadline = time.monotonic() + timeout
    while True:
        try:
            return action()
        except (NotReady, AssertionError, OSError, http.client.HTTPException) as error:
            if time.monotonic() >= deadline:
                raise RuntimeError(f"readiness timed out: {error}") from error
            time.sleep(0.15)


@contextlib.contextmanager
def process(argv, log, *, env):
    args = [str(arg) for arg in argv]
    with open(log, "w") as stream:
        proc = subprocess.Popen(args, env=dict(env), stdout=stream, stderr=subprocess.STDOUT)
        try:
            yield proc
        finally:
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=_EXIT_TIMEOUT_S)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()


def _minimal_env(s3_env, home):
    env = {"PATH": os.environ.get("PATH", "/usr/bin:/bin")}
    # Never the user's home: the trial directory isolates every child write.
    env["HOME"] = str(home)
    env["TMPDIR"] = str(home / "tmp")
    env["LANG"] = os.environ.get("LANG", "C.UTF-8")
    # Opt-in tuning knobs: S3BENCH_PASSTHROUGH=CELLO_FOO,CELLO_BAR forwards
    # those variables from the caller, so a trial can exercise a flag. Never
    # override trial-directory isolation variables.
    for key in filter(None, os.environ.get("S3BENCH_PASSTHROUGH", "").split(",")):
        if key in ("HOME", "TMPDIR"):
            continue
        if key in os.environ:
            env[key] = os.environ[key]
    for key, value in dict(s3_env).items():
        env[str(key)] = str(value)
    return env


def _get(port, path, headers=None, timeout=5):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=timeout)
    try:
        conn.request("GET", path, headers=headers or {})
        response = conn.getresponse()
        return response.status, response.read()
    finally:
        conn.close()


def _check_app_serving(port):
    status, body = _get(port, _PROBE_PATH)
    if (status, body) != (404, _NOT_FOUND_BODY):
        raise NotReady(f"app on 127.0.0.1:{port}: {status} {body[:100]!r}")


def _check_workerd_ready(port):
    status, body = _get(port, "/ready")
    if status != 200:
        raise NotReady(f"/ready on 127.0.0.1:{port}: {status} {body[:100]!r}")


class Cluster:
    def __init__(self, runtime, public_ports, private_ports, operator_token):
        self.runtime = runtime
        self.public_ports = tuple(public_ports)
        self._private_ports = tuple(private_ports)
        self._operator_token = operator_token

    def dormant_count(self):
        if self.runtime == "workerd":
            raise RuntimeError("dormant_count is Cello/celld only")
        headers = {}
        if self._operator_token is not None:
            headers["Authorization"] = "Bearer " + self._operator_token
        total = 0
        for port in self._private_ports:
            status, body = _get(port, "/state", headers=headers)
            if status != 200:
                raise RuntimeError(f"/state on 127.0.0.1:{port}: {status} {body[:200]!r}")
            try:
                phases = json.loads(body)["phases"]
            except (ValueError, KeyError, TypeError) as error:
                raise RuntimeError(f"/state on 127.0.0.1:{port}: bad census {body[:200]!r}") from error
            total += int(phases.get("dormant", 0))
        return total


@contextlib.contextmanager
def cluster(runtime, binary, node_count, out, bucket, endpoint, s3_env, app, idle_s=None, *, verbose=False):
    if runtime not in RUNTIMES:
        raise ValueError(f"runtime must be one of {RUNTIMES}: {runtime!r}")
    node_count = int(node_count)
    if node_count < 1:
        raise ValueError(f"node_count must be >= 1: {node_count}")
    binary = str(binary)
    if not os.access(binary, os.X_OK):
        raise RuntimeError(f"no executable runtime binary: {binary}")
    home = Path(out).resolve()
    out = Path(out)
    out.mkdir(parents=True)
    (home / "tmp").mkdir()
    region = s3_env.get("AWS_REGION") or s3_env.get("AWS_DEFAULT_REGION") or "us-east-1"
    spec = f"s3://{bucket}"
    flat = ports(2 * node_count)
    public_ports, private_ports = flat[::2], flat[1::2]
    env = _minimal_env(s3_env, home)
    env["AWS_ENDPOINT_URL"] = endpoint
    env["AWS_REGION"] = region
    operator_token = None

    with contextlib.ExitStack() as stack:
        if runtime == "workerd":
            project = home / "app"
            shutil.copytree(app, project)
            config_path = project / "wrangler.jsonc"
            config = json.loads(config_path.read_text())
            config["no_bundle"] = True
            config_path.write_text(json.dumps(config))
            env["WORKERD_CLUSTER_BUCKET"] = spec
            env["WORKERD_CLUSTER_KEY"] = secrets.token_hex(32)

            def node_spec(i, public, private, node_dir):
                argv = [binary, "serve", "--experimental"]
                if verbose:
                    argv.append("--verbose")
                addr = f"127.0.0.1:{private}"
                argv += [str(project), "--cluster-addr", addr, "-s",
                         f"http=127.0.0.1:{public}", "--data-dir", str(node_dir)]
                return argv, env
        else:
            prefix = "CELLO" if runtime == "cello" else "CELLD"
            env["S3_ENDPOINT"] = endpoint
            env[f"{prefix}_DURABILITY"] = "bucket"
            env[f"{prefix}_DEPLOY_POLL_S"] = "1"
            if idle_s is not None and f"{prefix}_IDLE_EVICT_S" not in env:
                env[f"{prefix}_IDLE_EVICT_S"] = str(idle_s)
            if runtime == "cello":
                # Upstream 0.6.3 does not recognize an operator token setting.
                operator_token = secrets.token_hex(24)
                env["CELLO_OPERATOR_TOKEN"] = operator_token
                if "CELLO_ESBUILD" in os.environ:
                    env["CELLO_ESBUILD"] = os.environ["CELLO_ESBUILD"]
            deploy_env = dict(env, **{f"{prefix}_NODE": "bench", f"{prefix}_WATCH": str(home / "watch")})
            common = ["--bucket", spec, "--endpoint", endpoint, "--region", region]
            with open(home / "deploy.log", "w") as deploy_log:
                subprocess.run([binary, "deploy", str(app)] + common, env=deploy_env,
                               stdout=deploy_log, stderr=subprocess.STDOUT,
                               check=True, timeout=_DEPLOY_TIMEOUT_S)

            def node_spec(i, public, private, node_dir):
                addr = f"127.0.0.1:{private}"
                argv = [binary] + common + ["--listen", f"127.0.0.1:{public}",
                                            "--internal-listen", addr, "--advertise", addr]
                return argv, dict(env, **{f"{prefix}_NODE": f"bench-{i}", f"{prefix}_WATCH": str(node_dir)})

        nodes = []
        for i, (public, private) in enumerate(zip(public_ports, private_ports)):
            node_dir = home / f"node-{i}"
            node_dir.mkdir()
            argv, node_env = node_spec(i, public, private, node_dir)
            proc = stack.enter_context(process(argv, home / f"node-{i}.log", env=node_env))
            nodes.append((i, public, private, proc))

        for i, public, private, proc in nodes:
            log = home / f"node-{i}.log"

            def node_ready(i=i, public=public, private=private, proc=proc, log=log):
                if proc.poll() is not None:
                    raise RuntimeError(f"{runtime} node {i} exited; see {log}")
                if runtime == "workerd":
                    _check_workerd_ready(private)
                _check_app_serving(public)

            wait_until(node_ready, timeout=_NODE_READY_TIMEOUT_S)

        yield Cluster(runtime, public_ports, private_ports, operator_token)
