// Client-disconnect ground truth against the pinned workerd.
//
// A handler is left awaiting each kind of work with no waitUntil, the
// harness destroys the client socket mid-flight (the closest a script gets
// to a browser going away), and /state (or /events) on a second connection
// records what the invocation did afterwards: did the awaited promise
// settle normally or reject, did code after it run, did request.signal
// fire, and did the invocation stay alive until the handler finished.
//
// Usage: node probe.mjs   (writes observed.json)
// The workerd binary is the platform package tools/workerd-diff's
// package.json pins; the run refuses to proceed on any other version.

import { spawn, execFileSync } from "node:child_process";
import { createServer } from "node:http";
import { createConnection } from "node:net";
import { readFile, writeFile, mkdtemp, rm, copyFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";

const here = dirname(fileURLToPath(import.meta.url));
const diffDir = resolve(here, "../..");
const platform = { linux: "linux", darwin: "darwin", win32: "windows" }[process.platform];
const arch = process.arch === "x64" ? "64" : process.arch;
const workerdBin = join(diffDir, `node_modules/@cloudflare/workerd-${platform}-${arch}/bin/workerd`);

const pinned = JSON.parse(await readFile(join(diffDir, "package.json"), "utf8")).dependencies.workerd;
// Recent builds print two lines (`workerd YYYY-MM-DD`, then `v8 ...`);
// the transcript records the first line (same split as runner.mjs).
const reported = execFileSync(workerdBin, ["--version"], { encoding: "utf8" }).trim().split(/\r?\n/, 1)[0];
if (!reported.endsWith(pinned.slice(2, 6) + "-" + pinned.slice(6, 8) + "-" + pinned.slice(8, 10))) {
  console.error(`pinned workerd is ${pinned}, binary reports "${reported}"`);
  process.exit(2);
}

const boot = (dir, config) =>
  new Promise((resolve, reject) => {
    const child = spawn(
      workerdBin,
      ["serve", config, "-s", "http=127.0.0.1:0", "--control-fd", "3", "--experimental"],
      { cwd: dir, stdio: ["ignore", "ignore", "pipe", "pipe"] },
    );
    let stderr = "";
    child.stderr.setEncoding("utf8").on("data", (c) => (stderr += c));
    let buf = "";
    const deadline = setTimeout(() => reject(new Error(`boot timeout for ${config}:\n${stderr}`)), 120000);
    child.stdio[3].setEncoding("utf8").on("data", (chunk) => {
      const lines = (buf + chunk).split("\n");
      buf = lines.pop();
      for (const line of lines) {
        const event = JSON.parse(line);
        if (event.event === "listen" && event.socket === "http") {
          clearTimeout(deadline);
          resolve({
            addr: `127.0.0.1:${event.port}`,
            stop: () => {
              child.kill("SIGKILL");
            },
          });
        }
      }
    });
    child.on("error", reject);
    child.on("exit", (code) => reject(new Error(`${config} exited ${code}:\n${stderr}`)));
  });

const get = (addr, path, timeout = 30000) =>
  new Promise((resolve, reject) => {
    const [host, port] = [addr.split(":")[0], Number(addr.split(":")[1])];
    const socket = createConnection({ host, port });
    const chunks = [];
    const timer = setTimeout(() => {
      socket.destroy();
      reject(new Error(`GET ${path}: no response within ${timeout} ms`));
    }, timeout);
    socket.on("data", (chunk) => chunks.push(chunk));
    socket.on("error", (error) => {
      clearTimeout(timer);
      reject(error);
    });
    socket.on("end", () => {
      clearTimeout(timer);
      resolve(Buffer.concat(chunks).toString().split("\r\n\r\n").slice(1).join("\r\n\r\n"));
    });
    socket.on("connect", () =>
      socket.write(`GET ${path} HTTP/1.1\r\nHost: ${addr}\r\nConnection: close\r\n\r\n`),
    );
  });

// Hold a request open, destroy its socket mid-flight, and report the
// invocation's observable state once `finished` holds (or time out).
async function disconnectCase(addr, path, statePath, inFlight, finished, timeoutMs = 25000) {
  const [host, port] = [addr.split(":")[0], Number(addr.split(":")[1])];
  const socket = createConnection({ host, port });
  await new Promise((resolve, reject) => {
    socket.on("connect", resolve);
    socket.on("error", reject);
  });
  socket.write(`GET ${path} HTTP/1.1\r\nHost: ${addr}\r\nConnection: close\r\n\r\n`);
  socket.on("data", () => {});
  socket.on("error", () => {});
  const state = async () => JSON.parse(await get(addr, statePath));
  const start = Date.now();
  for (;;) {
    if (inFlight(await state())) break;
    if (Date.now() - start > 30000) throw new Error(`${path} never reached in-flight`);
    await new Promise((r) => setTimeout(r, 50));
  }
  // Mid-flight only: destroying after the work already finished would
  // record a vacuous survival. Fail loudly instead.
  if (finished(await state())) throw new Error(path + ' finished before the disconnect; not mid-flight');
  const destroyedAt = Date.now();
  socket.destroy();
  const finishStart = Date.now();
  for (;;) {
    const current = await state();
    if (finished(current)) return { state: current, afterDisconnectMs: Date.now() - destroyedAt };
    if (Date.now() - finishStart > timeoutMs) {
      return { state: current, afterDisconnectMs: "TIMEOUT", timeoutMs };
    }
    await new Promise((r) => setTimeout(r, 100));
  }
}

const transcript = { workerd: reported, pinned, cases: {} };

// Timer, DO RPC, and outgoing fetch share one capnp boot so the helper
// origin (loopback) is fetchable: the instance config names the network
// service with allow = ["private", "public"]. The generated config lives
// in a temp dir (instance configs resolve `embed` paths beside
// themselves), so the repo keeps no build artifacts.
const helper = createServer((req, res) => {
  if (req.url === "/slow") {
    setTimeout(() => {
      res.writeHead(200, { "content-type": "text/plain" });
      res.end("helper-slow-body");
    }, 2500);
  } else {
    res.writeHead(404);
    res.end();
  }
});
await new Promise((r) => helper.listen(0, "127.0.0.1", r));
const helperOrigin = `http://127.0.0.1:${helper.address().port}`;
const sandbox = await mkdtemp(join(tmpdir(), "cello-disconnect-transcript-"));
await copyFile(join(here, "worker-core.js"), join(sandbox, "worker-core.js"));
await copyFile(join(here, "worker-svc.js"), join(sandbox, "worker-svc.js"));
await writeFile(
  join(sandbox, "workerd-core.gen.capnp"),
  (await readFile(join(here, "workerd-core.capnp"), "utf8")).replaceAll("__HELPER__", helperOrigin),
);
try {
  const node = await boot(sandbox, "workerd-core.gen.capnp");
  try {
    await get(node.addr, "/reset");
    for (const [name, path] of [["timer", "/run-timer"], ["rpc", "/run-rpc"], ["fetch", "/run-fetch"]]) {
      const { state, afterDisconnectMs } = await disconnectCase(
        node.addr,
        path,
        "/state",
        (s) => s[name].started,
        (s) => s[name].done,
      );
      transcript.cases[name] = { afterDisconnectMs, ...state[name] };
    }
    const late = await disconnectCase(
      node.addr, "/run-latewait", "/state",
      (s) => s.late.started, (s) => s.late.done && s.late.wuCtx && s.late.wuImported,
    );
    transcript.cases.lateWait = { afterDisconnectMs: late.afterDisconnectMs, ...late.state.late };
    const svcAbort = JSON.parse(await get(node.addr, "/run-svcabort"));
    transcript.cases.svcAbort = svcAbort;
    const oldStream = await streamCase(node.addr, "?gap=5000&n=3", (s) => s.laps >= 2);
    transcript.cases.stream = { afterDisconnectMs: oldStream.afterDisconnectMs, ...oldStream.state };
  } finally {
    node.stop();
  }

// Streaming case: hold the response open, read the first chunk like a live
// client, then destroy the socket mid-stream. What the runtime does next
// — finishing the remaining small writes into the void, or firing the
// abort signal — is the observable state.
async function streamCase(addr, query, finished) {
  const [host, port] = [addr.split(":")[0], Number(addr.split(":")[1])];
  const socket = createConnection({ host, port });
  await new Promise((resolve, reject) => {
    socket.on("connect", resolve);
    socket.on("error", reject);
  });
  const dispatchedAt = Date.now();
  socket.write(`GET /run-stream${query} HTTP/1.1\r\nHost: ${addr}\r\nConnection: close\r\n\r\n`);
  socket.on("data", () => {});
  socket.on("error", () => {});
  // Fixed offset: the stream runs several seconds either way, so +1500 ms
  // lands provably mid-stream without depending on chunk timing.
  await new Promise((r) => setTimeout(r, 1500));
  socket.destroy();
  const destroyedAt = Date.now();
  const dispatchedToDisconnectMs = destroyedAt - dispatchedAt;
  const state = async () => JSON.parse(await get(addr, "/state"));
  const finishStart = Date.now();
  for (;;) {
    const current = await state();
    if (finished(current.stream)) {
      return {
        state: current.stream,
        dispatchedToDisconnectMs,
        afterDisconnectMs: Date.now() - destroyedAt,
      };
    }
    if (Date.now() - finishStart > 25000) {
      return { state: current.stream, dispatchedToDisconnectMs, afterDisconnectMs: "TIMEOUT" };
    }
    await new Promise((r) => setTimeout(r, 100));
  }
}

  // The same core worker with the compatibility flag on
  // (compatibilityDate 2026-11-18 >= the 2026-11-17 default-on date):
  // the incoming abort signal fires once the dead socket is noticed,
  // while every await still settles normally.
  await writeFile(
    join(sandbox, "workerd-flag.gen.capnp"),
    (await readFile(join(here, "workerd-core.capnp"), "utf8"))
      .replaceAll("__HELPER__", helperOrigin)
      .replaceAll("2026-11-01", "2026-11-18"),
  );
  const flagged = await boot(sandbox, "workerd-flag.gen.capnp");
  try {
    await get(flagged.addr, "/reset");
    const timerFlag = await disconnectCase(
      flagged.addr, "/run-timer", "/state",
      (s) => s.timer.started, (s) => s.timer.done,
    );
    const svcAbortFlag = JSON.parse(await get(flagged.addr, "/run-svcabort"));
    const streamFlag = await streamCase(flagged.addr, "?gap=200&n=25", (s) => s.signalFired);
    transcript.signalGated = {
      compatibilityDate: "2026-11-18",
      flag: "enable_request_signal",
      timer: { afterDisconnectMs: timerFlag.afterDisconnectMs, ...timerFlag.state.timer },
      stream: { afterDisconnectMs: streamFlag.afterDisconnectMs, ...streamFlag.state },
      svcAbort: svcAbortFlag,
    };
  } finally {
    flagged.stop();
  }

  // D1: local `serve` serializes the /state poll behind the batch loop, so
  // the disconnect lands by timing. The loop runs ~20-25 s on this hardware; destroying the
  // socket 1500 ms after dispatch lands provably mid-loop (lap-5000
  // lands at ~+6 s, lap-10000 at ~+12 s), and the final state shows whether
  // every batch still committed.
  const d1 = await boot(here, "wrangler-d1.json");
  try {
    const [host, port] = [d1.addr.split(":")[0], Number(d1.addr.split(":")[1])];
    const socket = createConnection({ host, port });
    await new Promise((resolve, reject) => {
      socket.on("connect", resolve);
      socket.on("error", reject);
    });
    const dispatchedAt = Date.now();
    socket.write(`GET /run-d1 HTTP/1.1\r\nHost: ${d1.addr}\r\nConnection: close\r\n\r\n`);
    socket.on("data", () => {});
    socket.on("error", () => {});
    await new Promise((r) => setTimeout(r, 1500));
    socket.destroy();
    const destroyedAt = Date.now() - dispatchedAt;
    let final;
    const finishStart = Date.now();
    for (;;) {
      const remaining = 60000 - (Date.now() - finishStart);
      if (remaining <= 0) break;
      // The poll queues behind the batch loop; bound the wait by the
      // remaining overall budget instead of the default request timeout.
      final = JSON.parse(await get(d1.addr, "/state", Math.min(90000, remaining + 10000)));
      if (final.d1.done) break;
      await new Promise((r) => setTimeout(r, 100));
    }
    // Survival only counts mid-loop: require a lap well after the
    // disconnect, so a loop that finished first cannot pass. The base
    // is the worker-side run-start instant; entry delay compares it with
    // the probe-side dispatch instant (same machine, shared clock).
    const base = final.log.length ? final.log[0][1] : 0;
    const postLaps = final.log.filter(([name, at]) => name !== 'run-start' && at - base > destroyedAt + 2000);
    if (postLaps.length === 0) throw new Error('D1 loop did not span the disconnect; no mid-flight evidence');
    const lapLog = final.log.map(([name, at]) => [name, at - base]);
    transcript.cases.d1 = {
      dispatchedToDisconnectMs: destroyedAt,
      handlerEntryDelayMs: base - dispatchedAt,
      ...final.d1,
      lapLog,
    };
  } finally {
    d1.stop();
  }

  // Durable Object handler awaiting a timer: disconnect 1 s into a 5 s
  // sleep, then sample the object's own event log.
  const door = await boot(here, "wrangler-do.json");
  try {
    await get(door.addr, "/reset");
    const [host, port] = [door.addr.split(":")[0], Number(door.addr.split(":")[1])];
    const socket = createConnection({ host, port });
    await new Promise((resolve, reject) => {
      socket.on("connect", resolve);
      socket.on("error", reject);
    });
    socket.write(`GET /timer HTTP/1.1\r\nHost: ${door.addr}\r\nConnection: close\r\n\r\n`);
    socket.on("data", () => {});
    socket.on("error", () => {});
    await new Promise((r) => setTimeout(r, 1000));
    // Mid-flight only: the 5 s sleep must still be pending here.
    if ((JSON.parse(await get(door.addr, '/events'))).some((entry) => String(entry).startsWith('do-after'))) throw new Error('DO sleep finished before the disconnect; not mid-flight');
    socket.destroy();
    const destroyedAt = Date.now();
    let events = [];
    const finishStart = Date.now();
    for (;;) {
      events = JSON.parse(await get(door.addr, "/events"));
      if (events.some((entry) => String(entry).startsWith("do-after"))) break;
      if (Date.now() - finishStart > 25000) break;
      await new Promise((r) => setTimeout(r, 200));
    }
    transcript.cases.doTimer = { afterDisconnectMs: Date.now() - destroyedAt, events };
  } finally {
    door.stop();
  }
} finally {
  helper.close();
  await rm(sandbox, { recursive: true, force: true });
}

await writeFile(join(here, "observed.json"), JSON.stringify(transcript, null, 2) + "\n");
console.log(JSON.stringify(transcript, null, 2));
