// Long-lived SSE disconnect probe (see README): 1 s ticks, up to 60.
// Reads tick0, then destroys the socket two ways (FIN-then-close vs RST),
// with the compat flag off (2026-01-01) and on (2026-11-18). Records the
// full per-write log, writer.closed, the signal, and handler end.
// Usage: node probe-long.mjs   (writes observed-long.json)

import { execFileSync, spawn } from "node:child_process";
import { readFileSync } from "node:fs";
import { createConnection } from "node:net";
import { readFile, writeFile } from "node:fs/promises";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";

const here = dirname(fileURLToPath(import.meta.url));
const diffDir = resolve(here, "../..");
const platform = { linux: "linux", darwin: "darwin", win32: "windows" }[process.platform];
const arch = process.arch === "x64" ? "64" : process.arch;
const workerdBin = join(diffDir, `node_modules/@cloudflare/workerd-${platform}-${arch}/bin/workerd`);

const pinned = JSON.parse(readFileSync(join(diffDir, "package.json"), "utf8")).dependencies.workerd;
// Recent builds print two lines (`workerd YYYY-MM-DD`, then `v8 ...`);
// the transcript records the first line (same split as runner.mjs).
const reported = execFileSync(workerdBin, ["--version"], { encoding: "utf8" }).trim().split(/\r?\n/, 1)[0];
if (!reported.endsWith(pinned.slice(2, 6) + "-" + pinned.slice(6, 8) + "-" + pinned.slice(8, 10))) {
  console.error(`pinned workerd is ${pinned}, binary reports "${reported}"`);
  process.exit(2);
}

const boot = (config) =>
  new Promise((resolve, reject) => {
    const child = spawn(
      workerdBin,
      ["serve", config, "-s", "http=127.0.0.1:0", "--control-fd", "3", "--experimental"],
      { cwd: here, stdio: ["ignore", "ignore", "pipe", "pipe"] },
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
          resolve({ addr: `127.0.0.1:${event.port}`, stop: () => child.kill("SIGKILL") });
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

async function longCase(addr, how) {
  const [host, port] = [addr.split(":")[0], Number(addr.split(":")[1])];
  const socket = createConnection({ host, port });
  await new Promise((resolve, reject) => {
    socket.on("connect", resolve);
    socket.on("error", reject);
  });
  const dispatchedAt = Date.now();
  socket.write(`GET /run-long HTTP/1.1\r\nHost: ${addr}\r\nConnection: close\r\n\r\n`);
  // Read the first chunk like a live client, then go away: FIN closes
  // gracefully first (a browser shutting down), RST just kills it.
  const destroyedAt = await new Promise((resolve, reject) => {
    let received = Buffer.alloc(0);
    const timer = setTimeout(() => reject(new Error("no tick0 within 30 s")), 30000);
    socket.on("data", (chunk) => {
      received = Buffer.concat([received, chunk]);
      if (received.includes("tick0")) {
        clearTimeout(timer);
        if (how === "fin") {
          socket.end();
          setTimeout(() => {
            const at = Date.now();
            socket.destroy();
            resolve(at);
          }, 200);
        } else {
          // An RST, not a FIN: resetAndDestroy sends the transport
          // condition the case label claims.
          const at = Date.now();
          socket.resetAndDestroy();
          resolve(at);
        }
      }
    });
    socket.on("error", () => {});
  });
  const finishStart = Date.now();
  for (;;) {
    const current = JSON.parse(await get(addr, "/state"));
    if (current.long.done) {
      return {
        dispatchedToDisconnectMs: destroyedAt - dispatchedAt,
        afterDisconnectMs: Date.now() - destroyedAt,
        ...current.long,
      };
    }
    if (Date.now() - finishStart > 75000) {
      return {
        dispatchedToDisconnectMs: destroyedAt - dispatchedAt,
        afterDisconnectMs: "TIMEOUT",
        ...current.long,
      };
    }
    await new Promise((r) => setTimeout(r, 500));
  }
}

const out = { workerd: reported, pinned, cases: {} };
for (const [date, wrangler] of [["2026-01-01", "wrangler-long-old.json"], ["2026-11-18", "wrangler-long-new.json"]]) {
  const node = await boot(wrangler);
  try {
    for (const how of ["fin", "rst"]) {
      await get(node.addr, "/reset");
      out.cases[`${how}@${date}`] = await longCase(node.addr, how);
    }
  } finally {
    node.stop();
  }
}
await writeFile(join(here, "observed-long.json"), JSON.stringify(out, null, 2) + "\n");
console.log(JSON.stringify(out, null, 2));
