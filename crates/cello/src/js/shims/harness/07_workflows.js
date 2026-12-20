// ---- Workflows ----------------------------------------------------------
// A workflow instance is one cell of the runtime-supplied `__Workflow` class,
// named `<workflow_name>/<instance_id>` through getByName, so it inherits
// ownership, fencing, LTX replication and the output gate from the cell it
// already is. Execution is replay: `run()` re-executes from the top on every
// resume and only steps are memoized, in `ctx.storage` KV under `__wf.*`.
// This half is the server; `__makeWorkflow` below is the client the binding
// hands to a Worker. The public contract is in docs/cloudflare-compat.md.

// Upstream's limit for a step return, an event payload, and the params. The
// error is distinct and names the step, because "too large" and "the isolate
// died" must not read the same (the D1 row-cap precedent).
const __WF_VALUE_CAP = 1 << 20;
// Workflow names, instance ids, and event types all share this charset.
// `/` is outside it, which is what makes the `<name>/<id>` cell-name join
// unambiguous.
const __WF_NAME_RE = /^[a-zA-Z0-9_][a-zA-Z0-9-_]*$/;
const __wfError = (message) => new Error("WORKFLOW_ERROR: " + message);
// The suspension primitive: a blocked step returns a promise that never
// settles in this invocation, so user code simply stops progressing. A
// sentinel thrown through user code was rejected because `Promise.all` in
// `run()` would observe it as a rejection and user try/catch would eat it.
const __wfNever = new Promise(() => {});
const __wfTerminal = (status) =>
  status === "complete" || status === "errored" || status === "terminated";
// Upstream's hard bounds: 10,000 retries per step, 365 days for any sleep or
// event wait, one second under a waitForEvent timeout. Enforced loudly at the
// call site -- a config outside them would otherwise misbehave only after
// the instance is minutes or days into its run.
const __WF_RETRY_LIMIT_CAP = 10000;
const __WF_STEP_NAME_LIMIT = 256;
const __WF_MAX_WAIT_MS = 365 * 86400000;
const __WF_MIN_EVENT_TIMEOUT_MS = 1000;
// Cello has no account plans, so it exposes the larger published retention
// ceiling as one stable application limit. Both an omitted policy and an
// omitted member of a partial policy use this value.
const __WF_RETENTION_MAX_MS = 30 * 86400000;
const __WF_LOCATION_HINTS = new Set([
  "wnam", "enam", "sam", "weur", "eeur", "apac", "apac-ne", "apac-se",
  "oc", "afr", "me",
]);
// How long run() can stay pending on non-step work while no step runs and
// none is blocked before the instance fails. Upstream permits un-stepped
// awaits between steps (they are merely non-durable), so erroring at the
// first quiescent macrotask would kill any run() whose external await
// outlives one turn of the loop. Sixty seconds is long enough for any
// sane un-stepped await and short enough that a truly never-settling
// promise fails the instance instead of wedging the alarm handler.
const __WF_STALL_GRACE_MS = 60000;
const __WF_UNITS = {
  second: 1000,
  minute: 60000,
  hour: 3600000,
  day: 86400000,
  week: 604800000,
  // Upstream does not document its month/year arithmetic; fixed 30/365-day
  // units are used so one expression cannot mean two durations depending on
  // when it runs.
  month: 30 * 86400000,
  year: 365 * 86400000,
};
const __wfDuration = (value, what) => {
  if (typeof value === "number" && Number.isFinite(value) && value >= 0) return value;
  if (typeof value !== "string") {
    throw __wfError(
      `invalid duration for ${what}: ${JSON.stringify(value)}; use milliseconds ` +
        'or "<n> <second|minute|hour|day|week|month|year>[s]"',
    );
  }
  const match = /^\s*(\d+(?:\.\d+)?)\s+(second|minute|hour|day|week|month|year)s?\s*$/
    .exec(value);
  if (!match) {
    throw __wfError(
      `invalid duration for ${what}: ${JSON.stringify(value)}; use milliseconds ` +
        'or "<n> <second|minute|hour|day|week|month|year>[s]"',
    );
  }
  return Number(match[1]) * __WF_UNITS[match[2]];
};
const __wfRetentionDuration = (value, what) => {
  const durationMs = __wfDuration(value, what);
  if (durationMs > __WF_RETENTION_MAX_MS) {
    throw __wfError(
      `${what} is ${durationMs} ms, above cello's 30-day retention limit`,
    );
  }
  return durationMs;
};
const __wfOwnObject = (value) =>
  value !== null && typeof value === "object" && !Array.isArray(value);
const __wfUnknownKey = (value, allowed) =>
  Object.keys(value).find((key) => !allowed.includes(key));
const __wfStepName = (name) => {
  // The pinned workers-sdk validator has no minimum length. An empty name is
  // therefore valid, although rejecting it looks safer at first glance. A
  // non-empty check made cello reject Worker code that the upstream runtime
  // accepts, so keep only the upstream length and control-character bounds.
  if (
    typeof name !== "string" || name.length > __WF_STEP_NAME_LIMIT ||
    /[\x00-\x1f]/.test(name)
  ) {
    throw __wfError(
      `invalid step name ${JSON.stringify(name)}: use at most ` +
        `${__WF_STEP_NAME_LIMIT} characters and no control characters`,
    );
  }
};
const __wfEventType = (type) => {
  if (typeof type !== "string" || type.length > 100 || !__WF_NAME_RE.test(type)) {
    throw __wfError(
      `invalid event type ${JSON.stringify(type)}: use at most 100 letters, ` +
        "digits, hyphens, or underscores",
    );
  }
};
const __wfSleepDuration = (duration, name) => {
  const durationMs = __wfDuration(
    duration,
    `the duration of sleep ${JSON.stringify(name)}`,
  );
  if (durationMs > __WF_MAX_WAIT_MS) {
    throw __wfError(
      `sleep ${JSON.stringify(name)} is ${durationMs} ms, above the upstream ` +
        "limit of 365 days",
    );
  }
  return durationMs;
};
const __wfSleepUntil = (timestamp, name) => {
  const at = timestamp instanceof Date ? timestamp.getTime() : timestamp;
  if (typeof at !== "number" || !Number.isFinite(at)) {
    throw __wfError(
      `invalid sleepUntil timestamp for ${JSON.stringify(name)}: use a Date ` +
        "or a UNIX timestamp in milliseconds",
    );
  }
  const delay = at - Date.now();
  if (delay > __WF_MAX_WAIT_MS) {
    throw __wfError(
      `sleepUntil ${JSON.stringify(name)} is ${delay} ms away, above the ` +
        "upstream limit of 365 days",
    );
  }
  return at;
};
const __wfWaitOptions = (options, name) => {
  if (!__wfOwnObject(options)) {
    throw __wfError(`invalid waitForEvent options for ${JSON.stringify(name)}`);
  }
  __wfEventType(options.type);
  const timeout = options.timeout ?? "24 hours";
  const timeoutMs = __wfDuration(
    timeout,
    `the timeout of waitForEvent ${JSON.stringify(name)}`,
  );
  if (timeoutMs < __WF_MIN_EVENT_TIMEOUT_MS || timeoutMs > __WF_MAX_WAIT_MS) {
    throw __wfError(
      `the timeout of waitForEvent ${JSON.stringify(name)} is ${timeoutMs} ms; ` +
        "upstream allows 1 second to 365 days",
    );
  }
  return { type: options.type, timeout, timeoutMs };
};
const __wfEventOptions = (options) => {
  if (!__wfOwnObject(options)) {
    throw __wfError("sendEvent() needs an event object");
  }
  __wfEventType(options.type);
  if (options.payload !== undefined) __wfCheckValue(options.payload, "the event payload");
  return { type: options.type, payload: options.payload };
};
const __wfRetentionOptions = (retention, what) => {
  if (retention === undefined) {
    return {
      successMs: __WF_RETENTION_MAX_MS,
      errorMs: __WF_RETENTION_MAX_MS,
    };
  }
  if (!__wfOwnObject(retention)) {
    throw __wfError(`${what} option retention must be an object`);
  }
  const unknown = __wfUnknownKey(retention, ["successRetention", "errorRetention"]);
  if (unknown !== undefined) {
    throw __wfError(
      `${what} option retention has an unknown field ${JSON.stringify(unknown)}`,
    );
  }
  return {
    successMs: retention.successRetention === undefined
      ? __WF_RETENTION_MAX_MS
      : __wfRetentionDuration(
        retention.successRetention,
        `${what} successRetention`,
      ),
    errorMs: retention.errorRetention === undefined
      ? __WF_RETENTION_MAX_MS
      : __wfRetentionDuration(retention.errorRetention, `${what} errorRetention`),
  };
};
const __wfLocationHint = (hint, what) => {
  if (hint !== undefined && !__WF_LOCATION_HINTS.has(hint)) {
    throw __wfError(
      `${what} has invalid locationHint ${JSON.stringify(hint)}`,
    );
  }
  return hint;
};
const __wfRestartOptions = (options) => {
  if (options === undefined) return {};
  if (!__wfOwnObject(options)) {
    throw __wfError("restart() options must be an object");
  }
  const unknown = __wfUnknownKey(options, ["from"]);
  if (unknown !== undefined) {
    throw __wfError(`restart() has an unknown option ${JSON.stringify(unknown)}`);
  }
  if (options.from === undefined) return {};
  const from = options.from;
  if (!__wfOwnObject(from)) {
    throw __wfError("restart() option from must be an object");
  }
  const fromUnknown = __wfUnknownKey(from, ["name", "count", "type"]);
  if (fromUnknown !== undefined) {
    throw __wfError(
      `restart() option from has an unknown field ${JSON.stringify(fromUnknown)}`,
    );
  }
  __wfStepName(from.name);
  const count = from.count ?? 1;
  if (!Number.isInteger(count) || count < 1) {
    throw __wfError("restart() option from.count must be a positive integer");
  }
  const type = from.type ?? "do";
  if (!["do", "sleep", "waitForEvent"].includes(type)) {
    throw __wfError(
      'restart() option from.type must be "do", "sleep", or "waitForEvent"',
    );
  }
  return { from: { name: from.name, count, type } };
};
const __wfStepConfig = (config, name) => {
  if (!__wfOwnObject(config)) {
    throw __wfError(`invalid config for step ${JSON.stringify(name)}: use an object`);
  }
  let unknown = __wfUnknownKey(config, ["retries", "timeout", "sensitive"]);
  if (unknown !== undefined) {
    throw __wfError(
      `invalid config for step ${JSON.stringify(name)}: unknown option ` +
        JSON.stringify(unknown),
    );
  }
  const retries = config.retries;
  if (retries !== undefined) {
    if (!__wfOwnObject(retries)) {
      throw __wfError(`invalid retries config for step ${JSON.stringify(name)}`);
    }
    unknown = __wfUnknownKey(retries, ["limit", "delay", "backoff"]);
    if (unknown !== undefined) {
      throw __wfError(
        `invalid retries config for step ${JSON.stringify(name)}: unknown option ` +
          JSON.stringify(unknown),
      );
    }
    if (
      typeof retries.limit !== "number" || !Number.isFinite(retries.limit) ||
      retries.limit < 0
    ) {
      throw __wfError(
        `invalid retries config for step ${JSON.stringify(name)}: ` +
          "limit must be a non-negative number",
      );
    }
    if (retries.limit > __WF_RETRY_LIMIT_CAP) {
      throw __wfError(
        `invalid retries config for step ${JSON.stringify(name)}: limit is above ` +
          String(__WF_RETRY_LIMIT_CAP),
      );
    }
    if (typeof retries.delay !== "function") {
      __wfDuration(retries.delay, `the retries config delay of step ${JSON.stringify(name)}`);
    }
    if (
      retries.backoff !== undefined &&
      !["constant", "linear", "exponential"].includes(retries.backoff)
    ) {
      throw __wfError(
        `invalid retries config for step ${JSON.stringify(name)}: ` +
          "backoff must be constant, linear, or exponential",
      );
    }
  }
  if (config.timeout !== undefined) {
    const timeout = __wfDuration(
      config.timeout,
      `the config timeout of step ${JSON.stringify(name)}`,
    );
    if (timeout === 0) {
      throw __wfError(
        `invalid config timeout for step ${JSON.stringify(name)}: use a value above zero`,
      );
    }
  }
  if (config.sensitive !== undefined && config.sensitive !== "output") {
    throw __wfError(
      `invalid config sensitive value for step ${JSON.stringify(name)}: use "output"`,
    );
  }
  return {
    ...config,
    ...(retries === undefined ? {} : { retries: { ...retries } }),
  };
};
// Serialization is checked with the same encoder storage and RPC use, so a
// value that passes here cannot fail later at the isolate boundary. The
// thrown errors are permanent: retrying cannot make a value cloneable or
// shrink it.
const __wfEncodeValue = (value, what) => {
  try {
    return __scEncodeStrict(value);
  } catch (error) {
    const failure = __wfError(
      `${what} is not serializable: ${String(error && error.message || error)}. ` +
        "It must survive structured clone; a ReadableStream return is not implemented in cello.",
    );
    failure.__wfPermanent = true;
    throw failure;
  }
};
const __wfCheckEncodedValue = (bytes, what) => {
  if (bytes.byteLength > __WF_VALUE_CAP) {
    const failure = __wfError(
      `${what} is ${bytes.byteLength} bytes, above the 1 MiB limit; ` +
        "store large output externally and return a reference",
    );
    failure.__wfPermanent = true;
    throw failure;
  }
};
const __wfCheckValue = (value, what) =>
  __wfCheckEncodedValue(__wfEncodeValue(value, what), what);
const __wfErrorRecord = (error) => ({
  name: String(error && error.name || "Error"),
  message: String(error && error.message || error),
});
// A permanently failed step rejects on every replay, so user try/catch
// around step.do keeps working after a resume, not only on the attempt that
// failed live.
const __wfReviveError = (record) => {
  const error = new Error(record.message);
  error.name = record.name;
  return error;
};
const __wfLedgerPrefix = (generation) => `__wf.${generation}.`;
const __wfEventPrefix = (generation) =>
  __wfLedgerPrefix(generation) + "event.";
const __wfEventKey = (generation, sequence) =>
  __wfEventPrefix(generation) + String(sequence).padStart(9, "0");
const __wfRetentionMs = (meta, status) =>
  status === "complete"
    ? (meta.retention?.successMs ?? __WF_RETENTION_MAX_MS)
    : (meta.retention?.errorMs ?? __WF_RETENTION_MAX_MS);
const __wfFinishRetention = (meta, transaction) => {
  meta.endedMs = Date.now();
  meta.expiresMs = meta.endedMs + __wfRetentionMs(meta, meta.status);
  transaction.setAlarm(meta.expiresMs);
};
// A ledger record replays only through the kind of call that wrote it. A
// `do` renamed into a `sleep`, or two calls reordered under one name, would
// otherwise read fields the other kind never wrote and continue on
// undefined -- a deadline of NaN, a value of nothing -- instead of failing.
const __wfKindCheck = (record, kind, name) => {
  if (record === undefined || record.kind === kind) return record;
  const failure = __wfError(
    `step ${JSON.stringify(name)} replays as ${kind} but its ledger record ` +
      `was written by ${record.kind}; a step keeps one kind across replays`,
  );
  failure.__wfPermanent = true;
  throw failure;
};
// Each step callback runs under an async-context frame naming its step (the
// same CPED-backed frame __ctxRun uses, so it survives the callback's
// awaits). A step started inside another step's callback would wedge
// quiescence: the outer callback cannot settle while it awaits the blocked
// inner step, so `running` never reaches zero and the instance can neither
// suspend nor finish. The frame is what lets the inner call refuse loudly
// at the nesting site instead.
const __wfStepKey = Symbol("cello.wfStep");
const __wfEnclosingStep = () => {
  const frame = __als_get();
  return frame === undefined ? undefined : frame.get(__wfStepKey);
};
const __wfEnterStep = (name, fn) => {
  const prior = __als_get();
  const frame = new Map(prior);
  frame.set(__wfStepKey, name);
  __als_set(frame);
  try {
    return fn();
  } finally {
    __als_set(prior);
  }
};

// Race an attempt against its deadline. The abandoned callback keeps
// running -- there is no cancellation to send it -- but its result is
// discarded and the timeout counts as a failed attempt, as upstream.
const __wfTimeout = (promise, ms, name, attempt) =>
  new Promise((resolve, reject) => {
    const timer = setTimeout(
      () =>
        reject(new Error(
          `step ${JSON.stringify(name)} timed out after ${ms} ms (attempt ${attempt})`,
        )),
      ms,
    );
    promise.then(
      (value) => { clearTimeout(timer); resolve(value); },
      (error) => { clearTimeout(timer); reject(error); },
    );
  });

// Storage failures belong to the engine even when workflow code catches the
// rejected step promise. Record them outside the Error object, so user code
// cannot suppress a retry or forge one by returning a marked exception.
const __wfTrackStorageFailures = (storage, driver) => {
  const tracked = Object.create(storage);
  for (const name of ["get", "put", "transactionSync"]) {
    Object.defineProperty(tracked, name, {
      value(...args) {
        try {
          const result = storage[name](...args);
          if (result !== null && typeof result === "object" &&
            typeof result.then === "function") {
            return result.catch((error) => {
              driver.storageFailure ??= error;
              throw error;
            });
          }
          return result;
        } catch (error) {
          driver.storageFailure ??= error;
          throw error;
        }
      },
    });
  }
  return tracked;
};

// The WorkflowStep the driver hands to run(). Each method resolves its step
// record by (name, occurrence count) -- the count is assigned synchronously
// at call time, so `Promise.all` of two same-named steps gets deterministic
// distinct keys in call order, and a repeated name in a loop cannot collide.
const __wfMakeStep = (driver) => {
  const storage = driver.storage;
  // The shared step frame. `body` resolves to {value} or {block: at, kind};
  // a blocked step leaves its promise unsettled forever in this invocation.
  // The running counter covers the whole body, ledger reads included, so
  // quiescence cannot fire between a step's read and its decision.
  const frame = (name, body) => {
    // A stale replay -- one whose invocation already suspended -- can wake
    // later if user code raced a step against an un-stepped await. It goes
    // quiet instead of executing an attempt beside the fresh replay.
    if (driver.finished) return __wfNever;
    const enclosing = __wfEnclosingStep();
    if (enclosing !== undefined) {
      const failure = __wfError(
        `step ${JSON.stringify(name)} cannot start inside the callback of ` +
          `step ${JSON.stringify(enclosing)}; a step callback must not use ` +
          "the step API",
      );
      failure.__wfPermanent = true;
      return Promise.reject(failure);
    }
    const count = (driver.counts.get(name) ?? 0) + 1;
    driver.counts.set(name, count);
    const ordinal = ++driver.ordinal;
    const key = driver.ledgerPrefix + `step.${count}.${name}`;
    // Step activity restarts the stall clock: a pending grace timer was
    // armed against a run() that looked stuck, and this call is progress.
    driver.clearStall();
    driver.running += 1;
    return new Promise((resolve, reject) => {
      (async () => {
        const meta = await storage.get("__wf.meta");
        if (
          meta === undefined || meta.generation !== driver.generation ||
          __wfTerminal(meta.status) || meta.status === "paused" ||
          meta.status === "waitingForPause"
        ) {
          return { pause: true };
        }
        return await body(key, count, ordinal);
      })().then(
        (result) => {
          driver.running -= 1;
          driver.clearStall();
          if (result.pause === true) {
            driver.pauseRequested = true;
            driver.check();
            return;
          }
          if (result.block !== undefined) {
            if (!driver.finished) {
              driver.blocked.push({ at: result.block, kind: result.kind });
            }
            driver.check();
            return;
          }
          driver.check();
          resolve(result.value);
        },
        (error) => {
          driver.running -= 1;
          driver.clearStall();
          driver.check();
          reject(error);
        },
      );
    });
  };
  const doStep = (name, configOrCallback, callbackOrRollback, maybeRollback) => {
    const hasConfig = typeof configOrCallback !== "function";
    let config = hasConfig ? (configOrCallback ?? {}) : {};
    const callback = hasConfig ? callbackOrRollback : configOrCallback;
    const rollback = hasConfig ? maybeRollback : callbackOrRollback;
    try {
      __wfStepName(name);
      config = __wfStepConfig(config, name);
    } catch (error) {
      return Promise.reject(error);
    }
    if (rollback !== undefined) {
      return Promise.reject(__wfError(
        "step rollbackOptions are not implemented in cello; remove the rollback handler",
      ));
    }
    if (config.sensitive !== undefined) {
      return Promise.reject(__wfError(
        "sensitive step output is not implemented in cello; remove `sensitive`",
      ));
    }
    if (typeof callback !== "function") {
      return Promise.reject(__wfError("step.do needs a callback function"));
    }
    return frame(name, async (key, count, ordinal) => {
      const record = __wfKindCheck(await storage.get(key), "do", name);
      if (record !== undefined && record.status === "completed") {
        return { value: record.value };
      }
      if (record !== undefined && record.status === "failed") {
        throw __wfReviveError(record.error);
      }
      // A pending retry whose backoff has not elapsed blocks without
      // executing; the deadline was persisted when the attempt failed, so a
      // replay cannot reset the backoff.
      if (record !== undefined && record.nextAt > Date.now()) {
        return { block: record.nextAt, kind: "retry" };
      }
      const attempt = (record === undefined ? 0 : record.attempt) + 1;
      const historyOrdinal = record?.ordinal ?? ordinal;
      const retries = config.retries ??
        { limit: 5, delay: 10000, backoff: "exponential" };
      const timeout = config.timeout ?? "10 minutes";
      const timeoutMs = __wfDuration(
        timeout,
        `the timeout of step ${JSON.stringify(name)}`,
      );
      // Upstream omits a dynamic delay from the step context. Copying the
      // config verbatim would expose the callback to itself as retry policy,
      // while callers expect only the serializable limit and backoff fields.
      const contextRetries = typeof retries.delay === "function"
        ? { limit: retries.limit, ...(retries.backoff === undefined
          ? {}
          : { backoff: retries.backoff }) }
        : retries;
      const context = {
        step: { name, count },
        attempt,
        config: { retries: contextRetries, timeout },
      };
      try {
        // Persist the history entry before the callback starts. A concurrent
        // selected restart can therefore name an in-flight occurrence, and
        // its new generation fences the callback's eventual old-ledger write.
        await storage.put(key, {
          kind: "do",
          status: "running",
          attempt: attempt - 1,
          ordinal: historyOrdinal,
        });
        const value = await __wfTimeout(
          __wfEnterStep(name, async () => callback(context)),
          timeoutMs,
          name,
          attempt,
        );
        if (value !== undefined) {
          __wfCheckValue(value, `the return value of step ${JSON.stringify(name)}`);
        }
        await storage.put(key, {
          kind: "do",
          status: "completed",
          value,
          ordinal: historyOrdinal,
        });
        return { value };
      } catch (error) {
        // NonRetryableError skips retries by contract; a value-cap or
        // serialization failure is marked permanent above because another
        // attempt returns the same value.
        const permanent = error instanceof NonRetryableError ||
          (error !== null && typeof error === "object" &&
            (error.name === "NonRetryableError" || error.__wfPermanent === true)) ||
          attempt > retries.limit;
        if (permanent) {
          await storage.put(key, {
            kind: "do",
            status: "failed",
            error: __wfErrorRecord(error),
            ordinal: historyOrdinal,
          });
          throw error;
        }
        // Upstream documents the backoff names, not the arithmetic; the
        // simplest reading is used and recorded in the design page. When
        // `retries` is given without `backoff`, cello uses constant -- the
        // documented exponential default is the whole-config-omitted case.
        const dynamic = typeof retries.delay === "function";
        const delay = dynamic
          ? await __wfEnterStep(name, () => retries.delay({ ctx: context, error }))
          : retries.delay;
        const base = __wfDuration(
          delay,
          `the retry delay of step ${JSON.stringify(name)}`,
        );
        // A delay callback replaces the fixed base duration, not the backoff
        // policy. Skipping this factor makes a dynamic exponential or linear
        // policy retry earlier than the same policy with a fixed base.
        const factor = retries.backoff === "exponential"
          ? 2 ** (attempt - 1)
          : retries.backoff === "linear"
          ? attempt
          : 1;
        const nextAt = Date.now() + base * factor;
        await storage.put(key, {
          kind: "do",
          status: "retrying",
          attempt,
          nextAt,
          ordinal: historyOrdinal,
        });
        return { block: nextAt, kind: "retry" };
      }
    });
  };
  const sleepUntilDeadline = (name, key, ordinal, deadline) => (async () => {
    const record = __wfKindCheck(await storage.get(key), "sleep", name);
    if (record !== undefined && record.status === "completed") {
      return { value: undefined };
    }
    const historyOrdinal = record?.ordinal ?? ordinal;
    let at = record === undefined ? undefined : record.deadline;
    if (at === undefined) {
      // The absolute deadline is computed once and persisted. Recomputing
      // from "now" on replay would extend the sleep by however long the
      // instance was down, so a crash could postpone a deadline forever.
      at = deadline();
      if (at - Date.now() > __WF_MAX_WAIT_MS) {
        throw __wfError(
          `sleep ${JSON.stringify(name)} ends ${at - Date.now()} ms from now, ` +
            "above the upstream limit of 365 days",
        );
      }
      await storage.put(key, {
        kind: "sleep",
        status: "sleeping",
        deadline: at,
        ordinal: historyOrdinal,
      });
    }
    if (at <= Date.now()) {
      await storage.put(key, {
        kind: "sleep",
        status: "completed",
        ordinal: historyOrdinal,
      });
      return { value: undefined };
    }
    return { block: at, kind: "sleep" };
  })();
  return {
    do: doStep,
    sleep: (name, duration) => {
      let durationMs;
      try {
        __wfStepName(name);
        durationMs = __wfSleepDuration(duration, name);
      } catch (error) {
        return Promise.reject(error);
      }
      return frame(name, (key, _count, ordinal) =>
        sleepUntilDeadline(
          name,
          key,
          ordinal,
          () => Date.now() + durationMs,
        ));
    },
    sleepUntil: (name, timestamp) => {
      let at;
      try {
        __wfStepName(name);
        at = __wfSleepUntil(timestamp, name);
      } catch (error) {
        return Promise.reject(error);
      }
      return frame(name, (key, _count, ordinal) =>
        sleepUntilDeadline(name, key, ordinal, () => {
          // A replay uses the persisted deadline after it has passed. Check
          // the moving future bound only while the deadline is first installed,
          // or every successful sleep would fail on the resume that completes it.
          if (at - Date.now() < 0) {
            throw __wfError(
              `sleepUntil ${JSON.stringify(name)} needs a future timestamp`,
            );
          }
          return at;
        }));
    },
    waitForEvent: (name, options) => {
      let checked;
      try {
        __wfStepName(name);
        checked = __wfWaitOptions(options, name);
      } catch (error) {
        return Promise.reject(error);
      }
      return frame(name, async (key, _count, ordinal) => {
        let record = __wfKindCheck(await storage.get(key), "event", name);
        if (record !== undefined && record.status === "completed") {
          return { value: record.value };
        }
        if (record !== undefined && record.status === "failed") {
          throw __wfReviveError(record.error);
        }
        if (record === undefined) {
          record = {
            kind: "event",
            status: "waiting",
            type: checked.type,
            deadline: Date.now() + checked.timeoutMs,
            ordinal,
          };
          await storage.put(key, record);
        }
        // The deadline is checked before the buffer: an event that arrived
        // after the persisted deadline must time the step out, not succeed
        // because the replay that noticed it ran late.
        if (record.deadline <= Date.now()) {
          const error = new Error(
            `waitForEvent ${JSON.stringify(name)} timed out waiting for an event ` +
              `of type ${JSON.stringify(record.type)}`,
          );
          await storage.put(key, {
            kind: "event",
            status: "failed",
            error: __wfErrorRecord(error),
            ordinal: record.ordinal,
          });
          throw error;
        }
        // Delivered events persist until a matching step consumes one, in
        // arrival order -- the zero-padded sequence key makes list order
        // arrival order -- so an event sent before the step is reached is
        // buffered, not lost.
        const consumed = storage.transactionSync(() => {
          const current = __wfKindCheck(storage.kv.get(key), "event", name);
          if (current !== undefined && current.status === "completed") {
            return { value: current.value };
          }
          if (current !== undefined && current.status === "failed") {
            throw __wfReviveError(current.error);
          }
          for (const [eventKey, event] of storage.kv.list({
            prefix: __wfEventPrefix(driver.generation),
          })) {
            if (event.type !== current.type) continue;
            const value = {
              payload: event.payload,
              timestamp: new Date(event.timestampMs),
              type: event.type,
            };
            // The delete and completed ledger record are one SQLite commit.
            // A crash can therefore expose both or neither, so an
            // acknowledged event cannot disappear between them.
            storage.kv.delete(eventKey);
            /*__CELLO_TEST_WORKFLOW_EVENT_CONSUMED__*/
            storage.kv.put(key, {
              kind: "event",
              status: "completed",
              value,
              ordinal: current.ordinal,
            });
            return { value };
          }
        });
        if (consumed !== undefined) return consumed;
        return { block: record.deadline, kind: "event" };
      });
    },
  };
};

const __WorkflowCell = (() => {
  class StorageTransaction {
    constructor(storage) {
      this.kv = storage.kv;
      this._scope = storage._scope;
    }
    setAlarm(t) {
      __alarm_set(this._scope, t instanceof Date ? t.getTime() : Number(t));
    }
    deleteAlarm() {
      __alarm_delete(this._scope);
    }
  }
  const transactionSync = (storage, callback) =>
    storage.transactionSync(() => callback(new StorageTransaction(storage)));
  const clearInstance = (transaction) => {
    for (const [key] of transaction.kv.list({ prefix: "__wf." })) {
      transaction.kv.delete(key);
    }
    transaction.deleteAlarm();
  };
  const expireTerminal = (transaction, meta, now) => {
    if (!__wfTerminal(meta.status)) return false;
    if (meta.expiresMs === undefined) {
      meta.endedMs = now;
      meta.expiresMs = now + __wfRetentionMs(meta, meta.status);
      transaction.kv.put("__wf.meta", meta);
    }
    if (meta.expiresMs > now) return false;
    clearInstance(transaction);
    return true;
  };

  // The adapter stays in this closure because Workflow needs synchronous
  // alarm writes inside transactionSync(). The public async alarm API runs
  // after that commit, while a global helper would let application code
  // split metadata from its wake or invoke the raw operation after commit.
  return class __WorkflowCell {
  constructor(state) {
    this._state = state;
  }
  async __wfCreate({
    workflowName,
    instanceId,
    params,
    retention,
    locationHint,
    skipExisting = false,
  }) {
    const storage = this._state.storage;
    if (params !== undefined) __wfCheckValue(params, "the workflow params");
    const result = transactionSync(storage, (transaction) => {
      let meta = transaction.kv.get("__wf.meta");
      if (meta !== undefined && expireTerminal(transaction, meta, Date.now())) {
        meta = undefined;
      }
      if (meta !== undefined && skipExisting) return { id: instanceId, created: false };
      if (meta !== undefined) {
        throw new Error(
          "WorkflowError: (instance.already_exists) Workflow instance with id " +
            `${JSON.stringify(instanceId)} already exists`,
        );
      }
      const generation = crypto.randomUUID();
      transaction.kv.put("__wf.meta", {
        workflowName,
        instanceId,
        params,
        retention,
        ...(locationHint === undefined ? {} : { locationHint }),
        generation,
        createdMs: Date.now(),
        status: "queued",
      });
      // The metadata and alarm are one SQLite commit. A committed creation
      // therefore always has the wake that can start or recover its drive.
      transaction.setAlarm(Date.now());
      /*__CELLO_TEST_WORKFLOW_META_CREATED__*/
      return { id: instanceId, created: true };
    });
    return result;
  }
  async __wfStatus() {
    const meta = transactionSync(this._state.storage, (transaction) => {
      const current = transaction.kv.get("__wf.meta");
      if (current === undefined) return undefined;
      return expireTerminal(transaction, current, Date.now()) ? undefined : current;
    });
    // A cell exists on first address like any cell, so an absent ledger is
    // the only honest "no such instance" signal. Inventing an instance here
    // would turn every typo into an empty workflow.
    if (meta === undefined) throw new Error("instance.not_found");
    // Workerd answers exactly `{status, error, output}`: `error` stays an
    // own key holding `undefined` until the instance fails, and `output`
    // is `null` until run() returns a value. There is no `rollback` member.
    return { status: meta.status, error: meta.error, output: meta.output ?? null };
  }
  async __wfDelete() {
    const storage = this._state.storage;
    const deleted = transactionSync(storage, (transaction) => {
      const meta = transaction.kv.get("__wf.meta");
      if (meta === undefined) return false;
      if (expireTerminal(transaction, meta, Date.now())) return false;
      clearInstance(transaction);
      return true;
    });
    // Throw after the transaction commits. An expiry discovered here must
    // keep its cleanup even though delete() reports that the instance is gone.
    if (!deleted) throw new Error("instance.not_found");
    // A callback can still be awaiting application I/O when deletion lands.
    // Reset the object after the deletion commit so that callback cannot
    // recreate an old-generation ledger entry after delete() reports success.
    this._state.abort(new Error("WORKFLOW_INSTANCE_DELETED"));
  }
  async __wfPause() {
    const storage = this._state.storage;
    transactionSync(storage, (transaction) => {
      const meta = transaction.kv.get("__wf.meta");
      if (meta === undefined) throw new Error("instance.not_found");
      if (__wfTerminal(meta.status) || meta.status === "paused" ||
          meta.status === "waitingForPause") return;
      if (meta.status === "running") {
        meta.status = "waitingForPause";
        // A drive lost after this commit must re-enter and finish the pause.
        transaction.setAlarm(Date.now());
      } else {
        meta.status = "paused";
        meta.pausedMs = Date.now();
        transaction.deleteAlarm();
      }
      transaction.kv.put("__wf.meta", meta);
    });
  }
  async __wfResume() {
    const storage = this._state.storage;
    transactionSync(storage, (transaction) => {
      const meta = transaction.kv.get("__wf.meta");
      if (meta === undefined) throw new Error("instance.not_found");
      if (meta.status === "waitingForPause") {
        meta.status = "running";
        transaction.kv.put("__wf.meta", meta);
        transaction.setAlarm(Date.now());
        return;
      }
      if (meta.status !== "paused") {
        throw new Error(
          "WorkflowError: (instance.cannot_resume) Cannot resume instance " +
            `with status ${JSON.stringify(meta.status)}`,
        );
      }
      const offset = Math.max(0, Date.now() - (meta.pausedMs ?? Date.now()));
      for (const [key, record] of transaction.kv.list({
        prefix: __wfLedgerPrefix(meta.generation) + "step.",
      })) {
        if (record.status === "retrying") record.nextAt += offset;
        if (record.status === "sleeping" || record.status === "waiting") {
          record.deadline += offset;
        }
        transaction.kv.put(key, record);
      }
      delete meta.pausedMs;
      meta.status = "queued";
      transaction.kv.put("__wf.meta", meta);
      transaction.setAlarm(Date.now());
    });
  }
  async __wfRestart(options) {
    const checked = __wfRestartOptions(options);
    const storage = this._state.storage;
    transactionSync(storage, (transaction) => {
      const meta = transaction.kv.get("__wf.meta");
      if (meta === undefined) throw new Error("instance.not_found");
      const oldPrefix = __wfLedgerPrefix(meta.generation);
      let targetOrdinal;
      if (checked.from !== undefined) {
        const expectedKind = checked.from.type === "waitForEvent"
          ? "event"
          : checked.from.type;
        let occurrence = 0;
        const history = [...transaction.kv.list({ prefix: oldPrefix + "step." })]
          .filter(([, record]) => Number.isInteger(record.ordinal))
          .sort((left, right) => left[1].ordinal - right[1].ordinal);
        // The ledger key is `<prefix>step.<per-name-count>.<name>`. Derive
        // the name from it because a record stores replay state, not identity.
        for (const [key, record] of history) {
          const marker = oldPrefix + "step.";
          const suffix = key.slice(marker.length);
          const dot = suffix.indexOf(".");
          const name = dot < 0 ? "" : suffix.slice(dot + 1);
          if (record.kind !== expectedKind || name !== checked.from.name) continue;
          occurrence += 1;
          if (occurrence === checked.from.count) {
            targetOrdinal = record.ordinal;
            break;
          }
        }
        if (targetOrdinal === undefined) {
          throw __wfError(
            `restart() could not find ${checked.from.type} step ` +
              `${JSON.stringify(checked.from.name)} occurrence ${checked.from.count}`,
          );
        }
      }
      const generation = crypto.randomUUID();
      const newPrefix = __wfLedgerPrefix(generation);
      if (targetOrdinal !== undefined) {
        for (const [key, record] of transaction.kv.list({ prefix: oldPrefix + "step." })) {
          if (Number.isInteger(record.ordinal) && record.ordinal < targetOrdinal) {
            transaction.kv.put(newPrefix + key.slice(oldPrefix.length), record);
          }
        }
      }
      for (const [key] of transaction.kv.list({ prefix: oldPrefix })) {
        transaction.kv.delete(key);
      }
      meta.generation = generation;
      meta.status = "queued";
      delete meta.pausedMs;
      delete meta.output;
      delete meta.error;
      transaction.kv.put("__wf.meta", meta);
      transaction.setAlarm(Date.now());
    });
  }
  async __wfTerminate() {
    const storage = this._state.storage;
    transactionSync(storage, (transaction) => {
      const meta = transaction.kv.get("__wf.meta");
      if (meta === undefined) throw new Error("instance.not_found");
      if (__wfTerminal(meta.status)) {
        throw new Error(
          "WorkflowError: (instance.cannot_terminate) Cannot terminate " +
            "instance since its on a finite state",
        );
      }
      meta.status = "terminated";
      __wfFinishRetention(meta, transaction);
      transaction.kv.put("__wf.meta", meta);
      /*__CELLO_TEST_WORKFLOW_TERMINAL_ALARM_SET__*/
    });
  }
  async __wfSendEvent(options) {
    const storage = this._state.storage;
    // The binding validates first to avoid an unnecessary cell call. Repeat
    // the check here because this RPC owns the durable event invariant: no
    // current or future internal caller can bypass validation before storage.
    const { type, payload } = __wfEventOptions(options);
    transactionSync(storage, (transaction) => {
      const meta = transaction.kv.get("__wf.meta");
      if (meta === undefined) throw new Error("instance.not_found");
      // A terminal instance keeps no waiter: the event is acknowledged and
      // dropped, as workerd acknowledges it, with no ledger write and no
      // wake. The terminal alarm still owns retention expiry from here.
      if (__wfTerminal(meta.status)) return;
      const sequenceKey = __wfLedgerPrefix(meta.generation) + "eventSeq";
      const sequence = transaction.kv.get(sequenceKey) ?? 0;
      transaction.kv.put(sequenceKey, sequence + 1);
      transaction.kv.put(__wfEventKey(meta.generation, sequence), {
        type,
        payload,
        timestampMs: Date.now(),
      });
      // Allocation, the event body, and the nudge are one commit. Parallel
      // writers cannot reuse a sequence and a crash cannot expose a partial
      // acknowledged send.
      if (meta.status !== "paused" && meta.status !== "waitingForPause") {
        transaction.setAlarm(Date.now());
      }
    });
  }
  async alarm(info) {
    const storage = this._state.storage;
    // One drive at a time. A sendEvent nudge (setAlarm(now)) landing
    // mid-fire replaces the firing alarm in the core, and the replacement
    // can dispatch a second alarm() into this isolate while the first drive
    // still awaits user code. Two concurrent replays would both see the
    // same incomplete steps and double-execute their callbacks. The guard
    // is isolate-local and that is sufficient: every drive for a cell runs
    // in its owner's isolate, and a takeover starts a fresh isolate with no
    // drive in flight. The nudge is not lost -- the in-flight drive folds
    // `_wfNudge` into the minimum it re-arms, and if it suspended before
    // seeing the flag, the re-arm below starts a fresh drive immediately.
    // A failed drive is not re-raised here: the engine already retries the
    // alarm that fired it.
    if (this._wfDriving !== undefined) {
      // A dispatch after the previous turn died without settling (budget,
      // disconnect) is not a concurrent nudge: the in-flight drive is
      // orphaned. Its entry died without settling the drive, and the promise
      // it left behind only the dropped entry's ops could resolve. Awaiting
      // it would park this dispatch behind a promise that never settles, and
      // every redrive would fail the same way while the instance reads
      // "running" forever (denoland/celld#299). The host marks that death in
      // memory and hands it in as `isRedrive` on the next dispatch, whatever
      // triggered it; a racing nudge cannot clear it the way `setAlarm`
      // clears the stored retry counter to zero, so the counter alone cannot
      // tell this orphan from a live drive. Either signal drops the orphan:
      // the bit is authoritative, and a nonzero counter without the bit still
      // names a retry, which a live drive never owes. A nudge during a
      // healthy drive carries neither and still waits below, so two live
      // drives never double-execute steps. Forget the orphan and fall through
      // to a fresh drive; the ledger replay picks up where it left off.
      if (info !== undefined && (info.isRedrive === true || info.retryCount > 0)) {
        this._wfNudge = Date.now();
        this._wfDriving = undefined;
      } else {
        this._wfNudge = Date.now();
        await this._wfDriving.catch(() => {});
        if (this._wfNudge !== undefined) {
          this._wfNudge = undefined;
          const meta = await storage.get("__wf.meta");
          if (
            meta !== undefined && !__wfTerminal(meta.status) &&
            meta.status !== "paused" && meta.status !== "waitingForPause"
          ) {
            await storage.setAlarm(Date.now());
          }
        }
        return;
      }
    }
    const meta = await storage.get("__wf.meta");
    // A terminal instance's pending alarm can still fire. It owns retention:
    // remove expired state, or restore the expiry wake after a stale nudge.
    if (meta === undefined) {
      await storage.deleteAlarm();
      return;
    }
    if (__wfTerminal(meta.status)) {
      transactionSync(storage, (transaction) => {
        const current = transaction.kv.get("__wf.meta");
        if (current === undefined) {
          transaction.deleteAlarm();
          return;
        }
        if (!expireTerminal(transaction, current, Date.now())) {
          transaction.setAlarm(current.expiresMs);
        }
      });
      return;
    }
    if (meta.status === "paused") {
      await storage.deleteAlarm();
      return;
    }
    if (meta.status === "waitingForPause") {
      transactionSync(storage, (transaction) => {
        const current = transaction.kv.get("__wf.meta");
        if (current === undefined || current.generation !== meta.generation ||
            current.status !== "waitingForPause") return;
        current.status = "paused";
        current.pausedMs = Date.now();
        transaction.kv.put("__wf.meta", current);
        transaction.deleteAlarm();
      });
      return;
    }
    // The fired alarm stays armed while the drive runs. The engine consumes
    // it only when this handler returns cleanly, and retries it when the
    // handler fails -- that retry is the crash safety net. Deleting it here
    // would commit the deletion durably mid-drive (durability is per SQLite
    // commit, and replication ships frames per commit), so a SIGKILL before
    // the suspend-time re-arm would strand a "running" instance with no
    // alarm and no wake entry. The suspend path re-arms explicitly, and a
    // terminal drive deletes.
    const driving = this._drive(meta);
    this._wfDriving = driving;
    try {
      await driving;
    } finally {
      this._wfDriving = undefined;
    }
  }
  async _drive(meta) {
    const storage = this._state.storage;
    // The drive owns `status`, `output`, and `error`; every other piece of
    // instance state belongs to the RPCs (sendEvent's sequence lives in its
    // own key for the same reason). The gate is open at every await, so a
    // terminate can land mid-drive: re-reading before each write, and
    // writing nothing once the status is terminal, is what makes "terminate
    // wins the race" true rather than asserted. Writing back the meta this
    // drive entered with would resurrect a terminated instance as "waiting"
    // and re-arm the alarm its terminate deleted.
    const settle = (mutate) => transactionSync(storage, (transaction) => {
      const current = transaction.kv.get("__wf.meta");
      if (current === undefined || __wfTerminal(current.status) ||
          current.generation !== meta.generation) return false;
      mutate(current, transaction);
      transaction.kv.put("__wf.meta", current);
      return true;
    });
    const className = __cell.workflows[meta.workflowName];
    const cls = className === undefined ? undefined : __cf.exports[className];
    if (typeof cls !== "function" ||
        typeof (cls.prototype && cls.prototype.run) !== "function") {
      // Deploy cannot see inside the bundle, so a missing export fails
      // here, loudly, with the class and the config key named.
      settle((current, transaction) => {
        current.status = "errored";
        current.error = {
          name: "Error",
          message: className === undefined
            ? `workflow ${JSON.stringify(meta.workflowName)} is not declared ` +
              "in this deployment's `workflows`"
            : `workflow class ${JSON.stringify(className)} is not a module ` +
              "export with a run() method; export it and extend " +
              "WorkflowEntrypoint",
        };
        __wfFinishRetention(current, transaction);
        /*__CELLO_TEST_WORKFLOW_TERMINAL_ALARM_SET__*/
      });
      return;
    }
    const driver = {
      storage: undefined,
      storageFailure: undefined,
      generation: meta.generation,
      ledgerPrefix: __wfLedgerPrefix(meta.generation),
      counts: new Map(),
      ordinal: 0,
      running: 0,
      blocked: [],
      pauseRequested: false,
      finished: false,
      checkQueued: false,
      stallTimer: undefined,
      clearStall() {
        if (this.stallTimer !== undefined) {
          clearTimeout(this.stallTimer);
          this.stallTimer = undefined;
        }
      },
    };
    driver.storage = __wfTrackStorageFailures(storage, driver);
    const outcome = new Promise((resolve) => {
      driver.finish = (result) => {
        if (driver.finished) return;
        driver.finished = true;
        driver.clearStall();
        resolve(result);
      };
    });
    // Quiescence: when a step is blocked, no step callback is executing,
    // and a macrotask has passed, nothing can progress, so the invocation
    // suspends. The macrotask lets every microtask chain a completed step
    // unblocked drain first; checking on the spot would suspend an instance
    // whose next step is one `await` away from starting.
    driver.check = () => {
      if (driver.checkQueued || driver.finished) return;
      driver.checkQueued = true;
      setTimeout(() => {
        driver.checkQueued = false;
        if (driver.finished || driver.running !== 0) return;
        if (driver.pauseRequested) {
          driver.finish({ kind: "pause" });
          return;
        }
        if (driver.blocked.length > 0) {
          driver.finish({ kind: "suspend" });
          return;
        }
        // No step runs, none is blocked, and run() has not settled: it
        // awaits something that is not a step. Upstream permits that -- an
        // un-stepped `await fetch()` between steps is legal, merely
        // non-durable -- so this is not yet an error; but a promise that
        // never settles would wedge the alarm handler in silence, with the
        // instance "running" forever. A grace timer splits the two: if the
        // same nothing-can-progress state still holds when it fires, the
        // instance fails loudly. The timer is a plain in-isolate timeout,
        // not a durable alarm, on purpose: an eviction or a restart replays
        // run() from the top anyway, so losing the timer loses nothing --
        // the replay re-enters the same stall and re-arms its own grace.
        if (driver.stallTimer !== undefined) return;
        driver.stallTimer = setTimeout(() => {
          driver.stallTimer = undefined;
          if (driver.finished || driver.running !== 0 || driver.blocked.length > 0) {
            return;
          }
          driver.finish({
            kind: "error",
            error: __wfError(
              "run() has been awaiting something that is not a step for " +
                (__WF_STALL_GRACE_MS / 1000) + " seconds while no step is " +
                "running or blocked; a replay cannot resume this wait, so " +
                "wrap long async work in step.do",
            ),
          });
        }, __WF_STALL_GRACE_MS);
      }, 0);
    };
    if (
      meta.status !== "running" &&
      !(await settle((current) => {
        current.status = "running";
      }))
    ) {
      return;
    }
    const step = __wfMakeStep(driver);
    const event = {
      payload: meta.params,
      timestamp: new Date(meta.createdMs),
      instanceId: meta.instanceId,
      workflowName: meta.workflowName,
    };
    // ExecutionContext-shaped, as the WorkflowEntrypoint constructor
    // documents upstream.
    const ctx = {
      waitUntil: __registerWaitUntil,
      passThroughOnException() {},
    };
    (async () => new cls(ctx, __cell.env).run(event, step))().then(
      (value) => driver.finish({ kind: "complete", value }),
      (error) => driver.finish({ kind: "error", error }),
    );
    /*__CELLO_TEST_WORKFLOW_AFTER_RUN_STARTED__*/
    let result = await outcome;
    // The workflow can catch a rejected step promise, but it cannot turn an
    // engine storage failure into a successful run. Preserve the alarm so
    // the runtime retries over the last committed ledger prefix.
    if (driver.storageFailure !== undefined) {
      throw driver.storageFailure;
    }
    const currentMeta = await storage.get("__wf.meta");
    if (
      result.kind === "pause" ||
      (currentMeta !== undefined &&
        currentMeta.generation === meta.generation &&
        currentMeta.status === "waitingForPause")
    ) {
      /*__CELLO_TEST_WORKFLOW_BEFORE_PAUSE_SETTLE__*/
      settle((current, transaction) => {
        // A resume can cancel waitingForPause after this drive selected its
        // pause result. Preserve that newer running state and its alarm, or
        // this stale settlement strands an acknowledged resume as paused.
        if (current.status !== "waitingForPause") return;
        current.status = "paused";
        current.pausedMs = Date.now();
        transaction.deleteAlarm();
      });
      return;
    }
    if (result.kind === "suspend") {
      let at = Math.min(...driver.blocked.map((entry) => entry.at));
      // A nudge that landed mid-drive must not wait out the pending
      // deadline. It is visible in one of two places: getAlarm(), when the
      // nudge re-armed and no second alarm dispatched yet, or `_wfNudge`,
      // when a second alarm() already entered and parked on the drive
      // guard -- its dispatch consumed the armed alarm, so getAlarm()
      // alone would miss it.
      const nudge = await storage.getAlarm();
      if (nudge !== null) at = Math.min(at, nudge);
      if (this._wfNudge !== undefined) {
        at = Math.min(at, this._wfNudge);
        this._wfNudge = undefined;
      }
      settle((current, transaction) => {
        current.status = "waiting";
        transaction.setAlarm(at);
      });
      // The explicit re-arm replaces the alarm that fired this drive.
      // Durability is per SQLite commit, not per turn: a crash can persist
      // any prefix of this invocation's ledger writes, and the unconsumed
      // fired alarm is what re-drives the replay over whatever prefix
      // survived. A terminated instance re-arms nothing; its leftover
      // alarm fires once, sees the terminal status, and retires itself.
      return;
    }
    if (result.kind === "complete") {
      try {
        if (result.value !== undefined) {
          __wfCheckValue(result.value, "the run() return value");
        }
      } catch (error) {
        result = { kind: "error", error };
      }
      if (result.kind === "complete") {
        // Keep settlement outside the value-validation catch. A storage
        // failure must escape the alarm handler so the engine retries the
        // still-armed drive; converting it to a user error would consume the
        // alarm and make a transient commit failure terminal.
        settle((current, transaction) => {
          current.status = "complete";
          if (result.value !== undefined) current.output = result.value;
          // The terminal commit installs the expiry wake with the retained
          // state, so a crash can expose neither without the other.
          __wfFinishRetention(current, transaction);
          /*__CELLO_TEST_WORKFLOW_TERMINAL_ALARM_SET__*/
        });
        return;
      }
    }
    settle((current, transaction) => {
      current.status = "errored";
      current.error = __wfErrorRecord(result.error);
      __wfFinishRetention(current, transaction);
      /*__CELLO_TEST_WORKFLOW_TERMINAL_ALARM_SET__*/
    });
  }
  };
})();
__runtimeClass("__Workflow", __WorkflowCell);

class NonRetryableError extends Error {
  constructor(message, name = "NonRetryableError") {
    super(message);
    this.name = name;
  }
}
// Backing object for the `cloudflare:workflows` builtin module.
__cello.__cfWorkflows = { NonRetryableError };
// `cello:python`, imported only by the Python Worker bundle.
__cello.__pythonHost = {
  condemnIsolate: (reason) => __isolate_condemn(String(reason)),
};

const __wfValidInstanceId = (id) =>
  typeof id === "string" && id.length >= 1 && id.length <= 100 &&
  __WF_NAME_RE.test(id);
const __wfCreateOptions = (options, what, validateParams = true) => {
  if (!__wfOwnObject(options)) {
    throw __wfError(`${what} needs an object`);
  }
  const retention = __wfRetentionOptions(options.retention, what);
  const locationHint = __wfLocationHint(options.locationHint, what);
  const id = options.id === undefined ? crypto.randomUUID() : options.id;
  if (!__wfValidInstanceId(id)) {
    throw new Error("WorkflowError: Workflow instance has invalid id");
  }
  if (validateParams && options.params !== undefined) {
    // The cell repeats this serialization check because it owns the durable
    // create invariant. A single create rejects before it addresses the cell.
    __wfCheckValue(options.params, "the workflow params");
  }
  return { id, params: options.params, retention, locationHint };
};

// Named so SDKs that sniff a binding by `constructor.name` recognise it.
class WorkflowInstance {
  constructor(workflowName, id) {
    Object.defineProperty(this, "_workflowName", { value: workflowName });
    this.id = id;
  }
  // Resolved per call rather than cached: a cell can move between calls.
  get _stub() {
    // The reserved class is script-scoped (`deploy::workflow_class`), because
    // a workflow instance is: two co-hosted scripts must not share one entry
    // in the deployment's flat class registry. `__cell.script` is injected
    // before any binding runs, so this resolves at call time.
    return __cell.makeNamespace("__Workflow." + __cell.script)
      .getByName(this._workflowName + "/" + this.id);
  }
  async status() {
    return await this._stub.__wfStatus();
  }
  async terminate(options) {
    if (options && options.rollback) {
      throw __wfError(
        "terminate({rollback: true}) is not implemented in cello; step " +
          "rollbackOptions are not implemented, so no handler could run",
      );
    }
    await this._stub.__wfTerminate();
  }
  async sendEvent(options) {
    await this._stub.__wfSendEvent(__wfEventOptions(options));
  }
  async pause() {
    await this._stub.__wfPause();
  }
  async resume() {
    await this._stub.__wfResume();
  }
  async restart(options) {
    await this._stub.__wfRestart(__wfRestartOptions(options));
  }
  async delete() {
    try {
      await this._stub.__wfDelete();
    } catch (error) {
      // The deletion commit resets an active Workflow cell so an in-flight
      // callback cannot put old ledger state back. That reset rejects this
      // RPC with its private completion marker; it is the successful path.
      if (!String(error && error.message || error).includes("WORKFLOW_INSTANCE_DELETED")) {
        throw error;
      }
    }
  }
}

// Workerd's workflow binding: a `WorkflowImpl` over the shared
// `WrappedBinding` level, both tagged `[object WrappedBinding]`, the name in a
// private slot so the instance carries no own property, and the methods on the
// prototype in workerd's order (#266). `ctx.exports` hands out the same shape
// over the same instance store as `env.<binding>`.
class WorkflowImpl extends WrappedBinding {
  #workflowName;
  constructor(workflowName) {
    super();
    this.#workflowName = workflowName;
  }
  async #create(options, skipExisting) {
    const { id, params, retention, locationHint } = options;
    const instance = new WorkflowInstance(this.#workflowName, id);
    const result = await instance._stub.__wfCreate({
      workflowName: this.#workflowName,
      instanceId: id,
      params,
      retention,
      locationHint,
      skipExisting,
    });
    return result.created ? instance : undefined;
  }
  async create(options = {}) {
    return await this.#create(__wfCreateOptions(options, "create()"), false);
  }
  async createBatch(batch) {
    if (!Array.isArray(batch)) {
      throw __wfError("createBatch() needs an array of create options");
    }
    if (batch.length > 100) {
      throw new Error(
        "WorkflowError: batchCreate only supports 100 instances at a time",
      );
    }
    if (batch.length === 0) {
      throw new Error(
        "WorkflowError: batchCreate should have at least 1 instance",
      );
    }
    // Cloudflare rejects a structural error in any item before it creates the
    // first instance, but it filters a params clone failure per item. Keep
    // these two gates separate so a bad ID stays atomic while a clone failure
    // does not suppress the valid items around it.
    const optionsList = batch.map((options, index) =>
      __wfCreateOptions(options, `createBatch() item ${index}`, false));
    const creatable = [];
    for (const options of optionsList) {
      let encoded;
      try {
        if (options.params !== undefined) {
          encoded = __wfEncodeValue(options.params, "the workflow params");
        }
      } catch {
        continue;
      }
      if (encoded !== undefined) {
        __wfCheckEncodedValue(encoded, "the workflow params");
      }
      creatable.push(options);
    }
    const created = [];
    for (const options of creatable) {
      const instance = await this.#create(options, true);
      if (instance !== undefined) created.push(instance);
    }
    return created;
  }
  async get(id) {
    if (!__wfValidInstanceId(id)) {
      throw new Error("instance.not_found");
    }
    const instance = new WorkflowInstance(this.#workflowName, id);
    // The cell exists on first address like any cell, but get() must not
    // mint an instance for a typo: an id with no ledger rejects here.
    await instance._stub.__wfStatus();
    return instance;
  }
  async deleteBatch(instanceIds) {
    if (!Array.isArray(instanceIds)) {
      throw new Error("WorkflowError: (body) Provided argument is invalid");
    }
    if (instanceIds.length > 100) {
      throw new Error(
        "WorkflowError: (body) batchDeleteInstances only supports 100 " +
          "instances at a time",
      );
    }
    if (instanceIds.length < 1) {
      throw new Error(
        "WorkflowError: (body) batchDeleteInstances should have at least " +
          "1 instance",
      );
    }
    const uniqueIds = [...new Set(instanceIds)];
    const settled = await Promise.allSettled(uniqueIds.map(async (id) => {
      // Workerd reports a malformed id as a per-item not_found error, not
      // a batch refusal: an id that can never name an instance is missing
      // like any other absent id, echoed back with the 10400 code below.
      if (!__wfValidInstanceId(id)) throw new Error("instance.not_found");
      const instance = new WorkflowInstance(this.#workflowName, id);
      await instance.delete();
    }));
    const results = new Map(uniqueIds.map((id, index) => [id, settled[index]]));
    const output = { deleted: [], errors: [] };
    for (const id of instanceIds) {
      const result = results.get(id);
      if (result.status === "fulfilled") {
        output.deleted.push({ id });
        continue;
      }
      const notFound = String(result.reason && result.reason.message || result.reason)
        .includes("instance.not_found");
      output.errors.push({
        id,
        code: notFound ? 10400 : 10001,
        message: notFound
          ? "workflows.api.error.instance.not_found"
          : "workflows.api.error.internal_server",
      });
    }
    return output;
  }
}

const __makeWorkflow = __cello.__makeWorkflow =
  (workflowName) => new WorkflowImpl(workflowName);
// `cloudflare:workers` module surface. The DO base class sets ctx/env the
// way `class X extends DurableObject` expects; env aliases the cell env.
const __cf = __cello.__cf = {
  DurableObject: class DurableObject {
    constructor(ctx, env) { this.ctx = ctx; this.env = env; }
  },
  // The enumerable function-valued brand makes V8's structured clone
  // fail on every RpcTarget instance, forcing it off the silent
  // plain-clone path and into the stub lift (Workerd rejects these
  // from plain serialization outright).
  RpcTarget: class RpcTarget {
    constructor() {
      Object.defineProperty(this, "__celloRpcTarget", {
        value: __rpcNoClone, enumerable: true,
      });
    }
  },
  // Named entrypoint for `[[services]]` with `entrypoint = "Name"`.
  WorkerEntrypoint: class WorkerEntrypoint {
    constructor(ctx, env) { this.ctx = ctx; this.env = env; }
  },
  // Base class for `workflows` classes. The reserved workflow cell
  // instantiates a subclass on every replay with an ExecutionContext-shaped
  // ctx -- never the cell's own DurableObjectState, which would hand user
  // code the ledger that replays it.
  WorkflowEntrypoint: class WorkflowEntrypoint {
    constructor(ctx, env) { this.ctx = ctx; this.env = env; }
  },
  // `new RpcStub(target)` wraps any local object or function in a
  // loopback stub; the constructor returns the proxy, so instanceof
  // works through __makeStub's getPrototypeOf trap.
  RpcStub: class RpcStub {
    constructor(target) {
      if (target === null ||
          (typeof target !== "object" && typeof target !== "function"))
        throw new TypeError(
          "RpcStub requires an object or function.");
      return __makeStub(
        __newEntry(target), typeof target === "function");
    }
  },
  RpcPromise: class RpcPromise extends Promise {},
  RpcProperty: class RpcProperty {},
  ServiceStub: class ServiceStub {},
  // `import { waitUntil } from "cloudflare:workers"`: register into
  // the current event or extend its active background work. Outside either
  // lifetime this is Workerd's global-scope error.
  waitUntil(promise) {
    if (!__wait_until_active())
      throw new Error(
        "Disallowed operation called within global scope.");
    __registerWaitUntil(promise);
  },
  // `import { getCurrentTraceparent } from "cloudflare:workers"`: the W3C
  // traceparent of the span the running handler executes in, so the handler
  // can return the trace id to the caller or record it with the data it
  // writes (denoland/celld#313). `undefined` when telemetry is off or the
  // request is unsampled, like every other unsampled path that builds
  // nothing.
  getCurrentTraceparent: () => __traceparent(),
  exports: {},
  get env() { return __cell.env; },
};
// workerd's service stub is a `Fetcher` whose members sit on its own level,
// and the interface's constructor is `ServiceStub`: the tag, `fetch` and
// `connect` go on the prototype rather than on each stub proxy, so a loopback
// stub's extra level can sit above exactly that shape (#259).
__interfaceTag(__cf.ServiceStub.prototype, "Fetcher");
Object.defineProperty(__cf.ServiceStub.prototype, "fetch", {
  value: __serviceStubFetch, enumerable: true, configurable: true, writable: true,
});
Object.defineProperty(__cf.ServiceStub.prototype, "connect", {
  value: __serviceStubConnect, enumerable: true, configurable: true,
  writable: true,
});
// Proxy standing in for unsupported node:*/cloudflare:* builtins. Property
// walks stay inert -- real bundles reference these at module scope, and
// evaluation must not crash on a builtin the fetch path never exercises --
// but a call or construct throws: the compat contract is "reject at first
// use", and the old silent pass-through turned a missing builtin into a
// wrong result far from the cause. Memoized by dotted path so repeated
// reads keep identity (`mod.foo === mod.foo`).
const __stubCache = new Map();
const __nodeStubFor = __cello.__nodeStubFor = (path) => {
  let stub = __stubCache.get(path);
  if (stub) return stub;
  stub = new Proxy(function () {}, {
    get: (_t, p) => {
      // Never masquerade as a thenable. `await` probes `.then`; returning
      // a callable here creates a promise that can never settle.
      if (p === "then") return undefined;
      // coerce cleanly in string/number contexts so evaluation never throws
      if (p === Symbol.toPrimitive || p === "toString" || p === "valueOf")
        return () => "";
      if (p === Symbol.toStringTag) return "NodeStub";
      if (p === Symbol.iterator) return function* () {};
      if (typeof p !== "string") return undefined;
      return __nodeStubFor(path + "." + p);
    },
    apply() { throw new Error(path + " is not implemented in cello"); },
    construct() { throw new Error(path + " is not implemented in cello"); },
  });
  __stubCache.set(path, stub);
  return stub;
};
__cello.__nodeStub = __nodeStubFor("node builtin");
// Installed by the Event class below; EventTarget drives dispatch through it.
// Both blocks share this module scope, and neither name is guest-visible.
let __eventHooks;
if (!globalThis.Event) {
  // Internal dispatch hooks are module-private: workerd's Event prototype is
  // the DOM surface only, and the reflection APIs must not name host helpers
  // (#206). EventTarget reaches them through `__eventHooks`.
  globalThis.Event = class Event {
    // Private fields: stored in the object itself, so an Event costs no
    // side allocation and no defineProperty call at construction. The
    // public members are accessors because the DOM standard makes them
    // read-only; EventTarget drives them through the hooks below.
    #type; #bubbles; #cancelable; #composed;
    #defaultPrevented = false;
    #eventPhase = 0;
    #target; #currentTarget; #path;
    #stop = false; #stopImmediate = false; #dispatching = false;
    // Workerd: events the runtime delivers are trusted; events a
    // script constructs and dispatches itself are not.
    #trusted = false;
    static #expose = (__eventHooks = {
      begin: (event, target) => event.#begin(target),
      end: (event) => event.#end(),
      trust: (event) => { event.#trusted = true; },
      dispatching: (event) => event.#dispatching,
      stopImmediate: (event) => event.#stopImmediate,
    });
    constructor(type, init = {}) {
      if (arguments.length === 0)
        throw new TypeError(
          "Failed to construct 'Event': 1 argument required, but only " +
          "0 present.");
      if (init !== undefined && init !== null &&
          typeof init !== "object")
        throw new TypeError(
          "Failed to construct 'Event': The provided value is not of " +
          "type 'EventInit'.");
      const options = init || {};
      // Template interpolation, not String(): it must throw for a
      // Symbol, which String() would happily format.
      this.#type = `${type}`;
      this.#bubbles = !!options.bubbles;
      this.#cancelable = !!options.cancelable;
      this.#composed = !!options.composed;
    }
    get type() { return this.#type; }
    get eventPhase() { return this.#eventPhase; }
    get composed() { return this.#composed; }
    get bubbles() { return this.#bubbles; }
    get cancelable() { return this.#cancelable; }
    get defaultPrevented() { return this.#defaultPrevented; }
    get returnValue() { return !this.#defaultPrevented; }
    get currentTarget() { return this.#currentTarget; }
    get target() { return this.#target; }
    // The DOM standard's legacy alias for target; workerd defines it.
    get srcElement() { return this.#target; }
    get timeStamp() { return 0; }
    get isTrusted() { return this.#trusted; }
    // The one writable member, per the DOM standard.
    get cancelBubble() { return this.#stop; }
    set cancelBubble(value) { if (value) this.#stop = true; }
    composedPath() { return this.#path ? this.#path.slice() : []; }
    preventDefault() {
      if (this.#cancelable) this.#defaultPrevented = true;
    }
    stopPropagation() { this.#stop = true; }
    stopImmediatePropagation() {
      this.#stop = true;
      this.#stopImmediate = true;
    }
    #begin(target) {
      this.#dispatching = true;
      this.#target = target;
      this.#currentTarget = target;
      this.#eventPhase = 2; // AT_TARGET
      this.#path = [target];
      this.#stop = false;
      this.#stopImmediate = false;
    }
    // Workerd leaves currentTarget set after dispatch (the DOM standard
    // nulls it); only the phase is reset.
    #end() {
      this.#eventPhase = 0;
      this.#dispatching = false;
    }
  };
  {
    const phases = {
      NONE: 0, CAPTURING_PHASE: 1, AT_TARGET: 2, BUBBLING_PHASE: 3,
    };
    for (const [name, value] of Object.entries(phases)) {
      const d = { value, writable: false, enumerable: true,
        configurable: false };
      Object.defineProperty(globalThis.Event, name, d);
      Object.defineProperty(globalThis.Event.prototype, name, d);
    }
  }
  __webidlTag(globalThis.Event, "Event");
  __webidlPrototype(globalThis.Event);
  __cello.$$trustEvent = (event) => __eventHooks.trust(event);
}
if (!globalThis.CustomEvent) {
  globalThis.CustomEvent = class CustomEvent extends Event {
    #detail;
    constructor(type, init = {}) {
      super(type, init);
      this.#detail = init.detail === undefined ? null : init.detail;
    }
    get detail() { return this.#detail; }
  };
  __webidlTag(globalThis.CustomEvent, "CustomEvent");
  __webidlPrototype(globalThis.CustomEvent);
}
if (!globalThis.ExtendableEvent) {
  // Exists as a type but is not constructable from user code.
  globalThis.ExtendableEvent = class ExtendableEvent extends Event {
    constructor() {
      throw new TypeError("Illegal constructor");
    }
  };
  __webidlTag(globalThis.ExtendableEvent, "ExtendableEvent");
}
// An event-handler IDL attribute occupies one listener-list position. Replacing
// its callback must retain that position, or listeners added after `onabort`
// run before it and observe an order that differs from the web platform.
const __eventHandlerEntry = Symbol("eventHandlerEntry");
// The listener map is a private slot on EventTarget (#206); these accessors are
// installed when EventTarget is defined below and are the only way in.
let __eventTargetListeners;
const __eventListeners = (target) => __eventTargetListeners(target);
const __getEventHandler = (target, type) => {
  const entry = (__eventListeners(target).get(type) || [])
    .find((item) => item[__eventHandlerEntry]);
  return entry === undefined ? null : entry.value;
};
const __setEventHandler = (target, type, value) => {
  const listeners = __eventListeners(target);
  let list = listeners.get(type);
  const index = list === undefined
    ? -1
    : list.findIndex((item) => item[__eventHandlerEntry]);
  // HTML's event handler attribute semantics: assigning any object activates
  // a trampoline listener (at the end of the listener list, keeping its
  // position across reassignment); a non-callable object is retained as the
  // attribute value but never invoked; a primitive deactivates the handler so
  // the getter reads null and a later assignment takes a fresh position.
  const isObject = (typeof value === "object" && value !== null) ||
    typeof value === "function";
  if (!isObject) {
    if (index >= 0) {
      // A dispatch snapshot may still hold this entry; mark it removed and
      // clear its value so clearing mid-dispatch does not invoke it.
      list[index].removed = true;
      list[index].value = null;
      list.splice(index, 1);
    }
    return;
  }
  if (index >= 0) {
    list[index].value = value;
    return;
  }
  if (list === undefined) {
    list = [];
    listeners.set(type, list);
  }
  const entry = {
    value, once: false, removed: false, [__eventHandlerEntry]: true,
  };
  // Deliberately not the handler itself: removeEventListener() must not
  // match it, and reassignment only swaps `value`.
  entry.callback = function (event) {
    if (typeof entry.value === "function")
      return entry.value.call(globalThis, event);
  };
  list.push(entry);
};
if (!globalThis.EventTarget) {
  globalThis.EventTarget = class EventTarget {
    #listeners = new Map();
    static #expose = (__eventTargetListeners = (target) => target.#listeners);
    addEventListener(type, callback, options = {}) {
      if (callback === null || callback === undefined) return;
      if (typeof callback !== "function" &&
          typeof callback.handleEvent !== "function")
        throw new TypeError(
          "Failed to execute 'addEventListener' on 'EventTarget': " +
          "parameter 2 is not of type 'EventListener'.");
      const object = typeof options === "object" && options !== null;
      // Capture and passive are accepted for portability but must be
      // false: Cells dispatches only at the target, so honouring them
      // would silently change ordering.
      if (object ? options.capture || options.passive : !!options)
        throw new TypeError(
          "Cells does not support the 'capture' or 'passive' options " +
          "on addEventListener().");
      const signal = object ? options.signal : undefined;
      if (signal && signal.aborted) return;
      const key = String(type);
      const list = this.#listeners.get(key) || [];
      if (list.some((e) => e.callback === callback)) return;
      list.push({ callback, once: object && !!options.once, removed: false });
      this.#listeners.set(key, list);
      // A type may react to its first listener (MessagePort starts on
      // addEventListener("message")); the hook is installed by message_channel.
      const added = __cello.$$listenerAdded;
      if (typeof added === "function") added(this, key);
      if (signal)
        signal.addEventListener("abort", () =>
          this.removeEventListener(key, callback), { once: true });
    }
    removeEventListener(type, callback, options = {}) {
      const object = typeof options === "object" && options !== null;
      if (object ? options.capture : !!options)
        throw new TypeError(
          "Cells does not support the 'capture' option on " +
          "removeEventListener().");
      const list = this.#listeners.get(String(type));
      if (!list) return;
      const index = list.findIndex((e) => e.callback === callback);
      if (index >= 0) {
        list[index].removed = true;
        list.splice(index, 1);
      }
    }
    dispatchEvent(event) {
      if (!(event instanceof Event))
        throw new TypeError("argument is not an Event");
      if (__eventHooks.dispatching(event))
        throw new DOMException(
          "The event is already being dispatched.",
          "InvalidStateError");
      __eventHooks.begin(event, this);
      const current = this.#listeners.get(event.type) || [];
      const hasEventHandler = current.some((item) => item[__eventHandlerEntry]);
      // An unmanaged own/prototype on<type> property is workerd's legacy
      // event handler: it runs ahead of regular listeners, received with the
      // global object as `this`.
      const handler = hasEventHandler ? null : this["on" + event.type];
      // Copy: a listener may add or remove listeners mid-dispatch.
      const snapshot = (this.#listeners.get(event.type) || []).slice();
      if (typeof handler === "function" && !__eventHooks.stopImmediate(event))
        handler.call(globalThis, event);
      for (const item of snapshot) {
        if (__eventHooks.stopImmediate(event)) break;
        // A listener removed earlier in this dispatch does not run.
        if (item.removed) continue;
        if (item.once)
          this.removeEventListener(event.type, item.callback);
        if (typeof item.callback === "function")
          item.callback.call(this, event);
        else item.callback.handleEvent(event);
      }
      __eventHooks.end(event);
      return !event.defaultPrevented;
    }
  };
  __webidlTag(globalThis.EventTarget, "EventTarget");
  __webidlPrototype(globalThis.EventTarget);
}

// The global scope is itself an EventTarget.
if (typeof globalThis.addEventListener !== "function") {
  const globalTarget = new EventTarget();
  for (const name of
    ["addEventListener", "removeEventListener", "dispatchEvent"])
    globalThis[name] = globalTarget[name].bind(globalTarget);
}
if (!globalThis.MessageEvent) {
  // Workerd's MessageEvent (messageevent.c++). The five initializer members
  // are own, enumerable, non-writable data properties, installed in this
  // order; `ports` is a fresh array (the init array is copied, not adopted)
  // and every absent member takes its IDL default. `source` is only ever a
  // MessagePort; MessagePort itself installs after the harness, so the check
  // runs at construction, not here.
  globalThis.MessageEvent = class MessageEvent extends Event {
    // Rest parameter so the IDL constructor length is 0, as workerd's is.
    constructor(...args) {
      const type = args[0];
      const init = args[1];
      // A missing argument is an error, but Web IDL converts a present
      // non-string one (workerd constructs `new MessageEvent(5)` as "5").
      if (args.length === 0)
        throw new TypeError(
          "Failed to construct 'MessageEvent': constructor parameter 1 " +
          "is not of type 'string'.");
      if (init !== undefined && init !== null &&
          typeof init !== "object")
        throw new TypeError(
          "Failed to construct 'MessageEvent': constructor parameter 2 " +
          "is not of type 'Initializer'.");
      const options = init ?? {};
      let ports = [];
      if (options.ports !== undefined) {
        if (!Array.isArray(options.ports))
          throw new TypeError(
            "Incorrect type for the 'ports' field on 'Initializer': the " +
            "provided value is not of type 'Array'.");
        ports = Array.prototype.slice.call(options.ports);
        for (let index = 0; index < ports.length; index++) {
          if (typeof MessagePort !== "function" ||
              !(ports[index] instanceof MessagePort))
            throw new TypeError(
              `Incorrect type for array element ${index}: the provided ` +
              "value is not of type 'MessagePort'.");
        }
      }
      const source = options.source === undefined ? null : options.source;
      if (source !== null &&
          (typeof MessagePort !== "function" ||
           !(source instanceof MessagePort)))
        throw new TypeError(
          "Incorrect type for the 'source' field on 'Initializer': the " +
          "provided value is not of type 'MessagePort'.");
      super(`${type}`, options);
      const usv = (value) => {
        const text = String(value ?? "");
        return text.toWellFormed ? text.toWellFormed() : text;
      };
      Object.defineProperties(this, {
        ports: {
          value: ports, enumerable: true, writable: false,
          configurable: true,
        },
        source: {
          value: source, enumerable: true, writable: false,
          configurable: true,
        },
        lastEventId: {
          value: usv(options.lastEventId), enumerable: true, writable: false,
          configurable: true,
        },
        origin: {
          value: usv(options.origin), enumerable: true, writable: false,
          configurable: true,
        },
        data: {
          value: options.data === undefined ? null : options.data,
          enumerable: true, writable: false, configurable: true,
        },
      });
    }
  };
  // WebIDL reflection: enumerable own data members already, plus the
  // interface tag and the zero-length constructor (#206).
  __webidlTag(globalThis.MessageEvent, "MessageEvent");
  __webidlPrototype(globalThis.MessageEvent);
  __webidlLength(globalThis.MessageEvent);
}
if (!globalThis.CloseEvent) {
  globalThis.CloseEvent = class CloseEvent extends Event {
    // Own enumerable data members in workerd's order (#206).
    constructor(type, init = {}) {
      super(type, init);
      this.wasClean = !!init.wasClean;
      // `reason` is a USVString: a lone surrogate becomes U+FFFD rather than
      // travelling as an unpaired code unit.
      this.reason = String(init.reason || "").toWellFormed
        ? String(init.reason || "").toWellFormed()
        : String(init.reason || "").replace(
          /[\uD800-\uDFFF]/g,
          (unit, index, whole) => {
            const code = unit.charCodeAt(0);
            const next = whole.charCodeAt(index + 1);
            const prev = whole.charCodeAt(index - 1);
            const paired = code <= 0xDBFF
              ? next >= 0xDC00 && next <= 0xDFFF
              : prev >= 0xD800 && prev <= 0xDBFF;
            return paired ? unit : "\uFFFD";
          },
        );
      this.code = Number(init.code || 0);
    }
  };
  __webidlTag(globalThis.CloseEvent, "CloseEvent");
  __webidlPrototype(globalThis.CloseEvent);
}
if (!globalThis.ErrorEvent) {
  globalThis.ErrorEvent = class ErrorEvent extends Event {
    #message; #filename; #lineno; #colno; #error;
    constructor(type, init = {}) {
      super(type, init);
      this.#message = String(init.message ?? "");
      this.#filename = String(init.filename ?? "");
      this.#lineno = Number(init.lineno ?? 0);
      this.#colno = Number(init.colno ?? 0);
      this.#error = init.error;
    }
    get message() { return this.#message; }
    get filename() { return this.#filename; }
    get lineno() { return this.#lineno; }
    get colno() { return this.#colno; }
    get error() { return this.#error; }
  };
  __webidlTag(globalThis.ErrorEvent, "ErrorEvent");
  __webidlPrototype(globalThis.ErrorEvent);
}
if (!globalThis.DOMException) {
  const __domExceptionInstances = new __primWeakSet();
  __cello.__isDOMExceptionInstance = (value) =>
    __weakSetHas(__domExceptionInstances, value);
  // The legacy `code` member maps the error name to its constant, per
  // WebIDL; names outside the table (and every modern name) are 0.
  const legacy = {
    IndexSizeError: 1, HierarchyRequestError: 3, WrongDocumentError: 4,
    InvalidCharacterError: 5, NoModificationAllowedError: 7,
    NotFoundError: 8, NotSupportedError: 9, InUseAttributeError: 10,
    InvalidStateError: 11, SyntaxError: 12, InvalidModificationError: 13,
    NamespaceError: 14, InvalidAccessError: 15, TypeMismatchError: 17,
    SecurityError: 18, NetworkError: 19, AbortError: 20,
    URLMismatchError: 21, QuotaExceededError: 22, TimeoutError: 23,
    InvalidNodeTypeError: 24, DataCloneError: 25,
  };
  // A function, not a class extending Error: workerd's interface object
  // inherits no Error static (`DOMException.captureStackTrace` is undefined),
  // and a class's [[Prototype]] cannot be moved off Error without breaking
  // `super()` (#207). Constructing through Error with `new.target` keeps
  // `instanceof Error`, the stack and subclassing.
  const __domExceptionStacks = new __primWeakMap();
  globalThis.DOMException = function DOMException(message = "", name = "Error") {
    if (new.target === undefined)
      throw new TypeError(
        "Failed to construct 'DOMException': Please use the 'new' operator.");
    const instance = __primConstruct(Error, [message], new.target);
    // Workerd's own shape (#207): enumerable data members in the order
    // code, name, message, and an enumerable accessor for stack. Error
    // already created `message` and `stack` own properties, and redefining
    // one keeps its insertion position, so `message` is removed first and
    // both are re-added in order. The stack string is read after `name` is
    // set, because V8 formats its header from the error's name.
    delete instance.message;
    instance.code = legacy[name] ?? 0;
    instance.name = name;
    __primDefineProp(instance, "message", {
      value: String(message), writable: true, enumerable: true,
      configurable: true,
    });
    const stack = instance.stack;
    delete instance.stack;
    __weakSet(__domExceptionStacks, instance, stack);
    __primDefineProp(instance, "stack", {
      enumerable: true, configurable: true,
      get() { return __weakGet(__domExceptionStacks, this); },
      set(value) { __weakSet(__domExceptionStacks, this, value); },
    });
    __weakSetAdd(__domExceptionInstances, instance);
    return instance;
  };
  Object.setPrototypeOf(globalThis.DOMException.prototype, Error.prototype);
  // WebIDL legacy code constants, enumerable on both the interface
  // object and its prototype, in spec order.
  {
    const codes = [
      ["INDEX_SIZE_ERR", 1], ["DOMSTRING_SIZE_ERR", 2],
      ["HIERARCHY_REQUEST_ERR", 3], ["WRONG_DOCUMENT_ERR", 4],
      ["INVALID_CHARACTER_ERR", 5], ["NO_DATA_ALLOWED_ERR", 6],
      ["NO_MODIFICATION_ALLOWED_ERR", 7], ["NOT_FOUND_ERR", 8],
      ["NOT_SUPPORTED_ERR", 9], ["INUSE_ATTRIBUTE_ERR", 10],
      ["INVALID_STATE_ERR", 11], ["SYNTAX_ERR", 12],
      ["INVALID_MODIFICATION_ERR", 13], ["NAMESPACE_ERR", 14],
      ["INVALID_ACCESS_ERR", 15], ["VALIDATION_ERR", 16],
      ["TYPE_MISMATCH_ERR", 17], ["SECURITY_ERR", 18],
      ["NETWORK_ERR", 19], ["ABORT_ERR", 20],
      ["URL_MISMATCH_ERR", 21], ["QUOTA_EXCEEDED_ERR", 22],
      ["TIMEOUT_ERR", 23], ["INVALID_NODE_TYPE_ERR", 24],
      ["DATA_CLONE_ERR", 25],
    ];
    for (const [name, value] of codes) {
      const d = { value, writable: false, enumerable: true,
        configurable: false };
      Object.defineProperty(globalThis.DOMException, name, d);
      Object.defineProperty(globalThis.DOMException.prototype, name, d);
    }
  }
  __webidlTag(globalThis.DOMException, "DOMException");
}
// The realm's DOMException, captured before tenant code can replace the
// global: error classification must not follow a Worker's own global.
const __primDOMException = globalThis.DOMException;
// The host classifies a rejected Durable Object handler by this constructor,
// not by the global a Worker may have replaced.
__cello.__primDOMException = __primDOMException;
if (!globalThis.AbortSignal) {
  const __abortBrand = Symbol("abortSignal");
  // A constructed signal is the only thing the clone codec may refuse as one;
  // a forged prototype flattens to plain data (#221).
  const __abortSignalInstances = new __primWeakSet();
  __cello.$$isAbortSignalInstance = (value) =>
    __weakSetHas(__abortSignalInstances, value);
  globalThis.AbortSignal = class AbortSignal extends EventTarget {
    #aborted = false;
    #reason;
    static #expose = (__abortSignalImpl = (signal, reason) => {
      if (signal.#aborted) return;
      signal.#aborted = true;
      signal.#reason = reason;
      signal.dispatchEvent(new Event("abort"));
    });
    constructor() {
      // Per spec AbortSignal has no constructor: it is only reachable
      // through AbortController, AbortSignal.abort/timeout/any. The internal
      // paths pass the brand to get past this.
      if (arguments[0] !== __abortBrand) {
        throw new TypeError("Illegal constructor");
      }
      super();
      // No default reason: a fresh signal's `reason` is undefined until the
      // first abort, as workerd's is (the AbortError default applies to
      // `abort()` called with no argument, not to the signal's state).
      __weakSetAdd(__abortSignalInstances, this);
    }
    get aborted() { return this.#aborted; }
    get reason() { return this.#reason; }
    throwIfAborted() { if (this.#aborted) throw this.#reason; }
    static abort(reason = new DOMException("The operation was aborted", "AbortError")) {
      const c = new AbortController(); c.abort(reason); return c.signal;
    }
    static timeout(ms) {
      const c = new AbortController();
      // Unreferenced: nobody waits on this timer and nothing can cancel it,
      // so a referenced setTimeout would pin the event (and its admission
      // slot) until it fires. Node, Bun, and workerd all let the timeout die
      // with the request instead.
      __op_timer_unrefed(Number(ms) || 0).then(() => {
        try {
          c.abort(new DOMException(
            "The operation was aborted due to timeout", "TimeoutError",
          ));
        } catch {}
      }, () => {});
      return c.signal;
    }
    static any(signals) {
      // Workerd validates the parameter and every element before it uses
      // one, so a non-signal names the element instead of failing later with
      // "signal.addEventListener is not a function" (#184).
      if (!Array.isArray(signals))
        throw new TypeError(
          "Failed to execute 'any' on 'AbortSignal': parameter 1 is not of " +
          "type 'Array'.");
      for (let i = 0; i < signals.length; i++) {
        if (!(signals[i] instanceof globalThis.AbortSignal))
          throw new TypeError(
            `Incorrect type for array element ${i}: the provided value is ` +
            "not of type 'AbortSignal'.");
      }
      const c = new AbortController();
      for (const signal of signals) {
        if (signal.aborted) { c.abort(signal.reason); break; }
        signal.addEventListener("abort", () => c.abort(signal.reason), { once: true });
      }
      return c.signal;
    }
  };
  __primDefineProp(globalThis.AbortSignal.prototype, "onabort", {
    configurable: true,
    enumerable: true,
    get() {
      if (!(this instanceof globalThis.AbortSignal))
        throw __illegalInvocation();
      return __getEventHandler(this, "abort");
    },
    set(value) {
      if (!(this instanceof globalThis.AbortSignal))
        throw __illegalInvocation();
      __setEventHandler(this, "abort", value);
    },
  });
  __webidlTag(globalThis.AbortSignal, "AbortSignal");
  __webidlPrototype(globalThis.AbortSignal);
  __webidlStatics(globalThis.AbortSignal);
  __webidlLength(globalThis.AbortSignal);
  __cello.$$abortSignal = __abortSignal;
  globalThis.AbortController = class AbortController {
    #signal;
    constructor() { this.#signal = new AbortSignal(__abortBrand); }
    get signal() { return this.#signal; }
    abort(reason = new DOMException("The operation was aborted", "AbortError")) {
      __abortSignal(this.#signal, reason);
    }
  };
  __webidlTag(globalThis.AbortController, "AbortController");
  __webidlPrototype(globalThis.AbortController);
  __webidlLength(globalThis.AbortController);
}
if (!globalThis.Blob) {
  // A constructed Blob is the only thing the clone codec may treat as one;
  // a guest can reach `Blob.prototype` but not this set (#221). The bytes,
  // size and type are private slots, so a Worker sees the Blob surface only
  // (#170, #206).
  const __blobInstances = new __primWeakSet();
  __cello.__isBlobInstance = (value) => __weakSetHas(__blobInstances, value);
  globalThis.Blob = class Blob {
    #bytes; #size = 0; #type = "";
    static #expose = (() => {
      __cello.$$blobBytes = (blob) => blob.#bytes;
      __cello.$$setBlobBytes = (blob, bytes) => {
        blob.#bytes = bytes;
        blob.#size = bytes.byteLength;
      };
      // blob() re-serializes the content-type, so the type must be stored
      // verbatim rather than through the constructor's lower-casing.
      __cello.$$setBlobType = (blob, type) => {
        blob.#type = type;
      };
    })();
    constructor(parts = [], options = {}) {
      if (options && options.endings !== undefined)
        throw new Error(
          "The 'endings' field on 'Options' is not implemented.");
      // A type outside U+0020..U+007E is not a valid MIME type and is
      // dropped rather than stored.
      const rawType = String(options.type || "");
      this.#type = /^[\u0020-\u007e]*$/.test(rawType)
        ? rawType.toLowerCase() : "";
      __weakSetAdd(__blobInstances, this);
      // Two passes. First convert every part in order -- string
      // conversion runs user code (Symbol.toPrimitive), which may
      // resize a backing buffer. Buffers and views are carried through
      // as-is so a length-tracking view is measured *after* those side
      // effects, matching Workerd. Then allocate once and copy.
      //
      // The previous shape pushed every byte into a plain array with a
      // spread, costing roughly 8x the memory and exceeding the
      // argument limit on multi-megabyte parts.
      const sources = [];
      for (const part of parts) {
        if (part instanceof Blob) sources.push(__cello.$$blobBytes(part));
        else if (part instanceof ArrayBuffer ||
                 ArrayBuffer.isView(part)) sources.push(part);
        else sources.push(new TextEncoder().encode(String(part)));
      }
      // Every part goes through the slot reader, including a real
      // `Uint8Array`: returning the guest's object let the size and copy
      // below read its own `byteLength` (#130). A part that is not bytes
      // keeps its string form, as before.
      const chunks = sources.map((source) =>
        __hostChunk(source, "Blob parts must be bytes") ??
          new TextEncoder().encode(String(source)));
      let total = 0;
      for (const chunk of chunks) total += chunk.byteLength;
      const LIMIT = 134217728;
      if (total > LIMIT)
        throw new RangeError(
          `Blob size ${total} exceeds limit ${LIMIT}`);
      const bytes = new Uint8Array(total);
      let offset = 0;
      for (const chunk of chunks) {
        bytes.set(chunk, offset);
        offset += chunk.byteLength;
      }
      this.#bytes = bytes;
      this.#size = total;
    }
    get size() { return this.#size; }
    get type() { return this.#type; }
    async arrayBuffer() { return this.#bytes.slice().buffer; }
    async bytes() { return this.#bytes.slice(); }
    async text() { return new TextDecoder().decode(this.#bytes); }
    stream() {
      const bytes = this.#bytes;
      return new ReadableStream({
        start(controller) {
          if (bytes.byteLength) controller.enqueue(bytes.slice());
          controller.close();
        },
      });
    }
    [Symbol.for("nodejs.util.inspect.custom")]() {
      return `Blob { size: ${this.size}, type: '${this.type}' }`;
    }
    slice(start = 0, end = this.size, type = "") {
      // WebIDL [Clamp] long long: ToNumber, round to nearest with ties to
      // even, NaN becomes 0, negative counts from the end, then clamp to
      // [0, size]. Workerd's blob.c++ uses std::nearbyint for the rounding.
      const roundToEven = (n) => {
        if (!Number.isFinite(n)) return n;
        const floor = Math.floor(n);
        const diff = n - floor;
        if (diff < 0.5) return floor;
        if (diff > 0.5) return floor + 1;
        return floor % 2 === 0 ? floor : floor + 1;
      };
      const size = this.#size;
      const norm = (n, fallback) => {
        n = n === undefined ? fallback : +n;
        if (Number.isNaN(n)) return 0;
        n = roundToEven(n);
        if (n < 0) n += size;
        return Math.max(0, Math.min(n, size));
      };
      const a = norm(start, 0), b = norm(end, size);
      return new Blob(
        [this.#bytes.subarray(a, Math.max(a, b))], { type });
    }
  };
  __webidlTag(globalThis.Blob, "Blob");
  __webidlPrototype(globalThis.Blob);
}
if (!globalThis.File) {
  const __fileInstances = new __primWeakSet();
  __cello.__isFileInstance = (value) => __weakSetHas(__fileInstances, value);
  // WebIDL-ish per Workerd: name is required, name/lastModified are
  // brand-checked prototype getters (enumerable, matching the
  // workers_api_getters_setters_on_prototype flag), and lastModified
  // coerces via ToNumber (throws for BigInt), NaN becoming 0.
  globalThis.File = class File extends Blob {
    #name;
    #lastModified;
    constructor(parts, name, options = {}) {
      if (arguments.length < 2)
        throw new TypeError(
          "Failed to construct 'File': 2 arguments required, but " +
          `only ${arguments.length} present.`);
      super(parts, options);
      __weakSetAdd(__fileInstances, this);
      this.#name = String(name);
      const lm = options == null ? undefined : options.lastModified;
      if (lm === undefined) this.#lastModified = Date.now();
      else {
        const n = +lm; // ToNumber: throws for BigInt, like WebIDL
        // Workerd stores ToNumber's value, including a fraction and
        // +/-Infinity; only NaN becomes 0 (#179).
        this.#lastModified = Number.isNaN(n) ? 0 : n;
      }
    }
    get name() { return this.#name; }
    get lastModified() { return this.#lastModified; }
    [Symbol.for("nodejs.util.inspect.custom")]() {
      return `File { name: '${this.name}', ` +
        `lastModified: ${this.lastModified}, size: ${this.size}, ` +
        `type: '${this.type}' }`;
    }
  };
  __webidlTag(globalThis.File, "File");
  __webidlPrototype(globalThis.File);
}
if (!globalThis.FormData) {
// Byte offsets the multipart scanner compares against. A part body is
// arbitrary bytes, so every framing decision below is made on bytes.
const __CR = 13, __LF = 10, __DASH = 45;
const __bytesIndexOf = (haystack, needle, from) => {
  const last = haystack.length - needle.length;
  outer: for (let i = from; i <= last; i++) {
    for (let j = 0; j < needle.length; j++)
      if (haystack[i + j] !== needle[j]) continue outer;
    return i;
  }
  return -1;
};
// A boundary delimiter is a delimiter only at the start of a line (RFC 2046
// section 5.1.1). Searching for the bytes anywhere would let a binary part
// that happens to contain `--<boundary>` split itself, which is a corrupt
// upload rather than a parse error, so the caller never learns of it.
const __delimiterIndex = (bytes, delimiter, from) => {
  for (let at = from;;) {
    const found = __bytesIndexOf(bytes, delimiter, at);
    if (found < 0) return -1;
    if (found === 0 || bytes[found - 1] === __LF) return found;
    at = found + 1;
  }
};
// A `Content-Disposition` parameter, anchored to the start of a parameter:
// the parameter name must follow the header name or a `;`. An unanchored
// pattern found the `name=` inside `filename=`, so a part whose header wrote
// the filename first landed under the filename. The grammar does not
// constrain the parameter order, and both orders occur in the wild. Hoisted
// because the previous shape compiled a regex per parameter per part.
const __CD_NAME =
  /(?:^|;)\s*name\s*=\s*(?:"((?:[^"\\]|\\.)*)"|([^;]*))/i;
const __CD_FILENAME =
  /(?:^|;)\s*filename\s*=\s*(?:"((?:[^"\\]|\\.)*)"|([^;]*))/i;
// Body -> FormData for multipart/form-data and
// application/x-www-form-urlencoded. Kept out of the class so V8 only
// pre-parses it; the body is compiled on first actual formData() call.
//
// `bytes` is the undecoded body. A file part must reach `File` as the bytes
// that arrived: decoding the body first and slicing part bodies out of the
// string replaced every non-UTF-8 sequence with U+FFFD, and the re-encode in
// the `Blob` constructor then wrote those replacement bytes into the file.
__cello.__parseFormData = (bytes, contentType) => {
  const ct = String(contentType || "");
  if (/^\s*application\/x-www-form-urlencoded/i.test(ct)) {
    // This form is decoded as UTF-8, so a declared charset that is not UTF-8
    // cannot be honoured. Refuse rather than mis-decode.
    const charset = /;\s*charset\s*=\s*"?([^";]+)/i.exec(ct);
    if (charset && !/^utf-?8$/i.test(charset[1].trim()))
      throw new TypeError(
        `Unsupported charset "${charset[1].trim()}". FormData can only ` +
        "parse UTF-8 encoded bodies.");
    const form = new FormData();
    for (const [key, value] of new URLSearchParams(
      new TextDecoder().decode(bytes)))
      form.append(key, value);
    return form;
  }
  if (!/^\s*multipart\/form-data/i.test(ct))
    throw new TypeError(
      "Unrecognized Content-Type header value. FormData can only " +
      "parse the following MIME types: multipart/form-data, " +
      "application/x-www-form-urlencoded");
  const found = /boundary\s*=\s*(?:"([^"]*)"|([^;]+))/i.exec(ct);
  if (!found)
    throw new TypeError(
      "No boundary was found in the multipart/form-data " +
      "Content-Type header.");
  const boundary = (found[1] !== undefined ? found[1] : found[2]).trim();
  const form = new FormData();
  const delimiter = new TextEncoder().encode("--" + boundary);
  // Walk the delimiters rather than splitting on them, so that a body whose
  // framing is truncated or corrupt is refused instead of silently yielding
  // the parts that happened to parse. Only the framing is checked; a part's
  // own bytes are carried through unexamined. The preamble before the first
  // delimiter and the epilogue after the closing one are ignored.
  let cursor = __delimiterIndex(bytes, delimiter, 0);
  if (cursor < 0)
    throw new TypeError(
      "No boundary delimiter was found in the multipart/form-data body.");
  cursor += delimiter.length;
  for (;;) {
    // What follows a delimiter decides everything: "--" closes the body, a
    // line break opens another part, and anything else is malformed.
    if (bytes[cursor] === __DASH && bytes[cursor + 1] === __DASH) break;
    const lineBreak = bytes[cursor] === __CR && bytes[cursor + 1] === __LF
      ? 2
      : bytes[cursor] === __LF ? 1 : 0;
    if (lineBreak === 0)
      throw new TypeError(
        "A boundary delimiter must be followed by CRLF, LF, or \"--\".");
    cursor += lineBreak;
    const partStart = cursor;
    const next = __delimiterIndex(bytes, delimiter, partStart);
    if (next < 0)
      throw new TypeError(
        "The multipart/form-data body ended without a closing boundary " +
        "delimiter.");
    // The line break before a delimiter belongs to the delimiter, not to the
    // part it terminates.
    let chunkEnd = next;
    if (chunkEnd > partStart && bytes[chunkEnd - 1] === __LF) {
      chunkEnd -= 1;
      if (chunkEnd > partStart && bytes[chunkEnd - 1] === __CR) chunkEnd -= 1;
    }
    cursor = next + delimiter.length;
    // The headers end at the first blank line. Either line break can be CRLF
    // or a bare LF, which accepted inputs can contain.
    let headerEnd = -1, bodyStart = -1;
    for (let i = partStart; i < chunkEnd; i++) {
      const first = bytes[i] === __CR && bytes[i + 1] === __LF
        ? 2
        : bytes[i] === __LF ? 1 : 0;
      if (first === 0) continue;
      const after = i + first;
      const second = bytes[after] === __CR && bytes[after + 1] === __LF
        ? 2
        : bytes[after] === __LF ? 1 : 0;
      if (second === 0) continue;
      headerEnd = i;
      bodyStart = after + second;
      break;
    }
    if (headerEnd < 0)
      throw new TypeError(
        "A FormData part's headers must be terminated by a blank line.");
    // Part headers are text. Decoding this slice as UTF-8 keeps a non-ASCII
    // name or filename intact and cannot reach the part body.
    const rawHeaders = new TextDecoder().decode(
      bytes.subarray(partStart, headerEnd));
    const body = bytes.subarray(bodyStart, chunkEnd);
    let disposition = null;
    let type = "";
    for (const line of rawHeaders.split(/\r?\n/)) {
      const colon = line.indexOf(":");
      if (colon < 0) continue;
      const name = line.slice(0, colon).trim().toLowerCase();
      const value = line.slice(colon + 1).trim();
      if (name === "content-disposition") disposition = value;
      else if (name === "content-type") type = value;
    }
    if (disposition === null)
      throw new TypeError(
        "Content-Disposition header is required for each FormData " +
        "part.");
    const kind = disposition.split(";")[0].trim();
    if (kind.toLowerCase() !== "form-data")
      throw new TypeError(
        "Content-Disposition header for FormData part must have the " +
        "value \"form-data\", possibly followed by parameters. Got: " +
        "\"" + kind + "\"");
    const param = (pattern) => {
      const m = pattern.exec(disposition);
      if (!m) return undefined;
      const raw = m[1] !== undefined ? m[1] : (m[2] || "").trim();
      if (/\\$/.test(raw.replace(/\\\\/g, "")))
        throw new TypeError(
          "Name or filename can't end with backslash");
      return raw.replace(/\\(.)/g, "$1");
    };
    const name = param(__CD_NAME);
    if (name === undefined)
      throw new TypeError(
        "Content-Disposition header for FormData part must have a " +
        "name parameter.");
    const filename = param(__CD_FILENAME);
    // A part without a filename is an entry value, which the spec defines as a
    // string, so this one part is decoded as UTF-8. A file part keeps its
    // bytes.
    if (filename === undefined)
      form.append(name, new TextDecoder().decode(body));
    else
      form.append(
        name, new File([body], filename, { type: type || "" }));
  }
  return form;
};
  // Spec entry conversion: strings stay strings; a Blob becomes a File (a
  // File is renamed only when a filename is supplied).
  // A Blob appended without a filename is stored as a File named after the
  // entry key. That is workerd's choice; the WHATWG spec says "blob" (#188).
  const __formDataValue = (value, filename, name) => {
    if (!(value instanceof Blob)) return String(value);
    if (value instanceof File && filename === undefined) return value;
    return new File(
      [value],
      filename === undefined ? String(name) : String(filename),
      {
        type: value.type,
        lastModified:
          value instanceof File ? value.lastModified : undefined,
      },
    );
  };
  // The entry list is a private slot: `Object.keys(new FormData())` used to
  // expose the live backing array, so a worker could forge entries by
  // pushing into it (#170, #206).
  const __formDataInstances = new __primWeakSet();
  __cello.$$isFormDataInstance = (value) =>
    __weakSetHas(__formDataInstances, value);
  globalThis.FormData = class FormData {
    #entries = [];
    constructor() {
      __weakSetAdd(__formDataInstances, this);
    }
    append(name, value, filename) {
      const key = String(name);
      this.#entries.push(
        [key, __formDataValue(value, filename, key)]);
    }
    set(name, value, filename) {
      const key = String(name);
      value = __formDataValue(value, filename, key);
      // Spec: replace the first match in place, keeping its position,
      // and drop any later matches.
      const first = this.#entries.findIndex(([k]) => k === key);
      if (first < 0) { this.#entries.push([key, value]); return; }
      this.#entries[first] = [key, value];
      for (let i = this.#entries.length - 1; i > first; i--)
        if (this.#entries[i][0] === key) this.#entries.splice(i, 1);
    }
    get(name) {
      const row = this.#entries.find(([key]) => key === String(name));
      return row ? row[1] : null;
    }
    getAll(name) {
      return this.#entries.filter(([key]) => key === String(name)).map(([, value]) => value);
    }
    has(name) { return this.#entries.some(([key]) => key === String(name)); }
    delete(name) {
      const key = String(name);
      // Splice in place: the iterators below read the live list, so the
      // array identity must survive a delete during iteration.
      for (let i = this.#entries.length - 1; i >= 0; i--)
        if (this.#entries[i][0] === key) this.#entries.splice(i, 1);
    }
    // Iteration is live: the iterator holds an index and re-reads the
    // entry list, so entries appended during iteration are visited and
    // an exhausted iterator resumes if entries are added later. A
    // generator cannot do this -- once it returns it is done forever.
    #iterate(pick) {
      const self = this;
      let index = 0;
      const iterator = {
        next() {
          if (index >= self.#entries.length)
            return { value: undefined, done: true };
          return { value: pick(self.#entries[index++]), done: false };
        },
        [Symbol.iterator]() { return iterator; },
      };
      return iterator;
    }
    entries() { return this.#iterate((e) => [e[0], e[1]]); }
    keys() { return this.#iterate((e) => e[0]); }
    values() { return this.#iterate((e) => e[1]); }
    [Symbol.iterator]() { return this.entries(); }
    forEach(callback, thisArg) {
      if (typeof callback !== "function")
        throw new TypeError(
          "Failed to execute 'forEach' on 'FormData': parameter 1 is " +
          "not of type 'Function'.");
      for (const [key, value] of this.entries())
        callback.call(thisArg, value, key, this);
    }
  };
  // WebIDL enumerability, the interface tag and a zero-length constructor,
  // matching workerd's reflected shape (#171, #206).
  for (const key of Object.getOwnPropertyNames(FormData.prototype)) {
    if (key === "constructor") continue;
    const descriptor = Object.getOwnPropertyDescriptor(FormData.prototype, key);
    if (descriptor === undefined || descriptor.enumerable) continue;
    descriptor.enumerable = true;
    Object.defineProperty(FormData.prototype, key, descriptor);
  }
  Object.defineProperty(FormData.prototype, Symbol.toStringTag, {
    value: "FormData", configurable: true, writable: true, enumerable: false,
  });
  Object.defineProperty(FormData, "length", {
    value: 0, configurable: true, writable: false,
  });
}
// Node's Buffer lives in src/js/node_buffer.js, compiled
// lazily (LAZY_GLOBALS / LAZY_MODULES) on first use.
// Web API globals a real bundle references at module scope but that the
// prelude doesn't provide. Stub as empty classes (guarded so we never
// clobber a real prelude implementation). Enough to LOAD; every name in
// this first list has a real implementation elsewhere, so the empty class
// only exists for the load-order window.
for (const n of ["WebSocket", "EventTarget", "Event", "MessageEvent",
  "CloseEvent", "ErrorEvent", "SubtleCrypto", "TransformStream",
  "ReadableStream", "WritableStream", "ReadableStreamDefaultReader",
  "WritableStreamDefaultWriter",
  "ByteLengthQueuingStrategy", "CountQueuingStrategy",
  "TextEncoderStream", "TextDecoderStream"]) {
  if (!globalThis[n]) globalThis[n] = class {};
}
// A BroadcastChannel has no implementation anywhere in cello. An empty class
// would let `new BroadcastChannel(...)` hand back an inert object that fails
// far from the cause; the compat contract is "reject at first use", so the
// name loads but construction throws. (EventSource, MessageChannel, and
// MessagePort are real; their scripts run after the harness.) FileReader is
// not here: workerd has no such global, so neither does cello.
for (const n of ["BroadcastChannel"]) {
  if (!globalThis[n]) globalThis[n] = class {
    constructor() {
      throw new Error(n + " is not implemented in cello");
    }
  };
}
const __sockets = __cello.__sockets = new Map();
// Installed by the class below; the runtime's own paths (the DO hibernation
// hooks, the response and pair plumbing) drive a socket through these, so no
// host helper and no host field is a guest-visible member (#206).
let __wsHooks;
const __wsState = (ws) => __wsHooks.state(ws);
// Internal callers only (pairs, hibernation stubs, response sockets) pass a
// host id rather than a URL. A private token keeps a public numeric argument
// on the URL path, where workerd rejects it as an invalid URL.
const __wsInternalToken = Symbol("WebSocket internal");
// Workerd's legacy constructor validates with kj::Url::tryParse(... REMOTE_HREF,
// {percentDecode: false, allowEmpty: true}) before checking ws/wss. Match its
// scheme-qualified `scheme://authority` form and host character set.
const __wsLegacyUrl = (raw) => {
  const colon = raw.indexOf(":");
  if (colon < 0) return null;
  const scheme = raw.slice(0, colon);
  if (scheme.length === 0) return null;
  const isAlpha = (code) =>
    (code >= 0x41 && code <= 0x5a) || (code >= 0x61 && code <= 0x7a);
  const first = scheme.charCodeAt(0);
  if (!isAlpha(first)) return null;
  for (let i = 1; i < scheme.length; i++) {
    const code = scheme.charCodeAt(i);
    if (!isAlpha(code) && !(code >= 0x30 && code <= 0x39) &&
        code !== 0x2b && code !== 0x2d && code !== 0x2e) return null;
  }
  let rest = raw.slice(colon + 1);
  if (!rest.startsWith("//")) return null;
  rest = rest.slice(2);
  let authorityEnd = rest.length;
  for (let i = 0; i < rest.length; i++) {
    const code = rest.charCodeAt(i);
    if (code === 0x2f || code === 0x3f || code === 0x23) {
      authorityEnd = i;
      break;
    }
  }
  let authority = rest.slice(0, authorityEnd);
  const at = authority.indexOf("@");
  if (at >= 0) authority = authority.slice(at + 1);
  for (let i = 0; i < authority.length; i++) {
    const code = authority.charCodeAt(i);
    const alpha = isAlpha(code);
    const digit = code >= 0x30 && code <= 0x39;
    const hostPunct = code === 0x2e || code === 0x2d || code === 0x3a ||
      code === 0x5b || code === 0x5d || code === 0x5f;
    if (!alpha && !digit && !hostPunct) return null;
  }
  return { scheme: scheme.toLowerCase(), fragment: raw.includes("#") };
};
const __wsSendBytes = (data) => {
  const blob = __cello.__isBlobInstance(data);
  return blob
    ? __cello.$$blobBytes(data)
    : __hostChunk(
      data, "WebSocket.send accepts a string, ArrayBuffer, or view");
};
// Workerd's failed outbound connection settles with an Error carrying this
// message and a 1006 close whose reason is the connection-failure text.
const __WS_NETWORK_LOST = "Network connection lost.";
const __WS_FAILED_CLOSE_REASON = "Failed to establish websocket connection";
const __WS_DISCONNECTED_REASON =
  "WebSocket disconnected without sending Close frame.";
// Host transport protocol failures use code 1006 with the protocol message;
// an ordinary peer drop uses the exact workerd disconnect reason.
const __wsIsProtocolError = (code, reason, wasClean) =>
  !wasClean && code === 1006 && reason !== __WS_DISCONNECTED_REASON &&
  reason !== __WS_FAILED_CLOSE_REASON && reason !== "";
// Host dial failures cross the op boundary as strings. A non-101 response is
// marked with its status; every other dial failure is workerd's Network
// connection lost error.
const __wsDialError = (reason) => {
  const text = reason == null ? "" : String(reason.message ?? reason);
  const declined = /^websocket_declined:(\d+)$/.exec(text);
  if (declined) {
    const error = new TypeError(
      "Failed to establish the WebSocket connection: expected server to " +
      "reply with HTTP status code 101 (switching protocols), but received " +
      `${declined[1]} instead.`);
    return { message: `Uncaught TypeError: ${error.message}`, error };
  }
  // A tenant-egress refusal is a cello policy decision, not a network
  // failure: keep its detail visible instead of workerd's generic text.
  if (text.includes("egress policy refused")) {
    const error = new Error(text);
    return { message: text, error };
  }
  const error = new Error(__WS_NETWORK_LOST);
  return { message: `Uncaught Error: ${error.message}`, error };
};
const __wsSetOpenProtocol = (state, protocol) => {
  if (__cell.compat?.websocketStandardUrlAndExtensions === true) {
    state.protocol = protocol;
    state.extensions = "";
  } else {
    // Legacy workerd reports null for a protocol/extension the server did not
    // select once the connection is open.
    state.protocol = protocol === "" ? null : protocol;
    state.extensions = null;
  }
};
// Workerd's LegacyWebSocketAdapter::getReadyState(): a close frame queued or
// received puts the socket in CLOSING, and both directions together (or a
// connection error) in CLOSED. A socket whose transport was released before
// open still reports OPEN.
const __wsSyncState = (state) => {
  if (state.errorClosed || (state.closedIncoming && state.outgoingClose)) {
    state.readyState = 3;
  } else if (state.closedIncoming || state.outgoingClose) {
    state.readyState = 2;
  } else if (state.connecting) {
    state.readyState = 0;
  } else {
    state.readyState = 1;
  }
};
globalThis.WebSocket = class WebSocket extends EventTarget {
  #s;
  static #expose = (__wsHooks = {
    state: (ws) => ws.#s,
    open: (ws, protocol) => ws.#open(protocol),
    dispatchMessage: (ws, data) => ws.#dispatchMessage(data),
    dispatchClose: (ws, code, reason, wasClean) =>
      ws.#dispatchClose(code, reason, wasClean),
    dispatchError: (ws, message) => ws.#dispatchError(message),
    receiveClose: (ws, code, reason, wasClean, from) =>
      ws.#dispatchClose(code, reason, wasClean, false, from),
    flushPending: (ws) => ws.#flushPending(),
    flushToPeer: (ws) => ws.#flushToPeer(),
    startPump: (ws) => ws.#startPump(),
  });
  // The spec names, which workerd exposes and real bundles use. cello only
  // had the READY_STATE_* aliases, which no other runtime defines. Static
  // fields are enumerable, as workerd's interface statics are.
  static CONNECTING = 0;
  static OPEN = 1;
  static CLOSING = 2;
  static CLOSED = 3;
  static READY_STATE_CONNECTING = 0;
  static READY_STATE_OPEN = 1;
  static READY_STATE_CLOSING = 2;
  static READY_STATE_CLOSED = 3;
  constructor(id, protocols = [], boundTarget = null, internal = null) {
    super();
    const internalSocket = internal === __wsInternalToken;
    const dialed = boundTarget === null && !internalSocket;
    const inputUrl = dialed ? `${id}` : null;
    // A socket bound to a Durable Object's socket behaves like a dialed one
    // in every way that matters here: the host carries its frames, so every
    // operation goes out through `__ws_*` on this id rather than to a peer
    // in this heap.
    const outbound = dialed || boundTarget !== null;
    this.#s = {
      outbound,
      dialed,
      boundTarget,
      bound: false,
      released: false,
      discardedBytes: 0,
      id: outbound ? __ws_alloc() : Number(id),
      attachment: undefined,
      pendingAttachment: undefined,
      target: null,
      accepted: false,
      // Accepting for hibernation is a second, distinct acceptance:
      // workerd refuses `acceptWebSocket()` once either form ran.
      hibernationAccepted: false,
      hibernatable: false,
      pending: [],
      // Workerd's close-handshake state (LegacyWebSocketAdapter::Native):
      // `outgoingClose` is `outgoingClose.hasStarted()`, set when close()
      // queues a frame or when a received close is answered automatically;
      // `closedIncoming` is the peer's close (or a transport end);
      // `errorClosed` is a connection error. `connecting` is AwaitingConnection.
      outgoingClose: false,
      closeHold: false,
      closedIncoming: false,
      errorClosed: false,
      aborted: false,
      connecting: outbound,
      allowHalfOpen: __cell.compat?.websocketAutoReplyToClose === false,
      // Pending deliveries to a hibernation-accepted end. Each event waits
      // for its handler to start, not finish, preserving dispatch order
      // while allowing a handler to await a later event.
      hibEvents: [],
      hibDraining: false,
      hibClosing: false,
      autoResponseAt: null,
      hibernationReleased: false,
      pinScope: "",
      // The other end of an in-isolate upgrade (a WebSocketPair served over
      // a same-script service binding); frames route to it directly instead
      // of through the host connection.
      loopback: null,
      peer: null,
      tags: [],
      polled: false,
      pumping: false,
      // The cell this socket's unaccepted backlog is charged to. Set from
      // the host's answer on an upgrade, because a post-response
      // continuation has no actor scope left (#254).
      scope: "",
      readyState: outbound ? 0 : 1,
      binaryType: __cell.compat?.websocketStandardBinaryType
        ? "blob"
        : "arraybuffer",
      // A server-side socket has no URL, and reports null rather than an
      // empty string -- workerd's inspect output pins this. A socket that
      // came back from an upgrade has none either: nothing in this isolate
      // dialed it.
      url: dialed ? inputUrl : null,
      protocol: "",
      extensions: "",
    };
    const state = this.#s;
    if (boundTarget !== null) {
      // The caller drives this socket itself, exactly as a Worker drives one
      // it opened. The host pipe is not built until `accept()`, so a
      // response passed straight back out is left alone.
      state.polled = true;
      state.target = boundTarget;
    }
    if (dialed) {
      const standard = __cell.compat?.websocketStandardUrlAndExtensions === true;
      // workerd validates the URL in the constructor and throws
      // synchronously; letting the connector reject later would surface a
      // scheme mistake as a network failure instead of a TypeError.
      let requestedUrl = inputUrl;
      if (standard) {
        let parsed;
        try {
          parsed = new URL(inputUrl);
        } catch {
          throw new DOMException(
            "WebSocket Constructor: The url is invalid.",
            "SyntaxError");
        }
        const scheme = parsed.protocol;
        if (scheme !== "ws:" && scheme !== "wss:" &&
            scheme !== "http:" && scheme !== "https:") {
          throw new DOMException(
            "WebSocket Constructor: The url scheme must be ws, wss, http or https.",
            "SyntaxError");
        }
        if (parsed.href.includes("#")) {
          throw new DOMException(
            "WebSocket Constructor: The url fragment must be empty.",
            "SyntaxError");
        }
        if (scheme === "http:") parsed.protocol = "ws:";
        else if (scheme === "https:") parsed.protocol = "wss:";
        requestedUrl = parsed.href;
      } else {
        const parsed = __wsLegacyUrl(inputUrl);
        if (parsed === null) {
          throw new DOMException(
            "WebSocket Constructor: The url is invalid.",
            "SyntaxError");
        }
        if (parsed.scheme !== "ws" && parsed.scheme !== "wss") {
          throw new DOMException(
            "WebSocket Constructor: The url scheme must be ws or wss.",
            "SyntaxError");
        }
        if (parsed.fragment) {
          throw new DOMException(
            "WebSocket Constructor: The url fragment must be empty.",
            "SyntaxError");
        }
      }
      state.url = requestedUrl;
      // A Durable Object socket is pushed events by the host so it can revive
      // a hibernated cell. A Worker socket has no cell: the isolate polls it,
      // and it lives and dies with the request, which is the lifetime
      // Cloudflare gives one too.
      const scope = __currentActorScope();
      state.polled = !scope;
      const stringProtocols = typeof protocols === "string";
      const requested = stringProtocols
        ? [protocols]
        : Array.from(protocols, String);
      for (const value of requested) {
        // RFC 6455 subprotocols are HTTP tokens; a space or separator would
        // otherwise be smuggled into the Sec-WebSocket-Protocol header.
        if (!/^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$/.test(value)) {
          throw new DOMException(
            stringProtocols
              ? "WebSocket Constructor: The protocol header token is invalid."
              : "WebSocket Constructor: One of the protocol header tokens is invalid.",
            "SyntaxError");
        }
      }
      const seen = new Set();
      for (const value of requested) {
        // The spec compares protocols case-insensitively with the standard
        // flag; without it the comparison stays case-sensitive, as workerd's
        // legacy constructor did.
        const key = standard ? value.toLowerCase() : value;
        if (seen.has(key)) {
          throw new DOMException(
            "WebSocket Constructor: The protocols header cannot have repeating values.",
            "SyntaxError");
        }
        seen.add(key);
      }
      __sockets.set(state.id, this);
      // Whose section this dial belongs to: a nested section that is still
      // open holds the open/error dispatch until it drains, like every
      // other subrequest completion, resolve and reject alike (#268).
      const hold = __captureNestedHold();
      const held = (dispatch) => hold === undefined ? dispatch :
        (...args) => { __holdNestedSections(hold).then(() => dispatch(...args)); };
      __ws_policy(state.id, state.allowHalfOpen);
      const connection = __ws_connect(
        state.id, scope, requestedUrl, JSON.stringify(requested));
      __registerWaitUntil(connection);
      if (state.polled) this.#startPump();
      connection.then(held((protocol) => {
        if (state.released) {
          // The dial resolved after close() cancelled it. workerd never
          // opens a cancelled dial: it settles with error and close.
          __ws_close(state.id, 1000, "");
          this.#dispatchClose(1006, __WS_FAILED_CLOSE_REASON, false, true);
          return;
        }
        if (!state.connecting) return;
        this.#open(protocol);
      }), held((error) => {
        if (state.released) {
          this.#dispatchClose(1006, __WS_FAILED_CLOSE_REASON, false, true);
          return;
        }
        state.connecting = false;
        state.closedIncoming = true;
        state.errorClosed = true;
        state.aborted = true;
        state.released = true;
        __wsSyncState(state);
        __sockets.delete(state.id);
        this.dispatchEvent(new ErrorEvent("error", __wsDialError(error)));
        const event = new CloseEvent("close", {
          code: 1006, reason: __WS_FAILED_CLOSE_REASON, wasClean: false,
        });
        __cello.$$trustEvent(event);
        this.dispatchEvent(event);
      }));
    }
  }
  #open(protocol) {
    const state = this.#s;
    if (!state.connecting) return;
    __wsSetOpenProtocol(state, protocol);
    state.connecting = false;
    // An established dial is already accepted; a fetch upgrade waits for the
    // application's accept() to flush its pre-accept backlog and claim it.
    if (state.dialed) state.accepted = true;
    __wsSyncState(state);
    this.dispatchEvent(new Event("open"));
  }
  get readyState() { return this.#s.readyState; }
  // Frames sent while a dial was cancelled before it connected are counted
  // like workerd's released adapter; ordinary sends report zero.
  get bufferedAmount() { return this.#s.discardedBytes; }
  get url() { return this.#s.url; }
  get protocol() { return this.#s.protocol; }
  get extensions() { return this.#s.extensions; }
  get binaryType() { return this.#s.binaryType; }
  // The spec ignores an unrecognised value rather than throwing.
  set binaryType(value) {
    if (value === "blob" || value === "arraybuffer")
      this.#s.binaryType = value;
  }
  // The pump ends only when the socket closes, so it must NOT be registered
  // as waitUntil work: that would hold the request open for as long as the
  // socket lives, and the host reclaims an abandoned socket only once the
  // request has retired. Its `__ws_next` ops are driven while the request
  // runs and normally resolve with the host's 1001 "request ended" close.
  // They resolve as 1006 only if the sender disappears without a close frame.
  #startPump() {
    const state = this.#s;
    if (state.pumping) return;
    state.pumping = true;
    this.#pump().catch(() => {});
  }
  // Drain the host queue for an isolate-polled socket. Each `__ws_next` is an
  // ordinary async op the request owns; a request that retires with the
  // socket still open closes it, which ends this loop with a close frame.
  async #pump() {
    const state = this.#s;
    for (;;) {
      const frame = await __ws_next(state.id);
      const tag = frame[0];
      const body = frame.subarray(1);
      if (tag === 0) {
        this.#dispatchMessage(new TextDecoder().decode(body));
      } else if (tag === 1) {
        this.#dispatchMessage(
          body.buffer.slice(body.byteOffset, body.byteOffset + body.byteLength),
        );
      } else if (tag === 2) {
        this.#open(new TextDecoder().decode(body));
      } else if (tag === 4) {
        this.#dispatchError(new TextDecoder().decode(body));
        return;
      } else {
        const info = JSON.parse(new TextDecoder().decode(body));
        this.#dispatchClose(
          info.code, info.reason, info.wasClean,
          false, null, info.hostAutoReplied === true);
        return;
      }
    }
  }
  // Deliver whatever this end queued before it had somewhere to send.
  #flushToPeer() {
    const state = this.#s;
    const peer = state.loopback;
    if (!peer) return;
    for (const frame of state.pending.splice(0)) {
      if (frame[0] === "send") {
        queueMicrotask(() => __wsHooks.dispatchMessage(peer, frame[1]));
      } else if (frame[0] === "send-binary") {
        const data = frame[1];
        const bytes = data instanceof ArrayBuffer
          ? data
          : data.buffer.slice(data.byteOffset, data.byteOffset + data.byteLength);
        queueMicrotask(() => __wsHooks.dispatchMessage(peer, bytes));
      } else {
        queueMicrotask(() =>
          __wsHooks.receiveClose(peer, frame[1], frame[2], true, this));
      }
    }
  }
  accept(options) {
    const state = this.#s;
    if (state.dialed) {
      // workerd's WebSocket adapter: an established dial has already
      // accepted internally, while CONNECTING/Released/closed dials refuse.
      if (state.released) {
        throw new TypeError(
          "Can't accept() WebSocket that was already used in a response.");
      }
      if (state.readyState === WebSocket.READY_STATE_CONNECTING) {
        throw new TypeError(
          "Websockets obtained from the 'new WebSocket()' constructor " +
          "cannot call accept");
      }
      if (state.readyState === WebSocket.READY_STATE_CLOSED) {
        throw new TypeError(
          "Can't accept() WebSocket that was already used in a response.");
      }
    }
    // workerd's AcceptOptions: `allowHalfOpen` overrides the compat default
    // for whether a received Close frame is answered automatically.
    let allowHalfOpen = state.allowHalfOpen;
    if (options !== undefined && options !== null) {
      const opts = __bindingOptions(
        options, "accept", "WebSocket", 1, "AcceptOptions");
      if (opts.allowHalfOpen !== undefined)
        allowHalfOpen = Boolean(opts.allowHalfOpen);
    }
    if (state.hibernationAccepted || state.hibernatable) {
      if (state.hibernationReleased || state.released)
        throw new TypeError(
          "Can't accept() WebSocket that was already used in a response.");
      throw new TypeError(
        "Can't accept() WebSocket after enabling hibernation.");
    }
    if (state.released)
      throw new TypeError(
        "Can't accept() WebSocket that was already used in a response.");
    // A repeated accept() is idempotent in workerd: it returns before
    // reading options, so a later call cannot change allowHalfOpen.
    if (state.accepted) return;
    state.allowHalfOpen = allowHalfOpen;
    state.accepted = true;
    state.pendingAttachment = undefined;
    // An outbound or already-host-targeted socket announces its reply policy
    // now; a pair's server end announces it when its 101 reaches the host.
    if (state.outbound || state.target)
      __ws_policy(state.id, allowHalfOpen);
    // A pair used directly, without being returned through a 101 response,
    // still has to carry frames once both ends are accepted. cello only
    // linked a pair on the upgrade path, so such a pair queued forever.
    const peerState = state.peer ? __wsState(state.peer) : null;
    if (!state.outbound && peerState) {
      const scope = __currentActorScope();
      if (scope) {
        try {
          __ws_local_pin(state.id, scope, 1);
          state.pinScope = scope;
        } catch {}
      }
    }
    if (peerState && (peerState.accepted || peerState.hibernationAccepted) &&
        !peerState.released && !state.loopback) {
      state.loopback = state.peer;
      peerState.loopback = this;
      this.#flushToPeer();
      __wsHooks.flushToPeer(state.peer);
    }
    // A socket obtained from a `fetch()` upgrade is already connected and
    // delivers nothing until it is accepted; this is where it starts.
    const early = state.beforeAccept;
    if (early && !early.scheduled) {
      if (early.messages.length || early.close) {
        early.scheduled = true;
        // A host-carried socket whose peer already closed before accept:
        // workerd's read loop starts at accept() and queues the reciprocal
        // Close under the now-effective policy before dispatching.
        if (early.close && early.close[2] && !state.allowHalfOpen &&
            !state.outgoingClose && !state.released && !state.errorClosed &&
            !state.aborted) {
          state.outgoingClose = true;
          __wsSyncState(state);
          __ws_close(state.id, early.close[0], early.close[1]);
        }
        // The caller of an async opener installs listeners in a later
        // microtask. Yield a turn and keep queuing so live frames cannot
        // pass the greeting. workerd holds the peer's greeting and close on
        // the socket exactly this long: an unaccepted socket stays OPEN.
        __op_timer(__timer_alloc(), 0).then(() => {
          // A close or a cell release may have dropped this backlog first;
          // only the socket still holding it gives its bytes back, once.
          const held = state.beforeAccept === early;
          state.beforeAccept = null;
          if (!held) return;
          __wsReleaseBytes(state, early);
          __wsReleaseRetained(this);
          // A throwing listener must not swallow the frames behind it or the
          // close: report it the way an uncaught listener error is reported,
          // and keep the batch in order.
          for (const data of early.messages) {
            try {
              this.#dispatchMessage(data);
            } catch (error) {
              reportError(error);
            }
          }
          if (early.close) {
            try {
              this.#dispatchClose(...early.close);
            } catch (error) {
              reportError(error);
            }
          }
        });
      } else {
        __wsDropUnaccepted(this);
      }
    }
    if (state.outbound) {
      // Bind before the pump: the op registers this socket's queue on this
      // thread, so the first `__ws_next` cannot run ahead of it. An
      // established fetch upgrade is already OPEN but still needs its pump.
      if (state.boundTarget !== null && !state.bound) {
        state.bound = true;
        __ws_bind_target(
          state.id,
          JSON.stringify(state.boundTarget),
          __currentActorScope(),
        );
      }
      state.connecting = false;
      __wsSyncState(state);
      if (state.polled) this.#startPump();
    }
  }
  send(data) {
    const state = this.#s;
    // Workerd checks the queued Close before anything else in the body: a
    // send after close() is a TypeError, not InvalidStateError.
    if (state.outgoingClose)
      throw new TypeError("Can't call WebSocket send() after close().");
    if (state.released || state.aborted) {
      const bytes = __wsSendBytes(data);
      const size = bytes !== null
        ? bytes.byteLength
        : new TextEncoder().encode(String(data)).byteLength;
      state.discardedBytes += size;
      return;
    }
    // Workerd (web-socket.c++ send): a socket no accept() or
    // state.acceptWebSocket() has claimed has no transport on either end,
    // and sending is an error rather than a frame dropped without a trace.
    if (!state.accepted && !state.hibernationAccepted && !state.hibernatable)
      throw new TypeError(
        "You must call one of accept() or state.acceptWebSocket() on this " +
        "WebSocket before sending messages.");
    // Bytes come from the internal slots (#130); a Blob sends its bytes as a
    // binary frame (workerd send()'s union includes Blob), anything else is
    // text.
    const bytes = __wsSendBytes(data);
    const binary = bytes !== null;
    const text = binary ? null : String(data);
    if (state.loopback) {
      const peer = state.loopback;
      // `#dispatchMessage` converts an ArrayBuffer per `binaryType`, so hand
      // it the copy's buffer, as `data.slice(0)` did before #130.
      const message = binary ? bytes.slice().buffer : text;
      queueMicrotask(() => __wsHooks.dispatchMessage(peer, message));
      return;
    }
    // A pair socket whose other end has not been claimed yet buffers in the
    // in-heap pipe, even when a hibernation acceptance gave this end a host
    // target. A socket whose peer was handed off in a 101 response sends
    // through the host target instead.
    const peerState = state.peer ? __wsState(state.peer) : null;
    if (peerState !== null && !peerState.released) {
      // Copy at send: the frame waits in the queue, and workerd snapshots the
      // bytes the caller passed rather than aliasing its buffer (#130).
      state.pending.push([
        binary ? "send-binary" : "send", binary ? bytes.slice() : text,
      ]);
      return;
    }
    // The pending queue belongs to an inbound pair socket that has been
    // accepted but not yet bound to a host transport. An outbound socket is
    // already bound -- queueing here would silently swallow its frames.
    if (!state.outbound && state.accepted && !state.target) {
      state.pending.push([
        binary ? "send-binary" : "send", binary ? bytes.slice() : text,
      ]);
      return;
    }
    if (binary) __ws_send_binary(state.id, bytes);
    else __ws_send(state.id, text);
  }
  close(...args) {
    const code = args.length > 0 ? args[0] : undefined;
    const reason = args.length > 1 ? args[1] : undefined;
    const hasCode = code !== undefined;
    const hasReason = reason !== undefined;
    // workerd's JSG binding converts supplied arguments before the method
    // body: the optional int close code truncates toward zero, maps NaN and
    // the infinities to 0, and refuses values outside int32; the USVString
    // reason converts next.
    let wanted = 1000;
    if (hasCode) {
      const numeric = +code;
      wanted = Number.isFinite(numeric) ? Math.trunc(numeric) : 0;
      if (wanted < -2147483648 || wanted > 2147483647) {
        throw new TypeError(
          "Value out of range. Must be between -2147483648 and 2147483647 (inclusive).");
      }
    }
    const reasonText = hasReason ? `${reason}` : "";
    // workerd parity, not the WHATWG-only 1000/3000-4999 rule: an endpoint
    // may send 1000, the 1001-1014 application range, and 3000-4999. The
    // reserved no-status codes (1004, 1005, 1006, 1015) must never appear on
    // the wire, so they stay refused. Refusing the 1008 policy-violation
    // close dropped a Worker's refusal on the floor: the listener threw,
    // and the client hung (upstream #279). A supplied code is validated
    // before the reason checks, matching workerd's close() order.
    if (hasCode) {
      const reserved = wanted === 1004 || wanted === 1005 || wanted === 1006 ||
        wanted === 1015;
      if (!(wanted >= 1000 && wanted <= 4999) || reserved) {
        throw new DOMException(
          `Invalid WebSocket close code: ${wanted}.`,
          "InvalidAccessError");
      }
    }
    // RFC 6455 5.5: the close frame body is at most 125 bytes, two of which
    // are the code. Measured in UTF-8, so a multibyte reason can exceed the
    // cap at well under 123 characters.
    if (hasReason &&
        new TextEncoder().encode(reasonText).length > 123) {
      throw new DOMException(
        "WebSocket close reason must not be longer than 123 bytes when UTF-8 encoded.",
        "SyntaxError");
    }
    if (!hasCode && hasReason) {
      throw new DOMException(
        "If you specify a WebSocket close reason, you must also specify a code.",
        "InvalidAccessError");
    }
    const state = this.#s;
    // Workerd's close() order: AwaitingConnection cancels the dial and leaves
    // the adapter Released; then shouldIgnoreClose() makes a second close, a
    // Released handoff, or an aborted socket a silent no-op. Argument
    // validation above still ran for those.
    if (state.outbound && state.dialed && state.connecting) {
      // workerd cancels the handshake and keeps its adapter's Released
      // state, whose readyState reads OPEN until the cancelled connection
      // settles with error/close.
      state.released = true;
      state.connecting = false;
      __wsSyncState(state);
      return;
    }
    if (state.released || state.outgoingClose || state.aborted) return;
    // Workerd refuses a socket no accept() or state.acceptWebSocket() has
    // claimed, using the same accept-refusal TypeError send() uses.
    if (!state.accepted && !state.hibernationAccepted && !state.hibernatable)
      throw new TypeError(
        "You must call one of accept() or state.acceptWebSocket() on this " +
        "WebSocket before sending messages.");
    // A close while a fetch upgrade has not been accepted drops the greeting:
    // a later accept() must not replay frames ahead of this close. When the
    // peer already closed too, that buffered close was the last host event
    // this socket would ever route: no host event can end it now, so forget
    // the id and complete the close here.
    if (state.beforeAccept) {
      const peerClose = state.beforeAccept.close;
      __wsForgetUnaccepted(this);
      if (peerClose) {
        this.#dispatchClose(...peerClose);
        return;
      }
    }
    state.outgoingClose = true;
    __wsSyncState(state);
    if (state.outbound) {
      __ws_close(state.id, wanted, reasonText);
      return;
    }
    const peerState = state.peer ? __wsState(state.peer) : null;
    if (peerState !== null && !peerState.released) {
      if (state.loopback) {
        const peer = state.loopback;
        queueMicrotask(() =>
          __wsHooks.receiveClose(peer, wanted, reasonText, true, this));
      } else {
        state.pending.push(["close", wanted, reasonText]);
      }
      if (state.closedIncoming) this.#releaseLocalPin();
      return;
    }
    if (state.accepted && !state.target) {
      state.pending.push(["close", wanted, reasonText]);
      return;
    }
    __ws_close(state.id, wanted, reasonText);
  }
  #flushPending() {
    const state = this.#s;
    const pending = state.pending.splice(0);
    for (const frame of pending) {
      if (frame[0] === "send") __ws_send(state.id, frame[1]);
      else if (frame[0] === "send-binary") {
        // The queue holds an internal view: send() read the guest's bytes
        // from the internal slots when it queued the frame (#130).
        __ws_send_binary(state.id, frame[1]);
      }
      else __ws_close(state.id, frame[1], frame[2]);
    }
  }
  serializeAttachment(value) {
    // Structured clone, not JSON: Cloudflare accepts anything cloneable
    // here, so a Date must come back a Date and a Map a Map.
    const encoded = __scEncodeStrict(value);
    const state = this.#s;
    state.attachment = value;
    // A pair end keeps its own attachment: both ends share the host id, so
    // only the hibernation-accepted end (or a socket with no pair peer)
    // persists to the registry entry. Before `ctx.acceptWebSocket()` the
    // entry does not exist yet, so stash the bytes for it (#335, #329).
    if (state.peer !== null && !state.hibernationAccepted && !state.hibernatable) {
      state.pendingAttachment =
        state.outbound || state.accepted ? undefined : encoded;
      return;
    }
    state.pendingAttachment =
      state.outbound || state.accepted || state.hibernatable || state.hibernationAccepted
        ? undefined
        : encoded;
    __ws_attachment_set(state.id, encoded);
  }
  deserializeAttachment() { return this.#s.attachment; }
  // Deliver one frame arriving on a hibernation-accepted end (this socket's
  // own acceptance decides). Workerd's hibernation read loop dispatches
  // events in order, checking the auto-response pair before each message and
  // never auto-replying to a Close frame. Handlers may await a later event,
  // so only the start of each handler is ordered; queued payload bytes are
  // bounded per socket.
  #deliverHibernatable(kind, payload) {
    const state = this.#s;
    const scope = state.target?.scope || state.scope || __currentActorScope();
    if (!scope) return Promise.resolve();
    if (kind === "close" || kind === "error") {
      if (state.hibClosing || state.closedIncoming) return Promise.resolve();
      state.hibClosing = true;
    } else if (state.hibClosing || state.closedIncoming) {
      return Promise.resolve();
    }
    // Workerd's hibernation loop awaits each handler before receiving the next
    // message, so the pair's pump backpressures rather than dropping after a
    // successful send(). Retain every admitted event up to the isolate's own
    // memory limit, as workerd does; no per-socket byte cap applies here.
    state.hibEvents.push({ kind, payload });
    if (!state.hibDraining) {
      state.hibDraining = true;
      this.#drainHibernatable(scope, state);
    }
    return Promise.resolve();
  }
  async #drainHibernatable(scope, state) {
    try {
      while (state.hibEvents.length > 0) {
        const event = state.hibEvents.shift();
        if (event.kind === "error") {
          try {
            await __wsLocalHibInvoke(scope, state.id, event.kind, event.payload);
          } catch (error) {
            reportError(error);
          }
          continue;
        }
        if (event.kind === "message") {
          let response = null;
          try {
            response = __ws_auto_response_match(state.id, scope, event.payload);
          } catch (error) {
            reportError(error);
          }
          if (response !== null) {
            try {
              const ms = __ws_auto_response_ts(state.id);
              if (ms !== null) state.autoResponseAt = ms;
            } catch {}
            if (!state.outgoingClose && !state.hibernationReleased) {
              if (state.loopback) {
                const peer = state.loopback;
                queueMicrotask(() => __wsHooks.dispatchMessage(peer, response));
              } else if (state.peer) {
                state.pending.push(["send", response]);
              } else {
                __ws_send(state.id, response);
              }
            }
            continue;
          }
        }
        try {
          await __wsLocalHibInvoke(scope, state.id, event.kind, event.payload);
        } catch (error) {
          reportError(error);
        }
      }
    } finally {
      state.hibDraining = false;
      if (state.hibEvents.length > 0) {
        state.hibDraining = true;
        this.#drainHibernatable(scope, state);
      }
    }
  }
  #releaseLocalPin() {
    const state = this.#s;
    if (!state.pinScope) return;
    const scope = state.pinScope;
    state.pinScope = "";
    try { __ws_local_pin(state.id, scope, 0); } catch {}
  }
  #dispatchMessage(data) {
    const state = this.#s;
    // A hibernation-accepted end gets the DO handler, not a JS message event
    // (the host-driven path reaches the same handlers through
    // `__cello.__wsMessage`/`__wsBinary` directly).
    if (state.hibernationAccepted || state.hibernatable) {
      if (state.closedIncoming || state.hibClosing) return;
      if (typeof data === "string") {
        this.#deliverHibernatable("message", data);
      } else {
        const bytes = data instanceof ArrayBuffer ? new Uint8Array(data) : data;
        this.#deliverHibernatable("binary", bytes);
      }
      return;
    }
    const pending = state.beforeAccept;
    if (pending) {
      if (state.readyState === WebSocket.READY_STATE_CLOSING) return;
      // Bound this socket's backlog by the per-message cap, the way the pipe
      // ledgers are: a message is refused only when the backlog already
      // holds the cap, so nothing one legal message carries is lost. What it
      // already admitted still arrives when the caller accepts, ahead of
      // the 1009.
      const limit = __cell.wsMaxMessageBytes;
      if (pending.bytes >= limit) {
        state.outgoingClose = true;
        __wsSyncState(state);
        __ws_close(state.id, 1009, "WebSocket queue full before accept");
        return;
      }
      // The cell's total bounds every unaccepted backlog together, so dials
      // nobody accepts cannot add up. The socket that crosses it is the one
      // closed, and the frames it was holding go with it.
      if ((__wsUnacceptedBytes.get(state.scope) ?? 0) >=
          __wsCellBacklogLimit()) {
        state.outgoingClose = true;
        __wsSyncState(state);
        __ws_close(state.id, 1009, "cell WebSocket backlog full before accept");
        __wsForgetUnaccepted(this);
        return;
      }
      const charge = 64 +
        (typeof data === "string" ? 2 * data.length : data.byteLength);
      pending.bytes += charge;
      __wsUnacceptedBytes.set(
        state.scope,
        (__wsUnacceptedBytes.get(state.scope) ?? 0) + charge);
      pending.messages.push(data);
      return;
    }
    if (state.binaryType === "blob" && data instanceof ArrayBuffer) {
      data = new Blob([data]);
    }
    const event = new MessageEvent("message", { data });
    __cello.$$trustEvent(event);
    this.dispatchEvent(event);
  }
  #dispatchError(message) {
    const state = this.#s;
    if (state.closedIncoming) return;
    const pending = state.beforeAccept;
    if (pending) {
      pending.error = message;
      return;
    }
    if (state.hibernationAccepted || state.hibernatable) {
      if (state.hibClosing) return;
      state.hibClosing = true;
      this.#deliverHibernatable("error", [message]);
      return;
    }
    state.closedIncoming = true;
    state.errorClosed = true;
    __wsSyncState(state);
    if (__sockets.get(state.id) === this) __sockets.delete(state.id);
    if (state.polled && !state.outbound && !state.closeHold) {
      state.closeHold = true;
      try {
        __ws_hold(state.id).catch(() => {});
      } catch {}
    }
    try {
      this.dispatchEvent(new ErrorEvent("error", { message }));
    } finally {
      if (state.polled && state.outbound) {
        try {
          __ws_terminal_handled(state.id);
        } catch {}
      }
    }
  }
  #dispatchClose(code, reason, wasClean, failedConnection = false, autoReplyTo = null, hostAutoReplied = false) {
    const state = this.#s;
    if (state.closedIncoming) return;
    const pending = state.beforeAccept;
    if (pending) {
      pending.close = [code, reason, wasClean];
      if (!pending.messages.length) __wsRetainClosed(this);
      return;
    }
    // A hibernation-accepted pair end dispatches to webSocketClose (or
    // webSocketError when unclean) from its own queue; closedIncoming is
    // applied when that close event starts, after the preceding message
    // dispatches, and the manager never auto-replies in JS.
    if (state.hibernationAccepted || state.hibernatable) {
      if (state.hibClosing) return;
      if (__wsIsProtocolError(code, reason, wasClean)) {
        state.hibClosing = true;
        this.#deliverHibernatable("error", [reason]);
        return;
      }
      this.#deliverHibernatable("close", [code, reason, wasClean]);
      return;
    }
    if (__wsIsProtocolError(code, reason, wasClean)) {
      this.#dispatchError(reason);
      return;
    }
    // Workerd's read loop reports a bare transport disconnect before marking
    // incoming-closed: the handler observes OPEN (or CLOSING after a local
    // close). Frame-driven closes mark incoming-closed before dispatch.
    const disconnected = !failedConnection && !wasClean && code === 1006 &&
      reason === __WS_DISCONNECTED_REASON;
    if (!disconnected) state.closedIncoming = true;
    // Workerd's read loop queues the reciprocal Close before dispatching the
    // close event when auto-reply is on (compat date >= 2026-04-07, and not
    // half-open). Hibernatable sockets have no auto-reply: the application
    // answers from webSocketClose(). A pair's reply frame is emitted below;
    // a host-carried socket's echo is sent by the host pump.
    let autoReply = false;
    if (!disconnected && wasClean && !state.hibernationAccepted &&
        !state.allowHalfOpen && !state.outgoingClose && !state.released &&
        !state.errorClosed && !state.aborted) {
      state.outgoingClose = true;
      if (autoReplyTo !== null) autoReply = true;
      else if (state.polled && !hostAutoReplied) {
        // The peer Close arrived before accept() so the host pump did not
        // know the effective policy yet and sent no reciprocal frame. The
        // application accepted without half-open, so queue the exact peer
        // Close now; the host task writes it without a duplicate reply.
        try {
          __ws_close(state.id, code, reason);
        } catch {}
      }
    }
    if (!wasClean && failedConnection) state.errorClosed = true;
    if (!disconnected) __wsSyncState(state);
    if (!disconnected && __sockets.get(state.id) === this) {
      __sockets.delete(state.id);
    }
    // A connection-establishment failure fires `error` before `close`. An
    // established socket dropped without a Close frame reports only the 1006
    // close event with the workerd disconnect reason (no extra error); the
    // host sends protocol failures through #dispatchError instead.
    if (!wasClean && failedConnection) {
      this.dispatchEvent(new ErrorEvent("error", __wsDialError()));
    }
    // A transferred inbound Worker socket keeps its request event context
    // alive while the close handler runs: workerd leaves it resident until
    // the native socket task ends, so an awaiting handler still has a live
    // event to issue the delayed reply. Request-owned outbound sockets die
    // with their request instead; they only report when the synchronous
    // handler has run so retirement can flush a queued reply or disconnect.
    if (state.polled && !state.outbound && !state.closeHold) {
      state.closeHold = true;
      try {
        __ws_hold(state.id).catch(() => {});
      } catch {}
    }
    const event = new CloseEvent("close", { code, reason, wasClean });
    __cello.$$trustEvent(event);
    try {
      this.dispatchEvent(event);
    } finally {
      if (state.polled && state.outbound) {
        try {
          __ws_terminal_handled(state.id);
        } catch {}
      }
    }
    if (disconnected) {
      state.closedIncoming = true;
      if (__sockets.get(state.id) === this) __sockets.delete(state.id);
      __wsSyncState(state);
    }
    if (autoReply) {
      queueMicrotask(() =>
        __wsHooks.receiveClose(autoReplyTo, code, reason, true, null));
    }
    if (state.pinScope && (state.outgoingClose || state.errorClosed || state.aborted))
      this.#releaseLocalPin();
  }
};
// Workerd also carries the state constants on the prototype, enumerable.
for (const [name, value] of [
  ["READY_STATE_CONNECTING", 0], ["CONNECTING", 0],
  ["READY_STATE_OPEN", 1], ["OPEN", 1],
  ["READY_STATE_CLOSING", 2], ["CLOSING", 2],
  ["READY_STATE_CLOSED", 3], ["CLOSED", 3],
]) {
  Object.defineProperty(globalThis.WebSocket.prototype, name, {
    value, writable: false, enumerable: true, configurable: false,
  });
}
for (const type of ["open", "message", "close", "error"]) {
  __primDefineProp(globalThis.WebSocket.prototype, "on" + type, {
    configurable: true,
    enumerable: true,
    get() {
      try {
        __wsState(this);
      } catch {
        throw __illegalInvocation();
      }
      return __getEventHandler(this, type);
    },
    set(value) {
      try {
        __wsState(this);
      } catch {
        throw __illegalInvocation();
      }
      __setEventHandler(this, type, value);
    },
  });
}
__webidlTag(globalThis.WebSocket, "WebSocket");
__webidlPrototype(globalThis.WebSocket);
__webidlLength(globalThis.WebSocket);
const __makeSocket = __cello.__makeSocket = (id) =>
  new WebSocket(id, [], null, __wsInternalToken);
// Bytes held in unaccepted backlogs, per cell. The per-socket bound alone
// lets a cell that never accepts accumulate one backlog per dial, and after
// the peer closes the host's socket count no longer bounds that. The cell
// total is twice the per-message cap, so one socket's own worst case (just
// under the cap plus one message) always fits; the socket that crosses it
// closes 1009 and drops the frames it was holding.
const __wsUnacceptedBytes = new Map();
const __wsCellBacklogLimit = () => 2 * __cell.wsMaxMessageBytes;
// Move a socket's existing charge when its cell becomes known. An upgrade
// reply names the cell, and a greeting can arrive (and be charged to the
// placeholder scope) before that reply resolves; releasing under the new key
// would then subtract bytes the cell never held there.
const __wsRebindScope = (state, next) => {
  if (state.scope === next) return;
  const pending = state.beforeAccept;
  if (pending && pending.bytes) {
    const from = __wsUnacceptedBytes.get(state.scope) ?? 0;
    const left = from - pending.bytes;
    if (left < 0) {
      console.error("WebSocket backlog scope rebind underflow", {
        from: state.scope, to: next, total: from, bytes: pending.bytes,
      });
    } else if (left > 0) {
      __wsUnacceptedBytes.set(state.scope, left);
    } else {
      __wsUnacceptedBytes.delete(state.scope);
    }
    __wsUnacceptedBytes.set(
      next,
      (__wsUnacceptedBytes.get(next) ?? 0) + pending.bytes);
  }
  state.scope = next;
};
// Close-only sockets a cell keeps for a late `accept()`: they hold no bytes,
// so the byte budgets do not bound their count. A cell that never accepts may
// retain this many, oldest forgotten first (its buffered close goes with it
// and the socket reports CLOSED).
const WS_RETAINED_CLOSED_LIMIT = 256;
const __wsClosedUnaccepted = new Map();
const __wsReleaseRetained = (ws) => {
  const state = __wsState(ws);
  const held = __wsClosedUnaccepted.get(state.scope);
  if (!held) return;
  held.delete(ws);
  if (held.size === 0) __wsClosedUnaccepted.delete(state.scope);
};
const __wsRetainClosed = (ws) => {
  const state = __wsState(ws);
  let held = __wsClosedUnaccepted.get(state.scope);
  if (!held) {
    held = new Set();
    __wsClosedUnaccepted.set(state.scope, held);
  }
  held.add(ws);
  while (held.size > WS_RETAINED_CLOSED_LIMIT) {
    const oldest = held.values().next().value;
    held.delete(oldest);
    const oldState = __wsState(oldest);
    __wsDropUnaccepted(oldest);
    __sockets.delete(oldState.id);
    oldState.readyState = WebSocket.READY_STATE_CLOSED;
  }
};
// Give one backlog's bytes back to the cell, exactly once. The backlog is
// marked spent before the next step so a second release subtracts nothing.
const __wsReleaseBytes = (state, pending) => {
  const bytes = pending.bytes;
  if (!bytes) return;
  pending.bytes = 0;
  const total = __wsUnacceptedBytes.get(state.scope) ?? 0;
  const left = total - bytes;
  // A ledger never goes negative. Underflowing would mean these bytes were
  // charged or released twice. Say so loudly, but don't throw: from a flush
  // timer, a guest close() or a cell release a throw would break that path
  // instead. Leave the cell's total as it is: over-counting only refuses
  // earlier, while clearing it would lend the neighbours' bytes back.
  if (left < 0) {
    console.error("WebSocket backlog ledger underflow", { scope: state.scope, total, bytes });
    return;
  }
  if (left > 0) __wsUnacceptedBytes.set(state.scope, left);
  else __wsUnacceptedBytes.delete(state.scope);
};
// Drop one socket's held backlog and give its bytes back to the cell. True
// when the peer had already closed, so its buffered close can no longer be
// followed by a host event and the id may go with the bytes.
const __wsDropUnaccepted = (ws) => {
  const state = __wsState(ws);
  const pending = state.beforeAccept;
  if (!pending) return false;
  state.beforeAccept = null;
  __wsReleaseBytes(state, pending);
  pending.messages.length = 0;
  __wsReleaseRetained(ws);
  const closedByPeer = pending.close !== null;
  pending.close = null;
  return closedByPeer;
};
// Stop holding an id whose frames can no longer be delivered: a dropped
// backlog plus a peer that already closed leaves nothing to route here.
const __wsForgetUnaccepted = (ws) => {
  if (__wsDropUnaccepted(ws)) __sockets.delete(__wsState(ws).id);
};
const __socketFromRow = __cello.__socketFromRow = (row) => {
  let ws = __sockets.get(Number(row.id));
  if (!ws) {
    ws = __makeSocket(row.id);
    __sockets.set(Number(row.id), ws);
  }
  const wsState = __wsState(ws);
  wsState.tags = row.tags || [];
  wsState.hibernatable = true;
  // Workerd's HibernationPackage preserves `closedOutgoingConnection`: a
  // socket that called close() before hibernation wakes still CLOSING and
  // refuses send().
  if (row.outgoingClose) {
    wsState.outgoingClose = true;
    __wsSyncState(wsState);
  }
  if (row.attachment != null) {
    try {
      wsState.attachment = __sc_decode(new Uint8Array(row.attachment));
    } catch {
      wsState.attachment = undefined;
    }
  }
  return ws;
};
// Workerd's api::WebSocketRequestResponsePair (websocket.h): an immutable
// request/response pair for state.setWebSocketAutoResponse.
globalThis.WebSocketRequestResponsePair =
  class WebSocketRequestResponsePair {
    #request;
    #response;
    constructor(request, response) {
      this.#request = String(request);
      this.#response = String(response);
    }
    get request() { return this.#request; }
    get response() { return this.#response; }
  };
globalThis.WebSocketPair = function WebSocketPair() {
  const id = __ws_alloc();
  const client = __makeSocket(id);
  const server = __makeSocket(id);
  __wsState(client).peer = server;
  __wsState(server).peer = client;
  // Indexed AND iterable: `const [client, server] = new WebSocketPair()` is
  // the form most Cloudflare code uses. No own `length` -- workerd's pair is
  // `{0, 1}`, so Object.keys/spread see exactly the two sockets.
  return {
    0: client,
    1: server,
    [Symbol.iterator]() {
      return [client, server][Symbol.iterator]();
    },
  };
};
// Cloudflare exposes the time of the last I/O, not a clock that advances
// while JavaScript runs. Keep Date and performance on one turn timestamp so
// neither becomes a timing side channel and the two APIs cannot disagree.
const __NativeDate = Date;
let __ioTimestamp = 0;
const __CloudflareDate = function Date(...args) {
  if (new.target) {
    return Reflect.construct(
      __NativeDate,
      args.length === 0 ? [__ioTimestamp] : args,
      new.target,
    );
  }
  return new __NativeDate(__ioTimestamp).toString();
};
Object.defineProperties(__CloudflareDate, {
  length: { value: 7 },
  prototype: { value: __NativeDate.prototype },
  now: {
    value: () => __ioTimestamp,
    writable: true,
    configurable: true,
  },
  parse: {
    value: __NativeDate.parse,
    writable: true,
    configurable: true,
  },
  UTC: {
    value: __NativeDate.UTC,
    writable: true,
    configurable: true,
  },
});
Object.defineProperty(__NativeDate.prototype, "constructor", {
  value: __CloudflareDate,
  writable: true,
  configurable: true,
});
globalThis.Date = __CloudflareDate;
// Temporal.Now reads the system clock natively, so it would advance inside a
// JS turn and disagree with the frozen Date/performance clock. V8 also attaches
// conditional builtins like Temporal during snapshot deserialization rather
// than snapshot creation, so expose this hook so restored isolates run it once
// right after `v8::Context::new`.
const __finalizeTemporal = __cello.__finalizeTemporal = () => {
  if (!globalThis.Cloudflare?.compatibilityFlags?.temporal) {
    delete globalThis.Temporal;
    delete Date.prototype.toTemporalInstant;
    return;
  }
  if (!globalThis.Temporal) return;
  const __temporalNow = globalThis.Temporal.Now;
  const __TemporalInstant = globalThis.Temporal.Instant;
  const __instantPrototype = __TemporalInstant.prototype;
  const __zonedDateTimePrototype = globalThis.Temporal.ZonedDateTime.prototype;
  const __timeZoneId = __temporalNow.timeZoneId;
  const __instantFromEpochMilliseconds =
    __TemporalInstant.fromEpochMilliseconds;
  const __instantToZonedDateTimeISO =
    __instantPrototype.toZonedDateTimeISO;
  const __zonedToPlainDateTime =
    __zonedDateTimePrototype.toPlainDateTime;
  const __zonedToPlainDate = __zonedDateTimePrototype.toPlainDate;
  const __zonedToPlainTime = __zonedDateTimePrototype.toPlainTime;
  const __nowInstant = () =>
    __instantFromEpochMilliseconds.call(__TemporalInstant, __ioTimestamp);
  const __nowZonedDateTimeISO = (timeZone) =>
    __instantToZonedDateTimeISO.call(__nowInstant(), timeZone);
  const __nowMethods = {
    instant() {
      return __nowInstant();
    },
    zonedDateTimeISO(timeZone = __timeZoneId.call(__temporalNow)) {
      return __nowZonedDateTimeISO(timeZone);
    },
    plainDateTimeISO(timeZone = __timeZoneId.call(__temporalNow)) {
      return __zonedToPlainDateTime.call(
        __nowZonedDateTimeISO(timeZone),
      );
    },
    plainDateISO(timeZone = __timeZoneId.call(__temporalNow)) {
      return __zonedToPlainDate.call(__nowZonedDateTimeISO(timeZone));
    },
    plainTimeISO(timeZone = __timeZoneId.call(__temporalNow)) {
      return __zonedToPlainTime.call(__nowZonedDateTimeISO(timeZone));
    },
  };
  for (const name of Object.keys(__nowMethods)) {
    const descriptor = Object.getOwnPropertyDescriptor(__temporalNow, name);
    Object.defineProperty(__temporalNow, name, {
      value: __nowMethods[name],
      writable: descriptor?.writable ?? true,
      enumerable: descriptor?.enumerable ?? false,
      configurable: descriptor?.configurable ?? true,
    });
  }
};
__finalizeTemporal();
