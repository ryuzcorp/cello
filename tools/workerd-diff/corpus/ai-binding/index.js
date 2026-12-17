const errorInfo = (error) => ({
  name: error?.name,
  ctor: error?.constructor?.name,
  message: error?.message,
  code: error?.code,
  status: error?.status,
});

const capture = async (fn) => {
  try {
    return { ok: true, value: await fn() };
  } catch (error) {
    return { ok: false, error: errorInfo(error) };
  }
};

const bytesOf = async (value) =>
  Array.from(new Uint8Array(await new Response(value).arrayBuffer()));

const runStub = async (request) => {
  const url = new URL(request.url);
  const body = await request.json();
  const native = url.pathname !== "/ai/run";
  const model = native
    ? request.headers.get("cf-consn-model-id")
    : body.model;
  const inputs = body.inputs ?? {};
  const headers = { "cf-ai-req-id": `req-${model}`, "cf-aig-log-id": `log-${model}` };
  if (model === "errors") {
    return Response.json(
      { errors: [{ code: "5003", message: "bad input" }] },
      { status: 500, headers },
    );
  }
  if (model === "internal") {
    return Response.json(
      { internalCode: 1234, description: "boom", name: "CustomName" },
      { status: 500, headers },
    );
  }
  if (model === "plain") {
    return new Response("plain failure", {
      status: 503,
      headers: { "content-type": "text/plain", ...headers },
    });
  }
  if (model === "stream") {
    return new Response('data: {"response":"hi"}\n\n', {
      headers: { "content-type": "text/event-stream", ...headers },
    });
  }
  if (model === "binary") {
    return new Response(new Uint8Array([0, 1, 2, 250]), {
      headers: { "content-type": "image/png", ...headers },
    });
  }
  if (model === "raw") {
    return Response.json({ raw: inputs.prompt ?? null }, { status: 202, headers });
  }
  return Response.json({ response: "ok", prompt: inputs.prompt ?? null }, { headers });
};

const modelsStub = (native) => {
  const models = [{ id: "a", name: "Alpha" }, { id: "b", name: "Beta" }];
  return Response.json(native ? { result: models } : models);
};

const markdownStub = async (request, native) => {
  const body = await request.json();
  const docs = native
    ? (body.files ?? []).map((file) => ({
        name: file.name,
        mimeType: file.mimeType,
        data: file.data,
      }))
    : (body.inputs ?? []).map((input) => ({
        name: input.name,
        mimeType: input.mimeType,
        data: input.blob?.data ?? "",
      }));
  const result = docs.map((doc, index) => ({
    id: `${doc.name}-${index}`,
    name: doc.name,
    mimeType: doc.mimeType,
    format: "markdown",
    tokens: Math.ceil(doc.data.length / 4),
    data: `converted:${doc.name}:${doc.data}`,
  }));
  return Response.json(native ? { result } : result);
};

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const path = url.pathname;
    if (path === "/ai/run" || path === "/run" || path === "/ai-gateway/run") {
      return await runStub(request);
    }
    if (path === "/ai/models" || path === "/ai-api/models/search") {
      return modelsStub(path === "/ai-api/models/search");
    }
    if (path === "/ai/toMarkdown" || path === "/to-everything/markdown/transformer") {
      return await markdownStub(
        request,
        path === "/to-everything/markdown/transformer",
      );
    }
    if (path === "/to-everything/markdown/supported") {
      return Response.json({ result: [] });
    }
    if (path === "/validation") {
      const many = () => new ReadableStream();
      const out = {
        missingInputs: await capture(() => env.AI.run("json")),
        nullInputs: await capture(() => env.AI.run("json", null)),
        nullOptions: await capture(() => env.AI.run("json", {}, null)),
        multiStreams: await capture(() =>
          env.AI.run("json", { a: many(), b: many() }),
        ),
        streamNoContentType: await capture(() =>
          env.AI.run("json", { a: { body: many() } }),
        ),
        streamGateway: await capture(() =>
          env.AI.run(
            "json",
            { a: { body: many(), contentType: "text/plain" } },
            { gateway: { id: "g" } },
          ),
        ),
        modelsNull: await capture(() => env.AI.models(null)),
        modelsBadParam: await capture(() => env.AI.models({ page: null })),
        toMarkdownBadBlob: await capture(() =>
          env.AI.toMarkdown({ name: "x.md", blob: {} }),
        ),
        toMarkdownMissingBlob: await capture(() =>
          env.AI.toMarkdown({ name: "x.md" }),
        ),
        toMarkdownService: (() => {
          const service = env.AI.toMarkdown();
          return {
            type: typeof service,
            ctor: service?.constructor?.name,
            transform: typeof service?.transform,
            supported: typeof service?.supported,
          };
        })(),
      };
      return Response.json(out);
    }
    if (path === "/responses") {
      const json = await env.AI.run("json", { prompt: "hello" });
      const stream = await env.AI.run("stream", { prompt: "s", stream: true });
      const binary = await env.AI.run("binary", { prompt: "b" });
      const rawResponse = await env.AI.run(
        "raw",
        { prompt: "raw" },
        { returnRawResponse: true },
      );
      const models = await env.AI.models({ task: "x" });
      const one = await env.AI.toMarkdown({
        name: "one.md",
        blob: new Blob(["# one"], { type: "text/markdown" }),
      });
      const many = await env.AI.toMarkdown([
        {
          name: "a.md",
          blob: new Blob(["# a"], { type: "text/markdown" }),
        },
        {
          name: "b.txt",
          blob: new Blob(["hello"], { type: "text/plain" }),
        },
      ]);
      const out = {
        json,
        stream: await new Response(stream).text(),
        binary: await bytesOf(binary),
        raw: {
          status: rawResponse.status,
          contentType: rawResponse.headers.get("content-type"),
          body: await rawResponse.json(),
        },
        models,
        one,
        many,
        state: {
          lastRequestId: env.AI.lastRequestId,
          aiGatewayLogId: env.AI.aiGatewayLogId,
          lastRequestHttpStatusCode: env.AI.lastRequestHttpStatusCode,
          lastRequestInternalStatusCode: env.AI.lastRequestInternalStatusCode,
        },
      };
      return Response.json(out);
    }
    if (path === "/errors") {
      const out = {
        errors: await capture(() => env.AI.run("errors", { prompt: "e" })),
        stateAfterErrors: env.AI.lastRequestHttpStatusCode,
        internal: await capture(() => env.AI.run("internal", { prompt: "i" })),
        stateAfterInternal: {
          status: env.AI.lastRequestHttpStatusCode,
          internalCode: env.AI.lastRequestInternalStatusCode,
        },
        plain: await capture(() => env.AI.run("plain", { prompt: "p" })),
      };
      return Response.json(out);
    }
    return new Response("not found", { status: 404 });
  },
};
