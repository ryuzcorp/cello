// Copyright 2026 Ryuz Corp. Apache-2.0 license.
// Artifacts Workers binding: namespace methods, disposable repo capability,
// token management and content reads over the Artifacts host ops.

class ArtifactsError extends Error {
  constructor(error) {
    super(error.message || "Artifacts operation failed");
    this.name = "ArtifactsError";
    this.code = error.code || "INTERNAL_ERROR";
    this.numericCode = error.numericCode || 10400;
  }
}

const __artifactsConstructionKey = Symbol("Artifacts");

const __artifactsDecode = (base64) => {
  const binary = atob(base64);
  const bytes = new Uint8Array(binary.length);
  for (let i = 0; i < binary.length; i++) bytes[i] = binary.charCodeAt(i);
  return bytes;
};

const __artifactsRequest = async (namespace, operation, request) => {
  const raw = await __artifacts_call(
    namespace,
    operation,
    JSON.stringify(request === undefined ? {} : request),
  );
  const envelope = JSON.parse(raw);
  if (!envelope.ok) throw new ArtifactsError(envelope.error || {});
  return envelope.value;
};

class ArtifactsRepo {
  #namespace;
  #name;

  constructor(key, namespace, name) {
    if (key !== __artifactsConstructionKey) {
      throw new TypeError("Illegal constructor");
    }
    this.#namespace = namespace;
    this.#name = name;
  }

  async info() {
    return await __artifactsRequest(this.#namespace, "info", { name: this.#name });
  }

  async createToken(scope, ttl) {
    const request = { name: this.#name };
    if (scope !== undefined) request.scope = scope;
    if (ttl !== undefined) request.ttl = ttl;
    return await __artifactsRequest(this.#namespace, "create_token", request);
  }

  async listTokens() {
    return await __artifactsRequest(this.#namespace, "list_tokens", { name: this.#name });
  }

  async revokeToken(tokenOrId) {
    return await __artifactsRequest(this.#namespace, "revoke_token", {
      name: this.#name,
      tokenOrId,
    });
  }

  async fork(name, opts) {
    const request = { name: this.#name, target: name };
    if (opts !== undefined) request.opts = opts;
    return await __artifactsRequest(this.#namespace, "fork", request);
  }

  async log(opts) {
    const request = { name: this.#name };
    if (opts !== undefined) request.opts = opts;
    return await __artifactsRequest(this.#namespace, "log", request);
  }

  async listRefs(opts) {
    const request = { name: this.#name };
    if (opts !== undefined) request.opts = opts;
    return await __artifactsRequest(this.#namespace, "list_refs", request);
  }

  async readCommit(hash) {
    return await __artifactsRequest(this.#namespace, "read_commit", {
      name: this.#name,
      hash,
    });
  }

  async readTree(hashOrOpts) {
    if (typeof hashOrOpts === "string") {
      return await __artifactsRequest(this.#namespace, "read_tree", {
        name: this.#name,
        hash: hashOrOpts,
      });
    }
    return await __artifactsRequest(this.#namespace, "read_tree", {
      name: this.#name,
      opts: hashOrOpts === undefined ? {} : hashOrOpts,
    });
  }

  async readBlob(hash) {
    const result = await __artifactsRequest(this.#namespace, "read_blob", {
      name: this.#name,
      hash,
    });
    if (result === null) return null;
    return new Blob([__artifactsDecode(result.base64)], { type: "" });
  }

  async readFile(args) {
    const result = await __artifactsRequest(this.#namespace, "read_file", {
      name: this.#name,
      ref: args?.ref,
      path: args?.path,
    });
    if (result === null) return null;
    return new Blob([__artifactsDecode(result.base64)], {
      type: result.mime || "",
    });
  }
}

if (typeof Symbol.dispose === "symbol") {
  Object.defineProperty(ArtifactsRepo.prototype, Symbol.dispose, {
    configurable: true,
    value() {},
  });
}
if (typeof Symbol.asyncDispose === "symbol") {
  Object.defineProperty(ArtifactsRepo.prototype, Symbol.asyncDispose, {
    configurable: true,
    value() {},
  });
}

class Artifacts {
  #namespace;

  constructor(key, namespace) {
    if (key !== __artifactsConstructionKey) {
      throw new TypeError("Illegal constructor");
    }
    this.#namespace = namespace;
  }

  async create(name, opts) {
    const request = { name };
    if (opts !== undefined) request.opts = opts;
    return await __artifactsRequest(this.#namespace, "create", request);
  }

  async get(name) {
    await __artifactsRequest(this.#namespace, "get", { name });
    return new ArtifactsRepo(__artifactsConstructionKey, this.#namespace, name);
  }

  async list(opts) {
    const request = {};
    if (opts?.limit !== undefined) request.limit = opts.limit;
    if (opts?.cursor !== undefined) request.cursor = opts.cursor;
    return await __artifactsRequest(this.#namespace, "list", request);
  }

  async import(params) {
    return await __artifactsRequest(this.#namespace, "import", params);
  }

  async delete(name) {
    return await __artifactsRequest(this.#namespace, "delete", { name });
  }
}

__cello.__makeArtifactsBinding = (namespace) =>
  new Artifacts(__artifactsConstructionKey, namespace);
