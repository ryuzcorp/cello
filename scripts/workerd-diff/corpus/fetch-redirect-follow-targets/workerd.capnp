# Follow-mode redirect targets for #398: Durable Object stub and globalOutbound.
using Workerd = import "/workerd/workerd.capnp";

const config :Workerd.Config = (
  services = [
    (name = "main", worker = (
      modules = [(name = "index.js", esModule = embed "index.js")],
      compatibilityDate = "2026-11-01",
      compatibilityFlags = ["fetch_redirect_error"],
      bindings = [
        (name = "OBJECT", durableObjectNamespace = "Target"),
        (name = "LOADER", workerLoader = ()),
        (name = "OUTBOUND", service = "helper"),
      ],
      durableObjectNamespaces = [
        (className = "Target", uniqueKey = "fetch-redirect-follow-targets"),
      ],
      durableObjectStorage = (inMemory = void),
    )),
    (name = "helper", worker = (
      modules = [(name = "index.js", esModule = embed "index.js")],
      compatibilityDate = "2026-11-01",
      compatibilityFlags = ["fetch_redirect_error"],
    )),
  ],
  sockets = [(name = "http", service = "main")],
);
