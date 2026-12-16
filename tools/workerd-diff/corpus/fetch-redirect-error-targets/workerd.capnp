# Durable Object, Worker Loader and globalOutbound Fetcher targets for #383.
using Workerd = import "/workerd/workerd.capnp";

const config :Workerd.Config = (
  services = [
    (name = "main", worker = (
      modules = [(name = "index.js", esModule = embed "index.js")],
      compatibilityDate = "2026-11-01",
      compatibilityFlags = ["fetch_redirect_error"],
      bindings = [
        (name = "OBJECT", durableObjectNamespace = "Target"),
        (name = "FACET_PARENT", durableObjectNamespace = "FacetParent"),
        (name = "LOADER", workerLoader = ()),
        (name = "OUTBOUND", service = "helper"),
      ],
      durableObjectNamespaces = [
        (className = "Target", uniqueKey = "fetch-redirect-targets"),
        (className = "FacetParent", uniqueKey = "fetch-redirect-facet-parents"),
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
