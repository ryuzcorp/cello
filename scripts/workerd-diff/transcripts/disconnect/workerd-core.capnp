using Workerd = import "/workerd/workerd.capnp";
const config :Workerd.Config = (
  services = [
    (name = "main", worker = (
      modules = [(name = "worker-core.js", esModule = embed "worker-core.js")],
      compatibilityDate = "2026-11-01",
      bindings = [(name = "HELPER", text = "__HELPER__"),
                  (name = "SLEEPER", durableObjectNamespace = "Sleeper"),
                  (name = "SVC", service = "svc")],
      durableObjectNamespaces = [(className = "Sleeper", uniqueKey = "probe-sleeper")],
      durableObjectStorage = (inMemory = void),
      globalOutbound = "internet",
    )),
    (name = "svc", worker = (
      modules = [(name = "worker-svc.js", esModule = embed "worker-svc.js")],
      compatibilityDate = "2026-11-01",
    )),
    (name = "internet", network = (
      allow = ["private", "public"],
      tlsOptions = (trustBrowserCas = true),
    )),
  ],
  sockets = [(name = "http", service = "main")],
);
