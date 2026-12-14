# Workerd's wrangler.json schema in this version has no `services`; Cello reads
# the same fixture from wrangler.json, while workerd uses this config.
using Workerd = import "/workerd/workerd.capnp";

const config :Workerd.Config = (
  services = [
    (name = "rpc-dispose-extra-legacy", worker = (
      modules = [(name = "index.js", esModule = embed "index.js")],
      compatibilityDate = "2026-12-14",
      compatibilityFlags = ["no_rpc_dispose_cancels_call", "service_binding_extra_handlers"],
      bindings = [
        (name = "SELF", service = "rpc-dispose-extra-legacy"),
        (name = "OBJ", durableObjectNamespace = "Obj"),
      ],
      durableObjectNamespaces = [
        (className = "Obj", uniqueKey = "rpc-dispose-extra-legacy-obj"),
      ],
      durableObjectStorage = (inMemory = void),
    )),
  ],
  sockets = [(name = "http", service = "rpc-dispose-extra-legacy")],
);
