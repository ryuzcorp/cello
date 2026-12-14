# Workerd's wrangler.json schema in this version has no `services`; Cello reads
# the same fixture from wrangler.json, while workerd uses this config.
using Workerd = import "/workerd/workerd.capnp";

const config :Workerd.Config = (
  services = [
    (name = "rpc-dispose-extra", worker = (
      modules = [(name = "index.js", esModule = embed "index.js")],
      compatibilityDate = "2026-12-14",
      compatibilityFlags = ["rpc_dispose_cancels_call", "service_binding_extra_handlers"],
      bindings = [
        (name = "SVC", service = (name = "rpc-dispose-extra", entrypoint = "Local")),
        (name = "SELF", service = "rpc-dispose-extra"),
        (name = "OBJ", durableObjectNamespace = "Obj"),
      ],
      durableObjectNamespaces = [
        (className = "Obj", uniqueKey = "rpc-dispose-extra-obj"),
      ],
      durableObjectStorage = (inMemory = void),
    )),
  ],
  sockets = [(name = "http", service = "rpc-dispose-extra")],
);
