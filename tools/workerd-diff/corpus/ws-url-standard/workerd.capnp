using Workerd = import "/workerd/workerd.capnp";

const config :Workerd.Config = (
  services = [
    (name = "main", worker = (
      modules = [(name = "index.js", esModule = embed "index.js")],
      compatibilityDate = "2026-11-01",
      compatibilityFlags = ["websocket_standard_url_and_extensions"],
      bindings = [(name = "HELPER", text = "__HELPER__")],
      globalOutbound = "internet",
    )),
    (name = "internet", network = (
      allow = ["private", "public"],
      tlsOptions = (trustBrowserCas = true),
    )),
  ],
  sockets = [(name = "http", service = "main")],
);
