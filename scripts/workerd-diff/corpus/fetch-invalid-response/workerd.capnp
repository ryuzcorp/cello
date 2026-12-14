# Loopback fetch needs a network service that allows private addresses.
using Workerd = import "/workerd/workerd.capnp";

const config :Workerd.Config = (
  services = [
    (name = "main", worker = (
      modules = [(name = "index.js", esModule = embed "index.js")],
      compatibilityDate = "2026-11-01",
      compatibilityFlags = ["fetch_invalid_response_type_error"],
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
