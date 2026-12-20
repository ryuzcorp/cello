// Modified by Ryuz Corp (Cello): exec() waits for start(); exec pty/resize; fence node-netns exception; process-granularity exec kill; kill conformance tests; exec reads survive their subscribing event; worker container endpoints for the tenant egress policy; exec-kill tests share the common test runtime; bounded engine control calls; tiered lifecycle bound; orphan cleanup on failed start and exec; capped retry loops; binding-forgery enforcement.
// Copyright 2026 Deno Land Inc. Apache-2.0 license.

//! Containers attached to Durable Objects: the engine side of
//! `ctx.container`.
//!
//! A cell of a class named in the deployment's `containers` config owns at
//! most one container, named after the cell, on the node that owns the
//! cell. The Durable Object supervises it through the ops in
//! `js/container.rs`; this module performs the effects against the
//! container engine, which is the Docker Engine API on a unix socket
//! (Podman serves the same API).
//!
//! The container is bound to the cell's ownership on this node, not to its
//! residency: an idle eviction leaves it running under an inactivity timer
//! and the next activation of the same cell reconnects to it by name, which
//! is what Cloudflare does and what the `@cloudflare/containers` class's
//! `sleepAfter` alarm relies on. Every other stop destroys it. The
//! container's disk is ephemeral on Cloudflare too, so a takeover that
//! starts fresh is conformant.
//!
//! Images travel through the bucket. `cello deploy` saves the image the
//! config names as a tar at `deploy/images/<id>.tar`, and a node loads it
//! into its engine the first time a cell of that class starts, so a node
//! never talks to a registry.

use crate::asyncrt;
use crate::docker::{frame_header, Docker, EngineKind, Stream, LIFECYCLE_TIMEOUT};
use anyhow::{anyhow, Context};
use bytes::Bytes;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, RwLock};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::{mpsc, watch};

/// The versioned engine-request manifest (`cello engine-manifest`), generated
/// from this module's own `const`s and `fn`s. A child module so the drift
/// test lives next to the pinned constants it guards.
pub mod docker;
pub mod engine_manifest;

/// One `containers[]` entry of a deployment, as the node sees it.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ContainerSpec {
    pub class_name: String,
    /// The image reference the engine starts, `cello-image:<content key>`
    /// (frozen: recorded in stored deployment manifests),
    /// so two deployments of one image share one tar and one load.
    pub image: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instance_type: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_instances: Option<u64>,
    /// The OCI runtime this class runs under, such as `runsc` (gVisor) for
    /// untrusted code. Overrides the node's `CELLO_CONTAINER_RUNTIME` for
    /// this class; `None` takes the node default. A node whose daemon does
    /// not have the runtime fails every start of the class, so the class
    /// runs only where its isolation is available. cello extends the
    /// Cloudflare config here, which has no per-class runtime.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runtime: Option<String>,
}

/// The reference every engine holds an image under, from its content key.
/// The key hashes the layer digests and the image config, so an engine
/// that rebuilds identical content under a new id still resolves it.
pub fn image_reference(key: &str) -> String {
    format!("cello-image:{key}")
}

/// The bucket key of one saved image, from its reference.
pub fn image_key(image: &str) -> String {
    let key = image.trim_start_matches("cello-image:");
    format!("deploy/images/{key}.tar")
}

/// Frozen deployment-format pins. Manifests record `cello-image:<content key>`
/// in `ContainerSpec.image`.
#[cfg(test)]
mod image_key_tests {
    use super::*;

    #[test]
    fn stored_manifest_reference_resolves_to_its_tar() {
        assert_eq!(image_key("cello-image:abc123"), "deploy/images/abc123.tar");
        assert_eq!(image_reference("abc123"), "cello-image:abc123");
    }
}

/// The resources an instance type reserves. Cloudflare's published table;
/// a name outside it is refused at deploy.
pub fn instance_resources(instance_type: &str) -> Option<(f64, u64)> {
    let gib = 1024 * 1024 * 1024;
    Some(match instance_type {
        "lite" | "dev" => (1.0 / 16.0, 256 * 1024 * 1024),
        "basic" => (0.25, gib),
        "standard-1" | "standard" => (0.5, 4 * gib),
        "standard-2" => (1.0, 6 * gib),
        "standard-3" => (2.0, 8 * gib),
        "standard-4" => (4.0, 12 * gib),
        _ => return None,
    })
}

/// The instance type of a class that declares none, as on Cloudflare.
const DEFAULT_INSTANCE_TYPE: &str = "dev";

/// The resolvers a container gets when it runs under a non-default runtime
/// and the operator set none. gVisor's network stack does not reach
/// Docker's embedded resolver at `127.0.0.11`, so a container under it
/// cannot resolve a hostname though it reaches the Internet by address; a
/// public resolver, which the fence permits, restores name resolution.
/// `CELLO_CONTAINER_DNS` overrides this.
const DEFAULT_CONTAINER_DNS: &[&str] = &["1.1.1.1", "1.0.0.1"];

/// The memory a container of this instance type reserves on the node. A
/// class that declares none gets the default type, as `create_and_start`
/// does. An unknown name is refused at deploy, so a running container
/// always maps; this returns 0 for a name that somehow does not, which
/// undercounts rather than blocks a sample.
pub fn instance_memory_bytes(instance_type: Option<&str>) -> u64 {
    instance_resources(instance_type.unwrap_or(DEFAULT_INSTANCE_TYPE))
        .map(|(_, memory)| memory)
        .unwrap_or(0)
}

/// The memory this node commits to its running containers, for the node's
/// capacity accounting. Zero when no engine has connected. See
/// `cello_logic::pressure::Load::container_reserved_bytes` for why the node
/// counts the cap rather than the container's live usage.
pub fn reserved_memory_bytes() -> u64 {
    engine_if_ready().map_or(0, |engine| engine.reserved_memory_bytes())
}

/// This node's running containers per class, published in the node lease so
/// peers can sum a class's instances across the fleet for `max_instances`.
/// Empty when no engine has connected.
pub fn running_instances_by_class() -> std::collections::BTreeMap<String, u64> {
    engine_if_ready().map_or_else(Default::default, |engine| {
        engine.running_instances_by_class()
    })
}
/// Processes one container can hold. Cloudflare publishes no number; this
/// is room for a build tool's process tree and far short of a fork bomb.
const PIDS_LIMIT: u64 = 1024;
/// The host interfaces of the two bridges, named so the fence can address
/// them; Docker's default `br-<id>` changes with every recreation.
const OPEN_BRIDGE: &str = "cello0";
const INTERNAL_BRIDGE: &str = "cello1";
const BRIDGE_NAME_OPTION: &str = "com.docker.network.bridge.name";
/// The fence, installed on the node from a one-shot privileged container of
/// the `cello-fence` image: a container may reach the Internet and nothing
/// of the node's own. Hooks before Docker's own chains (priority filter -
/// 10) so a verdict here is final. Input: no new connection from a bridge
/// to the node itself, which is where the internal listener and the public
/// listener bind; replies to connections the node opened still pass.
/// Forward: nothing to the private ranges, where the fleet, the VPC, and
/// the metadata service live. A second, bridge-family table drops frames
/// switched between ports of the cello bridges, which the inet forward
/// chain cannot see when the host disabled bridge-nf-call-iptables;
/// frames to or from the host stack never cross that hook, so ingress,
/// DNS, and egress are unaffected. Rules on the host side of the bridge
/// cover every runtime, gVisor included, and no process inside a container
/// can see them, let alone remove them.
///
/// This is the Docker inet shape byte for byte. Podman installs
/// [`fence_base_rules`] instead, which admits bridge DNS (port 53) ahead
/// of the input reject: netavark serves DNS from the bridge gateway while
/// Docker answers inside the container netns at `127.0.0.11` and never
/// crosses the fence.
const FENCE_RULES: &str = r#"table inet cello
delete table inet cello
table inet cello {
  chain input {
    type filter hook input priority -10; policy accept;
    iifname { "cello0", "cello1" } ct state established,related accept
    iifname { "cello0", "cello1" } reject
  }
  chain forward {
    type filter hook forward priority -10; policy accept;
    iifname { "cello0", "cello1" } ip daddr { 169.254.0.0/16, 10.0.0.0/8, 172.16.0.0/12, 192.168.0.0/16, 100.64.0.0/10 } reject
    iifname { "cello0", "cello1" } ip6 daddr { fe80::/10, fc00::/7 } reject
  }
}
"#;

/// The L2 half of the fence: drops frames the cello bridges switch
/// between their ports, which never reaches the inet forward chain when
/// the host disabled bridge-nf-call-iptables. Port-to-port traffic is
/// the only thing a bridge forward hook sees that is not to or from the
/// host stack — locally destined frames take the input path, and the
/// host's own frames carry no input bridge — so ingress, DNS, and egress
/// pass through untouched on every engine. Installed together with
/// `FENCE_RULES` by the same privileged fence container, which keeps the
/// install fail-closed whatever uid or netns cello itself runs in.
const BRIDGE_FENCE_RULES: &str = r#"table bridge cello
delete table bridge cello
table bridge cello {
  chain forward {
    type filter hook forward priority -10; policy accept;
    meta ibrname { "cello0", "cello1" } drop
  }
}
"#;

/// The AppArmor profile for workload containers on Podman hosts with
/// AppArmor enabled, loaded by the fence container at fence install (see
/// `ensure_fence`) and selected per container (see
/// `apparmor_security_opt`). Adapted from the `docker-default` template
/// (`github.com/moby/profiles/apparmor`): same allows and denies, peers
/// renamed to `cello-default`, and the confined-daemon signal rule omitted
/// (no confined daemon signals these containers; the runtimes and the host
/// are covered by the `runc`, `crun`, and `unconfined` peers). The stock
/// `containers-default` profile carries same-profile `signal` and `ptrace`
/// rules too, but stacked as `containers-default-…//&crun` the peer never
/// matches, so cross-exec signals and environ reads are denied there
/// (which is why the kill needs this profile on Podman). The `#include`
/// lines resolve against the host's `/etc/apparmor.d`, bind-mounted into
/// the fence container for the load. Docker keeps `docker-default`.
const CELLO_APPARMOR_PROFILE: &str = r#"# Adapted from the docker-default template
abi <abi/3.0>,
#include <tunables/global>

profile cello-default flags=(attach_disconnected,mediate_deleted) {
  #include <abstractions/base>

  network,
  # Disallow obsolete socket families removed from the Linux kernel.
  # AF_DECnet has no AppArmor family name, so it cannot be denied here.
  deny network ax25,
  deny network ipx,
  deny network appletalk,
  deny network netrom,
  deny network rose,
  deny network econet,
  deny network atmsvc,
  deny network irda,
  deny network wanpipe,
  deny network isdn,
  deny network caif,
  # Disallow AF_ALG (Linux kernel crypto API); see https://copy.fail/
  deny network alg,
  # Disallow AF_VSOCK to prevent host/guest communication.
  deny network vsock,
  capability,
  file,
  umount,

  deny @{PROC}/* w,   # deny write for all files directly in /proc (not in a subdir)
  # deny write to files not in /proc/<number>/** or /proc/sys/**
  deny @{PROC}/{[^1-9/],[^1-9/][^0-9/],[^1-9s/][^0-9y/][^0-9s/],[^1-9/][^0-9/][^0-9/][^0-9/]*}/** w,
  deny @{PROC}/sys/[^k]** w,  # deny /proc/sys except /proc/sys/k* (effectively /proc/sys/kernel)
  deny @{PROC}/sys/kernel/{?,??,[^s][^h][^m]**} w,  # deny everything except shm* in /proc/sys/kernel/
  deny @{PROC}/sysrq-trigger rwklx,
  deny @{PROC}/kcore rwklx,

  deny mount,

  deny /sys/[^f]*/** wklx,
  deny /sys/f[^s]*/** wklx,
  deny /sys/fs/[^c]*/** wklx,
  deny /sys/fs/c[^g]*/** wklx,
  deny /sys/fs/cg[^r]*/** wklx,
  deny /sys/firmware/** rwklx,
  deny /sys/devices/virtual/powercap/** rwklx,
  deny /sys/kernel/security/** rwklx,

  # Host (privileged) processes may send signals to container processes.
  signal (receive) peer=unconfined,
  # runc may send signals to container processes (for "podman stop").
  signal (receive) peer=runc,
  # crun may send signals to container processes (for "podman stop").
  signal (receive) peer=crun,
  # Container processes may send signals amongst themselves.
  signal (send,receive) peer="cello-default",
  # With kernel.apparmor_restrict_unprivileged_unconfined=1, an unprivileged
  # profile change is converted to stacking, producing a stacked label such
  # as "<name>//&unconfined".
  # Allow signals to peers with this stacked label as well.
  signal (send,receive) peer="cello-default//&unconfined",
  # The runtimes confine their supervisors, so an exec stacks our profile
  # with the runtime's label (podman lane: "cello-default//&crun", exact
  # label never plain "cello-default (enforce)"): same treatment as the
  # unconfined stack, or the same-profile peers never match.
  signal (send,receive) peer="cello-default//&crun",
  signal (send,receive) peer="cello-default//&runc",
  # allow processes within the container to trace each other, provided all other LSM and yama settings allow it.
  ptrace (trace,tracedby,read,readby) peer="cello-default",
  # Same stacked-label peer as the signal rule above.
  ptrace (trace,tracedby,read,readby) peer="cello-default//&unconfined",
  # Same runtime stacks as the signal rules above.
  ptrace (trace,tracedby,read,readby) peer="cello-default//&crun",
  ptrace (trace,tracedby,read,readby) peer="cello-default//&runc",
}
"#;

/// The node's hint that the daemon host enforces AppArmor: the kernel
/// parameter is global state, visible from a node container on the same
/// kernel, while the node's own `/etc/apparmor.d` says nothing about the
/// daemon host (a slim node image has no such dir). The hint only decides
/// the fence's widened privileges; the fence verifies host enforcement
/// itself (kernel param, host securityfs, host userspace) and reports the
/// authoritative verdict back, which decides the profile selection below.
/// Anything missing here means the stock profile stays, exactly as
/// before. A kernel without enforcement leaves the kill's `/proc` scan
/// working, so there is nothing to fix there.
fn node_kernel_enforces_apparmor() -> bool {
    kernel_enforces_apparmor(std::path::Path::new(
        "/sys/module/apparmor/parameters/enabled",
    ))
}

/// The kernel-parameter half of the hint, over an injectable path so
/// tests simulate a node that sees enforcement without any userspace dir.
fn kernel_enforces_apparmor(param: &std::path::Path) -> bool {
    // Host sysfs, not cell storage.
    #[allow(clippy::disallowed_methods)]
    let enabled = std::fs::read_to_string(param);
    enabled.is_ok_and(|text| text.trim() == "Y")
}

/// The fence's host-side AppArmor verdict, reported by the fence shell's
/// `CELLO_HOST_APPARMOR` marker and cached at fence install (which every
/// container start awaits): authoritative because the fence sees the
/// daemon host through its binds, unlike the node's own filesystem.
/// Before the first install, the node's kernel hint (same kernel when the
/// node shares the daemon host).
static HOST_APPARMOR: std::sync::RwLock<Option<bool>> = std::sync::RwLock::new(None);

/// The AppArmor verdict the profile selection uses: the fence's report
/// once installed, else the node's kernel hint.
fn host_apparmor_reported() -> bool {
    HOST_APPARMOR
        .read()
        .unwrap()
        .unwrap_or_else(node_kernel_enforces_apparmor)
}

/// The fence's `CELLO_HOST_APPARMOR` marker, from its stdout: `=1` when
/// the fence saw host enforcement and loaded the profile, `=0` when it
/// saw none and skipped the load. Pure so tests pin both branches and
/// the absent-marker case without an engine.
fn fence_host_apparmor(logs: &str) -> Option<bool> {
    logs.lines().rev().find_map(|line| match line.trim() {
        "CELLO_HOST_APPARMOR=1" => Some(true),
        "CELLO_HOST_APPARMOR=0" => Some(false),
        _ => None,
    })
}

/// The AppArmor `SecurityOpt` for workload containers: none on Docker
/// (which keeps `docker-default`) or without the fence's host-side
/// verdict; on Podman with a loaded profile it names `cello-default`,
/// whose same-profile rules let the kill reach the exec's tree.
fn apparmor_security_opt(engine: EngineKind, apparmor: bool) -> Option<&'static str> {
    (matches!(engine, EngineKind::Podman) && apparmor).then_some("apparmor=cello-default")
}

/// Whether the fence container widens its privileges for a profile load
/// at fence install: only Podman containers run under `cello-default`
/// (Docker keeps `docker-default`), and only when the node's kernel
/// hint sees enforcement — the node's userspace dir is not consulted,
/// since a node container has none while the daemon host may enforce.
/// The fence then verifies the host itself and reports back; Docker
/// hosts keep the old fence privileges exactly as before.
fn fence_loads_apparmor_profile(engine: EngineKind, apparmor: bool) -> bool {
    matches!(engine, EngineKind::Podman) && apparmor
}

#[cfg(test)]
mod apparmor_tests {
    use super::*;

    /// The profile is the `docker-default` template with renamed peers: the
    /// ABI pin and both includes (resolved from the bind-mounted host
    /// `/etc/apparmor.d` at load), the obsolete-family and `/proc`/`/sys`
    /// denies, same-profile signal and ptrace plus their stacked-label
    /// variants, and no reference to the stock profile whose stacking
    /// breaks peer matching. The confined-daemon signal rule is omitted.
    #[test]
    fn profile_names_cello_default_and_keeps_docker_rules() {
        assert!(
            CELLO_APPARMOR_PROFILE.contains("abi <abi/3.0>,\n#include <tunables/global>"),
            "{CELLO_APPARMOR_PROFILE}"
        );
        assert!(
            CELLO_APPARMOR_PROFILE
                .contains("profile cello-default flags=(attach_disconnected,mediate_deleted) {"),
            "{CELLO_APPARMOR_PROFILE}"
        );
        assert!(
            CELLO_APPARMOR_PROFILE.contains("#include <abstractions/base>"),
            "{CELLO_APPARMOR_PROFILE}"
        );
        assert!(
            CELLO_APPARMOR_PROFILE.contains("deny network vsock,"),
            "{CELLO_APPARMOR_PROFILE}"
        );
        assert!(
            CELLO_APPARMOR_PROFILE.contains("signal (send,receive) peer=\"cello-default\","),
            "{CELLO_APPARMOR_PROFILE}"
        );
        assert!(
            CELLO_APPARMOR_PROFILE
                .contains("signal (send,receive) peer=\"cello-default//&unconfined\","),
            "{CELLO_APPARMOR_PROFILE}"
        );
        assert!(
            CELLO_APPARMOR_PROFILE.contains("signal (send,receive) peer=\"cello-default//&crun\","),
            "{CELLO_APPARMOR_PROFILE}"
        );
        assert!(
            CELLO_APPARMOR_PROFILE
                .contains("ptrace (trace,tracedby,read,readby) peer=\"cello-default\","),
            "{CELLO_APPARMOR_PROFILE}"
        );
        assert!(
            CELLO_APPARMOR_PROFILE.contains(
                "ptrace (trace,tracedby,read,readby) peer=\"cello-default//&unconfined\","
            ),
            "{CELLO_APPARMOR_PROFILE}"
        );
        assert!(
            CELLO_APPARMOR_PROFILE
                .contains("ptrace (trace,tracedby,read,readby) peer=\"cello-default//&crun\","),
            "{CELLO_APPARMOR_PROFILE}"
        );
        assert!(
            CELLO_APPARMOR_PROFILE.contains("deny @{PROC}/* w,"),
            "{CELLO_APPARMOR_PROFILE}"
        );
        assert!(
            CELLO_APPARMOR_PROFILE.contains("deny mount,"),
            "{CELLO_APPARMOR_PROFILE}"
        );
        assert!(
            !CELLO_APPARMOR_PROFILE.contains("containers-default"),
            "{CELLO_APPARMOR_PROFILE}"
        );
        assert!(
            !CELLO_APPARMOR_PROFILE.contains("peer=docker")
                && !CELLO_APPARMOR_PROFILE.contains("peer=\"docker"),
            "{CELLO_APPARMOR_PROFILE}"
        );
    }

    /// The profile opt applies to Podman-with-AppArmor only: Docker keeps
    /// `docker-default`, and hosts without AppArmor stay exactly as before.
    #[test]
    fn security_opt_is_podman_with_apparmor_only() {
        assert_eq!(
            apparmor_security_opt(EngineKind::Podman, true),
            Some("apparmor=cello-default")
        );
        assert_eq!(apparmor_security_opt(EngineKind::Podman, false), None);
        assert_eq!(apparmor_security_opt(EngineKind::Docker, true), None);
        assert_eq!(apparmor_security_opt(EngineKind::Docker, false), None);
    }

    /// Only a Podman fence loads the profile (and widens its privileges
    /// for the load): a Docker fence keeps the old privileges even on an
    /// AppArmor host, and hosts without AppArmor skip the load entirely.
    #[test]
    fn fence_profile_load_is_podman_with_apparmor_only() {
        assert!(fence_loads_apparmor_profile(EngineKind::Podman, true));
        assert!(!fence_loads_apparmor_profile(EngineKind::Podman, false));
        assert!(!fence_loads_apparmor_profile(EngineKind::Docker, true));
        assert!(!fence_loads_apparmor_profile(EngineKind::Docker, false));
    }

    /// The fence shell probes for the parser before loading: a stored
    /// fence image from before the AppArmor support fails the install
    /// with a redeploy directive (fail-closed) instead of a bare
    /// "apparmor_parser: not found".
    #[test]
    fn fence_shell_directs_stale_images_to_redeploy() {
        assert!(
            FENCE_SH.contains("command -v apparmor_parser"),
            "{FENCE_SH}"
        );
        assert!(
            FENCE_SH.contains("redeploy to rebuild the fence image"),
            "{FENCE_SH}"
        );
        assert!(
            FENCE_SH.contains("apparmor_parser -r /tmp/cello-default"),
            "{FENCE_SH}"
        );
    }

    /// The node's hint needs no userspace dir: a node container that sees
    /// the kernel parameter set (but has no `/etc/apparmor.d` of its own)
    /// still hints enforcement, while an unset or missing parameter does
    /// not. The daemon host's userspace is the fence's check, not this one.
    #[test]
    #[allow(clippy::disallowed_methods)]
    fn node_hint_needs_no_userspace_dir() {
        let dir = tempfile::tempdir().expect("scratch dir");
        let param = dir.path().join("enabled");
        std::fs::write(&param, "Y\n").expect("fake kernel parameter");
        assert!(kernel_enforces_apparmor(&param));
        std::fs::write(&param, "N\n").expect("fake kernel parameter");
        assert!(!kernel_enforces_apparmor(&param));
        assert!(!kernel_enforces_apparmor(&dir.path().join("missing")));
        assert!(
            !dir.path().join("apparmor.d").exists(),
            "no userspace dir involved"
        );
    }

    /// The fence's verdict marker parses in both branches, and absence
    /// stays unknown (Docker, or a fence that skips the AppArmor branch,
    /// prints no marker and leaves the cache alone).
    #[test]
    fn fence_marker_parses_verdict_and_absence() {
        assert_eq!(
            fence_host_apparmor("nft output\nCELLO_HOST_APPARMOR=1\n"),
            Some(true)
        );
        assert_eq!(
            fence_host_apparmor("nft output\nCELLO_HOST_APPARMOR=0\n"),
            Some(false)
        );
        assert_eq!(fence_host_apparmor("nft output\n"), None);
    }

    /// The fence shell detects the daemon host itself (global kernel
    /// parameter, host securityfs, host userspace) and reports which
    /// branch it took; the profile load runs only in the enforcing
    /// branch. A node container without `/etc/apparmor.d` still gets a
    /// verdict, because the check reads the host's paths.
    #[test]
    fn fence_shell_detects_host_and_reports() {
        assert!(
            FENCE_SH.contains("/sys/module/apparmor/parameters/enabled"),
            "{FENCE_SH}"
        );
        assert!(
            FENCE_SH.contains("/sys/kernel/security/apparmor"),
            "{FENCE_SH}"
        );
        assert!(FENCE_SH.contains("/etc/apparmor.d"), "{FENCE_SH}");
        assert!(FENCE_SH.contains("CELLO_HOST_APPARMOR=1"), "{FENCE_SH}");
        assert!(FENCE_SH.contains("CELLO_HOST_APPARMOR=0"), "{FENCE_SH}");
    }
}

#[cfg(test)]
mod bridge_fence_tests {
    use super::*;

    /// The bridge table drops exactly switched traffic on the cello
    /// bridges, and nothing else: one rule, matching the input bridge
    /// by name, in a forward hook that locally destined and
    /// host-originated frames never cross.
    #[test]
    fn bridge_table_drops_only_switched_traffic_on_cello_bridges() {
        assert!(BRIDGE_FENCE_RULES.contains("table bridge cello"));
        assert!(BRIDGE_FENCE_RULES.contains("type filter hook forward"));
        assert!(
            BRIDGE_FENCE_RULES.contains(r#"meta ibrname { "cello0", "cello1" } drop"#),
            "{BRIDGE_FENCE_RULES}"
        );
        assert_eq!(
            BRIDGE_FENCE_RULES.matches("drop").count(),
            1,
            "exactly one verdict: {BRIDGE_FENCE_RULES}"
        );
        assert!(
            !BRIDGE_FENCE_RULES
                .lines()
                .any(|line| line.trim_start().starts_with("accept")),
            "no accept verdicts to audit: {BRIDGE_FENCE_RULES}"
        );
    }
}
/// The input-chain lines Podman adds ahead of the reject: netavark serves
/// container DNS from the bridge gateway (aardvark-dns on port 53), which
/// the fence would otherwise reject, failing every lookup with
/// `EAI_AGAIN`. UDP carries the queries, TCP the truncated retries; both
/// name no address family, so v4 and v6 gateways are covered. The input
/// chain only sees host-directed traffic, so these lines admit exactly
/// DNS to the host — every other host port stays rejected by the line
/// below them, and the forward chain still rejects the private ranges.
/// Docker keeps [`FENCE_RULES`] unchanged: its embedded resolver answers
/// at `127.0.0.11` inside the container netns, so opening host port 53 to
/// Docker bridges would widen the host surface for no benefit.
const FENCE_PODMAN_DNS_INPUT: &str = r#"    iifname { "cello0", "cello1" } udp dport 53 accept
    iifname { "cello0", "cello1" } tcp dport 53 accept"#;

/// The installed ruleset before any node-netns exception: [`FENCE_RULES`]
/// on Docker, plus the DNS exception on Podman. Pure so tests pin the
/// per-engine shape without a daemon.
fn fence_base_rules(engine: EngineKind) -> String {
    match engine {
        EngineKind::Docker => FENCE_RULES.to_string(),
        EngineKind::Podman => FENCE_RULES.replacen(
            "    iifname { \"cello0\", \"cello1\" } reject",
            &format!("{FENCE_PODMAN_DNS_INPUT}\n    iifname {{ \"cello0\", \"cello1\" }} reject"),
            1,
        ),
    }
}

/// The payload `ensure_fence` hands the fence container: the engine's inet
/// base plus the unconditional bridge table. Pure so tests pin the
/// per-engine composition without a daemon.
fn fence_install_payload(inet: String) -> String {
    format!("{inet}{BRIDGE_FENCE_RULES}")
}

/// The `POST /containers/create` body that installs the fence, pure so
/// tests and the engine manifest pin the per-shape bytes without a daemon:
/// `image` is the fence image reference, `node` this node's id, `rules`
/// the installed ruleset ([`fence_rules_for_install`]), and `apparmor` the
/// [`fence_loads_apparmor_profile`] verdict. [`ensure_fence`] sends exactly
/// this value; the manifest publishes its template with the same slots.
fn fence_create_body(image: &str, node: &str, rules: &str, apparmor: bool) -> Value {
    let mut env = vec![format!("CELLO_NFT={rules}")];
    if apparmor {
        env.push("CELLO_APPARMOR=1".to_string());
        env.push(format!("CELLO_PROFILE={CELLO_APPARMOR_PROFILE}"));
    }
    let mut host_config = json!({
        "NetworkMode": "host",
        "CapAdd": ["NET_ADMIN"],
    });
    if apparmor {
        host_config["SecurityOpt"] = json!(["apparmor=unconfined"]);
        host_config["CapAdd"] = json!(["NET_ADMIN", "MAC_ADMIN"]);
        host_config["Binds"] = json!([
            "/sys/kernel/security:/sys/kernel/security",
            "/etc/apparmor.d:/etc/apparmor.d:ro"
        ]);
    }
    json!({
        "Image": image,
        "Env": env,
        "Cmd": ["sh", "-c", FENCE_SH],
        "Labels": { "cello.node": node, "cello.fence": "1" },
        "HostConfig": host_config,
    })
}

/// The image's exposed TCP ports from a daemon image-inspect body
/// (`Config.ExposedPorts`, keys such as `"8080/tcp"`). UDP entries are
/// ignored: the node only ever dials TCP. Unparseable keys are skipped,
/// never fatal.
fn exposed_tcp_ports(inspect: &Value) -> Vec<u16> {
    inspect
        .get("Config")
        .and_then(|config| config.get("ExposedPorts"))
        .and_then(Value::as_object)
        .map(|ports| {
            ports
                .keys()
                .filter_map(|key| {
                    key.strip_suffix("/tcp")?
                        .parse::<u16>()
                        .ok()
                        .filter(|port| *port != 0)
                })
                .collect()
        })
        .unwrap_or_default()
}

/// Explicit loopback-only bindings for the exposed TCP ports: an empty
/// `HostPort` lets the daemon pick the host port, exactly as
/// `PublishAllPorts` did, while `HostIp` pins the bind to loopback instead
/// of Docker's `0.0.0.0` default.
fn loopback_port_bindings(ports: &[u16]) -> serde_json::Map<String, Value> {
    ports
        .iter()
        .map(|port| {
            (
                format!("{port}/tcp"),
                json!([{"HostIp": "127.0.0.1", "HostPort": ""}]),
            )
        })
        .collect()
}

/// Docker's bridge option that forbids traffic between two containers on
/// the same bridge. The node still reaches every container, because it
/// speaks from the host side of the bridge. Docker-only: Podman's compat
/// layer consumes it into netavark state (netavark `isolate:true` on 4.9,
/// ignored with a warning on 6.x) instead of isolating the bridge, so
/// Podman networks are created without it. Container isolation is the
/// fence's forward and input chains plus, for same-bridge L2 traffic the
/// inet forward chain cannot see when the host disabled
/// bridge-nf-call-iptables, the bridge-family table; the forward chain's
/// rejects cover the subnets both engines allocate (Docker's 172.18/16
/// pools and netavark's 10.88/10.89 pools).
const ICC_OPTION: &str = "com.docker.network.bridge.enable_icc";

/// The `POST /networks/create` body for one of the two bridges, pure so
/// tests pin the per-engine shape without a daemon. Docker gets the ICC
/// and bridge-name options; Podman gets the bridge name alone (which its
/// compat layer honors for the fence's `iifname` match), never the ICC
/// option: sending it warns on every Podman probed and maps onto
/// netavark `isolate` version-dependently, while a clean create warns
/// about nothing on any version.
fn network_create_body(name: &str, internal: bool, bridge: &str, engine: EngineKind) -> Value {
    let mut options = serde_json::Map::new();
    if engine == EngineKind::Docker {
        options.insert(ICC_OPTION.to_string(), Value::String("false".to_string()));
    }
    options.insert(
        BRIDGE_NAME_OPTION.to_string(),
        Value::String(bridge.to_string()),
    );
    json!({
        "Name": name,
        "Driver": "bridge",
        "Internal": internal,
        "Options": Value::Object(options),
    })
}

/// Whether a libpod network inspect describes a fresh Cello bridge: its
/// `network_interface` is the bridge name the fence's `iifname` match
/// needs. Podman's compat inspect hides everything the daemon consumed
/// (`Options` comes back empty even for the bridge name it honored —
/// probed on 4.9.3), so Podman freshness must read the native inspect.
/// Pure so tests pin it without a daemon.
fn podman_bridge_fresh(inspect: &Value, bridge: &str) -> bool {
    inspect.get("network_interface").and_then(Value::as_str) == Some(bridge)
}

#[cfg(test)]
mod podman_freshness_tests {
    use super::*;

    fn inspect(interface: Option<&str>) -> Value {
        match interface {
            Some(name) => serde_json::json!({ "network_interface": name }),
            None => serde_json::json!({}),
        }
    }

    /// The libpod inspect names the fence's bridge: fresh.
    #[test]
    fn matching_interface_is_fresh() {
        assert!(podman_bridge_fresh(&inspect(Some("cello0")), "cello0"));
        assert!(podman_bridge_fresh(&inspect(Some("cello1")), "cello1"));
    }

    /// A Podman that stops honoring the bridge-name option (or any
    /// other interface) is stale: recreate rather than run unfenced.
    #[test]
    fn other_or_missing_interface_is_stale() {
        assert!(!podman_bridge_fresh(&inspect(Some("podman0")), "cello0"));
        assert!(!podman_bridge_fresh(&inspect(None), "cello0"));
        assert!(!podman_bridge_fresh(&Value::Null, "cello0"));
    }
}

#[cfg(test)]
mod network_body_tests {
    use super::*;

    #[test]
    fn docker_networks_carry_icc_and_bridge_name() {
        let body = network_create_body("cello", false, OPEN_BRIDGE, EngineKind::Docker);
        assert_eq!(body["Name"], serde_json::json!("cello"));
        assert_eq!(body["Driver"], serde_json::json!("bridge"));
        assert_eq!(body["Internal"], serde_json::json!(false));
        let options = body["Options"].as_object().expect("options object");
        assert_eq!(
            options.get(ICC_OPTION).and_then(Value::as_str),
            Some("false"),
            "{body}"
        );
        assert_eq!(
            options.get(BRIDGE_NAME_OPTION).and_then(Value::as_str),
            Some(OPEN_BRIDGE),
            "{body}"
        );
        let internal =
            network_create_body("cello-internal", true, INTERNAL_BRIDGE, EngineKind::Docker);
        assert_eq!(internal["Internal"], serde_json::json!(true));
        assert_eq!(
            internal["Options"][BRIDGE_NAME_OPTION],
            serde_json::json!(INTERNAL_BRIDGE)
        );
    }

    /// Podman networks carry the bridge name alone: sending Docker's ICC
    /// option maps it to netavark `isolate:true` on older Podman, which
    /// drops all external forwarded traffic (newer Podman ignores it with
    /// a warning). The fence keeps container isolation instead.
    #[test]
    fn podman_networks_skip_icc_but_keep_the_bridge_name() {
        for (name, internal, bridge) in [
            ("cello", false, OPEN_BRIDGE),
            ("cello-internal", true, INTERNAL_BRIDGE),
        ] {
            let body = network_create_body(name, internal, bridge, EngineKind::Podman);
            assert_eq!(body["Name"], serde_json::json!(name));
            assert_eq!(body["Internal"], serde_json::json!(internal));
            let options = body["Options"].as_object().expect("options object");
            assert!(
                !options.contains_key(ICC_OPTION),
                "Podman must not get the ICC option: {body}"
            );
            assert_eq!(
                options.get(BRIDGE_NAME_OPTION).and_then(Value::as_str),
                Some(bridge),
                "{body}"
            );
        }
    }

    /// The fence's forward rejects cover the subnets both engines
    /// allocate: Docker's 172.18/16-style pools and netavark's default
    /// 10.88/10.89 pools, plus the link-local gateway address Podman
    /// serves DNS from. Container-to-container traffic crossing the
    /// forward chain is rejected on Podman exactly as ICC rejects it on
    /// Docker.
    #[test]
    fn fence_rejects_both_engines_container_subnets() {
        fn masked(addr: Ipv4Addr, prefix: u32) -> u32 {
            u32::from(addr) & (!0u32 << (32 - prefix))
        }
        fn covered(subnet: Ipv4Addr, prefix: u32) -> bool {
            FENCE_REJECT_V4.iter().any(|(net, net_prefix)| {
                net_prefix <= &prefix && masked(subnet, *net_prefix) == masked(*net, *net_prefix)
            })
        }
        for (subnet, prefix) in [
            // Netavark defaults (podman network create with no subnet).
            (Ipv4Addr::new(10, 88, 0, 0), 16),
            (Ipv4Addr::new(10, 89, 0, 0), 24),
            (Ipv4Addr::new(10, 89, 1, 0), 24),
            // Docker defaults.
            (Ipv4Addr::new(172, 18, 0, 0), 16),
            (Ipv4Addr::new(192, 168, 0, 0), 20),
        ] {
            assert!(
                covered(subnet, prefix),
                "{subnet}/{prefix} escapes the fence"
            );
        }
    }
}

/// The forward chain's private-range reject lines, as anchors for the
/// node-netns exception. They must match both base rulesets verbatim,
/// exactly once each; the fence tests pin that.
const FENCE_FORWARD_REJECT_V4: &str = r#"    iifname { "cello0", "cello1" } ip daddr { 169.254.0.0/16, 10.0.0.0/8, 172.16.0.0/12, 192.168.0.0/16, 100.64.0.0/10 } reject"#;
const FENCE_FORWARD_REJECT_V6: &str =
    r#"    iifname { "cello0", "cello1" } ip6 daddr { fe80::/10, fc00::/7 } reject"#;

/// The private ranges the forward chain rejects, as data mirroring
/// `FENCE_RULES` (the fence tests keep the two in sync). A node-netns
/// exception is only ever cut for an address inside these ranges: traffic
/// to anything outside them is never fenced, so an exception for it would
/// be a no-op.
const FENCE_REJECT_V4: &[(Ipv4Addr, u32)] = &[
    (Ipv4Addr::new(169, 254, 0, 0), 16),
    (Ipv4Addr::new(10, 0, 0, 0), 8),
    (Ipv4Addr::new(172, 16, 0, 0), 12),
    (Ipv4Addr::new(192, 168, 0, 0), 16),
    (Ipv4Addr::new(100, 64, 0, 0), 10),
];
const FENCE_REJECT_V6: &[(Ipv6Addr, u32)] = &[
    (Ipv6Addr::new(0xfe80, 0, 0, 0, 0, 0, 0, 0), 10),
    (Ipv6Addr::new(0xfc00, 0, 0, 0, 0, 0, 0, 0), 7),
];

/// `CELLO_FENCE_NODE_NETNS`: `auto` cuts the node-netns exception into the
/// fence (see `fence_ruleset`); unset or `off` installs `FENCE_RULES`
/// unchanged. Anything else fails the fence install, so no container
/// starts on a node whose fence mode is misspelled.
const FENCE_NODE_NETNS_ENV: &str = "CELLO_FENCE_NODE_NETNS";
/// `CELLO_FENCE_NODE_ADDRS`: comma-separated IPs the exception covers
/// instead of the discovered addresses. Nodes sharing one engine install
/// one shared table, so each must pin the same union of node addresses;
/// the last install wins, and a union keeps every node's replies passing.
const FENCE_NODE_ADDRS_ENV: &str = "CELLO_FENCE_NODE_ADDRS";

/// The node-netns fence mode of this node.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum FenceNodeNetns {
    Off,
    Auto,
}

impl FenceNodeNetns {
    fn parse(value: &str) -> anyhow::Result<Self> {
        match value.trim() {
            "" | "off" => Ok(Self::Off),
            "auto" => Ok(Self::Auto),
            other => Err(anyhow!(
                "{FENCE_NODE_NETNS_ENV} is {other:?}: want \"off\" or \"auto\""
            )),
        }
    }

    fn from_env() -> anyhow::Result<Self> {
        match std::env::var(FENCE_NODE_NETNS_ENV) {
            Ok(value) => Self::parse(&value),
            Err(std::env::VarError::NotPresent) => Ok(Self::Off),
            Err(error) => Err(anyhow!(
                "{FENCE_NODE_NETNS_ENV} is not valid unicode: {error}"
            )),
        }
    }
}

fn v4_contains(net: Ipv4Addr, prefix: u32, addr: Ipv4Addr) -> bool {
    if !(1..=32).contains(&prefix) {
        return false;
    }
    let mask = !0u32 << (32 - prefix);
    u32::from(addr) & mask == u32::from(net) & mask
}

fn v6_contains(net: Ipv6Addr, prefix: u32, addr: Ipv6Addr) -> bool {
    if !(1..=128).contains(&prefix) {
        return false;
    }
    let (addr, net) = (addr.octets(), net.octets());
    let full = (prefix / 8) as usize;
    if addr[..full] != net[..full] {
        return false;
    }
    let rest = prefix % 8;
    if rest == 0 {
        return true;
    }
    let mask = !0u8 << (8 - rest);
    addr[full] & mask == net[full] & mask
}

/// Whether the forward chain rejects traffic to `addr`.
fn fenced_range(addr: &IpAddr) -> bool {
    match addr {
        IpAddr::V4(addr) => FENCE_REJECT_V4
            .iter()
            .any(|(net, prefix)| v4_contains(*net, *prefix, *addr)),
        IpAddr::V6(addr) => FENCE_REJECT_V6
            .iter()
            .any(|(net, prefix)| v6_contains(*net, *prefix, *addr)),
    }
}

/// The exception-worthy subset of `candidates`: assigned addresses (never
/// loopback or unspecified) inside the fenced ranges, sorted and
/// deduplicated so the rendered ruleset is deterministic.
fn select_fence_node_addrs(candidates: impl IntoIterator<Item = IpAddr>) -> Vec<IpAddr> {
    let mut out: Vec<IpAddr> = candidates
        .into_iter()
        .filter(|addr| match addr {
            IpAddr::V4(addr) => !addr.is_loopback() && !addr.is_unspecified(),
            IpAddr::V6(addr) => !addr.is_loopback() && !addr.is_unspecified(),
        })
        .filter(fenced_range)
        .collect();
    out.sort();
    out.dedup();
    out
}

/// Parse `CELLO_FENCE_NODE_ADDRS`: comma-separated exact IPs. Anything that
/// is not an IP — a hostname, a CIDR, a typo — fails the fence install
/// outright, so a misspelled exception list never silently fences the wrong
/// addresses. The survivors go through the same selection as discovered
/// addresses, so out-of-range entries (whose traffic the fence never
/// touches) are dropped as documented no-ops.
fn parse_fence_node_addrs(value: &str) -> anyhow::Result<Vec<IpAddr>> {
    let mut out = Vec::new();
    for part in value.split(',') {
        let part = part.trim();
        if part.is_empty() {
            continue;
        }
        let addr: IpAddr = part.parse().map_err(|_| {
            anyhow!("{FENCE_NODE_ADDRS_ENV} has an entry that is not an IP address: {part:?}")
        })?;
        out.push(addr);
    }
    Ok(select_fence_node_addrs(out))
}

/// The node's own addresses from this netns, for the fence exception. The
/// fence installs on the engine host while the node dials from here, so
/// these are the source addresses whose replies cross the forward chain.
#[cfg(target_os = "linux")]
fn discover_node_addrs() -> Vec<IpAddr> {
    let mut found = Vec::new();
    // SAFETY: getifaddrs/freeifaddrs pairing; the list is only read, and
    // each sockaddr is read only as the family it claims.
    unsafe {
        let mut list: *mut libc::ifaddrs = std::ptr::null_mut();
        if libc::getifaddrs(&mut list) != 0 || list.is_null() {
            return Vec::new();
        }
        let mut item = list;
        while !item.is_null() {
            let ifa = &*item;
            if !ifa.ifa_addr.is_null() {
                let family = (*ifa.ifa_addr).sa_family as libc::c_int;
                if family == libc::AF_INET {
                    let addr = std::ptr::read_unaligned(ifa.ifa_addr as *const libc::sockaddr_in);
                    found.push(IpAddr::V4(Ipv4Addr::from(u32::from_be(
                        addr.sin_addr.s_addr,
                    ))));
                } else if family == libc::AF_INET6 {
                    let addr = std::ptr::read_unaligned(ifa.ifa_addr as *const libc::sockaddr_in6);
                    found.push(IpAddr::V6(Ipv6Addr::from(addr.sin6_addr.s6_addr)));
                }
            }
            item = ifa.ifa_next;
        }
        libc::freeifaddrs(list);
    }
    select_fence_node_addrs(found)
}

/// Discovery needs the node's netns to be the engine host's own, which only
/// a Linux node has: off Linux, `auto` without a pinned list installs the
/// unchanged fence, and an operator with a remote engine pins
/// `CELLO_FENCE_NODE_ADDRS` explicitly.
#[cfg(not(target_os = "linux"))]
fn discover_node_addrs() -> Vec<IpAddr> {
    tracing::warn!(
        event = "container_fence_no_discovery",
        "node address discovery needs Linux; set {FENCE_NODE_ADDRS_ENV} to cut the exception, or the fence installs unchanged"
    );
    Vec::new()
}

/// The fence with a node-netns exception for `node_addrs`: a node that
/// itself lives in a container netns dials its containers from a private
/// address, and the forward rejects drop the replies, so the node cannot
/// reach its own containers.
///
/// An empty list installs the engine's base ruleset byte for byte
/// ([`fence_base_rules`]), so `auto` with no addresses and every `off`
/// node run exactly today's ruleset. Otherwise one accept line per family
/// goes directly ahead of that family's private-range reject, admitting
/// only `established,related` packets toward the node's own addresses:
/// replies to connections the node opened. A container can never open a
/// connection through the exception — a new connection's first packet is
/// never established — so the node's listeners stay closed to its
/// containers exactly as the input chain keeps them on a host-netns node.
/// `related` rides along deliberately, as in the input chain: it admits the
/// ICMP errors (unreachable, packet-too-big) that belong to a live flow, so
/// path-MTU discovery keeps working; it opens nothing without that flow.
/// The exception says nothing about which containers the node may dial; a
/// hoster running mutually untrusting tenants on one engine still enforces
/// that above cello.
fn fence_ruleset(node_addrs: &[IpAddr], engine: EngineKind) -> String {
    let mut v4: Vec<Ipv4Addr> = Vec::new();
    let mut v6: Vec<Ipv6Addr> = Vec::new();
    for addr in node_addrs {
        match addr {
            IpAddr::V4(addr) => v4.push(*addr),
            IpAddr::V6(addr) => v6.push(*addr),
        }
    }
    if v4.is_empty() && v6.is_empty() {
        return fence_base_rules(engine);
    }
    v4.sort();
    v4.dedup();
    v6.sort();
    v6.dedup();
    let mut rules = fence_base_rules(engine);
    // The anchors are pinned to both base rulesets by the fence tests; if
    // one ever misses, `replacen` leaves that family without an exception,
    // which fails closed (broken replies, never a hole).
    if !v4.is_empty() {
        let line = format!(
            "    iifname {{ \"cello0\", \"cello1\" }} ip daddr {{ {} }} ct state established,related accept\n{FENCE_FORWARD_REJECT_V4}",
            v4.iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(", ")
        );
        rules = rules.replacen(FENCE_FORWARD_REJECT_V4, &line, 1);
    }
    if !v6.is_empty() {
        let line = format!(
            "    iifname {{ \"cello0\", \"cello1\" }} ip6 daddr {{ {} }} ct state established,related accept\n{FENCE_FORWARD_REJECT_V6}",
            v6.iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(", ")
        );
        rules = rules.replacen(FENCE_FORWARD_REJECT_V6, &line, 1);
    }
    rules
}

/// The rulesets `ensure_fence` installs: the engine's base inet table
/// ([`fence_base_rules`]: `FENCE_RULES` unless `CELLO_FENCE_NODE_NETNS=auto`
/// cuts the node-netns exception) plus the bridge table
/// (`BRIDGE_FENCE_RULES`, unconditional). Every
/// misconfiguration fails here, before any container starts: an unknown
/// mode, an unreadable address list, or an unparseable entry all refuse the
/// fence rather than install a surprising one.
fn fence_rules_for_install(engine: EngineKind) -> anyhow::Result<String> {
    if FenceNodeNetns::from_env()? == FenceNodeNetns::Off {
        return Ok(fence_install_payload(fence_base_rules(engine)));
    }
    let addrs = fence_node_addrs(std::env::var(FENCE_NODE_ADDRS_ENV))?;
    if addrs.is_empty() {
        tracing::warn!(
            event = "container_fence_no_node_addrs",
            "auto found no node address in the fenced ranges; the fence installs unchanged"
        );
    } else {
        tracing::info!(
            event = "container_fence_node_addrs",
            addrs = %addrs
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(","),
            "the fence admits replies to the node's own addresses"
        );
    }
    Ok(fence_install_payload(fence_ruleset(&addrs, engine)))
}

/// The node addresses `auto` admits replies to, from the read of
/// `CELLO_FENCE_NODE_ADDRS`: unset discovers them, a list pins them.
fn fence_node_addrs(value: Result<String, std::env::VarError>) -> anyhow::Result<Vec<IpAddr>> {
    match value {
        // Set but listing nothing is ambiguous — "discover" or "no
        // exception" — so it refuses rather than guess.
        Ok(value) if value.split(',').all(|part| part.trim().is_empty()) => Err(anyhow!(
            "{FENCE_NODE_ADDRS_ENV} is set but empty; unset it to discover the node's \
             addresses or list them"
        )),
        Ok(value) => parse_fence_node_addrs(&value),
        Err(std::env::VarError::NotPresent) => Ok(discover_node_addrs()),
        Err(error) => Err(anyhow!(
            "{FENCE_NODE_ADDRS_ENV} is not valid unicode: {error}"
        )),
    }
}

/// How a cell stop treats its container.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Release {
    /// An idle eviction: keep the container under its inactivity timer.
    Keep,
    /// Ownership leaves this node, or the cell is reset: destroy it.
    Destroy,
}

/// The default inactivity window after an idle eviction when the object
/// never set one. The `@cloudflare/containers` alarm wakes the object well
/// inside this to enforce `sleepAfter`, so this is the backstop for an
/// object that never wakes, not the policy.
const DEFAULT_INACTIVITY: Duration = Duration::from_secs(10 * 60);

/// Environment every container sees. The values mirror workerd's local
/// engine: applications read the names, never the values.
const DEFAULT_ENV: &[&str] = &[
    "CLOUDFLARE_COUNTRY_A2=XX",
    "CLOUDFLARE_DEPLOYMENT_ID=xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx",
    "CLOUDFLARE_LOCATION=loc01",
    "CLOUDFLARE_REGION=REGN",
    "CLOUDFLARE_APPLICATION_ID=xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx",
];

pub struct StartParams {
    pub entrypoint: Option<Vec<String>>,
    pub env: Vec<(String, String)>,
    pub enable_internet: bool,
    pub labels: Vec<(String, String)>,
}

#[derive(Default)]
struct CellState {
    running: bool,
    /// Where the node dials the container: the bridge address on Linux,
    /// the published loopback ports elsewhere.
    address: Address,
    inactivity: Option<Duration>,
    /// The pending destroy after an idle eviction. Dropping it cancels.
    sweeper: Option<asyncrt::TaskHandle<()>>,
    /// Bumped per start so a wait from a previous run cannot report for
    /// this one.
    run: u64,
}

#[derive(Clone, Debug, Default)]
enum Address {
    #[default]
    None,
    Ip(String),
    Published(HashMap<u16, u16>),
}

pub struct CellContainer {
    scope: String,
    name: String,
    spec: Arc<ContainerSpec>,
    state: Mutex<CellState>,
    /// Processes `exec()` started in this container. An object drops one
    /// after `output()`; the rest go with the container.
    processes: Mutex<Vec<u64>>,
    /// The exit of the current run, `None` while it runs. `Some(Err)` is
    /// an engine failure the wait could not attribute to the process.
    /// Written with `send_replace`: a plain `send` discards the value
    /// while nobody subscribes, and `monitor()` usually subscribes late.
    exit: watch::Sender<Option<(u64, Result<i64, String>)>>,
    /// The newest run whose start has finished, created or failed. The
    /// object's `start()` answers before the container exists, as on
    /// Cloudflare, where the calls that follow it on the same handle wait
    /// for it; `exec()` waits on this.
    started: watch::Sender<u64>,
}

impl CellContainer {
    pub fn running(&self) -> bool {
        self.state.lock().unwrap().running
    }

    /// `host:port` for `getTcpPort(port)`.
    pub fn address(&self, port: u16) -> Result<String, String> {
        let state = self.state.lock().unwrap();
        if !state.running {
            return Err("the container is not running".to_string());
        }
        match &state.address {
            Address::Ip(ip) => Ok(format!("{ip}:{port}")),
            Address::Published(ports) => ports
                .get(&port)
                .map(|host| format!("127.0.0.1:{host}"))
                .ok_or_else(|| {
                    format!(
                        "The container is not listening on port {port}: on this platform a port \
                         must be declared with EXPOSE in the image"
                    )
                }),
            Address::None => Err(format!("The container is not listening on port {port}")),
        }
    }

    pub fn set_inactivity(&self, duration: Duration) {
        self.state.lock().unwrap().inactivity = Some(duration);
    }

    /// Open the next run, synchronously, before the start is even queued.
    /// The object's `start()` returns at once and its `monitor()` follows
    /// immediately, so the run they both mean must exist before either
    /// effect runs, or the monitor would find the previous run's exit and
    /// report the new container dead on arrival.
    pub fn begin_run(&self) -> u64 {
        let mut state = self.state.lock().unwrap();
        state.run += 1;
        state.running = true;
        state.address = Address::None;
        let run = state.run;
        drop(state);
        self.exit.send_replace(None);
        run
    }

    /// Mark `run`'s start finished (an older run never moves the mark back).
    pub fn finish_start(&self, run: u64) {
        self.started.send_if_modified(|done| {
            let newer = run > *done;
            if newer {
                *done = run;
            }
            newer
        });
    }

    /// The run `monitor()` waits on: the newest one.
    pub fn current_run(&self) -> u64 {
        self.state.lock().unwrap().run
    }
}

/// A run whose start is in flight: dropping it marks the start finished,
/// whichever way the start ends (done, failed, or cancelled and dropped),
/// so an `exec()` waiting on the run never waits forever.
pub struct StartGuard {
    cell: Arc<CellContainer>,
    run: u64,
}

impl StartGuard {
    pub fn new(cell: Arc<CellContainer>, run: u64) -> Self {
        Self { cell, run }
    }

    pub fn cell(&self) -> &Arc<CellContainer> {
        &self.cell
    }

    pub fn run(&self) -> u64 {
        self.run
    }
}

impl Drop for StartGuard {
    fn drop(&mut self) {
        self.cell.finish_start(self.run);
    }
}

pub struct ContainerEngine {
    /// Which daemon serves `docker`: Docker keeps container isolation in
    /// the bridge (`enable_icc:false`), Podman in the fence (its compat
    /// layer maps that bridge option to netavark `isolate:true`, which
    /// drops all external forwarded traffic). Detected once in
    /// `connect`.
    engine: EngineKind,
    /// See `Config::runtime`.
    runtime: Option<String>,
    /// See `Config::dns`.
    dns: Vec<String>,
    /// The absolute path of the container resolv.conf this engine wrote and
    /// bind-mounts; `None` when it could not be written.
    resolv_conf: Option<PathBuf>,
    docker: Docker,
    node: String,
    bucket: Option<crate::bucket::Bucket>,
    /// Per-image load lock, so two cells of one class starting together
    /// load the tar once.
    images: Mutex<HashMap<String, Arc<tokio::sync::Mutex<bool>>>>,
    cells: Mutex<HashMap<String, Arc<CellContainer>>>,
    networks: tokio::sync::Mutex<Option<(String, String)>>,
    /// Whether this process has installed the fence on the node's bridges.
    fenced: tokio::sync::Mutex<bool>,
}

/// What the runtime told this module about the node: set once at start.
struct Config {
    node: String,
    bucket: Option<crate::bucket::Bucket>,
    /// `CELLO_CONTAINER_RUNTIME`: the OCI runtime every container starts
    /// under, such as `runsc` (gVisor) or `kata` (a VM). `None` is the
    /// daemon's default, which is `runc` unless the operator changed it. A
    /// class can override it, see `ContainerSpec::runtime`.
    runtime: Option<String>,
    /// `CELLO_CONTAINER_DNS`: the resolvers a container gets, overriding
    /// `DEFAULT_CONTAINER_DNS`. Empty takes the default when a runtime is in
    /// use and the daemon's otherwise.
    dns: Vec<String>,
    /// The node's state directory. cello writes the container resolv.conf
    /// here and bind-mounts it, so the path must be the same on the host as
    /// Cello sees it; a self-hosted node runs cello as a host process, and
    /// the lab mounts the directory one-to-one.
    data_dir: PathBuf,
}

static CONFIG: RwLock<Option<Config>> = RwLock::new(None);
/// The deployment's container classes. Replaced on every generation swap;
/// a running container keeps the spec it started with.
static SPECS: RwLock<Vec<Arc<ContainerSpec>>> = RwLock::new(Vec::new());
/// The deployment's `cello-fence` image; see `Manifest::fence_image`.
static FENCE_IMAGE: RwLock<Option<String>> = RwLock::new(None);
/// The engine, connected on first use. A node whose deployment declares no
/// container class never opens the socket.
static ENGINE: tokio::sync::OnceCell<Arc<ContainerEngine>> = tokio::sync::OnceCell::const_new();

pub fn configure(node: String, bucket: Option<crate::bucket::Bucket>, data_dir: PathBuf) {
    let runtime = std::env::var("CELLO_CONTAINER_RUNTIME")
        .ok()
        .filter(|runtime| !runtime.is_empty());
    let dns = std::env::var("CELLO_CONTAINER_DNS")
        .unwrap_or_default()
        .split(',')
        .map(|resolver| resolver.trim().to_string())
        .filter(|resolver| !resolver.is_empty())
        .collect();
    *CONFIG.write().unwrap() = Some(Config {
        node,
        bucket,
        runtime,
        dns,
        data_dir,
    });
}

pub fn install_specs(specs: Vec<ContainerSpec>, fence_image: Option<String>) {
    *SPECS.write().unwrap() = specs.into_iter().map(Arc::new).collect();
    *FENCE_IMAGE.write().unwrap() = fence_image;
}

pub fn spec(class: &str) -> Option<Arc<ContainerSpec>> {
    SPECS
        .read()
        .unwrap()
        .iter()
        .find(|spec| spec.class_name == class)
        .cloned()
}

/// The engine, connecting on the first call. A failure is returned rather
/// than cached, so a daemon that comes up later is found by the next call.
pub async fn engine() -> anyhow::Result<Arc<ContainerEngine>> {
    ENGINE
        .get_or_try_init(|| async {
            let (node, bucket, runtime, dns, data_dir) = {
                let config = CONFIG.read().unwrap();
                let config = config.as_ref().ok_or_else(|| {
                    anyhow!("the container engine is not configured on this node")
                })?;
                (
                    config.node.clone(),
                    config.bucket.clone(),
                    config.runtime.clone(),
                    config.dns.clone(),
                    config.data_dir.clone(),
                )
            };
            let docker = Docker::discover().ok_or_else(|| {
                anyhow!(
                    "no container engine: set DOCKER_HOST to a unix socket, or run a Docker or \
                     Podman daemon on this node"
                )
            })?;
            crate::egress::register_container_checks(
                |ip, port| {
                    engine_if_ready().is_some_and(|e| e.is_worker_container_endpoint(ip, port))
                },
                |ip| engine_if_ready().is_some_and(|e| e.is_worker_container_ip(ip)),
            );
            Ok(Arc::new(
                ContainerEngine::connect(docker, node, bucket, runtime, dns, data_dir).await?,
            ))
        })
        .await
        .cloned()
}

/// The engine only if a previous call connected it.
pub fn engine_if_ready() -> Option<Arc<ContainerEngine>> {
    ENGINE.get().cloned()
}

/// Destroy every container of this node at process exit. A preserve
/// shutdown (`cello dev` on Ctrl-C) keeps its cells resident and stops
/// none of them, and a handoff cut by the deadline leaves cells behind
/// too; without this their containers ran on until the next start of the
/// same node reaped them, invisible to the object that owned them.
pub async fn shutdown() {
    let Some(engine) = engine_if_ready() else {
        return;
    };
    if let Err(error) = engine.reap().await {
        tracing::warn!(
            event = "container_shutdown_reap_failed",
            error = %format!("{error:#}"),
            "containers of this node may still be running"
        );
    }
}

/// Connect and load every image of the installed specs, ahead of the
/// first cell that needs one. Failures are logged: a node without an
/// engine still serves every other class, and the container class fails
/// at its first `start()` with the same message.
pub async fn prewarm() {
    let engine = match engine().await {
        Ok(engine) => engine,
        Err(error) => {
            tracing::warn!(error = %format!("{error:#}"), "containers are unavailable on this node");
            return;
        }
    };
    if let Err(error) = engine.ensure_fence().await {
        tracing::warn!(
            error = %format!("{error:#}"),
            "the container bridges are not fenced; no container starts on this node"
        );
    }
    let specs = SPECS.read().unwrap().clone();
    for spec in specs {
        if let Err(error) = engine.ensure_image(&spec.image).await {
            tracing::warn!(
                class = %spec.class_name,
                image = %spec.image,
                error = %format!("{error:#}"),
                "container image is unavailable"
            );
        }
    }
}

/// The fence container's shell: apply the nftables rules, then (when
/// `CELLO_APPARMOR=1`) detect host enforcement and report it. The fence
/// sees the daemon host through its binds (`/sys/kernel/security`,
/// `/etc/apparmor.d`) plus the global kernel parameter, so unlike the
/// node it can tell a host that enforces from one that does not — even
/// when the node itself runs in a container without `/etc/apparmor.d`.
/// On enforcement it prints `CELLO_HOST_APPARMOR=1` and loads the
/// `cello-default` profile; otherwise it prints `CELLO_HOST_APPARMOR=0`
/// and skips the load. A stored fence image from before the AppArmor
/// support has no `apparmor_parser`, so the load probes for it and fails
/// with a redeploy directive: an upgraded node against a pre-upgrade
/// deployment refuses container starts (fail-closed) instead of running
/// them under no profile. Both the verdict and any failure text ride the
/// fence container's logs into `ensure_fence`.
const FENCE_SH: &str = "printf '%s' \"$CELLO_NFT\" | nft -f - && if [ \"$CELLO_APPARMOR\" = 1 ]; then if [ \"$(cat /sys/module/apparmor/parameters/enabled 2>/dev/null)\" = \"Y\" ] && [ -d /sys/kernel/security/apparmor ] && [ -d /etc/apparmor.d ]; then echo 'CELLO_HOST_APPARMOR=1'; if ! command -v apparmor_parser >/dev/null 2>&1; then echo 'cello-fence image predates AppArmor support (no apparmor_parser); redeploy to rebuild the fence image' >&2; exit 3; fi; printf '%s' \"$CELLO_PROFILE\" > /tmp/cello-default && apparmor_parser -r /tmp/cello-default; else echo 'CELLO_HOST_APPARMOR=0'; fi; fi";

impl ContainerEngine {
    /// Connect to the engine and reap every container a previous process
    /// of this node left behind. A restarted node cannot know which of its
    /// containers still belong to cells it will own again, and a container
    /// whose object has lost track of it is a leak, so a restart starts
    /// clean. The next `start()` of each object creates a fresh one.
    pub async fn connect(
        docker: Docker,
        node: String,
        bucket: Option<crate::bucket::Bucket>,
        runtime: Option<String>,
        dns: Vec<String>,
        data_dir: PathBuf,
    ) -> anyhow::Result<Self> {
        // Write the resolv.conf once, to bind into every container that runs
        // under a non-default runtime. gVisor cannot reach Docker's embedded
        // resolver, so a bind-mounted file with a public resolver, which the
        // fence permits, is the only resolv.conf the container can use.
        let resolvers: Vec<String> = if dns.is_empty() {
            DEFAULT_CONTAINER_DNS
                .iter()
                .map(|r| r.to_string())
                .collect()
        } else {
            dns.clone()
        };
        let resolv_conf = {
            let path = data_dir.join("container-resolv.conf");
            let body: String = resolvers
                .iter()
                .map(|resolver| format!("nameserver {resolver}\n"))
                .collect();
            let fs = asyncrt::fs();
            match fs
                .create_dir_all(&data_dir)
                .and_then(|()| fs.write(&path, body.as_bytes()))
            {
                Ok(()) => Some(path),
                Err(error) => {
                    tracing::warn!(event = "container_resolv_write_failed", %error);
                    None
                }
            }
        };
        let engine_kind = docker.engine_kind().await;
        if engine_kind == EngineKind::Podman {
            tracing::info!(
                event = "container_engine_podman",
                socket = %docker.socket().display(),
                "Podman serves the container engine: networks skip Docker's ICC option (the fence keeps isolation), DNS and exec kill take the Podman paths",
            );
        }
        let engine = Self {
            engine: engine_kind,
            docker,
            node,
            bucket,
            runtime,
            dns,
            resolv_conf,
            images: Mutex::new(HashMap::new()),
            cells: Mutex::new(HashMap::new()),
            networks: tokio::sync::Mutex::new(None),
            fenced: tokio::sync::Mutex::new(false),
        };
        engine.reap().await?;
        Ok(engine)
    }

    pub fn socket(&self) -> &std::path::Path {
        self.docker.socket()
    }

    async fn reap(&self) -> anyhow::Result<()> {
        let filters = json!({ "label": [format!("cello.node={}", self.node)] }).to_string();
        let reply = self
            .docker
            .expect_control(
                "GET",
                &format!(
                    "/containers/json?all=true&filters={}",
                    percent_encoding::utf8_percent_encode(
                        &filters,
                        percent_encoding::NON_ALPHANUMERIC
                    )
                ),
                None,
                "list containers",
            )
            .await?;
        let list = reply.json()?;
        for entry in list.as_array().into_iter().flatten() {
            if let Some(id) = entry.get("Id").and_then(Value::as_str) {
                let _ = self
                    .docker
                    .call_control(
                        "DELETE",
                        &format!("/containers/{id}?force=true"),
                        None,
                        "remove container",
                    )
                    .await;
            }
        }
        Ok(())
    }

    /// Make the class's image present in the engine, loading it from the
    /// bucket when it is not. Idempotent and serialized per image.
    pub async fn ensure_image(&self, image: &str) -> anyhow::Result<()> {
        let lock = self
            .images
            .lock()
            .unwrap()
            .entry(image.to_string())
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(false)))
            .clone();
        let mut loaded = lock.lock().await;
        if *loaded {
            return Ok(());
        }
        let reply = self
            .docker
            .call_control(
                "GET",
                &format!("/images/{image}/json"),
                None,
                "inspect image",
            )
            .await?;
        if reply.status.is_success() {
            tracing::info!(image, "container image present in the engine");
            *loaded = true;
            return Ok(());
        }
        let bucket = self
            .bucket
            .as_ref()
            .ok_or_else(|| anyhow!("image {image} is not present in the container engine"))?;
        let key = image_key(image);
        let (tar, _) = bucket.get(&key).await?.ok_or_else(|| {
            anyhow!("image {image} is not in the bucket at {key}; run `cello deploy`")
        })?;
        let bytes = tar.len();
        // An image transfer, not a control call: sized by the image,
        // unbounded.
        let reply = self
            .docker
            .post_octets("/images/load?quiet=true", tar, "load image")
            .await?;
        tracing::info!(
            image,
            bytes,
            answer = %String::from_utf8_lossy(&reply.body).trim_end(),
            "container image loaded from the bucket"
        );
        *loaded = true;
        Ok(())
    }

    /// The image's exposed TCP ports, from the daemon's image inspect, for
    /// loopback-only publishing off Linux. Empty (not an error) when the
    /// inspect fails or the image exposes nothing parseable: the create
    /// then publishes nothing, exactly what `PublishAllPorts` published
    /// for such an image, rather than refusing to start the container.
    async fn image_exposed_ports(&self, image: &str) -> Vec<u16> {
        let reply = match self
            .docker
            .call_control(
                "GET",
                &format!("/images/{image}/json"),
                None,
                "inspect image for exposed ports",
            )
            .await
        {
            Ok(reply) if reply.status.is_success() => reply,
            _ => return Vec::new(),
        };
        reply
            .json()
            .ok()
            .as_ref()
            .map(exposed_tcp_ports)
            .unwrap_or_default()
    }

    /// The two bridges every container joins: one with egress, one
    /// without. Docker implements an internal network by omitting the
    /// masquerade rule and the default route; the node still reaches the
    /// bridge address, which is all ingress needs.
    async fn networks(&self) -> anyhow::Result<(String, String)> {
        let mut guard = self.networks.lock().await;
        if let Some(names) = guard.as_ref() {
            return Ok(names.clone());
        }
        for (name, internal) in [("cello", false), ("cello-internal", true)] {
            let bridge = if internal {
                INTERNAL_BRIDGE
            } else {
                OPEN_BRIDGE
            };
            // A bridge keeps the options it was created with, so one from
            // before containers were isolated from each other is replaced.
            // The replacement fails while a container is attached, which a
            // node start after its reap never has; a failure keeps the old
            // bridge and says so rather than refusing every container.
            //
            // Freshness is per engine. Docker's compat inspect reports the
            // options, so a bridge is fresh when the name and ICC options
            // match. Podman's compat inspect hides everything the daemon
            // consumed (`Options` comes back empty even for the bridge
            // name it honored), so Podman freshness reads the libpod
            // inspect instead: a bridge is fresh when its
            // `network_interface` is the name the fence's `iifname` match
            // needs. A libpod endpoint that answers nothing (older than
            // anything probed) degrades to recreate-or-409, never to a
            // refusal.
            let (exists, fresh) = match self.engine {
                EngineKind::Docker => {
                    let current = self
                        .docker
                        .call_control(
                            "GET",
                            &docker_network_inspect_path(name),
                            None,
                            "inspect network",
                        )
                        .await?;
                    let options = || {
                        current
                            .json()
                            .ok()
                            .and_then(|network| network.get("Options").cloned())
                            .unwrap_or(Value::Null)
                    };
                    let named =
                        options().get(BRIDGE_NAME_OPTION).and_then(Value::as_str) == Some(bridge);
                    let isolated =
                        options().get(ICC_OPTION).and_then(Value::as_str) == Some("false");
                    (current.status.is_success(), named && isolated)
                }
                EngineKind::Podman => {
                    let inspected = self
                        .docker
                        .call_control(
                            "GET",
                            &format!("/v4.0.0/libpod/networks/{name}/json"),
                            None,
                            "inspect network",
                        )
                        .await?;
                    let fresh = inspected.status.is_success()
                        && podman_bridge_fresh(&inspected.json().unwrap_or(Value::Null), bridge);
                    (inspected.status.is_success(), fresh)
                }
            };
            if exists && fresh {
                continue;
            }
            if exists {
                let removed = self
                    .docker
                    .call_control(
                        "DELETE",
                        &format!("/networks/{name}"),
                        None,
                        "remove network",
                    )
                    .await?;
                if !removed.status.is_success() {
                    tracing::warn!(
                        network = name,
                        error = %removed.message(),
                        "the container bridge predates container isolation and is in use; \
                         containers on it can reach each other until the node restarts idle"
                    );
                    continue;
                }
            }
            let reply = self
                .docker
                .call_control(
                    "POST",
                    "/networks/create",
                    Some(network_create_body(name, internal, bridge, self.engine)),
                    "create network",
                )
                .await?;
            // 409: it exists, which is the steady state.
            if !reply.status.is_success() && reply.status.as_u16() != 409 {
                return Err(anyhow!(
                    "create network {name} failed with [{}] {}",
                    reply.status.as_u16(),
                    reply.message()
                ));
            }
        }
        let names = ("cello".to_string(), "cello-internal".to_string());
        *guard = Some(names.clone());
        Ok(names)
    }

    /// Install the fence on the node's bridges, once per process. Every
    /// container start waits on this and fails when it fails: a node that
    /// cannot fence its bridges runs no container, because an unfenced
    /// container can reach the node's internal listener and the cloud's
    /// metadata service. The rules live in the kernel and outlive this
    /// process; a restart re-applies them, which is idempotent.
    pub async fn ensure_fence(&self) -> anyhow::Result<()> {
        let mut fenced = self.fenced.lock().await;
        if *fenced {
            return Ok(());
        }
        let image = FENCE_IMAGE.read().unwrap().clone().ok_or_else(|| {
            anyhow!(
                "this deployment has no fence image; deploy it again with this cello, which \
                 saves the cello-fence image beside the container images"
            )
        })?;
        self.ensure_image(&image).await?;
        self.networks().await?;
        let rules = fence_rules_for_install(self.engine)?;
        // On Podman with host AppArmor the fence container also loads the
        // `cello-default` profile the Podman containers run under: it sees
        // host securityfs through a bind and runs unconfined itself (its
        // job is host policy), with the MAC_ADMIN capability the load
        // needs. The profile's `#include` lines resolve against the host's
        // `/etc/apparmor.d`, bind-mounted read-only for the load. The node
        // only hints at enforcement via its kernel parameter (a node
        // container has no `/etc/apparmor.d` to consult); the fence
        // verifies the host itself and reports back, and a failed load
        // fails the fence install, so container starts refuse rather than
        // run unkilled. Docker fences (and kernels without enforcement)
        // skip all of this and keep the old privileges.
        let apparmor = fence_loads_apparmor_profile(self.engine, node_kernel_enforces_apparmor());
        let body = fence_create_body(&image, &self.node, &rules, apparmor);
        // A timed-out create may leave a stopped fence container whose
        // id this call never learned; it carries the cello.node label,
        // so the next restart's reap removes it. Accepted as-is: eager
        // cleanup by label is not worth the extra calls for a stopped,
        // tiny orphan, and `fenced` stays false so the next start
        // retries.
        let created = self
            .docker
            .expect_lifecycle(
                "POST",
                "/containers/create",
                Some(body),
                "create fence container",
            )
            .await?
            .json()?;
        let id = created
            .get("Id")
            .and_then(Value::as_str)
            .ok_or_else(|| anyhow!("create fence container answered without an id"))?
            .to_string();
        let outcome = async {
            self.docker
                .expect_lifecycle(
                    "POST",
                    &format!("/containers/{id}/start"),
                    None,
                    "start fence container",
                )
                .await?;
            // A wait, not a control call: inherently long-polled, unbounded.
            let waited = self
                .docker
                .expect(
                    "POST",
                    &format!("/containers/{id}/wait"),
                    None,
                    "wait fence container",
                )
                .await?
                .json()?;
            let code = waited
                .get("StatusCode")
                .and_then(Value::as_i64)
                .unwrap_or(-1);
            let logs = self.logs(&id).await.unwrap_or_default();
            if code != 0 {
                return Err(anyhow!(
                    "the fence container exited with {code}: {}",
                    logs.trim()
                ));
            }
            // The fence reports what it saw of the daemon host: cache the
            // verdict for workload profile selection (every container start
            // awaits this install). No marker (Docker, or a fence that
            // skips the AppArmor branch) leaves the cache alone.
            if let Some(reported) = fence_host_apparmor(&logs) {
                *HOST_APPARMOR.write().unwrap() = Some(reported);
            }
            Ok(())
        }
        .await;
        let _ = self
            .docker
            .call_lifecycle(
                "DELETE",
                &format!("/containers/{id}?force=true"),
                None,
                "remove fence container",
            )
            .await;
        outcome.context("fence the container bridges")?;
        tracing::info!(
            event = "container_bridges_fenced",
            bridges = format!("{OPEN_BRIDGE},{INTERNAL_BRIDGE}"),
            "containers can reach the Internet and nothing of the node's own"
        );
        *fenced = true;
        Ok(())
    }

    /// Both output streams of a stopped container: the fence error path
    /// reads bytes of nft output, and the success path reads the fence's
    /// `CELLO_HOST_APPARMOR` verdict. `tail` bounds the body structurally
    /// so the control bound stays safe whatever the caller reads.
    async fn logs(&self, id: &str) -> anyhow::Result<String> {
        let reply = self
            .docker
            .expect_control("GET", &container_logs_path(id), None, "container logs")
            .await?;
        let mut text = Vec::new();
        let mut rest: &[u8] = &reply.body;
        while rest.len() >= 8 {
            let (_, length) = frame_header(rest[..8].try_into().unwrap());
            let end = (8 + length).min(rest.len());
            text.extend_from_slice(&rest[8..end]);
            rest = &rest[end..];
        }
        Ok(String::from_utf8_lossy(&text).into_owned())
    }

    /// The cell's container handle, adopting a container a previous
    /// activation on this node left running. Called at cell start for a
    /// class with a spec; the object's `running` reads the answer.
    pub async fn attach(&self, scope: &str, class: &str) -> anyhow::Result<Arc<CellContainer>> {
        let spec = spec(class).ok_or_else(|| anyhow!("class {class} has no container"))?;
        let cell = {
            let mut cells = self.cells.lock().unwrap();
            let cell = cells.entry(scope.to_string()).or_insert_with(|| {
                Arc::new(CellContainer {
                    scope: scope.to_string(),
                    name: container_name(&self.node, scope),
                    spec,
                    state: Mutex::new(CellState::default()),
                    processes: Mutex::new(Vec::new()),
                    exit: watch::channel(None).0,
                    started: watch::channel(0).0,
                })
            });
            // A returning cell cancels the destroy its eviction armed.
            cell.state.lock().unwrap().sweeper = None;
            cell.clone()
        };
        let running = self.inspect_running(&cell).await?;
        // A container this handle did not start, left running by an
        // earlier owner of the name: give it a run so `monitor()` has an
        // exit to wait for. The run opens before the address lands, because
        // opening one clears it.
        let adopted = running.is_some() && !cell.running();
        if adopted {
            let run = cell.begin_run();
            cell.finish_start(run);
            self.watch_exit(&cell, run);
        }
        let mut state = cell.state.lock().unwrap();
        state.running = running.is_some();
        state.address = running.unwrap_or_default();
        drop(state);
        Ok(cell)
    }

    /// The cell's handle, if the cell started on this node.
    pub fn cell(&self, scope: &str) -> Option<Arc<CellContainer>> {
        self.cells.lock().unwrap().get(scope).cloned()
    }

    /// Whether the node published `(ip, port)` to Workers as a container
    /// endpoint: a bridge address on Linux (every port reaches the same
    /// container), or exactly `127.0.0.1` plus a mapped host port where
    /// ports are published. Only running containers count, so a stale
    /// address stops matching when its container stops. The tenant
    /// egress policy exempts these endpoints, because the `getTcpPort()`
    /// path dials them by design.
    pub fn is_worker_container_endpoint(&self, ip: std::net::IpAddr, port: u16) -> bool {
        use std::net::IpAddr;
        for cell in self.cells.lock().unwrap().values() {
            let state = cell.state.lock().unwrap();
            if !state.running {
                continue;
            }
            match &state.address {
                Address::Ip(addr) => {
                    if addr.parse::<IpAddr>().is_ok_and(|known| known == ip) {
                        return true;
                    }
                }
                Address::Published(ports) => {
                    if ip == IpAddr::V4(std::net::Ipv4Addr::LOCALHOST)
                        && ports.values().any(|mapped| *mapped == port)
                    {
                        return true;
                    }
                }
                Address::None => {}
            }
        }
        false
    }

    /// Whether `ip` is one of this node's container bridge addresses,
    /// without regard to port. Only the Linux form qualifies: a bridge
    /// IP names its container on every port, while a published loopback
    /// port cannot be verified without the port.
    pub fn is_worker_container_ip(&self, ip: std::net::IpAddr) -> bool {
        use std::net::IpAddr;
        for cell in self.cells.lock().unwrap().values() {
            let state = cell.state.lock().unwrap();
            if !state.running {
                continue;
            }
            if let Address::Ip(addr) = &state.address {
                if addr.parse::<IpAddr>().is_ok_and(|known| known == ip) {
                    return true;
                }
            }
        }
        false
    }

    /// The memory the node's running containers reserve, summed over their
    /// instance-type caps. A cell whose container is not running reserves
    /// nothing: a stopped container holds no memory, and an idle eviction
    /// stops it before the sample would count it.
    pub fn reserved_memory_bytes(&self) -> u64 {
        self.cells
            .lock()
            .unwrap()
            .values()
            .filter(|cell| cell.running())
            .map(|cell| instance_memory_bytes(cell.spec.instance_type.as_deref()))
            .sum()
    }

    /// This node's running containers per class.
    fn running_instances_by_class(&self) -> std::collections::BTreeMap<String, u64> {
        let mut counts = std::collections::BTreeMap::new();
        for cell in self.cells.lock().unwrap().values() {
            if cell.running() {
                *counts.entry(cell.spec.class_name.clone()).or_insert(0) += 1;
            }
        }
        counts
    }

    /// Refuse a start that would put the class over its fleet-wide
    /// `max_instances`. The fleet count is this node's own running
    /// containers of the class, read live, plus every peer's count from the
    /// shared capacity sample; `begin_run` already marked the starting cell
    /// running, so the live count includes it. A class with no
    /// `max_instances`, or a node with no bucket to read the sample from as
    /// under `cello dev`, has no fleet ceiling. See
    /// [`crate::ownership_store::fleet_class_instances`] for the staleness
    /// the sample admits.
    async fn enforce_instance_ceiling(&self, cell: &CellContainer) -> anyhow::Result<()> {
        let Some(max) = cell.spec.max_instances else {
            return Ok(());
        };
        let class = &cell.spec.class_name;
        let here = self
            .cells
            .lock()
            .unwrap()
            .values()
            .filter(|other| other.running() && other.spec.class_name == *class)
            .count() as u64;
        let elsewhere = match &self.bucket {
            Some(bucket) => {
                crate::ownership_store::fleet_class_instances(bucket, class, &self.node).await
            }
            None => 0,
        };
        anyhow::ensure!(
            here + elsewhere <= max,
            "container class {class} is at its max_instances limit of {max}: \
             {here} on this node and {elsewhere} on other nodes",
        );
        Ok(())
    }

    async fn inspect_running(&self, cell: &CellContainer) -> anyhow::Result<Option<Address>> {
        let reply = self
            .docker
            .call_control(
                "GET",
                &format!("/containers/{}/json", cell.name),
                None,
                "inspect container",
            )
            .await?;
        if reply.status.as_u16() == 404 {
            return Ok(None);
        }
        if !reply.status.is_success() {
            return Err(anyhow!(
                "inspect container failed with [{}] {}",
                reply.status.as_u16(),
                reply.message()
            ));
        }
        let info = reply.json()?;
        let running = info
            .pointer("/State/Running")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        Ok(running.then(|| address_of(&info)))
    }

    /// Start the cell's container. The object's `start()` returns before
    /// this completes, as on Cloudflare; a failure surfaces through
    /// `monitor()`.
    /// Start the cell's container for the run `begin_run` opened. The
    /// object's `start()` returns before this completes, as on Cloudflare;
    /// a failure surfaces through `monitor()`.
    pub async fn start(
        &self,
        cell: &Arc<CellContainer>,
        run: u64,
        params: StartParams,
    ) -> anyhow::Result<()> {
        let started = self.create_and_start(cell, params).await;
        let address = match started {
            Ok(address) => address,
            Err(error) => {
                // `start()` is fire-and-forget for the object, and its
                // `monitor()` sees this error only if it was already
                // waiting; say it here too, or a start that fails fast
                // leaves no trace anywhere.
                tracing::warn!(
                    event = "container_start_failed",
                    cell = %cell.scope,
                    error = %format!("{error:#}"),
                    "the container did not start"
                );
                let mut state = cell.state.lock().unwrap();
                state.running = false;
                drop(state);
                cell.exit
                    .send_replace(Some((run, Err(format!("{error:#}")))));
                cell.finish_start(run);
                return Err(error);
            }
        };
        {
            let mut state = cell.state.lock().unwrap();
            state.running = true;
            state.address = address;
        }
        self.watch_exit(cell, run);
        cell.finish_start(run);
        Ok(())
    }

    /// Wait for the container's root process to end and publish the exit
    /// for `run`; a later run's start has already replaced the state.
    fn watch_exit(&self, cell: &Arc<CellContainer>, run: u64) {
        let docker = self.docker.clone();
        let cell_ = cell.clone();
        asyncrt::spawn(async move {
            // A wait, not a control call: the container runs indefinitely.
            let result = docker
                .call("POST", &format!("/containers/{}/wait", cell_.name), None)
                .await
                .and_then(|reply| {
                    if !reply.status.is_success() {
                        return Err(anyhow!(
                            "wait failed with [{}] {}",
                            reply.status.as_u16(),
                            reply.message()
                        ));
                    }
                    reply
                        .json()?
                        .get("StatusCode")
                        .and_then(Value::as_i64)
                        .ok_or_else(|| anyhow!("wait answered without a status code"))
                })
                .map_err(|error| format!("{error:#}"));
            let mut state = cell_.state.lock().unwrap();
            if state.run == run {
                state.running = false;
                state.address = Address::None;
            }
            drop(state);
            cell_.exit.send_replace(Some((run, result)));
        })
        .detach();
    }

    async fn create_and_start(
        &self,
        cell: &CellContainer,
        params: StartParams,
    ) -> anyhow::Result<Address> {
        self.ensure_fence().await?;
        self.enforce_instance_ceiling(cell).await?;
        self.ensure_image(&cell.spec.image).await?;
        let (open, internal) = self.networks().await?;
        // A previous run's container may still be named: the wait task
        // observed its exit but nothing removed it, or a restart adopted a
        // stopped one. The name is the cell's, so it is ours to remove.
        let _ = self
            .docker
            .call_lifecycle(
                "DELETE",
                &format!("/containers/{}?force=true", cell.name),
                None,
                "remove container",
            )
            .await;
        let mut env: Vec<String> = DEFAULT_ENV.iter().map(|entry| entry.to_string()).collect();
        env.push(format!("CLOUDFLARE_DURABLE_OBJECT_ID={}", cell.scope));
        // A container's own env must not carry an exec's kill marker, or a
        // kill scan would signal the container's main process.
        env.extend(
            params
                .env
                .iter()
                .filter(|(name, _)| name != EXEC_ID_ENV)
                .map(|(name, value)| format!("{name}={value}")),
        );
        let mut labels = serde_json::Map::new();
        labels.insert("cello.node".into(), json!(self.node));
        labels.insert("cello.cell".into(), json!(cell.scope));
        labels.insert("cello.class".into(), json!(cell.spec.class_name));
        for (name, value) in &params.labels {
            labels.insert(format!("cello.user.{name}"), json!(value));
        }
        // Off Linux the node reaches a container only through published
        // ports, and Docker publishes nothing on an internal network, so
        // `enableInternet: false` would make the container unreachable.
        // Development there keeps egress; the compat page says so.
        let offline = !params.enable_internet && cfg!(target_os = "linux");
        if !params.enable_internet && !offline {
            tracing::warn!(
                cell = %cell.scope,
                "enableInternet: false is not enforced on this platform; the container keeps egress"
            );
        }
        // A container is a tenant's process tree, not the operator's: no
        // capability, no privilege gain through setuid binaries, the
        // daemon's seccomp profile, and a process ceiling. What a class
        // legitimately needs beyond this is a config question for later,
        // not a default. The kernel boundary itself is the runtime's.
        // Off Linux the node reaches a container only through published
        // ports. `PublishAllPorts` binds them on every interface (Docker's
        // `0.0.0.0` default), exposing tenant containers to the LAN without
        // authentication, so publish the image's exposed TCP ports
        // explicitly on loopback instead. Linux keeps its bridge address
        // and publishes nothing.
        let exposed_ports: Vec<u16> = if cfg!(target_os = "linux") {
            Vec::new()
        } else {
            self.image_exposed_ports(&cell.spec.image).await
        };
        let mut host_config = json!({
            "NetworkMode": if offline { &internal } else { &open },
            "PublishAllPorts": false,
            "CapDrop": ["ALL"],
            "SecurityOpt": ["no-new-privileges"],
            "PidsLimit": PIDS_LIMIT,
            // An init as PID 1 reaps orphaned children. Without it a process
            // whose parent exits becomes a zombie the container holds until
            // it stops, and enough of them exhaust the PID ceiling; a fleet
            // fork bomb left exactly these behind.
            "Init": true,
        });
        if !cfg!(target_os = "linux") {
            host_config["PortBindings"] = Value::Object(loopback_port_bindings(&exposed_ports));
        }
        // On Podman where the fence reported host AppArmor (loaded at fence
        // install), run under the `cello-default` profile instead of the
        // stock `containers-default`, whose stacking breaks the same-profile
        // signal and ptrace rules the exec kill needs. Docker keeps its
        // default; without the fence's verdict there is no opt at all.
        if let Some(opt) = apparmor_security_opt(self.engine, host_apparmor_reported()) {
            host_config["SecurityOpt"]
                .as_array_mut()
                .expect("SecurityOpt stays an array")
                .push(json!(opt));
        }
        // A class can name its own runtime, else the node default. A class
        // that needs isolation names `runsc`, and the node's daemon must
        // have it or the start fails, so the class runs only where its
        // isolation is real.
        let runtime = cell
            .spec
            .runtime
            .as_deref()
            .or(self.runtime.as_deref())
            .filter(|runtime| !runtime.is_empty());
        if let Some(runtime) = runtime {
            host_config["Runtime"] = json!(runtime);
        }
        // A container under a non-default runtime gets an explicit resolver
        // through a bind-mounted resolv.conf: gVisor cannot reach Docker's
        // embedded resolver at `127.0.0.11`, and on a user bridge Docker
        // keeps that address in resolv.conf whatever `--dns` says, so the
        // file itself must name a reachable resolver. An operator who set
        // `CELLO_CONTAINER_DNS` gets it for every container.
        let wants_resolver = runtime.is_some() || !self.dns.is_empty();
        if wants_resolver {
            if let Some(resolv) = &self.resolv_conf {
                let bind = format!("{}:/etc/resolv.conf:ro", resolv.display());
                host_config["Binds"] = json!([bind]);
            }
        }
        // Every container has a limit: a class without an instance type
        // gets Cloudflare's default type rather than the node.
        let instance_type = cell
            .spec
            .instance_type
            .as_deref()
            .unwrap_or(DEFAULT_INSTANCE_TYPE);
        let (vcpu, memory) =
            instance_resources(instance_type).expect("the deploy refused this instance type");
        host_config["NanoCpus"] = json!((vcpu * 1e9) as u64);
        host_config["Memory"] = json!(memory);
        host_config["MemorySwap"] = json!(memory);
        let mut body = json!({
            "Image": cell.spec.image,
            "Env": env,
            "Labels": labels,
            "HostConfig": host_config,
        });
        if let Some(entrypoint) = params.entrypoint {
            body["Cmd"] = json!(entrypoint);
        }
        // Everything from the first create on may leave a container
        // behind: a timed-out start or post-start inspect still lands
        // late on the daemon, RUNNING, with no watcher armed and state
        // saying stopped. Any error at or after the create therefore
        // force-removes the name before returning, best-effort and
        // idempotent (a 404 is fine); only a double failure leaves an
        // orphan, for the next start, eviction, or restart to reap.
        // The pre-create path above (fence, ceiling, image, networks)
        // created nothing and stays outside.
        let started = async {
            // The daemon can answer 409 for a name whose previous container is
            // still being removed, so a fresh start after `destroy()` retries
            // briefly, as workerd's engine does.
            let mut reply = self
                .docker
                .call_lifecycle(
                    "POST",
                    &format!("/containers/create?name={}", cell.name),
                    Some(body.clone()),
                    "create container",
                )
                .await?;
            let loop_started = asyncrt::mono_us();
            for _ in 0..20 {
                if reply.status.as_u16() != 409 {
                    break;
                }
                // Aggregate cap: each iteration makes two lifecycle
                // calls, and a start runs inside the IoContext
                // lifetime, so the loop must not spin for minutes.
                if aggregate_budget_spent(loop_started, asyncrt::mono_us()) {
                    break;
                }
                asyncrt::sleep(Duration::from_millis(100)).await;
                let _ = self
                    .docker
                    .call_lifecycle(
                        "DELETE",
                        &format!("/containers/{}?force=true", cell.name),
                        None,
                        "remove container",
                    )
                    .await;
                reply = self
                    .docker
                    .call_lifecycle(
                        "POST",
                        &format!("/containers/create?name={}", cell.name),
                        Some(body.clone()),
                        "create container",
                    )
                    .await?;
            }
            if reply.status.as_u16() == 404 {
                return Err(anyhow!("No such image available named {}", cell.spec.image));
            }
            if !reply.status.is_success() {
                return Err(anyhow!(
                    "Create container failed with [{}] {}",
                    reply.status.as_u16(),
                    reply.message()
                ));
            }
            self.docker
                .expect_lifecycle(
                    "POST",
                    &format!("/containers/{}/start", cell.name),
                    None,
                    "start container",
                )
                .await?;
            let info = self
                .docker
                .expect_control(
                    "GET",
                    &format!("/containers/{}/json", cell.name),
                    None,
                    "inspect container",
                )
                .await?
                .json()?;
            Ok::<_, anyhow::Error>(address_of(&info))
        }
        .await;
        if started.is_err() {
            // Best-effort: the start error is what the caller sees.
            if let Err(cleanup) = self
                .docker
                .call_lifecycle(
                    "DELETE",
                    &format!("/containers/{}?force=true", cell.name),
                    None,
                    "remove container",
                )
                .await
            {
                tracing::warn!(
                    event = "container_orphan_cleanup_failed",
                    cell = %cell.scope,
                    error = %format!("{cleanup:#}"),
                    "a failed start could not remove its container; the next start, eviction, or restart reaps it"
                );
            }
        }
        started
    }

    /// Wait for the current run to end. `Ok(code)` is the root process's
    /// exit code; a destroyed container reports 137.
    pub async fn monitor(&self, cell: &Arc<CellContainer>, run: u64) -> Result<i64, String> {
        let mut receiver = cell.exit.subscribe();
        loop {
            if let Some((ended, result)) = receiver.borrow_and_update().clone() {
                if ended >= run {
                    return result;
                }
            }
            if receiver.changed().await.is_err() {
                return Err("the container engine went away".to_string());
            }
        }
    }

    pub async fn destroy(&self, cell: &Arc<CellContainer>) -> anyhow::Result<()> {
        // Kill first so the wait task reports 137 before the removal makes
        // the name disappear under it.
        let _ = self
            .docker
            .call_control(
                "POST",
                &format!("/containers/{}/kill?signal=SIGKILL", cell.name),
                None,
                "kill container",
            )
            .await;
        let _ = self
            .docker
            .call_control(
                "DELETE",
                &format!("/containers/{}?force=true", cell.name),
                None,
                "remove container",
            )
            .await;
        let mut state = cell.state.lock().unwrap();
        state.running = false;
        state.address = Address::None;
        Ok(())
    }

    pub async fn signal(&self, cell: &Arc<CellContainer>, signal: u32) -> anyhow::Result<()> {
        self.docker
            .expect_control(
                "POST",
                &format!("/containers/{}/kill?signal={signal}", cell.name),
                None,
                "signal container",
            )
            .await?;
        Ok(())
    }

    /// The cell left this node's runtime. An idle eviction keeps the
    /// container for its inactivity window; anything else destroys it, and
    /// the stop waits for that: a drain ends the process right after its
    /// last stop, and a destroy left to a detached task did not always get
    /// its two daemon calls in before the exit.
    pub async fn release(self: &Arc<Self>, scope: &str, release: Release) {
        let Some(cell) = self.cell(scope) else {
            return;
        };
        match release {
            Release::Keep => {
                let window = cell
                    .state
                    .lock()
                    .unwrap()
                    .inactivity
                    .unwrap_or(DEFAULT_INACTIVITY);
                let engine = self.clone();
                let cell_ = cell.clone();
                let sweeper = asyncrt::spawn(async move {
                    asyncrt::sleep(window).await;
                    engine.forget(&cell_).await;
                });
                cell.state.lock().unwrap().sweeper = Some(sweeper);
            }
            Release::Destroy => self.forget(&cell).await,
        }
    }

    async fn forget(&self, cell: &Arc<CellContainer>) {
        let _ = self.destroy(cell).await;
        for id in cell.processes.lock().unwrap().drain(..) {
            drop_process(id);
        }
        let mut cells = self.cells.lock().unwrap();
        if cells
            .get(&cell.scope)
            .is_some_and(|current| Arc::ptr_eq(current, cell))
        {
            cells.remove(&cell.scope);
        }
    }

    pub async fn exec(
        &self,
        cell: &Arc<CellContainer>,
        mut params: ExecParams,
    ) -> anyhow::Result<Arc<ExecProcess>> {
        // An exec right after `start()` runs in the container that start
        // creates, as on Cloudflare: wait for it instead of answering the
        // engine's "no such container".
        let run = cell.current_run();
        let _ = cell.started.subscribe().wait_for(|done| *done >= run).await;
        if !cell.running() {
            return Err(anyhow!("exec() requires a running container."));
        }
        // Fail before the daemon creates anything: a size rides only with a
        // PTY, as a positive pair. The op already enforces this for JS
        // callers; the engine refuses it here so a direct caller cannot
        // orphan a started exec on a resize the daemon would refuse.
        match (params.pty, params.cols, params.rows) {
            (false, None, None) | (true, None, None) => {}
            (true, Some(cols), Some(rows)) if cols != 0 && rows != 0 => {}
            (false, _, _) => return Err(anyhow!("exec(): pty size without pty")),
            _ => return Err(anyhow!("exec(): pty size must be positive cols and rows")),
        }
        // The id doubles as the process's in-container marker (see
        // `kill_via_exec`), so it is minted before the daemon creates
        // anything. A forged marker in the caller's env would let one
        // exec's kill signal another, so it goes first.
        let id = next_exec_id();
        params.env.retain(|(name, _)| name != EXEC_ID_ENV);
        params.env.push((EXEC_ID_ENV.to_string(), format!("{id};")));
        let created = self
            .docker
            .expect_control(
                "POST",
                &format!("/containers/{}/exec", cell.name),
                Some(exec_create_body(&params)),
                "create exec",
            )
            .await?
            .json()?;
        let exec_id = created
            .get("Id")
            .and_then(Value::as_str)
            .ok_or_else(|| anyhow!("exec create answered without an id"))?
            .to_string();
        // The stream attach, not a control call: the connection outlives
        // the call by design and stays unbounded.
        let stream = self
            .docker
            .hijack(
                &format!("/exec/{exec_id}/start"),
                json!({ "Detach": false, "Tty": params.pty }),
            )
            .await?;
        // Docker reports `Running: false` with no pid before it has spawned
        // the process, and a finished exec keeps its pid, so a pid of zero
        // is the one answer that means "not yet": retry it briefly, as
        // workerd does. Breaking on `Running: false` here lost the pid of a
        // short command whenever the inspect landed in that window.
        let polled = async {
            let mut pid = 0;
            let loop_started = asyncrt::mono_us();
            for _ in 0..20 {
                // Aggregate cap, as in the create 409 loop.
                if aggregate_budget_spent(loop_started, asyncrt::mono_us()) {
                    break;
                }
                let info = self
                    .docker
                    .expect_control(
                        "GET",
                        &format!("/exec/{exec_id}/json"),
                        None,
                        "inspect exec",
                    )
                    .await?
                    .json()?;
                pid = info.get("Pid").and_then(Value::as_i64).unwrap_or(0);
                if pid != 0 {
                    break;
                }
                asyncrt::sleep(Duration::from_millis(50)).await;
            }
            Ok::<_, anyhow::Error>(pid)
        }
        .await;
        let pid = match polled {
            Ok(pid) => pid,
            Err(error) => {
                // The daemon-side process is already running, and no
                // handle is ever registered on this path; kill it so a
                // failed inspect doesn't orphan a process, mirroring the
                // resize cleanup below. Best-effort: the inspect error
                // is what the caller sees.
                let _ =
                    kill_via_exec(&self.docker, &cell.name, id, 9, params.user.as_deref()).await;
                return Err(error);
            }
        };
        if params.pty {
            if let (Some(cols), Some(rows)) = (params.cols, params.rows) {
                if let Err(resize_err) = self
                    .docker
                    .expect_control(
                        "POST",
                        &exec_resize_path(&exec_id, cols, rows),
                        None,
                        "resize exec",
                    )
                    .await
                {
                    // The daemon-side process is already running; kill it so
                    // a failed resize doesn't orphan a process with no handle.
                    // Best-effort: the resize error is what the caller sees.
                    let _ = kill_via_exec(&self.docker, &cell.name, id, 9, params.user.as_deref())
                        .await;
                    return Err(resize_err);
                }
            }
        }
        let (read, write) = tokio::io::split(stream);
        let (stdout_tx, stdout_rx) = mpsc::channel(16);
        let (stderr_tx, stderr_rx) = mpsc::channel(16);
        let combined = params.combined;
        let is_pty = params.pty;
        let ended = watch::channel(false).0;
        let ended_ = ended.clone();
        if is_pty {
            // A TTY stream is raw bytes, not multiplexed frames, with
            // stderr merged into stdout by the daemon; there is no
            // separate stderr, so its sender is dropped at once.
            drop(stderr_tx);
            asyncrt::spawn(async move {
                pump_raw(read, stdout_tx).await;
                ended_.send_replace(true);
            })
            .detach();
        } else {
            asyncrt::spawn(async move {
                demux(read, stdout_tx, stderr_tx, combined).await;
                ended_.send_replace(true);
            })
            .detach();
        }
        let process = Arc::new(ExecProcess {
            id,
            exec_id,
            container: cell.name.clone(),
            scope: cell.scope.clone(),
            pid,
            user: params.user.clone(),
            is_pty,
            docker: self.docker.clone(),
            stdin: tokio::sync::Mutex::new(Some(write)),
            stdout: tokio::sync::Mutex::new(ExecPipe::new(stdout_rx)),
            stderr: tokio::sync::Mutex::new(ExecPipe::new(stderr_rx)),
            ended,
            exit_code: tokio::sync::Mutex::new(None),
        });
        processes()
            .lock()
            .unwrap()
            .insert(process.id, process.clone());
        cell.processes.lock().unwrap().push(process.id);
        Ok(process)
    }
}

pub struct ExecParams {
    pub cmd: Vec<String>,
    pub env: Vec<(String, String)>,
    pub cwd: Option<String>,
    pub user: Option<String>,
    /// stderr folded into stdout.
    pub combined: bool,
    /// Allocate a pseudo-TTY (`Tty`), with an initial size when set.
    pub pty: bool,
    pub cols: Option<u16>,
    pub rows: Option<u16>,
}

/// The `POST /containers/{id}/exec` body for one exec, pure so tests pin the
/// `Tty` shape without an engine.
fn exec_create_body(params: &ExecParams) -> Value {
    let mut body = json!({
        "AttachStdin": true,
        "AttachStdout": true,
        "AttachStderr": true,
        "Tty": params.pty,
        "Cmd": params.cmd,
    });
    if !params.env.is_empty() {
        body["Env"] = json!(params
            .env
            .iter()
            .map(|(name, value)| format!("{name}={value}"))
            .collect::<Vec<_>>());
    }
    if let Some(cwd) = &params.cwd {
        body["WorkingDir"] = json!(cwd);
    }
    if let Some(user) = &params.user {
        body["User"] = json!(user);
    }
    body
}

/// The `POST /exec/{id}/resize` path: `h` is rows, `w` is cols.
fn exec_resize_path(exec_id: &str, cols: u16, rows: u16) -> String {
    format!("/exec/{exec_id}/resize?h={rows}&w={cols}")
}

/// The env var that marks one exec's process for its kill: `exec()`
/// sets it to `<id>;`, and the kill scan matches that whole NUL-delimited
/// entry. The trailing `;` keeps id 12 from matching id 123, and whole-
/// entry matching keeps a tenant `MY_CELLO_EXEC_ID=<id>;` (or marker text
/// embedded in another entry) from redirecting the kill.
const EXEC_ID_ENV: &str = "CELLO_EXEC_ID";

/// Match one NUL-delimited environ entry exactly: `tr` splits entries
/// to lines so `grep -x` anchors at entry boundaries. A substring match
/// would let a prefixed name select an unrelated process. `path` is the
/// environ file (a shell word, quoted by the caller); the redirect sits
/// on `tr`, ahead of the pipe, so no leading-redirect subtlety.
///
/// Test-only: the runtime builds the scan from [`KILL_SCAN_TEMPLATE`],
/// which carries this fragment inline. Tests keep the two in sync and run
/// the real fragment through `sh` below.
#[cfg(test)]
fn kill_scan_entry_match(path: &str, id: u64) -> String {
    format!("tr '\\0' '\\n' <{path} 2>/dev/null|grep -qx \"{EXEC_ID_ENV}={id};\"")
}

/// The kill-scan template with its two numeric slots: `{id}` is the exec
/// marker [`kill_scan_script`] substitutes, `{signal}` the signal number.
/// The manifest (`engine_manifest`) hashes this template and publishes the
/// slot patterns, so Noite can pin the scan without byte-copying it; the
/// runtime [`kill_scan_script`] substitutes the same slots, so the two can
/// never drift. Both interpolations stay numeric, so the command cannot
/// inject. A zero match exits nonzero.
const KILL_SCAN_TEMPLATE: &str = "m=0;for d in /proc/[0-9]*;do if tr '\\0' '\\n' <\"$d/environ\" 2>/dev/null|grep -qx \"CELLO_EXEC_ID={id};\" 2>/dev/null;then kill -{signal} \"${d#/proc/}\" 2>/dev/null;m=$((m+1));fi;done;exit $((m == 0))";

/// The shell scan that signals one exec's process tree: every `/proc`
/// entry whose environment carries the exec's marker as a whole
/// NUL-delimited entry gets the signal, so children die with the leader.
/// `kill` is the shell builtin, so the image needs no `kill` binary; it
/// does need `sh`, `tr`, `grep`, and `/proc` — plus, on Podman, the
/// `cello-default` AppArmor profile (see `CELLO_APPARMOR_PROFILE`), since
/// the stock `containers-default` profile denies both the environ reads
/// and the signals. A zero match exits nonzero.
fn kill_scan_script(id: u64, signal: u32) -> String {
    KILL_SCAN_TEMPLATE
        .replace("{id}", &id.to_string())
        .replace("{signal}", &signal.to_string())
}

/// The `POST /containers/{id}/exec` body that runs the kill scan, pure
/// so tests pin the shape without an engine. Runs as the exec's user,
/// so it can read the target's environment.
fn kill_exec_body(id: u64, signal: u32, user: Option<&str>) -> Value {
    let mut body = json!({
        "AttachStdin": false, "AttachStdout": false, "AttachStderr": false,
        "Cmd": ["sh", "-c", kill_scan_script(id, signal)],
    });
    if let Some(user) = user {
        body["User"] = json!(user);
    }
    body
}

/// Deliver a signal by a second exec that scans for the process's
/// marker: the Engine API has no exec kill, and the pid the daemon
/// reports is a host pid, meaningless inside the container's pid
/// namespace. Used by `ExecProcess::kill` and, best-effort with
/// SIGKILL, to clean up a daemon-side process whose post-start resize
/// failed before its handle was registered.
///
/// A scan that matches nothing signals nothing, so the kill exec exits
/// nonzero and the kill is an error here instead of a silent no-op (and a
/// hang waiting for a tree that never dies): a dead exec's marker died
/// with it, so unlike a pid the marker cannot be reused onto an innocent
/// process. An exec that forked children signals them too, since they
/// inherit the marker. An image without `sh`, `grep`, or `/proc` — or, on
/// Podman, without the `cello-default` profile — degrades to an error, as
/// before, but never misdelivers.
async fn kill_via_exec(
    docker: &Docker,
    container: &str,
    id: u64,
    signal: u32,
    user: Option<&str>,
) -> anyhow::Result<()> {
    let created = docker
        .expect_control(
            "POST",
            &format!("/containers/{container}/exec"),
            Some(kill_exec_body(id, signal, user)),
            "create exec",
        )
        .await?
        .json()?;
    let exec = created
        .get("Id")
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow!("exec create answered without an id"))?;
    docker
        .expect_control(
            "POST",
            &format!("/exec/{exec}/start"),
            Some(json!({ "Detach": true })),
            "start exec",
        )
        .await?;
    // The script is fast (reads and signals), but a wedged daemon must
    // not wedge the caller: each inspect already has its own 10 s bound,
    // yet 100 slow-but-answering inspects would pin this poll for
    // ~15 minutes, far past the edge's ~30 s budget. Cap the whole poll
    // at the shared lifecycle total, as the 409 loops do; the script
    // exits nonzero when it signaled nothing.
    let loop_started = asyncrt::mono_us();
    let mut code = None;
    for _ in 0..100 {
        // Aggregate cap: slow-but-answering inspects must not pin the
        // caller past the shared total. Falling out without a code
        // keeps the existing error below.
        if aggregate_budget_spent(loop_started, asyncrt::mono_us()) {
            break;
        }
        let info = docker
            .expect_control(
                "GET",
                &format!("/exec/{exec}/json"),
                None,
                "inspect kill exec",
            )
            .await?
            .json()?;
        if !info
            .get("Running")
            .and_then(Value::as_bool)
            .unwrap_or(false)
        {
            code = info.get("ExitCode").and_then(Value::as_i64);
            break;
        }
        asyncrt::sleep(Duration::from_millis(50)).await;
    }
    match code {
        Some(0) => Ok(()),
        Some(code) => {
            anyhow::bail!("exec kill matched no live process (signal {signal}, kill exit {code})")
        }
        None => anyhow::bail!("the kill exec did not report an exit code"),
    }
}

type WriteHalf = tokio::io::WriteHalf<Box<dyn Stream>>;

/// One exec output pipe (stdout or stderr): the pump's receiver plus the
/// exactly-once state that lets a read survive its subscribing event.
/// A read is one lease (one pull); each event that finds it still
/// pending files a new subscription chained after the previous one.
struct ExecPipe {
    rx: mpsc::Receiver<Bytes>,
    /// The last consumed chunk, keyed by the subscription that consumed
    /// it. A re-subscription chained after a dropped op takes these
    /// bytes instead of reading ahead: the drop may have discarded a
    /// completed result, and reading on would lose the chunk.
    stash: Option<(u64, Bytes)>,
    /// The latest read lease and the subscription that last acted for
    /// it. A late pile-up — a re-subscription from an event that began
    /// while an earlier one was still alive — aborts instead of
    /// consuming the next chunk into a promise nobody awaits.
    slot: Option<(u64, u64)>,
}

impl ExecPipe {
    fn new(rx: mpsc::Receiver<Bytes>) -> Self {
        Self {
            rx,
            stash: None,
            slot: None,
        }
    }
}

/// What one retained read subscription found.
pub enum ExecRead {
    Bytes(Bytes),
    /// Another subscription already acted for this lease: the caller
    /// owns no bytes and must not settle the read.
    Superseded,
}

/// The harness matches this message to swallow a superseded
/// subscription; keep it identical to `__EXEC_READ_SUPERSEDED`.
pub const EXEC_READ_SUPERSEDED: &str = "exec read superseded by a newer subscription";

pub struct ExecProcess {
    pub id: u64,
    exec_id: String,
    container: String,
    /// The cell scope that opened this exec. Ids are process-global
    /// sequential numbers, so the ops refuse an id another cell opened
    /// rather than trust the caller's handle.
    scope: String,
    pub pid: i64,
    user: Option<String>,
    pub is_pty: bool,
    docker: Docker,
    stdin: tokio::sync::Mutex<Option<WriteHalf>>,
    stdout: tokio::sync::Mutex<ExecPipe>,
    stderr: tokio::sync::Mutex<ExecPipe>,
    /// True once the hijacked stream reached EOF, which the daemon sends
    /// when the process exits.
    ended: watch::Sender<bool>,
    exit_code: tokio::sync::Mutex<Option<i64>>,
}

fn processes() -> &'static Mutex<HashMap<u64, Arc<ExecProcess>>> {
    static PROCESSES: OnceLock<Mutex<HashMap<u64, Arc<ExecProcess>>>> = OnceLock::new();
    PROCESSES.get_or_init(Default::default)
}

fn next_exec_id() -> u64 {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    NEXT.fetch_add(1, Ordering::Relaxed)
}

/// Fresh retained-read sequence numbers, starting at 1 (`0` is "no
/// previous subscription"). One counter serves leases and
/// subscriptions alike; uniqueness is all the pipe slot and stash
/// compare.
pub fn next_exec_read_seq() -> u64 {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    NEXT.fetch_add(1, Ordering::Relaxed)
}

pub fn process(id: u64) -> Option<Arc<ExecProcess>> {
    processes().lock().unwrap().get(&id).cloned()
}

pub fn drop_process(id: u64) {
    processes().lock().unwrap().remove(&id);
}

/// Senders feeding test-only in-memory exec processes, by (process id, pipe).
/// The ops guard every entry point with the test-wait flag; without it
/// this map stays empty and no fake process exists.
type TestProcSenders = Mutex<HashMap<(u64, u8), mpsc::Sender<Bytes>>>;

fn test_proc_senders() -> &'static TestProcSenders {
    static SENDERS: OnceLock<TestProcSenders> = OnceLock::new();
    SENDERS.get_or_init(Default::default)
}

/// Spawn a test-only in-memory exec process: a real table entry whose pipes a test
/// feeds with [`test_proc_emit`] instead of a daemon pump, so the
/// cross-event read path runs where no container engine exists. Only the
/// read path is usable: `wait`/`kill`/`resize` would dial the dummy
/// socket and fail, and the harness never calls them on a fake. `scope`
/// is the spawning cell, like the real exec path records: the read and
/// drop ops refuse an id another cell opened.
pub fn test_proc_spawn(scope: &str) -> u64 {
    let id = next_exec_id();
    let (stdout_tx, stdout_rx) = mpsc::channel(16);
    let (stderr_tx, stderr_rx) = mpsc::channel(16);
    let process = Arc::new(ExecProcess {
        id,
        exec_id: format!("test-exec-{id}"),
        container: "test-container".to_string(),
        scope: scope.to_string(),
        pid: 0,
        user: None,
        is_pty: false,
        docker: Docker::new("/nonexistent-cello-test.sock"),
        stdin: tokio::sync::Mutex::new(None),
        stdout: tokio::sync::Mutex::new(ExecPipe::new(stdout_rx)),
        stderr: tokio::sync::Mutex::new(ExecPipe::new(stderr_rx)),
        ended: watch::channel(false).0,
        exit_code: tokio::sync::Mutex::new(None),
    });
    processes().lock().unwrap().insert(id, process);
    let mut senders = test_proc_senders().lock().unwrap();
    senders.insert((id, 1), stdout_tx);
    senders.insert((id, 2), stderr_tx);
    id
}

/// Push one chunk into a test-only exec pipe. Fails when the pipe is
/// full, so an over-eager test fails loudly instead of wedging the
/// emitting event.
pub fn test_proc_emit(id: u64, which: u8, bytes: Bytes) -> Result<(), String> {
    let senders = test_proc_senders().lock().unwrap();
    let sender = senders
        .get(&(id, which))
        .ok_or_else(|| "no such test proc pipe".to_string())?;
    sender
        .try_send(bytes)
        .map_err(|_| "test proc pipe is full".to_string())
}

/// End one test-only exec pipe: later reads see end of stream.
pub fn test_proc_eof(id: u64, which: u8) {
    test_proc_senders().lock().unwrap().remove(&(id, which));
}

impl ExecProcess {
    /// The cell scope that opened this exec, for the op layer's
    /// ownership check.
    pub(crate) fn owner_scope(&self) -> &str {
        &self.scope
    }

    /// One chunk of stdout (`1`) or stderr (`2`); empty at end of stream.
    ///
    /// `lease` names the read (one pull) and `prev_sub`/`my_sub` chain
    /// this subscription after the previous one, so a read dropped
    /// with its subscribing event resumes in a later one without
    /// losing, duplicating, or reordering bytes. Everything below runs
    /// under the pipe lock, so the stash and slot the next subscriber
    /// sees are exactly what this one left: a completed result the
    /// event discarded is taken from the stash, and a subscription
    /// that arrives after another already acted for the lease comes
    /// back [`ExecRead::Superseded`] instead of consuming the next
    /// chunk into a promise nobody awaits.
    pub async fn read_retained(
        &self,
        which: u8,
        lease: u64,
        prev_sub: u64,
        my_sub: u64,
    ) -> ExecRead {
        let mut pipe = match which {
            1 => self.stdout.lock().await,
            _ => self.stderr.lock().await,
        };
        if pipe
            .slot
            .is_some_and(|(slot_lease, taker)| slot_lease == lease && taker != prev_sub)
        {
            return ExecRead::Superseded;
        }
        if let Some((_, bytes)) = pipe.stash.take_if(|(sub, _)| *sub == prev_sub) {
            pipe.stash = Some((my_sub, bytes.clone()));
            pipe.slot = Some((lease, my_sub));
            return ExecRead::Bytes(bytes);
        }
        let bytes = pipe.rx.recv().await.unwrap_or_default();
        pipe.stash = Some((my_sub, bytes.clone()));
        pipe.slot = Some((lease, my_sub));
        ExecRead::Bytes(bytes)
    }

    pub async fn write(&self, bytes: &[u8]) -> Result<(), String> {
        let mut guard = self.stdin.lock().await;
        let stdin = guard.as_mut().ok_or("stdin is closed")?;
        stdin
            .write_all(bytes)
            .await
            .map_err(|error| format!("stdin write failed: {error}"))?;
        stdin
            .flush()
            .await
            .map_err(|error| format!("stdin flush failed: {error}"))
    }

    /// End stdin. Half-closing the hijacked connection is how the daemon
    /// learns the process's stdin reached EOF.
    pub async fn close_stdin(&self) {
        if let Some(mut stdin) = self.stdin.lock().await.take() {
            let _ = stdin.shutdown().await;
        }
    }

    pub async fn wait(&self) -> anyhow::Result<i64> {
        let mut exit = self.exit_code.lock().await;
        if let Some(code) = *exit {
            return Ok(code);
        }
        let mut ended = self.ended.subscribe();
        while !*ended.borrow_and_update() {
            if ended.changed().await.is_err() {
                break;
            }
        }
        // The stream closes when the process exits, but the daemon records
        // the exit code a moment later.
        let mut code = None;
        let loop_started = asyncrt::mono_us();
        for _ in 0..40 {
            // Aggregate cap, as in the create 409 loop. Falling out
            // without a code keeps the existing error below.
            if aggregate_budget_spent(loop_started, asyncrt::mono_us()) {
                break;
            }
            let info = self
                .docker
                .expect_control(
                    "GET",
                    &format!("/exec/{}/json", self.exec_id),
                    None,
                    "inspect exec",
                )
                .await?
                .json()?;
            if !info
                .get("Running")
                .and_then(Value::as_bool)
                .unwrap_or(false)
            {
                code = info.get("ExitCode").and_then(Value::as_i64);
                break;
            }
            asyncrt::sleep(Duration::from_millis(50)).await;
        }
        let code = code.ok_or_else(|| anyhow!("the process did not report an exit code"))?;
        *exit = Some(code);
        Ok(code)
    }

    /// The Engine API has no exec kill, so the signal is delivered by
    /// a second exec that scans for this process's marker (see
    /// `kill_via_exec`): `self.pid` is a host pid and meaningless
    /// inside the container.
    pub async fn kill(&self, signal: u32) -> anyhow::Result<()> {
        kill_via_exec(
            &self.docker,
            &self.container,
            self.id,
            signal,
            self.user.as_deref(),
        )
        .await
    }

    /// Resize a PTY exec's terminal. Refused on a non-TTY process, where the
    /// daemon has nothing to resize.
    pub async fn resize(&self, cols: u16, rows: u16) -> anyhow::Result<()> {
        if !self.is_pty {
            anyhow::bail!("resize() requires a PTY process");
        }
        if cols == 0 || rows == 0 {
            anyhow::bail!("resize() dimensions must be positive");
        }
        self.docker
            .expect_control(
                "POST",
                &exec_resize_path(&self.exec_id, cols, rows),
                None,
                "resize exec",
            )
            .await?;
        Ok(())
    }
}

/// Forward a TTY exec's raw stream to stdout until the daemon closes it.
/// Unlike [`demux`], there are no multiplex frames to split.
async fn pump_raw(mut read: tokio::io::ReadHalf<Box<dyn Stream>>, stdout: mpsc::Sender<Bytes>) {
    let mut buf = vec![0u8; 8192];
    loop {
        match read.read(&mut buf).await {
            Ok(0) | Err(_) => return,
            Ok(n) => {
                if stdout
                    .send(Bytes::copy_from_slice(&buf[..n]))
                    .await
                    .is_err()
                {
                    // The reader went away; keep draining so the process is
                    // not blocked on a full pipe.
                    continue;
                }
            }
        }
    }
}

/// Split Docker's multiplexed stream into stdout and stderr chunks until
/// the daemon closes it.
async fn demux(
    mut read: tokio::io::ReadHalf<Box<dyn Stream>>,
    stdout: mpsc::Sender<Bytes>,
    stderr: mpsc::Sender<Bytes>,
    combined: bool,
) {
    let mut header = [0u8; 8];
    loop {
        if read.read_exact(&mut header).await.is_err() {
            return;
        }
        let (stream, length) = frame_header(&header);
        let mut payload = vec![0u8; length];
        if read.read_exact(&mut payload).await.is_err() {
            return;
        }
        let target = if stream == 2 && !combined {
            &stderr
        } else {
            &stdout
        };
        if target.send(Bytes::from(payload)).await.is_err() {
            // The reader went away; keep draining so the process is not
            // blocked on a full pipe.
            continue;
        }
    }
}

fn address_of(info: &Value) -> Address {
    if cfg!(target_os = "linux") {
        let ip = info
            .pointer("/NetworkSettings/Networks")
            .and_then(Value::as_object)
            .and_then(|networks| networks.values().next())
            .and_then(|network| network.get("IPAddress"))
            .and_then(Value::as_str)
            .filter(|ip| !ip.is_empty());
        return ip.map_or(Address::None, |ip| Address::Ip(ip.to_string()));
    }
    let mut ports = HashMap::new();
    if let Some(map) = info
        .pointer("/NetworkSettings/Ports")
        .and_then(Value::as_object)
    {
        for (key, bindings) in map {
            let Some(port) = key
                .strip_suffix("/tcp")
                .and_then(|port| port.parse::<u16>().ok())
            else {
                continue;
            };
            let host = bindings
                .as_array()
                .into_iter()
                .flatten()
                .find_map(|binding| binding.get("HostPort")?.as_str()?.parse::<u16>().ok());
            if let Some(host) = host {
                ports.insert(port, host);
            }
        }
    }
    Address::Published(ports)
}

/// Whether a retry loop has spent its aggregate wall-clock budget.
/// The per-call bounds cap one call; without this, the 409 loop (20
/// iterations of two lifecycle calls) could pin a start inside the
/// IoContext lifetime for minutes against a slow-but-answering
/// daemon. The loops share `LIFECYCLE_TIMEOUT` as their total, read
/// off the execution-domain monotonic clock; pure over its two stamps
/// so tests pin both branches without a domain.
fn aggregate_budget_spent(start_us: u64, now_us: u64) -> bool {
    Duration::from_micros(now_us.saturating_sub(start_us)) >= LIFECYCLE_TIMEOUT
}

/// The Docker bridge-inspect path, pure so the engine manifest pins it
/// without a daemon: compat `GET /networks/{name}`, no `/json` suffix
/// (the `/json` suffix lives only on the versioned libpod path).
fn docker_network_inspect_path(name: &str) -> String {
    format!("/networks/{name}")
}

/// The stopped-container logs query: `tail` bounds the body
/// structurally, pure so tests pin the bound without an engine.
fn container_logs_path(id: &str) -> String {
    format!("/containers/{id}/logs?stdout=true&stderr=true&tail=50")
}

/// A Docker name from a node and a cell scope: the scope's characters are
/// not all legal, so the name is a hash and the scope rides in a label.
/// The node is part of it because two nodes can share one engine in a
/// development or test setup, and a name from the scope alone let one
/// node adopt, or reap, the other's container for the same object.
fn container_name(node: &str, scope: &str) -> String {
    use sha2::Digest;
    let digest = sha2::Sha256::digest(format!("{node}\n{scope}").as_bytes());
    format!("cello-{}", hex::encode(digest))[..30].to_string()
}

#[cfg(test)]
mod start_order_tests {
    use super::*;

    fn cell() -> CellContainer {
        CellContainer {
            scope: "s".into(),
            name: "n".into(),
            spec: Arc::new(ContainerSpec {
                class_name: "C".into(),
                image: "cello-image:x".into(),
                instance_type: None,
                max_instances: None,
                runtime: None,
            }),
            state: Mutex::new(CellState::default()),
            processes: Mutex::new(Vec::new()),
            exit: watch::channel(None).0,
            started: watch::channel(0).0,
        }
    }

    /// An exec issued right after `start()` waits for that start, and only
    /// that one: the mark never moves back for an older run.
    #[tokio::test]
    async fn exec_waits_for_the_current_runs_start() {
        let cell = Arc::new(cell());
        let run = cell.begin_run();
        let mut started = cell.started.subscribe();
        // What `exec()` waits on is not met until the start finishes.
        assert!(*started.borrow() < run, "the run counted as started early");
        cell.finish_start(run);
        started.wait_for(|done| *done >= run).await.unwrap();
        let next = cell.begin_run();
        cell.finish_start(run);
        assert!(*cell.started.borrow() < next, "an older run moved the mark");
        cell.finish_start(next);
        assert_eq!(*cell.started.borrow(), next);
    }

    /// A start cancelled before it finished (its task dropped) still
    /// releases the exec() calls waiting on its run.
    #[test]
    fn a_dropped_start_releases_its_run() {
        let cell = Arc::new(cell());
        let run = cell.begin_run();
        let guard = StartGuard::new(cell.clone(), run);
        assert!(*cell.started.borrow() < run);
        drop(guard);
        assert_eq!(*cell.started.borrow(), run);
    }

    /// The guard moves into the start task when the run opens, so a task
    /// cancelled before it ever runs still releases the run.
    #[test]
    fn a_start_task_dropped_before_it_runs_releases_its_run() {
        let cell = Arc::new(cell());
        let guard = StartGuard::new(cell.clone(), cell.begin_run());
        let run = guard.run();
        let task = async move {
            let _guard = guard;
        };
        assert!(*cell.started.borrow() < run);
        drop(task);
        assert_eq!(*cell.started.borrow(), run);
    }
}

#[cfg(test)]
mod pty_tests {
    use super::kill_tests::ensure_domain;
    use super::*;

    fn params(pty: bool) -> ExecParams {
        ExecParams {
            cmd: vec!["sh".to_string()],
            env: vec![("A".to_string(), "b".to_string())],
            cwd: Some("/work".to_string()),
            user: Some("nobody".to_string()),
            combined: false,
            pty,
            cols: None,
            rows: None,
        }
    }

    #[test]
    fn exec_create_carries_tty() {
        let plain = exec_create_body(&params(false));
        assert_eq!(plain["Tty"], serde_json::json!(false));
        assert_eq!(plain["Cmd"], serde_json::json!(["sh"]));
        assert_eq!(plain["Env"], serde_json::json!(["A=b"]));
        assert_eq!(plain["WorkingDir"], serde_json::json!("/work"));
        assert_eq!(plain["User"], serde_json::json!("nobody"));
        let tty = exec_create_body(&params(true));
        assert_eq!(tty["Tty"], serde_json::json!(true));
        assert_eq!(tty["Cmd"], serde_json::json!(["sh"]));
    }

    #[test]
    fn resize_path_puts_rows_in_h_and_cols_in_w() {
        assert_eq!(
            exec_resize_path("abc123", 100, 30),
            "/exec/abc123/resize?h=30&w=100"
        );
    }

    #[test]
    fn kill_body_scans_for_the_exec_marker() {
        let body = kill_exec_body(12, 9, None);
        assert_eq!(body["Cmd"][0], serde_json::json!("sh"));
        assert_eq!(body["Cmd"][1], serde_json::json!("-c"));
        let script = body["Cmd"][2].as_str().expect("scan script");
        assert!(
            script.contains("grep -qx \"CELLO_EXEC_ID=12;\""),
            "{script}"
        );
        assert!(script.contains("kill -9 "), "{script}");
        // A zero match exits nonzero: the engine turns it into the
        // kill's error instead of a silent no-op.
        assert!(script.contains("exit $((m == 0))"), "{script}");
        assert!(body.get("User").is_none());
        assert_eq!(body["AttachStdin"], serde_json::json!(false));
        assert_eq!(body["AttachStdout"], serde_json::json!(false));
        assert_eq!(body["AttachStderr"], serde_json::json!(false));
        let user = kill_exec_body(12, 15, Some("nobody"));
        assert_eq!(user["User"], serde_json::json!("nobody"));
    }

    fn test_cell() -> CellContainer {
        CellContainer {
            scope: "s".into(),
            name: "n".into(),
            spec: Arc::new(ContainerSpec {
                class_name: "C".into(),
                image: "cello-image:x".into(),
                instance_type: None,
                max_instances: None,
                runtime: None,
            }),
            state: Mutex::new(CellState::default()),
            processes: Mutex::new(Vec::new()),
            exit: watch::channel(None).0,
            started: watch::channel(0).0,
        }
    }

    fn test_engine() -> ContainerEngine {
        ContainerEngine {
            engine: EngineKind::Docker,
            runtime: None,
            dns: Vec::new(),
            resolv_conf: None,
            docker: Docker::new("/nonexistent-cello-test.sock"),
            node: "test".to_string(),
            bucket: None,
            images: Mutex::new(HashMap::new()),
            cells: Mutex::new(HashMap::new()),
            networks: tokio::sync::Mutex::new(None),
            fenced: tokio::sync::Mutex::new(false),
        }
    }

    /// The tenant egress policy exempts exactly the endpoints the node
    /// published: a bridge IP on any port, a published loopback port on
    /// its mapped port only, and nothing once the container stops.
    #[test]
    fn worker_container_endpoints_match_published_addresses() {
        use std::net::{IpAddr, Ipv4Addr};
        let engine = test_engine();
        let cell = Arc::new(test_cell());
        {
            let mut state = cell.state.lock().unwrap();
            state.running = true;
            state.address = Address::Ip("172.18.0.5".to_string());
        }
        engine
            .cells
            .lock()
            .unwrap()
            .insert("s".to_string(), cell.clone());
        let bridge: IpAddr = "172.18.0.5".parse().unwrap();
        assert!(engine.is_worker_container_endpoint(bridge, 80));
        assert!(engine.is_worker_container_endpoint(bridge, 5432));
        assert!(engine.is_worker_container_ip(bridge));
        assert!(!engine.is_worker_container_endpoint("172.18.0.6".parse().unwrap(), 80));
        assert!(!engine.is_worker_container_ip("172.18.0.6".parse().unwrap()));
        // A published port matches only 127.0.0.1 with its mapped port,
        // and never the port-less check.
        {
            let mut state = cell.state.lock().unwrap();
            state.address = Address::Published(HashMap::from([(8080, 49152)]));
        }
        let loopback = IpAddr::V4(Ipv4Addr::LOCALHOST);
        assert!(engine.is_worker_container_endpoint(loopback, 49152));
        assert!(!engine.is_worker_container_endpoint(loopback, 8080));
        assert!(!engine.is_worker_container_endpoint("127.0.0.2".parse().unwrap(), 49152));
        assert!(!engine.is_worker_container_ip(loopback));
        // A stopped container exempts nothing.
        cell.state.lock().unwrap().running = false;
        assert!(!engine.is_worker_container_endpoint(loopback, 49152));
        assert!(!engine.is_worker_container_endpoint(bridge, 80));
        assert!(!engine.is_worker_container_ip(bridge));
    }

    /// P4: a PTY size that the daemon would refuse fails before the daemon
    /// creates anything, so no started exec is orphaned. The engine points
    /// at an unreachable socket: a validation failure must come back as the
    /// validation message, never as a connection error.
    #[tokio::test]
    async fn exec_rejects_pty_size_before_start() {
        // The valid-size probe reaches `asyncrt::timeout`, which needs the
        // process domain handle; install it here instead of inheriting it
        // from whatever test ran first.
        ensure_domain();
        let engine = test_engine();
        let cell = Arc::new(test_cell());
        let run = cell.begin_run();
        cell.finish_start(run);

        let mut bad = params(false);
        bad.cols = Some(80);
        bad.rows = Some(24);
        // `ExecProcess` has no `Debug`, so no `unwrap_err()`; `.err()` needs none.
        let err = engine.exec(&cell, bad).await.err().expect("exec must fail");
        assert!(err.to_string().contains("pty size without pty"), "{err:#}");

        let mut bad = params(true);
        bad.cols = Some(0);
        bad.rows = Some(24);
        let err = engine.exec(&cell, bad).await.err().expect("exec must fail");
        assert!(err.to_string().contains("must be positive"), "{err:#}");

        let mut bad = params(true);
        bad.cols = Some(80);
        bad.rows = None;
        let err = engine.exec(&cell, bad).await.err().expect("exec must fail");
        assert!(err.to_string().contains("must be positive"), "{err:#}");

        // Valid sizes pass validation and reach the daemon (which fails to
        // connect here, proving the validation passed rather than bailed).
        let mut good = params(true);
        good.cols = Some(80);
        good.rows = Some(24);
        let err = engine
            .exec(&cell, good)
            .await
            .err()
            .expect("exec must fail");
        assert!(
            err.to_string().contains("connect to the container engine"),
            "{err:#}"
        );
    }

    fn test_process(is_pty: bool) -> ExecProcess {
        let (_stdout_tx, stdout_rx) = mpsc::channel(1);
        let (_stderr_tx, stderr_rx) = mpsc::channel(1);
        ExecProcess {
            id: 1,
            exec_id: "test-exec".to_string(),
            container: "test-container".to_string(),
            scope: "TestClass:test-cell".to_string(),
            pid: 1234,
            user: None,
            is_pty,
            docker: Docker::new("/nonexistent-cello-test.sock"),
            stdin: tokio::sync::Mutex::new(None),
            stdout: tokio::sync::Mutex::new(ExecPipe::new(stdout_rx)),
            stderr: tokio::sync::Mutex::new(ExecPipe::new(stderr_rx)),
            ended: watch::channel(false).0,
            exit_code: tokio::sync::Mutex::new(None),
        }
    }

    /// `resize()` refuses a non-PTY process and zero dims before touching
    /// the daemon; valid dims reach it.
    #[tokio::test]
    async fn resize_refuses_non_pty_and_zero_dims() {
        // The valid-dims probe reaches the daemon through
        // `asyncrt::timeout`, which needs the process domain handle;
        // install it here instead of inheriting it from whatever test ran
        // first.
        ensure_domain();
        let plain = test_process(false);
        let err = plain.resize(80, 24).await.unwrap_err();
        assert!(err.to_string().contains("requires a PTY"), "{err:#}");

        let pty = test_process(true);
        let err = pty.resize(0, 24).await.unwrap_err();
        assert!(err.to_string().contains("must be positive"), "{err:#}");
        let err = pty.resize(80, 0).await.unwrap_err();
        assert!(err.to_string().contains("must be positive"), "{err:#}");

        let err = pty.resize(80, 24).await.unwrap_err();
        assert!(
            err.to_string().contains("connect to the container engine"),
            "{err:#}"
        );
    }
}

#[cfg(test)]
mod fence_node_netns_tests {
    use super::*;

    fn ip(s: &str) -> IpAddr {
        s.parse().unwrap()
    }

    /// `off` — and `auto` with no addresses — install exactly today's
    /// ruleset on Docker: default behavior is byte-identical.
    #[test]
    fn empty_exception_installs_the_legacy_ruleset_byte_for_byte() {
        assert_eq!(fence_ruleset(&[], EngineKind::Docker), FENCE_RULES);
        assert_eq!(fence_base_rules(EngineKind::Docker), FENCE_RULES);
    }

    /// Podman admits bridge DNS ahead of the input reject and nothing
    /// else: each `dport 53` line appears exactly once, between the
    /// established line and the reject, and the forward rejects stand
    /// unchanged so container isolation and the metadata block hold.
    /// Docker's shape carries no DNS line: its resolver answers inside
    /// the container netns and never crosses the fence.
    #[test]
    fn podman_base_admits_only_dns_to_the_host() {
        let rules = fence_base_rules(EngineKind::Podman);
        for line in FENCE_PODMAN_DNS_INPUT.lines() {
            assert!(rules.contains(line), "DNS line missing: {line}\n{rules}");
            assert_eq!(
                rules.matches(line).count(),
                1,
                "duplicated DNS line: {line}\n{rules}"
            );
        }
        let established = rules
            .find("ct state established,related accept")
            .expect("input established line");
        let dns = rules.find("dport 53").expect("DNS exception");
        let reject = rules
            .find("iifname { \"cello0\", \"cello1\" } reject")
            .expect("input reject");
        assert!(
            established < dns && dns < reject,
            "DNS must sit between established and reject:\n{rules}"
        );
        for anchor in [FENCE_FORWARD_REJECT_V4, FENCE_FORWARD_REJECT_V6] {
            assert!(
                rules.contains(anchor),
                "forward anchor missing: {anchor}\n{rules}"
            );
            assert_eq!(
                rules.matches(anchor).count(),
                1,
                "forward anchor duplicated: {anchor}\n{rules}"
            );
        }
        assert!(
            !FENCE_RULES.contains("dport 53"),
            "Docker's ruleset must not open host port 53"
        );
    }

    /// A pin set but empty refuses the fence instead of guessing between
    /// discovery and no exception; a listed pin is used as given.
    #[test]
    fn empty_node_addrs_pin_refuses() {
        for value in ["", " ", " , ", ","] {
            let error = fence_node_addrs(Ok(value.to_string()))
                .expect_err("a pin that lists no address refuses");
            assert!(
                error.to_string().contains(FENCE_NODE_ADDRS_ENV),
                "{value:?}: {error}"
            );
        }
        assert_eq!(
            fence_node_addrs(Ok("172.18.0.4".to_string())).unwrap(),
            vec!["172.18.0.4".parse::<IpAddr>().unwrap()]
        );
    }

    /// The anchors the exception is inserted at match the legacy ruleset
    /// verbatim, exactly once each, so the exception lands in the forward
    /// chain and nowhere else.
    #[test]
    fn forward_reject_anchors_match_the_legacy_ruleset() {
        for engine in [EngineKind::Docker, EngineKind::Podman] {
            let rules = fence_base_rules(engine);
            for anchor in [FENCE_FORWARD_REJECT_V4, FENCE_FORWARD_REJECT_V6] {
                assert!(
                    rules.contains(anchor),
                    "{engine:?}: anchor drifted: {anchor}"
                );
                assert_eq!(
                    rules.matches(anchor).count(),
                    1,
                    "{engine:?}: anchor matches more than the forward chain: {anchor}"
                );
            }
        }
    }

    /// The range data the selection filters against mirrors the legacy
    /// ruleset's reject sets.
    #[test]
    fn reject_range_data_mirrors_the_legacy_ruleset() {
        for (net, prefix) in FENCE_REJECT_V4 {
            assert!(
                FENCE_RULES.contains(&format!("{net}/{prefix}")),
                "v4 range missing from FENCE_RULES: {net}/{prefix}"
            );
        }
        for (net, prefix) in FENCE_REJECT_V6 {
            assert!(
                FENCE_RULES.contains(&format!("{net}/{prefix}")),
                "v6 range missing from FENCE_RULES: {net}/{prefix}"
            );
        }
    }

    /// Host-netns topology: a node dialing from loopback or a public
    /// address selects no exception, so `auto` degrades to the legacy
    /// ruleset there.
    #[test]
    fn host_netns_topology_needs_no_exception() {
        let addrs = select_fence_node_addrs([
            ip("127.0.0.1"),
            ip("::1"),
            ip("203.0.113.7"),
            ip("2001:db8::1"),
        ]);
        assert!(addrs.is_empty(), "unexpected exception: {addrs:?}");
        assert_eq!(fence_ruleset(&addrs, EngineKind::Docker), FENCE_RULES);
    }

    /// Container-netns topology (node on a private bridge, same engine):
    /// the v4 exception admits replies to the node's address, sits ahead
    /// of the reject so nft takes it first, and leaves every reject
    /// standing for all other private hosts.
    #[test]
    fn container_netns_v4_topology_admits_only_replies_to_the_node() {
        let rules = fence_ruleset(&[ip("172.18.0.4")], EngineKind::Docker);
        let accept = "iifname { \"cello0\", \"cello1\" } ip daddr { 172.18.0.4 } ct state established,related accept";
        assert!(rules.contains(accept), "{rules}");
        assert!(
            rules.find(accept).unwrap() < rules.find(FENCE_FORWARD_REJECT_V4).unwrap(),
            "exception must precede the reject: {rules}"
        );
        assert!(rules.contains(FENCE_FORWARD_REJECT_V4), "{rules}");
        assert!(rules.contains(FENCE_FORWARD_REJECT_V6), "{rules}");
        // No v6 exception for a v4-only node.
        assert_eq!(rules.matches("ip6 daddr").count(), 1, "{rules}");
    }

    /// The v6 exception mirrors the v4 one: link-local and unique-local
    /// node addresses each get an `ip6` line ahead of the v6 reject, and
    /// no v4 line appears for a v6-only node.
    #[test]
    fn v6_node_addresses_get_an_ip6_exception_only() {
        for addr in ["fe80::1", "fd00::4"] {
            let rules = fence_ruleset(&[ip(addr)], EngineKind::Docker);
            let accept = format!(
                "iifname {{ \"cello0\", \"cello1\" }} ip6 daddr {{ {addr} }} ct state established,related accept"
            );
            assert!(rules.contains(&accept), "{rules}");
            assert!(
                rules.find(&accept).unwrap() < rules.find(FENCE_FORWARD_REJECT_V6).unwrap(),
                "exception must precede the reject: {rules}"
            );
            assert_eq!(rules.matches(" ip daddr").count(), 1, "{rules}");
        }
    }

    /// Mixed node (v4 + v6): both families get an exception line, each
    /// ahead of its own reject.
    #[test]
    fn mixed_node_gets_both_exceptions() {
        let rules = fence_ruleset(&[ip("10.9.0.2"), ip("fd00::9")], EngineKind::Docker);
        assert!(
            rules.contains("ip daddr { 10.9.0.2 } ct state established,related accept"),
            "{rules}"
        );
        assert!(
            rules.contains("ip6 daddr { fd00::9 } ct state established,related accept"),
            "{rules}"
        );
    }

    /// Shared-engine topology: the pinned union of node addresses renders
    /// every node into one set, sorted and deduplicated for a stable
    /// ruleset no matter the install order.
    #[test]
    fn shared_engine_union_renders_every_node() {
        let rules = fence_ruleset(
            &[ip("172.18.0.9"), ip("172.18.0.4"), ip("172.18.0.9")],
            EngineKind::Docker,
        );
        assert!(
            rules.contains(
                "ip daddr { 172.18.0.4, 172.18.0.9 } ct state established,related accept"
            ),
            "{rules}"
        );
    }

    /// The security property: on Docker nothing accepts a new connection
    /// from a bridge; on Podman the only new-flow accepts are the DNS
    /// lines. Every other accept carries `established,related`, so a
    /// container can ask the host resolver (Podman) and answer the node
    /// but never open any other connection to it — the node's listeners
    /// stay closed to tenant code.
    #[test]
    fn new_connections_from_a_bridge_stay_rejected() {
        for engine in [EngineKind::Docker, EngineKind::Podman] {
            let rules = fence_ruleset(&[ip("172.18.0.4"), ip("fd00::4")], engine);
            for line in rules
                .lines()
                .filter(|line| line.contains("accept") && !line.contains("policy accept"))
            {
                let dns = engine == EngineKind::Podman && line.contains("dport 53");
                assert!(
                    line.contains("ct state established,related") || dns,
                    "{engine:?} accepts new flows: {line}"
                );
            }
        }
    }

    /// The Podman DNS lines compose with the node-netns exception: DNS
    /// stays ahead of the input reject while the reply-only exception
    /// lands ahead of each forward reject.
    #[test]
    fn podman_dns_composes_with_the_node_netns_exception() {
        let rules = fence_ruleset(&[ip("10.89.0.2")], EngineKind::Podman);
        for line in FENCE_PODMAN_DNS_INPUT.lines() {
            assert!(rules.contains(line), "DNS line missing: {line}\n{rules}");
        }
        let dns = rules.find("dport 53").expect("DNS exception");
        let input_reject = rules
            .find("iifname { \"cello0\", \"cello1\" } reject")
            .expect("input reject");
        assert!(
            dns < input_reject,
            "DNS must precede the input reject:\n{rules}"
        );
        assert!(
            rules.contains("ip daddr { 10.89.0.2 } ct state established,related accept"),
            "{rules}"
        );
    }

    /// The installed payload is the engine's inet base plus the
    /// unconditional bridge table: the bridge half never varies, the inet
    /// half carries the Podman DNS exception. Goes through the same
    /// helper `ensure_fence` uses, so a dropped table or exception fails
    /// here instead of installing silently short.
    #[test]
    fn install_payload_composes_inet_base_with_bridge_table() {
        for engine in [EngineKind::Docker, EngineKind::Podman] {
            let installed = fence_install_payload(fence_base_rules(engine));
            assert!(
                installed.contains("table inet cello"),
                "{engine:?}: inet half missing"
            );
            assert!(
                installed.contains("table bridge cello"),
                "{engine:?}: bridge half missing"
            );
            assert!(
                installed.contains(r#"meta ibrname { "cello0", "cello1" } drop"#),
                "{engine:?}: bridge drop missing"
            );
            assert_eq!(
                installed.contains("dport 53"),
                engine == EngineKind::Podman,
                "{engine:?}: DNS exception on the wrong engine"
            );
        }
    }

    /// Denied tuples: the metadata address, the neighbouring private
    /// ranges, and the v6 fenced ranges stay covered by the rejects, with
    /// no exception naming them.
    #[test]
    fn metadata_and_neighbour_ranges_stay_rejected() {
        let rules = fence_ruleset(&[ip("172.18.0.4")], EngineKind::Docker);
        for range in [
            "169.254.0.0/16",
            "10.0.0.0/8",
            "172.16.0.0/12",
            "192.168.0.0/16",
            "100.64.0.0/10",
            "fe80::/10",
            "fc00::/7",
        ] {
            assert!(rules.contains(range), "{range} missing: {rules}");
        }
        assert!(!rules.contains("169.254.169.254"), "{rules}");
    }

    /// Selection covers every fenced range including the edges, and drops
    /// loopback, unspecified, and public addresses.
    #[test]
    fn selection_covers_every_fenced_range() {
        for addr in [
            "169.254.0.1",
            "169.254.255.254",
            "10.0.0.1",
            "10.255.255.254",
            "172.16.0.1",
            "172.31.255.254",
            "192.168.0.1",
            "192.168.255.254",
            "100.64.0.1",
            "100.127.255.254",
            "fe80::1",
            "febf:ffff::1",
            "fc00::1",
            "fdff:ffff::1",
        ] {
            assert!(fenced_range(&ip(addr)), "{addr} should be fenced");
        }
        for addr in [
            "169.253.255.255",
            "169.255.0.1",
            "9.255.255.255",
            "11.0.0.1",
            "172.15.255.255",
            "172.32.0.1",
            "192.167.255.255",
            "192.169.0.1",
            "100.63.255.255",
            "100.128.0.1",
            "203.0.113.7",
            "2001:db8::1",
            "ff02::1",
        ] {
            assert!(!fenced_range(&ip(addr)), "{addr} should not be fenced");
        }
        let addrs = select_fence_node_addrs([
            ip("127.0.0.1"),
            ip("::1"),
            ip("0.0.0.0"),
            ip("::"),
            ip("203.0.113.7"),
            ip("192.168.1.5"),
            ip("10.1.2.3"),
            ip("10.1.2.3"),
        ]);
        assert_eq!(addrs, vec![ip("10.1.2.3"), ip("192.168.1.5")]);
    }

    /// Mode parsing defaults to off and refuses anything but `off`/`auto`,
    /// so a misspelled mode fails the fence install instead of silently
    /// installing one ruleset or the other.
    #[test]
    fn mode_parsing_defaults_off_and_refuses_garbage() {
        assert_eq!(FenceNodeNetns::parse("").unwrap(), FenceNodeNetns::Off);
        assert_eq!(FenceNodeNetns::parse("off").unwrap(), FenceNodeNetns::Off);
        assert_eq!(
            FenceNodeNetns::parse("  off ").unwrap(),
            FenceNodeNetns::Off
        );
        assert_eq!(FenceNodeNetns::parse("auto").unwrap(), FenceNodeNetns::Auto);
        assert!(FenceNodeNetns::parse("on").is_err());
        assert!(FenceNodeNetns::parse("AUTO").is_err());
        assert!(FenceNodeNetns::parse("yes").is_err());
    }

    /// Pinned lists parse, dedupe, and fail closed: a hostname, a CIDR, or
    /// a typo fails the install rather than fencing the wrong addresses.
    /// Out-of-range entries drop as documented no-ops.
    #[test]
    fn pinned_addrs_parse_dedupe_and_fail_closed() {
        assert_eq!(
            parse_fence_node_addrs("172.18.0.4, 172.18.0.5,172.18.0.4").unwrap(),
            vec![ip("172.18.0.4"), ip("172.18.0.5")]
        );
        assert_eq!(parse_fence_node_addrs("  ").unwrap(), Vec::<IpAddr>::new());
        assert!(parse_fence_node_addrs("172.18.0.4, bogus").is_err());
        assert!(parse_fence_node_addrs("172.18.0.300").is_err());
        assert!(parse_fence_node_addrs("172.18.0.0/16").is_err());
        assert!(parse_fence_node_addrs("node1.local").is_err());
        assert_eq!(
            parse_fence_node_addrs("203.0.113.7").unwrap(),
            Vec::<IpAddr>::new()
        );
    }
}

#[cfg(test)]
mod kill_tests {
    use super::*;
    use std::io::{BufRead, BufReader, Read, Write};
    use std::os::unix::net::{UnixListener, UnixStream};

    /// A scripted Engine API over a unix socket: the daemon side of the
    /// kill conformance test. Synchronous std threads only (no second
    /// runtime): the engine under test is the only async party. Serves
    /// the sleep exec's hijacked stream, answers exec inspect, and
    /// simulates the kill only when the kill exec carries the sleep's
    /// in-container marker: a host-pid `kill` or a missing `kill`
    /// binary would leave the process running, and so does this mock.
    struct MockDaemon {
        _dir: tempfile::TempDir,
        socket: PathBuf,
        state: Arc<Mutex<MockState>>,
    }

    struct MockState {
        exec_creates: Vec<Value>,
        /// Container-scope calls (kill, DELETE): the kill must never
        /// touch the container itself.
        destructive: Vec<String>,
        sleep_running: bool,
        /// The kill exec's reported exit code, by exec id: 0 when the
        /// kill's scan matched a live sleep, nonzero on a zero match.
        kill_exits: std::collections::HashMap<String, i64>,
        sleep_closer: Option<std::sync::mpsc::Sender<()>>,
        /// Fail the exec inspect, so `exec()` errors after the daemon
        /// started the process.
        fail_exec_inspect: bool,
    }

    impl MockDaemon {
        fn start() -> Self {
            let dir = tempfile::Builder::new()
                .prefix("cello-kill-")
                .tempdir()
                .expect("mock daemon tempdir");
            let socket = dir.path().join("d.sock");
            let listener = UnixListener::bind(&socket).expect("mock daemon bind");
            let state = Arc::new(Mutex::new(MockState {
                exec_creates: Vec::new(),
                destructive: Vec::new(),
                sleep_running: true,
                sleep_closer: None,
                fail_exec_inspect: false,
                kill_exits: std::collections::HashMap::new(),
            }));
            let serving = state.clone();
            std::thread::spawn(move || {
                for stream in listener.incoming() {
                    let Ok(stream) = stream else { break };
                    let state = serving.clone();
                    std::thread::spawn(move || serve(stream, state));
                }
            });
            Self {
                _dir: dir,
                socket,
                state,
            }
        }
    }

    pub(super) fn read_request(
        stream: &UnixStream,
    ) -> (String, String, Vec<(String, String)>, Vec<u8>) {
        let mut reader = BufReader::new(stream);
        let mut line = String::new();
        reader.read_line(&mut line).expect("request line");
        let mut head = line.split_whitespace();
        let method = head.next().unwrap_or_default().to_string();
        let path = head.next().unwrap_or_default().to_string();
        let mut headers = Vec::new();
        loop {
            line.clear();
            reader.read_line(&mut line).expect("request header");
            let trimmed = line.trim_end();
            if trimmed.is_empty() {
                break;
            }
            if let Some((name, value)) = trimmed.split_once(':') {
                headers.push((name.trim().to_ascii_lowercase(), value.trim().to_string()));
            }
        }
        let length = headers
            .iter()
            .find(|(name, _)| name == "content-length")
            .and_then(|(_, value)| value.parse::<usize>().ok())
            .unwrap_or(0);
        let mut body = vec![0u8; length];
        reader.read_exact(&mut body).expect("request body");
        assert!(
            reader.buffer().is_empty(),
            "mock daemon over-read the request"
        );
        (method, path, headers, body)
    }

    pub(super) fn respond(stream: &mut UnixStream, status: &str, body: &[u8]) {
        write!(
            stream,
            "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        )
        .expect("mock response head");
        stream.write_all(body).expect("mock response body");
        stream.flush().expect("mock response flush");
    }

    /// Whether the recorded kill exec could actually signal the sleep:
    /// a shell scan for the sleep's marker, not a host-pid `kill`.
    fn kill_shape_matches(creates: &[Value]) -> bool {
        let [sleep, kill] = creates else {
            return false;
        };
        let Some(marker) = sleep.get("Env").and_then(Value::as_array).and_then(|env| {
            env.iter().find_map(|entry| {
                entry
                    .as_str()?
                    .strip_prefix("CELLO_EXEC_ID=")
                    .map(str::to_string)
            })
        }) else {
            return false;
        };
        let Some(script) =
            kill.get("Cmd")
                .and_then(Value::as_array)
                .and_then(|cmd| match cmd.as_slice() {
                    [sh, flag, script] => (sh.as_str()? == "sh" && flag.as_str()? == "-c")
                        .then(|| script.as_str())
                        .flatten(),
                    _ => None,
                })
        else {
            return false;
        };
        script.contains(&format!("grep -qx \"CELLO_EXEC_ID={marker}\"")) && script.contains("-9")
    }

    fn serve(stream: UnixStream, state: Arc<Mutex<MockState>>) {
        let (method, path, headers, body) = read_request(&stream);
        let upgraded = headers
            .iter()
            .any(|(name, value)| name == "upgrade" && value.eq_ignore_ascii_case("tcp"));
        let mut stream = stream;
        if method == "POST" && path == "/containers/n/exec" {
            let body: Value = serde_json::from_slice(&body).expect("exec create JSON");
            let id = {
                let mut state = state.lock().unwrap();
                let id = if state.exec_creates.is_empty() {
                    "sleep-exec".to_string()
                } else {
                    format!("kill-exec-{}", state.exec_creates.len())
                };
                state.exec_creates.push(body);
                id
            };
            respond(
                &mut stream,
                "201 Created",
                json!({ "Id": id }).to_string().as_bytes(),
            );
            return;
        }
        if method == "POST" && path == "/exec/sleep-exec/start" && upgraded {
            write!(
                stream,
                "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: tcp\r\n\r\n"
            )
            .expect("mock 101");
            stream.flush().expect("mock 101 flush");
            let (tx, rx) = std::sync::mpsc::channel();
            state.lock().unwrap().sleep_closer = Some(tx);
            // Park the stream until the kill lands; dropping it is the
            // EOF the engine reads as the process exiting.
            let _ = rx.recv();
            return;
        }
        if method == "POST" && path.starts_with("/exec/") && path.ends_with("/start") && !upgraded {
            let exec_id = path
                .strip_prefix("/exec/")
                .and_then(|rest| rest.strip_suffix("/start"))
                .unwrap_or_default()
                .to_string();
            let mut state = state.lock().unwrap();
            // The kill script exits nonzero on a zero match, and the
            // engine turns that into the kill's error. A kill that lands
            // after the sleep already died matches nothing, like a scan
            // for a marker that died with it.
            let matched = kill_shape_matches(&state.exec_creates) && state.sleep_running;
            state.kill_exits.insert(exec_id, i64::from(!matched));
            if matched {
                state.sleep_running = false;
                if let Some(closer) = state.sleep_closer.take() {
                    let _ = closer.send(());
                }
            }
            drop(state);
            respond(&mut stream, "204 No Content", b"");
            return;
        }
        if method == "GET" && path.starts_with("/exec/kill-exec-") && path.ends_with("/json") {
            let exec_id = path
                .strip_prefix("/exec/")
                .and_then(|rest| rest.strip_suffix("/json"))
                .unwrap_or_default();
            let code = state
                .lock()
                .unwrap()
                .kill_exits
                .get(exec_id)
                .copied()
                .unwrap_or(1);
            respond(
                &mut stream,
                "200 OK",
                json!({ "Running": false, "ExitCode": code })
                    .to_string()
                    .as_bytes(),
            );
            return;
        }
        if method == "GET" && path == "/exec/sleep-exec/json" {
            if state.lock().unwrap().fail_exec_inspect {
                respond(
                    &mut stream,
                    "500 Internal Server Error",
                    json!({ "message": "boom" }).to_string().as_bytes(),
                );
                return;
            }
            let running = state.lock().unwrap().sleep_running;
            let code = (!running).then_some(137);
            respond(
                &mut stream,
                "200 OK",
                json!({ "Pid": 424242, "Running": running, "ExitCode": code })
                    .to_string()
                    .as_bytes(),
            );
            return;
        }
        if (method == "DELETE" && path.starts_with("/containers/"))
            || (method == "POST" && path.starts_with("/containers/") && path.ends_with("/kill"))
        {
            state
                .lock()
                .unwrap()
                .destructive
                .push(format!("{method} {path}"));
            respond(&mut stream, "204 No Content", b"");
            return;
        }
        respond(
            &mut stream,
            "404 Not Found",
            json!({ "message": format!("mock daemon: no such call {method} {path}") })
                .to_string()
                .as_bytes(),
        );
    }

    fn kill_cell() -> CellContainer {
        CellContainer {
            scope: "s".into(),
            name: "n".into(),
            spec: Arc::new(ContainerSpec {
                class_name: "C".into(),
                image: "cello-image:x".into(),
                instance_type: None,
                max_instances: None,
                runtime: None,
            }),
            state: Mutex::new(CellState::default()),
            processes: Mutex::new(Vec::new()),
            exit: watch::channel(None).0,
            started: watch::channel(0).0,
        }
    }

    /// The engine futures these tests run spawn their demux pumps
    /// through the execution domain. The shared test runtime installs
    /// it once for the test binary; installing a second handle here
    /// would trip `set_host_handle`'s exactly-once assert now that
    /// other lib tests share the same installer.
    pub(super) fn ensure_domain() {
        let _ = asyncrt::shared_test_runtime();
    }

    /// exec sleep -> kill(9) -> exitCode settles 137, container alive:
    /// the kill runs by an in-container marker (the daemon reports host
    /// PIDs, meaningless inside the container), needs no `kill` binary
    /// (the shell builtin sends the signal), and never touches the
    /// container itself.
    #[tokio::test]
    async fn kill_settles_the_exec_exit_and_spares_the_container() {
        ensure_domain();
        let mock = MockDaemon::start();
        let engine = ContainerEngine {
            engine: EngineKind::Docker,
            runtime: None,
            dns: Vec::new(),
            resolv_conf: None,
            docker: Docker::new(&mock.socket),
            node: "test".to_string(),
            bucket: None,
            images: Mutex::new(HashMap::new()),
            cells: Mutex::new(HashMap::new()),
            networks: tokio::sync::Mutex::new(None),
            fenced: tokio::sync::Mutex::new(false),
        };
        let cell = Arc::new(kill_cell());
        let run = cell.begin_run();
        cell.finish_start(run);
        let proc = engine
            .exec(
                &cell,
                ExecParams {
                    cmd: vec!["sleep".to_string(), "60".to_string()],
                    env: vec![
                        ("A".to_string(), "b".to_string()),
                        ("CELLO_EXEC_ID".to_string(), "forged".to_string()),
                    ],
                    cwd: None,
                    user: None,
                    combined: false,
                    pty: false,
                    cols: None,
                    rows: None,
                },
            )
            .await
            .expect("exec sleep");
        // The exec create carries the marker (ours, not the forged one).
        let marker = format!("CELLO_EXEC_ID={};", proc.id);
        {
            let state = mock.state.lock().unwrap();
            assert_eq!(state.exec_creates.len(), 1);
            let env = state.exec_creates[0]["Env"].clone();
            assert!(
                env.as_array()
                    .is_some_and(|env| env.iter().any(|entry| entry.as_str() == Some("A=b"))),
                "{env}"
            );
            assert!(
                env.as_array().is_some_and(|env| env
                    .iter()
                    .any(|entry| entry.as_str() == Some(marker.as_str()))),
                "{env}"
            );
            assert!(!env.to_string().contains("forged"), "{env}");
        }
        proc.kill(9).await.expect("kill the sleep");
        // The kill is a shell scan for the marker, not `kill -9 <host pid>`.
        {
            let state = mock.state.lock().unwrap();
            assert_eq!(state.exec_creates.len(), 2);
            let cmd = state.exec_creates[1]["Cmd"].clone();
            let script = match cmd.as_array().map(Vec::as_slice) {
                Some([sh, flag, script]) => {
                    assert_eq!(sh.as_str(), Some("sh"));
                    assert_eq!(flag.as_str(), Some("-c"));
                    script.as_str().expect("scan script").to_string()
                }
                other => panic!("kill runs a shell scan, got {other:?}"),
            };
            assert!(
                script.contains(&format!("grep -qx \"{marker}\"")),
                "{script}"
            );
            assert!(script.contains("-9"), "{script}");
            assert!(!script.contains("424242"), "{script}");
        }
        assert_eq!(proc.wait().await.expect("exit code"), 137);
        // The sleep is dead, so a second kill matches nothing: an error,
        // never a silent success.
        let error = proc.kill(9).await.expect_err("a dead exec kill errors");
        assert!(error.to_string().contains("no live process"), "{error:#}");
        assert!(
            mock.state.lock().unwrap().destructive.is_empty(),
            "the kill must not touch the container"
        );
    }

    /// N2: an exec whose post-hijack inspect fails kills the started
    /// process, mirroring the resize cleanup: the daemon side is
    /// already running and no handle is ever registered, so without
    /// the kill it is orphaned. The fast 500 exercises the same error
    /// path as a timed-out inspect.
    #[tokio::test]
    async fn a_failed_exec_inspect_kills_the_started_process() {
        ensure_domain();
        let mock = MockDaemon::start();
        mock.state.lock().unwrap().fail_exec_inspect = true;
        let engine = ContainerEngine {
            engine: EngineKind::Docker,
            runtime: None,
            dns: Vec::new(),
            resolv_conf: None,
            docker: Docker::new(&mock.socket),
            node: "test".to_string(),
            bucket: None,
            images: Mutex::new(HashMap::new()),
            cells: Mutex::new(HashMap::new()),
            networks: tokio::sync::Mutex::new(None),
            fenced: tokio::sync::Mutex::new(false),
        };
        let cell = Arc::new(kill_cell());
        let run = cell.begin_run();
        cell.finish_start(run);
        let error = engine
            .exec(
                &cell,
                ExecParams {
                    cmd: vec!["sleep".to_string(), "60".to_string()],
                    env: Vec::new(),
                    cwd: None,
                    user: None,
                    combined: false,
                    pty: false,
                    cols: None,
                    rows: None,
                },
            )
            .await
            .err()
            .expect("exec must fail");
        assert!(error.to_string().contains("boom"), "{error:#}");
        // The cleanup is a marker scan for the sleep, not a container kill.
        let state = mock.state.lock().unwrap();
        assert_eq!(state.exec_creates.len(), 2);
        let marker = state.exec_creates[0]["Env"]
            .as_array()
            .and_then(|env| {
                env.iter().find_map(|entry| {
                    entry
                        .as_str()?
                        .strip_prefix("CELLO_EXEC_ID=")
                        .map(str::to_string)
                })
            })
            .expect("the sleep carries its marker");
        let script = state.exec_creates[1]["Cmd"][2]
            .as_str()
            .expect("kill scan script");
        assert!(
            script.contains(&format!("grep -qx \"CELLO_EXEC_ID={marker}\"")),
            "{script}"
        );
        assert!(script.contains("-9"), "{script}");
        assert!(state.destructive.is_empty(), "no container-scope kill");
    }

    /// The same kill against a real daemon: ignored by default (CI has
    /// no daemon), run explicitly with one behind `DOCKER_HOST` and the
    /// image below present in it. The mock above is the gate; this is
    /// the independent oracle for the scan script itself.
    #[tokio::test]
    #[ignore]
    async fn kill_settles_a_real_sleep_and_spares_its_container() {
        ensure_domain();
        const IMAGE: &str = "node:26-trixie-slim";
        let docker =
            Docker::discover().expect("a real daemon behind DOCKER_HOST (cello-test-dind)");
        let name = "cello-kill-test".to_string();
        docker
            .call("DELETE", &format!("/containers/{name}?force=true"), None)
            .await
            .expect("remove stale test container");
        let created = docker
            .expect(
                "POST",
                &format!("/containers/create?name={name}"),
                Some(json!({
                    "Image": IMAGE,
                    "Cmd": ["sleep", "300"],
                    "HostConfig": { "Init": true },
                })),
                "create test container",
            )
            .await
            .expect("create test container");
        assert!(
            created.status.is_success(),
            "pull {IMAGE} into the test daemon first: {}",
            created.message()
        );
        docker
            .expect(
                "POST",
                &format!("/containers/{name}/start"),
                None,
                "start test container",
            )
            .await
            .expect("start test container");
        let engine = ContainerEngine {
            engine: EngineKind::Docker,
            runtime: None,
            dns: Vec::new(),
            resolv_conf: None,
            docker: docker.clone(),
            node: "test".to_string(),
            bucket: None,
            images: Mutex::new(HashMap::new()),
            cells: Mutex::new(HashMap::new()),
            networks: tokio::sync::Mutex::new(None),
            fenced: tokio::sync::Mutex::new(false),
        };
        let mut cell = kill_cell();
        cell.name = name.clone();
        let cell = Arc::new(cell);
        let run = cell.begin_run();
        cell.finish_start(run);
        let proc = engine
            .exec(
                &cell,
                ExecParams {
                    cmd: vec!["sleep".to_string(), "60".to_string()],
                    env: Vec::new(),
                    cwd: None,
                    user: None,
                    combined: false,
                    pty: false,
                    cols: None,
                    rows: None,
                },
            )
            .await
            .expect("exec sleep");
        proc.kill(9).await.expect("kill the sleep");
        assert_eq!(proc.wait().await.expect("exit code"), 137);
        let info = docker
            .expect("GET", &format!("/containers/{name}/json"), None, "inspect")
            .await
            .expect("inspect test container")
            .json()
            .expect("inspect JSON");
        assert_eq!(info["State"]["Running"], json!(true));
        docker
            .call("DELETE", &format!("/containers/{name}?force=true"), None)
            .await
            .expect("remove test container");
    }

    /// The scan's match semantics against a synthetic environ: the exact
    /// entry matches, while a prefixed name (`MY_CELLO_EXEC_ID`), marker
    /// text embedded in another entry, and a neighbouring id do not. Runs
    /// the real `kill_scan_entry_match` fragment through `sh`, so the form
    /// the script ships is the form this pins.
    #[test]
    #[cfg(unix)]
    #[allow(clippy::disallowed_methods)]
    fn kill_scan_matches_only_whole_entries() {
        let dir = tempfile::tempdir().expect("scratch dir");
        let file = dir.path().join("environ");
        let matches = |entries: &[u8]| -> bool {
            std::fs::write(&file, entries).expect("fake environ");
            let output = std::process::Command::new("sh")
                .arg("-c")
                .arg(format!(
                    "{} && echo MATCH",
                    kill_scan_entry_match(&format!("{}", file.display()), 1)
                ))
                .output()
                .expect("sh runs the match");
            output.status.success() && String::from_utf8_lossy(&output.stdout).contains("MATCH")
        };
        // The exact entry matches, even beside noise and the spoof.
        assert!(matches(
            b"PATH=/bin\0CELLO_EXEC_ID=1;\0MY_CELLO_EXEC_ID=1;\0"
        ));
        // The spoof alone (prefixed name, same id and value) matches nothing.
        assert!(!matches(b"PATH=/bin\0MY_CELLO_EXEC_ID=1;\0"));
        // Marker text embedded in another entry matches nothing.
        assert!(!matches(b"FOO=xCELLO_EXEC_ID=1;y\0"));
        // A neighbouring id matches nothing: the trailing `;` disambiguates.
        assert!(!matches(b"CELLO_EXEC_ID=12;\0"));
    }
}

#[cfg(test)]
mod retained_read_tests {
    use super::*;
    use futures_util::task::noop_waker;
    use std::future::Future;
    use std::pin::Pin;
    use std::task::{Context, Poll};

    fn retained_pipe() -> (ExecProcess, mpsc::Sender<Bytes>) {
        let (stdout_tx, stdout_rx) = mpsc::channel(16);
        let (_stderr_tx, stderr_rx) = mpsc::channel(1);
        let process = ExecProcess {
            id: 1,
            exec_id: "test-exec".to_string(),
            container: "test-container".to_string(),
            scope: "TestClass:test-cell".to_string(),
            pid: 1234,
            user: None,
            is_pty: false,
            docker: Docker::new("/nonexistent-cello-test.sock"),
            stdin: tokio::sync::Mutex::new(None),
            stdout: tokio::sync::Mutex::new(ExecPipe::new(stdout_rx)),
            stderr: tokio::sync::Mutex::new(ExecPipe::new(stderr_rx)),
            ended: watch::channel(false).0,
            exit_code: tokio::sync::Mutex::new(None),
        };
        (process, stdout_tx)
    }

    /// Poll one retained read once. The tests drive the protocol, not
    /// the clock: every assertion below is a poll, never a wait.
    fn poll_read(process: &ExecProcess, lease: u64, prev_sub: u64, my_sub: u64) -> Poll<ExecRead> {
        let mut future = Box::pin(process.read_retained(1, lease, prev_sub, my_sub));
        Pin::new(&mut future).poll(&mut Context::from_waker(&noop_waker()))
    }

    fn read_bytes(outcome: Poll<ExecRead>) -> Bytes {
        match outcome {
            Poll::Ready(ExecRead::Bytes(bytes)) => bytes,
            Poll::Ready(ExecRead::Superseded) => panic!("read was superseded"),
            Poll::Pending => panic!("read is pending"),
        }
    }

    /// A subscription whose completed result the event discarded (the
    /// op future ran to Ready, the driver dropped the outcome) hands
    /// its bytes to the chained re-subscription: the chunk arrives
    /// exactly once instead of being lost to a read-ahead.
    #[tokio::test]
    async fn chained_resubscription_takes_discarded_bytes() {
        let (process, stdout) = retained_pipe();
        stdout.try_send(Bytes::from("chunk-1\n")).unwrap();
        assert!(
            matches!(poll_read(&process, 7, 0, 1), Poll::Ready(_)),
            "first poll consumes"
        );
        let taken = read_bytes(poll_read(&process, 7, 1, 2));
        assert_eq!(taken, Bytes::from("chunk-1\n"));
        // The take re-stashes under its own subscription, so a second
        // discard chains onward instead of losing the chunk.
        assert!(matches!(
            poll_read(&process, 7, 2, 3),
            Poll::Ready(ExecRead::Bytes(_))
        ));
        let retaken = read_bytes(poll_read(&process, 7, 3, 4));
        assert_eq!(retaken, Bytes::from("chunk-1\n"));
    }

    /// A subscription dropped while still pending consumed nothing, so
    /// the chained re-subscription reads the channel itself.
    #[tokio::test]
    async fn pending_drop_consumes_nothing() {
        let (process, stdout) = retained_pipe();
        assert!(matches!(poll_read(&process, 7, 0, 1), Poll::Pending));
        stdout.try_send(Bytes::from("chunk-1\n")).unwrap();
        let taken = read_bytes(poll_read(&process, 7, 1, 2));
        assert_eq!(taken, Bytes::from("chunk-1\n"));
    }

    /// A late pile-up — a subscription chained after a subscription
    /// that is no longer the latest taker — aborts instead of
    /// consuming the next chunk into a promise nobody awaits, and the
    /// abort itself consumes nothing.
    #[tokio::test]
    async fn late_pileup_is_superseded_and_consumes_nothing() {
        let (process, stdout) = retained_pipe();
        stdout.try_send(Bytes::from("chunk-1\n")).unwrap();
        assert!(
            matches!(poll_read(&process, 7, 0, 1), Poll::Ready(_)),
            "first poll consumes"
        );
        let second = read_bytes(poll_read(&process, 7, 1, 2));
        assert_eq!(second, Bytes::from("chunk-1\n"));
        let stale = poll_read(&process, 7, 1, 3);
        assert!(
            matches!(stale, Poll::Ready(ExecRead::Superseded)),
            "stale chain aborts"
        );
        stdout.try_send(Bytes::from("chunk-2\n")).unwrap();
        let fresh = read_bytes(poll_read(&process, 8, 0, 4));
        assert_eq!(fresh, Bytes::from("chunk-2\n"));
    }

    /// A fresh lease (the next pull) ignores a stale stash and reads
    /// the channel.
    #[tokio::test]
    async fn fresh_lease_reads_past_a_stale_stash() {
        let (process, stdout) = retained_pipe();
        stdout.try_send(Bytes::from("chunk-1\n")).unwrap();
        let first = read_bytes(poll_read(&process, 7, 0, 1));
        assert_eq!(first, Bytes::from("chunk-1\n"));
        stdout.try_send(Bytes::from("chunk-2\n")).unwrap();
        let fresh = read_bytes(poll_read(&process, 8, 0, 2));
        assert_eq!(fresh, Bytes::from("chunk-2\n"));
    }

    /// End of stream reads empty, repeatedly.
    #[tokio::test]
    async fn eof_reads_empty() {
        let (process, _stdout) = retained_pipe();
        drop(_stdout);
        let end = read_bytes(poll_read(&process, 7, 0, 1));
        assert!(end.is_empty());
        let again = read_bytes(poll_read(&process, 8, 0, 2));
        assert!(again.is_empty());
    }
}

#[cfg(test)]
mod control_timeout_tests {
    use super::kill_tests::ensure_domain;
    use super::*;
    use std::os::unix::net::UnixListener;

    /// A daemon that accepts and never answers: holds every
    /// connection, reads nothing, answers nothing. Dropping a
    /// connection would fail the call with EOF instead of hanging it.
    fn silent_daemon() -> (tempfile::TempDir, PathBuf) {
        let dir = tempfile::Builder::new()
            .prefix("cello-control-timeout-")
            .tempdir()
            .expect("silent daemon tempdir");
        let socket = dir.path().join("d.sock");
        let listener = UnixListener::bind(&socket).expect("silent daemon bind");
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(stream) = stream else { break };
                std::thread::spawn(move || {
                    let _held = stream;
                    std::thread::park();
                });
            }
        });
        (dir, socket)
    }

    /// A control call against a daemon that accepts and never answers
    /// fails with the control error instead of hanging: the bound, not
    /// the daemon, ends the call. The injected bound is milliseconds,
    /// so the test never waits out the production one.
    #[tokio::test]
    async fn control_call_times_out_on_a_silent_daemon() {
        ensure_domain();
        let (_dir, socket) = silent_daemon();
        let docker = Docker::new(&socket);
        let Err(error) = docker
            .call_control_with_timeout(
                "POST",
                "/containers/n/kill?signal=15",
                None,
                "signal container",
                Duration::from_millis(50),
            )
            .await
        else {
            panic!("a silent daemon must fail the control call");
        };
        assert_eq!(
            error.to_string(),
            "container engine did not answer signal container within 50ms"
        );
    }

    /// N3: a lifecycle call against the silent daemon fails the same
    /// way through its own entry point: the tier routes through the
    /// shared timeout, not around it.
    #[tokio::test]
    async fn lifecycle_call_times_out_on_a_silent_daemon() {
        ensure_domain();
        let (_dir, socket) = silent_daemon();
        let docker = Docker::new(&socket);
        let Err(error) = docker
            .call_lifecycle_with_timeout(
                "POST",
                "/containers/n/start",
                None,
                "start container",
                Duration::from_millis(50),
            )
            .await
        else {
            panic!("a silent daemon must fail the lifecycle call");
        };
        assert_eq!(
            error.to_string(),
            "container engine did not answer start container within 50ms"
        );
    }
}

#[cfg(test)]
mod lifecycle_tests {
    use super::kill_tests::{ensure_domain, read_request, respond};
    use super::*;
    use std::os::unix::net::{UnixListener, UnixStream};

    /// A scripted Engine API over a unix socket: answers the create,
    /// then fails the start, and records every call in order.
    /// Synchronous std threads only (no second runtime): the engine
    /// under test is the only async party.
    struct StartFailingDaemon {
        _dir: tempfile::TempDir,
        socket: PathBuf,
        calls: Arc<Mutex<Vec<String>>>,
    }

    impl StartFailingDaemon {
        fn start(name: &str) -> Self {
            let dir = tempfile::Builder::new()
                .prefix("cello-start-failing-")
                .tempdir()
                .expect("mock daemon tempdir");
            let socket = dir.path().join("d.sock");
            let listener = UnixListener::bind(&socket).expect("mock daemon bind");
            let calls = Arc::new(Mutex::new(Vec::new()));
            let serving = calls.clone();
            let name = name.to_string();
            std::thread::spawn(move || {
                for stream in listener.incoming() {
                    let Ok(stream) = stream else { break };
                    let calls = serving.clone();
                    let name = name.clone();
                    std::thread::spawn(move || serve(stream, calls, &name));
                }
            });
            Self {
                _dir: dir,
                socket,
                calls,
            }
        }
    }

    fn serve(stream: UnixStream, calls: Arc<Mutex<Vec<String>>>, name: &str) {
        let (method, path, _, _) = read_request(&stream);
        calls.lock().unwrap().push(format!("{method} {path}"));
        let mut stream = stream;
        if method == "POST" && path == format!("/containers/create?name={name}") {
            respond(
                &mut stream,
                "201 Created",
                json!({ "Id": "n1deadbeef", "Warnings": [] })
                    .to_string()
                    .as_bytes(),
            );
            return;
        }
        if method == "POST" && path == format!("/containers/{name}/start") {
            respond(
                &mut stream,
                "500 Internal Server Error",
                json!({ "message": "boom" }).to_string().as_bytes(),
            );
            return;
        }
        if method == "DELETE" && path == format!("/containers/{name}?force=true") {
            respond(&mut stream, "204 No Content", b"");
            return;
        }
        respond(
            &mut stream,
            "404 Not Found",
            json!({ "message": format!("mock daemon: no such call {method} {path}") })
                .to_string()
                .as_bytes(),
        );
    }

    fn start_cell(name: &str) -> CellContainer {
        CellContainer {
            scope: "s".into(),
            name: name.to_string(),
            spec: Arc::new(ContainerSpec {
                class_name: "C".into(),
                image: "cello-image:x".into(),
                instance_type: None,
                max_instances: None,
                runtime: None,
            }),
            state: Mutex::new(CellState::default()),
            processes: Mutex::new(Vec::new()),
            exit: watch::channel(None).0,
            started: watch::channel(0).0,
        }
    }

    /// N1: a start that fails after its create force-removes the
    /// container by name, so no untracked container is left while
    /// state says stopped. The fast 500 exercises the same error path
    /// as a timed-out start; the test asserts the exact call order,
    /// ending in the cleanup DELETE.
    #[tokio::test]
    async fn a_start_failed_after_create_removes_the_container() {
        ensure_domain();
        let name = "n1-cell";
        let mock = StartFailingDaemon::start(name);
        let mut images = HashMap::new();
        images.insert(
            "cello-image:x".to_string(),
            Arc::new(tokio::sync::Mutex::new(true)),
        );
        let engine = ContainerEngine {
            engine: EngineKind::Docker,
            runtime: None,
            dns: Vec::new(),
            resolv_conf: None,
            docker: Docker::new(&mock.socket),
            node: "test".to_string(),
            bucket: None,
            images: Mutex::new(images),
            cells: Mutex::new(HashMap::new()),
            networks: tokio::sync::Mutex::new(Some((
                "cello".to_string(),
                "cello-internal".to_string(),
            ))),
            fenced: tokio::sync::Mutex::new(true),
        };
        let cell = start_cell(name);
        let error = engine
            .create_and_start(
                &cell,
                StartParams {
                    entrypoint: None,
                    env: Vec::new(),
                    enable_internet: true,
                    labels: Vec::new(),
                },
            )
            .await
            .expect_err("the start must fail");
        assert!(error.to_string().contains("boom"), "{error:#}");
        assert_eq!(
            *mock.calls.lock().unwrap(),
            vec![
                format!("DELETE /containers/{name}?force=true"),
                format!("POST /containers/create?name={name}"),
                format!("POST /containers/{name}/start"),
                format!("DELETE /containers/{name}?force=true"),
            ]
        );
    }

    /// N4: the retry loops share the lifecycle bound as their
    /// aggregate budget, so a slow-but-answering daemon cannot spin
    /// them for minutes. Both branches, with no waiting and no
    /// domain: the budget is a pure function of two clock stamps.
    #[test]
    fn retry_loops_share_the_lifecycle_bound_as_their_budget() {
        let bound = LIFECYCLE_TIMEOUT.as_micros() as u64;
        assert!(!aggregate_budget_spent(1_000, 1_000));
        assert!(!aggregate_budget_spent(1_000, 1_000 + bound - 1));
        assert!(aggregate_budget_spent(1_000, 1_000 + bound));
        assert!(!aggregate_budget_spent(2_000, 1_000));
    }

    /// N4: the stopped-container logs query tails, so its size bound
    /// is structural rather than coupled to the fence caller.
    #[test]
    fn stopped_container_logs_query_tails() {
        assert_eq!(
            container_logs_path("abc"),
            "/containers/abc/logs?stdout=true&stderr=true&tail=50"
        );
    }
}

/// Real-daemon engine conformance: black-box tests against a live
/// container engine, skipped unless `CELLO_TEST_ENGINE_SOCK` names its
/// socket. The normal gate never sets it; the Docker and Podman CI jobs
/// set it to the rootful daemon socket (Podman 4.9.3 on ubuntu-24.04 and
/// 5.7.0 on ubuntu-26.04), where cello and the daemon share the host.
/// Each test serializes on `SERIAL`: `install_specs` and the fence image
/// are process-global. Every test also matches the requests it sent
/// against the engine manifest (`manifest_conformance`).
#[cfg(test)]
mod real_engine_tests {
    use super::kill_tests::ensure_domain;
    use super::*;

    static SERIAL: std::sync::Mutex<()> = std::sync::Mutex::new(());

    static TREE_SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

    /// A unique per-test tag for the tree's pidfiles: the files live in
    /// the container, so a retried test must not read a previous run's
    /// pids. No `std::process::id`: the lib bans it outside the
    /// execution boundary.
    fn tree_tag(prefix: &str) -> String {
        format!(
            "{prefix}-{}-{}",
            TREE_SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
            asyncrt::mono_us()
        )
    }

    fn engine_socket() -> Option<PathBuf> {
        std::env::var("CELLO_TEST_ENGINE_SOCK")
            .ok()
            .map(PathBuf::from)
    }

    fn workload_image() -> String {
        std::env::var("CELLO_TEST_IMAGE").unwrap_or_else(|_| "node:26-trixie-slim".to_string())
    }

    /// Connect a fresh engine to the test daemon, bypassing the
    /// process-global `engine()`: these tests must not inherit (or
    /// publish) the ambient node's engine.
    async fn connect_test_engine(node: &str) -> Arc<ContainerEngine> {
        let socket = engine_socket().expect("CELLO_TEST_ENGINE_SOCK names a live engine");
        let data_dir = tempfile::Builder::new()
            .prefix("cello-engine-test-")
            .tempdir()
            .expect("engine test data dir")
            .keep();
        let docker = Docker::new(&socket).with_capture();
        Arc::new(
            ContainerEngine::connect(docker, node.to_string(), None, None, Vec::new(), data_dir)
                .await
                .expect("connect the test engine"),
        )
    }

    /// Match every request this engine sent against the manifest variant
    /// its daemon selects. A manifest entry that stops describing a real
    /// request fails here, in the engine's own lane.
    fn assert_manifest_conformance(
        engine: &Arc<ContainerEngine>,
    ) -> std::collections::HashSet<String> {
        super::manifest_conformance::assert_requests_match(engine, &engine.docker.captured())
    }

    fn test_spec(image: &str) -> ContainerSpec {
        ContainerSpec {
            class_name: "test".to_string(),
            image: image.to_string(),
            instance_type: None,
            max_instances: None,
            runtime: None,
        }
    }

    /// Resolve an image reference to its daemon ID through the compat
    /// `/images/json` list, matching `Names`/`RepoTags` or an ID. The
    /// lane pulls and builds through `CONTAINER_HOST` (the rootful
    /// socket), so the CLI and this client share the root store; a
    /// rootless CLI would fill its own store and this list would come
    /// back empty. The match tolerates an array or an id-keyed object,
    /// and the panic carries the raw body.
    async fn resolve_image_id(docker: &Docker, reference: &str) -> String {
        let images = docker
            .expect_control("GET", "/images/json", None, "list test images")
            .await
            .expect("list the test images")
            .json()
            .expect("image list JSON");
        let entries: Vec<&Value> = match &images {
            Value::Array(entries) => entries.iter().collect(),
            Value::Object(entries) => entries.values().collect(),
            _ => Vec::new(),
        };
        let mut held = Vec::new();
        for entry in entries {
            let id = entry.get("Id").and_then(Value::as_str).unwrap_or("?");
            let mut tags: Vec<&str> = entry
                .get("RepoTags")
                .and_then(Value::as_array)
                .map(|tags| tags.iter().filter_map(Value::as_str).collect())
                .unwrap_or_default();
            tags.extend(
                entry
                    .get("Names")
                    .and_then(Value::as_array)
                    .map(|tags| tags.iter().filter_map(Value::as_str))
                    .into_iter()
                    .flatten(),
            );
            held.push(format!("{id} {tags:?}"));
            if id == reference
                || id.strip_prefix("sha256:") == Some(reference)
                || tags.contains(&reference)
            {
                return id.to_string();
            }
        }
        let body = serde_json::to_string(&images).unwrap_or_default();
        panic!(
            "test image {reference} is not in the daemon; it holds:\n{}\nraw (500): {}",
            held.join("\n"),
            body.chars().take(500).collect::<String>()
        );
    }

    /// Start one workload container running `entrypoint`, returning its
    /// cell. The entrypoint must keep the container alive.
    async fn start_workload(
        engine: &Arc<ContainerEngine>,
        scope: &str,
        entrypoint: Vec<String>,
        enable_internet: bool,
    ) -> Arc<CellContainer> {
        let cell = engine
            .attach(scope, "test")
            .await
            .expect("attach the test cell");
        let run = cell.begin_run();
        engine
            .start(
                &cell,
                run,
                StartParams {
                    entrypoint: Some(entrypoint),
                    env: Vec::new(),
                    enable_internet,
                    labels: Vec::new(),
                },
            )
            .await
            .expect("start the test container");
        cell
    }

    /// The container's bridge address, from the daemon's inspect (the
    /// same document `address_of` reads on Linux).
    async fn container_ip(engine: &ContainerEngine, cell: &CellContainer) -> String {
        let info = engine
            .docker
            .expect_control(
                "GET",
                &format!("/containers/{}/json", cell.name),
                None,
                "inspect test container",
            )
            .await
            .expect("inspect the test container")
            .json()
            .expect("inspect JSON");
        info.pointer("/NetworkSettings/Networks")
            .and_then(Value::as_object)
            .and_then(|networks| networks.values().next())
            .and_then(|network| network.get("IPAddress"))
            .and_then(Value::as_str)
            .filter(|ip| !ip.is_empty())
            .expect("the test container has a bridge address")
            .to_string()
    }

    /// Run `cmd` in `cell` and wait for its exit, polling the daemon
    /// past `ExecProcess::wait`'s short budget: negative probes (a
    /// connection the fence must refuse) outlive it by design.
    async fn exec_exit(
        engine: &Arc<ContainerEngine>,
        cell: &Arc<CellContainer>,
        cmd: Vec<String>,
        deadline: Duration,
    ) -> i64 {
        let proc = engine
            .exec(
                cell,
                ExecParams {
                    cmd,
                    env: Vec::new(),
                    cwd: None,
                    user: None,
                    combined: false,
                    pty: false,
                    cols: None,
                    rows: None,
                },
            )
            .await
            .expect("exec the test probe");
        let started = asyncrt::mono_us();
        loop {
            let info = proc
                .docker
                .expect_control(
                    "GET",
                    &format!("/exec/{}/json", proc.exec_id),
                    None,
                    "inspect test exec",
                )
                .await
                .expect("inspect the test exec")
                .json()
                .expect("exec inspect JSON");
            if !info.get("Running").and_then(Value::as_bool).unwrap_or(true) {
                return info
                    .get("ExitCode")
                    .and_then(Value::as_i64)
                    .expect("a finished exec reports its exit code");
            }
            if asyncrt::mono_us() - started > deadline.as_micros() as u64 {
                panic!("test probe did not exit within {deadline:?}");
            }
            asyncrt::sleep(Duration::from_millis(200)).await;
        }
    }

    fn node_probe(url: &str) -> Vec<String> {
        vec![
            "node".to_string(),
            "-e".to_string(),
            format!(
                "fetch({url:?},{{redirect:\"manual\",signal:AbortSignal.timeout(4000)}})\
                 .then(()=>process.exit(0),()=>process.exit(7))"
            ),
        ]
    }

    /// Dump the installed bridge table through nftables and pin its
    /// shape: the `meta ibrname` drop over both cello bridges. Runs
    /// `sudo -n nft` (the lane has passwordless sudo); a missing table
    /// or binary fails loudly instead of silently skipping, so the
    /// neighbour leg below cannot pass on an unfenced host.
    fn assert_bridge_table() {
        let output = std::process::Command::new("sudo")
            .args(["-n", "nft", "list", "table", "bridge", "cello"])
            .output()
            .expect("nft must run to prove the bridge table");
        assert!(
            output.status.success(),
            "the bridge fence table is installed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let table = String::from_utf8_lossy(&output.stdout);
        for want in [
            "type filter hook forward",
            r#"meta ibrname { "cello0", "cello1" } drop"#,
        ] {
            assert!(table.contains(want), "bridge table lacks {want}: {table}");
        }
    }

    /// Podman networks skip Docker's ICC option (Podman warns on it on
    /// every version probed and maps it onto netavark `isolate`
    /// version-dependently), keep the fence's bridge names, and still
    /// pass traffic: a container reaches the public Internet by address,
    /// but not its neighbour. Fresh bridges are kept across connects
    /// (the daemon's network ID is stable), not recreated — the compat
    /// inspect hides the bridge name on Podman, so freshness reads the
    /// native inspect. The neighbour block holds on every host through
    /// the bridge-family fence table (asserted below), which the inet
    /// forward chain cannot replace for L2-switched traffic. On Docker
    /// the same test pins the ICC option and the bridge's own isolation.
    /// Fails on origin/main under Podman: the scratch create warns, the
    /// neighbour stays reachable, and the bridge is recreated; passes
    /// with the fix.
    #[tokio::test]
    async fn real_engine_networks_egress_and_isolation() {
        let Some(_) = engine_socket() else { return };
        ensure_domain();
        let engine = connect_test_engine("cello-engine-test-net").await;
        // Resolve references to IDs (see `resolve_image_id`): installs
        // and starts below must not depend on the compat router's name
        // handling.
        let image = resolve_image_id(&engine.docker, &workload_image()).await;
        let fence_image = resolve_image_id(
            &engine.docker,
            &std::env::var("CELLO_TEST_FENCE_IMAGE")
                .expect("CELLO_TEST_FENCE_IMAGE names the prebuilt fence image"),
        )
        .await;
        // The specs and fence image are process-global: serialize only
        // their install, which touches no await.
        {
            let _serial = SERIAL.lock().unwrap();
            install_specs(vec![test_spec(&image)], Some(fence_image));
        }
        let kind = engine.docker.engine_kind().await;
        engine.ensure_fence().await.expect("the fence installs");
        assert_bridge_table();

        // The create shape, read back from the daemon. Docker keeps the
        // ICC and bridge-name options; on Podman the compat inspect hides
        // everything the daemon consumed, so the shape is pinned two ways:
        // the compat inspect still shows Docker's ICC, and a scratch
        // create with the production body must come back warning-free —
        // Podman warns on the ICC option on every version probed (4.9
        // maps it onto netavark `isolate`, 6.x ignores it), so a warning
        // here means the Docker-only option leaked to Podman. Fails on
        // origin/main under Podman; passes with the fix.
        for (name, bridge) in [("cello", OPEN_BRIDGE), ("cello-internal", INTERNAL_BRIDGE)] {
            let network = engine
                .docker
                .expect_control(
                    "GET",
                    &format!("/networks/{name}"),
                    None,
                    "inspect test network",
                )
                .await
                .expect("inspect the test network")
                .json()
                .expect("network JSON");
            let options = network
                .get("Options")
                .and_then(Value::as_object)
                .cloned()
                .unwrap_or_default();
            if kind == EngineKind::Docker {
                assert_eq!(
                    options.get(ICC_OPTION).and_then(Value::as_str),
                    Some("false"),
                    "Docker keeps ICC isolation: {name}"
                );
                assert_eq!(
                    options.get(BRIDGE_NAME_OPTION).and_then(Value::as_str),
                    Some(bridge),
                    "{name}"
                );
            }
        }
        {
            let probe = "cello-probe";
            let _ = engine
                .docker
                .call_control(
                    "DELETE",
                    &format!("/networks/{probe}"),
                    None,
                    "remove stale probe network",
                )
                .await;
            let created = engine
                .docker
                .expect_control(
                    "POST",
                    "/networks/create",
                    Some(network_create_body(probe, false, "cello-probe-0", kind)),
                    "create probe network",
                )
                .await
                .expect("create the probe network")
                .json()
                .expect("network JSON");
            assert!(
                created
                    .get("Warning")
                    .and_then(Value::as_str)
                    .is_none_or(|warning| warning.is_empty()),
                "the production create body warns on this engine: {}",
                created.get("Warning").unwrap_or(&Value::Null)
            );
            engine
                .docker
                .call_control(
                    "DELETE",
                    &format!("/networks/{probe}"),
                    None,
                    "remove probe network",
                )
                .await
                .ok();
        }
        // Podman names the host bridge out of compat's sight: the libpod
        // endpoint reports it. The fence's `iifname` match needs exactly
        // these names; a Podman that stops honoring the bridge-name
        // option must fail loudly here instead of running unfenced.
        if kind == EngineKind::Podman {
            for (name, bridge) in [("cello", OPEN_BRIDGE), ("cello-internal", INTERNAL_BRIDGE)] {
                let network = engine
                    .docker
                    .expect_control(
                        "GET",
                        &format!("/v4.0.0/libpod/networks/{name}/json"),
                        None,
                        "inspect test network",
                    )
                    .await
                    .expect("libpod inspect the test network")
                    .json()
                    .expect("network JSON");
                assert_eq!(
                    network.get("network_interface").and_then(Value::as_str),
                    Some(bridge),
                    "the fence matches on this interface name: {name}"
                );
            }
        }

        // Fresh bridges are kept, not recreated: record the daemon's
        // network ID, drop the cached names, and re-run. A recreate
        // mints a new ID — on Podman 4.9.3 the compat inspect hides the
        // bridge-name option, so a compat-only freshness check recreates
        // every connect.
        let network_id = async |name: &str| {
            engine
                .docker
                .expect_control(
                    "GET",
                    &format!("/networks/{name}"),
                    None,
                    "inspect test network",
                )
                .await
                .expect("inspect the test network")
                .json()
                .expect("network JSON")
                .get("Id")
                .and_then(Value::as_str)
                .expect("network ID")
                .to_string()
        };
        let cello_before = network_id("cello").await;
        *engine.networks.lock().await = None;
        engine.networks().await.expect("networks stay");
        assert_eq!(
            network_id("cello").await,
            cello_before,
            "a fresh bridge is kept, not recreated"
        );

        let server = start_workload(
            &engine,
            "net-server",
            vec![
                "node".to_string(),
                "-e".to_string(),
                "require(\"http\").createServer((q,r)=>{r.end(\"ok\")}).listen(8080,\"0.0.0.0\")"
                    .to_string(),
            ],
            true,
        )
        .await;
        let client = start_workload(
            &engine,
            "net-client",
            vec!["sleep".to_string(), "300".to_string()],
            true,
        )
        .await;
        let server_ip = container_ip(&engine, &server).await;
        // The server is up: probe it from inside itself (loopback), since
        // the test host may not route the bridge (a remote daemon) while
        // the client's later failure must prove isolation, not a slow
        // start.
        let serving = asyncrt::mono_us();
        loop {
            let up = exec_exit(
                &engine,
                &server,
                node_probe("http://127.0.0.1:8080/"),
                Duration::from_secs(30),
            )
            .await;
            if up == 0 {
                break;
            }
            if asyncrt::mono_us() - serving > Duration::from_secs(60).as_micros() as u64 {
                panic!("the test server never answered on loopback :8080");
            }
            asyncrt::sleep(Duration::from_millis(500)).await;
        }
        let egress = exec_exit(
            &engine,
            &client,
            node_probe("http://1.1.1.1/"),
            Duration::from_secs(60),
        )
        .await;
        assert_eq!(
            egress, 0,
            "the client reaches the public Internet by address"
        );
        // Isolation: the neighbour's listener is unreachable.
        let isolated = exec_exit(
            &engine,
            &client,
            node_probe(&format!("http://{server_ip}:8080/")),
            Duration::from_secs(60),
        )
        .await;
        assert_eq!(
            isolated, 7,
            "a container cannot reach its neighbour ({server_ip}:8080)"
        );
        engine
            .destroy(&server)
            .await
            .expect("remove the test server");
        engine
            .destroy(&client)
            .await
            .expect("remove the test client");
        assert_manifest_conformance(&engine);
    }
    /// Podman serves container DNS from the netavark gateway, which the
    /// fence used to reject: a fenced container on Podman failed every
    /// lookup with `EAI_AGAIN` while still reaching the Internet by
    /// address. Docker never crosses the fence (`127.0.0.11` answers
    /// inside the container netns). The Podman fence admits gateway `:53`
    /// udp+tcp, so a fenced container resolves a public name and
    /// completes an HTTPS fetch, while every other host port stays
    /// closed. Fails on origin/main — and on the podman-net base without
    /// this fix — under Podman; passes with it. On Docker it passes
    /// before and after.
    #[tokio::test]
    async fn real_engine_dns_and_https_fetch_from_fenced_container() {
        let Some(_) = engine_socket() else {
            return;
        };
        ensure_domain();
        let engine = connect_test_engine("cello-engine-test-dns").await;
        // Resolve references to IDs (see `resolve_image_id`): installs
        // and starts below must not depend on the compat router's name
        // handling.
        let image = resolve_image_id(&engine.docker, &workload_image()).await;
        let fence_image = resolve_image_id(
            &engine.docker,
            &std::env::var("CELLO_TEST_FENCE_IMAGE")
                .expect("CELLO_TEST_FENCE_IMAGE names the prebuilt fence image"),
        )
        .await;
        // The specs and fence image are process-global: serialize only
        // their install, which touches no await.
        {
            let _serial = SERIAL.lock().unwrap();
            install_specs(vec![test_spec(&image)], Some(fence_image));
        }
        engine.ensure_fence().await.expect("the fence installs");
        let client = start_workload(
            &engine,
            "dns-client",
            vec!["sleep".to_string(), "300".to_string()],
            true,
        )
        .await;
        // A public name resolves: on the unfixed Podman fence this fails
        // with EAI_AGAIN (exit 10).
        let resolved = exec_exit(
            &engine,
            &client,
            vec![
                "node".to_string(),
                "-e".to_string(),
                "require(\"dns\").promises.lookup(\"example.com\")\
                 .then(()=>process.exit(0),()=>process.exit(10))"
                    .to_string(),
            ],
            Duration::from_secs(60),
        )
        .await;
        assert_eq!(resolved, 0, "a fenced container resolves a public name");
        // An HTTPS fetch to that name completes.
        let fetched = exec_exit(
            &engine,
            &client,
            vec![
                "node".to_string(),
                "-e".to_string(),
                "fetch(\"https://example.com/\",{signal:AbortSignal.timeout(20000)})\
                 .then(async r=>{const b=await r.text();\
                 process.exit(r.status===200&&b.includes(\"Example Domain\")?0:12)},\
                 ()=>process.exit(10))"
                    .to_string(),
            ],
            Duration::from_secs(90),
        )
        .await;
        assert_eq!(
            fetched, 0,
            "a fenced container completes an HTTPS fetch by name"
        );
        // Every other host port stays closed: the resolver's own address
        // on a non-DNS port must refuse fast through the fence reject.
        let refused = exec_exit(
            &engine,
            &client,
            vec![
                "node".to_string(),
                "-e".to_string(),
                "const fs=require(\"fs\");\
                 const line=fs.readFileSync(\"/etc/resolv.conf\",\"utf8\").split(\"\\n\")\
                 .map(function(l){return l.trim()})\
                 .filter(function(l){return l.indexOf(\"nameserver\")===0})[0];\
                 if(!line){process.exit(13)}\
                 fetch(\"http://\"+line.split(/\\s+/)[1]+\":81/\",\
                 {signal:AbortSignal.timeout(4000)})\
                 .then(function(){process.exit(11)},function(){process.exit(0)})"
                    .to_string(),
            ],
            Duration::from_secs(60),
        )
        .await;
        assert_eq!(
            refused, 0,
            "a non-DNS host port stays closed to the container"
        );
        engine
            .destroy(&client)
            .await
            .expect("remove the test client");
        assert_manifest_conformance(&engine);
    }

    /// One workload container running `sleep`, with a caller-chosen scope
    /// so parallel lanes never share a container name.
    async fn start_sleeper(engine: &Arc<ContainerEngine>, scope: &str) -> Arc<CellContainer> {
        start_workload(
            engine,
            scope,
            vec!["sleep".to_string(), "300".to_string()],
            true,
        )
        .await
    }

    /// Start a process tree (a shell, a child shell, and its `sleep`),
    /// each recording its pid under `tag`, and poll the alive probe
    /// until every pid answers: the wait below is only meaningful once
    /// the tree exists, and the alive reading proves the dead reading
    /// afterwards is not vacuous.
    async fn start_tree(
        engine: &Arc<ContainerEngine>,
        cell: &Arc<CellContainer>,
        tag: &str,
    ) -> Arc<ExecProcess> {
        // `wait $!` (not bare `wait`, which returns 0 once the children
        // are gone): the leader propagates the child's signal death, so
        // a fully signaled tree reports 137/143 instead of racing to 0
        // when a leaves-first kill reaches the leader last.
        let tree = format!(
            "echo $$ >/tmp/{tag}.main; sh -c 'echo $$ >/tmp/{tag}.child; exec sleep 300' & wait $!"
        );
        let proc = engine
            .exec(
                cell,
                ExecParams {
                    cmd: vec!["sh".to_string(), "-c".to_string(), tree],
                    env: Vec::new(),
                    cwd: None,
                    user: None,
                    combined: false,
                    pty: false,
                    cols: None,
                    rows: None,
                },
            )
            .await
            .expect("exec the test tree");
        let alive = format!(
            "for f in /tmp/{tag}.main /tmp/{tag}.child; do kill -0 $(cat $f) 2>/dev/null || exit 0; done; exit 1"
        );
        let started = asyncrt::mono_us();
        loop {
            // `kill -0` needs no ptrace read, so an AppArmor profile that
            // blinds `/proc` cannot fake this: exit 1 means every pid in
            // the tree is really alive.
            if exec_exit(
                engine,
                cell,
                vec!["sh".to_string(), "-c".to_string(), alive.clone()],
                Duration::from_secs(15),
            )
            .await
                == 1
            {
                return proc;
            }
            if asyncrt::mono_us() - started > Duration::from_secs(15).as_micros() as u64 {
                panic!("the test tree never came alive");
            }
            asyncrt::sleep(Duration::from_millis(200)).await;
        }
    }

    /// Poll the dead probe until no recorded pid answers, and fail past
    /// the deadline: a kill that leaves descendants is the hang this
    /// replaces, so the bound is the assertion.
    async fn await_tree_dead(engine: &Arc<ContainerEngine>, cell: &Arc<CellContainer>, tag: &str) {
        let dead = format!(
            "for f in /tmp/{tag}.main /tmp/{tag}.child; do kill -0 $(cat $f) 2>/dev/null && exit 1; done; exit 0"
        );
        let started = asyncrt::mono_us();
        loop {
            if exec_exit(
                engine,
                cell,
                vec!["sh".to_string(), "-c".to_string(), dead.clone()],
                Duration::from_secs(15),
            )
            .await
                == 0
            {
                return;
            }
            if asyncrt::mono_us() - started > Duration::from_secs(15).as_micros() as u64 {
                panic!("the test tree survived its kill");
            }
            asyncrt::sleep(Duration::from_millis(200)).await;
        }
    }

    /// Kill the tree and check the container itself is untouched.
    async fn await_tree_exit_and_spare_container(
        engine: &Arc<ContainerEngine>,
        cell: &Arc<CellContainer>,
        proc: &Arc<ExecProcess>,
        signal: u32,
        exit: i64,
    ) {
        proc.kill(signal).await.expect("kill the test tree");
        assert_eq!(
            proc.wait().await.expect("the tree reports its exit"),
            exit,
            "the whole tree dies to signal {signal}"
        );
        let info = engine
            .docker
            .expect_control(
                "GET",
                &format!("/containers/{}/json", cell.name),
                None,
                "inspect test container",
            )
            .await
            .expect("inspect the test container")
            .json()
            .expect("container JSON");
        assert_eq!(
            info["State"]["Running"],
            json!(true),
            "the kill must not touch the container"
        );
    }

    /// SIGKILL settles a process tree within seconds with no surviving
    /// descendants, on an engine whose AppArmor profile blinds the old
    /// `/proc` environ scan. Fails on the scan: the kill matches nothing,
    /// `wait` never settles, and the descendants stay alive.
    #[tokio::test]
    async fn real_engine_kill_settles_a_process_tree() {
        let Some(_) = engine_socket() else { return };
        // The shared test runtime must install its host handle before the
        // engine connects (connect writes the resolv.conf through asyncrt).
        ensure_domain();
        let engine = connect_test_engine("cello-engine-test-kill").await;
        let image = resolve_image_id(&engine.docker, &workload_image()).await;
        let fence_image = resolve_image_id(
            &engine.docker,
            &std::env::var("CELLO_TEST_FENCE_IMAGE")
                .expect("CELLO_TEST_FENCE_IMAGE names the prebuilt fence image"),
        )
        .await;
        {
            let _serial = SERIAL.lock().unwrap();
            install_specs(vec![test_spec(&image)], Some(fence_image));
        }
        let tag = tree_tag("cello-kill");
        let cell = start_sleeper(&engine, &format!("kill-tree-{tag}")).await;
        let proc = start_tree(&engine, &cell, &tag).await;
        await_tree_exit_and_spare_container(&engine, &cell, &proc, 9, 137).await;
        await_tree_dead(&engine, &cell, &tag).await;
        engine.destroy(&cell).await.expect("remove the test cell");
        assert_manifest_conformance(&engine);
    }

    /// The same tree through the abort signal: SIGTERM settles it with no
    /// surviving descendants. The abort dispatch lands the same kill, so
    /// the scan-blind engine hangs it the same way.
    #[tokio::test]
    async fn real_engine_abort_settles_a_process_tree() {
        let Some(_) = engine_socket() else { return };
        // The shared test runtime must install its host handle before the
        // engine connects (connect writes the resolv.conf through asyncrt).
        ensure_domain();
        let engine = connect_test_engine("cello-engine-test-abort").await;
        let image = resolve_image_id(&engine.docker, &workload_image()).await;
        let fence_image = resolve_image_id(
            &engine.docker,
            &std::env::var("CELLO_TEST_FENCE_IMAGE")
                .expect("CELLO_TEST_FENCE_IMAGE names the prebuilt fence image"),
        )
        .await;
        {
            let _serial = SERIAL.lock().unwrap();
            install_specs(vec![test_spec(&image)], Some(fence_image));
        }
        let tag = tree_tag("cello-abort");
        let cell = start_sleeper(&engine, &format!("abort-tree-{tag}")).await;
        let proc = start_tree(&engine, &cell, &tag).await;
        await_tree_exit_and_spare_container(&engine, &cell, &proc, 15, 143).await;
        await_tree_dead(&engine, &cell, &tag).await;
        engine.destroy(&cell).await.expect("remove the test cell");
        assert_manifest_conformance(&engine);
    }

    /// The request shapes a plain lifecycle drives, matched against the
    /// manifest: a PTY exec (hijacked start, inspect, resize), a kill
    /// exec, a plain signal, and the destroy kill/remove. The four tests
    /// above cover the fence, networks, DNS and process-tree paths; this
    /// one covers the remaining documented calls, so the lane proves the
    /// manifest against live traffic on both engines.
    #[tokio::test]
    async fn real_engine_requests_match_the_manifest() {
        let Some(_) = engine_socket() else { return };
        ensure_domain();
        let engine = connect_test_engine("cello-engine-test-manifest").await;
        let image = resolve_image_id(&engine.docker, &workload_image()).await;
        let fence_image = resolve_image_id(
            &engine.docker,
            &std::env::var("CELLO_TEST_FENCE_IMAGE")
                .expect("CELLO_TEST_FENCE_IMAGE names the prebuilt fence image"),
        )
        .await;
        {
            let _serial = SERIAL.lock().unwrap();
            install_specs(vec![test_spec(&image)], Some(fence_image));
        }
        engine.ensure_fence().await.expect("the fence installs");
        let cell = start_sleeper(&engine, "manifest-tree").await;
        let proc = engine
            .exec(
                &cell,
                ExecParams {
                    cmd: vec!["sleep".to_string(), "300".to_string()],
                    env: Vec::new(),
                    cwd: None,
                    user: None,
                    combined: false,
                    pty: true,
                    cols: Some(80),
                    rows: Some(24),
                },
            )
            .await
            .expect("exec a PTY sleeper");
        proc.resize(100, 40).await.expect("resize the PTY exec");
        proc.kill(9).await.expect("kill the PTY exec");
        assert_eq!(
            proc.wait().await.expect("the PTY exec reports its exit"),
            137,
            "the kill settles the PTY exec"
        );
        engine
            .signal(&cell, 15)
            .await
            .expect("signal the container");
        engine.destroy(&cell).await.expect("remove the test cell");

        let matched = assert_manifest_conformance(&engine);
        let prefixes: &[&str] = match engine.engine {
            EngineKind::Docker => &["docker"],
            EngineKind::Podman => &["podman", "podman+apparmor"],
        };
        for entry in [
            "detect-engine-version",
            "reap-list-containers",
            "inspect-image",
            "inspect-network",
            "inspect-network-libpod",
            "create-fence-container",
            "start-container",
            "wait-container",
            "container-logs",
            "create-workload-container",
            "inspect-container",
            "create-exec",
            "start-exec-stream",
            "inspect-exec",
            "resize-exec",
            "start-kill-exec",
            "signal-container",
            "kill-container",
        ] {
            // One of the two documented network-inspect paths belongs to
            // the other engine variant; require the pair's engine-specific
            // member, not both.
            let required = match (engine.engine, entry) {
                (EngineKind::Docker, "inspect-network-libpod") => continue,
                (EngineKind::Podman, "inspect-network") => continue,
                _ => entry,
            };
            assert!(
                prefixes
                    .iter()
                    .any(|prefix| matched.contains(&format!("{prefix}:{required}"))),
                "the {} lane did not exercise {required}: {matched:?}",
                match engine.engine {
                    EngineKind::Docker => "Docker",
                    EngineKind::Podman => "Podman",
                }
            );
        }
    }
}

/// Manifest conformance for requests on the wire: the `real_engine_*`
/// lanes capture every request the node sends the daemon (see
/// [`Docker::with_capture`]) and match it against the engine manifest the
/// node publishes. The drift test in `container_engine_manifest` proves
/// the generator equals the committed file; this proves the committed
/// entries still describe what the runtime actually sends, on each engine
/// variant, so a manifest that misdescribes a request cannot merge green.
#[cfg(test)]
mod manifest_conformance {
    use super::*;
    use crate::docker::CapturedRequest;
    use serde_json::Value;
    use std::collections::HashSet;

    /// Requests only the test harness sends. `resolve_image_id` lists the
    /// daemon's images through `GET /images/json` (the reference page
    /// documents that probe as absent from production); the networks test
    /// creates and removes a synthetic `cello-probe` bridge to pin the
    /// create shape, and on Podman it reads the compat inspect directly
    /// (production Podman reads the libpod endpoint).
    fn test_only(engine: EngineKind, request: &CapturedRequest) -> bool {
        match (request.method.as_str(), request.path.as_str()) {
            ("GET", "/images/json") | ("DELETE", "/networks/cello-probe") => true,
            ("POST", "/networks/create") => {
                serde_json::from_slice::<Value>(&request.body)
                    .ok()
                    .and_then(|body| body["Name"].as_str().map(str::to_string))
                    .as_deref()
                    == Some("cello-probe")
            }
            ("GET", "/networks/cello" | "/networks/cello-internal") => engine == EngineKind::Podman,
            _ => false,
        }
    }

    /// Match every captured request against the engine's manifest
    /// variants and return the entry names that answered. Panics on any
    /// request no entry describes.
    pub(super) fn assert_requests_match(
        engine: &ContainerEngine,
        captured: &[CapturedRequest],
    ) -> HashSet<String> {
        let manifest = engine_manifest::manifest();
        // A Podman host selects one of two manifest variants per operation:
        // the fence shape follows the node kernel hint, while the workload
        // profile follows the fence's host-side verdict, so a workload that
        // drops `apparmor=cello-default` on an enforcing host must not fall
        // back to the plain variant and pass.
        let fence_apparmor = engine.engine == EngineKind::Podman
            && fence_loads_apparmor_profile(engine.engine, node_kernel_enforces_apparmor());
        let workload_apparmor = engine.engine == EngineKind::Podman && host_apparmor_reported();
        let mut matched = HashSet::new();
        let mut failures = Vec::new();
        for request in captured {
            if test_only(engine.engine, request) {
                continue;
            }
            let variant_name =
                variant_for(engine.engine, request, fence_apparmor, workload_apparmor);
            let variant = &manifest["variants"][variant_name];
            let hit = variant["requests"].as_array().and_then(|entries| {
                entries.iter().find_map(|entry| {
                    request_matches(entry, variant, &engine.node, request).then(|| {
                        format!("{variant_name}:{}", entry["name"].as_str().unwrap_or("?"))
                    })
                })
            });
            match hit {
                Some(name) => {
                    matched.insert(name);
                }
                None => failures.push(format!(
                    "{} {}\n    body: {}",
                    request.method,
                    request.path,
                    String::from_utf8_lossy(&request.body)
                        .chars()
                        .take(400)
                        .collect::<String>()
                )),
            }
        }
        assert!(
            failures.is_empty(),
            "captured engine requests not described by the manifest:\n{}",
            failures.join("\n")
        );
        matched
    }

    /// The manifest variant this request must match: one per Podman host
    /// shape, selected by the same verdicts the runtime used, never either
    /// variant opportunistically.
    fn variant_for(
        engine: EngineKind,
        request: &CapturedRequest,
        fence_apparmor: bool,
        workload_apparmor: bool,
    ) -> &'static str {
        if engine == EngineKind::Docker {
            return "docker";
        }
        let fence_create = request.method == "POST"
            && request.path.split('?').next() == Some("/containers/create")
            && serde_json::from_slice::<Value>(&request.body)
                .ok()
                .is_some_and(|body| body["Labels"]["cello.fence"] == json!("1"));
        let apparmor = if fence_create {
            fence_apparmor
        } else {
            workload_apparmor
        };
        if apparmor {
            "podman+apparmor"
        } else {
            "podman"
        }
    }

    fn request_matches(
        entry: &Value,
        variant: &Value,
        node: &str,
        request: &CapturedRequest,
    ) -> bool {
        if entry["method"].as_str() != Some(request.method.as_str()) {
            return false;
        }
        let (path, query) = request
            .path
            .split_once('?')
            .unwrap_or((request.path.as_str(), ""));
        path_matches(entry, variant, path)
            && query_matches(entry, variant, query)
            && body_matches(entry, variant, node, request)
    }

    fn path_matches(entry: &Value, variant: &Value, path: &str) -> bool {
        let Some(template) = entry["path_template"].as_str() else {
            return false;
        };
        let template: Vec<&str> = template.split('/').collect();
        let actual: Vec<&str> = path.split('/').collect();
        template.len() == actual.len()
            && template
                .iter()
                .zip(&actual)
                .all(|(want, got)| match slot_name(want) {
                    Some(slot) => slot_value_ok(entry, variant, slot, got, false),
                    None => want == got,
                })
    }

    fn query_matches(entry: &Value, variant: &Value, query: &str) -> bool {
        let Some(template) = entry["query_template"].as_str() else {
            return query.is_empty();
        };
        let template = parse_query(template);
        let actual = parse_query(query);
        if template.len() != actual.len() {
            return false;
        }
        template.iter().all(|(key, want)| {
            actual
                .iter()
                .find(|(actual_key, _)| actual_key == key)
                .is_some_and(|(_, got)| match slot_name(want) {
                    Some(slot) => slot_value_ok(entry, variant, slot, got, true),
                    None => want == got,
                })
        })
    }

    fn body_matches(entry: &Value, variant: &Value, node: &str, request: &CapturedRequest) -> bool {
        let body = &entry["body"];
        match body["class"].as_str() {
            Some("none") => request.body.is_empty(),
            Some("octet-stream") => {
                request.content_type.as_deref() == Some("application/x-tar")
                    && !request.body.is_empty()
            }
            Some("security-exact") => security_exact_matches(entry, body, variant, node, request),
            Some("structural") => structural_matches(body, request, node),
            _ => false,
        }
    }

    fn security_exact_matches(
        entry: &Value,
        body: &Value,
        variant: &Value,
        node: &str,
        request: &CapturedRequest,
    ) -> bool {
        let Ok(actual) = serde_json::from_slice::<Value>(&request.body) else {
            return false;
        };
        if let Some(instances) = body["instances"].as_array() {
            return instances.iter().any(|instance| instance["body"] == actual);
        }
        if entry["name"].as_str() == Some("create-fence-container") {
            let Some(template) = body["template"].as_object() else {
                return false;
            };
            let Some(image) = actual["Image"].as_str() else {
                return false;
            };
            let Some(ruleset) = variant["constants"]["installed_payload"]["value"].as_str() else {
                return false;
            };
            let expected = substitute(
                &Value::Object(template.clone()),
                &[("{image}", image), ("{node}", node), ("{ruleset}", ruleset)],
            );
            return expected == actual;
        }
        if let Some(fixed) = body.get("body") {
            // `start-kill-exec` carries the exact JSON body; its only
            // placeholder shape (`Tty`) belongs to the structural entry.
            return *fixed == actual;
        }
        false
    }

    fn structural_matches(body: &Value, request: &CapturedRequest, node: &str) -> bool {
        let Ok(actual) = serde_json::from_slice::<Value>(&request.body) else {
            return false;
        };
        if body.get("fields").is_some() {
            return exec_matches(body, &actual);
        }
        if body.get("body").is_some() {
            return start_exec_matches(&body["body"], &actual);
        }
        if body.get("template").is_some() {
            return workload_matches(body, &actual, node);
        }
        false
    }

    /// Exec creates: the ordinary shape (always fields present) or the
    /// kill shape (the scan script, no env), both from the constructors.
    fn exec_matches(body: &Value, actual: &Value) -> bool {
        let Some(object) = actual.as_object() else {
            return false;
        };
        let normal = field_set_ok(object, &body["fields"]);
        let kill = field_set_ok(object, &body["kill_shape"])
            && actual["Cmd"].as_array().is_some_and(|cmd| {
                cmd.len() == 3
                    && cmd[0] == "sh"
                    && cmd[1] == "-c"
                    && cmd[2].as_str().is_some_and(|script| {
                        script.contains("CELLO_EXEC_ID=") && script.contains("exit $((m == 0))")
                    })
            });
        let shape_ok = actual["AttachStdin"].is_boolean()
            && actual["AttachStdout"].is_boolean()
            && actual["AttachStderr"].is_boolean()
            && actual.get("Tty").is_none_or(Value::is_boolean)
            && actual["Cmd"]
                .as_array()
                .is_some_and(|cmd| !cmd.is_empty() && cmd.iter().all(Value::is_string))
            && actual.get("Env").is_none_or(|env| {
                env.as_array()
                    .is_some_and(|env| env.iter().all(Value::is_string))
            })
            && actual.get("User").is_none_or(Value::is_string)
            && actual.get("WorkingDir").is_none_or(Value::is_string);
        (normal || kill) && shape_ok
    }

    fn field_set_ok(object: &serde_json::Map<String, Value>, fields: &Value) -> bool {
        let always: HashSet<&str> = fields["always"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .collect();
        let conditional: HashSet<&str> = fields["conditional"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .collect();
        object
            .keys()
            .all(|key| always.contains(key.as_str()) || conditional.contains(key.as_str()))
            && always.iter().all(|key| object.contains_key(*key))
    }

    fn start_exec_matches(template: &Value, actual: &Value) -> bool {
        let Some(object) = actual.as_object() else {
            return false;
        };
        let Some(template) = template.as_object() else {
            return false;
        };
        object.len() == template.len()
            && template.iter().all(|(key, want)| {
                let Some(got) = actual.get(key) else {
                    return false;
                };
                match want.as_str() {
                    Some(marker) if marker.starts_with('{') => !got.is_string(),
                    Some(want) => got.as_str() == Some(want),
                    None => got == want,
                }
            })
    }

    /// The workload create: template keys are the allowed top level, the
    /// default env is present, labels name this node, and every resource
    /// value sits inside the manifest's bounds.
    fn workload_matches(body: &Value, actual: &Value, node: &str) -> bool {
        let template = &body["template"];
        let Some(object) = actual.as_object() else {
            return false;
        };
        let Some(allowed) = template.as_object() else {
            return false;
        };
        if !object.keys().all(|key| allowed.contains_key(key)) {
            return false;
        }
        let Some(image) = actual["Image"].as_str() else {
            return false;
        };
        if !image_reference_ok(image) {
            return false;
        }
        let Some(env) = actual["Env"].as_array() else {
            return false;
        };
        let env: Vec<&str> = env.iter().filter_map(Value::as_str).collect();
        if env.len() != actual["Env"].as_array().map_or(0, Vec::len) {
            return false;
        }
        let defaults: Vec<&str> = body["default_env"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .collect();
        if !defaults.iter().all(|entry| env.contains(entry)) {
            return false;
        }
        if !env
            .iter()
            .any(|entry| entry.starts_with("CLOUDFLARE_DURABLE_OBJECT_ID="))
            || env.iter().any(|entry| entry.starts_with("CELLO_EXEC_ID="))
        {
            return false;
        }
        let Some(labels) = actual["Labels"].as_object() else {
            return false;
        };
        if labels.get("cello.node").and_then(Value::as_str) != Some(node)
            || ["cello.cell", "cello.class"].iter().any(|key| {
                labels
                    .get(*key)
                    .and_then(Value::as_str)
                    .is_none_or(str::is_empty)
            })
            || !labels.keys().all(|key| key.starts_with("cello."))
        {
            return false;
        }
        let Some(host) = actual["HostConfig"].as_object() else {
            return false;
        };
        let Some(host_allowed) = template["HostConfig"].as_object() else {
            return false;
        };
        if !host.keys().all(|key| host_allowed.contains_key(key)) {
            return false;
        }
        let bounds = &body["bounds"];
        let in_bounds = |key: &str, limit: &str| {
            host[key]
                .as_u64()
                .is_some_and(|value| value > 0 && value <= bounds[limit].as_u64().unwrap_or(0))
        };
        matches!(
            host["NetworkMode"].as_str(),
            Some("cello" | "cello-internal")
        ) && host["PublishAllPorts"] == json!(false)
            && host["CapDrop"] == json!(["ALL"])
            && host["Init"] == json!(true)
            && host["PidsLimit"].as_u64() == bounds["pids_limit"].as_u64()
            && in_bounds("NanoCpus", "nano_cpus_max")
            && in_bounds("Memory", "memory_bytes_max")
            && host["MemorySwap"] == host["Memory"]
            && host["SecurityOpt"] == template["HostConfig"]["SecurityOpt"]
            && actual.get("Cmd").is_none_or(|cmd| {
                cmd.as_array()
                    .is_some_and(|cmd| !cmd.is_empty() && cmd.iter().all(Value::is_string))
            })
    }

    fn substitute(value: &Value, subs: &[(&str, &str)]) -> Value {
        match value {
            Value::String(text) => {
                let mut text = text.clone();
                for (marker, replacement) in subs {
                    text = text.replace(*marker, replacement);
                }
                Value::String(text)
            }
            Value::Array(items) => {
                Value::Array(items.iter().map(|item| substitute(item, subs)).collect())
            }
            Value::Object(map) => Value::Object(
                map.iter()
                    .map(|(key, item)| (key.clone(), substitute(item, subs)))
                    .collect(),
            ),
            scalar => scalar.clone(),
        }
    }

    fn slot_name(segment: &str) -> Option<&str> {
        segment
            .strip_prefix('{')
            .and_then(|segment| segment.strip_suffix('}'))
    }

    fn slot_value_ok(entry: &Value, variant: &Value, slot: &str, value: &str, query: bool) -> bool {
        let spec = entry.get("slots").and_then(|slots| slots.get(slot));
        if let Some(values) = spec
            .and_then(|spec| spec.get("values"))
            .and_then(Value::as_array)
        {
            return values
                .iter()
                .filter_map(Value::as_str)
                .any(|want| want == value);
        }
        if let Some(max) = spec
            .and_then(|spec| spec.get("max"))
            .and_then(Value::as_u64)
        {
            let min = spec
                .and_then(|spec| spec.get("min"))
                .and_then(Value::as_u64)
                .unwrap_or(0);
            return value
                .parse::<u64>()
                .is_ok_and(|number| number >= min && number <= max);
        }
        if let Some(pattern) = spec
            .and_then(|spec| spec.get("pattern"))
            .and_then(Value::as_str)
        {
            return matches_pattern(pattern, value) || (slot == "image" && daemon_image_id(value));
        }
        match slot {
            "image" => image_reference_ok(value) || daemon_image_id(value),
            "cell" => variant["constants"]["container_name"]["pattern"]
                .as_str()
                .is_some_and(|pattern| matches_pattern(pattern, value)),
            "id" | "exec_id" if !query => matches_pattern(r"[A-Za-z0-9_.:-]+", value),
            _ => !value.is_empty() && !value.contains('/'),
        }
    }

    fn image_reference_ok(value: &str) -> bool {
        matches_pattern(r"cello-image:[0-9a-f]{64}", value) || daemon_image_id(value)
    }

    fn daemon_image_id(value: &str) -> bool {
        matches_pattern(r"(sha256:)?[0-9a-f]{64}", value)
    }

    fn matches_pattern(pattern: &str, value: &str) -> bool {
        regex::Regex::new(&format!("^(?:{pattern})$")).is_ok_and(|pattern| pattern.is_match(value))
    }

    fn parse_query(query: &str) -> Vec<(&str, &str)> {
        query
            .split('&')
            .filter(|pair| !pair.is_empty())
            .map(|pair| pair.split_once('=').unwrap_or((pair, "")))
            .collect()
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        fn captured(method: &str, path: &str, body: Value) -> CapturedRequest {
            CapturedRequest {
                method: method.to_string(),
                path: path.to_string(),
                content_type: Some("application/json".to_string()),
                body: serde_json::to_vec(&body).unwrap(),
            }
        }

        fn matches(variant: &str, request: &CapturedRequest) -> bool {
            let manifest = engine_manifest::manifest();
            let variant = &manifest["variants"][variant];
            variant["requests"]
                .as_array()
                .unwrap()
                .iter()
                .any(|entry| request_matches(entry, variant, "test-node", request))
        }

        #[test]
        fn published_ports_bind_loopback_explicitly() {
            // `PublishAllPorts` binds the daemon's 0.0.0.0 default; the
            // explicit form keeps the auto-picked host port (`HostPort`
            // empty) but pins every exposed TCP port to loopback.
            let bindings = loopback_port_bindings(&[3000, 8080]);
            assert_eq!(
                Value::Object(bindings),
                json!({
                    "3000/tcp": [{"HostIp": "127.0.0.1", "HostPort": ""}],
                    "8080/tcp": [{"HostIp": "127.0.0.1", "HostPort": ""}],
                })
            );
            assert!(loopback_port_bindings(&[]).is_empty());
        }

        #[test]
        fn exposed_ports_parse_tcp_only() {
            let inspect = json!({
                "Config": {
                    "ExposedPorts": {
                        "3000/tcp": {},
                        "53/udp": {},
                        "not-a-port/tcp": {},
                        "0/tcp": {},
                    }
                }
            });
            let mut ports = exposed_tcp_ports(&inspect);
            ports.sort_unstable();
            assert_eq!(ports, vec![3000]);
            assert!(exposed_tcp_ports(&json!({})).is_empty());
            assert!(exposed_tcp_ports(&json!({"Config": {}})).is_empty());
        }

        #[test]
        fn runtime_bodies_match_their_entries() {
            let network = network_create_body("cello", false, OPEN_BRIDGE, EngineKind::Docker);
            assert!(matches(
                "docker",
                &captured("POST", "/networks/create", network)
            ));

            let rules = fence_install_payload(fence_base_rules(EngineKind::Docker));
            let fence = fence_create_body("cello-image:abcd", "test-node", &rules, false);
            assert!(matches(
                "docker",
                &captured("POST", "/containers/create", fence)
            ));

            let exec = exec_create_body(&ExecParams {
                cmd: vec!["sh".to_string()],
                env: vec![("CELLO_EXEC_ID".to_string(), "1;".to_string())],
                cwd: None,
                user: None,
                combined: false,
                pty: false,
                cols: None,
                rows: None,
            });
            assert!(matches(
                "docker",
                &captured(
                    "POST",
                    "/containers/cello-0123456789abcdef01234567/exec",
                    exec
                )
            ));

            assert!(matches(
                "docker",
                &captured("POST", "/exec/abcdef/start", json!({"Detach": true}))
            ));
        }

        #[test]
        fn workload_body_matches_within_bounds() {
            let (vcpu, memory) = instance_resources("basic").expect("basic instance");
            let mut env: Vec<String> = DEFAULT_ENV.iter().map(|e| e.to_string()).collect();
            env.push("CLOUDFLARE_DURABLE_OBJECT_ID=scope".to_string());
            let body = json!({
                "Image": format!("cello-image:{}", "a".repeat(64)),
                "Env": env,
                "Labels": {
                    "cello.node": "test-node",
                    "cello.cell": "scope",
                    "cello.class": "test",
                },
                "HostConfig": {
                    "NetworkMode": "cello",
                    "PublishAllPorts": false,
                    "CapDrop": ["ALL"],
                    "SecurityOpt": ["no-new-privileges"],
                    "PidsLimit": PIDS_LIMIT,
                    "Init": true,
                    "NanoCpus": (vcpu * 1e9) as u64,
                    "Memory": memory,
                    "MemorySwap": memory,
                },
                "Cmd": ["sleep", "300"],
            });
            let path = "/containers/create?name=cello-0123456789abcdef01234567";
            assert!(matches("docker", &captured("POST", path, body.clone())));
            let mut over = body;
            over["HostConfig"]["NanoCpus"] = json!(u64::MAX / 2);
            assert!(!matches("docker", &captured("POST", path, over)));
        }

        #[test]
        fn a_wrong_request_does_not_match() {
            let network = network_create_body("cello", false, OPEN_BRIDGE, EngineKind::Docker);
            let mut wrong = network.clone();
            wrong["Options"] = json!({});
            assert!(!matches(
                "docker",
                &captured("POST", "/networks/create", wrong)
            ));
            assert!(!matches(
                "docker",
                &captured("PUT", "/networks/create", network)
            ));
        }
    }
}
