//! The DeploymentVersion of an Argo CD Application, in the scheme
//! [`VERSION_SCHEME`] (ADR-0070 §4, PROVISIONAL): the image references in
//! the pod templates of its **target** manifests — what Argo rendered from
//! git — not of its live objects.
//!
//! Why target, not live (`status.summary.images`): during a rolling update
//! live is the union of old and new, a mutating webhook's injected sidecars
//! appear in it, Sync-hook Pods flicker in and out of it, and a
//! scale-to-zero app has none. Each would mint a spurious Deployment that
//! supersedes the requested one.
//!
//! Hooks are excluded (owner default 5): a migration Job's image is not what
//! the Application serves, and it would make the version change whenever a
//! hook does.
//!
//! The documented blind spots stay blind: tags not digests, and a
//! config-only change (values, ConfigMap, replicas) leaves the version as it
//! was. A third comes from health, not from this module: a StatefulSet or
//! DaemonSet with `updateStrategy: OnDelete` replaces a Pod only when it is
//! deleted, and Argo CD can report it Healthy while the old Pods still run
//! the old image. Its target images then name a version that is not
//! serving yet, and `wait-live` passes for it.

use std::collections::BTreeSet;

use serde_json::Value;

use crate::argo::{ManagedResources, ResourceDiff};

/// The scheme every version this reporter sends is written in.
pub const VERSION_SCHEME: &str = "argocd.target-images.v1";

/// Annotations that make a manifest a hook even when Argo's `hook` flag is
/// absent (older Argo versions, Helm charts).
const HOOK_ANNOTATIONS: [&str; 2] = ["argocd.argoproj.io/hook", "helm.sh/hook"];

/// Where each workload kind keeps its pod spec, by `(group, kind)`.
fn pod_spec_path(group: &str, kind: &str) -> Option<&'static [&'static str]> {
    const TEMPLATE: &[&str] = &["spec", "template", "spec"];
    match (group, kind) {
        ("", "Pod") => Some(&["spec"]),
        ("apps", "Deployment" | "StatefulSet" | "DaemonSet" | "ReplicaSet") => Some(TEMPLATE),
        ("batch", "Job") => Some(TEMPLATE),
        ("batch", "CronJob") => Some(&["spec", "jobTemplate", "spec", "template", "spec"]),
        // An Argo Rollout with an inline template. One that points at a
        // Deployment (`workloadRef`) has no template here; the Deployment it
        // names is itself a managed resource, or is not in git.
        ("argoproj.io", "Rollout") => Some(TEMPLATE),
        _ => None,
    }
}

/// A resource's target manifest, if it has one (a resource Argo would
/// prune has none).
fn target_manifest(diff: &ResourceDiff) -> Option<Value> {
    state_manifest(diff, diff.target_state.as_deref(), "targetState")
}

/// A resource's live object, if it exists in the cluster.
fn live_manifest(diff: &ResourceDiff) -> Option<Value> {
    state_manifest(diff, diff.live_state.as_deref(), "liveState")
}

/// One of a resource's states, which Argo sends as a JSON string: `None`
/// when empty, `"null"`, or not an object.
fn state_manifest(diff: &ResourceDiff, raw: Option<&str>, field: &str) -> Option<Value> {
    let raw = raw?.trim();
    if raw.is_empty() || raw == "null" {
        return None;
    }
    match serde_json::from_str::<Value>(raw) {
        Ok(v) if v.is_object() => Some(v),
        Ok(_) => None,
        Err(e) => {
            tracing::warn!(
                kind = %diff.kind,
                name = %diff.name,
                error = %e,
                "argocd: a managed resource's {field} is not JSON; skipped"
            );
            None
        }
    }
}

fn is_hook(diff: &ResourceDiff, manifest: &Value) -> bool {
    diff.hook
        || HOOK_ANNOTATIONS.iter().any(|a| {
            manifest
                .pointer(&format!(
                    "/metadata/annotations/{}",
                    a.replace('~', "~0").replace('/', "~1")
                ))
                .is_some()
        })
}

/// The group of a manifest: Argo's own field, else the `apiVersion`'s group.
fn group_of<'a>(diff: &'a ResourceDiff, manifest: &'a Value) -> &'a str {
    if !diff.group.is_empty() {
        return &diff.group;
    }
    match manifest.get("apiVersion").and_then(Value::as_str) {
        Some(api) => api.rsplit_once('/').map(|(g, _)| g).unwrap_or(""),
        None => "",
    }
}

fn kind_of<'a>(diff: &'a ResourceDiff, manifest: &'a Value) -> &'a str {
    if !diff.kind.is_empty() {
        return &diff.kind;
    }
    manifest.get("kind").and_then(Value::as_str).unwrap_or("")
}

/// Every image reference in the target pod templates of the Application's
/// non-hook workloads — `containers` and `initContainers` — as written in
/// the manifest.
pub fn target_images(resources: &ManagedResources) -> BTreeSet<String> {
    let mut images = BTreeSet::new();
    for diff in &resources.items {
        let Some(manifest) = target_manifest(diff) else {
            continue;
        };
        if is_hook(diff, &manifest) {
            continue;
        }
        let Some(path) = pod_spec_path(group_of(diff, &manifest), kind_of(diff, &manifest)) else {
            continue;
        };
        let Some(pod_spec) = path.iter().try_fold(&manifest, |v, key| v.get(key)) else {
            continue;
        };
        for list in ["containers", "initContainers"] {
            for container in pod_spec
                .get(list)
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
            {
                if let Some(image) = container.get("image").and_then(Value::as_str) {
                    let image = image.trim();
                    if !image.is_empty() {
                        images.insert(image.to_string());
                    }
                }
            }
        }
    }
    images
}

/// One container of a [`Workload`]: the image its target manifest names
/// and the image its live object names, either absent when that side has
/// no such container.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkloadContainer {
    pub name: String,
    /// An init container.
    pub init: bool,
    pub target: Option<String>,
    pub live: Option<String>,
}

/// A non-hook workload of the Application, with the containers of its pod
/// template in target and live.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Workload {
    pub group: String,
    pub kind: String,
    pub namespace: String,
    pub name: String,
    /// How many Pods it asks for: `spec.replicas` (live, else target, else
    /// Kubernetes' default 1), a DaemonSet's `desiredNumberScheduled`;
    /// `None` for a Job, CronJob or Pod.
    pub replicas: Option<u64>,
    pub containers: Vec<WorkloadContainer>,
}

/// The `(name, image)` of each container in `list` of the pod spec at
/// `path` in `manifest`.
fn containers_of(manifest: &Value, path: &[&str], list: &str) -> Vec<(String, String)> {
    let Some(pod_spec) = path.iter().try_fold(manifest, |v, key| v.get(key)) else {
        return Vec::new();
    };
    pod_spec
        .get(list)
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|c| {
            let image = c.get("image")?.as_str()?.trim();
            let name = c.get("name").and_then(Value::as_str).unwrap_or("");
            (!image.is_empty()).then(|| (name.to_string(), image.to_string()))
        })
        .collect()
}

/// Every non-hook workload whose target or live object has a pod template,
/// in the order Argo lists them.
pub fn workloads(resources: &ManagedResources) -> Vec<Workload> {
    let mut out = Vec::new();
    for diff in &resources.items {
        let target = target_manifest(diff);
        let live = live_manifest(diff);
        let Some(any) = target.as_ref().or(live.as_ref()) else {
            continue;
        };
        if is_hook(diff, any) {
            continue;
        }
        let (group, kind) = (
            group_of(diff, any).to_string(),
            kind_of(diff, any).to_string(),
        );
        let Some(path) = pod_spec_path(&group, &kind) else {
            continue;
        };
        let mut containers: Vec<WorkloadContainer> = Vec::new();
        for (list, init) in [("initContainers", true), ("containers", false)] {
            for (name, image) in target.iter().flat_map(|m| containers_of(m, path, list)) {
                containers.push(WorkloadContainer {
                    name,
                    init,
                    target: Some(image),
                    live: None,
                });
            }
            for (name, image) in live.iter().flat_map(|m| containers_of(m, path, list)) {
                match containers
                    .iter_mut()
                    .find(|c| c.init == init && c.name == name && c.live.is_none())
                {
                    Some(c) => c.live = Some(image),
                    None => containers.push(WorkloadContainer {
                        name,
                        init,
                        target: None,
                        live: Some(image),
                    }),
                }
            }
        }
        let replicas_at = |m: &Option<Value>, ptr: &str| {
            m.as_ref()
                .and_then(|m| m.pointer(ptr))
                .and_then(Value::as_u64)
        };
        let replicas = match (group.as_str(), kind.as_str()) {
            ("apps", "DaemonSet") => replicas_at(&live, "/status/desiredNumberScheduled"),
            ("batch", _) | ("", "Pod") => None,
            _ => Some(
                replicas_at(&live, "/spec/replicas")
                    .or_else(|| replicas_at(&target, "/spec/replicas"))
                    .unwrap_or(1),
            ),
        };
        out.push(Workload {
            group,
            kind,
            namespace: diff.namespace.clone(),
            name: diff.name.clone(),
            replicas,
            containers,
        });
    }
    out
}

/// The repository of an image reference, normalized as
/// [`normalize_image`] does, without its tag or digest:
/// `ghcr.io/acme/web:1.4.2` is `ghcr.io/acme/web`.
pub fn image_repository(reference: &str) -> String {
    let normalized = normalize_image(reference);
    let without_digest = normalized.split('@').next().unwrap_or("");
    // A `:` after the last `/` starts the tag; one before it is a port.
    let last_slash = without_digest.rfind('/').map_or(0, |i| i + 1);
    match without_digest[last_slash..].find(':') {
        Some(i) => without_digest[..last_slash + i].to_string(),
        None => without_digest.to_string(),
    }
}

/// An image reference in the form Docker resolves it to, so that two
/// spellings of one image compare equal: a Docker Hub reference gets its
/// registry (`docker.io`) and, for an official image, `library/`
/// (`busybox:1.36` is `docker.io/library/busybox:1.36`); `index.docker.io`
/// is `docker.io`. Any other registry is left as written. A registry
/// mirror's rewritten name (`<mirror>/docker-hub/library/busybox:1.36`) is
/// another reference and does not match.
pub fn normalize_image(reference: &str) -> String {
    // No trimming or case folding: anything but the Docker Hub forms must
    // match exactly (tests/redteam_plugin_gates_r1.rs).
    let (first, rest) = match reference.split_once('/') {
        Some((first, rest)) => (Some(first), rest),
        None => (None, reference),
    };
    // A first segment is a registry when it has a `.` or a `:` (a port), or
    // is `localhost`, as Docker decides it.
    let registry = first.filter(|f| f.contains('.') || f.contains(':') || *f == "localhost");
    match registry {
        Some("docker.io" | "index.docker.io") => docker_hub(rest),
        Some(_) => reference.to_string(),
        None => docker_hub(reference),
    }
}

fn docker_hub(path: &str) -> String {
    if path.contains('/') {
        format!("docker.io/{path}")
    } else {
        format!("docker.io/library/{path}")
    }
}

/// The version string: the sorted, de-duplicated references joined by `,`.
/// `None` for an empty set — an Application with no pod templates (only
/// ConfigMaps, CRDs, …) has no version in this scheme and is not reported
/// (owner default 7).
pub fn version_of(images: &BTreeSet<String>) -> Option<String> {
    if images.is_empty() {
        return None;
    }
    Some(images.iter().cloned().collect::<Vec<_>>().join(","))
}
