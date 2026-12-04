//! What the step panel's frame shows about one `wait-live` wait: where the
//! requested image is on its way from git to the Pods.
//!
//! A pure function of three Argo CD reads (the Application, its managed
//! resources and its resource tree), so every state is a table test. The
//! state follows the same rules as the gate: the panel says `live` exactly
//! when [`crate::gates::judge`] would pass the wait ([`assess`] says live
//! and the target manifests render the image), and shows a failed state
//! exactly when `judge` would fail it, so the panel never says "live" or
//! "failed" while the gate waits, or the reverse. A Degraded Application
//! Argo CD has not given up on is still in progress: the gate waits, and
//! so does the panel.
//!
//! Every list and message is bounded ([`MAX_PODS`], [`MAX_CONTAINERS`],
//! [`MAX_IMAGES`], [`MAX_CHANGES`], [`HISTORY`]; messages are cut to one
//! line of at most 512 characters), so a view stays small whatever Argo CD
//! returns.
//!
//! The four stops of the tracker:
//!
//! 1. Argo renders the image: the target manifests name it;
//! 2. applied to the cluster: a workload's live pod template names it;
//! 3. Pods on the image: its Pods run it and are ready;
//! 4. live: what the gate passes on.
//!
//! The Pods come from the resource tree: the managed resources list only
//! what Argo applies from git (the Deployment), and a Deployment's live
//! object names only the new image once it is applied, so neither says which
//! Pods still run the old image or which new Pods are ready.

use std::collections::{BTreeMap, HashMap};

use serde::Serialize;

use crate::argo::{Application, ApplicationTree, ManagedResources, ResourceNode};
use crate::assess::{assess, clean_label, sync_gave_up, Status};
use crate::version::{image_repository, normalize_image, target_images, workloads, Workload};

/// The most Pods a view lists one by one; the counts cover all of them.
pub const MAX_PODS: usize = 300;
/// The most image lines the changed-image list holds.
pub const MAX_CHANGES: usize = 20;
/// The most past syncs a view carries.
pub const HISTORY: usize = 5;
/// The most containers the table lists.
pub const MAX_CONTAINERS: usize = 30;
/// The most images each image list holds (`rendered_instead`,
/// `other_images`, a container's live images).
pub const MAX_IMAGES: usize = 10;

/// Where the wait is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Phase {
    /// The target manifests do not render the image yet: Argo CD has not
    /// seen the commit, or the image is not the one git names.
    Waiting,
    /// Rendered, not applied yet: a sync is due or running.
    Syncing,
    /// Applied; the Pods are moving to the image.
    Progressing,
    /// Synced, healthy and rendering the image: the gate passes.
    Live,
    /// Argo gave up on the sync of the current revision, and the target
    /// manifests render the image.
    SyncFailed,
    /// Argo gave up on the rollout of the image: Degraded past its progress
    /// deadline, or a Degraded Argo Rollout, while the target manifests
    /// render the image.
    Degraded,
}

/// One stop of the tracker.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Stop {
    Done,
    Current,
    Failed,
    Todo,
}

/// A Pod's readiness, from Argo's Pod health.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PodState {
    Ready,
    Starting,
    Failing,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct View {
    pub app_namespace: String,
    pub app_name: String,
    /// The `image` input, as written.
    pub image: String,
    pub phase: Phase,
    /// The four stops, in order.
    pub stops: [Stop; 4],
    /// [`assess`]'s one-line label.
    pub label: String,
    pub sync: String,
    pub health: String,
    /// The target revision (a multi-source Application's, joined by `,`).
    pub revision: String,
    /// When Argo CD last compared live with git (RFC 3339).
    pub reconciled_at: Option<String>,
    pub operation: Option<OperationView>,
    /// The target manifests render the image.
    pub rendered: bool,
    /// A workload's live pod template names the image.
    pub applied: bool,
    /// What the target manifests render from the image's repository
    /// instead, while they do not render it; at most [`MAX_IMAGES`].
    pub rendered_instead: Vec<String>,
    pub pods: PodCounts,
    /// The Pods of the workloads that run the image's repository, at most
    /// [`MAX_PODS`].
    pub pod_list: Vec<PodView>,
    pub containers: Vec<ContainerView>,
    /// Images the target manifests change against the live objects.
    pub changes: Vec<ImageChange>,
    pub failure: Option<Failure>,
    /// The last [`HISTORY`] syncs with both times, newest first.
    pub history: Vec<SyncTimes>,
    /// The resource tree was read: without it the Pod counts are unknown.
    pub pods_known: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct OperationView {
    pub phase: String,
    pub message: Option<String>,
    pub started_at: Option<String>,
    pub finished_at: Option<String>,
    /// A hook still running: `(type, kind, name)`.
    pub running_hook: Option<HookView>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct HookView {
    pub hook_type: String,
    pub kind: String,
    pub name: String,
    pub message: Option<String>,
}

/// The headline's numbers.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
pub struct PodCounts {
    /// How many Pods the workloads that render the image ask for.
    pub desired: u64,
    /// Pods on the image, by readiness.
    pub ready: u64,
    pub starting: u64,
    pub failing: u64,
    /// Pods of those workloads on another image.
    pub other: u64,
    /// The images those other Pods run, from the image's repository; at
    /// most [`MAX_IMAGES`].
    pub other_images: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct PodView {
    pub name: String,
    /// It runs the requested image.
    pub on_image: bool,
    pub state: PodState,
    /// Why it is not ready, as Argo or the kubelet says.
    pub reason: Option<String>,
}

/// One container of a workload that runs the image's repository.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct ContainerView {
    /// `Deployment/payments-api`.
    pub workload: String,
    pub name: String,
    /// The image the target manifest names.
    pub target: Option<String>,
    /// It is the container the requested image is for.
    pub requested: bool,
    /// The live Pods by the image they run for this container.
    pub live: Vec<LiveImage>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct LiveImage {
    /// `None`: no image of this container's repository found in the Pod.
    pub image: Option<String>,
    pub ready: u64,
    pub starting: u64,
    pub failing: u64,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct ImageChange {
    pub workload: String,
    pub container: String,
    pub live: Option<String>,
    pub target: String,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Failure {
    /// `Sync failed` or `Degraded`.
    pub title: String,
    pub lines: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct SyncTimes {
    pub revision: Option<String>,
    pub started_at: String,
    pub deployed_at: String,
}

fn same_image(a: &str, b: &str) -> bool {
    normalize_image(a) == normalize_image(b)
}

fn workload_label(w: &Workload) -> String {
    format!("{}/{}", w.kind, w.name)
}

fn pod_state(node: &ResourceNode) -> PodState {
    match node.health.as_ref().map(|h| h.status.as_str()) {
        Some("Healthy") => PodState::Ready,
        Some("Degraded") => PodState::Failing,
        _ => PodState::Starting,
    }
}

fn pod_reason(node: &ResourceNode) -> Option<String> {
    let health = node
        .health
        .as_ref()
        .and_then(|h| h.message.clone())
        .filter(|m| !m.trim().is_empty());
    health
        .or_else(|| {
            node.info
                .iter()
                .find(|i| i.name == "Status Reason")
                .map(|i| i.value.clone())
                .filter(|v| !v.trim().is_empty() && v != "Running" && v != "Completed")
        })
        .map(|m| clean_label(&m))
}

/// A message from Argo CD, as one line of at most 512 characters.
fn message(m: Option<&str>) -> Option<String> {
    m.map(clean_label)
}

/// The Pods of each workload, found by walking each Pod's owners up the
/// tree (Pod → ReplicaSet → Deployment, Pod → StatefulSet, …). Argo CD
/// builds a node's `parentRefs` from its owner references; an owner is
/// found by uid, else by kind, namespace and name, and a ref without a
/// group matches any.
fn pods_by_workload<'a>(
    tree: &'a ApplicationTree,
    workloads: &[&Workload],
) -> Vec<Vec<&'a ResourceNode>> {
    let by_uid: HashMap<&str, &ResourceNode> = tree
        .nodes
        .iter()
        .filter(|n| !n.uid.is_empty())
        .map(|n| (n.uid.as_str(), n))
        .collect();
    let by_name: HashMap<(&str, &str, &str), &ResourceNode> = tree
        .nodes
        .iter()
        .map(|n| ((n.kind.as_str(), n.namespace.as_str(), n.name.as_str()), n))
        .collect();
    let mut out = vec![Vec::new(); workloads.len()];
    for pod in tree
        .nodes
        .iter()
        .filter(|n| n.group.is_empty() && n.kind == "Pod")
    {
        let mut refs = pod.parent_refs.clone();
        // Owners are at most a few levels up; the bound stops a loop.
        'up: for _ in 0..4 {
            let mut next = Vec::new();
            for r in &refs {
                if let Some(i) = workloads.iter().position(|w| {
                    (r.group.is_empty() || w.group == r.group)
                        && w.kind == r.kind
                        && w.namespace == r.namespace
                        && w.name == r.name
                }) {
                    out[i].push(pod);
                    break 'up;
                }
                let owner = by_uid.get(r.uid.as_str()).or_else(|| {
                    by_name.get(&(r.kind.as_str(), r.namespace.as_str(), r.name.as_str()))
                });
                if let Some(owner) = owner {
                    next.extend(owner.parent_refs.iter().cloned());
                }
            }
            if next.is_empty() {
                break;
            }
            refs = next;
        }
    }
    out
}

/// The image a Pod runs for a container whose images are from
/// `repository`: the first of its images from that repository.
fn pod_image<'a>(pod: &'a ResourceNode, repository: &str) -> Option<&'a str> {
    pod.images
        .iter()
        .map(String::as_str)
        .find(|i| image_repository(i) == repository)
}

/// The view of the wait for `image` on `app`, from its managed resources
/// and, when it was read, its resource tree.
pub fn build_view(
    app: &Application,
    managed: &ManagedResources,
    tree: Option<&ApplicationTree>,
    image: &str,
) -> View {
    let a = assess(app);
    let rendered_set = target_images(managed);
    let rendered = rendered_set.iter().any(|i| same_image(i, image));
    let repository = image_repository(image);
    let all = workloads(managed);
    let applied = all
        .iter()
        .flat_map(|w| &w.containers)
        .any(|c| c.live.as_deref().is_some_and(|l| same_image(l, image)));

    // As `judge`: a give-up (a failed sync or a rollout past its deadline)
    // fails the wait only when the target manifests render the image. One
    // while they render another image is another revision's: the panel
    // waits, as the gate does, and its label says what Argo CD reports.
    let phase = match a.status {
        Status::Live if rendered => Phase::Live,
        Status::Failed if rendered && sync_gave_up(app) => Phase::SyncFailed,
        Status::Failed if rendered => Phase::Degraded,
        _ if !rendered => Phase::Waiting,
        _ if !applied => Phase::Syncing,
        _ => Phase::Progressing,
    };
    use Stop::*;
    let stops = match phase {
        Phase::Waiting => [Current, Todo, Todo, Todo],
        Phase::Syncing => [Done, Current, Todo, Todo],
        Phase::Progressing => [Done, Done, Current, Todo],
        Phase::Live => [Done, Done, Done, Done],
        Phase::SyncFailed => [Done, Failed, Todo, Todo],
        Phase::Degraded if applied => [Done, Done, Failed, Todo],
        Phase::Degraded => [Done, Failed, Todo, Todo],
    };

    // The workloads the panel is about: those with a container from the
    // image's repository, in target or live.
    let from_repo = |i: &Option<String>| {
        i.as_deref()
            .is_some_and(|i| image_repository(i) == repository)
    };
    let tracked: Vec<&Workload> = all
        .iter()
        .filter(|w| {
            w.containers
                .iter()
                .any(|c| from_repo(&c.target) || from_repo(&c.live))
        })
        .collect();
    let renders = |w: &Workload| {
        w.containers
            .iter()
            .any(|c| c.target.as_deref().is_some_and(|t| same_image(t, image)))
    };

    let mut counts = PodCounts::default();
    let mut pod_list = Vec::new();
    let mut containers = Vec::new();
    let pods = tree.map(|t| pods_by_workload(t, &tracked));
    for (i, w) in tracked.iter().enumerate() {
        let pods: &[&ResourceNode] = pods.as_ref().map_or(&[], |p| &p[i]);
        let counted = renders(w) || !rendered;
        if counted {
            counts.desired += w.replicas.unwrap_or(pods.len() as u64);
        }
        for pod in pods {
            let on_image = pod.images.iter().any(|i| same_image(i, image));
            let state = pod_state(pod);
            if counted {
                match (on_image, state) {
                    (true, PodState::Ready) => counts.ready += 1,
                    (true, PodState::Starting) => counts.starting += 1,
                    (true, PodState::Failing) => counts.failing += 1,
                    (false, _) => {
                        counts.other += 1;
                        if let Some(img) = pod_image(pod, &repository) {
                            if counts.other_images.len() < MAX_IMAGES
                                && !counts.other_images.iter().any(|o| o == img)
                            {
                                counts.other_images.push(img.to_string());
                            }
                        }
                    }
                }
            }
            if pod_list.len() < MAX_PODS {
                pod_list.push(PodView {
                    name: pod.name.clone(),
                    on_image,
                    state,
                    reason: (state != PodState::Ready)
                        .then(|| pod_reason(pod))
                        .flatten(),
                });
            }
        }
        for c in w.containers.iter().filter(|c| !c.init) {
            if containers.len() >= MAX_CONTAINERS {
                break;
            }
            let Some(any) = c.target.as_deref().or(c.live.as_deref()) else {
                continue;
            };
            let repo = image_repository(any);
            let mut live: BTreeMap<Option<String>, LiveImage> = BTreeMap::new();
            for pod in pods {
                let img = pod_image(pod, &repo).map(str::to_string);
                let entry = live.entry(img.clone()).or_insert(LiveImage {
                    image: img,
                    ready: 0,
                    starting: 0,
                    failing: 0,
                });
                match pod_state(pod) {
                    PodState::Ready => entry.ready += 1,
                    PodState::Starting => entry.starting += 1,
                    PodState::Failing => entry.failing += 1,
                }
            }
            let mut live: Vec<LiveImage> = live.into_values().collect();
            // The target image first, then the most Pods.
            live.sort_by_key(|l| {
                let is_target =
                    matches!((&l.image, &c.target), (Some(i), Some(t)) if same_image(i, t));
                (
                    !is_target,
                    std::cmp::Reverse(l.ready + l.starting + l.failing),
                )
            });
            live.truncate(MAX_IMAGES);
            containers.push(ContainerView {
                workload: workload_label(w),
                name: c.name.clone(),
                target: c.target.clone(),
                requested: c
                    .target
                    .as_deref()
                    .is_some_and(|t| image_repository(t) == repository),
                live,
            });
        }
    }

    let changes: Vec<ImageChange> = all
        .iter()
        .flat_map(|w| {
            w.containers.iter().filter_map(move |c| {
                let target = c.target.clone()?;
                let unchanged = c.live.as_deref().is_some_and(|l| same_image(l, &target));
                (!unchanged).then(|| ImageChange {
                    workload: workload_label(w),
                    container: c.name.clone(),
                    live: c.live.clone(),
                    target,
                })
            })
        })
        .take(MAX_CHANGES)
        .collect();

    let rendered_instead = if rendered {
        Vec::new()
    } else {
        rendered_set
            .iter()
            .filter(|i| image_repository(i) == repository)
            .take(MAX_IMAGES)
            .cloned()
            .collect()
    };

    let failure = match phase {
        Phase::SyncFailed => {
            let op = app.status.operation_state.as_ref();
            let mut lines: Vec<String> = op
                .and_then(|o| message(o.message.as_deref()))
                .into_iter()
                .collect();
            let failed_hook = op
                .and_then(|o| o.sync_result.as_ref())
                .into_iter()
                .flat_map(|r| &r.resources)
                .find(|r| {
                    matches!(r.hook_phase.as_deref(), Some("Failed" | "Error"))
                        || r.status.as_deref() == Some("SyncFailed")
                });
            if let Some(r) = failed_hook {
                let hook = r.hook_type.as_deref().filter(|t| !t.is_empty());
                let mut line = format!("{} {}", r.kind, r.name);
                if let Some(t) = hook {
                    line.push_str(&format!(" ({t})"));
                }
                if let Some(m) = r.message.as_deref().filter(|m| !m.trim().is_empty()) {
                    line.push_str(&format!(": {m}"));
                }
                lines.push(clean_label(&line));
            }
            Some(Failure {
                title: "Sync failed".into(),
                lines,
            })
        }
        Phase::Degraded => {
            let reason = a.label.strip_prefix("degraded: ").unwrap_or(&a.label);
            let mut lines = vec![reason.to_string()];
            if let Some(p) = pod_list.iter().find(|p| p.state == PodState::Failing) {
                match &p.reason {
                    Some(r) => lines.push(format!("Pod {}: {r}", p.name)),
                    None => lines.push(format!("Pod {} is not running", p.name)),
                }
            }
            Some(Failure {
                title: "Degraded".into(),
                lines,
            })
        }
        _ => None,
    };

    let operation = app.status.operation_state.as_ref().map(|op| OperationView {
        phase: op.phase.clone(),
        message: message(op.message.as_deref()),
        started_at: op.started_at.clone(),
        finished_at: op.finished_at.clone(),
        running_hook: op
            .sync_result
            .iter()
            .flat_map(|r| &r.resources)
            .find(|r| {
                r.hook_type.as_deref().is_some_and(|t| !t.is_empty())
                    && r.hook_phase.as_deref() == Some("Running")
            })
            .map(|r| HookView {
                hook_type: r.hook_type.clone().unwrap_or_default(),
                kind: r.kind.clone(),
                name: r.name.clone(),
                message: message(r.message.as_deref()),
            }),
    });

    let history = app
        .status
        .history
        .iter()
        .rev()
        .filter_map(|h| {
            Some(SyncTimes {
                revision: h.revision.clone(),
                started_at: h.deploy_started_at.clone()?,
                deployed_at: h.deployed_at.clone()?,
            })
        })
        .take(HISTORY)
        .collect();

    let sync = &app.status.sync;
    View {
        app_namespace: app.metadata.namespace.clone(),
        app_name: app.metadata.name.clone(),
        image: image.to_string(),
        phase,
        stops,
        label: a.label,
        sync: sync.status.clone(),
        health: app.status.health.status.clone(),
        revision: match sync.revision.as_deref().filter(|r| !r.is_empty()) {
            Some(r) => r.to_string(),
            None => sync.revisions.join(","),
        },
        reconciled_at: app.status.reconciled_at.clone(),
        operation,
        rendered,
        applied,
        rendered_instead,
        pods: counts,
        pod_list,
        containers,
        changes,
        failure,
        history,
        pods_known: tree.is_some(),
    }
}
