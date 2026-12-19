//! The context core sends with each data request of the step panel, in
//! the `x-scarab-frame-context` header: base64url of a JSON object naming
//! the Run, the place, the gate step and attempt, and the gate's state.
//! The gate's `inputs` (`app`, `image`) are there only once the wait is
//! reached, and only for this installation's own gate. Its `connections`
//! name the Argo CD the Run chose for it (`default` when absent).
//!
//! Only core can send it: the plugin's port admits the Scarab server and
//! nothing else, and core never forwards a header of the viewer's.

use base64::Engine;
use serde::Deserialize;
use serde_json::Value;

/// The header's name.
pub const FRAME_CONTEXT_HEADER: &str = "x-scarab-frame-context";
/// The longest header read: core sends at most 8 KiB.
pub const MAX_CONTEXT_BYTES: usize = 16 * 1024;

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct FrameContext {
    pub v: u32,
    #[serde(default)]
    pub org: String,
    pub run: String,
    pub point: String,
    #[serde(default)]
    pub step: Option<String>,
    #[serde(default)]
    pub attempt: Option<String>,
    #[serde(default)]
    pub gate: Option<GateContext>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct GateContext {
    /// `not_reached`, `open`, then one of `passed`, `failed`, `expired` or
    /// `cancelled`. The plugin treats every state but `open` as over, so a
    /// state core adds later reads as over too.
    pub state: String,
    /// Unix ms, once the gate resolved.
    #[serde(default)]
    pub resolved_at: Option<i64>,
    #[serde(default)]
    pub inputs: Option<Value>,
    /// Core left `inputs` out because the context would have been too long.
    #[serde(default)]
    pub inputs_omitted: bool,
    /// The connection the Run chose in each connection slot; a slot absent
    /// from it, or the whole field (a server before named connections),
    /// means `default`.
    #[serde(default)]
    pub connections: Option<std::collections::BTreeMap<String, String>>,
}

/// The one wait a request is about: its Run, gate step and attempt, the
/// gate's state and the `wait-live` inputs.
#[derive(Debug, Clone, PartialEq)]
pub struct Wait {
    pub run: String,
    /// The gate step's id. Attempt ids count per step, so the step is part
    /// of what names the wait.
    pub step: String,
    pub attempt: String,
    pub state: String,
    pub resolved_at: Option<i64>,
    pub app: String,
    pub image: String,
    /// The `argocd` connection the gate chose: the Argo CD to read.
    pub connection: String,
}

impl FrameContext {
    /// The header's value, decoded; `Err` names what is wrong.
    pub fn decode(header: &str) -> Result<Self, String> {
        if header.len() > MAX_CONTEXT_BYTES {
            return Err("context too long".into());
        }
        let raw = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .decode(header.trim().trim_end_matches('='))
            .map_err(|e| format!("context is not base64url: {e}"))?;
        let ctx: FrameContext = serde_json::from_slice(&raw)
            .map_err(|e| format!("context is not the JSON core sends: {e}"))?;
        if ctx.v != 1 {
            return Err(format!("context version {} is not 1", ctx.v));
        }
        if ctx.run.is_empty() {
            return Err("context names no Run".into());
        }
        Ok(ctx)
    }

    /// The wait the step panel shows: `None` without the gate step, its
    /// attempt, or its `app` and `image` inputs (another place, the wait not
    /// reached yet, another plugin's gate, or inputs core left out because
    /// the context was too long).
    pub fn wait(&self) -> Option<Wait> {
        if self.point != "step_panel" {
            return None;
        }
        let gate = self.gate.as_ref()?;
        let inputs = gate.inputs.as_ref()?;
        let text = |k: &str| inputs.get(k)?.as_str().map(str::to_string);
        Some(Wait {
            run: self.run.clone(),
            step: self.step.clone().filter(|s| !s.is_empty())?,
            attempt: self.attempt.clone().filter(|a| !a.is_empty())?,
            state: gate.state.clone(),
            resolved_at: gate.resolved_at,
            app: text("app")?,
            image: text("image")?,
            connection: crate::connections::chosen(gate.connections.as_ref()).to_string(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn encode(v: &Value) -> String {
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(v.to_string())
    }

    #[test]
    fn a_reached_step_panel_gate_names_its_wait() {
        let ctx = serde_json::json!({
            "v": 1, "org": "acme", "project": "web", "run": "r1", "point": "step_panel",
            "step": "live", "attempt": "a1",
            "gate": { "state": "open", "resolved_at": null, "inputs": { "app": "web", "image": "x:1" } },
            "later": "ignored"
        });
        let wait = FrameContext::decode(&encode(&ctx)).unwrap().wait().unwrap();
        assert_eq!(
            (wait.run.as_str(), wait.step.as_str(), wait.attempt.as_str()),
            ("r1", "live", "a1")
        );
        assert_eq!((wait.app.as_str(), wait.image.as_str()), ("web", "x:1"));
        assert_eq!(
            wait.connection, "default",
            "a gate that names none reads `default`"
        );

        let mut qa = ctx.clone();
        qa["gate"]["connections"] = serde_json::json!({ "argocd": "qa" });
        let wait = FrameContext::decode(&encode(&qa)).unwrap().wait().unwrap();
        assert_eq!(wait.connection, "qa");

        let padded = base64::engine::general_purpose::URL_SAFE.encode(ctx.to_string());
        assert!(FrameContext::decode(&padded).is_ok());

        let not_reached = serde_json::json!({
            "v": 1, "org": "acme", "run": "r1", "point": "step_panel", "step": "live",
            "gate": { "state": "not_reached" }
        });
        assert_eq!(
            FrameContext::decode(&encode(&not_reached)).unwrap().wait(),
            None
        );

        let mut no_step = ctx.clone();
        no_step.as_object_mut().unwrap().remove("step");
        assert_eq!(
            FrameContext::decode(&encode(&no_step)).unwrap().wait(),
            None,
            "a wait is named by its step too"
        );
    }

    #[test]
    fn anything_else_is_refused() {
        for bad in [
            String::new(),
            "not base64!".into(),
            encode(&serde_json::json!({ "v": 2, "run": "r1", "point": "step_panel" })),
            encode(&serde_json::json!({ "v": 1, "point": "step_panel" })),
            encode(&serde_json::json!([1, 2])),
            "A".repeat(MAX_CONTEXT_BYTES + 1),
        ] {
            assert!(FrameContext::decode(&bad).is_err(), "{bad:?}");
        }
    }
}
