//! `manifest.json` is what an org admin installs this plugin with: it must
//! parse as core's `PluginManifest`, pass its checks and be admitted, and
//! declare the `wait-live` gate with the inputs the plugin reads and the
//! output it sends, and the step panel the plugin serves.

use scarab_plugin::{admit_for_mmp, PluginManifest, UiExtensionPoint};
use scarab_plugin_argocd::gates::WAIT_LIVE;

#[test]
fn the_manifest_is_a_valid_plugin_manifest() {
    let manifest: PluginManifest =
        serde_json::from_str(include_str!("../manifest.json")).expect("a PluginManifest");
    manifest.validate().expect("a valid manifest");
    assert_eq!(manifest.plugin, "argocd");
    let gate = &manifest.gates[WAIT_LIVE];
    let inputs: Vec<&str> = gate
        .interface
        .inputs
        .iter()
        .map(|p| p.name.as_str())
        .collect();
    assert_eq!(inputs, ["app", "image"]);
    let outputs: Vec<&str> = gate
        .interface
        .outputs
        .iter()
        .map(|o| o.name.as_str())
        .collect();
    assert_eq!(outputs, ["revision"]);
    admit_for_mmp(&manifest).expect("admitted");
}

#[test]
fn the_manifest_declares_the_step_panel_the_plugin_serves() {
    let manifest: PluginManifest =
        serde_json::from_str(include_str!("../manifest.json")).expect("a PluginManifest");
    let panel = manifest
        .ui_at(UiExtensionPoint::StepPanel)
        .expect("a step_panel entry");
    // `ui::router` serves `/ui/step.html`.
    assert_eq!(panel.entry, "step.html");
    assert!(manifest.ui_at(UiExtensionPoint::RunPanel).is_none());
    assert!(manifest.config_keys.iter().any(|k| k == "ARGOCD_UI_URL"));
}
