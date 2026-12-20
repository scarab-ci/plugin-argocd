//! `manifest.json` is what an org admin installs this plugin with: it must
//! parse as core's `PluginManifest`, pass its checks and be admitted, and
//! declare the `wait-live` gate with the inputs the plugin reads and the
//! output it sends, the step panel the plugin serves, the link slot the
//! panel's "Open in Argo CD" opens, and an `argocd` slot that holds several
//! connections.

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
    assert!(manifest.config_keys.is_empty());
}

#[test]
fn the_manifest_declares_the_dashboard_link_the_panel_opens() {
    // Read as JSON: the admin's bind form starts from the `argocd`
    // connection's URL. That the panel names this slot is checked by
    // `src/ui/assets/links.test.mjs` (`node --test`).
    let manifest: serde_json::Value =
        serde_json::from_str(include_str!("../manifest.json")).unwrap();
    let links = manifest["links"].as_object().expect("a links map");
    assert_eq!(links.keys().collect::<Vec<_>>(), ["dashboard"]);
    assert_eq!(links["dashboard"]["prefill_from_connection"], "argocd");
    // A gate's panel opens the Argo CD of the connection the gate chose.
    assert_eq!(links["dashboard"]["per_connection_of"], "argocd");
}

#[test]
fn the_argocd_slot_holds_several_connections() {
    let manifest: PluginManifest =
        serde_json::from_str(include_str!("../manifest.json")).expect("a PluginManifest");
    let slot = manifest
        .connections
        .iter()
        .find(|c| c.name == "argocd")
        .expect("the `argocd` slot");
    assert!(slot.multiple, "one installation reads several Argo CDs");
}
