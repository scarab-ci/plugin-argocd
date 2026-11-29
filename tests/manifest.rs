//! `manifest.json` is what an org admin installs this plugin with: it must
//! parse as core's `PluginManifest` and pass its checks, and declare the
//! `wait-live` gate with the inputs the plugin reads and the output it sends.

use scarab_plugin::PluginManifest;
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
}
