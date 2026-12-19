//! Hub manifests pin cheap open-weight OpenRouter models, not Claude.

fn toml_block(raw: &str) -> &str {
    let start = raw
        .find("pulseblade.toml: |")
        .expect("ConfigMap holds pulseblade.toml");
    let rest = &raw[start..];
    rest.split("\n---").next().expect("toml block")
}

fn assert_open_pilot_tiers(raw: &str, path: &str) {
    let toml = toml_block(raw);
    assert!(
        !toml.contains("anthropic/claude"),
        "{path} still pins Claude"
    );
    let triage = toml
        .split("[[pilot.tiers]]")
        .find(|block| block.contains("name = \"triage\""))
        .unwrap_or_else(|| panic!("{path} missing triage tier"));
    let investigate = toml
        .split("[[pilot.tiers]]")
        .find(|block| block.contains("name = \"investigate\""))
        .unwrap_or_else(|| panic!("{path} missing investigate tier"));
    assert!(
        triage.contains("z-ai/glm-5.3-flash"),
        "{path} triage should be glm-5.3-flash"
    );
    assert!(
        investigate.contains("z-ai/glm-5.3\""),
        "{path} investigate should start with glm-5.3"
    );
    assert!(
        investigate.contains("qwen/qwen3.8-27b"),
        "{path} investigate fallback should be qwen3.8-27b"
    );
}

#[test]
fn poc_hub_uses_open_weight_pilot_models() {
    assert_open_pilot_tiers(
        include_str!("../../../deploy/k8s/hub.yaml"),
        "deploy/k8s/hub.yaml",
    );
}

#[test]
fn prod_hub_uses_open_weight_pilot_models() {
    assert_open_pilot_tiers(
        include_str!("../../../deploy/k8s/prod/hub.yaml"),
        "deploy/k8s/prod/hub.yaml",
    );
}
