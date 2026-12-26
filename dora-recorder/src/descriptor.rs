//! The robot's dataflow YAML as it is stored in a recording.

use dora_message::descriptor::{Descriptor, EnvValue};
use eyre::Result;
use std::collections::BTreeMap;

const REDACTED: &str = "<redacted>";

/// dora passes a module's `params` to each of its nodes under this `env` prefix.
const PARAM_ENV_PREFIX: &str = "PARAM_";

/// Serializes the dataflow with every environment variable value replaced.
///
/// Recordings are uploaded and shared, and `env` commonly holds credentials.
/// The variable names are kept. Module `params` are treated the same way. dora
/// also inserts them into the `args` of the module's nodes, so those are
/// replaced as a whole: a short value cannot be found in them reliably.
pub fn redacted_yaml(descriptor: &Descriptor) -> Result<String> {
    let mut descriptor = descriptor.clone();
    redact_env(&mut descriptor.env);
    for node in &mut descriptor.nodes {
        let has_params = node
            .env
            .iter()
            .flat_map(BTreeMap::keys)
            .any(|name| name.starts_with(PARAM_ENV_PREFIX));
        if has_params && let Some(args) = &mut node.args {
            *args = REDACTED.into();
        }
        redact_env(&mut node.env);
        for value in node.params.values_mut() {
            *value = REDACTED.into();
        }
    }
    Ok(serde_yaml::to_string(&descriptor)?)
}

fn redact_env(env: &mut Option<BTreeMap<String, EnvValue>>) {
    for value in env.iter_mut().flat_map(BTreeMap::values_mut) {
        *value = EnvValue::String(REDACTED.into());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn env_values_are_replaced_and_everything_else_is_kept() {
        let descriptor: Descriptor = serde_yaml::from_str(
            r#"
env: { SHARED_TOKEN: s3cret-global }
nodes:
  - id: cam
    path: cam.py
    args: --fps 30
    outputs: [image]
    env: { API_KEY: s3cret-node, PORT: 48151, DEBUG: true }
  - id: arm
    path: arm.py
    inputs:
      env: { source: cam/image, queue_size: 7 }
"#,
        )
        .unwrap();

        let yaml = redacted_yaml(&descriptor).unwrap();

        assert!(
            !yaml.contains("s3cret") && !yaml.contains("48151"),
            "{yaml}"
        );
        let value: serde_yaml::Value = serde_yaml::from_str(&yaml).unwrap();
        assert_eq!(value["env"]["SHARED_TOKEN"], REDACTED);
        let cam = &value["nodes"][0];
        for name in ["API_KEY", "PORT", "DEBUG"] {
            assert_eq!(cam["env"][name], REDACTED);
        }
        assert_eq!(cam["args"], "--fps 30");
        assert_eq!(value["nodes"][1]["inputs"]["env"]["queue_size"], 7);
    }

    #[test]
    fn module_params_are_replaced() {
        let descriptor: Descriptor =
            serde_yaml::from_str("nodes: [{ id: m, module: m.yml, params: { password: s3cret } }]")
                .unwrap();

        let yaml = redacted_yaml(&descriptor).unwrap();

        assert!(
            yaml.contains("password") && !yaml.contains("s3cret"),
            "{yaml}"
        );
    }

    #[test]
    fn args_of_expanded_module_nodes_are_replaced() {
        // What dora makes of `args: --token $PARAM_TOKEN` in a module.
        let descriptor: Descriptor = serde_yaml::from_str(
            "nodes: [{ id: m.inner, path: a.py, args: --token s3cret, env: { PARAM_TOKEN: s3cret } }]",
        )
        .unwrap();

        let yaml = redacted_yaml(&descriptor).unwrap();

        assert!(
            yaml.contains("PARAM_TOKEN") && !yaml.contains("s3cret"),
            "{yaml}"
        );
    }
}
