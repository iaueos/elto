use std::fs;
use std::path::Path;

use anyhow::{Context, Result};
use serde::de::{self, Visitor};
use serde::{Deserialize, Deserializer};

#[derive(Debug, Deserialize)]
pub struct PipelineConfig {
    pub tasks: Vec<TaskConfig>,
}

#[derive(Debug, Deserialize)]
pub struct TaskConfig {
    pub name: String,
    pub source: String,
    pub target: String,
    #[serde(default = "default_batch_size")]
    pub batch_size: usize,
    #[serde(
        rename = "data-transfer",
        default = "default_data_transfer",
        deserialize_with = "deserialize_yes_no_bool"
    )]
    pub data_transfer: bool,
    #[serde(default)]
    pub tables: Vec<String>,
}

fn default_batch_size() -> usize {
    1000
}

fn default_data_transfer() -> bool {
    true
}

fn deserialize_yes_no_bool<'de, D>(deserializer: D) -> Result<bool, D::Error>
where
    D: Deserializer<'de>,
{
    struct YesNoBoolVisitor;

    impl<'de> Visitor<'de> for YesNoBoolVisitor {
        type Value = bool;

        fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
            formatter.write_str("a boolean or yes/no string")
        }

        fn visit_bool<E>(self, value: bool) -> Result<bool, E> {
            Ok(value)
        }

        fn visit_str<E>(self, value: &str) -> Result<bool, E>
        where
            E: de::Error,
        {
            match value.trim().to_ascii_lowercase().as_str() {
                "yes" | "true" => Ok(true),
                "no" | "false" => Ok(false),
                _ => Err(E::custom(format!("invalid boolean value: {value}"))),
            }
        }
    }

    deserializer.deserialize_any(YesNoBoolVisitor)
}

pub fn load_config(path: &Path) -> Result<PipelineConfig> {
    let contents = fs::read_to_string(path)
        .with_context(|| format!("failed to read task file {}", path.display()))?;
    serde_saphyr::from_str(&contents)
        .with_context(|| format!("failed to parse yaml from {}", path.display()))
}
