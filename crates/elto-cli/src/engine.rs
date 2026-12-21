use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use anyhow::{Context, Result};

use crate::config::PipelineConfig;
use crate::loader::{extract_scheme, resolve_driver_path, LoadedDriver};
use crate::messages::MessageKey;

pub fn run_pipeline(cfg: &PipelineConfig) -> Result<()> {
    let mut cache: HashMap<String, Arc<LoadedDriver>> = HashMap::new();

    for task in &cfg.tasks {
        println!("{}", MessageKey::TaskStart { name: task.name.clone() });

        let source_scheme = extract_scheme(&task.source)
            .with_context(|| format!("task={} invalid source URI", task.name))?;
        let source_driver = get_or_load_driver(&source_scheme, &mut cache)
            .with_context(|| format!("task={} failed loading source driver", task.name))?;
        let source_conn = source_driver
            .connect_source(&task.source)
            .with_context(|| {
                format!(
                    "task={} driver={} connect_source failed",
                    task.name,
                    source_driver.path().display()
                )
            })?;

        let tables = if task.tables.is_empty() {
            source_conn.list_tables().with_context(|| {
                format!(
                    "task={} driver={} list_tables failed",
                    task.name,
                    source_driver.path().display()
                )
            })?
        } else {
            task.tables.clone()
        };

        println!("{}", MessageKey::ProcessingObject { object: "__objects__".to_string() });
        let objects = source_conn.read_objects().with_context(|| {
            format!(
                "task={} driver={} read_objects failed",
                task.name,
                source_driver.path().display()
            )
        })?;
        let default_schema = default_schema_for_scheme(&source_scheme);
        let single_schema = has_single_source_schema(&tables, default_schema);

        if !task.data_transfer {
            let target_tables: Vec<String> = tables
                .iter()
                .map(|t| resolve_target_table(t, default_schema, single_schema))
                .collect();
            println!(
                "{}",
                MessageKey::PlanOnly {
                    task: task.name.clone(),
                    source: task.source.clone(),
                    target: task.target.clone(),
                    batch_size: task.batch_size,
                    objects_count: objects.num_rows(),
                    tables: target_tables,
                }
            );
            continue;
        }

        let target_scheme = extract_scheme(&task.target)
            .with_context(|| format!("task={} invalid target URI", task.name))?;
        let target_driver = get_or_load_driver(&target_scheme, &mut cache)
            .with_context(|| format!("task={} failed loading target driver", task.name))?;
        let target_conn = target_driver
            .connect_target(&task.target)
            .with_context(|| {
                format!(
                    "task={} driver={} connect_target failed",
                    task.name,
                    target_driver.path().display()
                )
            })?;

        target_conn.write_objects(&objects).with_context(|| {
            format!(
                "task={} driver={} write_objects failed",
                task.name,
                target_driver.path().display()
            )
        })?;

        for source_table in &tables {
            let target_table = resolve_target_table(source_table, default_schema, single_schema);
            println!("{}", MessageKey::ProcessingObject { object: target_table.clone() });

            let columns = source_conn.read_columns(source_table).with_context(|| {
                format!(
                    "task={} table={} driver={} read_columns failed",
                    task.name,
                    source_table,
                    source_driver.path().display()
                )
            })?;
            target_conn
                .ensure_table(&target_table, &columns)
                .with_context(|| {
                    format!(
                        "task={} table={} driver={} ensure_table failed",
                        task.name,
                        target_table,
                        target_driver.path().display()
                    )
                })?;

            let mut total_rows = 0usize;
            loop {
                let batch = source_conn
                    .read_batch(source_table, task.batch_size)
                    .with_context(|| {
                        format!(
                            "task={} table={} offset={} driver={} read_batch failed",
                            task.name,
                            source_table,
                            total_rows,
                            source_driver.path().display()
                        )
                    })?;
                if batch.num_rows() == 0 {
                    break;
                }
                let batch_len = batch.num_rows();
                target_conn
                    .write_batch(&target_table, &batch)
                    .with_context(|| {
                        format!(
                            "task={} table={} offset={} driver={} write_batch failed",
                            task.name,
                            target_table,
                            total_rows,
                            target_driver.path().display()
                        )
                    })?;
                total_rows += batch_len;
            }

            target_conn.finish_table(&target_table).with_context(|| {
                format!(
                    "task={} table={} driver={} finish_table failed",
                    task.name,
                    target_table,
                    target_driver.path().display()
                )
            })?;
            println!(
                "{}",
                MessageKey::TableCompleted {
                    table: target_table,
                    rows: total_rows
                }
            );
        }
    }

    Ok(())
}

fn get_or_load_driver(
    scheme: &str,
    cache: &mut HashMap<String, Arc<LoadedDriver>>,
) -> Result<Arc<LoadedDriver>> {
    if let Some(driver) = cache.get(scheme) {
        return Ok(Arc::clone(driver));
    }
    let path = resolve_driver_path(scheme);
    let driver = LoadedDriver::load(&path)?;
    cache.insert(scheme.to_string(), Arc::clone(&driver));
    Ok(driver)
}

fn default_schema_for_scheme(scheme: &str) -> Option<&'static str> {
    match scheme {
        "mssql" => Some("dbo"),
        "postgres" => Some("public"),
        "duckdb" | "sqlite" => Some("main"),
        _ => None,
    }
}

fn has_single_source_schema(tables: &[String], default_schema: Option<&str>) -> bool {
    let mut schemas = HashSet::new();
    for table in tables {
        if let Some((schema, _)) = table.split_once('.') {
            schemas.insert(schema.to_ascii_lowercase());
        } else if let Some(def) = default_schema {
            schemas.insert(def.to_ascii_lowercase());
        }
    }
    schemas.len() <= 1
}

fn resolve_target_table(
    source_table: &str,
    default_schema: Option<&str>,
    single_schema: bool,
) -> String {
    if let Some((schema, name)) = source_table.split_once('.') {
        if single_schema || default_schema.is_some_and(|d| schema.eq_ignore_ascii_case(d)) {
            return name.to_string();
        }
    }
    source_table.to_string()
}
