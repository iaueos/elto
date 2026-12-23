use std::collections::HashMap;
use std::ffi::{c_char, CStr};
use std::path::{Path, PathBuf};

/// Parsed collection of named sql queries loaded from a driver resource file.
#[derive(Debug, Clone)]
pub struct QueryBook {
    queries: HashMap<String, String>,
    source_path: String,
}

impl QueryBook {
    /// Parse a single .sql file containing sections marked with `-- @query <name>`.
    pub fn parse(text: &str, source_label: &str) -> Result<Self, String> {
        let mut queries: HashMap<String, String> = HashMap::new();
        let mut current_name: Option<String> = None;
        let mut current_lines: Vec<&str> = Vec::new();

        for raw_line in text.lines() {
            let trimmed = raw_line.trim();
            if let Some(rest) = trimmed.strip_prefix("-- @query") {
                let is_sep = rest.is_empty() || rest.starts_with(char::is_whitespace);
                if is_sep {
                    if let Some(prev_name) = current_name.take() {
                        insert_section(&mut queries, prev_name, &current_lines, source_label)?;
                        current_lines.clear();
                    }
                    let next_name = rest.trim();
                    if next_name.is_empty() {
                        return Err(format!(
                            "empty query name after '-- @query' in {source_label}"
                        ));
                    }
                    current_name = Some(next_name.to_string());
                    continue;
                }
            }
            if current_name.is_some() {
                current_lines.push(raw_line);
            }
        }

        if let Some(last_name) = current_name.take() {
            insert_section(&mut queries, last_name, &current_lines, source_label)?;
        }

        if queries.is_empty() {
            return Err(format!(
                "no '-- @query <name>' sections found in {source_label}"
            ));
        }

        Ok(Self {
            queries,
            source_path: source_label.to_string(),
        })
    }

    /// Load `<driver_stem>.sql` from explicit_dir, ELTO_SQL_DIR, exe dir, or ./drivers.
    pub fn load_for_driver(
        driver_stem: &str,
        explicit_dir: Option<&Path>,
    ) -> Result<Self, String> {
        let file_name = format!("{driver_stem}.sql");
        let mut searched: Vec<PathBuf> = Vec::new();

        if let Some(dir) = explicit_dir {
            let candidate = dir.join(&file_name);
            if candidate.is_file() {
                return Self::load_from_file(&candidate);
            }
            searched.push(candidate);
        }

        if let Some(env_dir) = std::env::var_os("ELTO_SQL_DIR") {
            let candidate = PathBuf::from(env_dir).join(&file_name);
            if candidate.is_file() {
                return Self::load_from_file(&candidate);
            }
            searched.push(candidate);
        }

        if let Ok(exe_path) = std::env::current_exe() {
            if let Some(exe_dir) = exe_path.parent() {
                let candidate = exe_dir.join(&file_name);
                if candidate.is_file() {
                    return Self::load_from_file(&candidate);
                }
                searched.push(candidate);
            }
        }

        let fallback = PathBuf::from("./drivers").join(&file_name);
        if fallback.is_file() {
            return Self::load_from_file(&fallback);
        }
        searched.push(fallback);

        let paths_str = searched
            .iter()
            .map(|p| p.display().to_string())
            .collect::<Vec<_>>()
            .join(", ");
        Err(format!(
            "sql resource file '{file_name}' not found; searched: {paths_str}"
        ))
    }

    /// Load and parse a .sql file directly from a known file path.
    pub fn load_from_file(path: &Path) -> Result<Self, String> {
        let label = path.display().to_string();
        let text = std::fs::read_to_string(path)
            .map_err(|e| format!("failed to read sql file {label}: {e}"))?;
        Self::parse(&text, &label)
    }

    /// Return the raw sql template for a named query.
    pub fn get(&self, name: &str) -> Result<&str, String> {
        self.queries
            .get(name)
            .map(|s| s.as_str())
            .ok_or_else(|| format!("missing query '{name}' in {}", self.source_path))
    }

    /// Render a named query by substituting `{{key}}` markers with provided values.
    pub fn render(&self, name: &str, vars: &[(&str, &str)]) -> Result<String, String> {
        let mut rendered = self.get(name)?.to_string();
        for (key, value) in vars {
            let token = format!("{{{{{key}}}}}");
            rendered = rendered.replace(&token, value);
        }
        if let Some(pos) = rendered.find("{{") {
            let snippet: String = rendered[pos..].chars().take(32).collect();
            return Err(format!(
                "unreplaced template marker in query '{name}' ({}) near '{snippet}'",
                self.source_path
            ));
        }
        if let Some(pos) = rendered.find("}}") {
            let snippet: String = rendered[pos..].chars().take(32).collect();
            return Err(format!(
                "stray closing marker in query '{name}' ({}) near '{snippet}'",
                self.source_path
            ));
        }
        Ok(rendered)
    }
}

fn insert_section(
    queries: &mut HashMap<String, String>,
    name: String,
    lines: &[&str],
    source_label: &str,
) -> Result<(), String> {
    if queries.contains_key(&name) {
        return Err(format!(
            "duplicate '-- @query {name}' section in {source_label}"
        ));
    }
    let start = lines.iter().position(|l| !l.trim().is_empty());
    let end = lines.iter().rposition(|l| !l.trim().is_empty());
    let body = match (start, end) {
        (Some(s), Some(e)) => lines[s..=e].join("\n"),
        _ => {
            return Err(format!(
                "empty '-- @query {name}' section in {source_label}"
            ));
        }
    };
    queries.insert(name, body);
    Ok(())
}

/// Convert a C string directory pointer passed by the host loader into a PathBuf.
///
/// # Safety
/// `dir` must be null or a valid nul-terminated utf-8 string pointer.
pub unsafe fn c_dir_to_pathbuf(dir: *const c_char) -> Option<PathBuf> {
    if dir.is_null() {
        return None;
    }
    CStr::from_ptr(dir)
        .to_str()
        .ok()
        .filter(|s| !s.is_empty())
        .map(PathBuf::from)
}

#[cfg(test)]
mod tests {
    use super::QueryBook;

    #[test]
    fn parse_and_preserve_comments() {
        let sql = "\
-- header comment ignored

-- @query list_tables

-- inner comment preserved
select name from sys.tables;

-- @query read_batch
select {{cols}} from {{table}}
";
        let book = QueryBook::parse(sql, "test.sql").expect("parse should succeed");
        assert_eq!(
            book.get("list_tables").unwrap(),
            "-- inner comment preserved\nselect name from sys.tables;"
        );
        let rendered = book
            .render("read_batch", &[("cols", "id, name"), ("table", "dbo.users")])
            .unwrap();
        assert_eq!(rendered, "select id, name from dbo.users");
    }

    #[test]
    fn reject_duplicate_and_empty_sections() {
        let dup = "-- @query a\nselect 1;\n-- @query a\nselect 2;\n";
        assert!(QueryBook::parse(dup, "dup.sql").is_err());

        let empty = "-- @query a\n\n-- @query b\nselect 2;\n";
        assert!(QueryBook::parse(empty, "empty.sql").is_err());
    }

    #[test]
    fn reject_unreplaced_marker() {
        let sql = "-- @query q\nselect {{a}} from {{b}}\n";
        let book = QueryBook::parse(sql, "m.sql").unwrap();
        let err = book.render("q", &[("a", "1")]).unwrap_err();
        assert!(err.contains("unreplaced template marker"));
    }
}
