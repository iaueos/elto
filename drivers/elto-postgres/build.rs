use std::path::{Path, PathBuf};

fn find_profile_dir(out_dir: &Path) -> Option<&Path> {
    out_dir
        .ancestors()
        .find(|p| p.file_name().and_then(|n| n.to_str()) == Some("build"))
        .and_then(|build_dir| build_dir.parent())
}

fn main() {
    let sql_name = "elto_postgres.sql";
    println!("cargo:rerun-if-changed={sql_name}");
    if let Ok(out_dir) = std::env::var("OUT_DIR") {
        let out_path = PathBuf::from(out_dir);
        if let Some(profile_dir) = find_profile_dir(&out_path) {
            let src = PathBuf::from(sql_name);
            let dst = profile_dir.join(sql_name);
            std::fs::copy(&src, &dst).unwrap_or_else(|e| {
                panic!("failed to copy {} to {}: {e}", src.display(), dst.display())
            });
        }
    }
}
