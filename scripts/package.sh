#!/usr/bin/env bash
set -euo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
root_dir="$(cd "$script_dir/.." && pwd)"
cd "$root_dir"

cargo build --release --workspace

dist_dir="$root_dir/dist/elto"
drivers_dir="$dist_dir/drivers"
rm -rf "$dist_dir"
mkdir -p "$drivers_dir"

if [[ -f "target/release/elto" ]]; then
  cp "target/release/elto" "$dist_dir/"
elif [[ -f "target/release/aelt" ]]; then
  cp "target/release/aelt" "$dist_dir/"
else
  echo "main executable not found in target/release" >&2
  exit 1
fi

shopt -s nullglob
for lib in target/release/libelto_*.so target/release/libelto_*.dylib target/release/libaelt_*.so target/release/libaelt_*.dylib; do
  base="$(basename "$lib")"
  if [[ "$base" == *template* ]]; then
    continue
  fi
  cp "$lib" "$drivers_dir/"
done

for shared_dir in drivers/elto-duckdb/shared-lib drivers/aelt-duckdb/shared-lib "${DUCKDB_LIB_DIR:-}" "${SQLITE3_LIB_DIR:-}"; do
  [[ -n "$shared_dir" && -d "$shared_dir" ]] || continue
  for shared in "$shared_dir"/*.so* "$shared_dir"/*.dylib; do
    cp -a "$shared" "$dist_dir/"
  done
done

echo "packaged x-copy bundle at $dist_dir"
