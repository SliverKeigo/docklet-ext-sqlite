#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
cargo build --release --bin docklet-driver-sqlite
rm -rf dist/sqlite
mkdir -p dist/sqlite
exe=docklet-driver-sqlite
[ -f "target/release/${exe}.exe" ] && exe="${exe}.exe"
cp "target/release/$exe" "dist/sqlite/$exe"
cp manifest.json dist/sqlite/
echo "$(pwd)/dist/sqlite"
