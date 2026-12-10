"""Writes driver.json, the release's entry for Docklet's driver registry.

Usage: driver_entry.py <tag> <owner/repo> <package.tar.gz>...
Each package is named docklet-driver-<id>-<version>-<platform>.tar.gz.
Docklet reads it from releases/latest/download/driver.json and checks the
package it downloads against the sha256 here.
"""
import hashlib
import json
import os
import sys

tag, repo, *packages = sys.argv[1:]
with open("manifest.json", encoding="utf-8") as f:
    manifest = json.load(f)
if tag != "v" + manifest["version"]:
    sys.exit(f"tag {tag} does not match manifest version {manifest['version']}")

entry = {key: manifest[key] for key in ("id", "kind", "name", "description", "version", "apiVersion")}
entry["packages"] = {}
prefix = f"docklet-driver-{manifest['id']}-{manifest['version']}-"
for path in packages:
    name = os.path.basename(path)
    if not (name.startswith(prefix) and name.endswith(".tar.gz")):
        sys.exit(f"unexpected package name {name}")
    platform = name[len(prefix):-len(".tar.gz")]
    with open(path, "rb") as f:
        data = f.read()
    entry["packages"][platform] = {
        "url": f"https://github.com/{repo}/releases/download/{tag}/{name}",
        "sha256": hashlib.sha256(data).hexdigest(),
        "size": len(data),
    }
json.dump(entry, sys.stdout, ensure_ascii=False, indent=2)
print()
