#!/usr/bin/env python3
"""Check package/lock versions and the shared schema mapping before packaging."""
import argparse
import json
from pathlib import Path
import re
import tomllib

ROOT = Path(__file__).resolve().parents[1]


def check(tag=None):
    readme = (ROOT / "README.md").read_text()
    current = re.search(r"当前整体开发版本为 \*\*`([0-9]+\.[0-9]+\.[0-9]+)`\*\*", readme)
    assert current, "README overall version missing"
    version = current[1]
    npm = json.loads((ROOT / "typescript/package.json").read_text())
    python = tomllib.loads((ROOT / "python/pyproject.toml").read_text())
    rust = tomllib.loads((ROOT / "rust/Cargo.toml").read_text())
    package_versions = (npm["version"], python["project"]["version"], rust["package"]["version"])
    assert not npm.get("private", False), "npm package is marked unpublishable"
    if tag is not None:
        assert tag == f"v{version}", f"tag {tag!r} does not match v{version}"

    npm_lock = json.loads((ROOT / "typescript/package-lock.json").read_text())
    assert npm_lock["version"] == npm_lock["packages"][""]["version"] == package_versions[0], "npm lock version mismatch"
    for path, package_version in zip(("python/uv.lock", "rust/Cargo.lock"), package_versions[1:]):
        packages = tomllib.loads((ROOT / path).read_text())["package"]
        own = [package for package in packages if package["name"] == "solaris-agent"]
        assert len(own) == 1 and own[0]["version"] == package_version, f"{path}: package version mismatch"

    package_row = "| " + " | ".join(f"`{value}`" for value in (version, *package_versions)) + " |"
    assert package_row in readme, "README language package mapping missing"
    mappings = re.findall(r"^\| `([^`]+)` \| `([^`]+)` \| `([^`]+)` \|", readme, re.M)
    schemas = {name: revision for release, name, revision in mappings if release == version and not re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+", name)}
    declared = {}
    for path in sorted((ROOT / "openspec/specs").glob("*/spec.md")):
        if path.parent.name == "multilanguage-sdk":
            continue  # Governance contract, not a shared data schema.
        declaration = re.search(r"共同 Schema：`([^@`]+)@([0-9]+\.[0-9]+\.[0-9]+)`", path.read_text())
        assert declaration and declaration[1] == path.parent.name, f"{path}: missing schema identity"
        declared[declaration[1]] = declaration[2]
    assert schemas == declared, f"README/spec schema mismatch: {schemas!r} != {declared!r}"
    print(f"SDK {version}: 3 packages/locks and {len(schemas)} schema mappings agree")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--tag", help="Release tag, e.g. v0.1.0")
    check(parser.parse_args().tag)
