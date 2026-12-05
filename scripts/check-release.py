#!/usr/bin/env python3
"""Check the release baseline: versions, locks, schemas, licenses and metadata."""
import argparse
import json
from pathlib import Path
import re
import tomllib

ROOT = Path(__file__).resolve().parents[1]
PACKAGE = "solaris-agent"
SEMVER = r"[0-9]+\.[0-9]+\.[0-9]+"


def load_json(relative):
    path = ROOT / relative
    assert path.is_file(), f"{relative}: file missing"
    return json.loads(path.read_text())


def load_toml(relative):
    path = ROOT / relative
    assert path.is_file(), f"{relative}: file missing"
    return tomllib.loads(path.read_text())


def required_text(mapping, field, label):
    value = mapping.get(field)
    assert isinstance(value, str) and value.strip(), f"{label}: {field} must be a non-empty string"
    return value


def repository_url(value):
    if isinstance(value, str):
        return value.strip()
    if isinstance(value, dict):
        url = value.get("url")
        return url.strip() if isinstance(url, str) else ""
    return ""


def _extract_readme_release(path, label):
    text = path.read_text()
    overall = re.findall(
        rf"(?:Current release version:\s*|当前整体版本为\s*)\*\*`({SEMVER})`\*\*",
        text,
    )
    assert len(overall) == 1, (
        f"{label}: expected exactly one release version declaration "
        f"('Current release version: **`X.Y.Z`**' or '当前整体版本为 **`X.Y.Z`**'), "
        f"found {len(overall)}"
    )
    version = overall[0]
    mappings = re.findall(r"^\| `([^`]+)` \| `([^`]+)` \| `([^`]+)` \|", text, re.M)
    schema_rows = [
        (schema, revision)
        for release, schema, revision in mappings
        if release == version and not re.fullmatch(SEMVER, schema)
    ]
    assert schema_rows, f"{label}: no shared schema rows for overall version {version}"
    schemas = dict(schema_rows)
    assert len(schemas) == len(schema_rows), f"{label}: duplicate shared schema rows for {version}"
    return text, version, schemas


def check(tag=None):
    readme, version, schemas = _extract_readme_release(ROOT / "README.md", "README.md")
    if tag is not None:
        assert tag == f"v{version}", f"tag {tag!r} does not match v{version}"

    zh_readme_path = ROOT / "README.zh-CN.md"
    zh_readme = None
    if zh_readme_path.is_file():
        zh_readme, zh_version, zh_schemas = _extract_readme_release(zh_readme_path, "README.zh-CN.md")
        assert zh_version == version, (
            f"README.zh-CN.md: overall version {zh_version!r} differs from README.md {version!r}"
        )
        assert zh_schemas == schemas, (
            f"README.zh-CN.md: shared schema table differs from README.md"
        )

    npm = load_json("typescript/package.json")
    python = load_toml("python/pyproject.toml")
    rust = load_toml("rust/Cargo.toml")
    python_project = python.get("project")
    rust_package = rust.get("package")
    assert isinstance(python_project, dict), "python/pyproject.toml: [project] table missing"
    assert isinstance(rust_package, dict), "rust/Cargo.toml: [package] table missing"

    names = {
        "typescript/package.json": required_text(npm, "name", "typescript/package.json"),
        "python/pyproject.toml": required_text(python_project, "name", "python/pyproject.toml [project]"),
        "rust/Cargo.toml": required_text(rust_package, "name", "rust/Cargo.toml [package]"),
    }
    for manifest, name in names.items():
        assert name == PACKAGE, f"{manifest}: package name {name!r} must be {PACKAGE!r}"

    version_sources = {
        "typescript": ("typescript/package.json", required_text(npm, "version", "typescript/package.json")),
        "python": ("python/pyproject.toml", required_text(python_project, "version", "python/pyproject.toml [project]")),
        "rust": ("rust/Cargo.toml", required_text(rust_package, "version", "rust/Cargo.toml [package]")),
    }
    package_versions = {language: package_version for language, (_, package_version) in version_sources.items()}
    for language, (manifest, package_version) in version_sources.items():
        assert re.fullmatch(SEMVER, package_version), f"{manifest}: invalid package version {package_version!r}"
        assert package_version == version, (
            f"{manifest}: package version {package_version!r} differs from README overall version {version!r}"
        )
    assert not npm.get("private", False), "typescript/package.json: private must not be true"

    npm_lock = load_json("typescript/package-lock.json")
    npm_lock_packages = npm_lock.get("packages")
    assert isinstance(npm_lock_packages, dict), "typescript/package-lock.json: packages table missing"
    npm_lock_root = npm_lock_packages.get("")
    assert isinstance(npm_lock_root, dict), 'typescript/package-lock.json: packages[""] entry missing'
    assert npm_lock.get("version") == package_versions["typescript"], (
        f"typescript/package-lock.json: version {npm_lock.get('version')!r} "
        f"!= {package_versions['typescript']!r}"
    )
    assert npm_lock_root.get("version") == package_versions["typescript"], (
        f'typescript/package-lock.json: packages[""].version '
        f"{npm_lock_root.get('version')!r} != {package_versions['typescript']!r}"
    )

    for relative, language in (("python/uv.lock", "python"), ("rust/Cargo.lock", "rust")):
        packages = load_toml(relative).get("package")
        assert isinstance(packages, list), f"{relative}: [[package]] entries missing"
        own = [package for package in packages if package.get("name") == PACKAGE]
        assert len(own) == 1, f"{relative}: expected exactly one {PACKAGE!r} package, found {len(own)}"
        assert own[0].get("version") == package_versions[language], (
            f"{relative}: {PACKAGE} version {own[0].get('version')!r} "
            f"!= {package_versions[language]!r}"
        )
        if language == "python":
            extras = own[0].get("optional-dependencies")
            assert isinstance(extras, dict), "python/uv.lock: optional-dependencies missing"
            for extra in ("dev", "mcp", "aiohttp"):
                assert extra in extras, f"python/uv.lock: missing extra {extra!r}"

    package_row = "| " + " | ".join(
        f"`{value}`" for value in (version, package_versions["typescript"],
                                   package_versions["python"], package_versions["rust"])
    ) + " |"
    assert package_row in readme, f"README.md: language package mapping row missing or wrong: {package_row}"
    if zh_readme is not None:
        assert package_row in zh_readme, f"README.zh-CN.md: language package mapping row missing or wrong: {package_row}"

    declared = {}
    for path in sorted((ROOT / "openspec/specs").glob("*/spec.md")):
        if path.parent.name == "multilanguage-sdk":
            continue  # Governance contract, not a shared data schema.
        relative = path.relative_to(ROOT)
        declarations = re.findall(rf"共同 Schema：`([^@`]+)@({SEMVER})`", path.read_text())
        assert len(declarations) == 1, (
            f"{relative}: expected exactly one shared schema declaration, found {len(declarations)}"
        )
        name, revision = declarations[0]
        assert name == path.parent.name, (
            f"{relative}: schema identity {name!r} does not match directory {path.parent.name!r}"
        )
        declared[name] = revision

    only_readme = sorted(schemas.keys() - declared.keys())
    only_specs = sorted(declared.keys() - schemas.keys())
    version_diff = {
        name: (schemas[name], declared[name])
        for name in schemas.keys() & declared.keys()
        if schemas[name] != declared[name]
    }
    assert schemas == declared, (
        "README/spec shared schema mismatch: "
        f"README-only={only_readme}, specs-only={only_specs}, version-diff={version_diff}"
    )

    license_path = ROOT / "LICENSE"
    assert license_path.is_file(), "LICENSE: file missing"
    license_bytes = license_path.read_bytes()
    assert license_bytes.strip(), "LICENSE: file is empty"
    for language in package_versions:
        path = ROOT / language / "LICENSE"
        relative = path.relative_to(ROOT)
        assert path.is_file(), f"{relative}: file missing"
        assert path.read_bytes() == license_bytes, f"{relative}: content differs from LICENSE"
    license_text = license_bytes.decode("utf-8").casefold()
    assert "proprietary" in license_text and "all rights reserved" in license_text, (
        "LICENSE: expected a Proprietary / All rights reserved notice"
    )

    required_text(npm, "description", "typescript/package.json")
    required_text(npm, "license", "typescript/package.json")
    assert repository_url(npm.get("repository")), "typescript/package.json: repository.url must be non-empty"

    required_text(python_project, "description", "python/pyproject.toml [project]")
    readme_declaration = python_project.get("readme")
    assert (
        isinstance(readme_declaration, str) and readme_declaration.strip()
    ) or (
        isinstance(readme_declaration, dict)
        and any(
            isinstance(readme_declaration.get(key), str) and readme_declaration[key].strip()
            for key in ("file", "text")
        )
    ), "python/pyproject.toml: [project] readme must be non-empty"
    python_license = python_project.get("license")
    assert isinstance(python_license, dict) and python_license.get("file") == "LICENSE", (
        'python/pyproject.toml: [project] license must be { file = "LICENSE" }'
    )
    python_urls = python_project.get("urls")
    assert isinstance(python_urls, dict), "python/pyproject.toml: [project.urls] table missing"
    required_text(python_urls, "Repository", "python/pyproject.toml [project.urls]")

    required_text(rust_package, "description", "rust/Cargo.toml [package]")
    required_text(rust_package, "repository", "rust/Cargo.toml [package]")
    required_text(rust_package, "readme", "rust/Cargo.toml [package]")
    assert rust_package.get("license-file") == "LICENSE", (
        'rust/Cargo.toml: [package] license-file must be "LICENSE"'
    )
    include = rust_package.get("include")
    assert isinstance(include, list) and any(
        isinstance(entry, str) and entry.strip("/") == "LICENSE" for entry in include
    ), "rust/Cargo.toml: [package] include must contain LICENSE"

    print(
        f"SDK {version}; 包版本 typescript={package_versions['typescript']} "
        f"python={package_versions['python']} rust={package_versions['rust']}; "
        f"schema={len(schemas)}; 许可证=Proprietary / All rights reserved; 锁文件=一致"
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--tag", help="Release tag, e.g. v0.1.0")
    check(parser.parse_args().tag)
