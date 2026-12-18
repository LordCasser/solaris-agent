#!/usr/bin/env python3
"""Check the release baseline: versions, locks, schemas, licenses and metadata."""
import argparse
import json
from pathlib import Path
import re
import tomllib

ROOT = Path(__file__).resolve().parents[1]
PACKAGE = "solaris-agent"
GO_CORE_MODULE_BASE = "github.com/LordCasser/solaris-agent/go"
GO_MCP_MODULE_BASE = "github.com/LordCasser/solaris-agent/go/mcp"
GO_MIN_VERSION = (1, 24)
LICENSE_DIRS = ("typescript", "python", "rust", "go", "go/mcp")
SEMVER = r"[0-9]+\.[0-9]+\.[0-9]+"


def load_text(relative):
    path = ROOT / relative
    assert path.is_file(), f"{relative}: file missing"
    return path.read_text(encoding="utf-8")


def load_json(relative):
    return json.loads(load_text(relative))


def load_toml(relative):
    return tomllib.loads(load_text(relative))


def _strip_go_mod_comments(text):
    return "\n".join(line.split("//", 1)[0] for line in text.splitlines())


def _parse_go_mod_header(relative, text, expected_module):
    cleaned = _strip_go_mod_comments(text)
    modules = re.findall(r"^\s*module\s+(\S+)\s*$", cleaned, re.M)
    assert len(modules) == 1, f"{relative}: expected exactly one module directive, found {len(modules)}"
    assert modules[0] == expected_module, (
        f"{relative}: module {modules[0]!r} must be {expected_module!r}"
    )
    go_versions = re.findall(r"^\s*go\s+([0-9]+)\.([0-9]+)(?:\.([0-9]+))?\s*$", cleaned, re.M)
    assert len(go_versions) == 1, f"{relative}: expected exactly one go directive, found {len(go_versions)}"
    major, minor, _ = go_versions[0]
    assert (int(major), int(minor)) >= GO_MIN_VERSION, (
        f"{relative}: go version {major}.{minor} must be >= {GO_MIN_VERSION[0]}.{GO_MIN_VERSION[1]}"
    )
    return cleaned


def _parse_go_mod_requires(cleaned):
    requires = []
    in_require_block = False
    for raw_line in cleaned.splitlines():
        line = raw_line.strip()
        if not line:
            continue
        if in_require_block:
            if line == ")":
                in_require_block = False
                continue
            parts = line.split()
            if len(parts) >= 2:
                requires.append((parts[0], parts[1]))
            continue
        if re.fullmatch(r"require\s*\(", line):
            in_require_block = True
            continue
        match = re.fullmatch(r"require\s+(\S+)\s+(\S+)", line)
        if match:
            requires.append((match.group(1), match.group(2)))
    return requires


def _go_module_paths(spec_major):
    if spec_major >= 2:
        return f"{GO_CORE_MODULE_BASE}/v{spec_major}", f"{GO_MCP_MODULE_BASE}/v{spec_major}"
    return GO_CORE_MODULE_BASE, GO_MCP_MODULE_BASE


def _check_go_modules(spec_major):
    go_core_module, go_mcp_module = _go_module_paths(spec_major)
    core_mod_text = load_text("go/go.mod")
    _parse_go_mod_header("go/go.mod", core_mod_text, go_core_module)
    assert "modelcontextprotocol" not in core_mod_text.casefold(), (
        "go/go.mod: core Go module must not mention modelcontextprotocol"
    )
    core_sum = load_text("go/go.sum")
    assert core_sum.strip(), "go/go.sum: file is empty"

    mcp_mod_text = load_text("go/mcp/go.mod")
    mcp_cleaned = _parse_go_mod_header("go/mcp/go.mod", mcp_mod_text, go_mcp_module)
    assert re.search(r"^\s*replace(?:\s|\()", mcp_cleaned, re.M) is None, (
        "go/mcp/go.mod: must not contain any replace directive"
    )
    core_reqs = [ver for mod, ver in _parse_go_mod_requires(mcp_cleaned) if mod == go_core_module]
    assert len(core_reqs) == 1, (
        f"go/mcp/go.mod: expected exactly one require for {go_core_module}, found {len(core_reqs)}"
    )
    match = re.fullmatch(rf"v({SEMVER})", core_reqs[0])
    assert match is not None, (
        f"go/mcp/go.mod: {go_core_module} require {core_reqs[0]!r} must match vX.Y.Z"
    )
    mcp_sum = load_text("go/mcp/go.sum")
    assert mcp_sum.strip(), "go/mcp/go.sum: file is empty"
    go_version = match.group(1)

    go_work = load_text("go/go.work")
    work_cleaned = _strip_go_mod_comments(go_work)
    work_replaces = re.findall(
        rf"^\s*replace\s+{re.escape(go_core_module)}\s+v({SEMVER})\s+=>\s+\.\s*$",
        work_cleaned,
        re.M,
    )
    assert work_replaces == [go_version], (
        f"go/go.work: expected replace {go_core_module} v{go_version} => ., found {work_replaces!r}"
    )
    return go_version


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


def _parse_semver(version):
    parts = version.split(".")
    assert len(parts) == 3 and all(p.isdigit() for p in parts), f"invalid semver: {version!r}"
    return tuple(int(p) for p in parts)


def _extract_readme_release(path, label):
    text = path.read_text()
    overall = re.findall(
        rf"(?:Current (?:release version|spec baseline):\s*|当前(?:整体|根规格基线)版本为\s*)\*\*`({SEMVER})`\*\*",
        text,
    )
    assert len(overall) == 1, (
        f"{label}: expected exactly one spec baseline version declaration "
        f"('Current spec baseline: **`X.Y.Z`**' or '当前根规格基线版本为 **`X.Y.Z`**'), "
        f"found {len(overall)}"
    )
    version = overall[0]
    mappings = re.findall(r"^\| `([^`]+)` \| `([^`]+)` \| `([^`]+)` \|", text, re.M)
    schema_rows = [
        (schema, revision)
        for release, schema, revision in mappings
        if release == version and not re.fullmatch(SEMVER, schema)
    ]
    assert schema_rows, f"{label}: no shared schema rows for spec baseline {version}"
    schemas = dict(schema_rows)
    assert len(schemas) == len(schema_rows), f"{label}: duplicate shared schema rows for {version}"
    return text, version, schemas


def _check_tag(tag, spec_version, package_versions):
    spec_major, spec_minor, spec_patch = _parse_semver(spec_version)
    aligned_match = re.fullmatch(rf"v({SEMVER})", tag)
    if aligned_match:
        tag_ver = aligned_match.group(1)
        tag_major, tag_minor, tag_patch = _parse_semver(tag_ver)
        assert (tag_major, tag_minor) == (spec_major, spec_minor) and tag_patch >= spec_patch, (
            f"aligned tag {tag!r} must share MAJOR.MINOR with root spec baseline {spec_version!r} "
            f"and have PATCH >= {spec_patch}"
        )
        mismatched = {
            lang: ver for lang, ver in package_versions.items() if ver != tag_ver
        }
        assert not mismatched, (
            f"aligned tag {tag!r} requires all four languages at {tag_ver!r}, found {mismatched!r}"
        )
        return

    lang_match = re.fullmatch(rf"(typescript|python|rust|go|go/mcp)/v({SEMVER})", tag)
    assert lang_match is not None, (
        f"invalid tag {tag!r}: expected vX.Y.Z or <typescript|python|rust|go|go/mcp>/vX.Y.Z"
    )
    scope, tag_ver = lang_match.group(1), lang_match.group(2)
    lang = "go" if scope == "go/mcp" else scope
    assert package_versions[lang] == tag_ver, (
        f"tag {tag!r} does not match {lang} package version {package_versions[lang]!r}"
    )


def check(tag=None):
    readme, version, schemas = _extract_readme_release(ROOT / "README.md", "README.md")
    spec_major, spec_minor, spec_patch = _parse_semver(version)

    zh_readme_path = ROOT / "README.zh-CN.md"
    assert zh_readme_path.is_file(), "README.zh-CN.md: file missing"
    zh_readme, zh_version, zh_schemas = _extract_readme_release(zh_readme_path, "README.zh-CN.md")
    assert zh_version == version, (
        f"README.zh-CN.md: spec baseline {zh_version!r} differs from README.md {version!r}"
    )
    assert zh_schemas == schemas, (
        "README.zh-CN.md: shared schema table differs from README.md"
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

    go_version = _check_go_modules(spec_major)

    version_sources = {
        "typescript": ("typescript/package.json", required_text(npm, "version", "typescript/package.json")),
        "python": ("python/pyproject.toml", required_text(python_project, "version", "python/pyproject.toml [project]")),
        "rust": ("rust/Cargo.toml", required_text(rust_package, "version", "rust/Cargo.toml [package]")),
        "go": ("go/mcp/go.mod", go_version),
    }
    package_versions = {language: package_version for language, (_, package_version) in version_sources.items()}
    for language, (manifest, package_version) in version_sources.items():
        assert re.fullmatch(SEMVER, package_version), f"{manifest}: invalid package version {package_version!r}"
        pkg_major, pkg_minor, pkg_patch = _parse_semver(package_version)
        assert (pkg_major, pkg_minor) == (spec_major, spec_minor), (
            f"{manifest}: package version {package_version!r} MAJOR.MINOR differs from "
            f"README spec baseline {version!r}"
        )
        assert pkg_patch >= spec_patch, (
            f"{manifest}: package version {package_version!r} PATCH must be >= spec baseline {version!r}"
        )
    if tag is not None:
        _check_tag(tag, version, package_versions)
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
        f"`{value}`"
        for value in (
            version,
            package_versions["typescript"],
            package_versions["python"],
            package_versions["rust"],
            package_versions["go"],
        )
    ) + " |"
    assert package_row in readme, f"README.md: language package mapping row missing or wrong: {package_row}"
    assert package_row in zh_readme, f"README.zh-CN.md: language package mapping row missing or wrong: {package_row}"

    declared = {}
    for path in sorted((ROOT / "openspec/specs").glob("*/spec.md")):
        if path.parent.name == "multilanguage-sdk":
            continue  # Governance contract, not a shared data schema.
        relative = path.relative_to(ROOT)
        declarations = re.findall(rf"共同 Schema：`([^@`]+)@({SEMVER})`", path.read_text(encoding="utf-8"))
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
    for target in LICENSE_DIRS:
        path = ROOT / target / "LICENSE"
        relative = path.relative_to(ROOT)
        assert path.is_file(), f"{relative}: file missing"
        assert path.read_bytes() == license_bytes, f"{relative}: content differs from LICENSE"
    license_text = license_bytes.decode("utf-8").casefold()
    assert "apache license" in license_text and "version 2.0, january 2004" in license_text, (
        "LICENSE: expected Apache License, Version 2.0"
    )

    required_text(npm, "description", "typescript/package.json")
    assert npm.get("license") == "Apache-2.0", (
        'typescript/package.json: license must be "Apache-2.0"'
    )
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
    assert python_project.get("license") == "Apache-2.0", (
        'python/pyproject.toml: [project] license must be "Apache-2.0"'
    )
    assert python_project.get("license-files") == ["LICENSE"], (
        'python/pyproject.toml: [project] license-files must be ["LICENSE"]'
    )
    python_urls = python_project.get("urls")
    assert isinstance(python_urls, dict), "python/pyproject.toml: [project.urls] table missing"
    required_text(python_urls, "Repository", "python/pyproject.toml [project.urls]")

    required_text(rust_package, "description", "rust/Cargo.toml [package]")
    required_text(rust_package, "repository", "rust/Cargo.toml [package]")
    required_text(rust_package, "readme", "rust/Cargo.toml [package]")
    assert rust_package.get("license") == "Apache-2.0", (
        'rust/Cargo.toml: [package] license must be "Apache-2.0"'
    )
    assert "license-file" not in rust_package, (
        'rust/Cargo.toml: [package] must not set license-file alongside SPDX license'
    )
    include = rust_package.get("include")
    assert isinstance(include, list) and any(
        isinstance(entry, str) and entry.strip("/") == "LICENSE" for entry in include
    ), "rust/Cargo.toml: [package] include must contain LICENSE"

    print(
        f"Spec baseline {version}; 包版本 typescript={package_versions['typescript']} "
        f"python={package_versions['python']} rust={package_versions['rust']} "
        f"go={package_versions['go']}; "
        f"schema={len(schemas)}; 许可证=Apache-2.0; 锁文件=一致"
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--tag",
        help="Release tag, e.g. v1.1.0, typescript/v1.1.1, python/v1.1.1, rust/v1.1.1, go/v1.1.0",
    )
    check(parser.parse_args().tag)
