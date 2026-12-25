"""Create a CI-only allowlisted Windows Core artifact, never a GitHub release."""
import hashlib
import json
import os
from pathlib import Path
import re
import struct
import subprocess
import sys
import tempfile
import tomllib
import zipfile

from verify_db_templates import inspect

ROOT = Path(__file__).resolve().parents[1]
OWNED_DRAIN_TEST_VERSION = "0.3.2-test.8"
FULL_VALIDATION_TEST_VERSION = "0.3.2-test.9"
FORMAL_CANDIDATE_VERSION = "0.3.2"
NEXT_FULL_VALIDATION_TEST_VERSION = "0.3.3-test.3"
LEGACY_STREAM_TEST_VERSION = "0.3.3-test.4"
CALENDAR_REPORT_TEST_VERSION = "0.3.3-test.6"
REPORT_ERRORS_TEST_VERSION = "0.3.3-test.7"
WORKBUDDY_COMPAT_TEST_VERSION = "0.3.3-test.10"
EXPECTED_CONFIG_SHA256 = "4009a1f922adc5ad25f6ed66269de6f90875e1525e933a4708fb1b35688550f6"
ALLOWED = (
    "free-agent-gateway.exe",
    "README.md", "README.zh-CN.md", "CONFIG.md", "UPGRADE.md", "LICENSE",
    "examples/config.local.yaml",
    "db/templates/state.db", "db/templates/provider-rules.db", "db/templates/README.md",
)

def digest(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()

def require(ok, message):
    if not ok:
        raise ValueError(message)

def exact_version():
    with (ROOT / "Cargo.toml").open("rb") as file:
        manifest = tomllib.load(file)["package"]
    with (ROOT / "Cargo.lock").open("rb") as file:
        locked = tomllib.load(file)["package"]
    version = manifest["version"]
    require(version in (OWNED_DRAIN_TEST_VERSION, FULL_VALIDATION_TEST_VERSION, FORMAL_CANDIDATE_VERSION, NEXT_FULL_VALIDATION_TEST_VERSION, LEGACY_STREAM_TEST_VERSION, CALENDAR_REPORT_TEST_VERSION, REPORT_ERRORS_TEST_VERSION, WORKBUDDY_COMPAT_TEST_VERSION) or re.fullmatch(r"0\.3\.0-test\.[1-9][0-9]*", version), f"not an allowlisted Core candidate version: {version}")
    require([p["version"] for p in locked if p["name"] == manifest["name"]] == [version], "manifest/lock discrepancy")
    return version

def validate_config(data):
    active = [line.strip() for line in data.splitlines() if line.strip() and not line.lstrip().startswith("#")]
    for key, expected in {
        "management_token": "management_token: '${HARBOR_ADMIN_TOKEN}'",
        "inference_token": "inference_token: '${HARBOR_INFERENCE_TOKEN}'",
        "keys_file": "keys_file: ''",
        "base_url": "base_url: http://127.0.0.1:8080/v1",
    }.items():
        require([line for line in active if line.startswith(key + ":")] == [expected], f"unexpected portable field: {key}")
    require([line for line in active if re.match(r"^(?:-\s*)?value\s*:", line)] == ["- value: local-placeholder"],
            "portable provider key must be the synthetic loopback placeholder")
    # Pin the audited example bytes including definitions that the checks
    # above don't lex: newly added credential-like fields cannot slip in.
    require(hashlib.sha256(data.encode()).hexdigest() == EXPECTED_CONFIG_SHA256, "example changed; audit before packaging")

def require_x64_pe(path):
    with path.open("rb") as f:
        require(f.read(2) == b"MZ", "not a Windows PE executable")
        f.seek(0x3c)
        header = f.read(4)
        require(len(header) == 4, "missing PE header offset")
        f.seek(struct.unpack("<I", header)[0])
        head = f.read(6)
    require(head == b"PE\0\0\x64\x86", "not a Windows x64 PE executable")

def main(exe, out):
    require(sys.platform == "win32", "Windows artifact must be produced on a Windows runner")
    exe = exe.resolve(strict=True)
    version = exact_version()
    require(exe.name == ALLOWED[0], "unexpected executable name")
    require_x64_pe(exe)
    commit, tree = subprocess.check_output(["git", "rev-parse", "HEAD", "HEAD^{tree}"], cwd=ROOT, text=True).splitlines()
    if version == OWNED_DRAIN_TEST_VERSION:
        require(re.fullmatch(r"[0-9a-f]{40}", commit) and os.environ.get("HARBOR_CORE_STAGE_SOURCE") == commit,
                "Core Test.8 packaging requires the validated exact checkout")
    if version == FULL_VALIDATION_TEST_VERSION:
        require(re.fullmatch(r"[0-9a-f]{40}", commit) and re.fullmatch(r"[0-9a-f]{40}", tree)
                and os.environ.get("HARBOR_CORE_TEST9_SOURCE") == commit
                and os.environ.get("HARBOR_CORE_TEST9_TREE") == tree
                and os.environ.get("HARBOR_BUILD_ID") == commit,
                "Core Test.9 packaging requires the exact full-validation checkout")
        tracked_changes = subprocess.check_output(
            ["git", "status", "--porcelain=v1", "--untracked-files=no"], cwd=ROOT, text=True)
        require(not tracked_changes.strip(), "Core Test.9 packaging requires an unchanged tracked source tree")
    if version == FORMAL_CANDIDATE_VERSION:
        require(re.fullmatch(r"[0-9a-f]{40}", commit) and re.fullmatch(r"[0-9a-f]{40}", tree)
                and os.environ.get("HARBOR_CORE_STABLE_SOURCE") == commit
                and os.environ.get("HARBOR_CORE_STABLE_TREE") == tree
                and os.environ.get("HARBOR_BUILD_ID") == commit,
                "Core 0.3.2 candidate packaging requires the exact validated checkout")
        tracked_changes = subprocess.check_output(
            ["git", "status", "--porcelain=v1", "--untracked-files=no"], cwd=ROOT, text=True)
        require(not tracked_changes.strip(), "Core 0.3.2 candidate packaging requires an unchanged tracked source tree")
    if version == NEXT_FULL_VALIDATION_TEST_VERSION:
        require(re.fullmatch(r"[0-9a-f]{40}", commit) and re.fullmatch(r"[0-9a-f]{40}", tree)
                and os.environ.get("HARBOR_CORE_TEST033_SOURCE") == commit
                and os.environ.get("HARBOR_CORE_TEST033_TREE") == tree
                and os.environ.get("HARBOR_BUILD_ID") == commit,
                "Core 0.3.3-test.3 packaging requires the exact full-validation checkout")
        tracked_changes = subprocess.check_output(
            ["git", "status", "--porcelain=v1", "--untracked-files=no"], cwd=ROOT, text=True)
        require(not tracked_changes.strip(), "Core 0.3.3-test.3 packaging requires an unchanged tracked source tree")
    if version == LEGACY_STREAM_TEST_VERSION:
        require(re.fullmatch(r"[0-9a-f]{40}", commit) and re.fullmatch(r"[0-9a-f]{40}", tree)
                and os.environ.get("HARBOR_CORE_TEST0334_SOURCE") == commit
                and os.environ.get("HARBOR_CORE_TEST0334_TREE") == tree
                and os.environ.get("HARBOR_BUILD_ID") == commit,
                "Core 0.3.3-test.4 packaging requires the exact full-validation checkout")
        tracked_changes = subprocess.check_output(
            ["git", "status", "--porcelain=v1", "--untracked-files=no"], cwd=ROOT, text=True)
        require(not tracked_changes.strip(), "Core 0.3.3-test.4 packaging requires an unchanged tracked source tree")
    if version == CALENDAR_REPORT_TEST_VERSION:
        require(re.fullmatch(r"[0-9a-f]{40}", commit) and re.fullmatch(r"[0-9a-f]{40}", tree)
                and os.environ.get("HARBOR_CORE_TEST0336_SOURCE") == commit
                and os.environ.get("HARBOR_CORE_TEST0336_TREE") == tree
                and os.environ.get("HARBOR_BUILD_ID") == commit,
                "Core 0.3.3-test.6 packaging requires the exact full-validation checkout")
        tracked_changes = subprocess.check_output(
            ["git", "status", "--porcelain=v1", "--untracked-files=no"], cwd=ROOT, text=True)
        require(not tracked_changes.strip(), "Core 0.3.3-test.6 packaging requires an unchanged tracked source tree")
    if version == REPORT_ERRORS_TEST_VERSION:
        require(re.fullmatch(r"[0-9a-f]{40}", commit) and re.fullmatch(r"[0-9a-f]{40}", tree)
                and os.environ.get("HARBOR_CORE_TEST0337_SOURCE") == commit
                and os.environ.get("HARBOR_CORE_TEST0337_TREE") == tree
                and os.environ.get("HARBOR_BUILD_ID") == commit,
                "Core 0.3.3-test.7 packaging requires the exact full-validation checkout")
        tracked_changes = subprocess.check_output(
            ["git", "status", "--porcelain=v1", "--untracked-files=no"], cwd=ROOT, text=True)
        require(not tracked_changes.strip(), "Core 0.3.3-test.7 packaging requires an unchanged tracked source tree")
    if version == WORKBUDDY_COMPAT_TEST_VERSION:
        require(re.fullmatch(r"[0-9a-f]{40}", commit) and re.fullmatch(r"[0-9a-f]{40}", tree)
                and os.environ.get("HARBOR_CORE_TEST03310_SOURCE") == commit
                and os.environ.get("HARBOR_CORE_TEST03310_TREE") == tree
                and os.environ.get("HARBOR_BUILD_ID") == commit,
                "Core 0.3.3-test.10 packaging requires the exact full-validation checkout")
        tracked_changes = subprocess.check_output(
            ["git", "status", "--porcelain=v1", "--untracked-files=no"], cwd=ROOT, text=True)
        require(not tracked_changes.strip(), "Core 0.3.3-test.10 packaging requires an unchanged tracked source tree")
    tag = f"v{version}"  # proposed artifact label, not a repository tag
    prefix = f"agent-harbor-{tag}-windows-x64-portable"
    out.mkdir(parents=True, exist_ok=False)
    archive = out / f"{prefix}.zip"
    paths = {name: ROOT / name for name in ALLOWED}
    paths[ALLOWED[0]] = exe
    for path in paths.values():
        require(path.is_file() and not path.is_symlink() and path.stat().st_size > 0, f"bad package input: {path.name}")
    config = paths["examples/config.local.yaml"]
    validate_config(config.read_text(encoding="utf-8"))
    for name in ("db/templates/state.db", "db/templates/provider-rules.db"):
        inspect(paths[name])

    with zipfile.ZipFile(archive, "x", compression=zipfile.ZIP_DEFLATED, compresslevel=6) as z:
        for name in ALLOWED:
            z.write(paths[name], f"{prefix}/{name}")

    archive_paths = {f"{prefix}/{name}" for name in ALLOWED}
    hashes = {name: digest(path) for name, path in paths.items()}
    with tempfile.TemporaryDirectory(prefix="harbor-test-zip-") as d, zipfile.ZipFile(archive) as z:
        require(len(z.namelist()) == len(ALLOWED) and set(z.namelist()) == archive_paths, "archive allowlist mismatch")
        require(z.testzip() is None, "archive member CRC invalid")
        z.extractall(d)   # all names have been compared to a constant allowlist
        expanded = Path(d) / prefix
        for name in ALLOWED:
            require(digest(expanded / name) == hashes[name], f"archive byte mismatch: {name}")
        for name in ("db/templates/state.db", "db/templates/provider-rules.db"):
            inspect(expanded / name)
        found = subprocess.check_output([str(expanded / ALLOWED[0]), "--version"], cwd=d, text=True, timeout=15).strip()
        require(re.fullmatch(rf"Agent Harbor {re.escape(version)} \([^)]+\)", found), f"staged binary version mismatch: {found}")
        if version == OWNED_DRAIN_TEST_VERSION:
            require(found == f"Agent Harbor {version} ({commit})", "Core Test.8 executable source does not match checkout")
            protocol = subprocess.check_output([str(expanded / ALLOWED[0]), "--owned-drain-version"],
                                               cwd=d, text=True, timeout=15).strip()
            require(protocol == "1", "Core Test.8 executable does not support owned drain v1")
        if version == FULL_VALIDATION_TEST_VERSION:
            require(found == f"Agent Harbor {version} ({commit})", "Core Test.9 executable source does not match checkout")
            protocol = subprocess.check_output([str(expanded / ALLOWED[0]), "--owned-drain-version"],
                                               cwd=d, text=True, timeout=15).strip()
            require(protocol == "1", "Core Test.9 executable does not support owned drain v1")
        if version == FORMAL_CANDIDATE_VERSION:
            require(found == f"Agent Harbor {version} ({commit})", "Core 0.3.2 candidate executable source does not match checkout")
            protocol = subprocess.check_output([str(expanded / ALLOWED[0]), "--owned-drain-version"],
                                               cwd=d, text=True, timeout=15).strip()
            require(protocol == "1", "Core 0.3.2 candidate executable does not support owned drain v1")
        if version == NEXT_FULL_VALIDATION_TEST_VERSION:
            require(found == f"Agent Harbor {version} ({commit})", "Core 0.3.3-test.3 executable source does not match checkout")
            protocol = subprocess.check_output([str(expanded / ALLOWED[0]), "--owned-drain-version"],
                                               cwd=d, text=True, timeout=15).strip()
            require(protocol == "1", "Core 0.3.3-test.3 executable does not support owned drain v1")
        if version == LEGACY_STREAM_TEST_VERSION:
            require(found == f"Agent Harbor {version} ({commit})", "Core 0.3.3-test.4 executable source does not match checkout")
            protocol = subprocess.check_output([str(expanded / ALLOWED[0]), "--owned-drain-version"],
                                               cwd=d, text=True, timeout=15).strip()
            require(protocol == "1", "Core 0.3.3-test.4 executable does not support owned drain v1")
        if version == CALENDAR_REPORT_TEST_VERSION:
            require(found == f"Agent Harbor {version} ({commit})", "Core 0.3.3-test.6 executable source does not match checkout")
            protocol = subprocess.check_output([str(expanded / ALLOWED[0]), "--owned-drain-version"],
                                               cwd=d, text=True, timeout=15).strip()
            require(protocol == "1", "Core 0.3.3-test.6 executable does not support owned drain v1")
        if version == REPORT_ERRORS_TEST_VERSION:
            require(found == f"Agent Harbor {version} ({commit})", "Core 0.3.3-test.7 executable source does not match checkout")
            protocol = subprocess.check_output([str(expanded / ALLOWED[0]), "--owned-drain-version"],
                                               cwd=d, text=True, timeout=15).strip()
            require(protocol == "1", "Core 0.3.3-test.7 executable does not support owned drain v1")
        if version == WORKBUDDY_COMPAT_TEST_VERSION:
            require(found == f"Agent Harbor {version} ({commit})", "Core 0.3.3-test.10 executable source does not match checkout")
            protocol = subprocess.check_output([str(expanded / ALLOWED[0]), "--owned-drain-version"],
                                               cwd=d, text=True, timeout=15).strip()
            require(protocol == "1", "Core 0.3.3-test.10 executable does not support owned drain v1")
        # Only loopback placeholder values are passed to config validation;
        # no real Key or runtime state is read or placed in the ZIP.
        env = {k:v for k,v in os.environ.items() if k.upper() in {"PATH","SYSTEMROOT","WINDIR","TEMP","TMP","COMSPEC"}}
        env.update(HARBOR_ADMIN_TOKEN="test-placeholder-admin", HARBOR_INFERENCE_TOKEN="test-placeholder-inference",
                   HARBOR_OFFLINE_PUBLIC_CATALOG="1")
        subprocess.run([str(expanded / ALLOWED[0]), "--check-config", str(expanded / "examples/config.local.yaml")],
                       cwd=d, env=env, check=True, timeout=15)
    checksum = digest(archive)
    (out / "SHA256SUMS.txt").write_text(f"{checksum}  {archive.name}\n", encoding="ascii")
    (out / "artifact.json").write_text(json.dumps({"version":version,"label":tag,"built_commit":commit,
        "built_tree":tree,"binary_version_output":found,"archive":archive.name,"archive_sha256":checksum,
        "bytes":archive.stat().st_size,"sha256_by_member":hashes}, indent=2) + "\n", encoding="utf-8")
    print(f"Portable Windows candidate {version}: {len(ALLOWED)} allowlisted members, x64 PE, sha256={checksum}")
    print(f"Built commit {commit}, tree {tree}; {found}")

if __name__ == "__main__":
    main(Path(sys.argv[1]), Path(sys.argv[2]))
