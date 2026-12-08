#!/usr/bin/env bash
# Run after kratos new. Source files are rewritten; generated files are rebuilt.
set -euo pipefail

cd -- "$(dirname -- "${BASH_SOURCE[0]}")"
# A parent workspace must not redirect generation or dependency resolution.
export GOWORK=off

python3 - "$@" <<'PY'
import argparse
import json
from pathlib import Path
import re
import shutil
import subprocess
import tempfile

parser = argparse.ArgumentParser(prog="./init.sh", allow_abbrev=False)
parser.add_argument("--module", required=True, help="Go module path, e.g. example.com/acme/order")
parser.add_argument("--name", help="application name (default: module basename)")
args = parser.parse_args()

ROOT = Path.cwd()
TARGET = args.module
PROTOMCP = "github.com/gdsoumya/protomcp"
REMOTE = "github.com/lwbio/protomcp"
VERSION = "v0.0.0-20261208073734-15f2d8438422"

def fail(message):
    raise SystemExit("init: " + message)

def run(*args, **kwargs):
    return subprocess.run(args, check=True, **kwargs)

if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._~/-]*", TARGET):
    fail("invalid module path")
parts = TARGET.split("/")
if any(p in ("", ".", "..") for p in parts) or "." not in parts[0]:
    fail("use a complete module path, e.g. example.com/acme/order")
name_parts = parts[:-1] if re.fullmatch(r"v(?:[2-9]|[1-9][0-9]+)", parts[-1]) else parts
name = args.name if args.name is not None else name_parts[-1]
if not re.fullmatch(r"[a-z0-9][a-z0-9_-]{0,63}", name):
    parser.error("application name must match [a-z0-9][a-z0-9_-]{0,63}")
for tool in ("go", "buf", "make"):
    if not shutil.which(tool):
        fail("missing required tool: " + tool)
for required in ("go.mod", "Makefile", "buf.gen.yaml",
                 "configs/config.yaml", ".template/github"):
    if not (ROOT / required).exists():
        fail("missing template file: " + required)

module_text = (ROOT / "go.mod").read_text()
match = re.search(r"^module\s+(\S+)\s*$", module_text, re.M)
if not match:
    fail("cannot read current module")
old_module = match.group(1)

# Locate exactly one entrypoint; never merge directories or overwrite another app.
entrypoints = [p.parent for p in (ROOT / "cmd").glob("*/wire.go")]
if len(entrypoints) != 1:
    fail("expected exactly one cmd/*/wire.go entrypoint")
entrypoint = entrypoints[0]
project_path = entrypoint / "main.go"
project_text = project_path.read_text()
match = re.search(r'\bName\s*=\s*"([^"]*)"', project_text)
if not match:
    fail("cannot read application Name")
old_name = match.group(1)
server_dir = ROOT / "cmd/server"
if entrypoint != server_dir and server_dir.exists():
    fail("cmd/server already exists; refusing to overwrite it")

# Validate the target with Go and prepare go.mod before changing any project file.
with tempfile.TemporaryDirectory(prefix="kratos-init-") as scratch:
    mod = Path(scratch) / "go.mod"
    mod.write_text(module_text)
    metadata = json.loads(run("go", "mod", "edit", "-modfile=" + str(mod),
                              "-json", capture_output=True, text=True).stdout)
    minimum = tuple(map(int, metadata["Go"].split(".")))
    version_text = run("go", "env", "GOVERSION", capture_output=True, text=True).stdout.strip()
    version_match = re.match(r"go(\d+)\.(\d+)(?:\.(\d+))?", version_text)
    if not version_match or tuple(int(v or 0) for v in version_match.groups()) < minimum:
        fail("use Go " + metadata["Go"] + " or newer before initialization")
    for replacement in metadata.get("Replace") or []:
        if replacement["Old"]["Path"] != PROTOMCP and not replacement["New"].get("Version"):
            fail("unresolved local replace: " + replacement["Old"]["Path"])
    run("go", "mod", "edit", "-modfile=" + str(mod), "-module=" + TARGET,
        "-require=" + PROTOMCP + "@" + VERSION,
        "-replace=" + PROTOMCP + "=" + REMOTE + "@" + VERSION)
    new_module_text = mod.read_text()
    # Check the pinned remote dependency before mutating the project.
    run("go", "mod", "download", "-json", REMOTE + "@" + VERSION,
        cwd=scratch, stdout=subprocess.DEVNULL)

# Only rewrite references to the project module.
prefix = re.compile(r"(?<![A-Za-z0-9_./-])" + re.escape(old_module) + r"/")
def rewrite_module(text):
    text = prefix.sub(TARGET + "/", text)
    return re.sub(r"(module=)" + re.escape(old_module) + r'(?=["\s])',
                  lambda m: m.group(1) + TARGET, text)

pending = {}
for folder in ("api", "internal", "cmd"):
    for path in (ROOT / folder).rglob("*"):
        if not path.is_file() or path.is_symlink() or path.suffix not in (".go", ".proto"):
            continue
        # Future independent nested modules keep their own package paths.
        if any((parent / "go.mod").exists() for parent in path.parents if parent != ROOT and ROOT in parent.parents):
            continue
        if path.name.endswith(".pb.go") or path.name == "wire_gen.go":
            continue
        text = path.read_text()
        updated = rewrite_module(text)
        if updated != text:
            pending[path] = updated
for filename in ("Makefile", "Dockerfile", "README.md"):
    path = ROOT / filename
    if path.exists():
        text = path.read_text()
        updated = rewrite_module(text)
        if updated != text:
            pending[path] = updated
# Identity fields are explicit; avoid replacing occurrences in domain models/tests.
pending[project_path] = re.sub(r'(\bName\s*=\s*)"[^"]*"',
                              lambda m: m.group(1) + json.dumps(name),
                              pending.get(project_path, project_text), count=1)
config_path = ROOT / "configs/config.yaml"
config_text = config_path.read_text()
pending[config_path] = re.sub(
    r"(\$\{MESSAGING_NAMESPACE:)" + re.escape(old_name) + r"(\})",
    lambda m: m.group(1) + name + m.group(2), config_text)
pending[ROOT / "go.mod"] = new_module_text

# Restore omitted workflows. Existing workflows are preserved, apart from known
# template image/container names; do not replace customized CI with a fresh copy.
for source in (ROOT / ".template/github").rglob("*"):
    if not source.is_file() or source.is_symlink():
        continue
    dest = ROOT / ".github" / source.relative_to(ROOT / ".template/github")
    text = dest.read_text() if dest.exists() else source.read_text()
    previous = re.escape(old_name)
    text = re.sub(r"(?<![\w-])(?:" + previous + r"|kratos-layout):ci(?![\w.-])",
                  lambda m: name + ":ci", text)
    text = re.sub(r"(?<![\w-])(?:" + previous + r"|kratos)-ci(-app)?(?![\w.:-])",
                  lambda m: name + "-ci" + (m.group(1) or ""), text)
    text = text.replace("__PROJECT_NAME__", name)
    pending[dest] = text

print("Module:  " + old_module + " -> " + TARGET)
print("Name:    " + old_name + " -> " + name)
print("Command: " + str(entrypoint.relative_to(ROOT)) + " -> cmd/server")
print("MCP:     " + REMOTE + "@" + VERSION, flush=True)
for path, text in pending.items():
    if path.exists() and path.read_text() == text:
        continue
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text)
if entrypoint != server_dir:
    entrypoint.rename(server_dir)

# Kratos rewrites descriptor strings without fixing protobuf byte lengths.
# Rebuild all descriptors before loading application code or running Wire.
run("go", "mod", "download")
run("go", "mod", "download", PROTOMCP)
run("make", "api")
run("make", "config")
run("go", "run", "-mod=mod", "github.com/google/wire/cmd/wire", "./cmd/server")
run("go", "mod", "tidy")
run("go", "build", "./...")
print("Initialization complete.")
PY
