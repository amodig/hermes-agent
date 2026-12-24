#!/usr/bin/env python3
"""Run the typed Kanban lifecycle proof and emit an update receipt.

The source layer uses the repository's canonical per-file runner when pytest is
available, with a stdlib unittest fallback for lean runtime installations.
The ordered canonical and upgrade suites run in every source or installed
context.  Installed runs execute the same fixtures against an explicitly
selected runtime root. Source materialization additionally requires the Linux
gateway fixture: its cgroup placement is synthetic, not installed evidence.
Installed materialization requires explicit native proof in an exclusive user
manager: either an offline disposable VM or a separately authorized offline
maintenance window on the installed host.
Active verification is read-only and requires a later control-plane probe.
Timeout receipts retain bounded partial stdout/stderr from source materialization.

Native qualification is deliberately not a live/active check. In an offline disposable
Linux VM, provision the reviewed autonomous.slice and autonomous-workers.slice, an idle
dedicated user manager, and a genuine PM-committed install. Root authorizes that manager
for this boot with a non-group/world-writable /run/hermes-kanban-native-proof containing
the machine-id and decimal proof UID separated by whitespace. As that user, with the
canonical XDG_RUNTIME_DIR and DBUS_SESSION_BUS_ADDRESS, invoke the committed venv/bin/python
on this script with --layer installed --native-dispatcher --runtime-root INSTALL
--policy-root POLICY --receipt NEW_FILE. Use a short, disk-backed TMPDIR with space for
the sealed generation. Destroy the guest after qualification; do not replay its receipt
for another install or combine it with an active production-manager result.
The selected runtime must have no project .env and the guest no /etc/hermes managed
layer. The proof freezes the policy owner's declared files; either policy tree changing
invalidates the result.

For same-install maintenance use --maintenance-dispatcher instead. Root must
authorize the current boot, UID and canonical runtime root (one line each) in
/run/hermes-kanban-maintenance-proof, with the fleet ESTOP held, the production
gateway drained and stopped, all non-loopback interfaces down, and no worker
scopes. This verifier never stops or starts the production gateway. Keep the
same ESTOP through pre-apply; only this maintenance receipt can attest this
installation. The project .env and /etc/hermes absence checks also apply here.
Gateway and worker absence is rechecked after the conformance suite. This is a
final inventory, not continuous monitoring of unit or cgroup activity.
Installed identity is read without booting the CLI. Native qualification refuses
pending recovery and unknown identity; it never completes an update to earn a pass.
If the independent observer cannot confirm collection, the receipt names the retained
private proof directory. Keep it private and discard the VM; do not retry on that manager.
"""

from __future__ import annotations

import argparse
from contextlib import ExitStack
from datetime import UTC, datetime
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import runpy
import shutil
import stat
import subprocess
import sys
import tempfile
import time
from typing import Any
from xml.etree.ElementTree import ParseError


PROTOCOL = 1
REPO_ROOT = Path(__file__).resolve().parents[1]
NATIVE_DRIVER = REPO_ROOT / "tests/gateway/fixtures/kanban_native_proof.py"
TEST_MODULES = (
    "tests.hermes_cli.test_kanban_lifecycle_conformance",
    "tests.hermes_cli.test_kanban_lifecycle_upgrade_conformance",
)
TEST_FILES = (
    REPO_ROOT / "tests" / "hermes_cli" / "test_kanban_lifecycle_conformance.py",
    REPO_ROOT / "tests" / "hermes_cli" / "test_kanban_lifecycle_upgrade_conformance.py",
)
SCENARIO_HEADER_RE = re.compile(
    r"^(?P<name>test_[^\s(]+)(?: \((?P<class>[^)]+)\))?"
)

def _policy_digest(policy_root: Path | None, *, owner_api=None) -> str | None:
    if policy_root is None:
        return None
    owner = policy_root / "scripts" / "verify_lifecycle.py"
    try:
        if not owner.is_file():
            raise RuntimeError("owner file is missing or not a regular file")
        policy_digest = (runpy.run_path(str(owner)) if owner_api is None else owner_api).get("policy_digest")
        if not callable(policy_digest):
            raise RuntimeError("policy_digest(root) is missing or not callable")
        digest = policy_digest(policy_root)
    except (Exception, SystemExit) as exc:
        raise RuntimeError(f"cannot compute policy digest using {owner}: {exc}") from exc
    if not isinstance(digest, str) or re.fullmatch(r"[0-9a-f]{64}", digest) is None:
        raise RuntimeError(
            f"policy digest owner {owner} returned an invalid digest; "
            "expected a lowercase 64-character SHA256 string"
        )
    return digest


def _freeze_native_policy(root, destination):
    """Return a recheck of the caller's policy against our private read-only copy."""
    root = root.resolve(strict=True)

    def checked_member(base, path):
        if (not path.is_relative_to(base) or path.resolve(strict=True) != path
                or not stat.S_ISREG(path.lstat().st_mode)):
            raise RuntimeError("native policy includes a symlink, non-file or external input")
        return path.relative_to(base)

    owner = root / "scripts/verify_lifecycle.py"
    checked_member(root, owner)
    checked_member(root, root / "scripts/helper_env.py")
    try:
        api = runpy.run_path(str(owner))
    except (Exception, SystemExit) as exc:
        raise RuntimeError(f"cannot load native policy owner {owner}: {exc}") from exc

    def inputs(base):
        return {checked_member(base, path) for path in api["_policy_files"](base)}

    if not callable(api.get("_policy_files")):
        raise RuntimeError("policy owner does not enumerate its inputs")
    members = inputs(root)
    required = {"scripts/verify_lifecycle.py", "scripts/helper_env.py", "plugins/consequence_guard/__init__.py",
                "plugins/consequence_guard/plugin.yaml"}
    if not all(Path(name) in members for name in required):
        raise RuntimeError("policy digest does not cover its owner, helper and consequence guard")
    digest = _policy_digest(root, owner_api=api)
    destination.mkdir(mode=0o700)
    for member in members:
        source, target = root / member, destination / member
        target.parent.mkdir(parents=True, exist_ok=True)
        fd = os.open(source, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        with os.fdopen(fd, "rb") as stream:
            checked_member(root, source)
            if not os.path.samestat(os.fstat(fd), source.lstat()):
                raise RuntimeError("policy file changed during capture")
            target.write_bytes(stream.read())
        target.chmod(0o400)
    for directory, _, _ in os.walk(destination, topdown=False):
        Path(directory).chmod(0o500)

    def verify():
        for base in (destination, root):
            if inputs(base) != members or _policy_digest(base, owner_api=api) != digest:
                raise RuntimeError("native policy changed during qualification")
        return digest

    return verify


def _pythonpath(layer: str, runtime_root: Path) -> str:
    roots = (runtime_root,) if layer == "installed" else (runtime_root, REPO_ROOT)
    return os.pathsep.join(dict.fromkeys(str(value) for value in roots))

def _installed_env(home: str, runtime_root: Path) -> dict:
    private = Path(home)
    bus_dir = private / "run"
    bus_dir.mkdir(mode=0o700, exist_ok=True)
    platform_env = {k: os.environ[k] for k in ("PATH", "SystemRoot", "WINDIR", "COMSPEC", "PATHEXT",
                                               "SYSTEMDRIVE", "TEMP", "TMP") if os.name == "nt" and k in os.environ}
    return dict(PATH=os.defpath, HOME=home, USERPROFILE=home, HERMES_HOME=home, HERMES_KANBAN_HOME=home,
                PYTHONPATH=str(runtime_root), PYTHONNOUSERSITE="1", PYTHONDONTWRITEBYTECODE="1", HERMES_DISABLE_LAZY_INSTALLS="1",
                XDG_RUNTIME_DIR=str(bus_dir), DBUS_SESSION_BUS_ADDRESS=f"unix:path={bus_dir}/bus",
                DBUS_SYSTEM_BUS_ADDRESS=f"unix:path={bus_dir}/system-bus") | platform_env


def _installed_unittest_runner() -> str:
    return """\
import importlib.util
import sys
import types
import unittest
from pathlib import Path

paths = sys.argv[1:]
if len(paths) != 2:
    raise SystemExit(f"expected two conformance test files, got {len(paths)}")

# The test modules live in the source checkout while production imports must
# resolve exclusively from the selected installed runtime.  Expose only the
# source test namespace through synthetic packages; never add the repository
# root to sys.path.
first = Path(paths[0]).resolve()
tests_package = types.ModuleType("tests")
tests_package.__path__ = [str(first.parent.parent)]
tests_package.__package__ = "tests"
sys.modules["tests"] = tests_package
hermes_cli_package = types.ModuleType("tests.hermes_cli")
hermes_cli_package.__path__ = [str(first.parent)]
hermes_cli_package.__package__ = "tests.hermes_cli"
sys.modules["tests.hermes_cli"] = hermes_cli_package

suite = unittest.TestSuite()
for path in paths:
    module_name = f"tests.hermes_cli.{Path(path).stem}"
    spec = importlib.util.spec_from_file_location(module_name, path)
    if spec is None or spec.loader is None:
        raise ImportError(f"cannot load conformance test module: {path}")
    module = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = module
    spec.loader.exec_module(module)
    suite.addTests(unittest.defaultTestLoader.loadTestsFromModule(module))

result = unittest.TextTestRunner(verbosity=2).run(suite)
raise SystemExit(0 if result.wasSuccessful() else 1)
"""


def _probe_identity(runtime_root: Path, python: str, *, layer: str) -> dict:
    env = os.environ.copy()
    env.update(
        {
            "PYTHONDONTWRITEBYTECODE": "1",
            "PYTHONPATH": _pythonpath(layer, runtime_root),
        }
    )
    with tempfile.TemporaryDirectory(prefix="kanban-identity-home-") as home:
        command = [python, "-m", "hermes_cli.main", "--runtime-identity"]
        if layer == "installed":
            env = _installed_env(home, runtime_root)
            # The CLI bootstraps PM/recovery before its early identity option. Call the
            # same production identity reader directly, without site startup or repair.
            command = [python, "-I", "-S", "-B", "-c",
                       "import sys; sys.path.insert(0,sys.argv[1]); "
                       "from hermes_cli.kanban_runtime import runtime_identity_json; print(runtime_identity_json())",
                       str(runtime_root)]
        env["HERMES_HOME"] = home
        env["HERMES_KANBAN_HOME"] = home
        result = subprocess.run(
            command,
            check=False, cwd=runtime_root,
            env=env, timeout=60,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
        )
    if result.returncode != 0:
        raise RuntimeError(f"runtime identity probe failed: {result.stderr.strip()}")
    try:
        identity = json.loads(result.stdout)
    except json.JSONDecodeError as exc:
        raise RuntimeError(f"runtime identity probe was not JSON: {result.stdout!r}") from exc
    if identity.get("protocol") != PROTOCOL:
        raise RuntimeError(f"unsupported runtime identity protocol: {identity.get('protocol')!r}")
    return identity


def _native_manager_env() -> dict:
    if sys.platform != "linux" or not os.environ.get("XDG_RUNTIME_DIR") or not os.environ.get("DBUS_SESSION_BUS_ADDRESS"):
        raise RuntimeError("native dispatcher requires the explicit Linux user bus of a disposable VM")
    uid = os.getuid()  # windows-footgun: ok — Linux-only native proof, guarded above
    runtime = Path(f"/run/user/{uid}")
    bus = runtime / "bus"
    if (not uid or os.environ["XDG_RUNTIME_DIR"] != str(runtime)
            or os.environ["DBUS_SESSION_BUS_ADDRESS"] != f"unix:path={bus}"):
        raise RuntimeError("native dispatcher requires the non-root caller's canonical user bus")
    directory, socket = runtime.lstat(), bus.lstat()
    if (not stat.S_ISDIR(directory.st_mode) or directory.st_mode & 0o077 or directory.st_uid != uid
            or not stat.S_ISSOCK(socket.st_mode) or socket.st_uid != uid):
        raise RuntimeError("unsafe user runtime directory or bus")
    return {"XDG_RUNTIME_DIR": str(runtime), "DBUS_SESSION_BUS_ADDRESS": f"unix:path={bus}"}


def _committed_interpreter(root: Path, python: str, maintenance: bool = False) -> None:
    # Query only PM's read-only selection in the invoking data root. A venv's
    # binary may be a symlink to the same executable as every other generation.
    code = """import runpy, sys
from pathlib import Path
root = Path.cwd()
sys.path.insert(0, str(root))
from pm import environments as pm
if not Path(pm.__file__).resolve().is_relative_to(root):
    raise SystemExit('PM does not belong to selected runtime')
runpy.run_path(sys.argv[1])['clean_launch'](root)
selected = pm.committed_venv(root)
if (not selected or not pm.site_packages(selected).is_dir()
        or Path(sys.executable).absolute() != pm.venv_python(selected)):
    raise SystemExit('invoke verifier with the committed venv/bin/python')
print(selected.resolve())
"""
    env = {k: os.environ[k] for k in ("HOME", "HERMES_HOME") if k in os.environ}
    if maintenance:
        env = {"HOME": str(root.parent.parent), "HERMES_HOME": str(root.parent)}
    result = subprocess.run([python, "-I", "-S", "-B", "-c", code, str(NATIVE_DRIVER)], check=False, cwd=root,
                            env=env | {"PATH": os.defpath, "HERMES_DISABLE_LAZY_INSTALLS": "1"},
                            capture_output=True, text=True, timeout=15)
    if result.returncode or result.stdout.strip() != str(Path(sys.prefix).resolve()):
        raise RuntimeError("interpreter or recovery state does not match the selected installation's PM commitment: "
                           + result.stderr.strip()[-1000:])


def _native_evidence_error(raw, selected, root, guard):
    if not isinstance(raw, dict) or raw.get("launched_before_claim") is not False or any(
        raw.get(key) is not True for key in ("same_gateway", "post_stop_same_gateway", "no_tool_calls",
                                             "no_model_requests", "worker_scope_removed", "gateway_collected",
                                             "pre_stop_clean")
    ) or raw.get("stop_boundary") not in ("canonical", "none") or any(
        type(raw.get(key)) is not int or raw[key] != 0 for key in ("grant_write_attempts", "model_http_requests")):
        return "missing native claim, cancellation or cleanup observations"
    kernel, identity = raw.get("kernel"), raw.get("runtime_identity")
    if not isinstance(kernel, dict) or not isinstance(identity, dict):
        return "missing native kernel or identity witness"
    if kernel.get("policy_plugin") != guard:
        return "sealed guard does not match the selected policy snapshot"
    gateway = kernel.get("gateway")
    if not isinstance(gateway, dict):
        return "missing native gateway witness"
    pid, service_pid, tid, run = (kernel.get("executor_pid"), gateway.get("main_pid"),
                                  kernel.get("task_id"), kernel.get("run_id"))
    unit = "hermes-gateway-lifecycle-proof.service"
    group = gateway.get("cgroup")
    pipe = kernel.get("grant_pipe")
    if (any(type(n) is not int or n <= 0 for n in (pid, service_pid, run, kernel.get("gateway_start_time")))
            or pid == service_pid or not kernel.get("instance_id") or not isinstance(pipe, list) or len(pipe) != 2
            or any(type(n) is not int or n < 0 for n in pipe) or not pipe[1]
            or not isinstance(tid, str) or not re.fullmatch(r"[a-zA-Z0-9_-]+", tid)
            or not isinstance(group, str) or not group.startswith("/") or ".." in Path(group).parts
            or not group.endswith(f"/autonomous.slice/{unit}") or gateway.get("unit") != unit
            or kernel.get("worker_cgroup") != f"{Path(group).parent}/autonomous-workers.slice/hermes-worker-kanban-{tid}-run-{run}.scope"
            or not kernel.get("execution_id") or not kernel.get("attempt_id")):
        return "native scope or gateway does not belong to the observed task and run"
    if (type(identity.get("protocol")) is not int or identity["protocol"] != PROTOCOL
            or type(identity.get("pid")) is not int or identity["pid"] != pid
            or type(identity.get("start_time")) is not int or identity["start_time"] <= 0
            or not isinstance(identity.get("code_sha"), str) or not re.fullmatch(r"[0-9a-f]{40}", identity["code_sha"])
            or not identity.get("version") or identity["version"] == "unknown"
            or identity.get("module_root") != str(root) or identity.get("module_root") != selected.get("module_root")
            or any(not isinstance(identity.get(key), str) or not re.fullmatch(r"[0-9a-f]{64}", identity[key])
                   for key in ("fingerprint", "generation", "dependency_fingerprint"))
            or any(selected.get(key) and selected[key] != identity[key] for key in ("generation", "dependency_fingerprint"))
            or any(identity.get(key) != selected.get(key) for key in ("protocol", "fingerprint", "code_sha", "version"))):
        return "native worker identity differs from the selected installed runtime"
    return None


def _native_controller(command, runtime, env, proof_root, cleanup):
    """Reap only our controller; systemd-run and both cgroups must retire on their own."""
    controller = None
    try:
        controller = subprocess.Popen(command, cwd=runtime, env=env, start_new_session=True,
                                      stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
                                      encoding="utf-8", errors="replace")
        try:
            stdout, stderr = controller.communicate(timeout=600)
            return subprocess.CompletedProcess(command, controller.returncode, stdout, stderr)
        finally:
            if controller.stdout is not None:
                controller.stdout.close()
            if controller.stderr is not None:
                controller.stderr.close()
            if controller.poll() is None:
                controller.kill()
                controller.wait(timeout=5)
    finally:
        # A killed driver cannot attest cleanup. Its still-starting systemd-run
        # client could create a unit AFTER an otherwise empty inventory.
        group = controller.pid if controller is not None else 0
        try:
            result = subprocess.run(
                [command[0], "-I", "-S", "-B", "-c",
                 "import runpy,sys; sys.path.insert(0,sys.argv[1]); "
                 "runpy.run_path(sys.argv[2])['external_collection'](int(sys.argv[3]))",
                 str(runtime), str(NATIVE_DRIVER), str(group)], check=False, cwd=runtime, env=env,
                capture_output=True, text=True, errors="replace", timeout=65,
            )
            if result.returncode:
                raise RuntimeError(result.stderr.strip()[-1000:] or f"observer exit {result.returncode}")
        except BaseException as exc:
            cleanup.pop_all()  # A still-running process may need this exact private home.
            raise RuntimeError(f"native collection unproven; private evidence retained at {proof_root}: {exc}") from exc


def _final_maintenance_inventory(root: Path) -> None:
    # Do not reuse the verifier's imports, shell environment or policy suite's home.
    code = """import runpy, sys
from pathlib import Path
root = Path.cwd()
sys.path.insert(0, str(root))
from tools import autonomous_resources as resources
if Path(resources.__file__).resolve() != root / 'tools/autonomous_resources.py':
    raise SystemExit('boundary reader does not belong to selected runtime')
runpy.run_path(sys.argv[1])['exclusive']()
"""
    with tempfile.TemporaryDirectory(prefix="kanban-inventory-") as home:
        env = dict(PATH=os.defpath, HOME=home, HERMES_HOME=home, TMPDIR=home, HERMES_DISABLE_LAZY_INSTALLS="1",
                   HERMES_PROOF_NETNS=os.readlink("/proc/self/ns/net"), **_native_manager_env())
        result = subprocess.run([sys.executable, "-I", "-S", "-B", "-c", code, str(NATIVE_DRIVER)],
                                check=False, cwd=root, env=env, stdin=subprocess.DEVNULL,
                                capture_output=True, text=True, timeout=65)
    if result.returncode:
        raise RuntimeError(f"final maintenance inventory failed: {result.stderr.strip()[-1000:]}")


def recheck_maintenance(root: Path, policy: Path, evidence: dict) -> dict:
    """Revalidate the witness without booting the CLI or changing the install."""
    driver = runpy.run_path(str(NATIVE_DRIVER))
    driver["no_ambient_inputs"](root)
    _committed_interpreter(root, sys.executable, True)
    identity = _probe_identity(root, sys.executable, layer="installed")
    plugin = policy / "plugins/consequence_guard"
    guard = {"id": "cto-consequence-guard",
             "module_sha256": sha256((plugin / "__init__.py").read_bytes()).hexdigest(),
             "manifest_sha256": sha256((plugin / "plugin.yaml").read_bytes()).hexdigest()}
    if error := _native_evidence_error(evidence, identity, root, guard):
        raise RuntimeError(error)
    return {"identity": identity, "binding": driver["maintenance_binding"](root)}


def _probe_payload(result, diagnostics) -> dict | None:
    marker = "__HERMES_DISPATCHER_PROBE__"
    payload = None
    for line in reversed(result.stdout.splitlines()):
        if line.startswith(marker):
            try:
                payload = json.loads(line[len(marker):])
            except json.JSONDecodeError:
                payload = None
            break
    if not isinstance(payload, dict):
        diagnostics.append(
            f"dispatcher materialization probe exited with status {result.returncode}"
        )
        if result.stderr.strip():
            diagnostics.append(
                f"probe stderr: {result.stderr.strip()[-2000:]}"
            )
        if result.stdout.strip():
            diagnostics.append(
                f"probe stdout: {result.stdout.strip()[-2000:]}"
            )
        return None
    return payload


def _check_probe_identity(evidence, raw_evidence, identity, runtime_root, diagnostics) -> None:
    required_identity = (
        "protocol",
        "code_sha",
        "version",
        "module_root",
        "fingerprint",
        "generation",
        "dependency_fingerprint",
    )
    observed = evidence["runtime_identity"]
    if not isinstance(raw_evidence, dict) or not isinstance(raw_evidence.get("runtime_identity"), dict):
        diagnostics.append("worker did not report its runtime identity")
    elif any(not observed.get(key) for key in required_identity):
        diagnostics.append("worker evidence omitted runtime identity fields")
    elif (observed["module_root"] != str(runtime_root.resolve())
            or any(observed[key] != identity.get(key) for key in required_identity[:5])):
        diagnostics.append("worker evidence does not match the selected layer identity")


def _probe_failure(exc, diagnostics):
    detail = (
        f"after {exc.timeout}s" if isinstance(exc, subprocess.TimeoutExpired)
        else str(exc)
    )
    diagnostics.append(
        f"dispatcher materialization probe raised {type(exc).__name__}: {detail}"
    )
    for stream in ("stderr", "stdout"):
        partial = getattr(exc, stream, None)
        if isinstance(partial, bytes):
            partial = partial.decode("utf-8", errors="replace")
        if partial and partial.strip():
            diagnostics.append(f"probe {stream}: {partial.strip()[-4000:]}")


def _dispatcher_materialization_check(
    layer: str,
    runtime_root: Path,
    python: str,
    identity: dict,
    *,
    temp_root: Path | None = None,
    native_dispatcher: bool = False,
    maintenance: bool = False,
    policy_root: Path | None = None,
    check_policy=None,
) -> dict:
    """Exercise dispatch_once, sealed generation publication, and a worker."""
    evidence = _empty_materialization_check()["evidence"]
    native = layer == "installed" and native_dispatcher
    if layer != "source" and not native:
        return {"status": "failed", "evidence": evidence, "diagnostics": [
            "installed materialization requires native guarded-owner evidence"
        ]}
    diagnostics: list[str] = []
    with ExitStack() as cleanup:
        if native:
            proof_root = Path(tempfile.mkdtemp(prefix="kanban-dispatch-proof-", dir=temp_root))
            cleanup.callback(shutil.rmtree, proof_root)
        else:
            proof_root = Path(cleanup.enter_context(tempfile.TemporaryDirectory(prefix="kanban-dispatch-proof-", dir=temp_root)))
        profile = proof_root / "state"
        profile.mkdir(parents=True)
        private_home = proof_root / "user"
        private_home.mkdir()
        private_runtime = private_home / "run"
        private_runtime.mkdir(mode=0o700)
        command = [python, str(runtime_root / "tests/gateway/fixtures/kanban_owner_probe.py")]
        env = {k: os.environ[k] for k in ("PATH", "LANG", "TZ") if k in os.environ}
        env["KANBAN_PROBE_MODE"] = "pregrant-stop"
        env.update(HERMES_HOME=str(profile), HERMES_DISABLE_LAZY_INSTALLS="1",
                   PYTHONPATH=str(runtime_root), PYTHONDONTWRITEBYTECODE="1",
                   HOME=str(private_home), USERPROFILE=str(private_home), XDG_RUNTIME_DIR=str(private_runtime),
                   DBUS_SESSION_BUS_ADDRESS=f"unix:path={private_runtime}/bus",
                   DBUS_SYSTEM_BUS_ADDRESS=f"unix:path={private_runtime}/system-bus")
        if native:
            try:
                manager = _native_manager_env()
                if policy_root is None or check_policy is None or python != sys.executable:
                    raise RuntimeError("native dispatcher requires frozen policy inputs and a committed interpreter")
                driver = runpy.run_path(str(NATIVE_DRIVER))
                if maintenance:
                    driver["armed_maintenance"](runtime_root)
                else:
                    driver["armed_guest"]()
                _committed_interpreter(runtime_root, python, maintenance)
                check_policy()
                plugin = policy_root / "plugins/consequence_guard"
                guard = {"id": "cto-consequence-guard",
                         "module_sha256": sha256((plugin / "__init__.py").read_bytes()).hexdigest(),
                         "manifest_sha256": sha256((plugin / "plugin.yaml").read_bytes()).hexdigest()}
            except (OSError, RuntimeError, subprocess.SubprocessError) as exc:
                return {"status": "failed", "diagnostics": [str(exc)], "evidence": evidence}
            env = dict(PATH=os.defpath, HOME=str(private_home), TMPDIR=str(proof_root), HERMES_HOME=str(profile),
                       PYTHONPATH=str(runtime_root), PYTHONDONTWRITEBYTECODE="1", HERMES_DISABLE_LAZY_INSTALLS="1", **manager)
            if maintenance:
                env["HERMES_PROOF_NETNS"] = os.readlink("/proc/self/ns/net")
            command = [python, "-I", "-B", "-c",
                       "import runpy,sys; sys.path.insert(0,sys.argv[1]); "
                       "runpy.run_path(sys.argv[2])['run'](sys.argv[3], maintenance=sys.argv[4]=='1')",
                       str(runtime_root), str(NATIVE_DRIVER), str(policy_root.resolve()), str(int(maintenance))]
        try:
            result = _native_controller(command, runtime_root, env, proof_root, cleanup) if native else subprocess.run(
                command,
                check=False, cwd=profile,
                env=env,
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
                timeout=600,
            )
        except (OSError, subprocess.SubprocessError) as exc:
            _probe_failure(exc, diagnostics)
            return {
                "status": "failed",
                "diagnostics": diagnostics,
                "evidence": evidence,
            }
        payload = _probe_payload(result, diagnostics)
        if payload is None:
            return {
                "status": "failed",
                "diagnostics": diagnostics,
                "evidence": evidence,
            }
        raw_evidence = payload.get("evidence")
        if not isinstance(raw_evidence, dict):
            return {"status": "failed", "diagnostics": ["missing dispatcher evidence"], "evidence": evidence}
        for key in evidence.keys() - {"runtime_identity"}:
            evidence[key] = raw_evidence.get(key) is True
        evidence["placement"] = raw_evidence.get("placement")
        evidence["bootstrap_phase"] = raw_evidence.get("bootstrap_phase")
        if isinstance(raw_evidence.get("runtime_identity"), dict):
            evidence["runtime_identity"] = dict(raw_evidence["runtime_identity"])
        diagnostics.extend(
            value for value in payload.get("diagnostics", ())
            if isinstance(value, str)
        )
        if not (
            evidence.get("placement") == ("native-cgroup-v2" if native else "synthetic-kernel")
            and evidence.get("bootstrap_phase") == "pre_import"
            and evidence["claim_before_executor"] and raw_evidence.get("launched_before_claim") is False
            and evidence["profile_state_excluded"] and evidence["executor_lease_removed"]
        ):
            diagnostics.append("missing guarded same-gateway placement or claim evidence")
        if native:
            error = _native_evidence_error(raw_evidence, identity, runtime_root, guard)
            if error:
                diagnostics.append(error)
            else:
                for key in ("kernel", "same_gateway", "post_stop_same_gateway", "no_tool_calls", "no_model_requests",
                            "worker_scope_removed", "gateway_collected", "grant_write_attempts", "model_http_requests",
                            "pre_stop_clean", "stop_boundary"):
                    evidence[key] = raw_evidence[key]
                _committed_interpreter(runtime_root, python, maintenance)
                evidence["installed_interpreter"] = python
        _check_probe_identity(evidence, raw_evidence, identity, runtime_root, diagnostics)
        if result.returncode != 0:
            diagnostics.append(
                f"dispatcher materialization probe exited with status {result.returncode}"
            )
        status = (
            "pass"
            if result.returncode == 0
            and payload.get("ok") is True
            and evidence["profile_churn"]
            and evidence["worker_bootstrap"]
            and evidence["claim_before_executor"]
            and evidence["claim_persisted_identity"]
            and evidence["cancelled_before_grant"]
            and not diagnostics
            else "failed"
        )
    return {
        "status": status,
        "diagnostics": diagnostics,
        "evidence": evidence,
    }


def _empty_materialization_check() -> dict:
    return {
        "status": "failed",
        "diagnostics": [],
        "evidence": {
            "claim_persisted_identity": False,
            "claim_before_executor": False,
            "profile_state_excluded": False,
            "executor_lease_removed": False,
            "launched_before_claim": False,
            "profile_churn": False,
            "worker_bootstrap": False,
            "cancelled_before_grant": False,
            "runtime_identity": {},
        },
    }



def _pytest_available(python: str) -> bool:
    return subprocess.run(
        [python, "-c", "import pytest"], capture_output=True, check=False, timeout=60
    ).returncode == 0


def _parse_scenarios(stdout: str, junit: Path | None) -> list[dict]:
    scenarios: list[dict] = []
    pending: dict | None = None

    def _status(text: str) -> str | None:
        if re.search(r"\bFAIL(?:ED)?\b", text):
            return "failed"
        if re.search(r"\bERROR\b", text):
            return "failed"
        if re.search(r"\bskipped\b", text):
            return "skipped"
        if re.search(r"\bok\b", text):
            return "passed"
        return None

    def _append(entry: dict, status: str | None) -> None:
        scenarios.append({**entry, "status": status or "failed"})

    for raw_line in stdout.splitlines():
        line = raw_line.strip()
        if pending is not None and line in {"ok", "FAIL", "ERROR"}:
            _append(pending, "passed" if line == "ok" else "failed")
            pending = None
            continue
        if "..." not in line:
            continue
        prefix, suffix = line.split("...", 1)
        match = SCENARIO_HEADER_RE.match(prefix.strip())
        if not match:
            continue
        if pending is not None:
            _append(pending, None)
        entry = {
            "id": match.group("name"),
            "name": match.group("class") or match.group("name"),
        }
        result = _status(suffix)
        if result is None:
            pending = entry
        else:
            _append(entry, result)
    if pending is not None:
        _append(pending, None)
    if junit is not None and junit.exists():
        from defusedxml import ElementTree

        try:
            report = ElementTree.parse(junit)
        except (ParseError, ValueError) as exc:
            raise RuntimeError(f"unreadable JUnit report: {exc}") from exc
        scenarios = []
        for case in report.getroot().iter("testcase"):
            status = "passed"
            if case.find("skipped") is not None:
                status = "skipped"
            elif case.find("failure") is not None or case.find("error") is not None:
                status = "failed"
            scenarios.append(
                {
                    "id": case.get("name") or "unknown",
                    "name": case.get("classname") or case.get("name") or "unknown",
                    "status": status,
                }
            )
    return scenarios


def _run_suite(layer: str, runtime_root: Path, python: str, junit: Path | None) -> tuple[int, str, str, str]:
    if layer == "installed":
        with tempfile.TemporaryDirectory(prefix="kanban-installed-suite-") as home:
            env = _installed_env(home, runtime_root)
            env.update(HERMES_PYTHON=python, HERMES_CONFORMANCE_RUNTIME_ROOT=str(runtime_root))
            result = subprocess.run([python, "-c", _installed_unittest_runner(), *map(str, TEST_FILES)],
                                    check=False, cwd=runtime_root, env=env, capture_output=True, text=True,
                                    encoding="utf-8", errors="replace", timeout=300)
        return result.returncode, result.stdout + result.stderr, "python -c <installed conformance runner>", str(runtime_root)
    env = os.environ.copy()
    env.update(
        {
            "PYTHONDONTWRITEBYTECODE": "1",
            "HERMES_PYTHON": python,
            "HERMES_CONFORMANCE_RUNTIME_ROOT": str(runtime_root),
            "HERMES_HOME": tempfile.mkdtemp(prefix="kanban-suite-home-"),
            "HERMES_KANBAN_HOME": tempfile.mkdtemp(prefix="kanban-suite-kanban-"),
            "PYTHONPATH": _pythonpath(layer, runtime_root),
        }
    )
    if layer == "source" and _pytest_available(python):
        command = [str(REPO_ROOT / "scripts" / "run_tests.sh"), *map(str, TEST_FILES)]
        runner = "scripts/run_tests.sh"
        cwd = REPO_ROOT
    else:
        command = [python, "-m", "unittest", "-v", *TEST_MODULES]
        runner = "python -m unittest"
        cwd = REPO_ROOT
    result = subprocess.run(
        command,
        check=False, cwd=cwd,
        env=env,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=300,
    )
    return result.returncode, result.stdout + result.stderr, runner, env["PYTHONPATH"]


def _run_scenario_probe(layer: str, runtime_root: Path, python: str) -> tuple[int, str]:
    """Recover test ids when the canonical runner only prints file summaries."""
    if layer == "installed":
        code, output, _, _ = _run_suite(layer, runtime_root, python, None)
        return code, output
    env = os.environ.copy()
    env.update(
        {
            "PYTHONDONTWRITEBYTECODE": "1",
            "HERMES_CONFORMANCE_RUNTIME_ROOT": str(runtime_root),
            "HERMES_HOME": tempfile.mkdtemp(prefix="kanban-scenario-home-"),
            "HERMES_KANBAN_HOME": tempfile.mkdtemp(prefix="kanban-scenario-kanban-"),
            "PYTHONPATH": _pythonpath(layer, runtime_root),
        }
    )
    command = [python, "-m", "unittest", "-v", *TEST_MODULES]
    result = subprocess.run(
        command,
        check=False, cwd=REPO_ROOT,
        env=env,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=300,
    )
    return result.returncode, result.stdout + result.stderr



def _write_receipt(path: Path, receipt: dict) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(json.dumps(receipt, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    temporary.replace(path)
    return path


def _initial_receipt(layer, created, runtime_root) -> dict[str, Any]:
    return {
        "schema_version": 2,
        "created_at": created,
        "reference": {
            "layer": layer,
            "protocol": PROTOCOL,
            "runtime_root": str(runtime_root),
            "policy_digest": None,
        },
        "result": {"status": "incomplete", "scenarios": [], "diagnostics": []},
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--layer", choices=("source", "installed", "active"), required=True)
    parser.add_argument("--runtime-root", type=Path, default=None)
    parser.add_argument("--policy-root", type=Path, default=None)
    parser.add_argument("--receipt-dir", type=Path, default=REPO_ROOT / ".lifecycle-receipts")
    parser.add_argument("--receipt", type=Path, default=None)
    parser.add_argument("--junit", type=Path, default=None)
    native_mode = parser.add_mutually_exclusive_group()
    native_mode.add_argument("--native-dispatcher", action="store_true",
                             help="start an exclusive transient gateway in a disposable VM")
    native_mode.add_argument("--maintenance-dispatcher", action="store_true",
                             help="start an exclusive transient gateway on this offline paused installation")
    args = parser.parse_args(argv)
    native = args.native_dispatcher or args.maintenance_dispatcher
    if native and (args.layer != "installed" or not args.runtime_root or not args.policy_root):
        parser.error("native dispatcher proof requires --layer installed, --runtime-root and --policy-root")

    runtime_root = (args.runtime_root or REPO_ROOT).resolve()
    created = datetime.now(UTC).isoformat()
    receipt = _initial_receipt(args.layer, created, runtime_root)
    if args.layer != "active":
        receipt["result"]["checks"] = {
            "dispatcher_materialization": _empty_materialization_check(),
        }
    receipt_path = args.receipt or args.receipt_dir / f"kanban-lifecycle-{args.layer}-{int(time.time())}.json"
    proof = ExitStack()
    finish_maintenance = None
    try:
        policy_root = args.policy_root.resolve() if args.policy_root else None
        check_policy = None
        if native:
            _native_manager_env()
            driver = runpy.run_path(str(NATIVE_DRIVER))
            driver["no_ambient_inputs"](runtime_root)
            if args.maintenance_dispatcher:
                finish_maintenance = proof.enter_context(driver["watch_offline"](runtime_root))
            else:
                driver["armed_guest"]()
            _committed_interpreter(runtime_root, sys.executable, args.maintenance_dispatcher)
            frozen = Path(proof.enter_context(tempfile.TemporaryDirectory(prefix="kanban-native-policy-"))) / "policy"
            check_policy = _freeze_native_policy(policy_root, frozen)
            policy_root = frozen
        receipt["reference"]["policy_digest"] = check_policy() if check_policy else _policy_digest(policy_root)
        if args.layer == "active":
            receipt["result"]["diagnostics"].append(
                "active verification requires the layered verifier's live control-plane probe"
            )
            _write_receipt(receipt_path, receipt)
            print(json.dumps(receipt, indent=2, sort_keys=True))
            return 2
        if not runtime_root.is_dir():
            raise RuntimeError(f"runtime root does not exist: {runtime_root}")
        identity = _probe_identity(runtime_root, sys.executable, layer=args.layer)
        if native and (not identity.get("version") or identity["version"] == "unknown"
                       or not re.fullmatch(r"[a-f0-9]{40}", str(identity.get("code_sha")))
                       or not re.fullmatch(r"[a-f0-9]{64}", str(identity.get("fingerprint")))):
            raise RuntimeError("selected runtime did not report a complete native code identity")
        if args.layer == "installed":
            reported_root = identity.get("module_root")
            if not reported_root:
                raise RuntimeError("installed runtime identity did not report module_root")
            try:
                observed_root = Path(str(reported_root)).resolve()
            except (OSError, RuntimeError, ValueError) as exc:
                raise RuntimeError(
                    f"installed runtime identity has invalid module_root: {reported_root!r}"
                ) from exc
            if observed_root != runtime_root:
                raise RuntimeError(
                    "installed runtime identity root mismatch: "
                    f"expected {runtime_root}, got {observed_root}"
                )
        receipt["reference"].update(
            {
                "code_sha": identity.get("code_sha"),
                "fingerprint": identity.get("fingerprint"),
                "version": identity.get("version"),
                "module_root": identity.get("module_root"),
            }
        )
        receipt["result"]["checks"]["dispatcher_materialization"] = _dispatcher_materialization_check(
            args.layer,
            runtime_root,
            sys.executable,
            identity,
            native_dispatcher=native, maintenance=args.maintenance_dispatcher,
            policy_root=policy_root, check_policy=check_policy,
        )
        return_code, output, runner, pythonpath = _run_suite(
            args.layer, runtime_root, sys.executable, args.junit
        )
        # Installed unittest writes only stdout, never a junit file supplied by a previous run.
        scenarios = _parse_scenarios(output, args.junit if args.layer == "source" else None)
        if not scenarios:
            probe_code, probe_output = _run_scenario_probe(
                args.layer, runtime_root, sys.executable,
            )
            scenarios = _parse_scenarios(probe_output, None)
            receipt["reference"]["scenario_runner"] = "python -m unittest -v"
            if return_code == 0 and probe_code != 0:
                return_code = probe_code
                output += "\n" + probe_output
        receipt["reference"]["runner"] = runner
        receipt["reference"]["pythonpath"] = pythonpath
        receipt["result"]["scenarios"] = scenarios
        materialization = receipt["result"]["checks"]["dispatcher_materialization"]
        if check_policy:
            check_policy()
        if finish_maintenance is not None:
            _final_maintenance_inventory(runtime_root)
            receipt["reference"]["maintenance"] = finish_maintenance()
        combined_exit_code = (
            0
            if return_code == 0 and materialization["status"] == "pass"
            else 1
        )
        receipt["result"]["status"] = "pass" if combined_exit_code == 0 else "failed"
        if return_code != 0:
            receipt["result"]["diagnostics"].append(output[-4000:])
        elif materialization["status"] != "pass":
            receipt["result"]["diagnostics"].append(
                "dispatcher materialization check failed"
            )
        receipt["result"]["exit_code"] = combined_exit_code
    except (OSError, RuntimeError, subprocess.SubprocessError) as exc:
        receipt["result"]["diagnostics"].append(str(exc))
    finally:
        proof.close()
    _write_receipt(receipt_path, receipt)
    print(json.dumps(receipt, indent=2, sort_keys=True))
    status = receipt["result"]["status"]
    return 0 if status == "pass" else 1 if status == "failed" else 2


if __name__ == "__main__":
    raise SystemExit(main())
