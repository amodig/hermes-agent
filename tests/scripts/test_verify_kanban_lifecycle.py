"""Regression tests for layered lifecycle runtime selection."""

from __future__ import annotations

import importlib.util
import json
import runpy
import sys
from pathlib import Path

import pytest


SCRIPT = Path(__file__).resolve().parents[2] / "scripts" / "verify_kanban_lifecycle.py"
_SPEC = importlib.util.spec_from_file_location("verify_kanban_lifecycle", SCRIPT)
assert _SPEC is not None and _SPEC.loader is not None
verify_kanban_lifecycle = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(verify_kanban_lifecycle)


def test_installed_verifier_rejects_source_runtime_fallback(tmp_path: Path) -> None:
    receipt_path = tmp_path / "receipt.json"
    code = verify_kanban_lifecycle.main(
        [
            "--layer",
            "installed",
            "--runtime-root",
            str(tmp_path),
            "--receipt",
            str(receipt_path),
        ]
    )

    payload = json.loads(receipt_path.read_text(encoding="utf-8"))
    assert code == 2
    assert payload["result"]["status"] == "incomplete"
    assert payload["result"]["scenarios"] == []


def test_policy_failure_writes_incomplete_receipt(tmp_path: Path) -> None:
    receipt_path = tmp_path / "receipt.json"
    code = verify_kanban_lifecycle.main([
        "--layer", "source", "--policy-root", str(tmp_path), "--receipt", str(receipt_path),
    ])
    receipt = json.loads(receipt_path.read_text(encoding="utf-8"))
    assert code == 2
    assert receipt["result"]["status"] == "incomplete"
    assert receipt["result"]["scenarios"] == []
    assert receipt["reference"]["policy_digest"] is None
    assert any("scripts/verify_lifecycle.py" in message
               for message in receipt["result"]["diagnostics"])
    assert verify_kanban_lifecycle._policy_digest(None) is None


def test_installed_suite_runs_both_modules_without_source_runtime_fallback(
    tmp_path: Path, monkeypatch,
) -> None:
    source_root = tmp_path / "source"
    runtime_root = tmp_path / "runtime"
    test_package = source_root / "tests" / "hermes_cli"
    test_package.mkdir(parents=True)
    runtime_root.mkdir()
    (source_root / "tests" / "__init__.py").write_text("", encoding="utf-8")
    (test_package / "__init__.py").write_text("", encoding="utf-8")
    (source_root / "toolsets.py").write_text("VALUE = 'source'\n", encoding="utf-8")
    (runtime_root / "toolsets.py").write_text("VALUE = 'runtime'\n", encoding="utf-8")
    first_file = test_package / "test_installed.py"
    first_file.write_text(
        "import sys\n"
        "import unittest\n"
        "from pathlib import Path\n"
        "import toolsets\n"
        "\n"
        "class InstalledRuntimeTest(unittest.TestCase):\n"
        "    def test_runtime_module_wins_over_source_checkout(self):\n"
        "        source_root = Path(__file__).resolve().parents[2]\n"
        "        self.assertNotIn(str(source_root), sys.path)\n"
        "        self.assertEqual(toolsets.VALUE, 'runtime')\n",
        encoding="utf-8",
    )
    helper_file = test_package / "kanban_conformance_fixture.py"
    helper_file.write_text(
        "import unittest\n"
        "\n"
        "class KanbanConformanceFixture(unittest.TestCase):\n"
        "    pass\n",
        encoding="utf-8",
    )
    second_file = test_package / "test_installed_upgrade.py"
    second_file.write_text(
        "from tests.hermes_cli import kanban_conformance_fixture as MODULE\n"
        "\n"
        "class InstalledUpgradeTest(MODULE.KanbanConformanceFixture):\n"
        "    def test_second_module_does_not_expose_source_runtime(self):\n"
        "        import source_only_runtime\n"
        "        self.assertIsNotNone(source_only_runtime)\n",
        encoding="utf-8",
    )
    (source_root / "source_only_runtime.py").write_text(
        "VALUE = 'source'\n", encoding="utf-8",
    )
    monkeypatch.setattr(verify_kanban_lifecycle, "REPO_ROOT", source_root)
    monkeypatch.setattr(
        verify_kanban_lifecycle, "TEST_FILES", (first_file, second_file),
    )

    code, output, runner, pythonpath = verify_kanban_lifecycle._run_suite(
        "installed", runtime_root, sys.executable, None,
    )

    assert code != 0
    assert pythonpath == str(runtime_root)
    assert "test_runtime_module_wins_over_source_checkout" in output
    assert "test_second_module_does_not_expose_source_runtime" in output
    assert "FAILED (errors=1)" in output
    assert runner == "python -c <installed conformance runner>"


def test_policy_digest_uses_trusted_policy_owner_coverage(tmp_path: Path) -> None:
    owner_path = tmp_path / "scripts" / "verify_lifecycle.py"
    helper_path = tmp_path / "scripts" / "new_policy_helper.py"
    owner_path.parent.mkdir(parents=True)
    owner_path.write_text(
        "from hashlib import sha256\n"
        "from pathlib import Path\n"
        "\n"
        "def policy_digest(policy_root):\n"
        "    helper = Path(policy_root) / 'scripts' / 'new_policy_helper.py'\n"
        "    return sha256(helper.read_bytes()).hexdigest()\n",
        encoding="utf-8",
    )
    helper_path.write_text("VALUE = 1\n", encoding="utf-8")
    owner = runpy.run_path(str(owner_path))
    owner_digest = owner["policy_digest"](tmp_path)
    assert verify_kanban_lifecycle._policy_digest(tmp_path) == owner_digest

    helper_path.write_text("VALUE = 2\n", encoding="utf-8")
    changed_owner_digest = owner["policy_digest"](tmp_path)
    assert changed_owner_digest != owner_digest
    assert verify_kanban_lifecycle._policy_digest(tmp_path) == changed_owner_digest


def test_policy_digest_rejects_malformed_owner_digest(tmp_path: Path) -> None:
    owner_path = tmp_path / "scripts" / "verify_lifecycle.py"
    owner_path.parent.mkdir(parents=True)
    owner_path.write_text(
        "def policy_digest(policy_root):\n"
        "    return 'A' * 64\n",
        encoding="utf-8",
    )

    with pytest.raises(RuntimeError, match="scripts/verify_lifecycle.py"):
        verify_kanban_lifecycle._policy_digest(tmp_path)


def test_dispatcher_timeout_preserves_partial_phase_output(tmp_path, monkeypatch):
    import subprocess

    real_run = subprocess.run

    def short_deadline(*args, **kwargs):
        kwargs["timeout"] = 2
        return real_run(*args, **kwargs)

    monkeypatch.setattr(verify_kanban_lifecycle.subprocess, "run", short_deadline)
    probe = tmp_path / "tests/gateway/fixtures/kanban_owner_probe.py"
    probe.parent.mkdir(parents=True)
    probe.write_text(
        "import os, time\n"
        "os.write(2, b'dispatcher probe: materializing runtime\\xff\\n')\n"
        "os.write(1, b'worker preparation started\\n')\n"
        "time.sleep(30)\n", encoding="utf-8",
    )
    result = verify_kanban_lifecycle._dispatcher_materialization_check(
        "source", tmp_path, sys.executable, {}, temp_root=tmp_path,
    )
    assert result["status"] == "failed"
    diagnostics = "\n".join(result["diagnostics"])
    assert "TimeoutExpired: after 2s" in diagnostics
    assert "probe stderr: dispatcher probe: materializing runtime\ufffd" in diagnostics
    assert "probe stdout: worker preparation started" in diagnostics
    assert result["evidence"]["worker_bootstrap"] is False


def test_installed_receipt_never_promotes_synthetic_placement(tmp_path, monkeypatch):
    monkeypatch.setattr(verify_kanban_lifecycle.subprocess, "run", lambda *a, **k: pytest.fail("installed ran the source probe"))
    check = verify_kanban_lifecycle._dispatcher_materialization_check(
        "installed", tmp_path, sys.executable, {}, temp_root=tmp_path,
    )
    assert check["status"] == "failed"
    assert any("requires native guarded-owner evidence" in d for d in check["diagnostics"])
    assert not check["evidence"]["worker_bootstrap"]
    assert check["evidence"]["runtime_identity"] == {}


def test_native_opt_in_without_bus_starts_nothing(tmp_path, monkeypatch):
    monkeypatch.delenv("DBUS_SESSION_BUS_ADDRESS", raising=False)
    monkeypatch.setattr(verify_kanban_lifecycle.subprocess, "run", lambda *a, **k: pytest.fail("unexpected launch"))
    check = verify_kanban_lifecycle._dispatcher_materialization_check(
        "installed", tmp_path, sys.executable, {}, temp_root=tmp_path, native_dispatcher=True, policy_root=tmp_path)
    assert check["status"] == "failed"
    assert "user bus" in " ".join(check["diagnostics"])


def test_native_witness_requires_literal_values_and_selected_identity(tmp_path):
    unit = "hermes-gateway-lifecycle-proof.service"
    aggregate = "/user.slice/user-123.slice/user@123.service/autonomous.slice"
    identity = dict(protocol=1, pid=42, start_time=123, version="1", code_sha="a" * 40, fingerprint="b" * 64,
                    generation="c" * 64, dependency_fingerprint="d" * 64, module_root=str(tmp_path))
    selected = identity | dict(pid=10, generation="", dependency_fingerprint="")
    guard = {"id": "cto-consequence-guard", "module_sha256": "e" * 64, "manifest_sha256": "f" * 64}
    kernel = dict(gateway=dict(unit=unit, cgroup=f"{aggregate}/{unit}", main_pid=21), task_id="card", run_id=3,
                  executor_pid=42, worker_cgroup=f"{aggregate}/autonomous-workers.slice/hermes-worker-kanban-card-run-3.scope",
                  attempt_id="attempt", execution_id="execution", instance_id="instance", gateway_start_time=33,
                  grant_pipe=[16, 345], policy_plugin=guard)
    raw = dict(kernel=kernel, runtime_identity=identity, launched_before_claim=False, same_gateway=True,
               post_stop_same_gateway=True, model_http_requests=0, grant_write_attempts=0,
               worker_scope_removed=True, gateway_collected=True, no_tool_calls=True, no_model_requests=True,
               pre_stop_clean=True, stop_boundary="canonical")

    def error(raw, selected, root):
        return verify_kanban_lifecycle._native_evidence_error(raw, selected, root, guard)

    assert error(raw, selected, tmp_path) is None
    assert error({k: v for k, v in raw.items() if k != "kernel"}, selected, tmp_path)
    assert error(raw | {"kernel": kernel | {"policy_plugin": guard | {"module_sha256": "old"}}}, selected, tmp_path)
    for key in ("same_gateway", "post_stop_same_gateway", "worker_scope_removed", "gateway_collected",
                "no_tool_calls", "no_model_requests", "pre_stop_clean"):
        assert error(raw | {key: False}, selected, tmp_path)
        assert error(raw | {key: 1}, selected, tmp_path)
    for boundary in ("canonical ", "duplicate", "foreign", True, None):
        assert error(raw | {"stop_boundary": boundary}, selected, tmp_path)
    for key in ("model_http_requests", "grant_write_attempts"):
        for bad in (False, None, 1, "0"):
            assert error(raw | {key: bad}, selected, tmp_path)
    assert error({k: v for k, v in raw.items() if k != "launched_before_claim"}, selected, tmp_path)
    assert error(raw | {"launched_before_claim": 0}, selected, tmp_path)
    for key in ("module_root", "code_sha", "fingerprint", "generation", "dependency_fingerprint"):
        assert error(raw, selected | {key: "different"}, tmp_path)
    assert error(raw | {"kernel": kernel | {"executor_pid": 43}}, selected, tmp_path)
    assert error(raw | {"kernel": kernel | {"run_id": 4}}, selected, tmp_path)


def test_native_stop_transcript_requires_clean_pre_stop_and_canonical_boundary():
    from agent.turn_failure_copy import AUTOMATION_INTERRUPTED_NOTICE, FAILED_TURN_DISPLAY_KIND
    from tests.gateway.fixtures import kanban_native_proof as native

    reservation = dict(admission_id="admission", session_id="session", generation=7, epoch=3)
    settled = ("admission", "session", 7, 3, "terminal", "interrupted")
    canonical = ("assistant", AUTOMATION_INTERRUPTED_NOTICE, None, None, None, FAILED_TURN_DISPLAY_KIND)

    def store(messages=(), admission=settled):
        import sqlite3
        db = sqlite3.connect(":memory:")
        db.execute("CREATE TABLE session_admissions (admission_id TEXT, target_session_id TEXT, generation INTEGER, "
                   "owner_epoch INTEGER, status TEXT, outcome TEXT)")
        db.execute("CREATE TABLE messages (id INTEGER PRIMARY KEY, session_id TEXT, role TEXT, content TEXT, "
                   "tool_calls TEXT, tool_call_id TEXT, tool_name TEXT, display_kind TEXT)")
        db.execute("INSERT INTO session_admissions VALUES (?,?,?,?,?,?)", admission)
        for row in messages:
            db.execute("INSERT INTO messages (session_id,role,content,tool_calls,tool_call_id,tool_name,display_kind) "
                       "VALUES ('session',?,?,?,?,?,?)", row)
        return db

    native.require_clean_transcript(store([("user", "do the card", None, None, None, None)]), "session")
    for row in (("assistant", "foreign reply", None, None, None, None),
                ("tool", "{}", None, "call", "kanban_complete", None)):
        with pytest.raises(RuntimeError, match="before Stop"):
            native.require_clean_transcript(store([row]), "session")

    assert native.require_stop_boundary(store([canonical]), reservation) == "canonical"
    assert native.require_stop_boundary(store(), reservation) == "none"
    assert native.require_stop_boundary(store([("user", "do the card", None, None, None, None),
                                               canonical]), reservation) == "canonical"
    for messages in ([canonical, canonical],
                     [("assistant", AUTOMATION_INTERRUPTED_NOTICE, None, None, None, "reply")],
                     [("assistant", "foreign reply", None, None, None, FAILED_TURN_DISPLAY_KIND)],
                     [("assistant", AUTOMATION_INTERRUPTED_NOTICE, None, None, None, None)],
                     [("assistant", AUTOMATION_INTERRUPTED_NOTICE, "[]", None, None, FAILED_TURN_DISPLAY_KIND)],
                     [("assistant", AUTOMATION_INTERRUPTED_NOTICE, None, None, "kanban_complete",
                       FAILED_TURN_DISPLAY_KIND)],
                     [("tool", "{}", None, "call", "kanban_complete", None)]):
        with pytest.raises(RuntimeError, match="confirmed interruption boundary"):
            native.require_stop_boundary(store(messages), reservation)
    for admission in (settled[:2] + (8,) + settled[3:], settled[:4] + ("unknown", "interrupted"),
                      settled[:5] + ("cancelled",)):
        with pytest.raises(RuntimeError, match="exact generation"):
            native.require_stop_boundary(store([canonical], admission), reservation)


@pytest.mark.platforms("linux")
def test_committed_venv_is_not_its_realpath_interpreter(tmp_path, monkeypatch):
    from pm.environments import install_state_dir, runtime_facts_path, site_packages
    root = SCRIPT.parents[1]
    monkeypatch.setenv("HERMES_HOME", str(tmp_path))
    venv = install_state_dir(root) / "environments" / "other"
    (venv / "bin").mkdir(parents=True)
    (venv / "bin/python").symlink_to(sys.executable)
    (venv / "pyvenv.cfg").touch()
    site_packages(venv).mkdir(parents=True)
    runtime_facts_path(root).write_text(json.dumps({"packages": {"venv": {"environment": str(venv)}}}))
    with pytest.raises(RuntimeError, match="invoke verifier with the committed venv/bin/python"):
        verify_kanban_lifecycle._committed_interpreter(root, sys.executable)


def test_native_probe_refuses_foreign_units_and_scopes(monkeypatch):
    from tests.gateway.fixtures import kanban_native_proof as native
    from tools import autonomous_resources as resources
    monkeypatch.setattr(native, "listed_units", lambda: ["hermes-worker-existing.scope"])
    monkeypatch.setattr(resources, "check_autonomous_boundary", lambda **k: pytest.fail("existing scope must be left alone"))
    with pytest.raises(RuntimeError, match="already has"):
        native.exclusive()
    monkeypatch.setattr(resources, "check_autonomous_worker", lambda pid: {
        "worker_pid": pid, "worker_cgroup": "/a/workers/hermes-worker-kanban-other-run-3.scope",
        "workers": {"cgroup": "/a/workers"}, "aggregate": {"cgroup": "/a"},
        "gateways": [{"unit": native.UNIT, "main_pid": 21, "cgroup": "/a/" + native.UNIT}],
        "worker_scopes": ["/a/workers/hermes-worker-kanban-other-run-3.scope"]})
    with pytest.raises(RuntimeError, match="foreign"):
        native.placement(42, 21, "card", 3)


@pytest.mark.parametrize("ambient", ["project", "managed"])
def test_native_ambient_input_refused_before_any_launch(ambient, tmp_path, monkeypatch):
    v = verify_kanban_lifecycle
    receipt = tmp_path / "receipt.json"
    marker = tmp_path / ("managed" if ambient == "managed" else ".env")
    marker.touch()
    lstat = Path.lstat
    monkeypatch.setattr(Path, "lstat", lambda p: lstat(tmp_path / "managed") if p == Path("/etc/hermes") else lstat(p))
    monkeypatch.setattr(v, "_native_manager_env", dict)
    monkeypatch.setattr(v.subprocess, "run", lambda *a, **k: pytest.fail("launched before checking ambient inputs"))
    assert v.main(["--layer", "installed", "--native-dispatcher", "--runtime-root", str(tmp_path),
                   "--policy-root", str(tmp_path), "--receipt", str(receipt)]) == 2
    result = json.loads(receipt.read_text())["result"]
    assert result["status"] == "incomplete" and "unexpected native startup input" in result["diagnostics"][0]


@pytest.mark.platforms("linux")
def test_native_policy_snapshot_ignores_unselected_files_and_refuses_drift(tmp_path):
    root = tmp_path / "original"
    plugin = root / "plugins/consequence_guard"
    plugin.mkdir(parents=True)
    (root / "scripts").mkdir()
    guard = plugin / "__init__.py"
    guard.write_bytes(b"selected guard")
    (plugin / "plugin.yaml").touch()
    (root / "scripts/helper_env.py").touch()
    (root / "unselected").write_text("private")
    (root / "scripts/verify_lifecycle.py").write_text(
        "import hashlib\n"
        "def _policy_files(root):\n"
        "    return sorted([*root.glob('scripts/*.py'), *root.glob('plugins/consequence_guard/*')])\n"
        "def policy_digest(root):\n"
        "    return hashlib.sha256(b''.join(p.read_bytes() for p in _policy_files(root))).hexdigest()\n")
    snapshot = tmp_path / "copy"
    verify = verify_kanban_lifecycle._freeze_native_policy(root, snapshot)
    assert verify() == verify_kanban_lifecycle._policy_digest(root)
    assert not (snapshot / "unselected").exists()
    frozen_guard = snapshot / guard.relative_to(root)
    assert frozen_guard.read_bytes() == b"selected guard" and not frozen_guard.stat().st_mode & 0o222
    guard.write_bytes(b"different guard")
    with pytest.raises(RuntimeError, match="changed"):
        verify()
    guard.unlink()
    guard.symlink_to(root / "unselected")
    with pytest.raises(RuntimeError, match="symlink"):
        verify_kanban_lifecycle._freeze_native_policy(root, tmp_path / "bad")


@pytest.mark.parametrize("residual", [False, True])
def test_native_exception_cleanup_observes_and_never_stops_scopes(tmp_path, monkeypatch, residual):
    from io import BytesIO
    from types import SimpleNamespace
    from tests import waiting
    from tests.gateway.fixtures import kanban_native_proof as native
    scope = tmp_path / "autonomous-workers.slice" / "hermes-worker-card.scope"
    scope.parent.mkdir()
    if residual:
        scope.mkdir()
    calls = []

    def once(predicate, *, what, **kwargs):
        calls.append("collection")
        if not predicate():
            raise RuntimeError(what)

    proc = SimpleNamespace(stdin=BytesIO(), wait=lambda **kw: 0)
    monkeypatch.setattr(native.subprocess, "Popen", lambda *a, **kw: proc)
    monkeypatch.setattr(native, "listed_units", list)
    monkeypatch.setattr(native, "exclusive", lambda: calls.append("exclusive"))
    monkeypatch.setattr(waiting, "wait_until", once)
    with pytest.raises(RuntimeError, match="residual" if residual else "proof failed"):
        with native.owned_service([], tmp_path, None, tmp_path, tmp_path / native.UNIT):
            raise RuntimeError("proof failed")
    assert proc.stdin.closed and scope.exists() is residual
    assert calls == (["collection"] if residual else ["collection", "exclusive"])


def test_post_stop_reidentification_rejects_replaced_gateway():
    from tests.gateway.fixtures import kanban_native_proof as native
    gateway = {"main_pid": 123, "unit": native.UNIT, "cgroup": "/a/g"}
    kernel = dict(gateway=gateway, gateway_start_time=42, instance_id="original")
    desc = dict(state="ready", pid=123, instance_id="original", runtime_identity=dict(pid=123, start_time=42))
    native.require_same_gateway(kernel, desc, [gateway], 42)
    for new_desc, live, birth in ((desc | {"instance_id": "replacement"}, [gateway], 42),
                                  (desc, [gateway | {"main_pid": 124}], 42), (desc, [gateway], 43)):
        with pytest.raises(RuntimeError, match="post-Stop"):
            native.require_same_gateway(kernel, new_desc, live, birth)


def test_native_observers_count_partial_grant_and_nonmodel_http(tmp_path):
    import os
    import socket
    from http.server import HTTPServer
    from tests.gateway.fixtures import kanban_native_proof as native

    def partial_write(fd, frame):
        os.write(fd, frame[:1])
        raise TimeoutError("partial")

    r, w = os.pipe()
    try:
        info = os.fstat(w)
        kernel = {"grant_pipe": [info.st_dev, info.st_ino]}
        write = native.observe_grants(tmp_path, partial_write)
        with HTTPServer(("127.0.0.1", 0), native.NativePeer) as peer:
            peer.requests = []
            assert native.final_counts(tmp_path, peer, kernel)["grant_write_attempts"] == 0
            for request in (b"GET /models HTTP/1.0\r\n\r\n", b"INVALID\r\n",
                            b"POST /chat HTTP/1.0\r\nContent-Length: 1\r\n\r\n!"):
                with socket.create_connection(peer.server_address, timeout=2) as client:
                    client.sendall(request)
                    peer.handle_request()
            assert len(peer.requests) == 3
            with pytest.raises(RuntimeError, match="HTTP request"):
                native.final_counts(tmp_path, peer, kernel)
            peer.requests.clear()
            with pytest.raises(TimeoutError, match="partial"):
                write(w, b"private grant")
            assert (tmp_path / "grant-writes").read_text().split() == [str(info.st_dev), str(info.st_ino)]
            with pytest.raises(RuntimeError, match="grant write"):
                native.final_counts(tmp_path, peer, kernel)
            with pytest.raises(OSError):
                write(-1, b"private grant")
            with pytest.raises(RuntimeError, match="unrecognized executor pipe"):
                native.final_counts(tmp_path, peer, kernel)
    finally:
        os.close(w)
        os.close(r)


def test_installed_identity_uses_production_reader_without_booting_cli(tmp_path):
    import shutil
    package = tmp_path / "hermes_cli"
    package.mkdir()
    for path in ("hermes_cli/kanban_runtime.py", "hermes_cli/kanban_runtime_generation.py",
                 "hermes_cli/_startup_fast.py", "hermes_constants.py"):
        shutil.copyfile(SCRIPT.parents[1] / path, tmp_path / path)
    (package / "__init__.py").write_text('__version__ = "fixture"\n')
    (package / "main.py").write_text("raise SystemExit('CLI boot is forbidden')\n")
    (tmp_path / "hermes_bootstrap.py").write_text("raise SystemExit('bootstrap is forbidden')\n")
    marker = tmp_path / ".update-incomplete"
    marker.write_bytes(b"unfinished")
    identity = verify_kanban_lifecycle._probe_identity(tmp_path, sys.executable, layer="installed")
    assert identity["module_root"] == str(tmp_path) and identity["version"] == "fixture"
    assert marker.read_bytes() == b"unfinished"


@pytest.mark.platforms("linux")
def test_service_launch_uses_real_no_install_bootstrap_in_empty_home(tmp_path):
    import os
    import shutil
    import subprocess
    from tests.gateway.fixtures import kanban_native_proof as native

    root = tmp_path / "checkout"
    (root / ".git").mkdir(parents=True)
    (root / "pyproject.toml").touch()
    shutil.copyfile(SCRIPT.parents[1] / "hermes_bootstrap.py", root / "hermes_bootstrap.py")
    home = tmp_path / "home"
    home.mkdir()
    env = verify_kanban_lifecycle._installed_env(str(home), root) | {
        "TMPDIR": str(tmp_path), "OPENAI_API_KEY": "loopback-only", "OPENAI_BASE_URL": "http://127.0.0.1"}
    # Trip BEFORE production prepare_launch can adopt, sync or re-exec on this unstamped checkout.
    script = """import os, sys
from pathlib import Path
sys.path[:0] = sys.argv[1:3]
from hermes_cli import steward
def refuse(*args):
    raise SystemExit('reached source provisioning')
steward.read_install_stamp = refuse
import hermes_bootstrap
from pm.install import lazy_installs_allowed
assert hermes_bootstrap._root == Path(sys.argv[1])
assert not lazy_installs_allowed() and sys.executable == sys.argv[3] and 'MANAGER_SECRET' not in os.environ
"""
    prefix = native.service_python(env)
    child = ["-c", script, str(root), str(SCRIPT.parents[1]), sys.executable]
    for launch, expected in ((prefix, 0), ([p for p in prefix if p != "HERMES_DISABLE_LAZY_INSTALLS=1"], 1)):
        proc = subprocess.run([*launch, *child], check=False, cwd=root, env={"PATH": os.defpath, "MANAGER_SECRET": "not-forwarded"},
                              capture_output=True, text=True, timeout=15)
        assert proc.returncode == expected, proc.stderr
        if expected:
            assert "reached source provisioning" in proc.stderr


@pytest.mark.parametrize("kind", ["pull", "zip", "publication", "repair", "completion", "missing-deps"])
def test_no_install_launch_still_refuses_recovery(tmp_path, monkeypatch, kind):
    from hermes_cli import _early_recovery as recovery
    from hermes_cli.venv_sync import completion_pending_path
    from pm.environments import install_state_dir, runtime_facts_path
    from tests.gateway.fixtures import kanban_native_proof as native
    root = tmp_path / "runtime"
    (root / ".git").mkdir(parents=True)
    monkeypatch.setenv("HERMES_HOME", str(tmp_path / "private"))
    monkeypatch.setenv("HERMES_DISABLE_LAZY_INSTALLS", "1")
    state = install_state_dir(root)
    path = {"pull": recovery.interrupted_pull_marker(root), "zip": root / recovery.ZIP_SWAP_JOURNAL,
            "publication": state / "publication.json", "repair": state / ".repair-incomplete",
            "completion": completion_pending_path(root), "missing-deps": runtime_facts_path(root)}[kind]
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("{}")
    with pytest.raises(RuntimeError, match="unexpected native startup input|requires dependency recovery"):
        native.clean_launch(root)
    assert path.read_text() == "{}"


@pytest.mark.platforms("linux")
@pytest.mark.parametrize("residual", ["none", "gateway", "sibling", "observer-timeout"])
def test_outer_timeout_rechecks_collection_and_preserves_uncollected_home(tmp_path, monkeypatch, residual):
    from contextlib import ExitStack
    import shutil
    import subprocess
    from tests import waiting
    from tests.gateway.fixtures import kanban_native_proof as native
    from tools import autonomous_resources as resources

    proof = tmp_path / "proof"
    proof.mkdir()
    (proof / "evidence").write_text("private")
    tree = tmp_path / "manager"
    aggregate = tree / "autonomous.slice"
    workers = aggregate / "autonomous-workers.slice"
    workers.mkdir(parents=True)
    if residual == "gateway":
        (aggregate / native.UNIT).mkdir()
    if residual == "sibling":
        (workers / "hermes-worker-kanban-card-run-1.scope").mkdir()
    report = {"manager": "/manager", "aggregate": {"cgroup": "/manager/autonomous.slice"},
              "gateways": [], "worker_scopes": []}
    monkeypatch.setattr(resources, "CGROUP_ROOT", tmp_path)
    monkeypatch.setattr(resources, "check_autonomous_boundary", lambda *, pid: report)
    monkeypatch.setattr(native, "listed_units", list)
    monkeypatch.setattr(native, "expose_drivers", lambda: None)  # pytest already owns tests.*
    def once(predicate, **kw):
        if not predicate():
            raise RuntimeError(kw["what"])
    monkeypatch.setattr(waiting, "wait_until", once)
    communicate = subprocess.Popen.communicate
    monkeypatch.setattr(subprocess.Popen, "communicate", lambda self, timeout: communicate(self, timeout=.1))
    observed = []
    def observe(argv, **kwargs):
        assert "external_collection" in argv[5] and 0 < kwargs["timeout"] <= 65
        observed.append(int(argv[-1]))
        if residual == "observer-timeout":
            raise subprocess.TimeoutExpired(argv, kwargs["timeout"])
        try:
            native.external_collection(observed[-1])
        except RuntimeError as exc:
            return subprocess.CompletedProcess(argv, 1, stderr=str(exc))
        return subprocess.CompletedProcess(argv, 0, stderr="")
    monkeypatch.setattr(subprocess, "run", observe)
    expected = subprocess.TimeoutExpired if residual == "none" else RuntimeError
    with pytest.raises(expected) as exc, ExitStack() as cleanup:
        cleanup.callback(shutil.rmtree, proof)
        verify_kanban_lifecycle._native_controller([sys.executable, "-I", "-S", "-c", "import time; time.sleep(60)"],
                                                  tmp_path, {}, proof, cleanup)
    assert len(observed) == 1 and observed[0] > 0
    assert proof.exists() == (residual != "none")
    if proof.exists():
        assert str(proof) in str(exc.value) and (proof / "evidence").read_text() == "private"


@pytest.mark.parametrize("stop", ["authorization", "commitment", "unknown"])
def test_native_refuses_before_service_on_preflight_failure(tmp_path, monkeypatch, stop):
    v = verify_kanban_lifecycle
    calls = []

    def gate(name):
        calls.append(name)
        if stop == name:
            raise RuntimeError(f"refused {name}")

    monkeypatch.setattr(v, "_native_manager_env", dict)
    monkeypatch.setattr(v.runpy, "run_path", lambda _: {
        "no_ambient_inputs": lambda _: None, "armed_guest": lambda: gate("authorization")})
    monkeypatch.setattr(v, "_committed_interpreter", lambda *args: gate("commitment"))
    monkeypatch.setattr(v, "_freeze_native_policy", lambda *args: lambda: "d" * 64)
    def unknown(*args, **kwargs):
        calls.append("identity")
        return {"version": "unknown", "code_sha": "a" * 40, "fingerprint": "b" * 64}
    monkeypatch.setattr(v, "_probe_identity", unknown)
    monkeypatch.setattr(v, "_dispatcher_materialization_check", lambda *a, **k: pytest.fail("admitted failed preflight"))
    monkeypatch.setattr(v, "_run_suite", lambda *a, **k: pytest.fail("booted scenarios before preflight"))
    receipt = tmp_path / "receipt.json"
    assert v.main(["--layer", "installed", "--native-dispatcher", "--runtime-root", str(tmp_path),
                   "--policy-root", str(tmp_path), "--receipt", str(receipt)]) == 2
    result = json.loads(receipt.read_text())["result"]
    assert result["status"] == "incomplete" and result["diagnostics"]
    assert calls == {"authorization": ["authorization"], "commitment": ["authorization", "commitment"],
                     "unknown": ["authorization", "commitment", "identity"]}[stop]


@pytest.mark.platforms("linux")
def test_maintenance_binding_rejects_missing_or_symlink_estop(tmp_path, monkeypatch):
    import os
    import pwd
    from types import SimpleNamespace
    from tests.gateway.fixtures import kanban_native_proof as native

    uid = os.getuid()
    if uid == 0:
        pytest.skip("maintenance proof requires a non-root user")
    monkeypatch.setattr(pwd, "getpwuid", lambda _: SimpleNamespace(pw_dir=str(tmp_path)))
    fleet = tmp_path / ".hermes"
    fleet.mkdir()
    root = fleet / "hermes-agent"
    root.mkdir()
    stop = fleet / "ESTOP"
    with pytest.raises(FileNotFoundError):
        native.maintenance_binding(root)
    target = tmp_path / "not-the-hold"
    target.touch()
    stop.symlink_to(target)
    with pytest.raises(RuntimeError, match="ESTOP"):
        native.maintenance_binding(root)
    stop.unlink()
    stop.touch(mode=0o600)
    binding = native.maintenance_binding(root)
    assert binding["estop"] == [stop.stat().st_dev, stop.stat().st_ino, stop.stat().st_ctime_ns]
    with pytest.raises(RuntimeError, match="canonical"):
        native.maintenance_binding(tmp_path / "foreign")


@pytest.mark.platforms("linux")
def test_maintenance_allows_stopped_loaded_gateway_but_not_residual_activity(monkeypatch):
    from types import SimpleNamespace
    from tests.gateway.fixtures import kanban_native_proof as native

    monkeypatch.setenv("HERMES_PROOF_NETNS", "net:[fixture]")
    listing = "hermes-gateway.service loaded inactive dead Hermes gateway\n"
    stopped = "ActiveState=inactive\nSubState=dead\nMainPID=0\nControlPID=0\n"
    details = stopped + "ControlGroup=\n"
    monkeypatch.setattr(native.subprocess, "run", lambda command, **_: SimpleNamespace(
        stdout=listing if "list-units" in command else details))
    assert native.listed_units() == []
    monkeypatch.delenv("HERMES_PROOF_NETNS")
    assert native.listed_units() == ["hermes-gateway.service"]
    monkeypatch.setenv("HERMES_PROOF_NETNS", "net:[fixture]")
    details = stopped
    assert native.listed_units() == ["hermes-gateway.service"]
    details = stopped + "ControlGroup=/autonomous.slice/hermes-gateway.service\n"
    assert native.listed_units() == ["hermes-gateway.service"]
    details = stopped.replace("ControlPID=0", "ControlPID=101") + "ControlGroup=\n"
    assert native.listed_units() == ["hermes-gateway.service"]


@pytest.mark.platforms("linux")
def test_private_network_requires_root_on_same_marker_inode(tmp_path, monkeypatch):
    import os
    from types import SimpleNamespace
    from tests.gateway.fixtures import kanban_native_proof as native

    marker = tmp_path / "marker"
    marker.touch()
    info = SimpleNamespace(st_uid=65534, st_dev=42, st_ino=73)
    uid = os.getuid()
    monkeypatch.setattr(Path, "read_text", lambda _: f"{uid} {uid} 1")
    for answer in ("65534:42:73", "0:42:74", "0:43:73", "0:42:73"):
        monkeypatch.setattr(native.subprocess, "run", lambda *a, **kw: SimpleNamespace(stdout=answer))
        assert native.root_owned_marker(marker, info) == (answer == "0:42:73")


@pytest.mark.platforms("linux")
def test_maintenance_gateway_binds_controller_network(tmp_path):
    import os
    import subprocess
    from tests.gateway.fixtures import kanban_native_proof as native

    env = verify_kanban_lifecycle._installed_env(str(tmp_path), tmp_path) | {
        "TMPDIR": str(tmp_path), "OPENAI_API_KEY": "loopback-only", "OPENAI_BASE_URL": "http://127.0.0.1",
        "HERMES_PROOF_NETNS": os.readlink("/proc/self/ns/net")}
    command = native.service_python(env)
    assert str(os.getpid()) in command
    subprocess.run([*command, "-c", "import os; assert os.readlink('/proc/self/ns/net') == os.environ['HERMES_PROOF_NETNS']"],
                   check=True, timeout=10)
    env["HERMES_PROOF_NETNS"] = "net:[foreign]"
    with pytest.raises(RuntimeError, match="observed controller network"):
        native.service_python(env)


@pytest.mark.platforms("linux")
def test_maintenance_rejects_link_activity_during_proof(tmp_path, monkeypatch):
    import os
    import socket
    from unittest.mock import MagicMock
    from tests.gateway.fixtures import kanban_native_proof as native

    sock = MagicMock()
    events = sock.__enter__.return_value
    monkeypatch.setattr(socket, "socket", lambda *args: sock)
    monkeypatch.setattr(socket, "if_nameindex", lambda: [(1, "lo")])
    monkeypatch.setattr(native, "armed_maintenance", lambda root: None)
    monkeypatch.setenv("HERMES_PROOF_NETNS", os.readlink("/proc/self/ns/net"))
    events.recv.side_effect = BlockingIOError
    with native.watch_offline(tmp_path) as finish:
        finish()
    events.recv.side_effect = None
    events.recv.return_value = b"link event"
    with pytest.raises(RuntimeError, match="network link changed"), native.watch_offline(tmp_path) as finish:
        finish()


@pytest.mark.platforms("linux")
@pytest.mark.parametrize("names", [[], [(1, "lo"), (2, "eth0")]])
def test_maintenance_rejects_missing_inventory_or_already_up_link(tmp_path, monkeypatch, names):
    import fcntl
    import os
    import socket
    import struct
    from unittest.mock import MagicMock
    from tests.gateway.fixtures import kanban_native_proof as native

    sock = MagicMock()
    sock.__enter__.return_value.recv.side_effect = BlockingIOError
    monkeypatch.setattr(socket, "socket", lambda *args: sock)
    monkeypatch.setattr(socket, "if_nameindex", lambda: names)
    monkeypatch.setattr(fcntl, "ioctl", lambda *args: bytes(16) + struct.pack("H", 1))
    monkeypatch.setattr(native, "armed_maintenance", lambda root: None)
    monkeypatch.setenv("HERMES_PROOF_NETNS", os.readlink("/proc/self/ns/net"))
    with pytest.raises(RuntimeError, match="enumerate|interfaces down"), native.watch_offline(tmp_path):
        pytest.fail("qualification began without a proven offline interface inventory")


@pytest.mark.platforms("linux")
@pytest.mark.parametrize("late", ["quiet", "link", "gateway-unit", "gateway-cgroup", "worker-cgroup"])
def test_maintenance_final_inventory_after_dispatcher_cleanup(tmp_path, monkeypatch, late):
    from contextlib import contextmanager

    v = verify_kanban_lifecycle
    phase = []
    binding = {"boot_id": "fixture", "estop": [1, 2, 3]}
    manager = tmp_path / "cgroups" / "manager"
    manager.mkdir(parents=True)
    listing = tmp_path / "units"
    listing.write_text("")
    # Run the real final observer against a selected fixture runtime, with no host bus access.
    driver = tmp_path / "driver.py"
    driver.write_text(
        "import runpy, subprocess\nfrom pathlib import Path\n"
        "def systemctl(cmd, **kwargs):\n"
        "    assert cmd[:3] == ['/usr/bin/systemctl', '--user', 'list-units']\n"
        "    return subprocess.CompletedProcess(cmd, 0, stdout=Path('units').read_text())\n"
        "subprocess.run = systemctl\n"
        f"exclusive = runpy.run_path({str(v.NATIVE_DRIVER)!r})['exclusive']\n"
    )
    monkeypatch.setattr(v, "NATIVE_DRIVER", driver)
    tools = tmp_path / "tools"
    tools.mkdir()
    (tools / "__init__.py").touch()
    (tools / "autonomous_resources.py").write_text(
        "from pathlib import Path\nimport os\n"
        "assert 'FOREIGN_PROOF_INPUT' not in os.environ and os.environ['HERMES_PROOF_NETNS']\n"
        "CGROUP_ROOT = Path.cwd() / 'cgroups'\n"
        "def check_autonomous_boundary(*, pid):\n"
        "    return dict(manager='/manager', gateways=[], worker_scopes=[])\n"
    )
    monkeypatch.setenv("FOREIGN_PROOF_INPUT", "must not reach observer")

    @contextmanager
    def watch(_):
        phase.append("subscribed")
        def finish():
            assert phase == ["subscribed", "worker collected", "suite completed"]
            if late == "link":
                raise RuntimeError("network link changed during maintenance qualification")
            return binding
        yield finish

    def materialize(*args, **kwargs):
        assert phase == ["subscribed"]
        phase.append("worker collected")
        return {"status": "pass"}

    def suite(*args):
        phase.append("suite completed")
        if late == "gateway-unit":
            listing.write_text("hermes-gateway-other.service loaded active running Gateway\n")
        elif late == "gateway-cgroup":
            (manager / "hermes-gateway-other.service").mkdir()
        elif late == "worker-cgroup":
            (manager / "hermes-worker-other.scope").mkdir()
        return 0, "test_case (tests.Proof.test_case) ... ok\n", "unittest", str(tmp_path)

    monkeypatch.setattr(v, "_native_manager_env", dict)
    monkeypatch.setattr(v.runpy, "run_path", lambda _: {
        "no_ambient_inputs": lambda _: None, "watch_offline": watch})
    monkeypatch.setattr(v, "_committed_interpreter", lambda *args: None)
    monkeypatch.setattr(v, "_freeze_native_policy", lambda *args: lambda: "d" * 64)
    monkeypatch.setattr(v, "_probe_identity", lambda *args, **kwargs: {
        "code_sha": "a" * 40, "fingerprint": "b" * 64, "version": "1", "module_root": str(tmp_path)})
    monkeypatch.setattr(v, "_dispatcher_materialization_check", materialize)
    monkeypatch.setattr(v, "_run_suite", suite)
    monkeypatch.setattr(v, "_parse_scenarios", lambda *args: [{"name": "fixture"}])
    receipt = tmp_path / "receipt.json"
    code = v.main(["--layer", "installed", "--maintenance-dispatcher", "--runtime-root", str(tmp_path),
                   "--policy-root", str(tmp_path), "--receipt", str(receipt)])
    data = json.loads(receipt.read_text())
    if late == "quiet":
        assert code == 0 and data["result"]["status"] == "pass"
        assert data["reference"]["maintenance"] == binding
    else:
        assert code == 2 and data["result"]["status"] == "incomplete"
        assert "maintenance" not in data["reference"]
        expected = {"link": "network link changed", "gateway-unit": "user manager already has",
                    "gateway-cgroup": "gateway cgroup has not been collected",
                    "worker-cgroup": "worker scope has not been collected"}
        assert expected[late] in data["result"]["diagnostics"][0]
