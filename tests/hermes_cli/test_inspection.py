"""Real native readers under a prepared, disposable installation; no live homes."""
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import shutil
import stat
import subprocess
import sys
import sysconfig
import threading
import venv

import pytest

ROOT = Path(__file__).resolve().parents[2]


def snapshot(root):
    return {str(p.relative_to(root)): (p.lstat().st_mode, p.lstat().st_mtime_ns,
                                      os.readlink(p) if p.is_symlink() else p.read_bytes() if p.is_file() else None)
            for p in root.rglob("*")}

@pytest.mark.parametrize("phase", ["configured", "currency"])
def test_process_guard_binds_executable_as_well_as_argv(tmp_path, monkeypatch, phase):
    from hermes_cli.inspection import _MutationGuard
    guard = _MutationGuard(tmp_path)
    command = [str(tmp_path / "pm-runtime/prepared/bin/python"), "-I", "-B", "-c",
               "import packaging, tomli_w, truststore; from ruamel.yaml import YAML"]
    if phase == "configured":
        guard.commands.add(tuple(command))
    else:
        guard.phase = "currency"
        monkeypatch.setattr("pm.environments.install_state_dir", lambda root: tmp_path)
    guard.audit("subprocess.Popen", (command[0], command, None, {}))
    with pytest.raises(RuntimeError, match="refused mutation: subprocess.Popen"):
        guard.audit("subprocess.Popen", ("/bin/sh", command, None, {}))


@pytest.mark.skipif(sys.platform != "linux", reason="Linux sandbox launcher")
def test_outer_main_captures_child_streams_before_forwarding(monkeypatch):
    from io import StringIO
    from types import SimpleNamespace
    from hermes_cli import inspection
    stdout, stderr = StringIO(), StringIO()
    monkeypatch.setattr(inspection, "sys", SimpleNamespace(
        platform="linux", flags=SimpleNamespace(isolated=1), dont_write_bytecode=True,
        executable=sys.executable, stdout=stdout, stderr=stderr))
    monkeypatch.setattr(inspection, "_readonly_boundary", lambda: False)
    monkeypatch.setattr(inspection, "_sandbox_command", lambda command: ["sandbox", *command])
    monkeypatch.setattr(os, "statvfs", lambda path: SimpleNamespace(f_flag=0))
    def run(command, **kwargs):
        assert command[0] == "sandbox"
        assert 0 < kwargs.pop("timeout") < float("inf")
        assert kwargs == {"close_fds": True, "capture_output": True, "text": True, "encoding": "utf-8", "check": False}
        return subprocess.CompletedProcess(command, 0, '{"protocol": 1}\n', "safe diagnostic\n")
    monkeypatch.setattr(subprocess, "run", run)
    assert inspection.main(["--root", "/runtime", "--launcher", "/runtime/.hermes/bin/hermes",
                            "--home", "/home", "--profile", "default", "capabilities"]) == 0
    assert stdout.getvalue() == '{"protocol": 1}\n'
    assert stderr.getvalue() == "safe diagnostic\n"



@pytest.mark.skipif(sys.platform != "linux", reason="Linux mount boundary")
@pytest.mark.parametrize("visible_readonly", [True, False])
def test_readonly_boundary_checks_visible_mounts(monkeypatch, visible_readonly):
    from types import SimpleNamespace
    from hermes_cli import inspection
    status = "NoNewPrivs: 1\nCapEff: 0\nCapPrm: 0\nCapInh: 0\nCapAmb: 0\n"
    mounts = (
        "10 0 0:1 / / ro - ext4 /dev/root rw\n"
        "11 10 0:2 / /proc ro - proc proc rw\n"
        "12 11 0:3 / /proc/sys/fs/binfmt_misc rw - binfmt_misc binfmt_misc rw\n"
        "13 10 0:4 / /proc ro - proc proc rw\n"
    )
    monkeypatch.setattr(Path, "read_text", lambda path, **kwargs: {
        "/proc/self/status": status, "/proc/self/mountinfo": mounts,
    }[str(path)])
    opened, closed = [], []
    def open_path(path, flags):
        opened.append((path, flags))
        return 123
    monkeypatch.setattr(os, "open", open_path)
    monkeypatch.setattr(os, "fstatvfs", lambda fd: SimpleNamespace(
        f_flag=os.ST_RDONLY if visible_readonly else 0))
    monkeypatch.setattr(os, "close", closed.append)
    assert inspection._readonly_boundary() is visible_readonly
    assert opened == [("/proc/sys/fs/binfmt_misc", os.O_PATH | os.O_CLOEXEC)]
    assert closed == [123]


@pytest.mark.skipif(sys.platform != "linux", reason="Linux mount boundary")
@pytest.mark.parametrize("path,mode,identity,allowed", [
    ("/dev/null", stat.S_IFCHR, (1, 3), True),
    ("/dev/zero", stat.S_IFCHR, (1, 5), True),
    ("/dev/full", stat.S_IFCHR, (1, 7), True),
    ("/dev/random", stat.S_IFCHR, (1, 8), True),
    ("/dev/urandom", stat.S_IFCHR, (1, 9), True),
    ("/dev/tty", stat.S_IFCHR, (5, 0), True),
    ("/dev/null", stat.S_IFREG, (1, 3), False),
    ("/dev/null", stat.S_IFBLK, (1, 3), False),
    ("/dev/null", stat.S_IFCHR, (5, 0), False),
    ("/dev/other", stat.S_IFCHR, (1, 3), False),
])
def test_readonly_boundary_requires_exact_standard_devices(monkeypatch, path, mode, identity, allowed):
    from types import SimpleNamespace
    from hermes_cli import inspection
    status = "NoNewPrivs: 1\nCapEff: 0\nCapPrm: 0\nCapInh: 0\nCapAmb: 0\n"
    mounts = (f"10 0 0:1 / / ro - ext4 /dev/root rw\n"
              f"11 10 0:2 / /dev ro - tmpfs tmpfs rw\n"
              f"12 11 0:3 / {path} rw - devtmpfs devtmpfs rw\n")
    monkeypatch.setattr(Path, "read_text", lambda path, **kwargs: {
        "/proc/self/status": status, "/proc/self/mountinfo": mounts,
    }[str(path)])
    monkeypatch.setattr(os, "open", lambda path, flags: 123)
    monkeypatch.setattr(os, "fstatvfs", lambda fd: SimpleNamespace(f_flag=0))
    monkeypatch.setattr(os, "fstat", lambda fd: SimpleNamespace(st_mode=mode, st_rdev=os.makedev(*identity)))
    closed = []
    monkeypatch.setattr(os, "close", closed.append)
    assert inspection._readonly_boundary() is allowed
    assert closed == [123]


@pytest.mark.skipif(sys.platform != "linux" or not Path("/usr/bin/bwrap").is_file(),
                    reason="native inspection requires Linux bubblewrap")
@pytest.mark.parametrize("writable_data_mount", [False, True])
def test_real_kernel_boundary_refuses_writable_data(tmp_path, writable_data_mount):
    from hermes_cli.inspection import _sandbox_command
    script = f"""
import errno, os, sys
from pathlib import Path
sys.path.insert(0, {str(ROOT)!r})
from hermes_cli.inspection import _readonly_boundary
assert _readonly_boundary() is {not writable_data_mount!r}
if not {writable_data_mount!r}:
    for path in ('/', '/proc', '/dev', {str(tmp_path)!r}):
        assert os.statvfs(path).f_flag & os.ST_RDONLY
    try:
        Path({str(tmp_path / 'forbidden-write')!r}).write_text('not permitted', encoding='utf-8')
    except OSError as exc:
        assert exc.errno == errno.EROFS
    else:
        raise AssertionError('kernel allowed a data write')
"""
    command = _sandbox_command([sys.executable, "-I", "-B", "-c", script])
    if writable_data_mount:
        index = command.index("--")
        command[index:index] = ["--bind", str(tmp_path), str(tmp_path)]
    before = snapshot(tmp_path)
    result = subprocess.run(command, check=False, cwd=tmp_path,
                            env={"HOME": str(tmp_path), "PATH": "/usr/bin:/bin"},
                            capture_output=True, text=True, encoding="utf-8", timeout=30)
    assert result.returncode == 0, result.stdout + result.stderr
    assert snapshot(tmp_path) == before


@pytest.fixture
def installation(tmp_path):
    if sys.platform != "linux" or not Path("/usr/bin/bwrap").is_file():
        pytest.skip("native inspection requires Linux bubblewrap")
    root = tmp_path / "runtime"
    root.mkdir()
    for name in ("hermes_cli", "pm"):
        shutil.copytree(ROOT / name, root / name,
                        ignore=shutil.ignore_patterns("__pycache__", "web_dist", "node_modules"))
    # Unchanged dependencies remain source-backed; the inspection and PM owners above are real copies.
    for path in ROOT.iterdir():
        if path.suffix == ".py" or path.name in {
            "agent", "gateway", "plugins", "providers", "tools", "hermes_platform", "persistence", "utils",
        }:
            (root / path.name).symlink_to(path, target_is_directory=path.is_dir())
    (root / "pyproject.toml").write_text('[project]\nname="inspection-fixture"\nversion="1.0"\n', encoding="utf-8")
    (root / "uv.lock").write_text("version = 1\n", encoding="utf-8")
    home = tmp_path / "user" / ".hermes"
    home.mkdir(parents=True)
    state = home / "installs" / hashlib.sha256(str(root.resolve()).encode()).hexdigest()[:16]
    environment = state / "environments" / "prepared" / "venv"
    venv.EnvBuilder(with_pip=False).create(environment)
    python = environment / ("Scripts/python.exe" if os.name == "nt" else "bin/python")
    site = Path(subprocess.check_output([str(python), "-I", "-B", "-c",
                                       "import sysconfig; print(sysconfig.get_path('purelib'))"],
                                      text=True, encoding="utf-8").strip())
    (site / "test-dependencies.pth").write_text(sysconfig.get_path("purelib") + "\n", encoding="utf-8")
    # Resident PM is a separate, already-prepared test interpreter: no worker bootstrap or mocked currency.
    manager = tmp_path / "manager"
    manager.mkdir()
    (manager / "pm-runtime.json").write_text(json.dumps({
        "python": sys.executable, "sitePackages": sysconfig.get_path("purelib"),
    }), encoding="utf-8")
    store = home / "tools"
    published = store / "python-fixture/bin/python3"
    published.parent.mkdir(parents=True)
    published.symlink_to(sys._base_executable)
    (store / "facts.json").write_text(
        '{"schema":1,"packages":{"python":{"entry":"python-fixture"}}}', encoding="utf-8")
    (root / "install-stamp.json").write_text(json.dumps({
        "distribution": "docker", "pmRuntime": str(manager), "runtimeDir": str(store),
    }), encoding="utf-8")
    launcher = root / ".hermes/bin/hermes"
    launcher.parent.mkdir(parents=True)
    from hermes_cli._launchers import stage_launcher
    assert stage_launcher("hermes", root, launcher.parent) == launcher
    for name in ("default", "a", "b"):
        profile = home if name == "default" else home / "profiles" / name
        profile.mkdir(parents=True, exist_ok=True)
        (profile / "config.yaml").write_text(
            f'custom_prompt: "{name} ${{INSPECTION_WORD}}"\nkanban:\n  max_in_progress: 17\n'
            'plugins:\n  isolation: in_process\n  enabled: []\n', encoding="utf-8")
        (profile / ".env").write_text(f"INSPECTION_WORD={name}-word\n", encoding="utf-8")
    managed = tmp_path / "managed"
    managed.mkdir()
    (managed / "config.yaml").write_text("kanban:\n  max_in_progress: 2\n", encoding="utf-8")
    env = {"HOME": str(home.parent), "USERPROFILE": str(home.parent), "HERMES_HOME": str(home),
           "HERMES_MANAGED_DIR": str(managed), "PATH": os.environ.get("PATH", ""),
           "TMPDIR": str(tmp_path), "PYTHONDONTWRITEBYTECODE": "1", "HERMES_DISABLE_LAZY_INSTALLS": "1"}
    env["XDG_CONFIG_HOME"] = str(home.parent / ".config")
    for key in ("SYSTEMROOT", "WINDIR"):
        if key in os.environ:
            env[key] = os.environ[key]
    prelude = f"import os, sys; sys.path.insert(0, {str(root)!r}); from pathlib import Path; root=Path({str(root)!r});\n"
    prepare = prelude + (
        "from pm.lock import Facts; from pm.packages import Venv; from pm.environments import runtime_facts_path; "
        f"Facts(runtime_facts_path(root)).record_state('venv', Venv(root).expected_stamp([]), [], environment=Path({str(environment)!r}))"
    )
    prepared = subprocess.run([str(python), "-I", "-B", "-c", prepare], check=False, cwd=root, env=env,
                              capture_output=True, text=True, encoding="utf-8")
    assert prepared.returncode == 0, prepared.stderr
    tripwires = """
def forbidden(*a, **kw): raise AssertionError('inspection called a mutator')
import hermes_cli.runtime_state as state, hermes_cli._early_recovery as recovery
import hermes_cli._launchers as launchers, pm
state.lease_generation = state.recover_publication = forbidden
recovery.recover_if_needed = forbidden
launchers.ensure_install_launchers = forbidden
pm.sync_venv = forbidden
"""
    def run(operation, profile="a", *, key=None, inject="", root_arg=None, launcher_arg=None, home_arg=None,
            flags=("-I", "-B"), interpreter=None):
        selected_home = home if profile == "default" else home / "profiles" / profile
        command = ["--root", str(root_arg or root), "--launcher", str(launcher_arg or launcher),
                   "--home", str(home_arg or selected_home), "--profile", profile, operation]
        if key is not None:
            command.extend(("--key", key))
        script = prelude + tripwires + inject + (
            "\nfrom hermes_cli.inspection import main\nstatus = main()\n"
            f"if status == 0 and {operation!r} in ('capabilities', 'profile-exists'):\n"
            "    assert 'hermes_cli.config' not in sys.modules\n"
            f"if status == 0 and {operation!r} in ('capabilities', 'profile-exists', 'config-get', 'gateway-definition'):\n"
            "    assert 'providers' not in sys.modules\n"
            f"if status == 0 and {operation!r} == 'gateway-definition':\n"
            "    assert 'hermes_cli.auth' not in sys.modules\n"
            "    assert 'tools.environments.local_env_policy' not in sys.modules\n"
            "raise SystemExit(status)\n")
        before = snapshot(tmp_path)
        from hermes_cli.inspection import _sandbox_command
        result = subprocess.run(_sandbox_command([str(interpreter or python), *flags, "-c", script, *command]),
                                check=False, cwd=root, env=env, capture_output=True, text=True, encoding="utf-8", timeout=60)
        assert snapshot(tmp_path) == before, result.stdout + result.stderr
        return result
    return root, home, state, environment, site, run


def test_native_config_profile_and_admission_are_read_only(installation):
    root, home, state, environment, _site, run = installation
    for name in ("a", "b", "a"):
        result = run("config-get", name, key="custom_prompt")
        assert result.returncode == 0, result.stderr
        assert json.loads(result.stdout)["result"]["value"] == f"{name} {name}-word"
        result = run("config-get", name, key="kanban.max_in_progress")
        assert result.returncode == 0, result.stderr
        assert json.loads(result.stdout)["result"]["value"] == "2"
    for operation in ("capabilities", "profile-exists"):
        result = run(operation)
        assert result.returncode == 0, result.stderr
        assert json.loads(result.stdout)["python_prefix"] == str(environment.resolve())
    for marker in (root / ".update-incomplete", root / ".lazy-refresh-incomplete", state / ".repair-incomplete",
                   state / "publication.json", state / "source-completion-pending"):
        marker.write_text("pending", encoding="utf-8")
        result = run("capabilities")
        assert result.returncode == 1 and "needs recovery" in result.stderr, result.stderr
        marker.unlink()
    for target in (state / "facts.json", environment / "pyvenv.cfg"):
        contents = target.read_bytes()
        target.unlink()
        result = run("capabilities")
        assert result.returncode == 1, result.stdout
        target.write_bytes(contents)
    lock = root / "uv.lock"
    original = lock.read_bytes()
    lock.write_bytes(original + b"# changed lock\n")
    result = run("capabilities")
    assert result.returncode == 1 and "stale" in result.stderr, result.stderr
    lock.write_bytes(original)
    for args in ({"root_arg": root.parent}, {"home_arg": home / "profiles/b"},
                 {"launcher_arg": root / "uv.lock"}):
        assert run("capabilities", **args).returncode == 1
    query_mutation = f"""
original_query = pm.venv_is_current
def mutating_query(**kwargs):
    current = original_query(**kwargs)
    try: Path({str(home / 'query-write')!r}).write_text('mutation', encoding='utf-8')
    except RuntimeError: pass
    return current
pm.venv_is_current = mutating_query
"""
    result = run("capabilities", inject=query_mutation)
    assert result.returncode == 1 and "attempted mutation" in result.stderr, result.stderr


@pytest.mark.parametrize("kind", ["subtree-symlink", "retargeted-bootstrap", "retargeted-interpreter"])
def test_native_launcher_requires_canonical_root_binding(installation, kind):
    from hermes_cli._launchers import _launcher_script, _mint_shell_launcher, resolve_store_python
    root, _home, _state, _environment, _site, run = installation
    launcher = root / ".hermes/bin/hermes"
    if kind == "subtree-symlink":
        fake = root / "unrelated-command"
        fake.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
        fake.chmod(0o700)
        launcher.unlink()
        launcher.symlink_to(fake)
    elif kind == "retargeted-interpreter":
        assert os.access("/bin/false", os.X_OK)
        assert _mint_shell_launcher("hermes", launcher.parent, Path("/bin/false"),
                                    _launcher_script("hermes", root, None)) == launcher
    else:
        script = _launcher_script("hermes", root, None).replace(
            "import hermes_bootstrap",
            f"sys.path.insert(0, {str(root.parent / 'foreign')!r})\nimport hermes_bootstrap")
        assert _mint_shell_launcher("hermes", launcher.parent,
                                    resolve_store_python(root, publication=True), script) == launcher
    result = run("capabilities")
    assert result.returncode == 1 and "launcher is not bound" in result.stderr, result.stderr
    assert result.stdout == ""


def test_disabled_memory_is_unavailable_without_plugin_host(installation):
    _root, home, _state, _environment, _site, run = installation
    config = home / "profiles/a/config.yaml"
    config.write_text(config.read_text(encoding="utf-8-sig").replace("in_process", "host")  # windows-footgun: ok — nested read accepts BOM; outer write uses UTF-8
                      + "memory:\n  provider: ''\n", encoding="utf-8")
    result = run("memory-status")
    assert result.returncode == 0, result.stderr
    assert json.loads(result.stdout)["result"] == {
        "provider": "", "installed": False, "available": False,
        "backend_health": None, "distributions": {}}


@pytest.mark.parametrize("stage", ["registration", "availability", "health"])
def test_provider_output_and_exceptions_never_disclose_secrets(installation, stage):
    _root, home, _state, _environment, _site, run = installation
    profile = home / "profiles/a"
    plugin = profile / "plugins/probe"
    plugin.mkdir(parents=True)
    (plugin / "plugin.yaml").write_text("name: probe\n", encoding="utf-8")
    (plugin / "__init__.py").write_text(f"""
import sys
from agent.memory_provider import MemoryProvider
def noisy():
    print('private-provider-secret')
    print('private-provider-secret', file=sys.stderr)
class Provider(MemoryProvider):
    name = 'probe'
    def initialize(self, *a, **kw): raise AssertionError('must not initialize')
    def get_tool_schemas(self): return []
    def is_available(self):
        noisy()
        if {stage!r} == 'availability': raise RuntimeError('private-provider-secret')
        return True
    def health_check(self):
        noisy()
        raise SystemExit('private-provider-secret')
def register(ctx):
    noisy()
    if {stage!r} == 'registration': raise RuntimeError('private-provider-secret')
    ctx.register_memory_provider(Provider())
""", encoding="utf-8")
    (profile / "config.yaml").write_text(
        "plugins:\n  isolation: in_process\nmemory:\n  provider: probe\n", encoding="utf-8")
    result = run("memory-status")
    assert "private-provider-secret" not in result.stdout + result.stderr
    if stage == "registration" and result.returncode == 0:
        assert json.loads(result.stdout)["result"]["installed"] is False
    else:
        assert result.returncode == 1 and "memory provider inspection failed" in result.stderr, result.stderr


@pytest.mark.parametrize("isolation", ["in_process", "host"])
def test_native_reads_do_not_initialize_the_real_inference_registry(installation, isolation):
    root, home, _state, _environment, _site, run = installation
    # Exercise real providers/ plus its shipped catalog, not an absent optional import.
    assert (root / "providers/__init__.py").is_file()
    assert (root / "plugins/model-providers/fireworks/__init__.py").is_file()
    for profile in ("default", "a"):
        selected_home = home if profile == "default" else home / "profiles" / profile
        config = selected_home / "config.yaml"
        config.write_text(config.read_text(encoding="utf-8-sig").replace("in_process", isolation), encoding="utf-8")  # windows-footgun: ok — nested read accepts BOM; outer write uses UTF-8
        plugin = selected_home / "plugins/model-providers/inspection-model"
        plugin.mkdir(parents=True)
        (plugin / "plugin.yaml").write_text("name: inspection-model\nkind: model-provider\n", encoding="utf-8")
        (plugin / "__init__.py").write_text(
            f"from pathlib import Path\nPath({str(selected_home / 'registry-initialized')!r}).mkdir()\n",
            encoding="utf-8")
        for operation in ("capabilities", "profile-exists", "config-get"):
            result = run(operation, profile,
                         key="kanban.max_in_progress" if operation == "config-get" else None)
            assert result.returncode == 0, result.stderr
            if operation == "config-get":
                assert json.loads(result.stdout)["result"]["value"] == "2"


def test_native_refusals_and_kernel_boundary(installation):
    root, home, _state, _environment, _site, run = installation
    for flags in (("-I",), ("-B",)):
        result = run("capabilities", flags=flags)
        assert result.returncode == 1 and "-I -B" in result.stderr
    result = run("capabilities", interpreter=sys.executable)
    assert result.returncode == 1 and "committed native environment" in result.stderr
    foreign = root.parent / "foreign-hermes"
    foreign.write_text(f'#!/bin/sh\nexec python -c "import sys; sys.path.insert(0, {str(root.parent)!r})"\n', encoding="utf-8")
    foreign.chmod(0o700)
    assert run("capabilities", launcher_arg=foreign).returncode == 1
    git = root / ".git"
    git.mkdir()
    from hermes_cli._early_recovery import INTERRUPTED_PULL_MARKER
    for name in ("MERGE_HEAD", "CHERRY_PICK_HEAD", "REVERT_HEAD", "rebase-merge", "rebase-apply", INTERRUPTED_PULL_MARKER):
        marker = git / name
        marker.write_text("pending", encoding="utf-8")
        result = run("capabilities")
        assert result.returncode == 1 and "needs recovery" in result.stderr
        marker.unlink()
    target = home / "config.yaml"
    kernel_probe = f"""
import ctypes, errno, subprocess
libc = ctypes.CDLL(None, use_errno=True)
assert libc.open({os.fsencode(target)!r}, os.O_WRONLY | os.O_TRUNC) == -1
assert ctypes.get_errno() == errno.EROFS
code = "import ctypes,os,errno; c=ctypes.CDLL(None,use_errno=True); assert c.open({os.fsencode(target)!r}, os.O_WRONLY|os.O_TRUNC)==-1; assert ctypes.get_errno()==errno.EROFS"
subprocess.run([sys.executable, '-I', '-B', '-c', code], check=True)
"""
    assert run("capabilities", inject=kernel_probe).returncode == 0


@pytest.mark.parametrize("attempt", [
    "import sqlite3; sqlite3.connect(str(root / 'query.db'))",
    "import os; os.spawnv(os.P_WAIT, '/bin/true', ['/bin/true'])",
    "import subprocess; subprocess.run(['/bin/true'], check=True)",
])
def test_native_swallowed_mutations_still_refuse(installation, attempt):
    _root, _home, _state, _environment, _site, run = installation
    injection = f"""
original_query = pm.venv_is_current
def bad_query(**kwargs):
    try: exec({attempt!r})
    except RuntimeError: pass
    return original_query(**kwargs)
pm.venv_is_current = bad_query
"""
    result = run("capabilities", inject=injection)
    assert result.returncode == 1 and "attempted mutation" in result.stderr, result.stderr


@pytest.mark.parametrize("changed", ["reselected", "disappeared"])
def test_inspection_refuses_selection_changes_after_the_domain_read(installation, changed):
    _root, _home, _state, _environment, _site, run = installation
    replacement = "None" if changed == "disappeared" else 'Path("/foreign/environment")'
    injection = f"""
import hermes_cli.inspection as inspection
import pm.environments
original = inspection._config_get
def changing(key):
    value = original(key)
    original_selection = pm.environments.committed_venv
    selections = 0
    def select(root):
        nonlocal selections
        selections += 1
        return original_selection(root) if selections == 1 else {replacement}
    pm.environments.committed_venv = select
    return value
inspection._config_get = changing
"""
    result = run("config-get", key="kanban.max_in_progress", inject=injection)
    assert result.returncode == 1 and "dependency selection changed during inspection admission" in result.stderr, result.stderr
    assert result.stdout == ""


def test_native_profile_binding_overrides_inherited_pin_and_refuses_dotenv_rebinding(installation):
    _, home, _, _, _, run = installation
    profile = home / "profiles/a"
    (profile / "config.yaml").write_text('custom_prompt: "${HERMES_PROFILE_NAME}"\n', encoding="utf-8")
    result = run("config-get", key="custom_prompt", inject="os.environ['HERMES_PROFILE_NAME'] = 'b'\n")
    assert result.returncode == 0, result.stderr
    assert json.loads(result.stdout)["result"]["value"] == "a"
    (profile / ".env").write_text("HERMES_PROFILE=b\n", encoding="utf-8")
    result = run("config-get", key="custom_prompt")
    assert result.returncode == 1 and not result.stdout
    assert "profile binding" in result.stderr


def test_native_config_inspection_neither_repairs_dotenv_nor_falls_back_on_bad_yaml(installation):
    _, home, _, _, _, run = installation
    profile = home / "profiles/a"
    (profile / ".env").write_bytes("INSPECTION_WORD=passive".encode("utf-16"))
    result = run("config-get", key="custom_prompt")
    assert result.returncode == 0, result.stderr
    assert json.loads(result.stdout)["result"]["value"] == "a passive"
    (profile / "config.yaml").write_text("api_key: [synthetic-private-value", encoding="utf-8")
    result = run("config-get", key="kanban.max_in_progress")
    assert result.returncode == 1 and not result.stdout
    assert "synthetic-private-value" not in result.stderr


@pytest.mark.parametrize("redaction_opt_out", [False, True])
def test_native_config_redacts_credentials(installation, redaction_opt_out):
    _root, home, _state, _environment, _site, run = installation
    config = home / "profiles/a/config.yaml"
    config.write_text(config.read_text(encoding="utf-8-sig")  # windows-footgun: ok — nested read accepts BOM; outer write uses UTF-8
                      + "mcp_servers:\n  private:\n    headers:\n      Authorization: Bearer do-not-disclose-this-secret\n      api_key: 912837465019\n",
                      encoding="utf-8")
    if redaction_opt_out:
        (home / "profiles/a/.env").write_text("HERMES_REDACT_SECRETS=false\n", encoding="utf-8")
    for key in ("mcp_servers.private.headers.Authorization", "mcp_servers.private.headers.api_key", "mcp_servers"):
        result = run("config-get", key=key)
        assert result.returncode == 0, result.stderr
        assert "do-not-disclose-this-secret" not in result.stdout + result.stderr
        assert "912837465019" not in result.stdout + result.stderr


@pytest.mark.skipif(os.name == "nt", reason="user systemd inspection")
@pytest.mark.parametrize("unit_state, watchdog", [
    ("missing", 0), ("default", 0), ("legacy", 31), ("yaml", 62),
    ("managed", 93), ("stale-path", 93), ("malformed-legacy", 93),
])
def test_native_gateway_definition_uses_only_metadata(installation, tmp_path, unit_state, watchdog):
    root, home, _state, environment, _site, run = installation
    subprocess.run(["git", "init", "-q", str(root)], check=True, capture_output=True,
                   text=True, encoding="utf-8",
                   env={"HOME": str(home.parent), "PATH": os.defpath,
                        "GIT_CONFIG_GLOBAL": os.devnull, "GIT_CONFIG_NOSYSTEM": "1"})
    binaries = tmp_path / "bin"
    binaries.mkdir()
    profile = home / "profiles/a"
    config_home = home.parent / ".config"
    legacy = profile / "gateway.json"
    if unit_state not in ("missing", "default"):
        legacy.write_text('{"systemd_watchdog_seconds":31,"gateway":{"systemd_watchdog_seconds":99}}',
                          encoding="utf-8")
    if unit_state not in ("missing", "default", "legacy"):
        config = profile / "config.yaml"
        config.write_text(config.read_text(encoding="utf-8-sig")  # windows-footgun: ok — nested read accepts BOM; outer write uses UTF-8
                          + "systemd_watchdog_seconds: 987\ngateway:\n  systemd_watchdog_seconds: 62\n",
                          encoding="utf-8")
    if watchdog == 93:
        (tmp_path / "managed/config.yaml").write_text("gateway:\n  systemd_watchdog_seconds: 93\n",
                                                    encoding="utf-8")
    if unit_state != "missing":
        prepare = f"""
import sys
sys.path.insert(0, {str(root)!r})
from hermes_cli.config_inspection import inspection_config_scope
with inspection_config_scope():
    from hermes_cli import gateway
    print(gateway.generate_systemd_unit(), end='')
"""
        generated = subprocess.run(
            [str(environment / "bin/python"), "-I", "-B", "-c", prepare], cwd=root,
            env={"HOME": str(home.parent), "HERMES_HOME": str(profile),
                 "HERMES_MANAGED_DIR": str(tmp_path / "managed"), "XDG_CONFIG_HOME": str(config_home),
                 "PATH": str(binaries), "PYTHONDONTWRITEBYTECODE": "1", "HERMES_DISABLE_LAZY_INSTALLS": "1"},
            capture_output=True, text=True, encoding="utf-8", check=True,
        )
        definition = generated.stdout
        if watchdog:
            assert "Type=notify\n" in definition and f"WatchdogSec={watchdog}s\n" in definition
        else:
            assert "Type=simple\n" in definition and "WatchdogSec=" not in definition
        launcher = str(root / ".hermes/bin/hermes")
        assert launcher in definition
        if unit_state == "stale-path":
            definition = definition.replace(launcher, str(root / "unrelated/hermes"))
        unit = config_home / "systemd/user/hermes-gateway-a.service"
        unit.parent.mkdir(parents=True)
        unit.write_text(definition, encoding="utf-8")
        if unit_state == "malformed-legacy":
            legacy.write_text("{", encoding="utf-8")
    injection = f"""
import subprocess
os.environ['PATH'] = {str(binaries)!r}
original_run = subprocess.run
def metadata_only(command, **kwargs):
    if Path(command[0]).name in ('git', 'systemctl'):
        raise AssertionError('gateway definition attempted a host or provider probe')
    return original_run(command, **kwargs)
subprocess.run = metadata_only
"""
    result = run("gateway-definition", inject=injection)
    if unit_state == "malformed-legacy":
        assert result.returncode == 1 and result.stdout == "", result.stderr
        return
    assert result.returncode == 0, result.stderr
    assert json.loads(result.stdout)["result"] == {
        "service": "hermes-gateway-a.service", "current": unit_state != "missing" and unit_state != "stale-path"}


def test_native_memory_health_does_not_initialize_or_hide_writes(installation):
    _root, home, _state, _environment, site, run = installation
    received = []
    class Health(BaseHTTPRequestHandler):
        def do_GET(self):
            received.append(self.headers.get("Authorization"))
            self.send_response(200 if self.headers.get("Authorization") == "Bearer local-test-token" else 401)
            self.end_headers()
        def log_message(self, *args):
            pass
    with ThreadingHTTPServer(("127.0.0.1", 0), Health) as server:
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            provider = site / "inspection_health.py"
            provider.write_text('''from agent.memory_provider import MemoryProvider
from hermes_cli.config import load_config
from urllib.request import Request, urlopen
class Provider(MemoryProvider):
    name = 'probe'
    def initialize(self, *a, **kw): raise AssertionError('must not initialize a provider')
    def get_tool_schemas(self): return []
    def is_available(self): return bool(load_config()['memory']['probe']['token'])
    def health_check(self):
        config = load_config()['memory']['probe']
        healthy = False
        try:
            with urlopen(Request(config['url'], headers={'Authorization': 'Bearer ' + config['token']}), timeout=3) as response:
                healthy = response.status == 200
        except Exception:
            pass
        return {'reachable': healthy, 'authenticated': healthy, 'healthy': healthy,
                'search_degraded': False if healthy else None, 'extraction_degraded': False if healthy else None}
''', encoding="utf-8")
            metadata = site / "inspection_health-1.0.dist-info"
            metadata.mkdir()
            (metadata / "METADATA").write_text("Metadata-Version: 2.1\nName: inspection-health\nVersion: 1.0\n", encoding="utf-8")
            (metadata / "top_level.txt").write_text("inspection_health\n", encoding="utf-8")
            profile = home / "profiles/a"
            plugin = profile / "plugins/probe"
            plugin.mkdir(parents=True)
            (plugin / "plugin.yaml").write_text("name: probe\n", encoding="utf-8")
            (plugin / "__init__.py").write_text("from inspection_health import Provider\ndef register(ctx): ctx.register_memory_provider(Provider())\n", encoding="utf-8")
            config = profile / "config.yaml"
            config.write_text(f"plugins:\n  isolation: in_process\nmemory:\n  provider: probe\n  probe:\n    url: http://127.0.0.1:{server.server_port}/health\n    token: '${{INSPECTION_TOKEN}}'\n", encoding="utf-8")
            (profile / ".env").write_text("INSPECTION_TOKEN=local-test-token\n", encoding="utf-8")
            result = run("memory-status")
            assert result.returncode == 0, result.stderr
            assert json.loads(result.stdout)["result"] == {"provider": "probe", "installed": True,
                "available": True, "backend_health": {"reachable": True, "authenticated": True,
                    "healthy": True, "search_degraded": False, "extraction_degraded": False},
                "distributions": {"inspection-health": "1.0"}}
            assert received == ["Bearer local-test-token"]
            (profile / ".env").write_text("INSPECTION_TOKEN=invalid\n", encoding="utf-8")
            result = run("memory-status")
            assert result.returncode == 0, result.stderr
            assert json.loads(result.stdout)["result"]["available"] is True
            assert json.loads(result.stdout)["result"]["backend_health"]["healthy"] is False
            assert "local-test-token" not in result.stdout + result.stderr
            config.write_text(config.read_text(encoding="utf-8-sig").replace(str(server.server_port), "1"), encoding="utf-8")  # windows-footgun: ok — nested read accepts BOM; outer write uses UTF-8
            result = run("memory-status")
            assert result.returncode == 0, result.stderr
            assert json.loads(result.stdout)["result"]["backend_health"]["healthy"] is False
            config.write_text(config.read_text(encoding="utf-8-sig").replace("in_process", "host"), encoding="utf-8")  # windows-footgun: ok — nested read accepts BOM; outer write uses UTF-8
            result = run("memory-status")
            assert result.returncode == 1 and "plugin host" in result.stderr, result.stderr
            config.write_text(config.read_text(encoding="utf-8-sig").replace("host", "in_process"), encoding="utf-8")  # windows-footgun: ok — nested read accepts BOM; outer write uses UTF-8
            injection = f"""
import hermes_cli.inspection as inspection
def swallowed(config):
    try: Path({str(profile / 'unexpected')!r}).write_text('mutation', encoding='utf-8')
    except RuntimeError: pass
    return {{'provider': 'probe', 'installed': True, 'available': True, 'distributions': {{}}}}
inspection._memory_status = swallowed
"""
            result = run("memory-status", inject=injection)
            assert result.returncode == 1 and "attempted mutation" in result.stderr, result.stderr
        finally:
            server.shutdown()
            thread.join(timeout=5)
