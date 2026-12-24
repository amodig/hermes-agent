"""Passive native reads for deployment admission, never CLI/bootstrap dispatch.

Run with the installation's committed Python, -I -B, and the exact source root
on sys.path. This process is disposable: its mutation guard cannot be removed.
Trusted provider health checks may use the network, but may not initialize state.
"""
from __future__ import annotations

import argparse
from contextlib import redirect_stdout, redirect_stderr
from io import StringIO
import json
import os
from pathlib import Path
import re
import shlex
import stat
import subprocess
import sys

from hermes_cli._startup_fast import project_root_str
from hermes_cli.config_inspection import inspection_config_scope

PROTOCOL = 1
OPERATIONS = ("capabilities", "config-get", "profile-exists", "memory-status", "gateway-definition")
_STANDARD_DEVICES = {
    "/dev/null": (1, 3), "/dev/zero": (1, 5), "/dev/full": (1, 7),
    "/dev/random": (1, 8), "/dev/urandom": (1, 9), "/dev/tty": (5, 0),
}


def _readonly_boundary() -> bool:
    if sys.platform != "linux":
        return False
    status = dict(line.split(":", 1) for line in Path("/proc/self/status").read_text(encoding="utf-8-sig").splitlines() if ":" in line)
    if status.get("NoNewPrivs", "").strip() != "1" or any(
            int(status.get(name, "1").strip(), 16) for name in ("CapEff", "CapPrm", "CapInh", "CapAmb")):
        return False
    mounts = [line.split() for line in Path("/proc/self/mountinfo").read_text(encoding="utf-8-sig").splitlines()]
    if not mounts or not any(fields[4] == "/" for fields in mounts):
        return False
    for fields in mounts:
        if "ro" in fields[5].split(","):
            continue
        # mountinfo retains covered mounts; inspect the object reachable in this namespace.
        path = re.sub(r"\\([0-7]{3})", lambda match: chr(int(match[1], 8)), fields[4])
        fd = os.open(path, os.O_PATH | os.O_CLOEXEC)
        try:
            if not os.fstatvfs(fd).f_flag & os.ST_RDONLY:
                # bwrap's six standard character devices are not filesystem storage.
                expected = _STANDARD_DEVICES.get(path)
                if expected is None:
                    return False
                device = os.fstat(fd)
                if not stat.S_ISCHR(device.st_mode) or (os.major(device.st_rdev), os.minor(device.st_rdev)) != expected:
                    return False
        finally:
            os.close(fd)
    return True


def _sandbox_command(command: list[str]) -> list[str]:
    if sys.platform != "linux" or not os.access("/usr/bin/bwrap", os.X_OK):
        raise RuntimeError("native inspection requires Linux /usr/bin/bwrap read-only isolation")
    return ["/usr/bin/bwrap", "--die-with-parent", "--unshare-user", "--unshare-pid",
            "--unshare-ipc", "--disable-userns", "--cap-drop", "ALL", "--ro-bind", "/", "/",
            "--proc", "/proc", "--remount-ro", "/proc", "--dev", "/dev",
            "--remount-ro", "/dev/pts", "--remount-ro", "/dev", "--", *command]


class _MutationGuard:
    def __init__(self, root: Path):
        self.phase = "admission"
        self.attempts: list[str] = []
        self.root = root
        self.commands: set[tuple[str, ...]] = set()

    def audit(self, event, args):
        denied = event in {
            "os.mkdir", "os.remove", "os.rmdir", "os.rename", "os.link", "os.symlink",
            "os.chmod", "os.chown", "os.truncate", "os.utime", "os.setxattr", "os.removexattr",
            "os.system", "os.exec", "os.posix_spawn", "os.spawn", "os.fork", "os.forkpty",
            "shutil.copyfile", "shutil.copymode", "shutil.copystat", "shutil.rmtree",
        }
        # health: allow HX011 -- CPython audit events have distinct positional argument layouts
        if event == "open":
            path, _mode, flags = args
            denied = not isinstance(path, int) and bool(flags & (os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND))
        elif event == "sqlite3.connect":
            denied = args[0] != ":memory:"
        elif event == "os.kill":
            denied = args[1] != 0
        elif event == "subprocess.Popen":
            argv = args[1]
            command = tuple(argv) if isinstance(argv, (tuple, list)) else ()
            denied = command not in self.commands
            if denied and self.phase == "currency" and len(command) == 5:
                from pm.environments import install_state_dir
                denied = not (
                    command[1:] == ("-I", "-B", "-c",
                                    "import packaging, tomli_w, truststore; from ruamel.yaml import YAML")
                    and Path(command[0]).is_absolute()
                    and Path(command[0]).parent.parent.resolve().is_relative_to(
                        (install_state_dir(self.root) / "pm-runtime").resolve()))
            denied = denied or not command or os.fsdecode(args[0]) != command[0]
        elif event == "import":
            denied = args[0] in {"hermes_bootstrap", "hermes_cli.main"}
        if denied:
            self.attempts.append(event)
            raise RuntimeError(f"read-only inspection refused mutation: {event}")

    def require_clean(self):
        if self.attempts:
            raise RuntimeError(f"read-only inspection attempted mutation: {', '.join(self.attempts)}")


def _pending(root: Path) -> None:
    from pm.environments import install_state_dir
    from hermes_cli._early_recovery import interrupted_pull_marker, git_operation_in_progress
    from hermes_cli.venv_sync import completion_pending_path

    state = install_state_dir(root)
    markers = (
        root / ".update-incomplete", root / ".lazy-refresh-incomplete",
        state / ".repair-incomplete", state / "publication.json",
        completion_pending_path(root), interrupted_pull_marker(root),
    )
    if any(path.exists() or path.is_symlink() for path in markers) or git_operation_in_progress(root):
        raise RuntimeError("native installation needs recovery; inspection will not repair it")


def _admit(root: Path, launcher: Path, guard: _MutationGuard) -> Path:
    if not sys.flags.isolated or not sys.dont_write_bytecode:
        raise RuntimeError("native inspection requires committed Python -I -B")
    if Path(__file__).resolve() != root / "hermes_cli" / "inspection.py":
        raise RuntimeError("inspection module belongs to a different runtime root")
    from pm.environments import committed_venv, owning_home_root
    from hermes_cli._launchers import _launcher_python, _launcher_script, resolve_store_python

    python = _launcher_python(launcher)
    if (not launcher.is_absolute() or not launcher.is_file() or not os.access(launcher, os.X_OK)
            or python is None or not python.is_absolute() or not python.is_file() or not os.access(python, os.X_OK)):
        raise RuntimeError("inspection launcher is not bound to this runtime root")
    published = resolve_store_python(root, publication=True)
    if published is None or python.parent.resolve() / python.name != published.parent.resolve() / published.name:
        raise RuntimeError("inspection launcher is not bound to the recorded publication interpreter")
    command = [str(python), "-I", "-c", _launcher_script("hermes", root, None)]
    if launcher.read_bytes() != f'#!/bin/sh\nexec {shlex.join(command)} "$@"\n'.encode():
        raise RuntimeError("inspection launcher is not bound to this runtime root")
    home = os.environ.get("HERMES_HOME")
    owner = owning_home_root(root)
    if owner is not None:
        os.environ["HERMES_HOME"] = str(owner)
    try:
        _pending(root)
        environment = committed_venv(root)
        if environment is None or environment.resolve() != Path(sys.prefix).resolve():
            raise RuntimeError("inspection interpreter is not the committed native environment")
        from pm import venv_is_current
        guard.phase = "currency"
        from pm.runtime import runtime_command
        guard.commands.add(tuple(runtime_command(root / "pm/worker.py", bootstrap=False, read_only=True)))
        if not venv_is_current(project_root=root):
            raise RuntimeError("native dependency context is missing or stale; prepare it explicitly")
        guard.require_clean()
        _pending(root)
        if committed_venv(root) != environment:
            raise RuntimeError("native dependency selection changed during inspection admission")
        return environment
    finally:
        guard.phase = "admission"
        if home is None:
            os.environ.pop("HERMES_HOME", None)
        else:
            os.environ["HERMES_HOME"] = home


def _config_get(key: str) -> dict:
    from hermes_cli.config import get_config_value
    output = StringIO()
    with redirect_stdout(output):
        get_config_value(key)
    return {"value": output.getvalue().removesuffix("\n")}


def _memory_status(config: dict) -> dict:
    from hermes_cli.plugin_isolation import isolation_mode, ISOLATION_IN_PROCESS
    name = (config.get("memory") or {}).get("provider")
    if not isinstance(name, str) or (name and not re.fullmatch(r"[A-Za-z0-9_-]+", name)):
        raise RuntimeError("memory provider identity is missing or invalid")
    if not name:
        return {"provider": "", "installed": False, "available": False,
                "backend_health": None, "distributions": {}}
    if isolation_mode(config) != ISOLATION_IN_PROCESS:
        raise RuntimeError("read-only memory inspection does not initialize a plugin host")
    try:
        with redirect_stdout(StringIO()), redirect_stderr(StringIO()):
            from plugins.memory import load_memory_provider
            from importlib import metadata
            provider = load_memory_provider(name, register_skills=False)
            distributions = {}
            if provider is not None:
                if provider.name != name:
                    raise RuntimeError("registered memory provider identity differs from configuration")
                package = type(provider).__module__.split(".", 1)[0]
                distributions = {name: metadata.version(name)
                                 for name in metadata.packages_distributions().get(package, ())}
            available = provider.is_available() if provider is not None else False
            if type(available) is not bool:
                raise RuntimeError("memory provider returned invalid availability")
            backend = None
            if available:
                health = getattr(provider, "health_check", None)
                if not callable(health):
                    raise RuntimeError("memory provider does not support authenticated read-only health")
                backend = health()
                fields = {"reachable", "authenticated", "healthy", "search_degraded", "extraction_degraded"}
                if (not isinstance(backend, dict) or set(backend) != fields
                        or any(type(backend[key]) is not bool for key in ("reachable", "authenticated", "healthy"))
                        or any(backend[key] is not None and type(backend[key]) is not bool
                               for key in ("search_degraded", "extraction_degraded"))
                        or (backend["healthy"] and (not backend["reachable"] or not backend["authenticated"]
                            or backend["search_degraded"] is not False or backend["extraction_degraded"] is not False))):
                    raise RuntimeError("memory provider returned invalid backend health")
            return {"provider": name, "installed": provider is not None, "available": available,
                    "backend_health": backend, "distributions": distributions}
    except BaseException:  # health: allow BLE001 -- provider failures, including exits, may carry secrets
        raise RuntimeError("memory provider inspection failed") from None


def _gateway_definition() -> dict:
    from hermes_cli import gateway
    current = gateway.systemd_unit_is_current(system=False)
    service = gateway.get_service_name() + ".service"
    return {"service": service, "current": current}


@inspection_config_scope()
def inspect(root: Path, launcher: Path, home: Path, profile: str, operation: str, key: str | None = None) -> dict:
    if operation not in OPERATIONS or (operation == "config-get") != (key is not None):
        raise ValueError("unsupported inspection operation or arguments")
    if not _readonly_boundary():
        raise RuntimeError("native inspection requires a kernel read-only filesystem boundary")
    root, home = root.resolve(), home.resolve()
    guard = _MutationGuard(root)
    sys.addaudithook(guard.audit)
    environment = _admit(root, launcher, guard)
    os.environ["HERMES_HOME"] = str(home)
    # current_profile_name() checks the dispatcher pin before HERMES_PROFILE.
    os.environ["HERMES_PROFILE_NAME"] = os.environ["HERMES_PROFILE"] = profile
    os.environ["HERMES_DISABLE_LAZY_INSTALLS"] = "1"
    from hermes_cli.profiles import get_profile_dir, profile_exists
    from hermes_constants import get_hermes_home
    if get_profile_dir(profile).resolve() != home or not home.is_dir() or not profile_exists(profile):
        raise RuntimeError("inspection profile does not identify the requested existing home")
    guard.phase = operation
    if operation == "capabilities":
        result = {"operations": list(OPERATIONS)}
    elif operation == "profile-exists":
        result = {"exists": True}
    else:
        from hermes_cli.config import load_config_readonly, FailedConfigRead
        from hermes_cli.env_loader import load_hermes_dotenv
        load_hermes_dotenv(hermes_home=home)
        if os.environ.get("HERMES_PROFILE_NAME") != profile or os.environ.get("HERMES_PROFILE") != profile:
            raise RuntimeError("inspection environment changed the profile binding")
        config = load_config_readonly()
        if isinstance(config, FailedConfigRead):
            raise RuntimeError("inspection config could not be read")
        if key is not None:
            result = _config_get(key)
        elif operation == "memory-status":
            result = _memory_status(config)
        else:
            result = _gateway_definition()
    guard.require_clean()
    if get_hermes_home().resolve() != home:
        raise RuntimeError("inspection reader changed the profile binding")
    # Neither successful reads nor exceptions can turn an interrupted publication into admission.
    _admit(root, launcher, guard)
    return {"protocol": PROTOCOL, "root": str(root), "launcher": str(launcher),
            "python_prefix": str(environment.resolve()), "home": str(home), "profile": profile,
            "operation": operation, "result": result}


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--launcher", type=Path, required=True)
    parser.add_argument("--home", type=Path, required=True)
    parser.add_argument("--profile", required=True)
    parser.add_argument("operation", choices=OPERATIONS)
    parser.add_argument("--key")
    args = parser.parse_args(argv)
    try:
        if not sys.flags.isolated or not sys.dont_write_bytecode:
            raise RuntimeError("native inspection requires committed Python -I -B")
        if not _readonly_boundary():
            if sys.platform == "linux" and os.statvfs("/").f_flag & os.ST_RDONLY:
                raise RuntimeError("native inspection found an incomplete read-only boundary")
            command = [sys.executable, "-I", "-B", "-c",
                       "import sys; sys.path.insert(0, sys.argv.pop(1)); "
                       "from hermes_cli.inspection import main; raise SystemExit(main())",
                       project_root_str(), *(argv if argv is not None else sys.argv[1:])]
            child = subprocess.run(_sandbox_command(command), close_fds=True, capture_output=True,
                                   text=True, encoding="utf-8", check=False, timeout=60)
            sys.stdout.write(child.stdout)
            sys.stderr.write(child.stderr)
            return child.returncode
        with redirect_stdout(sys.stderr):
            result = inspect(args.root, args.launcher, args.home, args.profile, args.operation, args.key)
        print(json.dumps(result))
    except Exception as exc:  # health: allow BLE001 -- refuse without emitting a traceback from the inspected profile
        print(f"native inspection refused: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
