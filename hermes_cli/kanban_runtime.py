"""Frozen Hermes runtime identity and Kanban worker bootstrap fence.

The identity separates code provenance from process liveness.  Code fields must
match exactly across a parent and child; PID and process start time fence the
actual worker claim against PID reuse.
"""

from __future__ import annotations

import ast
import contextlib
from functools import partial
import json
import logging
import os
from pathlib import Path
import queue
import re
import sys
import threading
import time
from dataclasses import dataclass, replace
from typing import Any, Mapping, Optional, TypeGuard
import uuid

logger = logging.getLogger("hermes_cli.kanban_runtime")

RUNTIME_IDENTITY_PROTOCOL = 1
_BOOTSTRAP_TIMEOUT_SECONDS = 10.0
_IDENTITY_ROOTS = (
    "hermes_cli",
    "tools",
    "agent",
    "gateway",
    "plugins",
    "providers",
    "cron",
    "acp_adapter",
    "tui_gateway",
    "hermes_agent",
    "hermes_platform",
    "hermes_secret_port",
    "pm",
    "persistence",
    "session_rules",
    "utils",
    "browser",
    "speech",
    "approval",
    "bots",
    "terminal_backends",
)
_RUNTIME_RESOURCE_ROOTS = (
    ("skills", "HERMES_BUNDLED_SKILLS"),
    ("optional-skills", "HERMES_OPTIONAL_SKILLS"),
    ("locales", "HERMES_BUNDLED_LOCALES"),
    ("optional-mcps", "HERMES_OPTIONAL_MCPS"),
    ("plugins", "HERMES_BUNDLED_PLUGINS"),
)

_BOOTSTRAP_INPUT_ENV = (
    "HERMES_KANBAN_BOOTSTRAP_PATH",
    "HERMES_KANBAN_PREPARATION_ID",
    "HERMES_KANBAN_EXPECTED_RUNTIME",
    "HERMES_KANBAN_BOOTSTRAP_WAIT",
)


class RuntimeIdentityError(RuntimeError):
    """Raised when a worker's runtime cannot be trusted."""


@dataclass(frozen=True)
class RuntimeIdentity:
    protocol: int
    code_sha: str
    version: str
    module_root: str
    fingerprint: str
    pid: int
    start_time: int
    generation: str = ""
    dependency_fingerprint: str = ""

    def as_dict(self) -> dict[str, Any]:
        return {
            "protocol": self.protocol,
            "code_sha": self.code_sha,
            "version": self.version,
            "module_root": self.module_root,
            "fingerprint": self.fingerprint,
            "pid": self.pid,
            "start_time": self.start_time,
            "generation": self.generation,
            "dependency_fingerprint": self.dependency_fingerprint,
        }

    @classmethod
    def from_value(cls, value: Mapping[str, Any]) -> RuntimeIdentity:
        try:
            identity = cls(
                protocol=int(value["protocol"]),
                code_sha=str(value["code_sha"]),
                version=str(value["version"]),
                module_root=str(value["module_root"]),
                fingerprint=str(value["fingerprint"]),
                pid=int(value["pid"]),
                start_time=int(value["start_time"]),
                generation=str(value.get("generation", "")),
                dependency_fingerprint=str(value.get("dependency_fingerprint", "")),
            )
        except (KeyError, TypeError, ValueError) as exc:
            raise RuntimeIdentityError("malformed runtime identity") from exc
        if identity.protocol != RUNTIME_IDENTITY_PROTOCOL:
            raise RuntimeIdentityError(f"unsupported runtime identity protocol {identity.protocol}")
        if identity.pid <= 0 or identity.start_time <= 0:
            raise RuntimeIdentityError("runtime identity must include a live pid and start time")
        if bool(identity.generation) != bool(identity.dependency_fingerprint):
            raise RuntimeIdentityError("generation identity must attest its dependencies")
        return identity


def _module_root(module_root: Optional[os.PathLike[str] | str] = None) -> Path:
    if not module_root:
        from hermes_cli._startup_fast import project_root_str
        module_root = project_root_str()
    return Path(module_root).resolve()


def current_host_epoch() -> str:
    """This host instantiation's identity (``"<boot_id>:<pid1_start>"``); "" when unreadable.

    Recorded on new Kanban runs as additive provenance so a later dispatcher tick
    can tell "my worker died" from "the host that owned this claim is gone" (#43).
    Lives here, beside ``runtime_identity``, because it is provenance captured with
    the identity rather than board behaviour; the gate that OWNS the epoch format
    is ``gateway.drain_control``. Late import keeps this module importable without
    the gateway package.
    """
    try:
        from gateway.drain_control import current_instantiation_epoch

        return str(current_instantiation_epoch() or "")
    except Exception:  # health: allow BLE001 -- unknown boot epoch must not prove host continuity
        return ""


def process_start_time(pid: Optional[int] = None) -> int:
    """Return a PID-reuse-resistant process start marker on every platform."""
    pid = int(pid or os.getpid())
    if sys.platform.startswith("linux"):
        try:
            fields = Path(f"/proc/{pid}/stat").read_text(encoding="ascii").split()
            # Linux procfs field 22 is process start time in clock ticks.
            return int(fields[21])
        except (OSError, IndexError, ValueError):
            pass
    try:
        import psutil

        created = psutil.Process(pid).create_time()
    except Exception as exc:
        if pid == os.getpid():
            return _PROCESS_START_TIME
        raise RuntimeIdentityError(
            f"process start time is unavailable for pid {pid}"
        ) from exc
    # Microseconds are stable across the parent/child psutil calls while
    # avoiding float-noise from the platform API.
    return round(float(created) * 1_000_000)


_PROCESS_START_TIME = int(time.time_ns())


def _root_git(root: Path, *args: str) -> str | None:
    """Local object/ref reads only. Never discover a parent or lazily fetch an object."""
    from hermes_cli.version_info import _run_git

    marker = root / ".git"
    if marker.is_symlink() or not marker.exists():
        return None
    env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
    env.update(GIT_CEILING_DIRECTORIES=str(root.parent), GIT_ALLOW_PROTOCOL="",
               GIT_NO_LAZY_FETCH="1", GIT_NO_REPLACE_OBJECTS="1", GIT_OPTIONAL_LOCKS="0",
               GIT_CONFIG_NOSYSTEM="1", GIT_CONFIG_GLOBAL=os.devnull)
    return _run_git(root, *args, env=env)


def _git_directory(marker: Path) -> Path:
    if marker.is_symlink():
        raise ValueError("linked .git marker")
    if marker.is_dir():
        return marker
    pointer = marker.read_text(encoding="utf-8-sig").strip()
    prefix, _, path = pointer.partition(":")
    if prefix != "gitdir" or not path.strip():
        raise ValueError("invalid gitdir marker")
    return (marker.parent / path.strip()).resolve()


def _owns_git_head(root: Path) -> bool:
    marker = root / ".git"
    try:
        directory = _git_directory(marker)
        if directory == marker:
            return True
        # A copied .git file still resolves the original worktree's HEAD.
        backlink = (directory / "gitdir").read_text(encoding="utf-8-sig").strip()
        return (directory / backlink).resolve() == marker
    except (OSError, ValueError, RuntimeError):
        return False


def _git_sha(root: Path) -> str:
    def _valid(value: str) -> str:
        value = value.strip()
        return value if len(value) == 40 and all(char in "0123456789abcdef" for char in value) else ""

    try:
        marker = root / ".git"
        if marker.is_symlink() or not marker.exists():
            return "unknown"
        git_dir = _git_directory(marker)
        if git_dir != marker and (git_dir.name == ".git" or (git_dir / "gitdir").exists()) and not _owns_git_head(root):
            return "unknown"

        head = (git_dir / "HEAD").read_text(encoding="ascii").strip()
        if head.startswith("ref: "):
            ref = head[5:].strip()
            common_dir = git_dir
            commondir_file = git_dir / "commondir"
            if commondir_file.is_file():
                common = Path(commondir_file.read_text(encoding="utf-8-sig").strip())
                if not common.is_absolute():
                    common = (git_dir / common).resolve()
                common_dir = common
            candidates = [git_dir / ref]
            if common_dir != git_dir:
                candidates.append(common_dir / ref)
            for candidate in candidates:
                try:
                    sha = _valid(candidate.read_text(encoding="ascii"))
                except OSError:
                    continue
                if sha:
                    return sha
            for packed in (git_dir / "packed-refs", common_dir / "packed-refs"):
                if not packed.is_file():
                    continue
                for line in packed.read_text(encoding="ascii").splitlines():
                    if line and not line.startswith(("#", "^")):
                        sha, _, packed_ref = line.partition(" ")
                        if packed_ref == ref:
                            return _valid(sha) or "unknown"
            return "unknown"
        return _valid(head) or "unknown"
    except (OSError, RuntimeError, ValueError):
        if _owns_git_head(root):
            return _valid(_root_git(root, "rev-parse", "HEAD") or "") or "unknown"
        return "unknown"


def _runtime_stamp(root: Path) -> Path:
    local = root / "install-stamp.json"
    if local.exists() or (root / ".git").exists() or not os.environ.get("HERMES_INSTALL_ROOT"):
        return local
    from pm.paths import install_stamp_path

    stamp = install_stamp_path(root)
    if stamp.parent != root and stamp.is_file():
        # Nix's assembler places the stamp in share/hermes-agent and names the
        # actual Python code directory in the output manifest (scripts/build/agent.py).
        out = stamp.parent.parent.parent
        try:
            manifest = json.loads((out / "manifest.json").read_text(encoding="utf-8-sig"))
            code = Path(manifest["runtime"]["repoDir"])
            if (manifest["repo"] == "share/hermes-agent" and out / manifest["repo"] == stamp.parent
                    and code.is_absolute() and (code / "hermes_cli").resolve() == root / "hermes_cli"):
                return stamp
        except (KeyError, OSError, TypeError, ValueError, RuntimeError):
            pass
    return local


def _version(root: Path) -> str:
    init = root / "hermes_cli" / "__init__.py"
    if not init.is_file() or init.resolve() != init:
        return "unknown"
    checkout = _owns_git_head(root)
    stamp = _runtime_stamp(root)
    if stamp.is_file() and not stamp.is_symlink():
        from hermes_cli.version_info import _read_stamp_file

        try:
            info = _read_stamp_file(stamp)
        except RuntimeError:  # Invalid update mechanism or light payload, as in get_version_info.
            info = None
        if (info and info.source != "fallback" and re.fullmatch(r"[0-9a-f]{40}", info.commit or "")
                and _known_version(info.base_version)
                and (not (root / ".git").exists()
                     or (checkout and _git_sha(root) == info.commit))):
            return info.base_version
    if checkout:
        from hermes_cli.version_info import _git_release

        git = partial(_root_git, root)
        version, _ = _git_release(git)
        if _known_version(version) or (version == "0.0.0" and git("tag", "--merged", "HEAD", "--list", "v0.0.0")):
            return version
    return _legacy_version(init)


def _legacy_version(init: Path) -> str:
    # Pre-stamp releases assigned a literal; never execute an inspected tree's initializer.
    try:
        statements = ast.parse(init.read_text(encoding="utf-8-sig")).body
    except (OSError, SyntaxError, ValueError):
        return "unknown"
    for node in reversed(statements):
        match node:
            case ast.Assign(targets=[ast.Name(id="__version__")]) | ast.AnnAssign(target=ast.Name(id="__version__")):
                value = node.value
                if isinstance(value, ast.Constant) and _known_version(value.value):
                    return value.value
                break
    return "unknown"


def _known_version(value: object) -> TypeGuard[str]:
    return (isinstance(value, str) and bool(value.strip()) and value == value.strip()
            and value not in ("unknown", "0.0.0") and not value.startswith("git.")
            and not re.fullmatch(r"[a-fA-F0-9]{7,64}", value))


def _fingerprint(root: Path) -> str:
    """Comparable deployed code/resources, not build inputs or sealed payloads."""
    from importlib.metadata import PathDistribution

    from hermes_constants import _packaged_dir
    from hermes_cli.kanban_runtime_generation import _digest_members, _members, _TREE_EXCLUDES

    code_suffixes = (".py", ".pyi", ".so", ".pyd", ".dll", ".dylib")
    # Match pyproject.toml's package discovery/data and setup.py's root modules.
    # Source-only manifests, package docs and native build inputs are not shipped.
    # Full generation digests independently seal those bytes and dependencies.
    package_data = {
        "hermes_cli": ("observability/schemas/*.json", "data/*.json", "local_runtime/*.json",
                       "process_supervisor.sh", "assets/**/*"),
        "gateway": ("assets/**/*",),
        "plugins": ("**/plugin.yaml", "**/plugin.yml", "config_backends/remote/vendor/**/*"),
        "pm": ("lock.json", "artifact-mirror.json", "pyproject.toml", "uv.lock"),
        "bots": ("desktop/launcher.sh", "desktop/wallpaper.png"),
    }
    data_files = {
        member
        for name, patterns in package_data.items()
        for pattern in patterns
        for member in (root / name).glob(pattern)
        if member.is_file()
    }
    paths = {name: root / name for name in _IDENTITY_ROOTS}
    # A packaged module root may be shared with third-party distributions. RECORD
    # owns its root modules; source/editable trees use setup.py's discovery rule.
    wheel_metadata = next(
        (marker.parent for marker in root.glob("hermes_agent-*.dist-info/WHEEL") if marker.is_file()),
        None,
    )
    installed_modules = None
    if wheel_metadata is not None:
        files = PathDistribution(wheel_metadata).files
        if files is None:
            raise RuntimeIdentityError("installed runtime has no file inventory")
        installed_modules = {str(member) for member in files if len(member.parts) == 1}
    for path in root.iterdir():
        if (
            path.is_file() and path.suffix in code_suffixes and path.name != "setup.py"
            and (installed_modules is None or path.name in installed_modules)
        ):
            paths[path.name] = path

    # Logical names normalize Nix's relocated bundles. Reuse the import-safe
    # skills/catalog resolver, with a default rooted in the tree being attested.
    # Locale/plugin helpers bind __file__ (plugins also imports runtime state),
    # so mirror only their path selection here, without importing either loader.
    for name, variable in _RUNTIME_RESOURCE_ROOTS:
        default = root / name
        if name == "locales":
            # agent.i18n._locales_dir: strip, require a directory, no expanduser.
            override = os.getenv(variable, "").strip()
            path = Path(override) if override and Path(override).is_dir() else default
        elif name == "plugins":
            # hermes_cli.plugins.get_bundled_plugins_dir: raw override, no fallback
            # on a missing path, no stripping or user expansion.
            path = Path(os.getenv(variable) or default)
        else:
            path = _packaged_dir(variable, default, name)
        if path.is_dir():
            paths[f"bundled/{name}"] = path

    def members():
        for name, path in sorted(paths.items()):
            if path.is_file():
                yield name, path
            elif path.is_dir():
                # These exact frontend destinations and dependencies are build
                # outputs; Nix also omits skill index caches from its bundles.
                excludes = ("node_modules",)
                if name in {"bundled/skills", "bundled/optional-skills"}:
                    excludes += ("index-cache",)
                for relative, member in _members(path, source=True, exclude=excludes):
                    if name == "hermes_cli" and relative.split("/", 1)[0] in {"web_dist", "tui_dist"}:
                        continue
                    if name == "acp_adapter" and "/" in relative:
                        continue  # setuptools declares this package, not acp_adapter.*.
                    if (
                        member.is_file() and member.name not in _TREE_EXCLUDES
                        and (
                            name.startswith("bundled/") or member.suffix in code_suffixes
                            or member.name == "py.typed" or member in data_files
                        )
                    ):
                        yield f"{name}/{relative}", member

    return _digest_members(members())


_FROZEN_RUNTIME_IDENTITY: Optional[RuntimeIdentity] = None


def runtime_identity(
    module_root: Optional[os.PathLike[str] | str] = None,
    *,
    pid: Optional[int] = None,
    start_time: Optional[int] = None,
) -> RuntimeIdentity:
    global _FROZEN_RUNTIME_IDENTITY
    if module_root is None and pid is None and start_time is None:
        if _FROZEN_RUNTIME_IDENTITY is None:
            _FROZEN_RUNTIME_IDENTITY = runtime_identity(
                _module_root(), pid=os.getpid(), start_time=process_start_time(),
            )
        return _FROZEN_RUNTIME_IDENTITY
    root = _module_root(module_root)
    process_pid = int(pid or os.getpid())
    generation = os.environ.get("HERMES_KANBAN_RUNTIME_GENERATION")  # health: allow HX002 -- sealed launcher handshake, not user configuration
    if generation and root == Path(generation).resolve() / "source":
        from hermes_cli.kanban_runtime_generation import generation_manifest
        frozen = RuntimeIdentity.from_value(generation_manifest(generation)["identity"])
        return replace(frozen, pid=process_pid, start_time=int(start_time or process_start_time(process_pid)))
    return RuntimeIdentity(
        protocol=RUNTIME_IDENTITY_PROTOCOL,
        code_sha=_git_sha(root),
        version=_version(root),
        module_root=str(root),
        fingerprint=_fingerprint(root),
        pid=process_pid,
        start_time=int(start_time or process_start_time(process_pid)),
    )


def code_identity(value: RuntimeIdentity | Mapping[str, Any]) -> tuple[Any, ...]:
    identity = value if isinstance(value, RuntimeIdentity) else RuntimeIdentity.from_value(value)
    return (
        identity.protocol,
        identity.code_sha,
        identity.version,
        identity.module_root,
        identity.fingerprint,
        identity.generation,
        identity.dependency_fingerprint,
    )


def same_code_identity(expected: RuntimeIdentity | Mapping[str, Any], actual: RuntimeIdentity | Mapping[str, Any]) -> bool:
    try:
        return code_identity(expected) == code_identity(actual)
    except RuntimeIdentityError:
        return False


def same_runtime_identity(expected: RuntimeIdentity | Mapping[str, Any], actual: RuntimeIdentity | Mapping[str, Any]) -> bool:
    try:
        left = expected if isinstance(expected, RuntimeIdentity) else RuntimeIdentity.from_value(expected)
        right = actual if isinstance(actual, RuntimeIdentity) else RuntimeIdentity.from_value(actual)
    except RuntimeIdentityError:
        return False
    return left == right


def assert_runtime_import_root(
    module_root: Optional[os.PathLike[str] | str] = None,
    *,
    expected: RuntimeIdentity | Mapping[str, Any] | None = None,
    identity: RuntimeIdentity | Mapping[str, Any] | None = None,
) -> RuntimeIdentity:
    """Reject mutable or mixed imports before the worker can touch the board."""
    root = _module_root(module_root)
    observed = identity or runtime_identity(root, pid=os.getpid(), start_time=process_start_time())
    if not isinstance(observed, RuntimeIdentity):
        observed = RuntimeIdentity.from_value(observed)
    if expected is not None and not same_code_identity(expected, observed):
        raise RuntimeIdentityError("runtime code changed during startup")
    generation = os.environ.get("HERMES_KANBAN_RUNTIME_GENERATION")  # health: allow HX002 -- sealed launcher handshake, not user configuration
    if generation:
        from hermes_cli.kanban_runtime_generation import generation_manifest, _is_stdlib
        generation_root = Path(generation).resolve()
        # Change-sensitive: every authorization re-hashes the sealed payload, so a
        # modified generation is refused even when its manifest is untouched.
        sealed = RuntimeIdentity.from_value(generation_manifest(generation, verify=True)["identity"])
        if not same_code_identity(sealed, observed):
            raise RuntimeIdentityError("runtime generation identity mismatch")
        for module in tuple(sys.modules.values()):
            location = getattr(module, "__file__", None)
            if not location or str(location).startswith("<"):
                continue
            path = Path(location).resolve()
            if not path.is_relative_to(generation_root) and not _is_stdlib(path):
                raise RuntimeIdentityError(f"mutable runtime import: {location}")
        return observed
    prefixes = _IDENTITY_ROOTS
    root_modules = {path.stem for path in root.glob("*.py") if path.is_file()}
    for name, module in tuple(sys.modules.items()):
        if name not in root_modules and not any(name == prefix or name.startswith(f"{prefix}.") for prefix in prefixes):
            continue
        location = getattr(module, "__file__", None)
        if location and not Path(location).resolve().is_relative_to(root):
            raise RuntimeIdentityError(f"mixed runtime import roots: {name}={location}")
    return observed

def prospective_identity(module_root: Optional[os.PathLike[str] | str] = None) -> RuntimeIdentity:
    """Return the frozen code identity with the caller's live process marker."""
    if module_root is None:
        frozen = runtime_identity()
        return replace(frozen, pid=os.getpid(), start_time=process_start_time())
    return runtime_identity(module_root, pid=max(os.getpid(), 1), start_time=process_start_time())
def encode_identity(identity: RuntimeIdentity | Mapping[str, Any]) -> str:
    value = identity.as_dict() if isinstance(identity, RuntimeIdentity) else RuntimeIdentity.from_value(identity).as_dict()
    return json.dumps(value, sort_keys=True, separators=(",", ":"))


def decode_identity(value: str | bytes | Mapping[str, Any]) -> RuntimeIdentity:
    if isinstance(value, Mapping):
        return RuntimeIdentity.from_value(value)
    try:
        parsed = json.loads(value)
    except (TypeError, json.JSONDecodeError) as exc:
        raise RuntimeIdentityError("runtime identity is not JSON") from exc
    if not isinstance(parsed, Mapping):
        raise RuntimeIdentityError("runtime identity must be an object")
    return RuntimeIdentity.from_value(parsed)




def _atomic_write(path: Path, payload: Mapping[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.{os.getpid()}.{uuid.uuid4().hex}.tmp")
    temporary.write_text(json.dumps(payload, sort_keys=True, separators=(",", ":")), encoding="utf-8")
    os.replace(temporary, path)


def verify_worker_ready(
    payload: Mapping[str, Any],
    expected: RuntimeIdentity | Mapping[str, Any],
    *,
    pid: int,
    preparation_id: str,
) -> RuntimeIdentity:
    if payload.get("ready") is not True or str(payload.get("preparation_id")) != str(preparation_id):
        raise RuntimeIdentityError("worker bootstrap preparation mismatch")
    actual = decode_identity(payload.get("runtime_identity", ""))
    if actual.pid != int(pid) or not same_code_identity(expected, actual):
        raise RuntimeIdentityError("worker runtime identity mismatch")
    if process_start_time(pid) != actual.start_time:
        raise RuntimeIdentityError("worker process start time mismatch")
    return actual


def _read_bootstrap_message() -> dict[str, Any]:
    grant_queue: queue.Queue[Optional[str]] = queue.Queue(maxsize=1)

    def _read_line() -> None:
        try:
            grant_queue.put(sys.stdin.readline())
        except (OSError, ValueError):
            grant_queue.put(None)

    threading.Thread(target=_read_line, daemon=True).start()
    try:
        grant_line = grant_queue.get(timeout=_BOOTSTRAP_TIMEOUT_SECONDS)
    except queue.Empty as exc:
        raise RuntimeIdentityError("worker bootstrap message timed out") from exc
    if not grant_line or not grant_line.endswith("\n"):
        raise RuntimeIdentityError("incomplete worker bootstrap message")
    try:
        message = json.loads(grant_line or "")
    except (json.JSONDecodeError, TypeError) as exc:
        raise RuntimeIdentityError("malformed worker bootstrap message") from exc
    if not isinstance(message, dict):
        raise RuntimeIdentityError("worker bootstrap message must be an object")
    return message

_IMPORT_RELEASE: Optional[tuple[str, RuntimeIdentity]] = None


def worker_bootstrap_from_env() -> Optional[dict[str, Any]]:
    """Publish the pre-import identity and wait for the import release.

    Dispatcher workers first prove that the early checkout matches the
    dispatcher's snapshot.  The parent then releases startup imports; the
    post-import handshake performs the final identity check before Kanban
    tools are granted.
    """
    global _IMPORT_RELEASE
    path_raw = os.environ.get("HERMES_KANBAN_BOOTSTRAP_PATH", "").strip()  # health: allow HX002 -- sealed launcher handshake, not user configuration
    if not path_raw:
        return None
    _IMPORT_RELEASE = None
    os.environ.pop("HERMES_KANBAN_BOOTSTRAP_DONE", None)
    os.environ.pop("HERMES_KANBAN_RUNTIME_GRANTED", None)
    preparation_id = os.environ.get("HERMES_KANBAN_PREPARATION_ID", "").strip()  # health: allow HX002 -- sealed launcher handshake, not user configuration
    expected_raw = os.environ.get("HERMES_KANBAN_EXPECTED_RUNTIME", "").strip()  # health: allow HX002 -- sealed launcher handshake, not user configuration
    if not preparation_id or not expected_raw:
        raise RuntimeIdentityError("worker bootstrap environment is incomplete")
    expected = decode_identity(expected_raw)
    if not expected.generation or not os.environ.get("HERMES_KANBAN_RUNTIME_GENERATION"):  # health: allow HX002 -- sealed launcher handshake, not user configuration
        raise RuntimeIdentityError("worker bootstrap requires a prepared runtime generation")
    actual = assert_runtime_import_root(expected=expected)
    payload = {
        "ready": same_code_identity(expected, actual),
        "phase": "pre_import",
        "preparation_id": preparation_id,
        "runtime_identity": actual.as_dict(),
    }
    _atomic_write(Path(path_raw), payload)
    if not payload["ready"]:
        raise RuntimeIdentityError("worker runtime identity mismatch")
    if os.environ.get("HERMES_KANBAN_BOOTSTRAP_WAIT", "1") != "1":  # health: allow HX002 -- sealed launcher handshake, not user configuration
        raise RuntimeIdentityError("worker bootstrap requires parent authorization")

    message = _read_bootstrap_message()
    if (
        message.get("continue_imports") is not True
        or str(message.get("preparation_id")) != preparation_id
        or not same_runtime_identity(message.get("runtime_identity", {}), actual)
    ):
        raise RuntimeIdentityError("worker bootstrap import handshake mismatch")
    _IMPORT_RELEASE = preparation_id, actual
    return payload


def worker_bootstrap_post_import(*, wait_for_grant: bool = True) -> Optional[dict[str, Any]]:
    """Verify imported worker command modules before granting Kanban access."""
    path_raw = os.environ.get("HERMES_KANBAN_BOOTSTRAP_PATH", "").strip()  # health: allow HX002 -- sealed launcher handshake, not user configuration
    if not path_raw:
        return None
    preparation_id = os.environ.get("HERMES_KANBAN_PREPARATION_ID", "").strip()  # health: allow HX002 -- sealed launcher handshake, not user configuration
    expected_raw = os.environ.get("HERMES_KANBAN_EXPECTED_RUNTIME", "").strip()  # health: allow HX002 -- sealed launcher handshake, not user configuration
    if not preparation_id or not expected_raw:
        raise RuntimeIdentityError("worker bootstrap environment is incomplete")
    expected = decode_identity(expected_raw)
    generation_root = os.environ.get("HERMES_KANBAN_RUNTIME_GENERATION")  # health: allow HX002 -- sealed launcher handshake, not user configuration
    if not generation_root or not expected.generation:
        raise RuntimeIdentityError("worker bootstrap requires a prepared runtime generation")
    actual = assert_runtime_import_root(expected=expected)
    if _IMPORT_RELEASE != (preparation_id, actual):
        raise RuntimeIdentityError("worker imports were not released by the dispatcher")
    payload = {
        "ready": True,
        "phase": "post_import",
        "post_import": True,
        "preparation_id": preparation_id,
        "runtime_identity": actual.as_dict(),
        "runtime_generation": generation_root,
    }
    _atomic_write(Path(path_raw), payload)
    if wait_for_grant:
        _finish_worker_bootstrap_grant(expected, preparation_id, actual)
    return payload

def _retain_worker_startup_grant(grant: Mapping[str, Any], actual: RuntimeIdentity) -> None:
    """Keep this worker's optional startup-metadata authority.

    The identity/claim checks around each call site are the grant's authorization;
    this only retains the dispatcher-supplied ``worker_context`` that
    ``kanban_worker_startup`` reports. It is additive metadata, so a missing or
    mismatched context removes that tool (fail closed) instead of failing a worker
    that is already authorized and about to receive its run.
    """
    from hermes_cli.worker_startup import WorkerStartupUnavailable, _retain_worker_grant

    try:
        _retain_worker_grant(dict(grant), actual)
    except WorkerStartupUnavailable as exc:
        # Additive metadata: a mismatch removes the tools (fail closed) instead of
        # failing a worker that already owns its run. Leave a bounded trace so an
        # operator can see why the capability disappeared.
        logger.warning("kanban worker startup/execution grant withheld: %s", exc)


def _finish_worker_bootstrap_grant(
    expected: RuntimeIdentity,
    preparation_id: str,
    actual: RuntimeIdentity,
) -> None:
    global _IMPORT_RELEASE
    if _IMPORT_RELEASE != (preparation_id, actual):
        raise RuntimeIdentityError("worker imports were not released by the dispatcher")
    _IMPORT_RELEASE = None
    grant = _read_bootstrap_message()
    final = assert_runtime_import_root(expected=expected)
    if (
        grant.get("grant") is not True
        or str(grant.get("preparation_id")) != preparation_id
        or not same_runtime_identity(grant.get("runtime_identity", {}), actual)
        or not same_runtime_identity(final, actual)
    ):
        raise RuntimeIdentityError("worker bootstrap grant mismatch")
    _retain_worker_startup_grant(grant, actual)
    if grant.get("run_id") is not None:
        os.environ["HERMES_KANBAN_RUN_ID"] = str(grant["run_id"])
    if grant.get("claim_lock"):
        os.environ["HERMES_KANBAN_CLAIM_LOCK"] = str(grant["claim_lock"])
    os.environ["HERMES_KANBAN_RUNTIME_GRANTED"] = "1"  # health: allow HX002 -- sealed launcher handshake, not user configuration
    with contextlib.suppress(OSError):
        Path(os.environ["HERMES_KANBAN_BOOTSTRAP_PATH"]).unlink()  # health: allow HX002 -- sealed launcher handshake, not user configuration
    for key in _BOOTSTRAP_INPUT_ENV:
        os.environ.pop(key, None)


def _publish_granted_worker_tools(agent: Any) -> None:
    """Re-derive the model-facing tool snapshot once the final grant is retained.

    ``agent_init`` builds ``agent.tools`` BEFORE this handshake, and
    ``kanban_worker_startup`` is authorized by the grant itself rather than by the
    environment, so the grant must republish the snapshot or a worker could hold
    authority the model never sees. Existing tools keep their slots
    (``preserve_prefix``); any failure here can only hide the tool, never widen
    authority, so it must not fail a worker that already owns its run.
    """
    if agent is None:
        return
    try:
        from hermes_cli.worker_startup import worker_startup_available

        if not worker_startup_available():
            logger.warning("kanban worker grant publication skipped: capability reports unavailable")
            return
        from agent.tool_snapshot import refresh_agent_mcp_tools, reprobe_tool_availability

        reprobe_tool_availability()
        added = refresh_agent_mcp_tools(agent, quiet_mode=True, preserve_prefix=True)
        logger.debug("kanban worker grant publication added tools: %s", sorted(added or ()))
    except Exception as exc:  # health: allow BLE001 -- post-grant reporting cannot revoke an already owned run
        logger.warning("kanban worker grant publication failed: %s", exc)


def worker_bootstrap_after_constructor(agent: Any = None) -> None:
    """Grant Kanban access only after the worker agent constructor completes."""
    path_raw = os.environ.get("HERMES_KANBAN_BOOTSTRAP_PATH", "").strip()  # health: allow HX002 -- sealed launcher handshake, not user configuration
    if not path_raw:
        return
    preparation_id = os.environ.get("HERMES_KANBAN_PREPARATION_ID", "").strip()  # health: allow HX002 -- sealed launcher handshake, not user configuration
    expected_raw = os.environ.get("HERMES_KANBAN_EXPECTED_RUNTIME", "").strip()  # health: allow HX002 -- sealed launcher handshake, not user configuration
    if not preparation_id or not expected_raw:
        raise RuntimeIdentityError("worker bootstrap environment is incomplete")
    expected = decode_identity(expected_raw)
    actual = assert_runtime_import_root(expected=expected)
    _finish_worker_bootstrap_grant(expected, preparation_id, actual)
    _publish_granted_worker_tools(agent)

def runtime_identity_json(module_root: Optional[os.PathLike[str] | str] = None) -> str:
    return encode_identity(runtime_identity(module_root))

if not os.environ.get("HERMES_KANBAN_BOOTSTRAP_PATH"):  # health: allow HX002 HX005 -- bootstrap workers must not sweep their own generation during import
    from hermes_cli.kanban_runtime_generation import sweep_runtime_generations
    sweep_runtime_generations()
