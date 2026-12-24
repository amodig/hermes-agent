"""Materialized worker runtimes, published before the worker imports Hermes.

Only stdlib imports belong here: this file also runs as the isolated bootstrap.

The dispatcher reuses input content hashes only while filesystem signatures match
under the installation lock. Every worker still hashes its full sealed payload
before importing Hermes; caching never substitutes for that bootstrap check.
The interpreter and bootstrap are revalidated by the dispatcher before execution.
"""
from __future__ import annotations

from contextlib import contextmanager, ExitStack
from dataclasses import dataclass, replace
from functools import cache, lru_cache
from itertools import chain
import errno
import importlib.machinery
import importlib.metadata
import hashlib
import io
import importlib.util
import json
import os
from pathlib import Path
import shutil
import sys
import sysconfig
import tempfile
import threading
import time
import uuid
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from hermes_cli.kanban_runtime import RuntimeIdentity

_GENERATION_ENV = "HERMES_KANBAN_RUNTIME_GENERATION"
_MANIFEST = "generation.json"
_OWNER = ".hermes-kanban-runtime-owner.json"
# VCS metadata and checkout containers are never runtime inputs. ``.worktrees`` holds
# per-task git checkouts (the dispatcher creates ``<repo>/.worktrees/<task>``); copying
# them into a generation multiplies every spawn's payload and can push a worker past
# its bootstrap deadline.
_TREE_EXCLUDES = {".git", ".hg", ".svn", "__pycache__", ".worktrees"}
_SOURCE_EXCLUDES = {"venv", ".venv", ".pytest_cache", ".ruff_cache", ".mypy_cache"}
# Frontend/tooling workspaces are not worker dependencies. Do not apply this
# exclusion to plugin/skill-owned node_modules or captured Python import roots.
_SOURCE_NODE_WORKSPACES = {
    ".", "apps/bootstrap-installer", "apps/desktop", "apps/docs", "apps/shared",
    "ui-tui", "ui-tui/packages/hermes-ink", "web", "tests-js", "website",
}


def _runtime_storage_root() -> Path:
    """Keep copied runtimes and their leases together, outside RAM-backed tempdirs."""
    home = Path.home()
    if sys.platform == "darwin":
        cache_root = home / "Library" / "Caches"
    elif sys.platform == "win32":
        cache_root = Path(os.environ.get("LOCALAPPDATA") or home / "AppData" / "Local")
    else:
        cache_root = Path(os.environ.get("XDG_CACHE_HOME") or home / ".cache")
    return (cache_root.expanduser() / "hermes" / "kanban-runtime").resolve()


def _error(message: str):
    from hermes_cli.kanban_runtime import RuntimeIdentityError
    return RuntimeIdentityError(message)


@contextmanager
def installation_mutation_lock(module_root=None, *, blocking=True):
    """Serialize managed source/dependency writes across profiles and worktrees.

    The UI update marker is deliberately not reused: it is profile-local,
    read-then-write, and fails open. OS locks are released on process death.

    Locks live in the shared user cache, never a profile's scratch TMPDIR.
    """
    if os.environ.get(_GENERATION_ENV):
        raise _error("immutable workers cannot mutate their installed runtime")
    if module_root is None:
        from hermes_cli._startup_fast import project_root_str
        module_root = project_root_str()
    root = Path(module_root).resolve()
    keys = {root, Path(sys.prefix).resolve(), Path(sys.base_prefix).resolve()}
    target = os.environ.get("HERMES_LAZY_INSTALL_TARGET", "").strip()  # health: allow HX002 -- installation lock and capture must use the launcher-selected target
    if target:
        keys.add(Path(target).resolve())
    # Survives the updater evicting and reimporting first-party modules.
    state = getattr(sys, "_hermes_installation_locks", None)
    if state is None:
        state = (threading.RLock(), {})
        sys._hermes_installation_locks = state  # ty: ignore[missing-attribute]  # shared across generation imports in this interpreter
    mutex, held = state
    if not mutex.acquire(blocking=blocking):
        raise BlockingIOError(errno.EWOULDBLOCK, "runtime installation is being mutated")
    with ExitStack() as stack:
        stack.callback(mutex.release)
        lock_dir = _runtime_storage_root().parent / "installation-locks"
        lock_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
        for key in sorted(map(str, keys)):
            if key in held:
                continue
            digest = hashlib.sha256(key.encode()).hexdigest()
            handle = stack.enter_context((lock_dir / digest).open("a+b"))
            if os.name == "nt":
                import msvcrt
                handle.seek(0)
                if not handle.read(1):
                    handle.write(b"\0")
                    handle.flush()
                while True:
                    try:
                        handle.seek(0)
                        msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
                        break
                    except OSError as exc:
                        if exc.errno not in {errno.EACCES, errno.EAGAIN, errno.EDEADLK}:
                            raise
                        if not blocking:
                            raise BlockingIOError(exc.errno, "runtime installation is being mutated") from exc
                        time.sleep(0.05)
                def unlock(handle=handle):
                    handle.seek(0)
                    msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                import fcntl
                fcntl.flock(handle.fileno(), fcntl.LOCK_EX | (0 if blocking else fcntl.LOCK_NB))
                def unlock(handle=handle):
                    fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
            held[key] = handle
            stack.callback(held.pop, key, None)
            stack.callback(unlock)
        yield stack.close


def _excluded_member(relative: str, name: str, exclude) -> bool:
    """Match both legacy directory names and relative subtree exclusions."""
    candidate = relative.rstrip("/")
    for item in exclude:
        excluded = str(item).replace("\\", "/").replace(os.sep, "/").strip("/")
        if excluded in {"", "."} or excluded == name or candidate == excluded or candidate.startswith(excluded + "/"):
            return True
    return False


def _members(root: Path, *, source=False, exclude=()):
    """Walk materialized files, preserving package data and extension libraries."""
    if _excluded_member("", "", exclude):
        return
    if root.is_file():
        if root.name == ".env" or root.name.startswith(".env."):
            return
        if not _excluded_member(root.name, root.name, exclude):
            yield "", root
        return

    def unreadable(error):
        raise error

    for base, directories, files in os.walk(root, followlinks=True, onerror=unreadable):
        base = Path(base)
        # Only a symlink can revisit an ancestor on POSIX. Re-resolving every
        # ordinary directory's ancestors multiplies work in every payload scan.
        # Keep the full check on Windows, where junctions need not be symlinks.
        if os.name == "nt" or base.is_symlink():
            resolved = base.resolve()
            ancestors = {parent.resolve() for parent in base.parents if parent.is_relative_to(root)}
            if resolved in ancestors:
                raise _error(f"cyclic runtime directory: {base}")
        relative = base.relative_to(root).as_posix()
        directories[:] = sorted(
            name for name in directories
            if name not in _TREE_EXCLUDES
            and not _excluded_member(
                f"{relative}/{name}" if relative else name, name, exclude,
            )
            and not (source and (name in _SOURCE_EXCLUDES or (base / name / "pyvenv.cfg").is_file()))
            and not (source and name == "node_modules" and relative in _SOURCE_NODE_WORKSPACES)
        )
        yield relative + "/", base
        for name in sorted(files):
            if (
                (source and name.endswith((".pyc", ".pyo")))
                or name == ".env"
                or name.startswith(".env.")
            ):
                continue
            path = base / name
            member = path.relative_to(root).as_posix()
            if path.is_file() and not _excluded_member(member, name, exclude):
                yield member, path


def _digest_members(members):
    digest = hashlib.sha256()
    for name, path in members:
        digest.update(name.encode())
        digest.update(b"\0")
        if path.is_file():
            with path.open("rb") as stream:
                for block in iter(lambda: stream.read(1024 * 1024), b""):
                    digest.update(block)
        digest.update(b"\0")
    return digest.hexdigest()


def _member_signature(members, *, snapshot=None):
    """Detect input replacement, edits, permissions, and tree membership without reading payloads."""
    digest = hashlib.sha256()
    for name, path in members:
        stat = path.stat()
        if snapshot is not None:
            snapshot[name] = (
                stat.st_dev, stat.st_ino, stat.st_mode, stat.st_size,
                stat.st_mtime_ns, stat.st_ctime_ns,
            )
        digest.update(
            f"{name}\0{stat.st_dev}:{stat.st_ino}:{stat.st_mode}:{stat.st_size}:"
            f"{stat.st_mtime_ns}:{stat.st_ctime_ns}\0".encode()
        )
    return digest.hexdigest()


def _member_class(name: str) -> str:
    parts = {part.lower() for part in name.rstrip("/").split("/") if part}
    basename = name.rstrip("/").rsplit("/", 1)[-1].lower()
    if parts & {"sessions", "logs", "state", "cache", "caches", "boards"} or basename in {
        "kanban.db",
        "state.db",
    }:
        return "profile-state"
    if basename.endswith((".py", ".pyc", ".pyo", ".so", ".dylib", ".dll")):
        return "code"
    if name.endswith("/"):
        return "directory"
    return "resource"


def _changed_member(before, after) -> tuple[str, str | None]:
    if before is None or after is None:
        return "signature-mismatch", None
    for name in sorted(before.keys() ^ after.keys()):
        return ("member-added" if name in after else "member-removed"), name
    # Prefer a changed file to the directory metadata changed by the same write.
    for name in sorted(before, key=lambda name: (name.endswith("/"), name)):
        if before[name] != after[name]:
            return "metadata-changed", name
    return "signature-mismatch", None


def _fingerprint_change_error(origin, provenance: str, before=None, after=None) -> Exception:
    kind, relative = _changed_member(before, after)
    detail = (
        f"{_member_class(relative)} {json.dumps(relative)}"
        if relative is not None else "member detail unavailable"
    )
    return _error(
        f"runtime changed while fingerprinting {json.dumps(provenance or 'runtime import root')} "
        f"(origin={json.dumps(str(origin))}): {kind} {detail}"
    )


@lru_cache(maxsize=256)
def _validated_origin_digest(origin, source, exclude, signature, provenance=""):
    root = Path(origin)
    before = tuple(_members(root, source=source, exclude=exclude))
    before_stats = {}
    if _member_signature(before, snapshot=before_stats) != signature:
        # The cache key preserves only the prior digest, not its member metadata.
        raise _fingerprint_change_error(origin, provenance)
    digest = _digest_members(before)
    after_stats = {}
    if _member_signature(
        _members(root, source=source, exclude=exclude), snapshot=after_stats,
    ) != signature:
        raise _fingerprint_change_error(origin, provenance, before_stats, after_stats)
    return digest


def _bootstrap_digest(root):
    """Bytes executed before the child's full payload verification can be trusted."""
    return _digest_members(chain(
        (("bootstrap.py", root / "bootstrap.py"),),
        ((f"python/{name}", path) for name, path in _members(root / "python")),
    ))


@lru_cache(maxsize=32)
def _validate_published_generation(root, manifest_json):
    # Reused sealed publications need no second full read in the dispatcher.
    # Every child independently verifies its complete lease before importing code.
    manifest = json.loads(manifest_json)
    bootstrap_digest = _bootstrap_digest(root)
    if _generation_digest(root, manifest) != manifest["identity"]["generation"]:
        raise _error("published runtime generation is corrupt")
    return bootstrap_digest


@cache
def _stdlib_roots():
    roots = [Path(sysconfig.get_path("stdlib")).resolve()]
    dynamic = sysconfig.get_config_var("DESTSHARED")
    if dynamic:
        path = Path(dynamic).resolve()
        if path.is_relative_to(Path(sys.base_prefix).resolve()) and path.is_dir() and not path.is_relative_to(roots[0]):
            roots.append(path)
    dlls = Path(sys.base_prefix).resolve() / "DLLs"
    if dlls.is_dir():
        roots.append(dlls)
    return tuple(roots)


def _is_stdlib(path: Path):
    return any(path.is_relative_to(root) for root in _stdlib_roots()) and not any(
        part in {"site-packages", "dist-packages"} for part in path.parts
    )


def _python_runtime_inputs():
    """Preserve CPython's install layout and native loader companions."""
    base = Path(sys.base_prefix).resolve()
    executable = Path(getattr(sys, "_base_executable", sys.executable)).resolve()
    executable_relative = executable.relative_to(base) if executable.is_relative_to(base) else (Path("python.exe") if os.name == "nt" else Path("bin") / executable.name)
    # Managed standalone/framework distributions carry their own native libraries
    # and resources. Preserve that layout rather than guessing library dependencies.
    if base not in {Path("/"), Path("/usr"), Path("/usr/local")}:
        return {str(base): "python"}, {str(base): {"site-packages", "dist-packages"}}, f"python/{executable_relative.as_posix()}"
    mappings = {str(executable): f"python/{executable_relative.as_posix()}"}
    excluded = {}
    for stdlib in _stdlib_roots():
        relative = stdlib.relative_to(base)
        mappings[str(stdlib)] = f"python/{relative.as_posix()}"
        excluded[str(stdlib)] = {"site-packages", "dist-packages"}
    for directory in (base, base / "DLLs", Path(sysconfig.get_config_var("LIBDIR") or base / "lib")):
        if not directory.is_dir():
            continue
        for pattern in ("*.dll", "libpython*.so*", "libpython*.dylib", "python*.zip"):
            for library in directory.glob(pattern):
                relative = library.relative_to(base) if library.is_relative_to(base) else Path("lib") / library.name
                mappings[str(library)] = f"python/{relative.as_posix()}"
    library = str(sysconfig.get_config_var("LDLIBRARY") or "")
    for candidate in (base / library, Path(sysconfig.get_config_var("LIBDIR") or base / "lib") / library):
        if library and candidate.is_file():
            relative = candidate.relative_to(base) if candidate.is_relative_to(base) else Path("lib") / candidate.name
            mappings[str(candidate)] = f"python/{relative.as_posix()}"
    if (base / "DLLs").is_dir():
        mappings[str(base / "DLLs")] = "python/DLLs"
    return mappings, excluded, f"python/{executable_relative.as_posix()}"


def _optional_plugin_roots(workspace=None, *, profile_home=None, project_plugins_enabled: bool | None = None) -> set[Path]:
    roots = {(home / "plugins").resolve() for home in _profile_home_paths(profile_home)}
    if project_plugins_enabled is None:
        from utils import env_var_enabled
        project_plugins_enabled = env_var_enabled("HERMES_ENABLE_PROJECT_PLUGINS")
    if project_plugins_enabled:
        roots.update(
            (Path(directory) / ".hermes" / "plugins").resolve()
            for directory in (Path.cwd(), workspace) if directory is not None
        )
    return roots


_RUNTIME_ROOT_PROVENANCE: dict[str, str] = {}


def _profile_home_paths(profile_home=None) -> set[Path]:
    from hermes_constants import get_hermes_home
    homes = {Path(get_hermes_home()).resolve()}
    if profile_home is not None:
        homes.add(Path(profile_home).resolve())
    return homes


def _is_sanctioned_plugin_root(path: Path, plugin_roots: set[Path]) -> bool:
    return any(path == root or path.is_relative_to(root) for root in plugin_roots)


def _dependency_environment_roots(source: Path) -> tuple[Path, ...]:
    """The PM-committed dependency tree for this install, when one is recorded.

    A PM launcher boots the store Python with the selected environment's
    site-packages on ``sys.path``; that environment lives under the dependency
    home (the default profile root), so without this the profile-state filter
    would drop every installed dependency from the sealed worker runtime.
    """
    from pm.environments import committed_venv, site_packages

    environment = committed_venv(Path(source))
    if environment is None:
        return ()
    environment = Path(environment).resolve()
    return environment, site_packages(environment).resolve()


def _is_interpreter_or_install_root(path: Path, source: Path, *, profile_home=None) -> bool:
    """Keep installation subtrees, without treating a nested profile as an install."""
    roots = {
        source,
        Path(sys.prefix).resolve(),
        Path(sys.base_prefix).resolve(),
        *(Path(sysconfig.get_path(key)).resolve() for key in ("purelib", "platlib")),
        *_dependency_environment_roots(source),
    }
    target = os.environ.get("HERMES_LAZY_INSTALL_TARGET", "").strip()  # health: allow HX002 -- installation lock and capture must use the launcher-selected target
    if target:
        roots.add(Path(target).resolve())
    return any(
        path.is_relative_to(root)
        and not (profile_home is not None and profile_home.is_relative_to(root))
        for root in roots
    )




def _profile_state_exclusions(
    origin: Path,
    *,
    profile_homes: set[Path],
    plugin_roots: set[Path],
    source: Path,
    resource_roots=(),
) -> set[str]:
    exclusions = set()
    for home in profile_homes:
        if home.is_relative_to(origin):
            exclusions.add(home.relative_to(origin).as_posix())
        elif (
            origin.is_relative_to(home)
            and not _is_sanctioned_plugin_root(origin, plugin_roots)
            and not _is_interpreter_or_install_root(origin, source, profile_home=home)
            and not any(
                origin.is_relative_to(root) and not home.is_relative_to(root)
                for root in resource_roots
            )
        ):
            return {"."}
    return exclusions


def _runtime_import_roots(source: Path, *, profile_home=None, project_plugins_enabled: bool | None = None) -> list[Path]:
    """All active import roots, excluding mutable profile state."""
    global _RUNTIME_ROOT_PROVENANCE
    _RUNTIME_ROOT_PROVENANCE = {}
    profiles = _profile_home_paths(profile_home)
    plugin_roots = _optional_plugin_roots(
        profile_home=profile_home, project_plugins_enabled=project_plugins_enabled,
    )
    candidates: list[tuple[Path, str]] = []
    for entry in sys.path:
        candidates.append((
            Path(entry or os.getcwd()).resolve(),
            "sys.path cwd" if not entry else "sys.path entry",
        ))
    for key in ("purelib", "platlib"):
        candidates.append((Path(sysconfig.get_path(key)).resolve(), f"sysconfig {key}"))
    target = os.environ.get("HERMES_LAZY_INSTALL_TARGET", "").strip()  # health: allow HX002 -- installation lock and capture must use the launcher-selected target
    if target:
        candidates.append((Path(target).resolve(), "lazy install target"))
    candidates.extend(
        (root, "profile plugins" if any(root == (home / "plugins").resolve() for home in profiles) else "project plugins")
        for root in sorted(plugin_roots)
    )
    for module in tuple(sys.modules.values()):
        module_name = getattr(module, "__name__", "<anonymous>")
        mapping = getattr(module, "MAPPING", None)
        if isinstance(mapping, dict):
            for location in mapping.values():
                candidates.append((
                    Path(location).resolve().parent,
                    f"module:{module_name} MAPPING",
                ))
        namespaces = getattr(module, "NAMESPACES", None)
        if isinstance(namespaces, dict):
            for locations in namespaces.values():
                candidates.extend(
                    (Path(location).resolve(), f"module:{module_name} NAMESPACES")
                    for location in locations
                )
        for location in getattr(module, "__path__", ()) or ():
            path = Path(location).resolve()
            if path.exists():
                candidates.append((path.parent, f"module:{module_name} __path__"))
        location = getattr(module, "__file__", None)
        if location:
            path = Path(location).resolve()
            if path.is_file():
                candidates.append((path.parent, f"module:{module_name} __file__"))
    roots = []
    for path, provenance in candidates:
        in_source = path.is_relative_to(source) and not any(
            part in _SOURCE_EXCLUDES for part in path.relative_to(source).parts
        )
        if in_source or _is_stdlib(path) or (not path.exists() and path not in plugin_roots):
            continue
        if "." in _profile_state_exclusions(
            path, profile_homes=profiles, plugin_roots=plugin_roots, source=source,
        ):
            continue
        if (
            any(profile.is_relative_to(path) for profile in profiles)
            and not _is_interpreter_or_install_root(path, source)
            and not _is_sanctioned_plugin_root(path, plugin_roots)
        ):
            continue
        if not any(path == root or path.is_relative_to(root) for root in roots):
            roots.append(path)
            _RUNTIME_ROOT_PROVENANCE[str(path)] = provenance
    return roots


def _copy_members(source: Path, destination: Path, *, first_party=False, exclude=()):
    if source.is_dir():
        destination.mkdir(parents=True, exist_ok=True)
    for name, path in _members(source, source=first_party, exclude=exclude):
        target = destination / name if name else destination
        if path.is_dir():
            target.mkdir(parents=True, exist_ok=True)
        else:
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(path, target)  # never link files from the mutable installation


def _payload_digest(root: Path):
    return _digest_members((name, path) for name, path in _members(root) if name not in {_MANIFEST, _OWNER} and not name.startswith(f".{_OWNER}."))


def _generation_digest(root: Path, manifest):
    identity = {key: value for key, value in manifest["identity"].items() if key not in {"generation", "pid", "start_time"}}
    attestation = {**manifest, "identity": identity, "payload": _payload_digest(root)}
    return hashlib.sha256(json.dumps(attestation, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def _json_write(path: Path, value):
    temporary = path.with_name(f".{path.name}.{uuid.uuid4().hex}.tmp")
    temporary.write_text(json.dumps(value, sort_keys=True, separators=(",", ":")), encoding="utf-8")
    os.replace(temporary, path)


def write_runtime_generation_owner(root: Path, *, pid=None, start_time=None):
    from hermes_cli.kanban_runtime import process_start_time
    pid = int(pid or os.getpid())
    _json_write(Path(root) / _OWNER, {"pid": pid, "start_time": int(start_time or process_start_time(pid))})


def cleanup_runtime_generation(root, *, force=False):
    if not root:
        return
    root = Path(root)
    if root.is_symlink():
        return
    root = root.resolve()
    if root.parent != _runtime_storage_root().resolve() / "workers" or not root.name.startswith("hermes-kanban-runtime-"):
        return
    if not root.is_dir():
        return
    if not force:
        from hermes_cli.kanban_runtime import process_start_time
        try:
            owner = json.loads((root / _OWNER).read_text(encoding="utf-8-sig"))
            pid = int(owner["pid"])
            started = process_start_time(pid)
            # Bootstrap initially has only stdlib available. Until it verifies
            # the payload and records a start time, any live PID retains its lease.
            if "start_time" not in owner or started == int(owner["start_time"]):
                return
        except (OSError, ValueError, KeyError, TypeError):
            return
        except Exception:  # health: allow BLE001 -- an unreadable process identity requires a second liveness witness before deletion
            # Only positive OS evidence of exit permits cleanup when probing fails.
            if sys.platform.startswith("linux"):
                if Path(f"/proc/{pid}").exists():
                    return
            else:
                try:
                    import psutil
                    if psutil.pid_exists(pid):
                        return
                except ImportError:
                    return
    _remove_runtime_tree(root)


def _remove_runtime_tree(root: Path):
    def remove_readonly(function, path, exc):
        if os.name != "nt":
            raise exc[1]
        os.chmod(path, 0o700)
        function(path)
    try:
        shutil.rmtree(root, onerror=remove_readonly)
    except OSError:
        return  # Cleanup is best effort; a retained generation remains safe.


def sweep_runtime_generations():
    # Immutable children receive a concrete lease, not their launcher's cache settings.
    if os.environ.get(_GENERATION_ENV):
        return
    for root in (_runtime_storage_root() / "workers").glob("hermes-kanban-runtime-*"):
        cleanup_runtime_generation(root)


def _prune_runtime_content(current: Path, source: Path):
    # The caller holds the source installation lock; other sources are independent.
    # Worker leases own sealed inodes, so obsolete publications need no live-owner scan.
    for candidate in current.parent.iterdir():
        if candidate == current or candidate.is_symlink() or not candidate.is_dir():
            continue
        if len(candidate.name) != 64 or any(char not in "0123456789abcdef" for char in candidate.name):
            continue
        try:
            manifest = json.loads((candidate / _MANIFEST).read_text(encoding="utf-8-sig"))
            if manifest["identity"]["module_root"] != str(source):
                continue
        except (OSError, ValueError, KeyError, TypeError):
            continue
        _remove_runtime_tree(candidate)


@dataclass(frozen=True)
class RuntimeGeneration:
    root: Path
    command_prefix: list[str]
    env: dict[str, str]
    identity: RuntimeIdentity


def _installed_root_location(root: Path, index: int):
    for prefix, destination in ((Path(sys.prefix).resolve(), "python"), (Path(sys.base_prefix).resolve(), "base-python")):
        if root.is_relative_to(prefix):
            return prefix, destination, str(Path(destination) / root.relative_to(prefix))
    return None, None, f"imports/{index}"


def _installed_resources(roots, mappings):
    """Include installed data/scripts outside site-packages, preserving RECORD paths."""
    for index, root in enumerate(roots):
        prefix, destination, _ = _installed_root_location(root, index)
        if prefix is None or not root.is_dir():
            continue
        for distribution in importlib.metadata.distributions(path=[str(root)]):
            for entry in distribution.files or ():
                path = Path(os.path.abspath(str(distribution.locate_file(entry))))
                if not path.is_file() or not path.is_relative_to(prefix) or path.is_relative_to(root):
                    continue
                if path.name == ".env" or path.name.startswith(".env."):
                    continue
                mappings.setdefault(str(path), str(Path(destination) / path.relative_to(prefix)))


def _generation_roots(source, workspace, profile_home, project_plugins_enabled):
    profiles = _profile_home_paths(profile_home)
    roots = _runtime_import_roots(
        source, profile_home=profile_home, project_plugins_enabled=project_plugins_enabled,
    )
    optional_roots = _optional_plugin_roots(
        workspace, profile_home=profile_home, project_plugins_enabled=project_plugins_enabled,
    )
    for plugins in sorted(optional_roots):
        covered = False
        for root in (source, *roots):
            if plugins == root:
                covered = True
                break
            if plugins.is_relative_to(root) and not _profile_state_exclusions(
                Path(root), profile_homes=profiles, plugin_roots=optional_roots, source=source,
            ):
                covered = True
                break
        if not covered:
            roots.append(plugins)
    return profiles, roots, optional_roots


def _generation_resources(source, profiles, mappings, resource_dirs):
    resources = {}
    for directory, variable in resource_dirs:
        origin = Path(os.environ.get(variable) or source / directory).resolve()
        if origin.is_dir():
            if origin in profiles:
                raise _error(
                    f"runtime resource {variable} cannot capture an entire profile home "
                    f"(origin={json.dumps(str(origin))})"
                )
            if not origin.is_relative_to(source) or any(
                origin.is_relative_to(home) and home.is_relative_to(source)
                for home in profiles
            ):
                mappings.setdefault(str(origin), f"resources/{directory}")
            resources[variable] = str(origin)
    return resources


def _generation_library_env(root):
    env = {_GENERATION_ENV: str(root), "HERMES_DISABLE_LAZY_INSTALLS": "1", "HERMES_LAZY_INSTALL_TARGET": ""}
    library_variable = "PATH" if os.name == "nt" else ("DYLD_LIBRARY_PATH" if sys.platform == "darwin" else "LD_LIBRARY_PATH")
    library_roots = [root / "python"] if os.name == "nt" else [root / "python" / "lib", root / "python" / "lib64"]
    env[library_variable] = os.pathsep.join(map(str, library_roots))
    return env


def _copy_generation_inputs(mappings, fingerprints, staging, source, exclusions):
    for origin, destination in mappings.items():
        if fingerprints[origin] is None:
            continue
        _copy_members(
            Path(origin),
            staging / destination,
            first_party=origin == str(source),
            exclude=exclusions.get(origin, ()),
        )
        copied = (
            (
                name,
                staging / destination / name if name else staging / destination,
            )
            for name, _ in _members(
                Path(origin),
                source=origin == str(source),
                exclude=exclusions.get(origin, ()),
            )
        )
        if _digest_members(copied) != fingerprints[origin]:
            provenance = (
                "source runtime"
                if origin == str(source)
                else _RUNTIME_ROOT_PROVENANCE.get(origin, "runtime input")
            )
            raise _error(
                f"runtime changed while copying {json.dumps(provenance)} "
                f"(origin={json.dumps(origin)}): payload differs; member detail unavailable"
            )


def prepare_runtime_generation(expected_identity, *, workspace=None, profile_home=None, project_plugins_enabled: bool | None = None):
    from hermes_cli.kanban_runtime import RuntimeIdentity, runtime_identity, same_code_identity, _RUNTIME_RESOURCE_ROOTS
    from hermes_cli.venv_sync import completion_pending_path
    expected = expected_identity if isinstance(expected_identity, RuntimeIdentity) else RuntimeIdentity.from_value(expected_identity)
    source = Path(expected.module_root).resolve()
    with installation_mutation_lock(source):
        for marker in (
            source / ".update-incomplete",
            source / ".lazy-refresh-incomplete",
            completion_pending_path(source),
        ):
            if marker.exists():
                raise _error(f"runtime installation needs recovery: {marker.name}")
        current = runtime_identity(source)
        if not same_code_identity(expected, current):
            raise _error("source runtime changed before generation preparation")
        profiles, roots, optional_roots = _generation_roots(source, workspace, profile_home, project_plugins_enabled)
        native_paths, exclusions, executable = _python_runtime_inputs()
        mappings = {**native_paths, str(source): "source"}
        mappings.update((str(root), _installed_root_location(root, index)[2]) for index, root in enumerate(roots))
        _installed_resources(roots, mappings)
        resources = _generation_resources(source, profiles, mappings, _RUNTIME_RESOURCE_ROOTS)
        resource_roots = {Path(origin) for origin in resources.values()}
        # Apply the same boundary after every mapping source, including native
        # layouts, installed RECORD resources, and explicit bundled resources.
        for origin in mappings:
            extra = _profile_state_exclusions(
                Path(origin).resolve(), profile_homes=profiles,
                plugin_roots=optional_roots, source=source, resource_roots=resource_roots,
            )
            if extra:
                exclusions.setdefault(origin, set()).update(extra)
        storage = _runtime_storage_root().resolve()
        for origin in mappings:
            if storage.is_relative_to(Path(origin).resolve()):
                raise _error(
                    f"runtime generation storage {storage} is inside captured root {origin}; "
                    "move the user cache outside runtime source, import, and resource roots"
                )
        optional_origins = {str(root) for root in optional_roots} - native_paths.keys() - {str(source), *resources.values()}
        def fingerprint(origin):
            path = Path(origin)
            if origin in optional_origins:
                try:
                    path.lstat()
                except FileNotFoundError:
                    return None  # Freeze discovery absence, not an empty or mutable directory.
            first_party = origin == str(source)
            exclude = tuple(sorted(exclusions.get(origin, ())))
            provenance = (
                "source runtime"
                if first_party
                else _RUNTIME_ROOT_PROVENANCE.get(origin, "runtime input")
            )
            # Windows ctime is creation time, not reliable evidence of unchanged bytes.
            if sys.platform == "win32":
                return _digest_members(_members(path, source=first_party, exclude=exclude))
            signature = _member_signature(_members(path, source=first_party, exclude=exclude))
            return _validated_origin_digest(
                origin, first_party, exclude, signature, provenance,
            )
        fingerprints = {origin: fingerprint(origin) for origin in mappings}
        dependency_fingerprint = hashlib.sha256(json.dumps(
            {origin: digest for origin, digest in fingerprints.items() if origin != str(source)}, sort_keys=True
        ).encode()).hexdigest()
        cache_key = hashlib.sha256(json.dumps({
            "identity": current.as_dict(), "files": fingerprints, "paths": mappings, "resources": resources,
        }, sort_keys=True).encode()).hexdigest()
        cache_base = storage / "generations"
        worker_base = storage / "workers"
        storage.mkdir(mode=0o700, parents=True, exist_ok=True)
        for directory in (cache_base, worker_base):
            if directory.is_symlink():
                raise _error("runtime storage directories must not be symlinks")
            directory.mkdir(mode=0o700, exist_ok=True)
        cache = cache_base / cache_key
        if not cache.exists():
            staging = Path(tempfile.mkdtemp(prefix=".preparing-", dir=cache_base))
            try:
                _copy_generation_inputs(mappings, fingerprints, staging, source, exclusions)
                shutil.copy2(__file__, staging / "bootstrap.py")
                identity = replace(current, dependency_fingerprint=dependency_fingerprint)
                manifest = {"identity": identity.as_dict(), "paths": mappings, "imports": ["source", *(mappings[str(root)] for root in roots)], "resources": resources, "executable": executable}
                identity = replace(identity, generation=_generation_digest(staging, manifest))
                manifest["identity"] = identity.as_dict()
                _json_write(staging / _MANIFEST, manifest)
                for _, path in _members(staging):
                    if path.is_file():
                        path.chmod(path.stat().st_mode & ~0o222)
                # Publish only a complete copy; concurrent manual changes fail closed.
                for origin, digest in fingerprints.items():
                    if fingerprint(origin) != digest:
                        provenance = (
                            "source runtime"
                            if origin == str(source)
                            else _RUNTIME_ROOT_PROVENANCE.get(origin, "runtime input")
                        )
                        raise _error(
                            f"runtime changed before generation publication: "
                            f"{json.dumps(provenance)} (origin={json.dumps(origin)}): "
                            "payload differs; member detail unavailable"
                        )
                os.replace(staging, cache)
            except BaseException:
                _remove_runtime_tree(staging)
                raise
        manifest_json = (cache / _MANIFEST).read_text(encoding="utf-8-sig")
        manifest = json.loads(manifest_json)
        identity = RuntimeIdentity.from_value(manifest["identity"])
        if _bootstrap_digest(cache) != _validate_published_generation(cache, manifest_json):
            raise _error("published runtime bootstrap is corrupt")
        root = Path(tempfile.mkdtemp(prefix="hermes-kanban-runtime-", dir=worker_base)).resolve()
        try:
            write_runtime_generation_owner(root)
            # Cache files are sealed copies, so sharing their inodes cannot observe an installer write.
            def link_copy(origin, destination):
                try:
                    if os.name == "nt":
                        raise OSError("Windows generation files need independently deletable copies")
                    os.link(origin, destination)
                except OSError:
                    shutil.copy2(origin, destination)
                return destination
            shutil.copytree(cache, root, dirs_exist_ok=True, copy_function=link_copy)
            if any(fingerprint(origin) is not None for origin, digest in fingerprints.items() if digest is None):
                raise _error("optional plugin root appeared before generation publication")
        except BaseException:
            _remove_runtime_tree(root)
            raise
        _prune_runtime_content(cache, source)
        env = _generation_library_env(root)
        for variable, origin in resources.items():
            env[variable] = str(_mapped_path(Path(origin), root, mappings))
        return RuntimeGeneration(root, [str(root / executable), "-I", "-S", str(root / "bootstrap.py")], env, identity)


def _mapped_path(path: Path, root: Path, mappings: dict[str, str]):
    path = Path(os.path.abspath(path))
    # Match captured names before following links added to the mutable installation.
    for resolve in (False, True):
        if resolve:
            path = path.resolve()
        if path.is_relative_to(root):
            return path
        for origin in sorted(mappings, key=len, reverse=True):
            if path.is_relative_to(origin):
                return root / mappings[origin] / path.relative_to(origin)
    if _is_stdlib(path):
        return path
    raise _error(f"import path was not captured in the runtime generation: {path}")


def generation_runtime_path(path):
    raw = os.environ.get(_GENERATION_ENV)
    if not raw:
        return Path(path)
    root = Path(raw).resolve()
    manifest = json.loads((root / _MANIFEST).read_text(encoding="utf-8-sig"))
    return _mapped_path(Path(path), root, manifest["paths"])


def generation_manifest(root=None, *, verify=False):
    root = Path(root or os.environ[_GENERATION_ENV]).resolve()
    manifest = json.loads((root / _MANIFEST).read_text(encoding="utf-8-sig"))
    if verify and _generation_digest(root, manifest) != manifest["identity"]["generation"]:
        raise _error("runtime generation is incomplete or changed")
    return manifest


def _mapped_search_path(entry, root, mappings):
    if not isinstance(entry, str):
        return entry  # PathFinder ignores non-string search entries.
    # Path hooks also own opaque tokens, not just filesystem paths. Keep their
    # exact spelling; any origins/locations they return still cross the fence.
    # Probe current hooks: deleted filesystem roots can retain cached FileFinders.
    if entry and not os.path.exists(entry) and importlib.machinery.PathFinder._path_hooks(entry) is not None:  # ty: ignore[missing-attribute]  # CPython hook probe bypasses stale finder caches
        return entry
    return str(_mapped_path(Path(entry or os.getcwd()), root, mappings))


class _GenerationFinder:
    """Relocate installed editable/.pth finders without importing mutable files."""
    def __init__(self, root, mappings):
        self.root, self.mappings = root, mappings

    def find_spec(self, fullname, path=None, target=None):
        search = path if path is not None else sys.path
        mapped = [_mapped_search_path(entry, self.root, self.mappings) for entry in search]
        if path is None:
            sys.path[:] = mapped
        for finder in tuple(sys.meta_path):
            if finder is self or not hasattr(finder, "find_spec"):
                continue
            # Editable finders probe candidate existence before returning a spec.
            # Relocate their captured install mapping before that mutable lookup.
            module = sys.modules.get(getattr(finder, "__module__", ""))
            editable = getattr(module, "MAPPING", None)
            if isinstance(editable, dict):
                for name in (fullname, fullname.rpartition(".")[0]):
                    if name in editable:
                        editable[name] = str(_mapped_path(Path(editable[name]), self.root, self.mappings))
            spec = finder.find_spec(fullname, mapped if path is not None else None, target)
            if spec is None:
                continue
            if spec.origin in {"built-in", "frozen"}:
                return spec
            locations = spec.submodule_search_locations
            if locations is not None:
                locations = [_mapped_search_path(entry, self.root, self.mappings) for entry in locations]
            if spec.origin:
                origin = _mapped_path(Path(spec.origin), self.root, self.mappings)
                if str(origin) != spec.origin:
                    return importlib.util.spec_from_file_location(
                        fullname, origin, submodule_search_locations=locations,
                    )
            spec.submodule_search_locations = locations
            return spec
        return None


class _GenerationMetaPath(list):
    def insert(self, index, finder):
        # Installed .pth hooks may prepend their finder; preserve its priority
        # behind the relocation fence, not ahead of it.
        super().insert(max(1, index if index >= 0 else len(self) + index), finder)


def _activation_pin(nonce, db, board_file):
    # argv carries a commitment, never the private pipe nonce or a caller-selected board.
    return hashlib.sha256(json.dumps([nonce, db, list(board_file)]).encode()).hexdigest()


def _managed_activation(actual, attempt_id, pin):
    import signal
    from contextlib import closing
    from hermes_cli import worker_startup

    limit = 4 * 1024 * 1024  # managed_worker.MAX_FRAME, without importing the worker before release
    signal.signal(signal.SIGALRM, signal.SIG_DFL)  # windows-footgun: ok — Linux-only managed activation
    signal.alarm(60)  # Also bounds a partial line from a stalled owner.
    try:
        line = sys.stdin.buffer.readline(limit + 1)
    finally:
        signal.alarm(0)
    if len(line) > limit or not line.endswith(b"\n"):
        raise ValueError("invalid activation frame")
    packet = json.loads(line)
    if set(packet) != {"nonce", "grant", "bootstrap", "reservation"}:
        raise ValueError("invalid activation frame")
    grant, frame, reserved = packet["grant"], packet["bootstrap"], packet["reservation"]
    db = grant["worker_context"]["db_path"]
    if _activation_pin(packet["nonce"], db, reserved["board_file"]) != pin:
        raise ValueError("invalid activation pin")
    info = Path(db).stat()
    if reserved["board_file"] != [info.st_dev, info.st_ino]:
        raise ValueError("invalid activation board")
    digest = hashlib.sha256(line).hexdigest()
    with closing(worker_startup._open_board(db)) as conn:
        row = conn.execute(
            "SELECT json_extract(metadata,'$.dispatch_activation') FROM task_runs WHERE id=? AND task_id=?",
            (grant["run_id"], grant["worker_context"]["task_id"])).fetchone()
        if not row or row[0] != digest:
            raise ValueError("uncommitted activation")
        scope = frame["scope"]
        if (grant["runtime_identity"] != actual.as_dict() or grant["preparation_id"] != attempt_id
                or grant.get("worker_execution") is None or reserved["profile_id"] != frame["home"]
                or any(scope[k] != reserved[k] for k in ("pid", "birth", "generation", "epoch", "execution_id", "session_id", "profile_id"))):
            raise ValueError("invalid activation scope")
        worker_startup._retain_worker_grant(grant, actual, dispatch=(json.dumps(reserved), digest))
        worker_startup._read_startup(conn, worker_startup._retained_grant())
    return frame


def _bootstrap():
    root = Path(__file__).resolve().parent
    # Adopt only an allocated lease at our script root, not an env-supplied path.
    # A rejected bootstrap must not leave its lease owned by the live dispatcher.
    if root.parent.name == "workers" and root.name.startswith("hermes-kanban-runtime-") and (root / _OWNER).is_file():
        _json_write(root / _OWNER, {"pid": os.getpid()})
    if Path(os.environ.get(_GENERATION_ENV, "")).resolve() != root:
        raise RuntimeError("runtime generation bootstrap path mismatch")
    if not Path(sys.prefix).resolve().is_relative_to(root / "python"):
        raise RuntimeError("generation interpreter did not select its copied standard library")
    # No Hermes or third-party code has been imported by -I -S at this point.
    manifest = json.loads((root / _MANIFEST).read_text(encoding="utf-8-sig"))
    if _generation_digest(root, manifest) != manifest["identity"]["generation"]:
        raise RuntimeError("runtime generation is incomplete or changed")
    sys.dont_write_bytecode = True
    stdlib = [entry for entry in sys.path if _is_stdlib(Path(entry)) or Path(entry).name == f"python{sys.version_info.major}{sys.version_info.minor}.zip"]
    sealed_imports = [str(root / entry) for entry in manifest["imports"]]
    # The absent stdlib zip is part of Python's standard search path, not an install root.
    mappings = dict(manifest["paths"])
    mappings.update((entry, entry) for entry in stdlib)
    sys.meta_path = _GenerationMetaPath([_GenerationFinder(root, mappings), *sys.meta_path])
    managed = None
    if sys.argv[1:2] == ["--kanban-managed-executor"]:
        if sys.platform != "linux" or len(sys.argv) != 4 or uuid.UUID(hex=sys.argv[2]).hex != sys.argv[2]:
            raise RuntimeError("invalid managed executor attempt")
        sys.path[:] = stdlib + sealed_imports[:1]
        from hermes_cli.kanban_runtime import assert_runtime_import_root
        actual = assert_runtime_import_root(expected=manifest["identity"])
        write_runtime_generation_owner(root, pid=actual.pid, start_time=actual.start_time)
        # Same Linux birth clock as worker_birth; no psutil/site import to send the managed hello.
        print(json.dumps(dict(type="hello", phase="pre_import", ready=True, pid=actual.pid,
                              birth=actual.start_time / os.sysconf("SC_CLK_TCK"), ancestors=[os.getppid()],
                              preparation_id=sys.argv[2], runtime_identity=actual.as_dict())), flush=True)
        try:
            managed = _managed_activation(actual, sys.argv[2], sys.argv[3])
        except Exception:  # health: allow BLE001 -- reject every activation failure without disclosing grant contents
            raise SystemExit("kanban_executor_grant_unavailable") from None
        stream = io.FileIO(os.dup(sys.stdout.fileno()), "wb")
        os.dup2(sys.stderr.fileno(), sys.stdout.fileno())  # .pth output is never a protocol frame.
        os.environ["HERMES_HOME"] = managed["home"]
    elif os.environ.get("HERMES_KANBAN_BOOTSTRAP_PATH") or os.environ.get("HERMES_KANBAN_RUNTIME_FENCE"):  # health: allow HX002 -- pre-import executor grant handshake
        # Executable .pth files are startup code just as much as the CLI is.
        # Do not let a captured package shadow the stdlib used for attestation.
        # Linux proves process birth via procfs; other platforms also need the sealed psutil.
        sys.path[:] = stdlib + (sealed_imports[:1] if sys.platform.startswith("linux") else sealed_imports)
        from hermes_cli.kanban_runtime import worker_bootstrap_from_env
        if worker_bootstrap_from_env() is None:
            raise RuntimeError("worker bootstrap environment is incomplete")
    sys.path[:] = sealed_imports + stdlib
    write_runtime_generation_owner(root)
    import site
    for entry in manifest["imports"][1:]:
        if (root / entry).is_dir():
            site.addsitedir(str(root / entry))
    sys.path[:] = [_mapped_search_path(entry, root, mappings) for entry in sys.path]
    if managed is not None:
        if assert_runtime_import_root(expected=actual) != actual:
            raise SystemExit("invalid post-import runtime")
        os.environ["HERMES_KANBAN_RUNTIME_GRANTED"] = "1"  # health: allow HX002 -- pre-import executor grant handshake
        from agent.managed_worker import _run_framed
        raise SystemExit(_run_framed(stream, managed))
    import runpy
    runpy.run_module("hermes_cli.main", run_name="__main__")


if __name__ == "__main__":
    _bootstrap()
