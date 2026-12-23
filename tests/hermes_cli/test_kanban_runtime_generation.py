"""Observable generation boundaries; all mutations target synthetic installations."""
from concurrent.futures import ThreadPoolExecutor, TimeoutError
import importlib.util
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import threading

import pytest

from hermes_cli import kanban_runtime as runtime
from hermes_cli import kanban_runtime_generation as generation


REPOSITORY = Path(__file__).resolve().parents[2]


def _write(path, content):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content, encoding="utf-8")


def _stamp(root, version, **fields):
    _write(root / "install-stamp.json", json.dumps({
        "commit": "a" * 40, "baseVersion": version, "source": "ci",
        "updateMechanism": "external", **fields,
    }))


def _install_profile_readers(source):
    for relative in (
        "providers/__init__.py", "providers/base.py", "providers/model.py",
        "providers/plugin_reload.py", "agent/safe_worker_policy.py", "hermes_scope.py",
        "hermes_constants.py", "hermes_dir_acl.py", "hermes_yaml.py",
        "hermes_cli/plugin_identity.py", "hermes_cli/home_data_layout.py", "pm/filesystem.py",
        "registration_lifecycle.py", "hermes_cli/plugins_loader.py",
        "hermes_cli/plugins_discovery.py", "hermes_cli/plugins_manifest.py",
        "hermes_cli/plugins_state.py", "hermes_cli/plugin_capabilities.py",
        "hermes_cli/relay_plugin_cutover.py",
    ):
        destination = source / relative
        destination.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(REPOSITORY / relative, destination)
    shutil.copytree(REPOSITORY / "utils", source / "utils",
                    ignore=shutil.ignore_patterns("__pycache__", "*.pyc"))
    for name in ("ruamel.yaml", "dotenv"):
        spec = importlib.util.find_spec(name)
        destination = source.parent / "site-packages" / name.replace(".", "/")
        destination.parent.mkdir(parents=True, exist_ok=True)
        shutil.copytree(Path(spec.origin).parent, destination, dirs_exist_ok=True)
    # The synthetic provider is enabled and not recalled; discovery and snapshot loading stay real.
    _write(source / "hermes_cli" / "plugins.py", "def _get_disabled_plugins(): return set()\n")
    _write(source / "hermes_cli" / "plugins_cmd_catalog.py",
           "def installed_plugin_removal(name, plugin_dir): return None\n")


def _install_memory_loaders(source):
    """Real discovery/bootstrap modules in the small, offline runtime fixture."""
    for relative in (
        "plugins/__init__.py", "plugins/plugin_loader.py",
        "plugins/memory/__init__.py", "plugins/memory/config_schema.py",
        "agent/memory_provider.py", "agent/secret_scope.py",
        "hermes_cli/env_loader.py", "hermes_cli/_early_recovery.py",
        "hermes_cli/memory_provider_migration.py", "hermes_cli/dotenv_parser.py",
        "hermes_cli/profile_env.py", "hermes_cli/profiles_run_elsewhere.py",
        "hermes_cli/config_inspection.py", "hermes_cli/config_env_refs.py",
        "hermes_cli/config_backend.py", "hermes_cli/config_backend_selection.py",
        "hermes_cli/_startup_fast.py", "hermes_cli/platforms.py",
        "hermes_cli/managed_scope.py", "hermes_cli/stale_modules.py",
        "pm/plugins_state.py", "pm/plugin_declarations.py",
        "pm/environments.py",
    ):
        destination = source / relative
        destination.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(REPOSITORY / relative, destination)
    for package in ("hermes_platform", "hermes_cli/left_core_migration"):
        shutil.copytree(REPOSITORY / package, source / package,
                        ignore=shutil.ignore_patterns("__pycache__", "*.pyc"))
    _write(source / "agent" / "__init__.py", "")
    # Only profile config I/O is synthetic; plugin discovery, imports, schemas,
    # resources and dotenv all execute their production implementations.
    _write(source / "hermes_cli" / "config.py", """
import hermes_yaml as yaml
from hermes_constants import get_hermes_home
def load_config():
    path = get_hermes_home() / 'config.yaml'
    return yaml.safe_load(path.read_text()) if path.is_file() else {}
load_config_readonly = load_config
def cfg_get(config, section, key):
    return config.get(section, {}).get(key)
""")


def _write_memory_provider(plugin, label):
    _write(plugin / "__init__.py", f"""
from agent.memory_provider import MemoryProvider
from hermes_constants import get_hermes_home
from .helper import resource
class Provider(MemoryProvider):
    name = {plugin.name!r}
    def is_available(self): return True
    def initialize(self, *args, **kwargs): pass
    def get_tool_schemas(self): return []
    def system_prompt_block(self): return {label!r} + ':' + resource()
    def prefetch(self, query, **kwargs):
        return (get_hermes_home() / 'memory-state.txt').read_text()
def register(ctx):
    ctx.register_memory_provider(Provider())
""")
    _write(plugin / "helper.py", """
from pathlib import Path
def resource(): return Path(__file__).with_name('resource.txt').read_text()
""")
    _write(plugin / "resource.txt", label + " resource")
    _write(plugin / "plugin.yaml", "description: " + label + " memory\n")
    _write(plugin / "cli.py", """
from .helper import resource
def register_cli(parser):
    parser.set_defaults(memory_resource=resource())
""")
    _write(plugin / "config_schema.py", f"""
from pathlib import Path
from plugins.memory.config_schema import ProviderConfigSchema
CONFIG_SCHEMA = ProviderConfigSchema(
    name={plugin.name!r}, label=Path(__file__).with_name('resource.txt').read_text(),
)
""")

@pytest.fixture
def runtime_storage(tmp_path, monkeypatch):
    with tempfile.TemporaryDirectory(prefix="runtime-storage-", dir=tmp_path) as raw:
        storage = Path(raw)
        monkeypatch.setattr(generation, "_runtime_storage_root", lambda: storage)
        yield storage


@pytest.fixture
def installation(tmp_path, monkeypatch, runtime_storage):
    source = tmp_path / "checkout"
    dependencies = tmp_path / "site-packages"
    plugins = tmp_path / "home" / "plugins"
    external = tmp_path / "external"
    native_probe = tmp_path / "native_probe.py"
    for name in ("kanban_runtime.py", "kanban_runtime_generation.py",
                 "plugin_isolation.py", "worker_startup.py", "_startup_fast.py"):
        destination = source / "hermes_cli" / name
        destination.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(REPOSITORY / "hermes_cli" / name, destination)
    _install_profile_readers(source)
    _write(source / "hermes_cli" / "__init__.py", '__version__ = "fixture"\n')
    _write(source / "hermes_cli" / "config.py", """
import json
from hermes_constants import get_hermes_home
def load_config_readonly():
    path = get_hermes_home() / 'config.yaml'
    return json.loads(path.read_text()) if path.is_file() else {}
def cfg_get(config, section, key):
    return config.get(section, {}).get(key)
""")
    _write(source / "early.py", "VALUE = 'old'\n")
    _write(source / "late.py", "VALUE = 'old'\n")
    _write(dependencies / "startup_sdk.py", "VALUE = 'old'\n")
    _write(dependencies / "unseeded_sdk" / "__init__.py", "")
    _write(dependencies / "unseeded_sdk" / "selected.py", "VALUE = 'old'\n")
    (dependencies / "unseeded_sdk" / "data.bin").write_bytes(b"old\x00bytes")
    _write(dependencies / "unseeded_sdk-1.0.dist-info" / "METADATA", "Metadata-Version: 2.1\nName: unseeded-sdk\nVersion: 1.0\n")
    # Deliberately incomplete RECORD: provisioning must not select an import closure.
    _write(dependencies / "unseeded_sdk-1.0.dist-info" / "RECORD", "unseeded_sdk/__init__.py,,\n")
    _write(external / "external_plugin" / "__init__.py", "from pathlib import Path\ndef value(): return Path(__file__).with_name('resource.txt').read_text()\n")
    _write(external / "external_plugin" / "resource.txt", "old")
    _write(external / "implementation.py", "VALUE = 'old'\n")
    _write(dependencies / "editable_hook.py", f"""
import importlib.util
from pathlib import Path
import sys
MAPPING = {{'editable_plugin': {str(external / 'implementation')!r}}}
class Finder:
    def find_spec(self, fullname, path=None, target=None):
        if fullname in MAPPING:
            candidate = Path(MAPPING[fullname]).with_suffix('.py')
            if candidate.is_file():
                return importlib.util.spec_from_file_location(fullname, candidate)
sys.meta_path.insert(0, Finder())
""")
    _write(dependencies / "external.pth", str(external) + "\nimport external_plugin\nimport editable_hook\n")
    _write(plugins / "model-providers" / "fixture" / "__init__.py", """
from pathlib import Path
from providers import register_provider
from providers.base import ProviderProfile
class Fixture(ProviderProfile):
    def resolve_aux_model(self, *, vision=False):
        return Path(__file__).with_name('resource.txt').read_text()
register_provider(Fixture(name='generation-fixture'))
""")
    _write(plugins / "model-providers" / "fixture" / "resource.txt", "old")
    _write(native_probe, "VALUE = 'old'\n")
    _write(source / "hermes_cli" / "main.py", """
import importlib
import importlib.metadata
import importlib.resources
import json
import os
from pathlib import Path
import sys
import early
import startup_sdk
from hermes_cli.kanban_runtime import runtime_identity, assert_runtime_import_root
print(json.dumps({'source': early.VALUE, 'dependency': startup_sdk.VALUE}), flush=True)
name = sys.stdin.readline().strip()
late = importlib.import_module('late')
sdk = importlib.import_module(name)
import external_plugin
import editable_plugin
import native_probe
import providers
profile = providers.get_provider_profile('generation-fixture')
assert_runtime_import_root()
print(json.dumps({
    'dynamic': sdk.VALUE,
    'late': late.VALUE,
    'resource': importlib.resources.files('unseeded_sdk').joinpath('data.bin').read_bytes().hex(),
    'metadata': importlib.metadata.version('unseeded-sdk'),
    'external': external_plugin.value(),
    'editable': editable_plugin.VALUE,
    'provider': profile.resolve_aux_model(),
    'native': native_probe.VALUE,
    'prefix': sys.prefix,
    'stdlib': json.__file__,
    'identity': runtime_identity().as_dict(),
}), flush=True)
""")
    monkeypatch.setenv("HERMES_HOME", str(plugins.parent))
    monkeypatch.delenv("HERMES_KANBAN_RUNTIME_GENERATION", raising=False)
    monkeypatch.delenv("HERMES_ENABLE_PROJECT_PLUGINS", raising=False)
    monkeypatch.delenv("HERMES_KANBAN_BOOTSTRAP_PATH", raising=False)
    for _, variable in runtime._RUNTIME_RESOURCE_ROOTS:
        monkeypatch.delenv(variable, raising=False)
    monkeypatch.setattr(
        generation, "_runtime_import_roots",
        lambda root, *, profile_home=None, project_plugins_enabled=None: [dependencies, external],
    )
    native_inputs = generation._python_runtime_inputs
    def native_with_probe():
        paths, excluded, executable = native_inputs()
        original_stdlib = generation._stdlib_roots()[0]
        origin = next(origin for origin in sorted(paths, key=len, reverse=True) if original_stdlib.is_relative_to(origin))
        stdlib = Path(paths[origin]) / original_stdlib.relative_to(origin)
        paths[str(native_probe)] = str(Path(stdlib) / "native_probe.py")
        return paths, excluded, executable
    monkeypatch.setattr(generation, "_python_runtime_inputs", native_with_probe)
    def prepare(*, profile_home=None, project_plugins_enabled=None):
        return generation.prepare_runtime_generation(
            runtime.runtime_identity(source), profile_home=profile_home,
            project_plugins_enabled=project_plugins_enabled,
        )
    return source, dependencies, plugins, external, native_probe, prepare


def _launch(prepared, *, env=None):
    return subprocess.Popen(
        prepared.command_prefix, env={**os.environ, **prepared.env, **(env or {})},
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
    )


def _finish(process):
    output, error = process.communicate("unseeded_sdk.selected\n", timeout=60)
    assert process.returncode == 0, error
    return json.loads(output.splitlines()[-1])


@pytest.mark.platforms("posix")
@pytest.mark.parametrize("linked_root", [False, True])
def test_runtime_walk_materializes_aliases_but_rejects_ancestor_cycles(tmp_path, linked_root):
    source = tmp_path / "source"
    source.mkdir()
    external = tmp_path / "external"
    payload = external / "nested" / "data.bin"
    _write(payload, "captured resource")
    for name in ("first", "second"):
        (source / name).symlink_to(external, target_is_directory=True)
    if linked_root:
        alias = tmp_path / "source-alias"
        alias.symlink_to(source, target_is_directory=True)
        source = alias

    destination = tmp_path / "sealed"
    generation._copy_members(source, destination)
    assert generation._payload_digest(destination) == generation._payload_digest(source)
    for name in ("first", "second"):
        copied = destination / name / "nested" / "data.bin"
        assert copied.read_text() == "captured resource"
        assert not (destination / name).is_symlink()
        assert not copied.samefile(payload)

    (external / "nested" / "back").symlink_to(source, target_is_directory=True)
    with pytest.raises(runtime.RuntimeIdentityError, match="cyclic runtime directory"):
        list(generation._members(source))


def test_runtime_version_uses_only_the_requested_worktrees_provenance(tmp_path, monkeypatch):
    repo = tmp_path / "home" / "hermes-agent"
    linked = tmp_path / "linked"
    init = Path("hermes_cli/__init__.py")
    (repo / init.parent).mkdir(parents=True)
    shutil.copyfile(REPOSITORY / init, repo / init)
    _write(repo / "pyproject.toml", '[project]\nname = "hermes-agent"\nversion = "0.19.1"\n')
    env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
    env.update(GIT_CONFIG_GLOBAL=os.devnull, GIT_CONFIG_NOSYSTEM="1")

    def git(*args):
        return subprocess.run(
            ["git", "-c", "user.name=t", "-c", "user.email=t@example.invalid", *args],
            cwd=repo, env=env, capture_output=True, check=True, text=True,
        ).stdout.strip()

    git("init", "-q")
    git("add", init.as_posix(), "pyproject.toml")
    git("commit", "-qm", "tagless")
    git("worktree", "add", "--detach", str(linked), "HEAD")
    git("commit", "--allow-empty", "-qm", "release")
    git("tag", "v2.3.4")
    git("commit", "--allow-empty", "-qm", "past the release")
    monkeypatch.setenv("HERMES_HOME", str(repo.parent))
    monkeypatch.setenv("HERMES_INSTALL_ROOT", str(repo))
    monkeypatch.setenv("GIT_DIR", str(repo / ".git"))
    assert runtime._version(repo) == "2.3.4"  # Base, not distance, SHA or lazy 0.0.0.
    _stamp(repo, "3.4.5", commit=git("rev-parse", "HEAD"), displayVersion="3.4.5+7")
    assert runtime._version(repo) == "3.4.5"
    assert runtime._version(linked) == "unknown"
    git("tag", "v2026.1.1", "HEAD~2")
    assert runtime._version(linked) == "0.19.1"
    git("tag", "v0.0.0", "HEAD~2")
    assert runtime._version(linked) == "0.0.0"  # Proven release, not the package placeholder.
    git("tag", "v1.2.3", "HEAD~2")
    assert runtime._version(linked) == "1.2.3"
    _stamp(linked, "3.4.5", source="git", commit=git("rev-parse", "HEAD"))
    assert runtime._version(linked) == "1.2.3"  # Stale stamp on disk.

    nested = repo / "unpacked"
    (nested / init.parent).mkdir(parents=True)
    shutil.copyfile(repo / init, nested / init)
    assert runtime._version(nested) == runtime._git_sha(nested) == "unknown"
    shutil.copyfile(linked / ".git", nested / ".git")
    assert runtime._version(nested) == "unknown"  # Borrowed gitfile with a foreign backlink.


@pytest.mark.parametrize(("base", "fields"), [
    ("0.0.0", {}), ("unknown", {"displayVersion": "git.aaaaaaa"}), ("a" * 40, {}),
    ("1.2.3", {"commit": "0" * 40}), ("1.2.3", {"updateMechanism": None}),
    ("1.2.3", {"payload": "light"}),
])
def test_runtime_version_without_release_evidence_stays_unknown(tmp_path, base, fields):
    _write(tmp_path / "hermes_cli/__init__.py",
           '# __version__ = "9.9.9"\n__version__: str = "0.0.0"\nraise AssertionError("imported")\n')
    _write(tmp_path / "pyproject.toml", '[project]\nname = "hermes-agent"\nversion = "0.0.0"\n')
    _stamp(tmp_path, base, **fields)
    assert runtime._version(tmp_path) == "unknown"


def test_referenced_package_stamp_requires_a_manifest_bound_to_its_code(tmp_path, monkeypatch):
    code = tmp_path / "site-packages"
    _write(code / "hermes_cli/__init__.py", "__version__: str\n")
    out = tmp_path / "out"
    wrapper_root = out / "share/hermes-agent"
    _stamp(wrapper_root, "4.3.2", distribution="nix", source="nix", displayVersion="4.3.2+1")
    monkeypatch.setattr("pm.paths.repo_root", lambda: code)
    monkeypatch.setenv("HERMES_INSTALL_ROOT", str(wrapper_root))
    monkeypatch.setattr(subprocess, "Popen", lambda *a, **kw: pytest.fail("packaged read spawned a process"))
    assert runtime._version(code) == "unknown"
    manifest = {"repo": "share/hermes-agent", "runtime": {"repoDir": str(tmp_path / "other")}}
    _write(out / "manifest.json", json.dumps(manifest))
    assert runtime._version(code) == "unknown"
    manifest["runtime"]["repoDir"] = str(code)
    _write(out / "manifest.json", json.dumps(manifest))
    assert runtime._version(code) == "4.3.2"


def test_deployment_identity_ignores_install_artifacts_but_detects_runtime_changes(
    tmp_path, monkeypatch, runtime_storage,
):
    for _, variable in runtime._RUNTIME_RESOURCE_ROOTS:
        monkeypatch.delenv(variable, raising=False)
    monkeypatch.delenv("HERMES_KANBAN_RUNTIME_GENERATION", raising=False)
    source = tmp_path / "source"
    worktree = tmp_path / "worktree"
    installed = tmp_path / "installed"
    contents = {
        # Python modules and package data selected by setup.py/pyproject.toml.
        "hermes_cli/__init__.py": '__version__ = "fixture"\n',
        "hermes_cli/runtime.py": "VALUE = 'runtime package'\n",
        "hermes_cli/scripts/__init__.py": "",
        "hermes_cli/scripts/bridge.py": "VALUE = 'executable script'\n",
        "hermes_cli/observability/schemas/schema.json": "{\"type\": \"object\"}\n",
        "hermes_cli/data/catalog.json": "{\"name\": \"catalog\"}\n",
        "hermes_cli/data/source-only.txt": "not package data\n",
        "hermes_cli/local_runtime/catalog.json": "{\"name\": \"runtime\"}\n",
        "hermes_cli/local_runtime/source-only.txt": "not package data\n",
        "agent/__init__.py": "",
        "agent/runtime.py": "VALUE = 'agent package'\n",
        "tools/__init__.py": "",
        "terminal_backends/local.py": "ISOLATED = True\n",
        "approval/__init__.py": "ENABLED = True\n",
        "pm/lock.json": "{}\n",
        "tools/kanban_tools.py": "VALUE = 'tool'\n",
        "gateway/__init__.py": "",
        "gateway/runtime.py": "VALUE = 'gateway package'\n",
        "gateway/assets/status_phrases.yaml": "working: Working\n",
        "gateway/source-only.txt": "not package data\n",
        "plugins/__init__.py": "",
        "plugins/sample/__init__.py": "VALUE = 'plugin package'\n",
        "plugins/sample/plugin.py": "VALUE = 'plugin code'\n",
        "plugins/sample/plugin.yaml": "name: sample\n",
        "plugins/sample/source-only.txt": "bundled resource only\n",
        # setup.py exposes root Python modules, but not setup.py itself.
        "run_agent.py": "VALUE = 'runtime'\n",
        "hermes_state.py": "VALUE = 'state'\n",
        "fixture_native.so": "native extension bytes\n",
        # Nix places these outside the Python installation and sets overrides.
        "skills/review/SKILL.md": "Review the candidate.\n",
        "locales/en.yaml": "ready: Ready\n",
    }
    source_only = {
        # These are checkout/build metadata omitted by supported packaging.
        "setup.py": "from setuptools import setup\n",
        "pyproject.toml": '[project]\nname = "fixture"\n',
        "uv.lock": "version = 1\n",
        "package.json": "{}\n",
        "package-lock.json": "{}\n",
        "compat_manifest.json": "{}\n",
        "cli-config.yaml.example": "example: true\n",
        # Undeclared namespace/package trees and native build inputs are not
        # part of the packaged Python runtime.
        "fixture_package/__init__.py": "VALUE = 'package'\n",
        "fixture_package/build/handler.py": "VALUE = 'build module'\n",
        "fixture_package/dist/handler.py": "VALUE = 'dist module'\n",
        "namespace_package/nested/worker.py": "VALUE = 'namespace'\n",
        "namespace_package/nested/data.bin": "namespace package data\n",
        "native_namespace/tokenizer.so": "namespace native extension bytes\n",
        "native_namespace/data.bin": "native package data\n",
        "apps/desktop/scripts/perf/gateway_attach_bench.py": "VALUE = 'perf tool'\n",
        "website/scripts/generate-llms-txt.py": "VALUE = 'docs tool'\n",
        "native/fts5_cjk/fts5_cjk.c": "int tokenizer(void) { return 1; }\n",
    }
    for name, content in {**contents, **source_only}.items():
        _write(source / name, content)
    shutil.copytree(source, worktree)

    # A packaged install contains only discovered modules and declared data;
    # bundled resources are supplied by the wrapper below, not copied from
    # the checkout wholesale.
    packaged_files = (
        "hermes_cli/__init__.py",
        "hermes_cli/runtime.py",
        "hermes_cli/scripts/__init__.py",
        "hermes_cli/scripts/bridge.py",
        "hermes_cli/observability/schemas/schema.json",
        "hermes_cli/data/catalog.json",
        "hermes_cli/local_runtime/catalog.json",
        "agent/__init__.py",
        "agent/runtime.py",
        "tools/__init__.py",
        "tools/kanban_tools.py",
        "terminal_backends/local.py",
        "approval/__init__.py",
        "pm/lock.json",
        "gateway/__init__.py",
        "gateway/runtime.py",
        "gateway/assets/status_phrases.yaml",
        "plugins/__init__.py",
        "plugins/sample/__init__.py",
        "plugins/sample/plugin.py",
        "plugins/sample/plugin.yaml",
        "run_agent.py",
        "hermes_state.py",
        "fixture_native.so",
    )
    for name in packaged_files:
        _write(installed / name, contents[name])
    # A real wheel inventory makes root-module selection use RECORD rather
    # than treating unrelated root files as package code.
    dist_info = installed / "hermes_agent-0.21.0.dist-info"
    _write(
        dist_info / "METADATA",
        "Metadata-Version: 2.3\nName: hermes-agent\nVersion: 0.21.0\n",
    )
    _write(
        dist_info / "WHEEL",
        "Wheel-Version: 1.0\nGenerator: fixture\nRoot-Is-Purelib: true\nTag: py3-none-any\n",
    )
    root_records = [name for name in packaged_files if "/" not in name]
    _write(dist_info / "RECORD", "".join(f"{name},,\n" for name in root_records))

    sha = "a" * 40
    _write(source / ".git" / "HEAD", sha)
    git_dir = tmp_path / "git-metadata" / "worktrees" / "fixture"
    _write(git_dir / "HEAD", sha)
    _write(worktree / ".git", f"gitdir: {git_dir}\n")
    _write(worktree / "test_durations.json", '{"test_fixture": 1.0}\n')
    # Real desktop output paths must not become runtime data merely because
    # apps/ also contains Python performance tooling.
    for name in (
        "apps/desktop/build/electron-types/desktop/tsconfig.electron.tsbuildinfo",
        "apps/desktop/tsconfig.e2e.tsbuildinfo",
        "website/build/index.html",
    ):
        _write(source / name, "frontend build artifact\n")
    for name in (
        ".install_method", "node_modules/package/index.js",
        "build/lib/hermes_cli/main.py", "hermes_agent.egg-info/PKG-INFO",
        "hermes_cli/web_dist/index.html", "hermes_cli/tui_dist/index.js",
        "hermes_cli/__pycache__/main.pyc",
        "plugins/sample/node_modules/package/index.js", ".pytest_cache/results",
        "dist/package.py", "venv/pyvenv.cfg", "venv/lib/package.py",
        "tests/test_generated_fixture.py",
    ):
        _write(installed / name, "installation artifact\n")
    _write(installed / "unrelated_dependency.py", "VALUE = 'not owned by Hermes'\n")

    packaged_resources = {}
    for directory, variable in (
        ("skills", "HERMES_BUNDLED_SKILLS"),
        ("locales", "HERMES_BUNDLED_LOCALES"),
        ("plugins", "HERMES_BUNDLED_PLUGINS"),
    ):
        relocated = tmp_path / f"packaged-{directory}"
        shutil.copytree(source / directory, relocated)
        packaged_resources[variable] = relocated

    expected = runtime.runtime_identity(source)
    assert expected.version == "fixture"
    for variable, relocated in packaged_resources.items():
        monkeypatch.setenv(variable, str(relocated))
    for root in (worktree, installed):
        actual = runtime.runtime_identity(root)
        assert (actual.protocol, actual.version, actual.fingerprint) == (
            expected.protocol, expected.version, expected.fingerprint,
        )
        # Deployment comparability must not relax the worker's root-bound fence.
        assert not runtime.same_code_identity(expected, actual)

    for name in packaged_files:
        original = contents[name]
        _write(installed / name, original + "# changed\n")
        assert runtime.runtime_identity(installed).fingerprint != expected.fingerprint, name
        _write(installed / name, original)

    # Relocated wrapper resources remain part of deployment identity.
    relocated_skills = packaged_resources["HERMES_BUNDLED_SKILLS"]
    _write(relocated_skills / "review" / "SKILL.md", "Different review policy.\n")
    assert runtime.runtime_identity(installed).fingerprint != expected.fingerprint


@pytest.mark.parametrize("override_kind", ["unset", "empty", "missing", "file"])
def test_deployment_identity_tracks_loader_fallback_for_bundled_locales(
    tmp_path, monkeypatch, override_kind,
):
    root = tmp_path / "installation"
    _write(root / "hermes_cli" / "__init__.py", '__version__ = "fixture"\n')
    startup = root / "hermes_cli" / "_startup_fast.py"
    shutil.copy2(REPOSITORY / "hermes_cli" / startup.name, startup)
    locale = root / "locales" / "en.yaml"
    _write(locale, "ready: Ready\n")

    from agent import i18n
    from hermes_cli import _startup_fast

    monkeypatch.setattr(_startup_fast, "__file__", str(startup))
    monkeypatch.delenv("HERMES_BUNDLED_LOCALES", raising=False)
    if override_kind == "empty":
        monkeypatch.setenv("HERMES_BUNDLED_LOCALES", "")
    elif override_kind == "missing":
        monkeypatch.setenv("HERMES_BUNDLED_LOCALES", str(tmp_path / "does-not-exist"))
    elif override_kind == "file":
        invalid = tmp_path / "not-a-directory"
        invalid.write_text("not a directory\n", encoding="utf-8")
        monkeypatch.setenv("HERMES_BUNDLED_LOCALES", str(invalid))

    i18n.reset_language_cache()
    try:
        # Derive the fallback from the production loader, rather than
        # duplicating its path-selection rule in this regression.
        assert i18n._locales_dir() == locale.parent
        assert i18n.t("ready", lang="en") == "Ready"
        before = runtime._fingerprint(root)
        locale.write_text("ready: Changed\n", encoding="utf-8")
        i18n.reset_language_cache()
        assert i18n.t("ready", lang="en") == "Changed"
        assert runtime._fingerprint(root) != before
    finally:
        i18n.reset_language_cache()


def test_cold_generation_preserves_dynamic_imports_plugins_and_native_runtime(installation):
    source, dependencies, plugins, external, native_probe, prepare = installation
    _stamp(source, "1.2.3")
    prepared = prepare()
    child = _launch(prepared)
    try:
        assert json.loads(child.stdout.readline()) == {"source": "old", "dependency": "old"}
        _stamp(source, "1.2.4")
        # In-place writes, not rename-only installers: shared source inodes would leak.
        for path in (source / "early.py", source / "late.py", dependencies / "startup_sdk.py", dependencies / "unseeded_sdk" / "selected.py", native_probe, external / "implementation.py"):
            path.write_text("VALUE = 'new'\n", encoding="utf-8")
        (dependencies / "unseeded_sdk" / "data.bin").write_bytes(b"new\x00bytes")
        (external / "external_plugin" / "resource.txt").write_text("new", encoding="utf-8")
        (plugins / "model-providers" / "fixture" / "resource.txt").write_text("new", encoding="utf-8")
        old = _finish(child)
    finally:
        if child.poll() is None:
            child.kill()
            child.wait()
    assert {key: old[key] for key in ("dynamic", "late", "external", "editable", "provider", "native")} == dict.fromkeys(("dynamic", "late", "external", "editable", "provider", "native"), "old")
    assert old["resource"] == b"old\x00bytes".hex()
    assert old["metadata"] == "1.0"
    assert Path(old["prefix"]).is_relative_to(prepared.root / "python")
    assert Path(old["stdlib"]).is_relative_to(prepared.root / "python")
    assert runtime.same_code_identity(prepared.identity, old["identity"])
    assert old["identity"]["version"] == "1.2.3"
    following = prepare()
    newer = _launch(following)
    try:
        assert json.loads(newer.stdout.readline()) == {"source": "new", "dependency": "new"}
        fresh = _finish(newer)
    finally:
        if newer.poll() is None:
            newer.kill()
            newer.wait()
    assert {key: fresh[key] for key in ("dynamic", "late", "external", "editable", "provider", "native")} == dict.fromkeys(("dynamic", "late", "external", "editable", "provider", "native"), "new")
    assert fresh["resource"] == b"new\x00bytes".hex()
    assert fresh["identity"]["version"] == "1.2.4"
    assert prepared.identity.dependency_fingerprint != following.identity.dependency_fingerprint


def test_editable_namespace_path_hook_keeps_delayed_imports_in_generation(installation):
    source, dependencies, _, external, _, prepare = installation
    namespace_source = external / "namespace-source"
    uncaptured = external.parent / "uncaptured"
    sentinel = "fixture-namespace.path-token"
    _write(namespace_source / "selected.py", "VALUE = 'old'\n")
    _write(uncaptured / "selected.py", "raise AssertionError('mutable namespace loaded')\n")
    # Setuptools uses a PathEntryFinder with an opaque placeholder, including
    # virtual parent namespaces that have no physical search directory at all.
    _write(dependencies / "namespace_hook.py", f"""
from importlib.machinery import ModuleSpec
import sys
PATH_PLACEHOLDER = {sentinel!r}
NAMESPACES = {{
    'fixture_namespace': [],
    'fixture_namespace.branch': [{str(namespace_source)!r}],
    'fixture_namespace.uncaptured': [{str(uncaptured)!r}],
}}
class NamespaceFinder:
    @classmethod
    def path_hook(cls, path):
        if path == PATH_PLACEHOLDER:
            return cls
        raise ImportError
    @classmethod
    def find_spec(cls, fullname, target=None):
        if fullname in NAMESPACES:
            spec = ModuleSpec(fullname, None, is_package=True)
            spec.submodule_search_locations = [*NAMESPACES[fullname], PATH_PLACEHOLDER]
            return spec
sys.path_hooks.append(NamespaceFinder.path_hook)
sys.path.append(PATH_PLACEHOLDER)
""")
    _write(dependencies / "namespace.pth", "import namespace_hook\nimport startup_sdk\n")
    _write(source / "hermes_cli" / "main.py", """
import json
import sys
from hermes_cli.kanban_runtime import RuntimeIdentityError
print('ready', flush=True)
sys.stdin.readline()
import fixture_namespace.branch.selected as selected
import fixture_namespace
import fixture_namespace.branch
import editable_plugin
try:
    import fixture_namespace.uncaptured.selected
except RuntimeIdentityError:
    refused = True
else:
    refused = False
print(json.dumps({
    'namespace': selected.VALUE,
    'editable': editable_plugin.VALUE,
    'files': [selected.__file__, editable_plugin.__file__],
    'parent_paths': list(fixture_namespace.__path__),
    'child_paths': list(fixture_namespace.branch.__path__),
    'uncaptured_refused': refused,
}), flush=True)
""")
    prepared = prepare()
    child = _launch(prepared)
    try:
        assert child.stdout.readline().strip() == "ready"
        shutil.rmtree(namespace_source)
        (external / "implementation.py").unlink()
        old = _finish(child)
    finally:
        if child.poll() is None:
            child.kill()
            child.wait()
    assert old["namespace"] == old["editable"] == "old"
    assert all(Path(path).is_relative_to(prepared.root) for path in old["files"])
    assert old["parent_paths"] == [sentinel]
    assert sentinel in old["child_paths"]
    assert all(Path(path).is_relative_to(prepared.root) for path in old["child_paths"] if path != sentinel)
    assert old["uncaptured_refused"] is True


@pytest.mark.parametrize("assigned_profile", [False, True])
def test_fresh_home_freezes_absent_plugins_until_next_generation(installation, assigned_profile):
    source, _, plugins, _, _, prepare = installation
    _install_memory_loaders(source)
    home = source.parent / "assigned-home" if assigned_profile else plugins.parent
    home.mkdir(exist_ok=True)
    pending = plugins.with_name("pending-plugins")
    if assigned_profile:
        shutil.copytree(plugins, pending)
    else:
        plugins.rename(pending)
    _write_memory_provider(pending / "generationmemory", "captured")
    worker_env = {"HERMES_HOME": str(home)}
    _write(source / "hermes_cli" / "main.py", """
import json
import os
from pathlib import Path
import sys
print('ready', flush=True)
sys.stdin.readline()
from hermes_constants import get_hermes_home
from hermes_cli.kanban_runtime_generation import generation_runtime_path
from providers import get_provider_profile
from plugins.memory import list_memory_provider_names, load_memory_provider
directory = generation_runtime_path(get_hermes_home() / 'plugins')
assert directory.is_relative_to(Path(os.environ['HERMES_KANBAN_RUNTIME_GENERATION']))
profile = get_provider_profile('generation-fixture')
memory = load_memory_provider('generationmemory', register_skills=False) if 'generationmemory' in list_memory_provider_names() else None
print(json.dumps({
    'directory': directory.exists(),
    'provider': profile.resolve_aux_model() if profile else None,
    'memory': memory.system_prompt_block() if memory else None,
}), flush=True)
""")
    prepared = prepare(profile_home=home if assigned_profile else None)
    child = _launch(prepared, env=worker_env)
    try:
        assert child.stdout.readline().strip() == "ready"
        pending.rename(home / "plugins")
        assert _finish(child) == {"directory": False, "provider": None, "memory": None}
    finally:
        if child.poll() is None:
            child.kill()
            child.wait()
    following = prepare(profile_home=home if assigned_profile else None)
    newer = _launch(following, env=worker_env)
    try:
        assert newer.stdout.readline().strip() == "ready"
        assert _finish(newer) == {"directory": True, "provider": "old", "memory": "captured:captured resource"}
    finally:
        if newer.poll() is None:
            newer.kill()
            newer.wait()
    assert prepared.identity.dependency_fingerprint != following.identity.dependency_fingerprint


def test_preloaded_external_plugin_is_captured_without_repointing_parent(installation, monkeypatch):
    source, dependencies, _, external, _, prepare = installation
    _write(external / "external_plugin" / "__init__.py", """
from pathlib import Path
import unseeded_sdk
def value():
    return Path(__file__).with_name('resource.txt').read_text()
def lazy_value():
    from unseeded_sdk.lazy import selected
    return selected.VALUE
""")
    _write(dependencies / "unseeded_sdk" / "lazy" / "__init__.py", "")
    _write(dependencies / "unseeded_sdk" / "lazy" / "selected.py", "VALUE = 'old'\n")
    modules = {}
    for name, directory in (("unseeded_sdk", dependencies), ("external_plugin", external)):
        spec = importlib.util.spec_from_file_location(name, directory / name / "__init__.py")
        module = importlib.util.module_from_spec(spec)
        monkeypatch.setitem(sys.modules, name, module)
        spec.loader.exec_module(module)
        modules[name] = module
    plugin = modules["external_plugin"]
    parent_paths = {name: (module.__file__, list(module.__path__)) for name, module in modules.items()}
    assert plugin.value() == "old"
    _write(source / "hermes_cli" / "main.py", """
import json
import external_plugin
print('ready', flush=True)
input()
value = external_plugin.lazy_value()
from unseeded_sdk.lazy import selected
try:
    import unseeded_sdk.new_only
except ModuleNotFoundError:
    refused = True
else:
    refused = False
print(json.dumps({
    'external': external_plugin.value(),
    'lazy': value,
    'files': [external_plugin.__file__, external_plugin.unseeded_sdk.__file__, selected.__file__],
    'uncaptured_refused': refused,
}), flush=True)
""")
    prepared = prepare()
    assert {name: (module.__file__, list(module.__path__)) for name, module in modules.items()} == parent_paths
    (external / "external_plugin" / "resource.txt").write_text("new", encoding="utf-8")
    assert plugin.value() == "new"
    child = _launch(prepared)
    try:
        assert child.stdout.readline().strip() == "ready"
        shutil.rmtree(external)
        shutil.rmtree(dependencies)
        _write(dependencies / "unseeded_sdk" / "lazy" / "selected.py", "VALUE = 'new'\n")
        _write(dependencies / "unseeded_sdk" / "new_only.py", "VALUE = 'mutable'\n")
        old = _finish(child)
        assert old["external"] == old["lazy"] == "old"
        assert all(Path(path).is_relative_to(prepared.root) for path in old["files"])
        assert old["uncaptured_refused"] is True
    finally:
        if child.poll() is None:
            child.kill()
            child.wait()


@pytest.mark.parametrize("damaged_payload", ["dependency", "profile-plugin", "source-artifact", "desktop-artifact"])
def test_partial_or_rewritten_manifest_never_reaches_worker_code(installation, damaged_payload):
    source, dependencies, plugins, _, _, prepare = installation
    artifact = source / "hermes_cli" / "web_dist" / "index.html"
    _write(artifact, "generated installation asset\n")
    desktop_artifact = source / "apps" / "desktop" / "tsconfig.e2e.tsbuildinfo"
    _write(desktop_artifact, "frontend build artifact\n")
    _write(source / "apps" / "desktop" / "scripts" / "perf" / "gateway_attach_bench.py", "pass\n")
    prepared = prepare(profile_home=plugins.parent)
    manifest = generation.generation_manifest(prepared.root)
    original = {
        "dependency": dependencies / "unseeded_sdk" / "selected.py",
        "profile-plugin": plugins / "model-providers" / "fixture" / "resource.txt",
        "source-artifact": artifact,
        "desktop-artifact": desktop_artifact,
    }[damaged_payload]
    generation._mapped_path(original, prepared.root, manifest["paths"]).unlink()
    child = _launch(prepared)
    output, error = child.communicate("unseeded_sdk.selected\n", timeout=60)
    assert child.returncode != 0, error
    assert output == ""
    generation.cleanup_runtime_generation(prepared.root)
    assert not prepared.root.exists()
    second = prepare()
    manifest_path = second.root / "generation.json"
    manifest = json.loads(manifest_path.read_text())
    manifest["imports"].append("/tmp/mutable-import-root")
    # Replace the lease manifest, never mutate a shared cache inode.
    manifest_path.unlink()
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
    child = _launch(second)
    output, error = child.communicate("unseeded_sdk.selected\n", timeout=60)
    assert child.returncode != 0, error
    assert output == ""
    generation.cleanup_runtime_generation(second.root)
    assert not second.root.exists()


def test_warm_generation_reuses_payload_hashes_and_detects_installation_changes(
    installation, monkeypatch, runtime_storage,
):
    source, dependencies, _, _, native_probe, prepare = installation
    first = prepare()
    payload = dependencies / "unseeded_sdk" / "data.bin"
    payload_reads = []
    original_open = Path.open

    def observed_open(path, mode="r", *args, **kwargs):
        if path.name == "data.bin" and "b" in mode:
            payload_reads.append(path)
        return original_open(path, mode, *args, **kwargs)

    with monkeypatch.context() as observed:
        observed.setattr(Path, "open", observed_open)
        second = prepare()
    assert second.identity.generation == first.identity.generation
    if sys.platform != "win32":
        assert payload_reads == []

    previous = payload.stat()
    replacement = b"new\x00bytes"
    with generation.installation_mutation_lock(source):
        payload.write_bytes(replacement)
        os.utime(payload, ns=(previous.st_atime_ns, previous.st_mtime_ns))
    third = prepare()
    assert third.identity.dependency_fingerprint != first.identity.dependency_fingerprint
    assert _finish(_launch(third))["resource"] == replacement.hex()

    # Identical bytes at a new source commit must not reuse old provenance.
    monkeypatch.setattr(runtime, "_git_sha", lambda _root: "b" * 40)
    following = prepare()
    assert following.identity.code_sha == "b" * 40
    assert following.identity.generation != third.identity.generation

    # Reusing validated publications never skips the child's full integrity check.
    manifest = generation.generation_manifest(following.root)
    captured = generation._mapped_path(payload, following.root, manifest["paths"])
    captured.unlink()
    captured.write_bytes(b"tampered lease")
    child = _launch(following)
    output, error = child.communicate("unseeded_sdk.selected\n", timeout=60)
    assert child.returncode != 0, error
    assert output == ""

    # The bootstrap cannot be trusted to detect its own corruption after execution.
    published, = (runtime_storage / "generations").iterdir()
    for bootstrap in (
        published / "bootstrap.py",
        generation._mapped_path(native_probe, published, manifest["paths"]),
    ):
        original, mode = bootstrap.read_bytes(), bootstrap.stat().st_mode
        bootstrap.chmod(mode | 0o200)
        try:
            bootstrap.write_text("raise RuntimeError('tampered bootstrap')\n", encoding="utf-8")
            with pytest.raises(runtime.RuntimeIdentityError):
                prepare()
        finally:
            bootstrap.write_bytes(original)
            bootstrap.chmod(mode)


def test_reused_generation_cannot_be_deleted_while_another_worker_is_live(installation, runtime_storage):
    source, _, _, _, _, prepare = installation
    first, second = prepare(), prepare()
    assert first.identity.generation == second.identity.generation
    published, = (runtime_storage / "generations").iterdir()
    assert first.root.parent == second.root.parent == runtime_storage / "workers"
    if os.name != "nt":
        assert (first.root / "source" / "late.py").samefile(second.root / "source" / "late.py")
        assert (second.root / "source" / "late.py").samefile(published / "source" / "late.py")
    assert not (second.root / "source" / "late.py").samefile(source / "late.py")
    child = _launch(second)
    try:
        child.stdout.readline()
        generation.cleanup_runtime_generation(first.root, force=True)
        assert published.is_dir()
        (source / "late.py").write_text("VALUE = 'new'\n", encoding="utf-8")
        following = prepare()
        assert following.identity.generation != second.identity.generation
        assert not published.exists()
        retained, = (runtime_storage / "generations").iterdir()
        assert generation.generation_manifest(retained)["identity"]["generation"] == following.identity.generation
        generation.sweep_runtime_generations()
        assert second.root.exists()
        observed = _finish(child)
        assert observed["dynamic"] == observed["late"] == "old"
        generation.cleanup_runtime_generation(second.root)
        assert not second.root.exists()
    finally:
        if child.poll() is None:
            child.kill()
            child.wait()


@pytest.mark.platforms("linux")
def test_runtime_storage_uses_persistent_user_cache(tmp_path, monkeypatch):
    home = tmp_path / "home"
    monkeypatch.setattr(Path, "home", lambda: home)
    monkeypatch.delenv("XDG_CACHE_HOME", raising=False)
    assert generation._runtime_storage_root().is_relative_to(home / ".cache")
    override = tmp_path / "xdg-cache"
    monkeypatch.setenv("XDG_CACHE_HOME", str(override))
    assert generation._runtime_storage_root().is_relative_to(override)


def test_generation_cleanup_is_confined_to_owned_worker_roots(runtime_storage, tmp_path, monkeypatch):
    live = runtime_storage / "workers" / "hermes-kanban-runtime-live"
    stale = runtime_storage / "workers" / "hermes-kanban-runtime-stale"
    outside = tmp_path / "hermes-kanban-runtime-outside"
    publication = runtime_storage / "generations" / "hermes-kanban-runtime-content"
    unrecognized = runtime_storage / "workers" / "unrelated"
    for root in (live, stale, outside, publication, unrecognized):
        root.mkdir(parents=True)
        generation.write_runtime_generation_owner(root)
    (live / ".hermes-kanban-runtime-owner.json").write_text(json.dumps({"pid": os.getpid()}), encoding="utf-8")
    generation.write_runtime_generation_owner(stale, start_time=runtime.process_start_time() + 1)
    for root in (outside, publication, unrecognized):
        generation.cleanup_runtime_generation(root, force=True)
    if os.name != "nt":
        alias = live.parent / "hermes-kanban-runtime-alias"
        alias.symlink_to(outside, target_is_directory=True)
        generation.cleanup_runtime_generation(alias, force=True)
        assert alias.is_symlink()
    generation.sweep_runtime_generations()
    assert not stale.exists()
    assert all(root.is_dir() for root in (live, outside, publication, unrecognized))
    generation.write_runtime_generation_owner(live, start_time=runtime.process_start_time() + 1)
    monkeypatch.setenv("HERMES_KANBAN_RUNTIME_GENERATION", str(live))
    generation.sweep_runtime_generations()
    assert live.is_dir()


def test_generation_waits_for_source_and_dependency_transaction(installation, runtime_storage):
    source, _, _, _, _, _ = installation
    expected = runtime.runtime_identity(source)
    writer_tmp = source.parent / "writer-scratch"
    probe_tmp = source.parent / "probe-scratch"
    writer_tmp.mkdir()
    probe_tmp.mkdir()
    writer = subprocess.Popen(
        [sys.executable, "-c", """
import sys
from pathlib import Path
from hermes_cli import kanban_runtime_generation as generation
generation._runtime_storage_root = lambda: Path(sys.argv[2])
root = Path(sys.argv[1])
with generation.installation_mutation_lock(root):
    (root / 'early.py').write_text("VALUE = 'new'\\n")
    print('half-written', flush=True)
    sys.stdin.readline()
    (root / 'late.py').write_text("VALUE = 'new'\\n")
""", str(source), str(runtime_storage)],
        env={**os.environ, "PYTHONPATH": str(source), "HERMES_HOME": str(source / "other-profile"),
             "TMPDIR": str(writer_tmp), "TEMP": str(writer_tmp), "TMP": str(writer_tmp)},
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
    )
    started = threading.Event()
    def prepare_while_locked():
        started.set()
        return generation.prepare_runtime_generation(expected)
    try:
        assert writer.stdout.readline().strip() == "half-written"
        probe = subprocess.run(
            [sys.executable, "-c", """
import sys
from pathlib import Path
from hermes_cli import kanban_runtime_generation as generation
generation._runtime_storage_root = lambda: Path(sys.argv[2])
try:
    with generation.installation_mutation_lock(sys.argv[1], blocking=False):
        print('unexpected acquisition')
except BlockingIOError:
    print('busy')
""", str(source), str(runtime_storage)],
            check=False, env={**os.environ, "PYTHONPATH": str(source), "HERMES_HOME": str(source / "third-profile"),
                 "TMPDIR": str(probe_tmp), "TEMP": str(probe_tmp), "TMP": str(probe_tmp)},
            stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=10,
        )
        assert probe.returncode == 0, probe.stderr
        assert probe.stdout.strip() == "busy"
        with ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(prepare_while_locked)
            assert started.wait(5)
            try:
                with pytest.raises(TimeoutError):
                    future.result(timeout=0.2)
            finally:
                _, error = writer.communicate("commit\n", timeout=20)
                assert writer.returncode == 0, error
            with pytest.raises(runtime.RuntimeIdentityError):
                future.result(timeout=20)
    finally:
        if writer.poll() is None:
            writer.kill()
            writer.wait()


def test_generation_refuses_storage_inside_a_captured_import_root(installation, monkeypatch):
    _, dependencies, _, _, _, prepare = installation
    storage = dependencies / "runtime-cache"
    monkeypatch.setattr(generation, "_runtime_storage_root", lambda: storage)
    with pytest.raises(runtime.RuntimeIdentityError) as error:
        prepare()
    assert str(storage) in str(error.value)
    assert str(dependencies) in str(error.value)
    assert not storage.exists()


def test_incomplete_installation_is_not_publishable(installation):
    source, _, _, _, _, prepare = installation
    (source / ".update-incomplete").write_text("interrupted", encoding="utf-8")
    with pytest.raises(runtime.RuntimeIdentityError):
        prepare()


def test_pending_source_completion_blocks_generation_reuse_until_cleared(
    installation, monkeypatch,
):
    from hermes_cli.venv_sync import arm_completion, clear_completion
    from pm import environments

    source, _, _, _, _, prepare = installation
    monkeypatch.setattr(environments, "installs_root", lambda: source.parent / "install-state")
    # An existing content publication must not bypass an unfinished update tail.
    prepare()
    pending = arm_completion(source)
    with pytest.raises(runtime.RuntimeIdentityError, match="source-completion-pending"):
        prepare()
    assert pending.is_file()

    clear_completion(source)
    prepared = prepare()
    observed = _finish(_launch(prepared))
    assert observed["late"] == "old"
    assert observed["dynamic"] == "old"


def test_installed_metadata_can_locate_data_outside_site_packages(installation, monkeypatch):
    source, dependencies, _, _, _, prepare = installation
    monkeypatch.setattr(sys, "prefix", str(dependencies.parent))
    data = dependencies.parent / "share" / "fixture.txt"
    _write(data, "old installed resource")
    _write(dependencies / "unseeded_sdk-1.0.dist-info" / "RECORD", "../share/fixture.txt,,\n")
    _write(source / "hermes_cli" / "main.py", """
from importlib.metadata import distribution
print(distribution('unseeded-sdk').locate_file('../share/fixture.txt').read_text())
""")
    prepared = prepare()
    data.write_text("new installed resource", encoding="utf-8")
    child = _launch(prepared)
    output, error = child.communicate(timeout=60)
    assert child.returncode == 0, error
    assert output.strip() == "old installed resource"




def test_worktree_checkouts_never_enter_the_runtime_payload(tmp_path):
    """A checkout under `<source>/.worktrees` is VCS state, not runtime code.

    The dispatcher creates per-task worktrees there, so without an exclusion every
    later generation copies them: the sealed bootstrap then spends its whole 60 s
    window verifying someone else's checkout.
    """
    source = tmp_path / "source"
    _write(source / "hermes_cli" / "main.py", "VALUE = 1\n")
    source.joinpath(".git", "HEAD").parent.mkdir(parents=True, exist_ok=True)
    _write(source / ".git" / "HEAD", "a" * 40)
    checkout = source / ".worktrees" / "t_deadbeef"
    _write(checkout / "hermes_cli" / "main.py", "VALUE = 'a worker checkout'\n")
    _write(checkout / ".git", "gitdir: /fixture/git\n")

    names = {name for name, _ in generation._members(source, source=True)}
    assert "hermes_cli/main.py" in names
    assert not any(name.startswith(".worktrees") for name in names), names

    before = generation._payload_digest(source)
    _write(checkout / "hermes_cli" / "main.py", "VALUE = 'changed checkout'\n")
    assert generation._payload_digest(source) == before
    _write(source / "hermes_cli" / "main.py", "VALUE = 2\n")
    assert generation._payload_digest(source) != before
