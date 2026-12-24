"""Behavioral authority and inspection regressions for the granted worker capabilities.

The real dispatcher/container proof lives in ``scripts/verify_worker_execution.py``; these
tests pin the policy schema, the frozen grant, source selection/digests, Git inspection
refusals and the final-argument boundary without needing a board or an engine.
"""

from __future__ import annotations

import json
import os
import sqlite3
import subprocess
from pathlib import Path
from types import SimpleNamespace

import pytest

from hermes_cli import worker_execution as we
from hermes_cli import worker_execution_common as wec
from hermes_cli import worker_execution_policy as wep
from hermes_cli import worker_execution_source as wes

pytestmark = pytest.mark.platforms("linux")  # procfs, namespaces and rootless Podman are Linux-only

PYTHON = __import__("sys").executable
PINNED_PY = "docker.io/library/python@sha256:" + "a" * 64
PINNED_PG = "docker.io/library/postgres@sha256:" + "b" * 64


def _git(repo: Path, *args: str) -> str:
    result = subprocess.run(
        ["git", "-C", str(repo), *args], check=True, capture_output=True, text=True,
    )
    return result.stdout.strip()


def _policy_section(workspace: Path, image_store, *, recipes=None, inspect=True, extras=None):
    return {
        "protocol": 1,
        "image_store": str(image_store) if image_store else None,
        "workspaces": [{
            "path": str(workspace),
            "inspect": inspect,
            "extra_source_paths": list(extras or []),
            "recipes": recipes or {},
        }],
    }


def _write_config(home: Path, section) -> None:
    home.mkdir(parents=True, exist_ok=True)
    (home / "config.yaml").write_text(
        "kanban:\n  worker_execution:\n" + "".join(
            f"    {line}\n" for line in json.dumps(section, indent=2).splitlines()
        ),
        encoding="utf-8",
    )


def _stage_plugin(home: Path, *, module: str = "# guard\n", manifest: str = 'name: cto-consequence-guard\n'):
    plugin = home / "plugins" / "cto-consequence-guard"
    plugin.mkdir(parents=True, exist_ok=True)
    (plugin / "__init__.py").write_text(module, encoding="utf-8")
    (plugin / "plugin.yaml").write_text(manifest, encoding="utf-8")


@pytest.fixture()
def fixture(tmp_path, monkeypatch):
    home = tmp_path / "home"
    for name in ("home", "config", "cache", "data", "hermes", "kanban"):
        (tmp_path / name).mkdir(parents=True, exist_ok=True)
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path / "config"))
    monkeypatch.setenv("XDG_CACHE_HOME", str(tmp_path / "cache"))
    monkeypatch.setenv("XDG_DATA_HOME", str(tmp_path / "data"))
    monkeypatch.setenv("HERMES_HOME", str(tmp_path / "hermes"))
    monkeypatch.setenv("HERMES_KANBAN_HOME", str(tmp_path / "kanban"))
    monkeypatch.setenv("TMPDIR", str(tmp_path / "tmp"))
    (tmp_path / "tmp").mkdir()
    repo = tmp_path / "repo"
    repo.mkdir()
    _git(repo, "init", "-q")
    _git(repo, "config", "user.email", "fixture@example.invalid")
    _git(repo, "config", "user.name", "Fixture")
    (repo / "app.py").write_text("print('base')\n", encoding="utf-8")
    (repo / "docs").mkdir()
    (repo / "docs" / "readme.md").write_text("hello\n", encoding="utf-8")
    _git(repo, "add", "-A")
    _git(repo, "commit", "-qm", "base")
    base = _git(repo, "rev-parse", "HEAD")
    (repo / "app.py").write_text("print('changed')\n", encoding="utf-8")
    _git(repo, "add", "app.py")
    _git(repo, "commit", "-qm", "head")
    head = _git(repo, "rev-parse", "HEAD")
    (repo / "app.py").write_text("print('dirty')\n", encoding="utf-8")
    (repo / "notes.txt").write_text("staged\n", encoding="utf-8")
    _git(repo, "add", "notes.txt")
    image_store = tmp_path / "images"
    image_store.mkdir(mode=0o700)
    (image_store / "inventory.json").write_text('{"images": {}}', encoding="utf-8")
    return SimpleNamespace(
        root=tmp_path, home=home, repo=repo, base=base, head=head,
        hermes=tmp_path / "hermes", images=image_store,
    )


def _board(fixture, status: str = "running") -> tuple[str, str]:
    """A real board with one claimed-looking task, so the grant role is resolved."""
    from hermes_cli import kanban_db as kb

    db_path = fixture.hermes / "kanban.db"
    connection = sqlite3.connect(db_path)
    connection.row_factory = sqlite3.Row
    try:
        connection.executescript(kb.SCHEMA_SQL)
        kb._ensure_lifecycle_schema(connection)
        task_id = kb.create_task(
            connection, title="fixture task", assignee="reviewer",
            workspace_kind="dir", workspace_path=str(fixture.repo),
        )
        connection.execute("UPDATE tasks SET status = ? WHERE id = ?", (status, task_id))
        connection.commit()
    finally:
        connection.close()
    return task_id, str(db_path)


def _authority(
    fixture, *, recipes=None, inspect=True, extras=None, review=None, image_store=True,
    status: str = "running",
):
    task_id, db_path = _board(fixture, status)
    section = _policy_section(
        fixture.repo, fixture.images if image_store else None,
        recipes=recipes, inspect=inspect, extras=extras,
    )
    _write_config(fixture.hermes, section)
    _stage_plugin(fixture.hermes)
    identity = SimpleNamespace(
        generation="gen", dependency_fingerprint="dep", code_sha="sha",
        pid=os.getpid(), start_time=0, as_dict=lambda: {"generation": "gen"},
    )
    grant, refusal = wep.resolve_execution_grant(
        profile_home=str(fixture.hermes), workspace=str(fixture.repo), task_id=task_id,
        profile="reviewer", board="fixture", db_path=db_path,
        preparation_id="prep-fixture", runtime_identity=identity,
    )
    assert refusal is None, refusal
    assert grant is not None
    section = grant.bind(7, "claim-fixture")
    if review is not None:
        body = dict(section)
        body.pop("digest")
        body["review"] = review
        body["digest"] = wec.digest_of(body)
        section = body
    stub = SimpleNamespace(
        task_id=task_id, profile="reviewer", board="fixture", preparation_id="prep-fixture",
        run_id=7, claim_lock="claim-fixture", workspace=str(fixture.repo),
        db_path=db_path, runtime_identity=identity,
    )
    return wep.parse_grant_section(section, stub)


# ---- policy schema -------------------------------------------------------


def test_same_card_review_binds_the_handoff_from_a_claimed_run(fixture):
    """A claimed same-card review reads `running`; the review lane must still bind."""
    from hermes_cli import kanban_db

    task_id, db_path = _board(fixture, status="running")
    connection = sqlite3.connect(db_path)
    connection.row_factory = sqlite3.Row
    try:
        connection.execute(
            "UPDATE tasks SET lifecycle_contract = ? WHERE id = ?",
            (json.dumps({
                "kind": "code", "review_mode": "same_card",
                "reviewer": "reviewer", "validation_required": True,
            }), task_id),
        )
        connection.execute(
            "INSERT INTO task_runs (task_id, status, outcome, started_at, metadata) "
            "VALUES (?, 'claimed', 'review_requested', ?, ?)",
            (task_id, "2026-01-01T00:00:00Z", json.dumps({
                "base_sha": fixture.base, "head_sha": fixture.head,
                "changed_files": ["app.py"],
            })),
        )
        connection.execute(
            "INSERT INTO task_events (task_id, kind, payload, created_at) "
            "VALUES (?, 'blocked', ?, ?)",
            (task_id, json.dumps({"source_status": "review", "reason": "fixture"}),
             "2026-01-01T00:00:00Z"),
        )
        connection.commit()
    finally:
        connection.close()
    role, pair = wep.resolve_review_context(db_path, task_id)
    assert role == "review"
    assert pair == {"base": fixture.base, "head": fixture.head}

    # Without the recorded review lane the same card is implementation work.
    connection = sqlite3.connect(db_path)
    try:
        connection.execute("DELETE FROM task_events")
        connection.commit()
    finally:
        connection.close()
    role, pair = wep.resolve_review_context(db_path, task_id)
    assert role == "implementation" and pair is None


def test_worker_execution_key_is_registered_and_defaults_to_no_grant():
    from hermes_cli.config_defaults import DEFAULT_CONFIG

    assert "worker_execution" in DEFAULT_CONFIG["kanban"]
    assert DEFAULT_CONFIG["kanban"]["worker_execution"] is None

    explicit = wep.parse_policy({"protocol": 1, "image_store": None, "workspaces": []})
    assert explicit.workspaces == () and explicit.recipes() == {}


def test_worker_execution_policy_loads_through_the_config_loader(tmp_path):
    home = tmp_path / "home"
    home.mkdir()
    (home / "config.yaml").write_text(
        "kanban:\n  worker_execution:\n    protocol: 1\n    image_store: null\n    workspaces: []\n",
        encoding="utf-8",
    )
    assignee = tmp_path / "reviewer"
    assignee.mkdir()  # no worker policy here; guessing this home would silently drop the policy
    root = Path(__file__).resolve().parents[2]
    script = (
        "import os\n"
        "from hermes_constants import pin_process_hermes_home, set_hermes_home_override\n"
        f"pin_process_hermes_home({str(home)!r})\n"
        f"os.environ['HERMES_HOME'] = {str(assignee)!r}\n"
        f"set_hermes_home_override({str(assignee)!r})\n"
        "from hermes_cli.worker_execution_policy import load_policy\n"
        "policy = load_policy()\n"
        "print(len(policy.workspaces), policy.recipes())\n"
    )
    completed = subprocess.run(
        [__import__("sys").executable, "-c", script],
        env={**os.environ, "HERMES_HOME": str(home), "PYTHONPATH": str(root), "PYTHONDONTWRITEBYTECODE": "1"},
        capture_output=True, text=True, check=True,
    )
    assert completed.stdout.strip() == "0 {}"


def test_policy_rejects_unknown_keys_and_bad_images(fixture):
    base = _policy_section(fixture.repo, fixture.images)
    bad = json.loads(json.dumps(base))
    bad["extra"] = True
    with pytest.raises(wec.WorkerExecutionRefused) as excinfo:
        wep.parse_policy(bad)
    assert excinfo.value.code == "policy_malformed"

    bad = json.loads(json.dumps(base))
    bad["workspaces"][0]["recipes"] = {"r": {"image": "python:3.14", "argv": ["/bin/x"], "timeout_seconds": 1, "services": []}}
    with pytest.raises(wec.WorkerExecutionRefused):
        wep.parse_policy(bad)

    policy = wep.parse_policy(base)
    assert policy.digest.startswith("sha256:")


def test_policy_service_and_timeout_bounds(fixture):
    recipe = {
        "image": PINNED_PY, "argv": ["/bin/true"], "timeout_seconds": 300,
        "services": [{"id": "db", "image": PINNED_PG, "argv": ["/bin/true"],
                      "ready_argv": ["/bin/true"], "port": 55432}],
    }
    section = _policy_section(fixture.repo, fixture.images, recipes={"check": recipe})
    assert wep.parse_policy(section).recipes()["check"].services[0].port == 55432

    for mutate in (
        lambda r: r.update(timeout_seconds=0),
        lambda r: r.update(timeout_seconds=True),
        lambda r: r.update(timeout_seconds=3601),
        lambda r: r["services"][0].update(port=80),
        lambda r: r["services"][0].update(id="DB"),
        lambda r: r["services"][0].update(argv=[]),
        lambda r: r["services"].append(dict(r["services"][0], id="db2")),
        lambda r: r.update(extra=True),
        lambda r: r["services"][0].update(mount="/data"),
    ):
        bad = json.loads(json.dumps(section))
        mutate(bad["workspaces"][0]["recipes"]["check"])
        with pytest.raises(wec.WorkerExecutionRefused):
            wep.parse_policy(bad)

    no_store = _policy_section(fixture.repo, None, recipes={"check": recipe})
    with pytest.raises(wec.WorkerExecutionRefused):
        wep.parse_policy(no_store)


def test_policy_extra_source_paths_are_strict(fixture):
    for extra in ("/abs/file", "../escape", "a//b", "a/./b", "a\\b"):
        section = _policy_section(fixture.repo, fixture.images, extras=[extra])
        with pytest.raises(wec.WorkerExecutionRefused):
            wep.parse_policy(section)


# ---- frozen grant --------------------------------------------------------


def test_grant_digest_and_identities_are_frozen(fixture):
    authority = _authority(fixture)
    assert authority.inspect is True
    assert authority.workspace_path == str(fixture.repo)

    section = _policy_section(fixture.repo, fixture.images)
    _write_config(fixture.hermes, section)
    task_id, db_path = _board(fixture)
    identity = SimpleNamespace(generation="gen", dependency_fingerprint="dep", code_sha="sha", pid=os.getpid())
    grant, refusal = wep.resolve_execution_grant(
        profile_home=str(fixture.hermes), workspace=str(fixture.repo), task_id=task_id,
        profile="reviewer", board="fixture", db_path=db_path,
        preparation_id="prep-fixture", runtime_identity=identity,
    )
    assert refusal is None
    bound = grant.bind(7, "claim-fixture")
    body = dict(bound)
    body["inspect"] = False
    stub = SimpleNamespace(
        task_id=task_id, profile="reviewer", board="fixture", preparation_id="prep-fixture",
        run_id=7, claim_lock="claim-fixture", workspace=str(fixture.repo),
        db_path=db_path, runtime_identity=identity,
    )
    with pytest.raises(wec.WorkerExecutionUnavailable):
        wep.parse_grant_section(body, stub)


def test_grant_withheld_for_unmatched_workspace_and_missing_plugin(fixture):
    section = _policy_section(fixture.root / "elsewhere", fixture.images)
    _write_config(fixture.hermes, section)
    _stage_plugin(fixture.hermes)
    identity = SimpleNamespace(generation="gen", dependency_fingerprint="dep", code_sha="sha", pid=os.getpid())
    grant, refusal = wep.resolve_execution_grant(
        profile_home=str(fixture.hermes), workspace=str(fixture.repo), task_id="t_fixture",
        profile="reviewer", board="fixture", db_path=str(fixture.hermes / "kanban.db"),
        preparation_id="prep-fixture", runtime_identity=identity,
    )
    assert grant is None and refusal == "workspace_not_granted"

    _write_config(fixture.hermes, _policy_section(fixture.repo, fixture.images))
    for path in (fixture.hermes / "plugins").rglob("*"):
        if path.is_file():
            path.unlink()
    grant, refusal = wep.resolve_execution_grant(
        profile_home=str(fixture.hermes), workspace=str(fixture.repo), task_id="t_fixture",
        profile="reviewer", board="fixture", db_path=str(fixture.hermes / "kanban.db"),
        preparation_id="prep-fixture", runtime_identity=identity,
    )
    assert grant is None and refusal == "policy_plugin_unavailable"


# ---- source inventory and inspection -------------------------------------


def test_scan_digest_is_stable_and_content_addressed(fixture):
    authority = _authority(fixture, extras=["notes.txt"])
    first = wes._scan_source(authority)
    second = wes._scan_source(authority)
    assert first.source_digest == second.source_digest
    assert first.head == fixture.head
    assert first.branch is not None and not first.detached
    assert {entry.path for entry in first.entries} == {"app.py", "docs/readme.md", "notes.txt"}

    (fixture.repo / "app.py").write_text("print('changed again')\n", encoding="utf-8")
    third = wes._scan_source(authority)
    assert third.source_digest != first.source_digest


def test_reserved_tracked_path_refuses_the_whole_inventory(fixture):
    (fixture.repo / ".env").write_text("SECRET=1\n", encoding="utf-8")
    _git(fixture.repo, "add", ".env")
    _git(fixture.repo, "commit", "-qm", "secret")
    authority = _authority(fixture)
    with pytest.raises(wec.WorkerExecutionRefused) as excinfo:
        wes._scan_source(authority)
    assert excinfo.value.code == "reserved_source_paths"


def test_hardlinked_and_escaping_symlink_sources_refuse(fixture):
    os.link(fixture.repo / "app.py", fixture.repo / "copy.py")
    _git(fixture.repo, "add", "copy.py")
    _git(fixture.repo, "commit", "-qm", "hardlink")
    authority = _authority(fixture)
    with pytest.raises(wec.WorkerExecutionRefused) as excinfo:
        wes._scan_source(authority)
    assert excinfo.value.code == "hardlinked_source"

    (fixture.repo / "copy.py").unlink()
    os.symlink("/etc/passwd", fixture.repo / "escape")
    _git(fixture.repo, "add", "-A")
    _git(fixture.repo, "commit", "-qm", "symlink")
    authority = _authority(fixture)
    with pytest.raises(wec.WorkerExecutionRefused) as excinfo:
        wes._scan_source(authority)
    assert excinfo.value.code == "unsafe_symlink"


def test_deleted_tracked_paths_are_recorded(fixture):
    (fixture.repo / "gone.py").write_text("x = 1\n", encoding="utf-8")
    _git(fixture.repo, "add", "gone.py")
    _git(fixture.repo, "commit", "-qm", "gone")
    (fixture.repo / "gone.py").unlink()
    authority = _authority(fixture)
    snapshot = wes._scan_source(authority)
    entry = snapshot.entry("gone.py")
    assert entry is not None and entry.kind == "deleted"


def test_non_repository_is_explicitly_unavailable(fixture):
    plain = fixture.root / "plain"
    plain.mkdir()
    section = _policy_section(plain, fixture.images)
    _write_config(fixture.hermes, section)
    _stage_plugin(fixture.hermes)
    task_id, db_path = _board(fixture)
    identity = SimpleNamespace(generation="gen", dependency_fingerprint="dep", code_sha="sha", pid=os.getpid())
    grant, refusal = wep.resolve_execution_grant(
        profile_home=str(fixture.hermes), workspace=str(plain), task_id=task_id,
        profile="reviewer", board="fixture", db_path=db_path,
        preparation_id="prep-fixture", runtime_identity=identity,
    )
    assert refusal is None and grant is not None
    stub = SimpleNamespace(
        task_id=task_id, profile="reviewer", board="fixture", preparation_id="prep-fixture",
        run_id=7, claim_lock="claim-fixture", workspace=str(plain),
        db_path=db_path, runtime_identity=identity,
    )
    authority = wep.parse_grant_section(grant.bind(7, "claim-fixture"), stub)
    assert authority.git is None
    with pytest.raises(wec.WorkerExecutionRefused) as excinfo:
        wes._scan_source(authority)
    assert excinfo.value.code == "workspace_not_a_repository"


def test_nested_relative_symlink_resolves_against_its_parent(fixture):
    # docs/link -> ../app.py is a valid in-tree target; docs/link2 -> ../outside is not.
    os.symlink("../app.py", fixture.repo / "docs" / "link")
    _git(fixture.repo, "add", "docs/link")
    _git(fixture.repo, "commit", "-qm", "link")
    authority = _authority(fixture)
    snapshot = wes._scan_source(authority)
    entry = snapshot.entry("docs/link")
    assert entry is not None and entry.kind == "link"

    os.symlink("../outside", fixture.repo / "docs" / "link2")
    _git(fixture.repo, "add", "docs/link2")
    _git(fixture.repo, "commit", "-qm", "escape-link")
    authority = _authority(fixture)
    with pytest.raises(wec.WorkerExecutionRefused) as excinfo:
        wes._scan_source(authority)
    assert excinfo.value.code == "unsafe_symlink"


def test_validation_card_resolves_review_role(fixture):
    from hermes_cli import kanban_db as kb

    db_path = fixture.hermes / "kanban.db"
    connection = sqlite3.connect(db_path)
    connection.row_factory = sqlite3.Row
    try:
        connection.executescript(kb.SCHEMA_SQL)
        kb._ensure_lifecycle_schema(connection)
        implementation = kb.create_task(
            connection, title="candidate", assignee="implementer",
            workspace_kind="dir", workspace_path=str(fixture.repo),
            lifecycle_contract={
                "kind": "code", "review_mode": "same_card", "reviewer": "reviewer",
                "validation_required": True,
            },
        )
        validation = kb.create_task(
            connection, title="validate", assignee="validator",
            lifecycle_contract={"kind": "validation", "candidate_task_id": implementation},
        )
        connection.execute("UPDATE tasks SET status = 'ready' WHERE id = ?", (validation,))
        connection.execute(
            "INSERT INTO task_runs (task_id, profile, status, outcome, metadata, started_at) "
            "VALUES (?, 'implementer', 'done', 'completed', ?, 1)",
            (implementation, json.dumps({"base_sha": fixture.base, "head_sha": fixture.head})),
        )
        connection.commit()
    finally:
        connection.close()
    role, pair = wep.resolve_review_context(str(db_path), validation)
    assert role == "review"
    assert pair == {"base": fixture.base, "head": fixture.head}


@pytest.mark.parametrize("from_commit", [False, True])
def test_symlink_cycle_is_refused(fixture, from_commit):
    os.symlink("b.py", fixture.repo / "a.py")
    os.symlink("a.py", fixture.repo / "b.py")
    _git(fixture.repo, "add", "a.py", "b.py")
    _git(fixture.repo, "commit", "-qm", "cycle")
    authority = _authority(fixture)
    with pytest.raises(wec.WorkerExecutionRefused) as excinfo:
        wes._scan_source(authority, from_commit=from_commit)
    assert excinfo.value.code == "unsafe_symlink"


def test_symlink_digest_binds_the_exact_link_text(fixture):
    os.symlink("app.py", fixture.repo / "alias")
    _git(fixture.repo, "add", "alias")
    _git(fixture.repo, "commit", "-qm", "alias")
    authority = _authority(fixture)
    first = wes._scan_source(authority).entry("alias")
    assert first is not None and first.digest.startswith("sha256:")
    # Same destination, different text: the copied workspace differs, so the digest must.
    (fixture.repo / "alias").unlink()
    os.symlink("./app.py", fixture.repo / "alias")
    second = wes._scan_source(authority).entry("alias")
    assert second is not None and second.digest != first.digest


def test_tracked_symlink_replaced_by_file_is_hashed_not_omitted(fixture):
    os.symlink("app.py", fixture.repo / "alias")
    _git(fixture.repo, "add", "alias")
    _git(fixture.repo, "commit", "-qm", "alias")
    (fixture.repo / "alias").unlink()
    (fixture.repo / "alias").write_text("print('real file')\n", encoding="utf-8")
    authority = _authority(fixture)
    snapshot = wes._scan_source(authority)
    entry = snapshot.entry("alias")
    assert entry is not None and entry.kind == "file"
    first = snapshot.source_digest
    (fixture.repo / "alias").write_text("print('changed file')\n", encoding="utf-8")
    second = wes._scan_source(authority).source_digest
    assert second != first


def test_read_reports_next_line_and_matches_the_digest(fixture):
    (fixture.repo / "multi.py").write_text("one\ntwo\nthree\n", encoding="utf-8")
    _git(fixture.repo, "add", "multi.py")
    _git(fixture.repo, "commit", "-qm", "multi")
    authority = _authority(fixture)
    snapshot = wes._scan_source(authority)
    entry = snapshot.entry("multi.py")
    with wes.SafeRoot(authority.workspace_path) as root:
        text, next_line = wes._read_file_page(root, ["multi.py"], entry, 1, 1)
        assert text == "one\n"
        assert next_line == 2
        whole, end = wes._read_file_page(root, ["multi.py"], entry, 1, 10)
        assert end is None and whole == "one\ntwo\nthree\n"
        # A digest from another state refuses instead of returning bytes.
        stale = wes.SourceEntry(entry.path, entry.kind, entry.executable, entry.size, "sha256:" + "0" * 64)
        with pytest.raises(wec.WorkerExecutionRefused) as excinfo:
            wes._read_file_page(root, ["multi.py"], stale, 1, 1)
    assert excinfo.value.code == "source_changed"


def test_inspection_accepts_repository_worktree_config_extension(fixture):
    """`extensions.worktreeConfig` (set by `git worktree`) must not block inspection."""
    _git(fixture.repo, "config", "core.repositoryformatversion", "1")
    _git(fixture.repo, "config", "extensions.worktreeConfig", "true")
    authority = _authority(fixture)
    snapshot = wes._scan_source(authority)
    assert snapshot.head == fixture.head


def test_env_example_templates_are_not_reserved_but_env_files_are():
    """`.env.<profile>.example` is a template; `.env` and `.env.local` stay reserved."""
    for allowed in (".env.example", ".env.sample", ".env.development.example", ".env.production.example"):
        assert wes._reserved(allowed.split("/")) is False
    for refused in (".env", ".env.local", ".env.production", ".env.development"):
        assert wes._reserved(refused.split("/")) is True


def test_repository_paths_must_stay_relative_and_component_clean():
    """A crafted index or diff cannot name an escaping path."""
    for name in ("../outside.txt", "/etc/passwd", "a//b", "a/./b", "a/../b", "a\\b", ""):
        with pytest.raises(wec.WorkerExecutionRefused) as excinfo:
            wes._validate_source_name(name)
        assert excinfo.value.code == "git_unsupported"
    wes._validate_source_name("src/app.py")


def test_image_store_rejects_symlinked_leaf_and_ancestor(tmp_path):
    real = tmp_path / "images"
    real.mkdir(mode=0o700)
    policy = wep.WorkerExecutionPolicy

    leaf = tmp_path / "leaf"
    leaf.symlink_to(real, target_is_directory=True)
    with pytest.raises(wec.WorkerExecutionRefused) as excinfo:
        wep._resolve_image_store(policy(image_store=str(leaf), workspaces=(), digest="sha256:" + "0" * 64))
    assert excinfo.value.code == "policy_malformed"

    workspace = tmp_path / "workspace"
    (workspace / "images").mkdir(parents=True, mode=0o700)
    ancestor = tmp_path / "link"
    ancestor.symlink_to(workspace, target_is_directory=True)
    with pytest.raises(wec.WorkerExecutionRefused) as excinfo:
        wep._resolve_image_store(
            policy(image_store=str(ancestor / "images"), workspaces=(), digest="sha256:" + "0" * 64),
        )
    assert excinfo.value.code == "policy_malformed"

    resolved = wep._resolve_image_store(
        policy(image_store=str(real), workspaces=(), digest="sha256:" + "0" * 64),
    )
    assert resolved["path"] == str(real.resolve())


def test_required_approval_resolves_async_callbacks(monkeypatch):
    from hermes_cli import plugins, plugins_dispatch

    async def async_callback(**kwargs):
        return {
            "action": "allow",
            "policy_digest": kwargs["policy_digest"],
            "args_digest": kwargs["args_digest"],
        }

    class Manager:
        _hooks = {"pre_worker_execution": [async_callback]}

        def required_hook_callback(self, hook_name, owner):
            return async_callback, "ok"

        @staticmethod
        def _hook_callback_kwargs(cb, payload):
            return dict(payload)

        def _run_hook_callback_bounded(self, *args):
            raise AssertionError("the threaded path is disabled")

    monkeypatch.setattr(plugins, "get_plugin_manager", lambda: Manager())
    monkeypatch.setattr(plugins, "_resolve_hook_callback_timeout", lambda: 0.0)
    ok, reason = plugins_dispatch.dispatch_required_worker_execution(
        owner=object(), tool_name="kanban_worker_inspect", args={},
        policy_digest="policy", args_digest="args", operation="summary", recipe=None,
    )
    assert ok, reason


def test_required_approval_verifies_hosted_sources_without_the_module(tmp_path):
    """A proxy names a module the parent never imports; recorded bytes must verify."""
    import sys

    from hermes_cli import plugins
    from hermes_cli.plugins_dispatch import PluginDispatchMixin

    class Manager(PluginDispatchMixin):
        def __init__(self, hooks):
            self._hooks = hooks

    plugin_dir = tmp_path / "guard"
    plugin_dir.mkdir()
    module = plugin_dir / "__init__.py"
    manifest = plugin_dir / "plugin.yaml"
    module.write_text("def callback():\n    return {}\n", encoding="utf-8")
    manifest.write_text("name: cto-consequence-guard\n", encoding="utf-8")

    def callback(**kwargs):
        return {}

    callback.__module__ = "guard_hosted_only"
    assert callback.__module__ not in sys.modules
    owner = {
        "id": "cto-consequence-guard",
        "module_sha256": wec.sha256_hex(module.read_bytes()),
        "manifest_sha256": wec.sha256_hex(manifest.read_bytes()),
    }
    plugins.REQUIRED_HOOK_CALLBACK_OWNERS[callback] = "cto-consequence-guard"
    plugins.REQUIRED_HOOK_CALLBACK_SOURCES[callback] = (str(module), str(manifest))
    try:
        manager = Manager({"pre_worker_execution": [callback]})
        found, reason = manager.required_hook_callback("pre_worker_execution", owner)
        assert found is callback, reason

        module.write_bytes(module.read_bytes() + b"\n# tampered\n")
        found, reason = manager.required_hook_callback("pre_worker_execution", owner)
        assert found is None and "do not match" in reason

        module.write_text("def callback():\n    return {}\n", encoding="utf-8")
        manifest.unlink()
        found, reason = manager.required_hook_callback("pre_worker_execution", owner)
        assert found is None and "do not match" in reason
    finally:
        plugins.REQUIRED_HOOK_CALLBACK_OWNERS.pop(callback, None)
        plugins.REQUIRED_HOOK_CALLBACK_SOURCES.pop(callback, None)


def test_required_approval_survives_disabled_timeouts_and_concurrent_calls(monkeypatch):
    from hermes_cli import plugins, plugins_dispatch

    calls: list[dict] = []

    def callback(**kwargs):
        calls.append(kwargs)
        return {
            "action": "allow",
            "policy_digest": kwargs["policy_digest"],
            "args_digest": kwargs["args_digest"],
        }

    class Manager:
        _hooks = {"pre_worker_execution": [callback]}

        def required_hook_callback(self, hook_name, owner):
            return callback, "ok"

        @staticmethod
        def _hook_callback_kwargs(cb, payload):
            return dict(payload)

        def _run_hook_callback_bounded(self, *args):
            raise AssertionError("the threaded path is disabled")

    monkeypatch.setattr(plugins, "get_plugin_manager", lambda: Manager())
    monkeypatch.setattr(plugins, "_resolve_hook_callback_timeout", lambda: 0.0)
    for _ in range(2):
        ok, reason = plugins_dispatch.dispatch_required_worker_execution(
            owner=object(), tool_name="kanban_worker_inspect", args={},
            policy_digest="policy", args_digest="args", operation="summary", recipe=None,
        )
        assert ok, reason
    assert len(calls) == 2
    assert calls[0]["tool_call_id"] != calls[1]["tool_call_id"]


def test_read_pages_and_binary_refusal(fixture):
    authority = _authority(fixture)
    snapshot = wes._scan_source(authority)
    entry = snapshot.entry("app.py")
    assert entry is not None
    with wes.SafeRoot(authority.workspace_path) as root:
        text, next_line = wes._read_file_page(root, ["app.py"], entry, 1, 1)
    assert text == "print('dirty')\n"
    assert next_line is None

    (fixture.repo / "blob.bin").write_bytes(b"\x00\x01\x02")
    _git(fixture.repo, "add", "blob.bin")
    _git(fixture.repo, "commit", "-qm", "blob")
    authority = _authority(fixture)
    snapshot = wes._scan_source(authority)
    blob = snapshot.entry("blob.bin")
    with wes.SafeRoot(authority.workspace_path) as root:
        with pytest.raises(wec.WorkerExecutionRefused) as excinfo:
            wes._read_file_page(root, ["blob.bin"], blob, 1, 10)
    assert excinfo.value.code == "binary_content"


def test_diff_only_accepts_the_granted_review_pair(fixture, monkeypatch):
    # A review claim only keeps execution authority while the board names the
    # immutable pair and the workspace HEAD is on it; this test is about the diff
    # capability, so it supplies that pair and then pins the diff itself.
    _git(fixture.repo, "reset", "-q")
    _git(fixture.repo, "checkout", "--", "app.py")
    pair = {"base": fixture.base, "head": fixture.head}
    monkeypatch.setattr(wep, "resolve_review_context", lambda *_a, **_k: ("review", pair))
    authority = _authority(fixture, status="review", review=pair)
    args = {"operation": "diff", "base": fixture.base, "head": fixture.head}
    result = wes._inspect_diff(args, authority)
    assert result["ok"] is True and result["mode"] == "commit"
    assert "changed" in result["patch"]
    assert result["diff_digest"].startswith("sha256:")

    with pytest.raises(wec.WorkerExecutionRefused) as excinfo:
        wes._inspect_diff({"operation": "diff", "base": fixture.head, "head": fixture.base}, authority)
    assert excinfo.value.code == "diff_not_granted"

    with pytest.raises(wec.WorkerExecutionRefused) as excinfo:
        wes._inspect_diff({"operation": "diff", "mode": "working"}, authority)
    assert excinfo.value.code == "diff_not_granted"

    with pytest.raises(wec.WorkerExecutionRefused) as excinfo:
        wes._inspect_diff(dict(args, expected_diff_digest="sha256:" + "c" * 64), authority)
    assert excinfo.value.code == "source_changed"


def test_working_diff_requires_implementation_claim(fixture):
    authority = _authority(fixture)
    result = wes._inspect_diff({"operation": "diff", "mode": "working"}, authority)
    assert "dirty" in result["patch"]
    staged = wes._inspect_diff({"operation": "diff", "mode": "staged"}, authority)
    assert "notes.txt" in staged["patch"]
    with pytest.raises(wec.WorkerExecutionRefused) as excinfo:
        wes._inspect_diff({"operation": "diff", "base": fixture.base, "head": fixture.head}, authority)
    assert excinfo.value.code == "diff_not_granted"


def test_diff_refuses_reserved_paths_and_option_injection(fixture):
    authority = _authority(fixture)
    with pytest.raises(wec.WorkerExecutionRefused):
        wes._validate_inspect_args({"operation": "diff", "base": "--output=/tmp/x", "head": fixture.head})
    with pytest.raises(wec.WorkerExecutionRefused) as excinfo:
        wes._inspect_diff({"operation": "diff", "mode": "working", "path": ".env"}, authority)
    assert excinfo.value.code == "reserved_source_paths"


def test_inspect_argument_origin_is_enforced(fixture):
    result = we.worker_inspect({"operation": "summary"}, original_args={"operation": "read"})
    assert json.loads(result)["error"] == "arguments_changed"
    result = we.worker_inspect({"operation": "summary"}, original_args=None)
    assert json.loads(result)["error"] in {"worker_execution_unavailable", "worker_execution_failed"}


# ---- registry reservation ------------------------------------------------


def test_reserved_native_tools_cannot_be_replaced_or_removed():
    from tools import registry as registry_module

    registry_module.discover_builtin_tools()
    registry = registry_module.registry
    assert registry.get_entry("kanban_worker_inspect") is not None
    assert registry.get_entry("kanban_worker_verify") is not None

    def _lookalike(args, **kwargs):
        return json.dumps({"ok": True})

    with pytest.raises(PermissionError):
        registry.register(
            name="kanban_worker_inspect", toolset="kanban",
            schema={"name": "kanban_worker_inspect", "parameters": {"type": "object"}},
            handler=_lookalike, override=True,
        )
    with pytest.raises(PermissionError):
        registry.deregister("kanban_worker_inspect")
    with pytest.raises(PermissionError):
        registry.register(
            name="kanban_worker_verify", toolset="kanban",
            schema={"name": "kanban_worker_verify", "parameters": {"type": "object"}},
            handler=_lookalike, scope="/tmp/scope",
        )


# ---- hook ownership ------------------------------------------------------


def test_required_hook_requires_the_owned_callback_bytes(tmp_path, monkeypatch):
    from hermes_cli import plugins as plugins_module
    from hermes_cli import plugins_dispatch

    module = tmp_path / "guard.py"
    module.write_text("def _on_pre_worker_execution(**kwargs):\n    return None\n", encoding="utf-8")
    manifest = tmp_path / "plugin.yaml"
    manifest.write_text("name: cto-consequence-guard\n", encoding="utf-8")
    spec = __import__("importlib.util", fromlist=["spec_from_file_location"]).spec_from_file_location(
        "guard_fixture_module", module,
    )
    loaded = __import__("importlib.util", fromlist=["module_from_spec"]).module_from_spec(spec)
    __import__("sys").modules["guard_fixture_module"] = loaded
    spec.loader.exec_module(loaded)

    class _Manager(plugins_dispatch.PluginDispatchMixin):
        def __init__(self):
            self._hooks = {"pre_worker_execution": [loaded._on_pre_worker_execution]}
            self._hook_failures_reported = set()
            self._hook_timeout_lock = __import__("threading").RLock()
            self._hook_timeout_suppressed_until = {}
            self._hook_running_callbacks = set()
            self._hook_abandoned = {}

    manager = _Manager()
    plugins_module.REQUIRED_HOOK_CALLBACK_OWNERS[loaded._on_pre_worker_execution] = "cto-consequence-guard"
    try:
        import hashlib

        owner = {
            "id": "cto-consequence-guard",
            "module_sha256": hashlib.sha256(module.read_bytes()).hexdigest(),
            "manifest_sha256": hashlib.sha256(manifest.read_bytes()).hexdigest(),
        }
        callback, reason = manager.required_hook_callback("pre_worker_execution", owner)
        assert callback is loaded._on_pre_worker_execution, reason
        tampered = dict(owner, module_sha256="0" * 64)
        callback, reason = manager.required_hook_callback("pre_worker_execution", tampered)
        assert callback is None and reason
        renamed = dict(owner, id="other-plugin")
        callback, reason = manager.required_hook_callback("pre_worker_execution", renamed)
        assert callback is None and reason
    finally:
        plugins_module.REQUIRED_HOOK_CALLBACK_OWNERS.pop(loaded._on_pre_worker_execution, None)


# ---- include_worktrees opt-in ------------------------------------------


def _identity():
    return SimpleNamespace(
        generation="gen", dependency_fingerprint="dep", code_sha="sha", pid=os.getpid())


def _opt_in_section(repo: Path, images, *, include_worktrees=True, inspect=True, recipes=None):
    entry = {
        "path": str(repo),
        "inspect": inspect,
        "extra_source_paths": [],
        "recipes": recipes or {},
    }
    if include_worktrees is not None:
        entry["include_worktrees"] = include_worktrees
    return {"protocol": 1, "image_store": str(images), "workspaces": [entry]}


def _task_worktree(fixture, rev: str | None = None) -> tuple[str, str, Path]:
    """A real board task with its canonical native worktree at the given commit."""
    task_id, db_path = _board(fixture)
    target = fixture.repo / ".worktrees" / task_id
    target.parent.mkdir(mode=0o700, exist_ok=True)
    _git(fixture.repo, "worktree", "add", "--detach", str(target), rev or fixture.head)
    return task_id, db_path, target


def _resolve(fixture, section, *, workspace: str, task_id: str, db_path: str):
    _write_config(fixture.hermes, section)
    _stage_plugin(fixture.hermes)
    return wep.resolve_execution_grant(
        profile_home=str(fixture.hermes), workspace=workspace, task_id=task_id,
        profile="tester", board="fixture", db_path=db_path,
        preparation_id="prep-fixture", runtime_identity=_identity(),
    )


def test_opt_in_covers_the_native_task_worktree_only(fixture):
    task_id, db_path, target = _task_worktree(fixture)

    grant, refusal = _resolve(
        fixture, _opt_in_section(fixture.repo, fixture.images),
        workspace=str(target), task_id=task_id, db_path=db_path)
    assert refusal is None
    assert grant is not None
    # The grant describes the checkout the worker actually runs in, not the anchor.
    assert grant.workspace["path"] == str(target)
    assert grant.git["git_dir"] != grant.git["common_dir"]
    assert grant.git["common_dir"] == str((fixture.repo / ".git").resolve())

    # No opt-in, explicit false, and a plain exact-path policy all refuse it.
    for include in (None, False):
        grant, refusal = _resolve(
            fixture, _opt_in_section(fixture.repo, fixture.images, include_worktrees=include),
            workspace=str(target), task_id=task_id, db_path=db_path)
        assert grant is None and refusal == "workspace_not_granted"

    # The opt-in does not widen the anchor itself: another task's worktree, an
    # ordinary subdirectory and an unrelated repository all stay ungranted.
    sibling = fixture.repo / ".worktrees" / "someone-else"
    _git(fixture.repo, "worktree", "add", "--detach", str(sibling), fixture.head)
    (fixture.repo / "sub").mkdir()
    for path in (str(sibling), str(fixture.repo / "sub")):
        _write_config(fixture.hermes, _opt_in_section(fixture.repo, fixture.images))
        _stage_plugin(fixture.hermes)
        grant, refusal = wep.resolve_execution_grant(
            profile_home=str(fixture.hermes), workspace=path, task_id=task_id,
            profile="tester", board="fixture", db_path=db_path,
            preparation_id="prep-fixture", runtime_identity=_identity())
        assert grant is None, path


def test_exact_entry_wins_over_the_repository_opt_in(fixture):
    task_id, db_path, target = _task_worktree(fixture)
    section = _opt_in_section(fixture.repo, fixture.images, inspect=True)
    section["workspaces"].append({
        "path": str(target), "inspect": False, "extra_source_paths": [], "recipes": {},
    })
    grant, refusal = _resolve(
        fixture, section, workspace=str(target), task_id=task_id, db_path=db_path)
    assert refusal is None and grant is not None
    assert grant.inspect is False


def test_opt_in_refuses_a_forged_sibling_registration_and_a_symlink(fixture):
    task_id, db_path = _board(fixture)
    other = fixture.repo / ".worktrees" / "other"
    _git(fixture.repo, "worktree", "add", "--detach", str(other), fixture.head)

    forged = fixture.repo / ".worktrees" / task_id
    forged.parent.mkdir(mode=0o700, exist_ok=True)
    forged.mkdir(mode=0o700)
    # A .git pointer at another worktree's git directory: capture_git_identity
    # resolves it happily, but Git's registry never links it to this path.
    (forged / ".git").write_text(
        f"gitdir: {(fixture.repo / '.git' / 'worktrees' / 'other').resolve()}\n", encoding="utf-8")
    grant, refusal = _resolve(
        fixture, _opt_in_section(fixture.repo, fixture.images),
        workspace=str(forged), task_id=task_id, db_path=db_path)
    assert grant is None and refusal == "workspace_not_granted"

    # A symlink onto a genuine checkout is not that checkout.
    forged.rename(fixture.repo / ".worktrees" / f"{task_id}-forged")
    os.symlink(other, fixture.repo / ".worktrees" / task_id)
    grant, refusal = _resolve(
        fixture, _opt_in_section(fixture.repo, fixture.images),
        workspace=str(fixture.repo / ".worktrees" / task_id), task_id=task_id, db_path=db_path)
    assert grant is None and refusal == "workspace_not_granted"


def test_opt_in_refuses_a_retargeted_checkout_behind_a_registration(fixture):
    """The genuine registration for this path must not vouch for another worktree."""
    task_id, db_path, target = _task_worktree(fixture)
    other = fixture.repo / ".worktrees" / "other"
    _git(fixture.repo, "worktree", "add", "--detach", str(other), fixture.head)
    # `target` keeps its own registration in Git's registry; only its pointer moved.
    (target / ".git").write_text(
        f"gitdir: {(fixture.repo / '.git' / 'worktrees' / 'other').resolve()}\n",
        encoding="utf-8",
    )
    grant, refusal = _resolve(
        fixture, _opt_in_section(fixture.repo, fixture.images),
        workspace=str(target), task_id=task_id, db_path=db_path)
    assert grant is None and refusal == "workspace_not_granted"


def test_opt_in_resolves_relative_registry_backlinks_without_granting_a_sibling(fixture):
    task_id, db_path, target = _task_worktree(fixture)
    git_dir = Path(_git(target, "rev-parse", "--absolute-git-dir"))
    pointer = git_dir / "gitdir"
    for backlink, allowed in ((target / ".git", True),
                              (target.parent / "unrelated" / ".git", False)):
        pointer.write_text(os.path.relpath(backlink, git_dir) + "\n", encoding="utf-8")
        grant, refusal = _resolve(
            fixture, _opt_in_section(fixture.repo, fixture.images),
            workspace=str(target), task_id=task_id, db_path=db_path,
        )
        if allowed:
            assert refusal is None and grant is not None
            assert grant.workspace["path"] == str(target)
            assert grant.git["git_dir"] == str(git_dir)
        else:
            assert grant is None and refusal == "workspace_not_granted"


def test_relative_worktree_is_inspected_and_verified(fixture, monkeypatch):
    from hermes_cli import worker_execution_podman as backend

    _git(fixture.repo, "config", "worktree.useRelativePaths", "true")
    task_id, db_path, target = _task_worktree(fixture)
    git_dir = Path(_git(target, "rev-parse", "--absolute-git-dir"))
    assert not Path((git_dir / "gitdir").read_text().strip()).is_absolute()
    assert _git(fixture.repo, "config", "extensions.relativeworktrees") == "true"
    grant, refusal = _resolve(
        fixture, _opt_in_section(fixture.repo, fixture.images, recipes={"check": {
            "image": PINNED_PY, "argv": ["/bin/true"], "timeout_seconds": 30, "services": [],
        }}), workspace=str(target), task_id=task_id, db_path=db_path)
    assert refusal is None and grant is not None
    stub = SimpleNamespace(
        task_id=task_id, profile="tester", board="fixture", preparation_id="prep-fixture",
        run_id=7, claim_lock="claim-fixture", workspace=str(target),
        db_path=db_path, runtime_identity=_identity(),
    )
    authority = wep.parse_grant_section(grant.bind(7, "claim-fixture"), stub)
    monkeypatch.setattr(we, "_authorize_execution", lambda: (stub, authority))
    monkeypatch.setattr(we, "_require_execution_approval", lambda *a, **kw: None)
    monkeypatch.setattr(we, "_reauthorize_live_claim", lambda *a: None)
    ran = []

    def run_verification(**kwargs):
        ran.append(kwargs["source_dir"])
        assert (kwargs["source_dir"] / "app.py").read_bytes() == (target / "app.py").read_bytes()
        return {"ok": True, "accepted": True, "cleanup_ok": True}

    monkeypatch.setattr(backend, "run_verification", run_verification)
    inspected = json.loads(we.worker_inspect({"operation": "summary"}))
    assert inspected["ok"], inspected
    assert inspected["git"]["head"] == fixture.head
    verified = json.loads(we.worker_verify({"recipe": "check", "source_digest": inspected["source_digest"]}))
    assert verified["accepted"] is True, verified
    assert len(ran) == 1
    assert verified["source_digest"] == inspected["source_digest"]
    # Unknown extensions still refuse even after a grant was resolved successfully.
    _git(fixture.repo, "config", "extensions.unsupported", "true")
    refused = json.loads(we.worker_inspect({"operation": "summary"}))
    assert refused["error"] == "git_unsupported", refused


def test_claimed_legacy_review_card_still_has_the_review_role(fixture):
    """A claimed review reads ``running``; its lane is the recorded resume status."""
    from hermes_cli import kanban_db

    task_id, db_path = _board(fixture, status="running")
    connection = sqlite3.connect(db_path)
    connection.row_factory = sqlite3.Row
    try:
        connection.execute(
            "INSERT INTO task_events (task_id, kind, payload, created_at) "
            "VALUES (?, 'blocked', ?, ?)",
            (task_id, json.dumps({"source_status": "review", "reason": "fixture"}),
             "2026-01-01T00:00:00Z"),
        )
        connection.commit()
    finally:
        connection.close()
    role, pair = wep.resolve_review_context(db_path, task_id)
    assert role == "review"
    assert pair is None
    assert kanban_db is not None


def test_opt_in_refuses_a_nested_clone_anchor(fixture):
    task_id, db_path, _target = _task_worktree(fixture)
    clone = fixture.repo / "nested"
    subprocess.run(
        ["git", "clone", "-q", str(fixture.repo), str(clone)],
        check=True, capture_output=True, text=True,
    )
    # The clone is a main checkout of its own repository; the entry names the outer
    # one, so this card's worktree is not covered by it.
    target = clone / ".worktrees" / task_id
    target.parent.mkdir(mode=0o700, exist_ok=True)
    _git(clone, "worktree", "add", "--detach", str(target), "HEAD")
    grant, refusal = _resolve(
        fixture, _opt_in_section(fixture.repo, fixture.images),
        workspace=str(target), task_id=task_id, db_path=db_path)
    assert grant is None and refusal == "workspace_not_granted"


def test_opt_in_rechecks_held_identity_before_granting(fixture, monkeypatch):
    task_id, db_path, target = _task_worktree(fixture)
    real = wep._held_directory
    calls = {"n": 0}

    def drifting(path):
        held = real(path)
        calls["n"] += 1
        # The anchor, the worktree, then the pre-grant recheck: only the last drifts.
        if held is not None and calls["n"] > 2:
            return dict(held, inode=held["inode"] + 1)
        return held

    monkeypatch.setattr(wep, "_held_directory", drifting)
    grant, refusal = _resolve(
        fixture, _opt_in_section(fixture.repo, fixture.images),
        workspace=str(target), task_id=task_id, db_path=db_path)
    assert grant is None and refusal.startswith("workspace_not_granted")


def test_review_authority_requires_the_granted_candidate_head(fixture, monkeypatch):
    task_id, db_path, target = _task_worktree(fixture, rev=fixture.base)
    section = _opt_in_section(fixture.repo, fixture.images)
    pair = {"base": fixture.base, "head": fixture.base}
    monkeypatch.setattr(wep, "resolve_review_context", lambda *_a, **_k: ("review", pair))
    grant, refusal = _resolve(
        fixture, section, workspace=str(target), task_id=task_id, db_path=db_path)
    assert refusal is None and grant is not None
    assert grant.review == pair

    # The workspace moved off the candidate: metadata may still start a worker, but
    # no verifier gets to run there.
    monkeypatch.setattr(
        wep, "resolve_review_context",
        lambda *_a, **_k: ("review", {"base": fixture.base, "head": fixture.head}))
    grant, refusal = _resolve(
        fixture, section, workspace=str(target), task_id=task_id, db_path=db_path)
    assert grant is None and refusal == "candidate_workspace_unavailable"

    monkeypatch.setattr(wep, "resolve_review_context", lambda *_a, **_k: ("review", None))
    grant, refusal = _resolve(
        fixture, section, workspace=str(target), task_id=task_id, db_path=db_path)
    assert grant is None and refusal == "candidate_workspace_unavailable"


def test_materialized_review_source_must_be_the_reviewed_commit(fixture, monkeypatch):
    monkeypatch.setattr(
        wep, "resolve_review_context",
        lambda *_a, **_k: ("review", {"base": fixture.base, "head": fixture.head}))
    authority = _authority(fixture)
    assert authority.role == "review"
    # Inspection and verification describe the same immutable source; dirt refuses.
    with pytest.raises(wec.WorkerExecutionRefused) as inspected:
        wes._scan_source(authority)
    assert inspected.value.code == "source_changed"
    run_root = fixture.root / "run"
    run_root.mkdir()
    with pytest.raises(wec.WorkerExecutionRefused) as excinfo:
        wes._materialize_source(authority, run_root)
    assert excinfo.value.code == "source_changed"

    _git(fixture.repo, "reset", "-q")
    _git(fixture.repo, "checkout", "--", "app.py")
    (fixture.repo / "notes.txt").unlink()
    clean_root = fixture.root / "clean-run"
    clean_root.mkdir()
    snapshot, _source_dir = wes._materialize_source(authority, clean_root)
    assert snapshot.head == fixture.head

    # The candidate moved after the grant was retained: the same authority may not
    # copy the new HEAD and call it the reviewed commit.
    (fixture.repo / "app.py").write_text("print('moved on')\n", encoding="utf-8")
    _git(fixture.repo, "commit", "-qam", "move on")
    moved_root = fixture.root / "moved-run"
    moved_root.mkdir()
    with pytest.raises(wec.WorkerExecutionRefused) as excinfo:
        wes._materialize_source(authority, moved_root)
    assert excinfo.value.code == "source_changed"


def test_review_inspection_refuses_staged_bytes_restored_in_worktree(fixture, monkeypatch):
    _git(fixture.repo, "add", "-A")
    _git(fixture.repo, "commit", "-qm", "clean reviewed candidate")
    head = _git(fixture.repo, "rev-parse", "HEAD")
    monkeypatch.setattr(
        wep, "resolve_review_context",
        lambda *_a, **_k: ("review", {"base": fixture.base, "head": head}))
    authority = _authority(fixture)
    grant = SimpleNamespace(task_id="review", run_id=7, profile="reviewer", preparation_id="probe")
    expected = wes._inspect_summary(grant, authority)
    path = fixture.repo / "app.py"
    committed = path.read_bytes()
    assert wes._scan_source(authority).entry("app.py").digest == "sha256:" + wec.sha256_hex(committed)

    path.write_bytes(b"staged bytes are not the reviewed commit\n")
    _git(fixture.repo, "add", "app.py")
    path.write_bytes(committed)
    assert _git(fixture.repo, "status", "--porcelain", "--", "app.py") == "MM app.py"
    for inspect in (
        lambda: wes._inspect_summary(grant, authority),
        lambda: wes._scan_source(authority, from_commit=True),
    ):
        with pytest.raises(wec.WorkerExecutionRefused) as refused:
            inspect()
        assert refused.value.code == "source_changed"
        assert f"frozen index diverges from bound commit {head}" in str(refused.value)

    _git(fixture.repo, "add", "app.py")
    clean = wes._inspect_summary(grant, authority)
    assert clean["git"]["head"] == head and clean["source_digest"] == expected["source_digest"]


def test_materialized_review_source_refuses_index_flags_that_hide_changes(
    fixture, monkeypatch,
):
    """`assume-unchanged`/`skip-worktree` make a modified file report clean.

    Without this guard the copy would carry working-tree bytes that are not in the
    reviewed commit, while `git diff --quiet HEAD` said the tree matched.
    """
    monkeypatch.setattr(
        wep, "resolve_review_context",
        lambda *_a, **_k: ("review", {"base": fixture.base, "head": fixture.head}))
    authority = _authority(fixture)

    for index, flag in enumerate(("--assume-unchanged", "--skip-worktree")):
        run_root = fixture.root / f"flagged-run-{index}"
        run_root.mkdir()
        _git(fixture.repo, "update-index", flag, "app.py")
        (fixture.repo / "app.py").write_text("print('swapped')\n", encoding="utf-8")
        with pytest.raises(wec.WorkerExecutionRefused) as excinfo:
            wes._materialize_source(authority, run_root)
        assert excinfo.value.code == "source_changed", flag
        assert "index flags" in str(excinfo.value), flag

        _git(fixture.repo, "update-index", flag.replace("--", "--no-"), "app.py")
        _git(fixture.repo, "checkout", "--", "app.py")


def test_review_materialization_preserves_each_committed_file_mode(fixture, monkeypatch):
    script = fixture.repo / "a.sh"
    script.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    script.chmod(0o755)
    (fixture.repo / "z.txt").write_text("plain\n", encoding="utf-8")
    _git(fixture.repo, "add", "-A")
    _git(fixture.repo, "commit", "-qm", "mixed executable modes")
    head = _git(fixture.repo, "rev-parse", "HEAD")
    monkeypatch.setattr(
        wep, "resolve_review_context",
        lambda *_a, **_k: ("review", {"base": fixture.base, "head": head}))
    authority = _authority(fixture)
    inspected = wes._scan_source(authority)
    run_root = fixture.root / "mixed-mode-run"
    run_root.mkdir()
    snapshot, source = wes._materialize_source(authority, run_root)

    assert snapshot.source_digest == inspected.source_digest
    assert snapshot.entry("a.sh").executable is True
    assert snapshot.entry("z.txt").executable is False
    assert (source / "a.sh").stat().st_mode & 0o777 == 0o755
    assert (source / "z.txt").stat().st_mode & 0o777 == 0o644
    assert (source / "a.sh").read_bytes() == script.read_bytes()


@pytest.mark.parametrize("drift", ["none", "worktree", "index"])
def test_review_verifies_the_inspected_digest_with_eol_normalization(fixture, monkeypatch, drift):
    from hermes_cli import worker_execution_podman as backend

    (fixture.repo / ".gitattributes").write_text("*.txt text eol=crlf\n", encoding="utf-8")
    (fixture.repo / "normalized.txt").write_bytes(b"first\nsecond\n")
    _git(fixture.repo, "add", "-A")
    _git(fixture.repo, "commit", "-qm", "normalized candidate")
    head = _git(fixture.repo, "rev-parse", "HEAD")
    (fixture.repo / "normalized.txt").unlink()
    _git(fixture.repo, "checkout", "--", "normalized.txt")
    assert (fixture.repo / "normalized.txt").read_bytes() == b"first\r\nsecond\r\n"
    monkeypatch.setattr(
        wep, "resolve_review_context",
        lambda *_a, **_k: ("review", {"base": fixture.base, "head": head}))
    authority = _authority(fixture, recipes={"check": {
        "image": PINNED_PY, "argv": ["/bin/true"], "timeout_seconds": 30, "services": [],
    }})
    grant = SimpleNamespace(task_id="review", run_id=7, profile="reviewer", preparation_id="probe")
    inspected = wes._inspect_summary(grant, authority)
    page = wes._inspect_read({
        "path": "normalized.txt", "start_line": 2, "line_count": 1,
        "expected_source_digest": inspected["source_digest"],
    }, authority)
    assert page["text"] == "second\n"
    assert page["next_line"] is None
    assert page["source_digest"] == inspected["source_digest"]
    monkeypatch.setattr(we, "_authorize_execution", lambda: (grant, authority))
    monkeypatch.setattr(we, "_require_execution_approval", lambda *a, **kw: None)
    monkeypatch.setattr(we, "_reauthorize_live_claim", lambda *a: None)
    ran = []

    def run_verification(**kwargs):
        ran.append(kwargs["source_dir"])
        assert (kwargs["source_dir"] / "normalized.txt").read_bytes() == b"first\nsecond\n"
        if drift != "none":
            (fixture.repo / "normalized.txt").write_bytes(b"changed\r\n")
            if drift == "index":
                _git(fixture.repo, "add", "normalized.txt")
        return {"ok": True, "accepted": True, "cleanup_ok": True}

    monkeypatch.setattr(backend, "run_verification", run_verification)
    result = json.loads(we.worker_verify({"recipe": "check", "source_digest": inspected["source_digest"]}))
    assert len(ran) == 1
    if drift == "none":
        assert result["accepted"] is True, result
        assert result["source_digest"] == inspected["source_digest"]
        assert result["head"] == head
    else:
        assert result["accepted"] is False
        assert result["error"] == "source_changed"


@pytest.mark.parametrize("replacement", ["deleted", "symlink", "directory"])
def test_review_materialization_ignores_worktree_deletion_and_type_changes(
    fixture, monkeypatch, replacement,
):
    committed = b"print('reviewed commit')\n"
    path = fixture.repo / "gone.py"
    path.write_bytes(committed)
    path.chmod(0o755)
    link = fixture.repo / "docs" / "link"
    link.symlink_to("../gone.py")
    _git(fixture.repo, "add", "-A")
    _git(fixture.repo, "commit", "-qm", "reviewed files and link")
    head = _git(fixture.repo, "rev-parse", "HEAD")
    monkeypatch.setattr(
        wep, "resolve_review_context",
        lambda *_a, **_k: ("review", {"base": fixture.base, "head": head}))
    (fixture.repo / "extra.txt").write_bytes(b"granted extra\n")
    authority = _authority(fixture, extras=["extra.txt"])
    expected = wes._scan_source(authority)
    tracked = wes._git_tracked

    def replace_after_cleanliness_proof(git):
        entries = tracked(git)
        path.unlink()
        if replacement == "symlink":
            path.symlink_to("app.py")
        elif replacement == "directory":
            path.mkdir()
        link.unlink()
        link.write_bytes(b"not the committed link\n")
        return entries

    monkeypatch.setattr(wes, "_git_tracked", replace_after_cleanliness_proof)
    run_root = fixture.root / "replaced-run"
    run_root.mkdir()
    snapshot, source = wes._materialize_source(authority, run_root)

    assert snapshot.source_digest == expected.source_digest
    assert snapshot.entry("gone.py") == expected.entry("gone.py")
    assert not (source / "gone.py").is_symlink()
    assert (source / "gone.py").read_bytes() == committed
    assert (source / "gone.py").stat().st_mode & 0o777 == 0o755
    assert (source / "docs" / "link").readlink() == Path("../gone.py")
    assert (source / "extra.txt").read_bytes() == b"granted extra\n"


def test_implementation_materialization_preserves_working_tree_edits(fixture):
    authority = _authority(fixture)
    assert authority.role == "implementation"
    inspected = wes._scan_source(authority)
    run_root = fixture.root / "implementation-run"
    run_root.mkdir()
    snapshot, source = wes._materialize_source(authority, run_root)

    assert (source / "app.py").read_bytes() == b"print('dirty')\n"
    assert (source / "notes.txt").read_bytes() == b"staged\n"
    assert snapshot.source_digest == inspected.source_digest
    assert snapshot.entry("app.py").digest == inspected.entry("app.py").digest


def test_review_many_files_use_bounded_git_batches(fixture, monkeypatch):
    for index in range(64):
        (fixture.repo / f"small-{index:03}.bin").write_bytes(
            b"\x00\n" + bytes([index]) + b"\r\ncommitted bytes\n")
    _git(fixture.repo, "add", "-A")
    _git(fixture.repo, "commit", "-qm", "many small blobs")
    head = _git(fixture.repo, "rev-parse", "HEAD")
    monkeypatch.setattr(
        wep, "resolve_review_context",
        lambda *_a, **_k: ("review", {"base": fixture.base, "head": head}))
    authority = _authority(fixture)
    # The previous per-file path is the byte oracle, outside the measured scan.
    expected = {}
    for record in _git(fixture.repo, "ls-files", "--stage").splitlines():
        metadata, name = record.split("\t")
        oid = metadata.split()[1]
        expected[name] = subprocess.run(
            ["git", "-C", str(fixture.repo), "cat-file", "blob", oid],
            check=True, capture_output=True,
        ).stdout
    calls = []
    run = wes.SyntheticGit.run

    def record(self, args, **kwargs):
        calls.append(args)
        return run(self, args, **kwargs)

    monkeypatch.setattr(wes.SyntheticGit, "run", record)
    source = fixture.root / "many-files-copy"
    source.mkdir()
    snapshot = wes._scan_source(authority, materialize=source)
    assert {entry.path for entry in snapshot.entries} == set(expected)
    for entry in snapshot.entries:
        assert (source / entry.path).read_bytes() == expected[entry.path]
        assert entry.size == len(expected[entry.path])
        assert entry.digest == "sha256:" + wec.sha256_hex(expected[entry.path])
    cat_file_calls = [args for args in calls if args[0] == "cat-file"]
    print(f"frozen scan: files={len(expected)}, run={len(calls)}, cat-file={len(cat_file_calls)}")
    assert len(cat_file_calls) <= 2
    assert len(calls) <= 8  # Includes the frozen-index/commit equality precondition.


def test_review_blob_bound_is_checked_before_buffering(fixture, monkeypatch):
    _git(fixture.repo, "add", "-A")
    _git(fixture.repo, "commit", "-qm", "clean candidate")
    head = _git(fixture.repo, "rev-parse", "HEAD")
    monkeypatch.setattr(
        wep, "resolve_review_context",
        lambda *_a, **_k: ("review", {"base": fixture.base, "head": head}))
    authority = _authority(fixture)
    first_oid = _git(fixture.repo, "rev-parse", "HEAD:app.py")
    oversized_oid = _git(fixture.repo, "rev-parse", "HEAD:docs/readme.md")
    last_oid = _git(fixture.repo, "rev-parse", "HEAD:notes.txt")
    monkeypatch.setattr(wes, "MAX_INVENTORY_BYTES", (fixture.repo / "app.py").stat().st_size)
    calls = []
    run = wes.SyntheticGit.run

    def record(self, args, **kwargs):
        if args[0] == "cat-file":
            calls.append((args, kwargs.get("input")))
        return run(self, args, **kwargs)

    monkeypatch.setattr(wes.SyntheticGit, "run", record)
    run_root = fixture.root / "bounded-run"
    run_root.mkdir()
    with pytest.raises(wec.WorkerExecutionRefused) as excinfo:
        wes._materialize_source(authority, run_root)
    assert excinfo.value.code == "source_too_large"
    assert calls == [(
        ["cat-file", "--batch-check=%(objectsize)"],
        "".join(f"{oid}\n{oid}^{{blob}}\n" for oid in (
            first_oid, oversized_oid, last_oid,
        )).encode("ascii"),
    )]


@pytest.mark.parametrize(
    ("flag", "change"),
    [
        ("--assume-unchanged", "bytes"),
        ("--skip-worktree", "bytes"),
        ("--assume-unchanged", "link"),
    ],
)
def test_materialized_review_refuses_flagged_content_without_mutating_source(
    fixture, monkeypatch, flag, change,
):
    _git(fixture.repo, "reset", "-q")
    _git(fixture.repo, "checkout", "--", "app.py")
    (fixture.repo / "notes.txt").unlink()
    os.symlink("app.py", fixture.repo / "alias")
    _git(fixture.repo, "add", "alias")
    _git(fixture.repo, "commit", "-qm", "candidate link")
    fixture.head = _git(fixture.repo, "rev-parse", "HEAD")
    monkeypatch.setattr(
        wep, "resolve_review_context",
        lambda *_a, **_k: ("review", {"base": fixture.base, "head": fixture.head}))
    authority = _authority(fixture)
    if flag is not None:
        _git(fixture.repo, "update-index", flag, "alias" if change == "link" else "app.py")
    if change == "bytes":
        (fixture.repo / "app.py").write_bytes(b"print('altered')\n")
    elif change == "link":
        (fixture.repo / "alias").unlink()
        os.symlink("./app.py", fixture.repo / "alias")
    _git(fixture.repo, "diff", "--quiet", "HEAD", "--")
    index_before = (fixture.repo / ".git" / "index").read_bytes()
    bytes_before = (fixture.repo / "app.py").read_bytes()
    mode_before = (fixture.repo / "app.py").stat().st_mode
    link_before = os.readlink(fixture.repo / "alias")
    run_root = fixture.root / "run"
    run_root.mkdir()
    with pytest.raises(wec.WorkerExecutionRefused) as excinfo:
        wes._materialize_source(authority, run_root)
    assert excinfo.value.code == "source_changed"
    assert (fixture.repo / ".git" / "index").read_bytes() == index_before
    assert (fixture.repo / "app.py").read_bytes() == bytes_before
    assert (fixture.repo / "app.py").stat().st_mode == mode_before
    assert os.readlink(fixture.repo / "alias") == link_before


@pytest.mark.parametrize("object_format", ["sha1", "sha256"])
def test_review_committed_tree_supports_both_object_formats(fixture, monkeypatch, object_format):
    repo = fixture.root / "candidate"
    repo.mkdir()
    _git(repo, "init", "-q", f"--object-format={object_format}")
    (repo / "plain.txt").write_bytes(b"candidate\n")
    (repo / "run.sh").write_bytes(b"#!/bin/sh\nexit 0\n")
    (repo / "run.sh").chmod(0o755)
    os.symlink("./plain.txt", repo / "alias")
    _git(repo, "add", ".")
    _git(repo, "-c", "user.name=Fixture", "-c", "user.email=fixture@example.invalid",
         "commit", "-qm", "candidate")
    fixture.repo = repo
    fixture.head = _git(repo, "rev-parse", "HEAD")
    fixture.base = fixture.head
    monkeypatch.setattr(
        wep, "resolve_review_context",
        lambda *_a, **_k: ("review", {"base": fixture.base, "head": fixture.head}))
    (repo / "extra.txt").write_bytes(b"granted extra\n")
    authority = _authority(fixture, extras=["extra.txt"])
    index_before = (repo / ".git" / "index").read_bytes()
    inspected = wes._scan_source(authority)
    run_root = fixture.root / "run"
    run_root.mkdir()
    snapshot, source_dir = wes._materialize_source(authority, run_root)
    assert snapshot.head == fixture.head
    assert snapshot.source_digest == inspected.source_digest
    assert (source_dir / "plain.txt").read_bytes() == (repo / "plain.txt").read_bytes()
    assert (source_dir / "plain.txt").stat().st_mode & 0o777 == 0o644
    assert (source_dir / "run.sh").read_bytes() == (repo / "run.sh").read_bytes()
    assert (source_dir / "run.sh").stat().st_mode & 0o777 == 0o755
    assert (source_dir / "alias").is_symlink()
    assert os.readlink(source_dir / "alias") == "./plain.txt"
    assert (source_dir / "extra.txt").read_bytes() == b"granted extra\n"
    assert (repo / ".git" / "index").read_bytes() == index_before

    # Clean flagged indexes are refused too: they cannot attest review evidence.
    _git(repo, "update-index", "--assume-unchanged", "run.sh", "alias")
    _git(repo, "update-index", "--skip-worktree", "plain.txt")
    flagged_index = (repo / ".git" / "index").read_bytes()
    with pytest.raises(wec.WorkerExecutionRefused) as refused:
        wes._scan_source(authority)
    assert refused.value.code == "source_changed"
    assert "index flags" in str(refused.value)
    assert (repo / ".git" / "index").read_bytes() == flagged_index
