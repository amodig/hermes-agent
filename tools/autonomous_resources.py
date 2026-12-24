#!/usr/bin/env python3
"""Host boundary that keeps autonomous Hermes work out of the interactive cgroup.

An interactive OMP session and its agent controls share one memory cgroup, so a
runaway autonomous worker inside that cgroup can OOM the editor and the desktop
app next to it (amodig/hermes-cto#50). Autonomy therefore gets its own
aggregate, placed as a *sibling* of the interactive slices directly under the
user manager, with at most two workers in the aggregate.

This module is the single decision point:

* :func:`check_autonomous_boundary` -- launch admission.  Every autonomous
  launch calls it (with its own PID) before expensive preparation, and again
  immediately before it hands the worker its grant.
* :func:`check_autonomous_worker` -- post-start verification that a PID really
  landed in its own worker scope inside that aggregate.

Both read real systemd properties and real cgroup membership; neither trusts
``Slice=``, a cached capability probe, or a unit-file declaration.  The slot
itself is enforced by systemd (``ConcurrencyHardMax=2``), not here: this module
refuses a launch when both slots are busy, but the atomic authority that
resolves racing launchers at the capacity boundary is systemd's native
concurrency limit on the slice.

Failure policy is fail-closed.  A missing unit, a pending daemon reload, an
unsupported property, an unreadable cgroup, or incomplete cgroup visibility all
refuse the launch rather than fall back to the interactive slice.  There is no
hostname check and no environment variable that disables the boundary.

This module is deliberately stdlib-only, because hermes-cto's read-only host
verifier imports it by file path without booting Hermes.  It must not import
``tools.process_registry`` or any other runtime package.
"""
from __future__ import annotations

import os
import re
import selectors
import stat
import subprocess
import sys
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict, List, Mapping, NoReturn, Optional

GIB = 1024 ** 3
PROC_ROOT = Path("/proc")
CGROUP_ROOT = Path("/sys/fs/cgroup")

LIMITS = ("MemoryHigh", "MemoryMax", "MemorySwapMax")
CGROUP_LIMITS = ("memory.high", "memory.max", "memory.swap.max")
UNLIMITED = 4294967295  # systemd's "no limit" for uint32 unit properties

#: Aggregate holding every autonomous Hermes process.  Sibling of the
#: interactive slices, directly beneath the user manager.
AUTONOMOUS_SLICE = "autonomous.slice"
#: Worker sub-slice.  Nested inside the aggregate on purpose: its only bounded
#: parent is autonomy, never an interactive slice.  systemd nests ``foo-bar.slice``
#: under ``foo.slice`` from the name alone.
AUTONOMOUS_WORKERS_SLICE = "autonomous-workers.slice"

#: Gateway and worker slice both carry the full aggregate budget; the effective
#: bound is the minimum along the tree, so the workers slice cannot widen it.
AUTONOMOUS_LIMITS = {"MemoryHigh": 2 * GIB, "MemoryMax": 3 * GIB, "MemorySwapMax": 1 * GIB}
WORKER_SLICE_LIMITS = dict(AUTONOMOUS_LIMITS)
GATEWAY_LIMITS = dict(AUTONOMOUS_LIMITS)
#: Trial capacity: two autonomous workers total, one per profile under the
#: dispatcher cap. Soft stays unlimited so a full slice refuses immediately
#: instead of queueing behind an already claimed board card.
WORKERS_CONCURRENCY_HARD_MAX = 2
WORKERS_CONCURRENCY_SOFT_MAX = UNLIMITED
#: Human-readable form of the soft-limit requirement, for diagnostics.
SOFT_MAX_UNLIMITED_LABEL = f"unlimited ({WORKERS_CONCURRENCY_SOFT_MAX})"

GATEWAY_UNIT_PREFIX = "hermes-gateway"
GATEWAY_UNIT_SUFFIX = ".service"
WORKER_SCOPE_PREFIX = "hermes-worker-"
WORKER_SCOPE_SUFFIX = ".scope"
GATEWAY_OOMPOLICY = "kill"

UNIT_PROPERTIES = (
    "Id",
    *LIMITS,
    "LoadState",
    "ActiveState",
    "NeedDaemonReload",
    "Slice",
    "ControlGroup",
    "MainPID",
    "OOMPolicy",
    "ConcurrencyHardMax",
    "ConcurrencySoftMax",
    "ManagedOOMMemoryPressure",
    "ManagedOOMSwap",
)
OOM_POLICY_PROPERTIES = ("ManagedOOMMemoryPressure", "ManagedOOMSwap")
#: ``auto`` is systemd's "unset"; only an explicit/effective ``kill`` is policy.
OOM_KILL = "kill"

BOUNDARY_DIAGNOSTIC = "autonomous resource boundary unavailable"
SLOT_DIAGNOSTIC = "autonomous worker slot occupied"


class AutonomousResourceUnavailable(RuntimeError):
    """The host does not present the reviewed autonomous boundary.

    Infrastructure, never a property of the work being launched: callers that
    keep per-job retry budgets must not charge it (a card parked ``blocked``
    because the host policy drifted is not a task failure).
    """


class AutonomousWorkerBusy(AutonomousResourceUnavailable):
    """The single autonomous worker slot is already occupied.

    A hold, not a fault: the surviving worker keeps running, and the next
    launch succeeds once the whole scope has emptied.
    """


def _fail(detail: str, *, slot: bool = False) -> NoReturn:
    prefix = SLOT_DIAGNOSTIC if slot else BOUNDARY_DIAGNOSTIC
    raise (AutonomousWorkerBusy if slot else AutonomousResourceUnavailable)(
        f"{prefix}: {detail}"
    )


def _require(condition, detail: str, *, slot: bool = False) -> None:
    if not condition:
        _fail(detail, slot=slot)


# --------------------------------------------------------------------------
# Generic cgroup readers (also imported by hermes-cto's read-only host verifier)
# --------------------------------------------------------------------------

def process_cgroup(proc, pid) -> str:
    """Unified (cgroup v2) cgroup path of *pid*, read from its ``/proc`` entry.

    Raises ``FileNotFoundError`` when the PID has exited: callers walking a
    live tree treat that as a short-lived descendant, not as a policy failure.
    """
    for line in (Path(proc) / str(pid) / "cgroup").read_text(encoding="utf-8-sig").splitlines():
        if line.startswith("0::"):
            return line[3:]
    _fail(f"PID {pid}: unified cgroup missing")


def contained(path: str, group: str) -> bool:
    """Path-boundary containment; a bare prefix sibling (``foo.slice`` under
    ``foo``) is not a child."""
    _require(path.startswith("/") and group.startswith("/"), "invalid cgroup path")
    group = group.rstrip("/")
    return path == group or path.startswith(group + "/")


def check_ancestors(root, group: str, expected: Mapping[str, object]) -> dict:
    """Walk *group*'s ancestors to the host root, reporting every limit.

    The innermost cgroup's kernel limits must equal *expected* exactly, so a
    systemd property that never reached the kernel is a failure, and every
    finite ancestor is reported so the caller can see which one wins.
    """
    _require(group.startswith("/") and ".." not in Path(group).parts,
             "invalid cgroup path")
    root = Path(root)
    directory = root / group.lstrip("/")
    effective = [None, None, None]
    rows: list[dict] = []
    while directory != root:
        try:
            values = [(directory / key).read_text(encoding="utf-8-sig").strip() for key in CGROUP_LIMITS]
        except OSError as exc:
            _fail(f"{group}: cgroup limits unreadable ({exc})")
        if not rows:
            _require(
                values == [
                    "max" if expected[key] == "infinity" else str(expected[key])
                    for key in LIMITS
                ],
                f"{group}: kernel limits differ from systemd properties",
            )
        for index, value in enumerate(values):
            if value != "max":
                try:
                    number = int(value)
                except ValueError:
                    _fail(f"{group}: unrecognised kernel limit {value!r}")
                effective[index] = number if effective[index] is None else min(effective[index], number)
        rows.append({
            "cgroup": "/" + str(directory.relative_to(root)),
            **dict(zip(CGROUP_LIMITS, values)),
            "memory.current": _read_or_none(directory / "memory.current"),
        })
        directory = directory.parent
    return {"ancestors": rows, "effective_limits": dict(zip(CGROUP_LIMITS, effective))}


def _read_or_none(path: Path) -> Optional[str]:
    try:
        return path.read_text(encoding="utf-8-sig").strip()
    except OSError:
        return None


def user_manager_root(group: str) -> str:
    """Cgroup path of the systemd user manager that owns *group*.

    Taken as the prefix through the first ``.service`` component, which is the
    manager instance (``user@1000.service``) above every slice in the hierarchy.
    """
    parts = Path(group).parts
    for index, part in enumerate(parts):
        if part.endswith(".service"):
            return "/" + "/".join(parts[1:index + 1])
    _fail(f"{group}: no user-manager service in the cgroup path")


def _cgroup_populated(directory: Path) -> Optional[bool]:
    """Whether *directory* holds processes, directly or through descendants.

    ``cgroup.procs`` alone cannot answer this: a scope whose only processes sit in
    a nested child reports an empty ``cgroup.procs`` while it is still busy, and
    treating that as "empty" would hand the same slot to another worker.
    ``cgroup.events`` reports ``populated`` for the whole subtree.

    ``None`` means the question could not be answered at all. Callers must treat
    that as a failure rather than as a free slot: reading "unknown" as "empty" is
    exactly how a surviving worker is handed away, and a missing worker is not
    observable afterwards.
    """
    try:
        for line in (directory / "cgroup.events").read_text(encoding="utf-8-sig").splitlines():
            key, _, value = line.partition(" ")
            if key == "populated":
                return value.strip() == "1" if value.strip() in ("0", "1") else None
    except OSError:
        pass
    # No `cgroup.procs` fallback: an empty parent process list says nothing about a
    # nested descendant, and `cgroup.events` is the only per-subtree answer. Falling
    # back to it would read a busy scope as free exactly when a survivor matters.
    return None


def live_worker_scope_cgroups(root, manager_group: str) -> list[str]:
    """Cgroups of LIVE Hermes worker scopes under *manager_group*.

    Discovered from the cgroup tree rather than from gateway ancestry: a granted
    worker outlives the gateway that launched it, and reparenting takes it out of
    the replacement gateway's process tree -- exactly the survivor the slot must
    keep counting.
    """
    _require(
        manager_group.startswith("/") and ".." not in Path(manager_group).parts,
        "invalid cgroup path",
    )
    root = Path(root)
    directory = root / manager_group.lstrip("/")
    found: list[str] = []
    for candidate in sorted(directory.rglob(f"{WORKER_SCOPE_PREFIX}*{WORKER_SCOPE_SUFFIX}")):
        if not candidate.is_dir():
            continue
        populated = _cgroup_populated(candidate)
        _require(
            populated is not None,
            f"{candidate}: population evidence is unreadable, so the worker slot "
            "cannot be shown to be free",
        )
        if populated:
            found.append("/" + str(candidate.relative_to(root)))
    return found


# --------------------------------------------------------------------------
# Topology and host snapshot
# --------------------------------------------------------------------------

@dataclass(frozen=True)
class _Contract:
    """The unit names and limits a validation run expects.

    Production uses :data:`_LIVE_CONTRACT`.  Tests and the disposable smoke pass
    their own through the private validators so a fixture's UUID-named transient
    slices can be checked with real cgroup data; the public entry points never
    accept a contract, so nothing in production can relax the reviewed values.
    """

    aggregate_unit: str = AUTONOMOUS_SLICE
    workers_unit: str = AUTONOMOUS_WORKERS_SLICE
    aggregate_limits: Mapping[str, object] = field(default_factory=lambda: dict(AUTONOMOUS_LIMITS))
    worker_limits: Mapping[str, object] = field(default_factory=lambda: dict(WORKER_SLICE_LIMITS))
    gateway_limits: Mapping[str, object] = field(default_factory=lambda: dict(GATEWAY_LIMITS))
    workers_concurrency_hard_max: int = WORKERS_CONCURRENCY_HARD_MAX
    gateway_unit_prefix: str = GATEWAY_UNIT_PREFIX


_LIVE_CONTRACT = _Contract()


def live_contract() -> _Contract:
    """The contract autonomous launches must satisfy.

    Read at every call rather than captured at import, so the scope target
    follows the contract instead of a constant that a fixture cannot retarget.
    Callers may never pass a contract of their own: the reviewed production
    values stay the only ones the real entry points use.
    """
    return _LIVE_CONTRACT


@dataclass(frozen=True)
class _Snapshot:
    """Everything a validation run is allowed to read.

    Tests build this over private cgroup/proc fixtures and a synthetic systemd
    property map, so the rules are exercised without a live user manager.
    Production reads it from the host through :func:`_live_snapshot`.
    """

    proc_root: Path = PROC_ROOT
    cgroup_root: Path = CGROUP_ROOT
    units: Mapping[str, Mapping[str, str]] = field(default_factory=dict)
    system_units: Mapping[str, Mapping[str, str]] = field(default_factory=dict)
    oomd_active: Optional[bool] = None
    oomd_dump: Optional[str] = None
    observed_at: Optional[float] = None


def _user_manager_env() -> dict[str, str]:
    """Reach the same owned user bus as scoped spawns from a system service.

    This verifier is imported standalone by the CTO host check, so it cannot
    import process_registry's equivalent bus derivation. Revalidate the socket
    on each read; an inaccessible bus still fails closed at the systemctl check.
    """
    env = dict(os.environ)
    if sys.platform != "linux":
        return env

    def owned_runtime(path: Path) -> bool:
        try:
            info = path.lstat()
            return (
                path.is_absolute() and stat.S_ISDIR(info.st_mode)
                and info.st_uid == os.getuid() and info.st_mode & 0o022 == 0  # windows-footgun: ok — behind the Linux-only return above
            )
        except OSError:
            return False

    configured = env.get("XDG_RUNTIME_DIR")
    runtime = (
        Path(configured) if configured and owned_runtime(Path(configured))
        else Path(f"/run/user/{os.getuid()}")  # windows-footgun: ok — behind the Linux-only return above
    )
    if not owned_runtime(runtime):
        return env
    bus = runtime / "bus"
    try:
        info = bus.lstat()
    except OSError:
        return env
    if stat.S_ISSOCK(info.st_mode) and info.st_uid == os.getuid():  # windows-footgun: ok — behind the Linux-only return above
        env["XDG_RUNTIME_DIR"] = str(runtime)
        env["DBUS_SESSION_BUS_ADDRESS"] = f"unix:path={bus}"
    return env


def _show_units(names, *, system: bool = False) -> dict[str, dict[str, str]]:
    """Read *names*' properties from the user manager, or the system one.

    An unknown unit is reported by systemd as ``LoadState=not-found`` with exit
    status 0, so it stays in the map and fails the loaded check like any other
    missing policy -- an absent unit must not be indistinguishable from an
    unqueried one.
    """
    units: dict[str, dict[str, str]] = {}
    for name in names:
        try:
            completed = subprocess.run(
                ["systemctl", *(("show",) if system else ("--user", "show")),
                 "--property=" + ",".join(UNIT_PROPERTIES), "--", name],
                check=False, capture_output=True, text=True, timeout=30, stdin=subprocess.DEVNULL,
                env=None if system else _user_manager_env(),
            )
        except (OSError, subprocess.SubprocessError) as exc:
            _fail(f"cannot read {name} from the {'system' if system else 'user'} manager ({exc})")
        _require(completed.returncode == 0, f"systemctl show failed for {name}")
        properties = dict(
            line.split("=", 1) for line in completed.stdout.splitlines() if "=" in line
        )
        _require(properties, f"systemctl returned no properties for {name}")
        units[name] = properties
    return units


def _known_gateway_units(contract: _Contract) -> list[str]:
    try:
        completed = subprocess.run(
            ["systemctl", "--user", "list-units", "--all", "--no-legend", "--plain",
             f"{contract.gateway_unit_prefix}*"],
            check=False, capture_output=True, text=True, timeout=30, stdin=subprocess.DEVNULL,
            env=_user_manager_env(),
        )
    except (OSError, subprocess.SubprocessError) as exc:
        _fail(f"cannot enumerate {contract.gateway_unit_prefix}* units ({exc})")
    _require(completed.returncode == 0, "systemctl gateway enumeration failed")
    names = []
    for line in completed.stdout.splitlines():
        parts = line.split()
        if parts and parts[0].endswith(GATEWAY_UNIT_SUFFIX):
            names.append(parts[0])
    return sorted(set(names))


def _oomd_active() -> bool:
    try:
        completed = subprocess.run(
            ["systemctl", "show", "systemd-oomd.service",
             "--property=Id,LoadState,ActiveState,SubState,NeedDaemonReload"],
            check=False, capture_output=True, text=True, timeout=15, stdin=subprocess.DEVNULL,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        _fail(f"cannot establish systemd-oomd state ({exc})")
    _require(completed.returncode == 0, "systemctl systemd-oomd query failed")
    unit = dict(line.split("=", 1) for line in completed.stdout.splitlines() if "=" in line)
    _require(
        unit.get("Id") == "systemd-oomd.service" and unit.get("LoadState") == "loaded"
        and unit.get("NeedDaemonReload") == "no",
        "systemd-oomd state is missing or unsettled",
    )
    state = (unit.get("ActiveState"), unit.get("SubState"))
    _require(state in (("active", "running"), ("inactive", "dead")),
             f"systemd-oomd state is unknown or transitioning: {state}")
    return state == ("active", "running")


OOMD_DUMP_MAX_BYTES = 1024 * 1024
OBSERVATION_MAX_AGE = 30


def _oomd_dump() -> str:
    """Capture a complete textual dump, with bounded time and memory."""
    try:
        with subprocess.Popen(
            ["oomctl", "--no-pager", "dump"], stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
            env={"PATH": os.environ.get("PATH", os.defpath),
                 "LC_ALL": "C", "SYSTEMD_COLORS": "0"},
        ) as process:
            stdout = process.stdout
            if stdout is None:  # stdout=PIPE above; a lost pipe is a capture failure, fail closed
                _fail("oomctl dump has no stdout pipe")
            try:
                data = bytearray()
                deadline = time.monotonic() + 15
                with selectors.DefaultSelector() as selector:
                    selector.register(stdout, selectors.EVENT_READ)
                    while True:
                        remaining = deadline - time.monotonic()
                        _require(remaining > 0 and selector.select(remaining),
                                 "oomctl dump timed out")
                        chunk = os.read(stdout.fileno(),
                                        min(65536, OOMD_DUMP_MAX_BYTES + 1 - len(data)))
                        if not chunk:
                            break
                        data.extend(chunk)
                        _require(len(data) <= OOMD_DUMP_MAX_BYTES, "oomctl dump exceeds capture bound")
                _require(process.wait(timeout=max(0, deadline - time.monotonic())) == 0,
                         "oomctl dump failed (partial output is not evidence)")
                return data.decode("utf-8")
            finally:
                if process.poll() is None:
                    process.kill()
                    process.wait()
    except (OSError, subprocess.SubprocessError, UnicodeError) as exc:
        _fail(f"cannot read oomctl dump ({exc})")


def _valid_cgroup_path(path: str) -> bool:
    return (
        isinstance(path, str) and path.startswith("/") and not path.startswith("//")
        and (path == "/" or all(part not in ("", ".", "..") for part in path[1:].split("/")))
        and not any(ord(char) < 32 or ord(char) == 127 for char in path)
    )


def _parse_oomd_dump(text: Optional[str]) -> dict:
    """The complete systemd textual format, not a grep of possibly partial paths.

    Root pressure records omit protection/pgscan fields; root swap records refer
    to System Context. Unknown format versions refuse until explicitly reviewed.
    """
    if not (isinstance(text, str) and text.endswith("\n")
            and len(text.encode("utf-8")) <= OOMD_DUMP_MAX_BYTES):
        _fail("oomctl dump is missing, truncated or oversized")

    lines = iter(text.splitlines())
    number = r"\d+(?:\.\d+)?"
    size = rf"{number}[BKMGTPE]"
    duration = rf"(?:0|infinity|{number}(?:y|month|w|d|h|min|s|ms|us|µs|μs)(?: {number}(?:y|month|w|d|h|min|s|ms|us|µs|μs))*)"

    def expect(pattern):
        line = next(lines, None)
        _require(line is not None and re.fullmatch(pattern, line) is not None,
                 f"oomctl dump is incomplete or unrecognised: {line!r}")

    for pattern in (
        r"Dry Run: (?:yes|no)", rf"Swap Used Limit: {number}%",
        rf"Default Memory Pressure Limit: {number}%",
        rf"Default Memory Pressure Duration: {duration}", "System Context:",
        rf"\tMemory: Used: {size}, Total: {size}", rf"\tSwap: Used: {size}, Total: {size}",
        "Swap Monitored CGroups:",
    ):
        expect(pattern)
    targets = {"swap": [], "pressure": []}
    section = "swap"
    for line in lines:
        if line == "Memory Pressure Monitored CGroups:" and section == "swap":
            section = "pressure"
            continue
        _require(line.startswith("\tPath: "), f"unrecognised oomctl record: {line!r}")
        path = line[len("\tPath: "):]
        _require(_valid_cgroup_path(path) and path not in targets[section],
                 f"invalid or duplicate oomctl cgroup: {path!r}")
        targets[section].append(path)
        if section == "swap":
            expect(r"\t\tSwap Usage: \(see System Context\)" if path == "/"
                   else rf"\t\tSwap Usage: {size}")
            continue
        for pattern in (
            rf"\t\tMemory Pressure Limit: {number}%",
            rf"\t\tMemory Pressure Duration: {duration}",
            rf"\t\tPressure: Avg10: {number}, Avg60: {number}, Avg300: {number}, Total: {duration}",
            rf"\t\tCurrent Memory Usage: {size}",
        ):
            expect(pattern)
        if path != "/":
            for pattern in (
                rf"\t\tMemory Min: (?:{size}|infinity)",
                rf"\t\tMemory Low: (?:{size}|infinity)",
                r"\t\tPgscan: \d+", r"\t\tLast Pgscan: \d+",
            ):
                expect(pattern)
    _require(section == "pressure", "oomctl dump is missing the pressure section")
    return targets


def _ancestor_unit_names(manager_group: str) -> list[str]:
    return ["-.slice", *Path(manager_group).parts[1:]]


def _ancestor_units(names: list[str]) -> dict[str, dict[str, str]]:
    return _show_units(names, system=True)


def _live_snapshot(contract: _Contract = _LIVE_CONTRACT) -> _Snapshot:
    observed_at = time.monotonic()
    names = ["-.slice", contract.aggregate_unit, contract.workers_unit,
             *_known_gateway_units(contract)]
    units = _show_units(names)
    aggregate = _require_control_group(units[contract.aggregate_unit], "autonomous aggregate")
    system_units = _ancestor_units(_ancestor_unit_names(user_manager_root(aggregate)))
    active = _oomd_active()
    dump = _oomd_dump() if active else None
    _require(_oomd_active() == active, "systemd-oomd changed state during observation")
    return _Snapshot(units=units, system_units=system_units, oomd_active=active,
                     oomd_dump=dump, observed_at=observed_at)


# --------------------------------------------------------------------------
# Validation
# --------------------------------------------------------------------------

def _unit(snapshot: _Snapshot, name: str) -> Mapping[str, str]:
    properties = snapshot.units.get(name)
    if properties is None:
        _fail(f"host policy for {name} was not read")
    return properties


def _require_unit_policy(
    snapshot: _Snapshot, name: str, limits: Mapping[str, object], label: Optional[str] = None,
) -> Mapping[str, str]:
    """*name* must be loaded, settled, and carry exactly *limits*."""
    label = label or name
    unit = _unit(snapshot, name)
    _require(unit.get("LoadState") == "loaded", f"missing host policy: {label}")
    _require(unit.get("NeedDaemonReload") == "no", f"{label}: daemon reload pending")
    # A unit the manager only knows as a stub (queried once, never configured)
    # reports LoadState=loaded with unlimited defaults and no cgroup. Say what it
    # is: the rollout gate reads this message, and "drift" would send an operator
    # looking for a file that was never installed.
    if not unit.get("ControlGroup") and all(
        unit.get(key) == "infinity" for key in limits
    ):
        _fail(f"{label} is not installed on this host ({name})")
    for key, value in limits.items():
        _require(unit.get(key) == str(value), f"{label}: {key} drift (expected {value})")
    return unit


def _require_control_group(unit: Mapping[str, str], label: str) -> str:
    group = unit.get("ControlGroup", "")
    _require(
        _valid_cgroup_path(group) and group != "/",
        f"{label}: no usable cgroup",
    )
    return group


def _require_memory_controller(snapshot: _Snapshot) -> None:
    controllers = _read_or_none(snapshot.cgroup_root / "cgroup.controllers")
    _require(
        controllers is not None and "memory" in controllers.split(),
        "cgroup v2 memory controller is unavailable",
    )


def _require_visible(snapshot: _Snapshot, group: str) -> Path:
    """The cgroup we were told about must exist in the tree we can see.

    A sliced view of the hierarchy would otherwise let every property check pass
    while the process walk silently observed nothing.
    """
    directory = snapshot.cgroup_root / group.lstrip("/")
    _require(directory.is_dir(), f"{group}: not visible in this cgroup namespace")
    return directory


def _require_shared_ancestors_clean(
    snapshot: _Snapshot, group: str, expected: Mapping[str, object],
) -> dict:
    """No ancestor above the aggregate may share its failure domain.

    ``MemoryHigh``/``MemoryMax``/``MemorySwapMax`` above autonomy are shared
    budgets: OOM there can kill interactive work, which is the incident this
    boundary exists to prevent. With an active daemon, shared kill markings
    refuse before subscription; a proven inactive daemon only reports them.
    """
    report = check_ancestors(snapshot.cgroup_root, group, expected)
    shared = [row for row in report["ancestors"] if row["cgroup"] != group]
    for row in shared:
        for key in CGROUP_LIMITS:
            _require(
                row[key] == "max",
                f"shared ancestor {row['cgroup']} imposes {key}={row[key]} above {group}",
            )
    _require(type(snapshot.oomd_active) is bool, "systemd-oomd state was not established")
    _require(snapshot.observed_at is not None
             and 0 <= time.monotonic() - snapshot.observed_at <= OBSERVATION_MAX_AGE,
             "host OOM observation is missing or stale")
    manager = user_manager_root(group)
    # The two -.slice units share a name, NEVER a manager or cgroup identity.
    identities = [("system", "-.slice", "/")]
    identities += [("system", Path(row["cgroup"]).name, row["cgroup"]) for row in shared]
    identities.append(("user", "-.slice", manager))
    observed_policy = []
    kill_policy = []
    for owner, name, cgroup in identities:
        table = snapshot.system_units if owner == "system" else snapshot.units
        unit = table.get(name)
        label = f"{owner} {name} ({cgroup})"
        if unit is None:
            _fail(f"{label}: shared ancestor policy was not read")
        _require(unit.get("Id") == name and unit.get("ControlGroup") == cgroup,
                 f"{label}: shared ancestor identity mismatch")
        _require(unit.get("LoadState") == "loaded", f"{label}: shared ancestor is not loaded")
        _require(unit.get("ActiveState") in ("active", "inactive"),
                 f"{label}: shared ancestor state is unknown or transitioning")
        _require(unit.get("NeedDaemonReload") == "no", f"{label}: daemon reload pending")
        values = {key: unit.get(key) for key in OOM_POLICY_PROPERTIES}
        _require(all(value in ("auto", OOM_KILL) for value in values.values()),
                 f"{label}: missing or unknown OOM properties: {values}")
        entry = {"manager": owner, "unit": name, "cgroup": cgroup,
                 "effective": values, "views": {owner: dict(unit)}}
        observed_policy.append(entry)
        if OOM_KILL in values.values():
            kill_policy.append(entry)
    targets = _parse_oomd_dump(snapshot.oomd_dump) if snapshot.oomd_active else None
    shared_targets = {
        kind: [path for path in paths if path != group and contained(group, path)]
        for kind, paths in (targets or {}).items()
    }
    _require(not snapshot.oomd_active or (not kill_policy and not any(shared_targets.values())),
             f"systemd-oomd shared failure domain above {group}: "
             f"kill views={kill_policy}, effective targets={shared_targets}")
    return {
        **report, "shared": shared, "oomd_kill_candidates": kill_policy,
        "shared_oom_policy": observed_policy, "oomd_targets": targets,
    }


def _require_gateways(snapshot: _Snapshot, aggregate: str, contract: _Contract) -> list[dict]:
    """Every active gateway lives directly in the aggregate.

    A second gateway left behind in the interactive controls slice would keep
    dispatching workers into the interactive failure domain, so it fails here
    even when this process's own placement is fine.
    """
    gateways = []
    for name in sorted(snapshot.units):
        if not (name.startswith(contract.gateway_unit_prefix)
                and name.endswith(GATEWAY_UNIT_SUFFIX)):
            continue
        unit = snapshot.units[name]
        if unit.get("LoadState") != "loaded" or unit.get("ActiveState") != "active":
            continue
        _require(unit.get("NeedDaemonReload") == "no", f"{name}: daemon reload pending")
        for key, value in contract.gateway_limits.items():
            _require(unit.get(key) == str(value), f"{name}: {key} drift (expected {value})")
        _require(unit.get("Slice") == contract.aggregate_unit,
                 f"{name} must use {contract.aggregate_unit}")
        _require(unit.get("OOMPolicy") == GATEWAY_OOMPOLICY,
                 f"{name}: OOMPolicy must be {GATEWAY_OOMPOLICY}")
        group = _require_control_group(unit, name)
        _require(group == f"{aggregate}/{name}", f"{name} cgroup is outside {aggregate}")
        main_pid = int(unit.get("MainPID") or 0)
        _require(main_pid > 0, f"{name} has no main PID")
        _require(
            process_cgroup(snapshot.proc_root, main_pid) == group,
            f"{name} process is not in its service cgroup",
        )
        gateways.append({"unit": name, "cgroup": group, "main_pid": main_pid})
    return gateways


def _validate_policy(snapshot: _Snapshot, contract: _Contract = _LIVE_CONTRACT) -> dict:
    """Placement, limits and shared-ancestor checks common to both entry points."""
    _require_memory_controller(snapshot)
    aggregate_unit = _require_unit_policy(
        snapshot, contract.aggregate_unit, contract.aggregate_limits, "autonomous aggregate",
    )
    aggregate = _require_control_group(aggregate_unit, "autonomous aggregate")
    _require_visible(snapshot, aggregate)

    manager = user_manager_root(aggregate)
    _require(
        aggregate == f"{manager}/{contract.aggregate_unit}",
        f"{contract.aggregate_unit} must sit directly beneath {manager}, found {aggregate}",
    )

    workers_unit = _require_unit_policy(
        snapshot, contract.workers_unit, contract.worker_limits, "autonomous worker slice",
    )
    _require(
        workers_unit.get("ConcurrencyHardMax") == str(contract.workers_concurrency_hard_max),
        "autonomous worker slice: ConcurrencyHardMax must be "
        f"{contract.workers_concurrency_hard_max}, got {workers_unit.get('ConcurrencyHardMax')!r}; "
        "drain workers and align the runtime and installed slice policy before resuming dispatch",
    )
    _require(
        workers_unit.get("ConcurrencySoftMax") == str(WORKERS_CONCURRENCY_SOFT_MAX),
        "autonomous worker slice: ConcurrencySoftMax must stay "
        f"{SOFT_MAX_UNLIMITED_LABEL} so a second launch is refused instead of "
        f"queued, got {workers_unit.get('ConcurrencySoftMax')!r}",
    )
    workers_group = f"{aggregate}/{contract.workers_unit}"
    _require_visible(snapshot, workers_group)
    _require(
        workers_unit.get("ControlGroup") == workers_group,
        f"autonomous worker slice cgroup {workers_unit.get('ControlGroup')!r} is not {workers_group!r}",
    )

    aggregate_report = _require_shared_ancestors_clean(
        snapshot, aggregate, contract.aggregate_limits,
    )
    workers_report = check_ancestors(snapshot.cgroup_root, workers_group, contract.worker_limits)
    gateways = _require_gateways(snapshot, aggregate, contract)

    scopes = live_worker_scope_cgroups(snapshot.cgroup_root, manager)
    # A worker scope belongs DIRECTLY inside the worker slice; one nested deeper,
    # or living in one of the interactive slices, is a misplaced survivor.
    misplaced = [path for path in scopes if Path(path).parent.as_posix() != workers_group]
    return {
        "aggregate": {"unit": contract.aggregate_unit, "cgroup": aggregate},
        "workers": {"unit": contract.workers_unit, "cgroup": workers_group},
        "manager": manager,
        "aggregate_ancestors": aggregate_report["ancestors"],
        "aggregate_effective_limits": aggregate_report["effective_limits"],
        "shared_ancestors": aggregate_report["shared"],
        "oomd_active": snapshot.oomd_active,
        "oomd_kill_candidates": aggregate_report["oomd_kill_candidates"],
        "shared_ancestor_oom_policy": aggregate_report["shared_oom_policy"],
        "oomd_targets": aggregate_report["oomd_targets"],
        "oomd_observed_at": snapshot.observed_at,
        "oomd_dump": snapshot.oomd_dump,
        "workers_ancestors": workers_report["ancestors"],
        "workers_effective_limits": workers_report["effective_limits"],
        "gateways": gateways,
        "worker_scopes": scopes,
        "misplaced_worker_scopes": misplaced,
        "concurrency_hard_max": contract.workers_concurrency_hard_max,
    }


def check_autonomous_boundary(*, pid: Optional[int] = None) -> dict:
    """Validate the autonomous boundary and, for a launch, the free slot.

    ``pid`` is the *launching* process.  Pass ``os.getpid()`` on every launch
    path: the caller's real cgroup must already be inside the aggregate, so a
    dispatcher that started in an interactive slice refuses instead of launching
    autonomy next to the editor.  ``pid=None`` is inventory only -- it reports
    placement and occupancy without asserting the caller's own position, which is
    what hermes-cto's read-only host verifier needs.
    """
    contract = live_contract()
    return _validate_boundary(_live_snapshot(contract), pid=pid, contract=contract)


def check_autonomous_placement(*, pid: Optional[int] = None) -> dict:
    """Validate the boundary and the caller's own placement WITHOUT a free worker slot.

    Bounded control work is legally placed beside full workers: it runs inside the
    same aggregate, under its own bounded transient service, and consumes no
    ``ConcurrencyHardMax`` slot.  It therefore must not borrow the launch-only slot
    refusal -- but it must still refuse a missing policy, wrong placement, unreadable
    cgroups or drifted limits, exactly like a launch.  ``pid=None`` is inventory only.
    """
    contract = live_contract()
    return _validate_boundary(
        _live_snapshot(contract), pid=pid, contract=contract, require_free_slot=False,
    )


def _validate_boundary(
    snapshot: _Snapshot, *, pid: Optional[int], contract: _Contract = _LIVE_CONTRACT,
    require_free_slot: bool = True,
) -> dict:
    report = _validate_policy(snapshot, contract)
    _require(
        not report["misplaced_worker_scopes"],
        "Hermes worker scope(s) outside the autonomous worker slice: "
        f"{report['misplaced_worker_scopes']}",
    )
    report["worker_slot_occupied"] = (
        len(report["worker_scopes"]) >= contract.workers_concurrency_hard_max
    )
    report["launcher_cgroup"] = None
    if pid is None:
        return report

    group = process_cgroup(snapshot.proc_root, pid)
    _require_visible(snapshot, group)
    _require(
        contained(group, report["aggregate"]["cgroup"]),
        f"launcher PID {pid} is in {group}, outside {report['aggregate']['cgroup']}",
    )
    report["launcher_cgroup"] = group
    if require_free_slot and report["worker_slot_occupied"]:
        _fail(
            f"{report['workers']['cgroup']} already holds {report['worker_scopes']} "
            f"(capacity {contract.workers_concurrency_hard_max}); "
            "wait for a running worker's whole scope to empty",
            slot=True,
        )
    return report


def check_autonomous_worker(pid: int) -> dict:
    """Verify that *pid* is an admitted worker in its own scope inside the boundary.

    Called after bootstrap and again immediately before the grant: a worker that
    cannot be shown to sit in its own live ``hermes-worker-*.scope`` directly
    inside the workers slice gets nothing.
    """
    contract = live_contract()
    return _validate_worker(_live_snapshot(contract), pid=pid, contract=contract)


def _validate_worker(
    snapshot: _Snapshot, *, pid: int, contract: _Contract = _LIVE_CONTRACT,
) -> dict:
    report = _validate_policy(snapshot, contract)
    _require(
        not report["misplaced_worker_scopes"],
        "Hermes worker scope(s) outside the autonomous worker slice: "
        f"{report['misplaced_worker_scopes']}",
    )
    workers_group = report["workers"]["cgroup"]
    group = process_cgroup(snapshot.proc_root, pid)
    _require_visible(snapshot, group)
    name = Path(group).name
    _require(
        name.startswith(WORKER_SCOPE_PREFIX) and name.endswith(WORKER_SCOPE_SUFFIX),
        f"worker PID {pid} is in {group}, not in a {WORKER_SCOPE_PREFIX}*{WORKER_SCOPE_SUFFIX}",
    )
    _require(
        Path(group).parent.as_posix() == workers_group,
        f"worker scope {group} is not directly inside {workers_group}",
    )
    scopes = report["worker_scopes"]
    _require(
        group in scopes and len(scopes) <= contract.workers_concurrency_hard_max,
        f"expected worker scope {group} within capacity "
        f"{contract.workers_concurrency_hard_max}, found {scopes}",
    )
    report["worker_cgroup"] = group
    report["worker_pid"] = pid
    return report
