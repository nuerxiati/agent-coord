#!/usr/bin/env python3
"""Shared-server coordinator for agents.

State lives on the NFS share mounted by every machine. There is no separate
scheduler service. Agents take turns under a mkdir lock, write leases, and
renew them from the server that is actually running the job.

A machine is free only when all of these are true:
  - it is not frozen, and it is not disabled
  - no admin reservation overlaps the task's expected run
  - no unexpired lease covers it
  - a fresh local observation says its NPUs are idle

The chat session is not the lease holder. A small process on the server renews
the lease until the training command exits, so an idle Cursor tab does not
drop a running job, and a dead agent does not keep the machine overnight.
"""

from __future__ import annotations

import argparse
import atexit
import hashlib
import hmac
import http.client
import json
import os
import random
import re
import secrets
import signal
import socket
import ssl
import subprocess
import sys
import tempfile
import threading
import time
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
DEFAULT_HOME = os.environ.get("COORD_HOME", SCRIPT_DIR)
NOTIFY_CONFIG = os.path.join(SCRIPT_DIR, "lease-notify", "config.json")
EMAIL_DOMAINS = ("huawei.com", "h-partners.com")
EMAIL_HINT = "请填写单个有效邮箱，仅支持 " + " 和 ".join("@" + domain for domain in EMAIL_DOMAINS)

DIRS = (
    "agents",
    "tasks",
    "leases",
    "observed",
    "reservations",
    "history/tasks",
    "history/leases",
    "history/reservations",
)
# Naive clock times from the admin are Beijing time. China has no daylight saving.
CN_TZ = timezone(timedelta(hours=8))
GROUP_RE = re.compile(r"^[a-z][a-z0-9-]{0,31}$")


def _utf8_stdio() -> None:
    for stream in (sys.stdout, sys.stderr):
        reconfigure = getattr(stream, "reconfigure", None)
        if reconfigure is not None:
            try:
                reconfigure(encoding="utf-8")
            except Exception:
                pass


def now_utc() -> datetime:
    return datetime.now(timezone.utc)


def iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_iso(text: str) -> datetime:
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    return datetime.fromisoformat(text).astimezone(timezone.utc)


def atomic_write(path: str, obj: dict) -> None:
    directory = os.path.dirname(path)
    os.makedirs(directory, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=directory, prefix=".tmp-")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump(obj, handle, ensure_ascii=False, indent=2)
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp, path)
    except Exception:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise


def read_json(path: str) -> dict | None:
    try:
        with open(path, "r", encoding="utf-8") as handle:
            data = json.load(handle)
    except (OSError, json.JSONDecodeError):
        return None
    return data if isinstance(data, dict) else None


def list_json(directory: str) -> list[dict]:
    if not os.path.isdir(directory):
        return []
    rows = []
    for name in sorted(os.listdir(directory)):
        if not name.endswith(".json") or name.startswith("."):
            continue
        row = read_json(os.path.join(directory, name))
        if row is not None:
            rows.append(row)
    return rows


def sanitize_id(value: str, fallback: str) -> str:
    cleaned = []
    for ch in value.strip():
        if ch.isalnum() or ch in "._-":
            cleaned.append(ch)
        elif ch in " /\\:":
            cleaned.append("-")
    text = "".join(cleaned).strip(".-")[:80]
    return text or fallback


def clean_text(value: str, limit: int) -> str:
    text = " ".join((value or "").split())
    return text[:limit]


def new_id(prefix: str) -> str:
    stamp = now_utc().strftime("%Y%m%d-%H%M%S")
    return f"{prefix}-{stamp}-{os.urandom(3).hex()}"


def pool_path(root: str, group: str) -> str:
    return os.path.join(root, f"pool_{group}.json")


def legacy_state_group(root: str) -> str | None:
    path = os.path.join(root, "legacy_group")
    if not os.path.isfile(path):
        return None
    try:
        with open(path, encoding="utf-8") as handle:
            text = handle.read().strip()
    except OSError:
        return None
    if GROUP_RE.match(text):
        return text
    return None


def group_home(root: str, group: str) -> str:
    grouped = os.path.join(root, "groups", group)
    if (
        legacy_state_group(root) == group
        and os.path.isdir(os.path.join(root, "leases"))
        and not os.path.isdir(os.path.join(grouped, "leases"))
    ):
        return root
    return grouped


def list_groups(root: str) -> list[str]:
    if not os.path.isdir(root):
        return []
    names = []
    for name in os.listdir(root):
        if not (name.startswith("pool_") and name.endswith(".json")):
            continue
        group = name[5:-5]
        if GROUP_RE.match(group):
            names.append(group)
    return sorted(names)


def require_group_name(group: str) -> str:
    text = (group or "").strip()
    if not GROUP_RE.match(text):
        raise SystemExit("组名只能用小写字母、数字和短横线")
    return text


def load_pool_file(path: str) -> dict:
    pool = read_json(path)
    if not pool or "hosts" not in pool:
        raise SystemExit(f"缺少资源池文件: {path}")
    return pool


def load_pool(home: str) -> dict:
    path = getattr(load_pool, "path", None)
    if not path:
        raise SystemExit("缺少资源池路径")
    pool = load_pool_file(path)
    pool["__root"] = os.path.dirname(os.path.abspath(path))
    base = os.path.basename(path)
    pool["__group"] = base[5:-5] if base.startswith("pool_") and base.endswith(".json") else None
    return pool


def legacy_pool_path(root: str) -> str | None:
    path = os.path.join(root, "pool.json")
    if os.path.isfile(path) and not list_groups(root):
        return path
    return None


def ensure_legacy(root: str) -> tuple[str, dict]:
    path = legacy_pool_path(root)
    if not path:
        raise SystemExit("缺少资源池文件")
    os.makedirs(root, exist_ok=True)
    for rel in DIRS:
        os.makedirs(os.path.join(root, rel), exist_ok=True)
    load_pool.path = path
    pool = load_pool_file(path)
    pool["__root"] = root
    pool["__group"] = None
    return root, pool


def ensure_group(root: str, group: str) -> tuple[str, dict]:
    group = require_group_name(group)
    path = pool_path(root, group)
    if not os.path.isfile(path):
        known = " ".join(list_groups(root)) or "（还没有资源池）"
        raise SystemExit(f"没有这个组: {group}。当前有: {known}")
    pool = load_pool_file(path)
    validate_candidate_pool(root, group, pool)
    home = group_home(root, group)
    os.makedirs(home, exist_ok=True)
    for rel in DIRS:
        os.makedirs(os.path.join(home, rel), exist_ok=True)
    load_pool.path = path
    pool["__root"] = root
    pool["__group"] = group
    return home, pool


def other_group_host(root: str, group: str, key: str) -> str | None:
    for other in list_groups(root):
        if other == group:
            continue
        pool = load_pool_file(pool_path(root, other))
        if find_host(pool, key):
            return other
    return None


def pool_has_shared(pool: dict) -> bool:
    return any(bool(host.get("shared")) for host in pool.get("hosts") or [])


def _same_machine(entry_a: dict, entry_b: dict) -> bool:
    return (
        entry_a.get("id") == entry_b.get("id")
        and entry_a.get("ssh") == entry_b.get("ssh")
        and entry_a.get("node_ip") == entry_b.get("node_ip")
    )


def _matching_entries(pool: dict, host: dict) -> list[dict]:
    keys = {host.get("id"), host.get("ssh"), host.get("node_ip")} - {None, ""}
    found = []
    for item in pool.get("hosts") or []:
        values = {item.get("id"), item.get("ssh"), item.get("node_ip")} - {None, ""}
        if keys & values:
            found.append(item)
    return found


def validate_candidate_pool(root: str, group: str, pool: dict) -> None:
    """A host may appear in several pools only when every copy sets shared=true with identical ids/ips."""
    for other in list_groups(root):
        if other == group:
            continue
        other_pool = load_pool_file(pool_path(root, other))
        for host in pool.get("hosts") or []:
            for match in _matching_entries(other_pool, host):
                if not host.get("shared") or not match.get("shared") or not _same_machine(host, match):
                    raise SystemExit(
                        f"{host.get('id')} 同时出现在 {group} 和 {other} 的资源池里。"
                        "要跨组共用，必须两边都写 shared: true 且 id、ssh、node_ip 完全一致。"
                    )


def shared_observation_groups(root: str) -> list[tuple[str, str, dict]]:
    """All groups whose pool contains this machine. Multiple matches require shared=true everywhere."""
    matches = []
    for group in list_groups(root):
        pool = load_pool_file(pool_path(root, group))
        host = match_self(pool)
        if host is not None:
            matches.append((group, pool, host))
    if not matches:
        raise SystemExit("这台机器不在任何资源池里，拒绝写入观测")
    if len(matches) > 1:
        first = matches[0][2]
        if not all(entry.get("shared") and _same_machine(first, entry) for _g, _p, entry in matches):
            names = " ".join(g for g, _p, _h in matches)
            raise SystemExit("这台机器出现在多个资源池里，但只有都标记 shared: true 才能共用: " + names)
    targets = []
    for group, _pool, _host in matches:
        home, pool = ensure_group(root, group)
        targets.append((group, home, pool))
    return targets


def append_event(home: str, kind: str, **fields) -> None:
    event = {"at": iso(now_utc()), "kind": kind}
    event.update(fields)
    path = os.path.join(home, "events.jsonl")
    line = json.dumps(event, ensure_ascii=False) + "\n"
    with open(path, "a", encoding="utf-8") as handle:
        handle.write(line)


class DirLock:
    """mkdir lock. NFS flock is not reliable; mkdir is atomic."""

    def __init__(self, home: str, stale_sec: float, wait_sec: float, name: str = "lock"):
        self.path = os.path.join(home, name)
        self.meta = os.path.join(self.path, "owner.json")
        self.stale_sec = stale_sec
        self.wait_sec = wait_sec

    def __enter__(self) -> "DirLock":
        deadline = time.time() + self.wait_sec
        while True:
            try:
                os.mkdir(self.path)
            except FileExistsError:
                if time.time() >= deadline:
                    raise TimeoutError("协调锁忙，稍后重试")
                if self._stale():
                    self._discard()
                    continue
                time.sleep(0.2 + random.random() * 0.3)
                continue
            atomic_write(
                self.meta,
                {
                    "host": socket.gethostname(),
                    "pid": os.getpid(),
                    "at": iso(now_utc()),
                },
            )
            return self

    def __exit__(self, exc_type, exc, tb) -> None:
        try:
            if os.path.exists(self.meta):
                os.remove(self.meta)
        except OSError:
            pass
        try:
            os.rmdir(self.path)
        except OSError:
            pass

    def _stale(self) -> bool:
        try:
            stamp = os.path.getmtime(self.meta if os.path.exists(self.meta) else self.path)
        except OSError:
            return True
        age = time.time() - stamp
        # Future mtime means clocks drifted; treat as stale so one bad clock cannot block forever.
        if age < -self.stale_sec:
            return True
        return age > self.stale_sec

    def _discard(self) -> None:
        grave = f"{self.path}.dead.{os.getpid()}.{int(time.time())}"
        try:
            os.rename(self.path, grave)
        except OSError:
            return


def default_agent_id() -> str:
    raw = os.environ.get("COORD_AGENT") or f"{socket.gethostname()}-{os.getpid()}"
    return sanitize_id(raw, f"agent-{os.getpid()}")


def agent_path(home: str, agent_id: str) -> str:
    return os.path.join(home, "agents", sanitize_id(agent_id, "agent") + ".json")


def touch_agent(home: str, owner: str, agent_id: str, purpose: str, status: str, task_id: str | None) -> dict:
    path = agent_path(home, agent_id)
    prev = read_json(path) or {}
    row = {
        "v": 1,
        "agent_id": sanitize_id(agent_id, "agent"),
        "owner": owner,
        "purpose": clean_text(purpose or prev.get("purpose") or "", 200),
        "status": status,
        "task_id": task_id,
        "where": socket.gethostname(),
        "last_seen": iso(now_utc()),
        "pid": os.getpid(),
    }
    atomic_write(path, row)
    return row


def agent_alive(agent_id: str, agents: list[dict], now: datetime, ttl_sec: float) -> bool:
    cutoff = now - timedelta(seconds=ttl_sec)
    for row in agents:
        if row.get("agent_id") != agent_id:
            continue
        try:
            return parse_iso(row["last_seen"]) >= cutoff
        except (KeyError, ValueError):
            return False
    return False


def agent_claiming(agent_id: str, agents: list[dict], now: datetime, ttl_sec: float) -> bool:
    """True while acquire/wait/run is still polling. A bare submit does not hold the queue."""
    for row in agents:
        if row.get("agent_id") != agent_id:
            continue
        if row.get("status") != "acquiring":
            return False
        return agent_alive(agent_id, agents, now, ttl_sec)
    return False


def lease_active(lease: dict, now: datetime) -> bool:
    if lease.get("state") != "held":
        return False
    try:
        return parse_iso(lease["expire_at"]) > now
    except (KeyError, ValueError):
        return False


def owners_holding(leases: list[dict], now: datetime) -> set[str]:
    found = set()
    for lease in leases:
        if not lease_active(lease, now):
            continue
        owner = lease.get("owner") or ""
        if owner:
            found.add(owner)
    return found


def lease_covers_host(lease: dict, host_id: str, ssh: str | None = None, node_ip: str | None = None) -> bool:
    for host in lease.get("hosts") or []:
        if host.get("id") == host_id or (ssh and host.get("ssh") == ssh) or (node_ip and host.get("node_ip") == node_ip):
            return True
    return False


def lease_covering(leases: list[dict], host_id: str, now: datetime) -> dict | None:
    for lease in leases:
        if not lease_active(lease, now):
            continue
        for host in lease.get("hosts") or []:
            if host.get("id") == host_id:
                return lease
    return None


def active_lease_covering(leases: list[dict], host: dict, now: datetime) -> dict | None:
    for lease in leases:
        if not lease_active(lease, now):
            continue
        if lease_covers_host(lease, host["id"], host.get("ssh"), host.get("node_ip")):
            return lease
    return None


def observation_fresh(row: dict | None, now: datetime, ttl_sec: float) -> bool:
    if not row or not row.get("probed_at"):
        return False
    try:
        return parse_iso(row["probed_at"]) >= now - timedelta(seconds=ttl_sec)
    except ValueError:
        return False


def penalty_sec(owner: str, ledger: dict, now: datetime, cap_sec: float) -> float:
    cutoff = now - timedelta(hours=24)
    used = 0.0
    for entry in ledger.get("entries") or []:
        if entry.get("owner") != owner:
            continue
        try:
            when = parse_iso(entry["recorded_at"])
        except (KeyError, ValueError):
            continue
        if when < cutoff:
            continue
        used += float(entry.get("host_hours") or 0)
    # 24 host-hours of recent use adds one hour of virtual wait, capped.
    return min(used / 24.0 * 3600.0, cap_sec)


def rank_tasks(
    tasks: list[dict],
    ledger: dict,
    now: datetime,
    cap_sec: float,
    holding: set[str] | None = None,
) -> list[dict]:
    holding = holding or set()

    def key(task: dict) -> tuple:
        try:
            submitted = parse_iso(task["submitted_at"]).timestamp()
        except (KeyError, ValueError):
            submitted = now.timestamp()
        extra = penalty_sec(task.get("owner") or "", ledger, now, cap_sec)
        held = 1 if (task.get("owner") or "") in holding else 0
        return (held, submitted + extra, task.get("id") or "")

    return sorted(tasks, key=key)


def release_instant(lease: dict, now: datetime) -> datetime | None:
    eta = lease.get("eta_end")
    if not eta:
        return None
    try:
        when = parse_iso(eta)
    except ValueError:
        return None
    if when <= now:
        return None
    return when


def host_allocatable(host: dict) -> bool:
    """Frozen is a manual pool edit. enabled=false remains for older pool files."""
    if host.get("frozen", False):
        return False
    return bool(host.get("enabled", True))


def enabled_hosts(hosts: list[dict]) -> list[dict]:
    return [host for host in hosts if host_allocatable(host)]


def active_reservation_rows(reservations: list[dict] | None) -> list[dict]:
    rows = []
    for row in reservations or []:
        if row.get("state") in (None, "active"):
            rows.append(row)
    return rows


def overlapping_until(host_id: str, start: datetime, end: datetime, reservations: list[dict] | None) -> datetime | None:
    """Latest end of a reservation that overlaps [start, end). None if the window is clear."""
    latest = None
    for row in active_reservation_rows(reservations):
        if host_id not in (row.get("hosts") or []):
            continue
        try:
            win_start = parse_iso(row["start_at"])
            win_until = parse_iso(row["until"])
        except (KeyError, ValueError):
            continue
        if win_start < end and start < win_until:
            if latest is None or win_until > latest:
                latest = win_until
    return latest


def slide_past_reservations(
    host_id: str,
    start: datetime,
    hours: float,
    reservations: list[dict] | None,
    steps: int = 8,
) -> datetime | None:
    cursor = start
    span = timedelta(hours=hours)
    for _ in range(steps):
        hit = overlapping_until(host_id, cursor, cursor + span, reservations)
        if hit is None:
            return cursor
        if hit <= cursor:
            return None
        cursor = hit
    return None


def ready_for_task(
    host: dict,
    task: dict,
    leases: list[dict],
    observed: dict[str, dict],
    reservations: list[dict] | None,
    now: datetime,
    observe_ttl: float,
) -> datetime | None:
    """Earliest moment this task could start on the host. None means it cannot be proven."""
    if not host_allocatable(host):
        return None
    hours = float(task.get("hours") or 0)
    lease = lease_covering(leases, host["id"], now)
    if lease:
        eta = release_instant(lease, now)
        if eta is None:
            return None
        return slide_past_reservations(host["id"], eta, hours, reservations)
    row = observed.get(host["id"])
    if not observation_fresh(row, now, observe_ttl) or row.get("busy"):
        return None
    return slide_past_reservations(host["id"], now, hours, reservations)


def free_now(moment: datetime | None, now: datetime) -> bool:
    return moment is not None and moment <= now + timedelta(seconds=1)


def earliest_start(task: dict, hosts: list[dict], ready: dict[str, datetime | None]):
    """Return a datetime, None if unknown, or 'impossible' if the pool can never fit."""
    need = int(task.get("nodes") or 1)
    known = []
    unknown = 0
    for host in hosts:
        moment = ready.get(host["id"])
        if moment is None:
            unknown += 1
        else:
            known.append(moment)
    if len(known) + unknown < need:
        return "impossible"
    if len(known) < need:
        return None
    known.sort()
    return known[need - 1]


def task_host_ids(task: dict) -> list[str]:
    return [str(item) for item in (task.get("host_ids") or []) if item]


def hosts_for_task(task: dict, hosts: list[dict]) -> list[dict]:
    """Pinned tasks keep the caller's order. Others follow the pool order."""
    wanted = task_host_ids(task)
    if not wanted:
        return list(hosts)
    by_id = {host["id"]: host for host in hosts}
    return [by_id[item] for item in wanted if item in by_id]


def prefer_unspecified(hosts: list[dict], avoid: set[str]) -> list[dict]:
    return [host for host in hosts if host["id"] not in avoid] + [host for host in hosts if host["id"] in avoid]


def backfill_ok(
    task: dict,
    blocked: list[dict],
    hosts: list[dict],
    leases: list[dict],
    observed: dict[str, dict],
    reservations: list[dict] | None,
    now: datetime,
    observe_ttl: float,
    short_hours: float,
    chosen_hosts: list[dict] | None = None,
) -> bool:
    hours = float(task.get("hours") or 0)
    if hours <= 0:
        return False
    if chosen_hosts is not None:
        chosen = list(chosen_hosts)
    else:
        chosen = []
        for host in hosts:
            moment = ready_for_task(host, task, leases, observed, reservations, now, observe_ttl)
            if free_now(moment, now):
                chosen.append(host)
            if len(chosen) >= int(task["nodes"]):
                break
    job_end = now + timedelta(hours=hours)
    for ahead in blocked:
        sched = hosts_for_task(ahead, hosts)
        if not sched:
            continue
        base = {
            host["id"]: ready_for_task(host, ahead, leases, observed, reservations, now, observe_ttl)
            for host in sched
        }
        without = earliest_start(ahead, sched, base)
        shifted = dict(base)
        taken = {host["id"] for host in chosen}
        for host in sched:
            if host["id"] not in taken:
                continue
            current = shifted.get(host["id"])
            start_from = job_end
            if current is not None and current > start_from:
                start_from = current
            shifted[host["id"]] = slide_past_reservations(
                host["id"], start_from, float(ahead.get("hours") or 0), reservations
            )
        with_job = earliest_start(ahead, sched, shifted)
        if without == "impossible":
            continue
        if without is None or with_job is None:
            if hours > short_hours:
                return False
            continue
        if with_job > without + timedelta(seconds=90):
            return False
    return True


def decide(
    task: dict,
    tasks: list[dict],
    leases: list[dict],
    observed: dict[str, dict],
    agents: list[dict],
    hosts: list[dict],
    ledger: dict,
    now: datetime,
    cfg: dict,
    reservations: list[dict] | None = None,
    extra_leases: list[dict] | None = None,
) -> dict:
    """Pure scheduler. Grants this task only, and only if nobody ahead should go first."""
    ttl = float(cfg.get("agent_ttl_sec") or 1800)
    claim_ttl = float(cfg.get("claim_ttl_sec") or 180)
    observe_ttl = float(cfg.get("observe_ttl_sec") or 180)
    cap = float(cfg.get("fairness_cap_sec") or 21600)
    short_hours = float(cfg.get("short_backfill_hours") or 2)
    reservations = reservations or []
    occ_leases = list(leases) + list(extra_leases or [])

    if not agent_alive(task.get("agent_id") or "", agents, now, ttl):
        return {"action": "wait", "reason": "agent_offline", "hosts": [], "backfill": False, "yield_to": []}

    sched_hosts = enabled_hosts(hosts)

    def usable(item: dict) -> list[dict]:
        found = []
        for host in hosts_for_task(item, sched_hosts):
            moment = ready_for_task(host, item, occ_leases, observed, reservations, now, observe_ttl)
            if free_now(moment, now):
                found.append(host)
        if task_host_ids(item) and len(found) < int(item.get("nodes") or 1):
            return []
        return found

    free = usable(task)
    pending = []
    for item in tasks:
        if item.get("state") != "pending":
            continue
        if item.get("id") == task.get("id"):
            pending.append(item)
            continue
        if not agent_claiming(item.get("agent_id") or "", agents, now, claim_ttl):
            continue
        pending.append(item)
    ranked = rank_tasks(pending, ledger, now, cap, owners_holding(leases, now))

    blocked = []
    specific_ahead = []
    for ahead in ranked:
        if ahead.get("id") == task.get("id"):
            break
        if int(ahead.get("nodes") or 1) > len(sched_hosts):
            continue
        if len(usable(ahead)) >= int(ahead.get("nodes") or 1):
            if task_host_ids(ahead):
                specific_ahead.append(ahead)
                continue
            return {
                "action": "wait",
                "reason": "behind",
                "ahead": ahead,
                "hosts": [],
                "backfill": False,
                "yield_to": [],
            }
        blocked.append(ahead)
    else:
        return {"action": "wait", "reason": "missing", "hosts": [], "backfill": False, "yield_to": []}

    need = int(task.get("nodes") or 1)
    avoid_keys = set()
    for item in pending:
        if item.get("id") == task.get("id"):
            continue
        avoid_keys.update(task_host_ids(item))
    own_keys = set(task_host_ids(task))
    avoid = set()
    for host in sched_hosts:
        keys = {host.get("id"), host.get("ssh"), host.get("node_ip")} - {None, ""}
        if (keys & avoid_keys) and not (keys & own_keys):
            avoid.add(host["id"])
    ordered = prefer_unspecified(free, avoid)
    if len(ordered) < need:
        return {
            "action": "wait",
            "reason": "insufficient",
            "free": len(ordered),
            "need": need,
            "hosts": [],
            "backfill": False,
            "yield_to": [item.get("id") for item in blocked],
        }
    chosen = ordered[:need]
    for ahead in specific_ahead:
        ahead_keys = set(task_host_ids(ahead))
        overlaps = any(
            {host.get("id"), host.get("ssh"), host.get("node_ip")} & ahead_keys
            for host in chosen
        )
        if overlaps:
            return {
                "action": "wait",
                "reason": "behind",
                "ahead": ahead,
                "hosts": [],
                "backfill": False,
                "yield_to": [],
            }
    if blocked and not backfill_ok(
        task, blocked, sched_hosts, occ_leases, observed, reservations, now, observe_ttl, short_hours, chosen
    ):
        return {
            "action": "wait",
            "reason": "hold_for_gang",
            "ahead": blocked[0],
            "hosts": [],
            "backfill": False,
            "yield_to": [item.get("id") for item in blocked],
        }
    return {
        "action": "grant",
        "reason": "backfill" if blocked else "normal",
        "hosts": chosen,
        "backfill": bool(blocked),
        "yield_to": [item.get("id") for item in blocked],
    }


def parse_observe(npu_text: str, ps_text: str, npus: int) -> dict:
    idle = npu_text.count("No running processes found in NPU")
    npu_busy = idle < npus
    runtime = []
    for line in ps_text.splitlines():
        raw = line.strip()
        if not raw or raw.startswith("Z") or "<defunct>" in raw:
            continue
        if "coord.py" in raw:
            continue
        runtime.append(raw[:180])
    if npu_busy:
        reason = "npu"
    elif runtime:
        reason = "runtime"
    else:
        reason = "idle"
    return {
        "busy": npu_busy,
        "idle_npus": idle,
        "reason": reason,
        "detail": " | ".join(runtime[:5]),
    }


def local_ips() -> set[str]:
    found = set()
    try:
        out = subprocess.check_output(["hostname", "-I"], text=True, timeout=5)
        found.update(out.split())
    except (OSError, subprocess.SubprocessError):
        pass
    try:
        found.add(socket.gethostbyname(socket.gethostname()))
    except OSError:
        pass
    return {ip for ip in found if ip and not ip.startswith("127.")}


def match_self(pool: dict) -> dict | None:
    ips = local_ips()
    for host in pool["hosts"]:
        if host.get("ssh") in ips or host.get("node_ip") in ips:
            return host
    return None


def _kill_proc(proc: subprocess.Popen) -> None:
    if os.name == "posix":
        try:
            os.killpg(proc.pid, signal.SIGKILL)
            return
        except OSError:
            pass
    proc.kill()


def run_limited(argv: list[str], timeout: float) -> subprocess.CompletedProcess:
    """Run a command with a timeout. Do not wait forever if the child ignores kill."""
    kwargs: dict = {"stdout": subprocess.PIPE, "stderr": subprocess.PIPE, "text": True}
    if os.name == "posix":
        kwargs["start_new_session"] = True
    proc = subprocess.Popen(argv, **kwargs)
    try:
        stdout, stderr = proc.communicate(timeout=timeout)
    except subprocess.TimeoutExpired:
        _kill_proc(proc)
        try:
            stdout, stderr = proc.communicate(timeout=1)
        except subprocess.TimeoutExpired:
            stdout, stderr = "", ""
        raise subprocess.TimeoutExpired(argv, timeout, output=stdout, stderr=stderr)
    return subprocess.CompletedProcess(argv, proc.returncode, stdout, stderr)


def collect_local_signals() -> tuple[str, str, str]:
    npu = run_limited(["npu-smi", "info"], 90)
    npu_text = (npu.stdout or "") + ("\n" + npu.stderr if npu.returncode else "")
    ps = run_limited(["ps", "-eo", "stat,args"], 20)
    interesting = []
    for line in (ps.stdout or "").splitlines():
        low = line.lower()
        if any(token in low for token in ("raylet", "ray start", "torchrun", "vllm", "mindspeed")):
            interesting.append(line)
    docker = run_limited(["docker", "ps", "--format", "{{.Names}}"], 20)
    names = " ".join((docker.stdout or "").split()[:12])
    return npu_text, "\n".join(interesting), names


def _build_observation_row(host: dict, npu_text: str, ps_text: str, containers: str) -> dict:
    if "npu-smi" not in npu_text and "Ascend" not in npu_text and "NPU" not in npu_text:
        parsed = {
            "busy": True,
            "idle_npus": 0,
            "reason": "probe_error",
            "detail": "npu-smi 无有效输出，按占用处理",
        }
    else:
        parsed = parse_observe(npu_text, ps_text, int(host["npus"]))
    return {
        "v": 1,
        "host_id": host["id"],
        "ssh": host["ssh"],
        "node_ip": host["node_ip"],
        "probed_at": iso(now_utc()),
        "containers": containers,
        **parsed,
    }


def observe_self(home: str, pool: dict) -> dict:
    host = match_self(pool)
    if host is None:
        raise SystemExit("这台机器不在当前资源池里，拒绝写入观测")
    npu_text, ps_text, containers = collect_local_signals()
    row = _build_observation_row(host, npu_text, ps_text, containers)
    atomic_write(os.path.join(home, "observed", host["id"] + ".json"), row)
    return row


def observe_groups(targets: list[tuple[str, str, dict]]) -> dict:
    """Collect local signals once and write observations to every matching group."""
    first_host = match_self(targets[0][2])
    npu_text, ps_text, containers = collect_local_signals()
    row = {}
    for _group, home, pool in targets:
        host = match_self(pool) or first_host
        row = _build_observation_row(host, npu_text, ps_text, containers)
        atomic_write(os.path.join(home, "observed", host["id"] + ".json"), row)
    return row


def load_world(home: str, pool: dict) -> dict:
    return {
        "tasks": list_json(os.path.join(home, "tasks")),
        "leases": list_json(os.path.join(home, "leases")),
        "agents": list_json(os.path.join(home, "agents")),
        "observed": {row["host_id"]: row for row in list_json(os.path.join(home, "observed")) if row.get("host_id")},
        "ledger": read_json(os.path.join(home, "ledger.json")) or {"entries": []},
        "reservations": list_json(os.path.join(home, "reservations")),
        "hosts": list(pool["hosts"]),
        "cfg": pool,
    }


def archive(home: str, kind: str, row: dict) -> None:
    row = dict(row)
    if kind == "tasks":
        row.pop("email", None)
    row["archived_at"] = iso(now_utc())
    dest = os.path.join(home, "history", kind, row["id"] + ".json")
    atomic_write(dest, row)
    src = os.path.join(home, kind, row["id"] + ".json")
    if os.path.exists(src):
        os.remove(src)


def record_usage(ledger: dict, lease: dict, now: datetime) -> None:
    try:
        start = parse_iso(lease["acquired_at"])
    except (KeyError, ValueError):
        return
    elapsed_h = max(0.0, (now - start).total_seconds() / 3600.0)
    nodes = len(lease.get("hosts") or [])
    ledger.setdefault("entries", [])
    ledger["entries"].append(
        {
            "owner": lease.get("owner"),
            "task_id": lease.get("task_id"),
            "lease_id": lease.get("id"),
            "host_hours": round(nodes * elapsed_h, 4),
            "recorded_at": iso(now),
        }
    )
    cutoff = now - timedelta(days=7)
    kept = []
    for entry in ledger["entries"]:
        try:
            when = parse_iso(entry["recorded_at"])
        except (KeyError, ValueError):
            continue
        if when >= cutoff:
            kept.append(entry)
    ledger["entries"] = kept


def find_task(tasks: list[dict], task_id: str) -> dict | None:
    for task in tasks:
        if task.get("id") == task_id:
            return task
    return None


def maintain(home: str, world: dict, now: datetime) -> None:
    """Expire dead leases and pause queue entries whose agent has gone away."""
    cfg = world["cfg"]
    grace_note = float(cfg.get("agent_ttl_sec") or 1800)
    changed_ledger = False
    for lease in list(world["leases"]):
        if lease.get("state") == "held" and not lease_active(lease, now):
            lease["state"] = "expired"
            record_usage(world["ledger"], lease, now)
            changed_ledger = True
            task = find_task(world["tasks"], lease.get("task_id"))
            if task and task.get("state") == "running":
                task["state"] = "expired"
                task["ended_at"] = iso(now)
                archive(home, "tasks", task)
                world["tasks"] = [item for item in world["tasks"] if item.get("id") != task.get("id")]
            archive(home, "leases", lease)
            world["leases"] = [item for item in world["leases"] if item.get("id") != lease.get("id")]
            append_event(home, "expire", lease_id=lease.get("id"), owner=lease.get("owner"), task_id=lease.get("task_id"))
    for reservation in list(world.get("reservations") or []):
        if reservation.get("state") not in (None, "active"):
            continue
        try:
            until = parse_iso(reservation["until"])
        except (KeyError, ValueError):
            continue
        if until > now:
            continue
        reservation["state"] = "expired"
        archive(home, "reservations", reservation)
        append_event(home, "reserve_expire", reserve_id=reservation.get("id"), owner=reservation.get("owner"))
    if changed_ledger:
        atomic_write(os.path.join(home, "ledger.json"), world["ledger"])

    for task in world["tasks"]:
        if task.get("state") != "pending":
            continue
        if agent_alive(task.get("agent_id") or "", world["agents"], now, grace_note):
            continue
        try:
            submitted = parse_iso(task["submitted_at"])
        except (KeyError, ValueError):
            submitted = now
        # Keep a brand-new task for one TTL even if the agent file is missing.
        if now - submitted < timedelta(seconds=grace_note):
            continue
        task["state"] = "paused"
        task["paused_at"] = iso(now)
        atomic_write(os.path.join(home, "tasks", task["id"] + ".json"), task)
        append_event(home, "pause", task_id=task.get("id"), owner=task.get("owner"))

    # Finished records left in tasks/ make every locked load_world scan NFS for minutes.
    kept_tasks = []
    for task in world["tasks"]:
        if task.get("state") in ("done", "cancelled", "expired"):
            archive(home, "tasks", task)
            continue
        kept_tasks.append(task)
    world["tasks"] = kept_tasks

    # Drop long-silent agent heartbeats; decide/board only need recent ones.
    agent_keep = timedelta(hours=24)
    kept_agents = []
    for agent in world["agents"]:
        try:
            seen = parse_iso(agent.get("last_seen") or "")
        except ValueError:
            seen = now - agent_keep - timedelta(seconds=1)
        if now - seen > agent_keep:
            path = agent_path(home, agent.get("agent_id") or "")
            try:
                if os.path.exists(path):
                    os.remove(path)
            except OSError:
                pass
            continue
        kept_agents.append(agent)
    world["agents"] = kept_agents


def revive_task(home: str, task: dict) -> None:
    if task.get("state") != "paused":
        return
    task["state"] = "pending"
    task["submitted_at"] = iso(now_utc())
    task["revived_at"] = task["submitted_at"]
    atomic_write(os.path.join(home, "tasks", task["id"] + ".json"), task)


def make_lease(task: dict, hosts: list[dict], decision: dict, cfg: dict, now: datetime) -> dict:
    grace = float(cfg.get("grace_sec") or 900)
    hours = float(task.get("hours") or 0)
    return {
        "v": 1,
        "id": new_id("lease"),
        "task_id": task["id"],
        "owner": task["owner"],
        "agent_id": task["agent_id"],
        "purpose": task.get("purpose") or "",
        "hosts": [
            {
                "id": host["id"],
                "ssh": host["ssh"],
                "node_ip": host["node_ip"],
                "npus": list(range(int(host["npus"]))),
            }
            for host in hosts
        ],
        "acquired_at": iso(now),
        "last_renew": iso(now),
        "expire_at": iso(now + timedelta(seconds=grace)),
        "eta_end": iso(now + timedelta(hours=hours)) if hours else None,
        "backfill": bool(decision.get("backfill")),
        "yield_to": list(decision.get("yield_to") or []),
        "state": "held",
    }


def grant(home: str, world: dict, task: dict, decision: dict, now: datetime) -> dict:
    lease = make_lease(task, decision["hosts"], decision, world["cfg"], now)
    task["state"] = "running"
    task["lease_id"] = lease["id"]
    atomic_write(os.path.join(home, "leases", lease["id"] + ".json"), lease)
    atomic_write(os.path.join(home, "tasks", task["id"] + ".json"), task)
    world["leases"].append(lease)
    append_event(
        home,
        "grant",
        lease_id=lease["id"],
        task_id=task["id"],
        owner=task["owner"],
        hosts=[host["id"] for host in lease["hosts"]],
        backfill=lease["backfill"],
    )
    return lease


def lease_role_env(hosts: list[dict]) -> dict[str, str]:
    """Lease order is the role order. The first host is the Ray head."""
    ssh_hosts = [str(host.get("ssh") or "") for host in hosts]
    node_ips = [str(host.get("node_ip") or "") for host in hosts]
    return {
        "SSH_HOSTS": ",".join(ssh_hosts),
        "NODE_IPS": ",".join(node_ips),
        "RAY_HEAD": node_ips[0] if node_ips else "",
        "RAY_HEAD_SSH": ssh_hosts[0] if ssh_hosts else "",
        "RAY_WORKERS": ",".join(node_ips[1:]),
        "RAY_WORKER_SSH": ",".join(ssh_hosts[1:]),
    }


def emit(payload: dict, as_json: bool) -> None:
    if as_json:
        print(json.dumps(payload, ensure_ascii=False))
        return
    kind = payload.get("action") or payload.get("kind")
    if kind == "grant" or payload.get("granted"):
        lease = payload["lease"]
        roles = lease_role_env(lease.get("hosts") or [])
        print(f"GRANTED {lease['id']}")
        print(f"SSH_HOSTS {roles['SSH_HOSTS']}")
        print(f"NODE_IPS {roles['NODE_IPS']}")
        print(f"RAY_HEAD {roles['RAY_HEAD']}")
        print(f"RAY_HEAD_SSH {roles['RAY_HEAD_SSH']}")
        print(f"RAY_WORKERS {roles['RAY_WORKERS']}")
        print(f"RAY_WORKER_SSH {roles['RAY_WORKER_SSH']}")
        print(f"PURPOSE {lease.get('purpose') or ''}")
        if lease.get("backfill"):
            print("BACKFILL 这是见缝插针，预计结束前请释放，前面有多机任务在等整组机器")
        return
    if payload.get("waiting"):
        print("WAITING " + (payload.get("message") or payload.get("reason") or ""))
        return
    if "message" in payload and "board" not in payload:
        print(payload["message"])
        return
    if "board" in payload:
        print(payload["board"])
        return
    print(json.dumps(payload, ensure_ascii=False, indent=2))


def explain_wait(decision: dict) -> str:
    reason = decision.get("reason")
    ahead = decision.get("ahead") or {}
    who = f"{ahead.get('owner')} 的「{ahead.get('purpose') or ahead.get('id')}」"
    if reason == "behind":
        return f"前面还有可执行的任务：{who}。继续排队，不要先占机器。"
    if reason == "insufficient":
        return (
            f"现在能分给这个任务的机器只有 {decision.get('free')} 台，需要 {decision.get('need')} 台。"
            "管理员预留、已停用、已冻结、未登记占用都不计入。不要只拿其中一部分。"
        )
    if reason == "hold_for_gang":
        return f"空闲机器要留给先排队、正在等整组机器的任务：{who}。短于回填上限的任务才会被插进去。"
    if reason == "agent_offline":
        return "这个任务的 agent 心跳已经断了。先 coord hello，再重新排队。"
    if reason == "missing":
        return "队列里没有这个任务。"
    return reason or "需要等待"


def cn_clock(value) -> str:
    if isinstance(value, str):
        value = parse_iso(value)
    return value.astimezone(CN_TZ).strftime("%Y-%m-%d %H:%M")


def online_agents(agents: list[dict], now: datetime, ttl_sec: float) -> list[dict]:
    """Fresh heartbeats only; one row per owner+task (or owner+purpose)."""
    cutoff = now - timedelta(seconds=ttl_sec)
    status_rank = {"holding": 0, "acquiring": 1, "queued": 2, "idle": 3}
    fresh = []
    for row in agents:
        try:
            seen = parse_iso(row.get("last_seen") or "")
        except ValueError:
            continue
        if seen < cutoff:
            continue
        fresh.append((seen, row))
    fresh.sort(key=lambda item: item[0], reverse=True)
    chosen: dict[tuple[str, str], dict] = {}
    for seen, row in fresh:
        owner = row.get("owner") or ""
        task_id = row.get("task_id") or ""
        purpose = row.get("purpose") or ""
        if purpose:
            key = (owner, f"purpose:{purpose}")
        elif task_id:
            key = (owner, f"task:{task_id}")
        else:
            key = (owner, f"agent:{row.get('agent_id')}")
        prev = chosen.get(key)
        if prev is None:
            chosen[key] = row
            continue
        prev_rank = status_rank.get(prev.get("status") or "", 9)
        row_rank = status_rank.get(row.get("status") or "", 9)
        if row_rank < prev_rank:
            chosen[key] = row
            continue
        if row_rank == prev_rank and (row.get("task_id") and not prev.get("task_id")):
            chosen[key] = row
    ranked = list(chosen.values())

    def sort_key(row: dict) -> tuple:
        try:
            seen = parse_iso(row.get("last_seen") or "").timestamp()
        except ValueError:
            seen = 0.0
        return (row.get("owner") or "", -seen, row.get("agent_id") or "")

    ranked.sort(key=sort_key)
    return ranked


def covering_reservation(host_id: str, reservations: list[dict] | None, now: datetime) -> dict | None:
    found = None
    for row in active_reservation_rows(reservations):
        if host_id not in (row.get("hosts") or []):
            continue
        try:
            start = parse_iso(row["start_at"])
            until = parse_iso(row["until"])
        except (KeyError, ValueError):
            continue
        if start <= now < until and (found is None or until > parse_iso(found["until"])):
            found = row
    return found


def upcoming_reservation(host_id: str, reservations: list[dict] | None, now: datetime) -> dict | None:
    found = None
    for row in active_reservation_rows(reservations):
        if host_id not in (row.get("hosts") or []):
            continue
        try:
            start = parse_iso(row["start_at"])
        except (KeyError, ValueError):
            continue
        if start > now and (found is None or start < parse_iso(found["start_at"])):
            found = row
    return found


def render_board(world: dict, now: datetime) -> str:
    cfg = world["cfg"]
    reservations = world.get("reservations") or []
    lines = [f"机器协调板  {iso(now)}", ""]
    observe_ttl = float(cfg.get("observe_ttl_sec") or 180)
    for host in world["hosts"]:
        if host.get("frozen", False):
            lines.append(
                f"[已冻结] {host['id']}  ssh={host['ssh']}  node={host['node_ip']}  人工冻结，暂不分配"
            )
            continue
        if not host.get("enabled", True):
            lines.append(
                f"[已停用] {host['id']}  ssh={host['ssh']}  node={host['node_ip']}  管理员已从分配池取出"
            )
            continue
        hold = covering_reservation(host["id"], reservations, now)
        later = upcoming_reservation(host["id"], reservations, now)
        lease = active_lease_covering(world["leases"], host, now)
        ext_lease = None if lease else active_lease_covering(world.get("external_leases") or [], host, now)
        obs = world["observed"].get(host["id"])
        fresh = observation_fresh(obs, now, observe_ttl)
        if lease:
            eta = lease.get("eta_end") or "-"
            try:
                overtime = parse_iso(lease["eta_end"]) < now if lease.get("eta_end") else False
            except ValueError:
                overtime = False
            flag = "超时仍占用" if overtime else "租约中"
            lines.append(
                f"[{flag}] {host['id']}  ssh={host['ssh']}  node={host['node_ip']}  "
                f"owner={lease.get('owner')}  lease={lease.get('id')}  "
                f"心跳至 {lease.get('expire_at')}  预计结束 {eta}"
            )
            lines.append(f"    任务 {lease.get('purpose') or lease.get('task_id')}")
            if hold:
                lines.append(
                    f"    管理员预留 {hold.get('id')} 至 {cn_clock(hold['until'])} 北京时间。"
                    "当前租约结束后，这台机器不会再分给其他 agent"
                )
        elif ext_lease:
            other_group = ext_lease.get("_group") or "其他组"
            eta = ext_lease.get("eta_end") or "-"
            lines.append(
                f"[租约中] {host['id']}  ssh={host['ssh']}  node={host['node_ip']}  "
                f"owner={ext_lease.get('owner')}  来自 {other_group}  lease={ext_lease.get('id')}  "
                f"心跳至 {ext_lease.get('expire_at')}  预计结束 {eta}"
            )
            lines.append(f"    任务 {ext_lease.get('purpose') or ext_lease.get('task_id') or ''}")
            if hold:
                lines.append(
                    f"    管理员预留 {hold.get('id')} 至 {cn_clock(hold['until'])} 北京时间。"
                    "当前租约结束后，这台机器不会再分给其他 agent"
                )
        elif hold:
            lines.append(
                f"[管理员预留] {host['id']}  ssh={host['ssh']}  node={host['node_ip']}  "
                f"owner={hold.get('owner')}  {hold.get('id')}  "
                f"{cn_clock(hold['start_at'])} 至 {cn_clock(hold['until'])} 北京时间"
            )
            lines.append(f"    {hold.get('purpose') or ''}")
        elif not fresh:
            lines.append(f"[未知] {host['id']}  ssh={host['ssh']}  node={host['node_ip']}  观测过期，先 observe-self，不要当空闲")
        elif obs.get("busy"):
            why = obs.get("reason")
            detail = obs.get("detail") or ""
            containers = obs.get("containers") or ""
            lines.append(
                f"[未登记占用] {host['id']}  ssh={host['ssh']}  node={host['node_ip']}  "
                f"原因={why}  {detail}"
            )
            if containers:
                lines.append(f"    容器 {containers}")
        else:
            containers = (obs or {}).get("containers") or ""
            lines.append(f"[空闲] {host['id']}  ssh={host['ssh']}  node={host['node_ip']}  NPU 空闲")
            if (obs or {}).get("detail"):
                lines.append(f"    仍有 Ray 进程（不算占用） {(obs or {}).get('detail')}")
            if containers:
                lines.append(f"    仍有容器（不算占用） {containers}")
            if later:
                lines.append(
                    f"    {cn_clock(later['start_at'])} 起管理员预留至 {cn_clock(later['until'])} 北京时间，"
                    "预计会跨进这个时段的任务拿不到这台"
                )
    lines.append("")
    lines.append("已冻结")
    frozen_hosts = [host for host in world["hosts"] if host.get("frozen")]
    if not frozen_hosts:
        lines.append("  （没有）")
    for host in frozen_hosts:
        lines.append(f"  {host['id']}  ssh={host['ssh']}  node={host['node_ip']}")
    lines.append("")
    ttl = float(cfg.get("agent_ttl_sec") or 1800)
    claim_ttl = float(cfg.get("claim_ttl_sec") or 180)
    waiting = []
    parked = []
    for task in world["tasks"]:
        if task.get("state") != "pending":
            continue
        agent_id = task.get("agent_id") or ""
        if agent_claiming(agent_id, world["agents"], now, claim_ttl):
            waiting.append(task)
        elif agent_alive(agent_id, world["agents"], now, ttl):
            parked.append(task)
    def queue_line(task: dict, index: int | None = None) -> str:
        prefix = f"  {index}. " if index is not None else "  "
        text = (
            f"{prefix}{task.get('owner')}  要 {task.get('nodes')} 台  {task.get('hours')} 小时  "
            f"{task.get('id')}  {task.get('purpose')}"
        )
        wanted = task_host_ids(task)
        if wanted:
            by_id = {host["id"]: host for host in world["hosts"]}
            ips = [by_id[item]["node_ip"] for item in wanted if item in by_id]
            need = int(task.get("nodes") or 1)
            if need < len(wanted):
                text += f"  候选 {','.join(ips)} 任选 {need} 台"
            else:
                text += f"  指定 {','.join(ips)}"
        return text

    lines.append("排队（正在领取）")
    holding = owners_holding(world["leases"], now)
    cap = float(cfg.get("fairness_cap_sec") or 21600)
    ranked = rank_tasks(waiting, world["ledger"], now, cap, holding)
    if not ranked:
        lines.append("  （没有）")
    for index, task in enumerate(ranked, start=1):
        lines.append(queue_line(task, index))
    lines.append("")
    lines.append("已提交、未在领取（不占机器）")
    parked_ranked = rank_tasks(parked, world["ledger"], now, cap, holding)
    if not parked_ranked:
        lines.append("  （没有）")
    for task in parked_ranked:
        lines.append(queue_line(task))
    lines.append("")
    lines.append("在线 agent（30 分钟内有心跳，同任务只保留一条）")
    shown = 0
    for row in online_agents(world["agents"], now, ttl):
        shown += 1
        lines.append(
            f"  - {row.get('owner')}  {row.get('agent_id')}  {row.get('status')}  "
            f"{row.get('purpose') or ''}  {row.get('last_seen')}"
        )
    if not shown:
        lines.append("  （没有）")
    lines.append("")
    lines.append("规则：没拿到租约不要启动训练；不要杀掉不属于自己租约的进程；多机任务整组申请；已冻结的机器不要用。")
    return "\n".join(lines)


def write_board(home: str, world: dict, now: datetime) -> str:
    text = render_board(world, now)
    path = os.path.join(home, "board.md")
    fd, tmp = tempfile.mkstemp(dir=home, prefix=".board-")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(text)
            handle.write("\n")
        os.replace(tmp, path)
    except Exception:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise
    return text


def require_owner(value: str) -> str:
    owner = sanitize_id(value or os.environ.get("COORD_OWNER") or "", "")
    if not owner:
        raise SystemExit("必须提供 --owner 工号，或设置环境变量 COORD_OWNER")
    return owner


def self_host_is_leased(home: str, pool: dict, now: datetime | None = None) -> bool:
    """True when this machine already has a live lease. Waiting here should not run npu-smi."""
    host = match_self(pool)
    if host is None:
        return False
    now = now or now_utc()
    return lease_covering(list_json(os.path.join(home, "leases")), host["id"], now) is not None


def refresh_if_needed(home: str, pool: dict, no_probe: bool, *, only_if_free: bool = False) -> None:
    if no_probe:
        return
    if match_self(pool) is None:
        return
    if only_if_free and self_host_is_leased(home, pool):
        return
    try:
        root = pool_root(home, pool)
        if pool.get("__group"):
            targets = shared_observation_groups(root)
            if any(group == pool.get("__group") for group, _h, _p in targets):
                observe_groups(targets)
                return
        observe_self(home, pool)
    except (OSError, subprocess.SubprocessError) as exc:
        append_event(home, "probe_error", error=str(exc)[:200])


def poll_for_grant(
    home: str,
    pool: dict,
    args,
    owner: str,
    agent_id: str,
    task_id: str | None,
    purpose: str,
) -> dict:
    deadline = time.time() + float(args.timeout)
    last_msg = None
    while True:
        refresh_if_needed(home, pool, args.no_probe, only_if_free=True)
        try:
            result = try_acquire(home, pool, owner, agent_id, task_id, purpose)
        except TimeoutError as exc:
            result = {"waiting": True, "message": str(exc), "reason": "lock_busy"}
        if result.get("granted"):
            return result
        msg = result.get("message") or result.get("reason") or "需要等待"
        if msg != last_msg:
            emit({"waiting": True, "message": msg, "reason": result.get("reason")}, args.json)
            last_msg = msg
        if time.time() >= deadline:
            emit(
                {"waiting": True, "message": result.get("message") or "等待超时", "reason": "timeout"},
                args.json,
            )
            return result
        time.sleep(min(float(args.poll), max(0.05, deadline - time.time())))


def with_lock(home: str, pool: dict):
    return DirLock(
        home,
        stale_sec=float(pool.get("lock_stale_sec") or 45),
        wait_sec=float(pool.get("lock_wait_sec") or 30),
    )


def pool_root(home: str, pool: dict) -> str:
    root = pool.get("__root")
    if root:
        return root
    parent = os.path.dirname(os.path.abspath(home))
    if os.path.basename(parent) == "groups":
        return os.path.dirname(parent)
    return home


def external_lease_rows(home: str, pool: dict, now: datetime) -> list[dict]:
    """Active leases from other groups that touch hosts in this pool. Read-only; never archived here."""
    if not pool_has_shared(pool):
        return []
    root = pool_root(home, pool)
    current_real = os.path.realpath(home)
    local = pool.get("__group")
    rows = []
    seen_homes = set()
    local_by_key = list(pool.get("hosts") or [])
    for other in list_groups(root):
        if other == local:
            continue
        try:
            other_pool = load_pool_file(pool_path(root, other))
        except SystemExit:
            continue
        overlap = False
        for other_host in other_pool.get("hosts") or []:
            if not other_host.get("shared"):
                continue
            for mine in local_by_key:
                if mine.get("shared") and _same_machine(mine, other_host):
                    overlap = True
                    break
            if overlap:
                break
        if not overlap:
            continue
        other_home = group_home(root, other)
        real = os.path.realpath(other_home)
        if real == current_real or real in seen_homes:
            continue
        seen_homes.add(real)
        for lease in list_json(os.path.join(other_home, "leases")):
            if not lease_active(lease, now):
                continue
            touches = any(
                lease_covers_host(lease, mine["id"], mine.get("ssh"), mine.get("node_ip"))
                for mine in local_by_key
                if mine.get("shared")
            )
            if touches:
                tagged = dict(lease)
                tagged["_group"] = other
                rows.append(tagged)
    return rows


@contextmanager
def alloc_lock(home: str, pool: dict):
    """Serialize grants that involve shared hosts across all groups, then take the group lock."""
    if pool_has_shared(pool):
        root = pool_root(home, pool)
        shared = DirLock(
            root,
            stale_sec=float(pool.get("lock_stale_sec") or 45),
            wait_sec=float(pool.get("lock_wait_sec") or 30),
            name="shared-lock",
        )
        with shared:
            with with_lock(home, pool):
                yield
    else:
        with with_lock(home, pool):
            yield


def do_hello(home: str, pool: dict, args) -> int:
    owner = require_owner(args.owner)
    agent_id = sanitize_id(args.agent_id or default_agent_id(), "agent")
    touch_agent(home, owner, agent_id, args.purpose or "", "idle", None)
    with with_lock(home, pool):
        append_event(home, "hello", owner=owner, agent_id=agent_id, purpose=clean_text(args.purpose or "", 200))
    emit({"kind": "hello", "message": f"HELLO {owner} {agent_id}"}, args.json)
    return 0


def requested_host_ids(pool: dict, text: str) -> list[str]:
    wanted = [part.strip() for part in (text or "").split(",") if part.strip()]
    if not wanted:
        return []
    found = []
    for item in wanted:
        host = find_host(pool, item)
        if host is None:
            raise SystemExit(f"没有这台机器: {item}")
        if host["id"] in found:
            raise SystemExit(f"重复指定了机器: {item}")
        if not host_allocatable(host):
            raise SystemExit(f"{host['id']} 已冻结或已停用，不能指定")
        found.append(host["id"])
    return found


def email_address(value: str) -> str:
    local, _, domain = value.partition("@")
    domain = domain.lower()
    if (domain not in EMAIL_DOMAINS or len(local) > 64
            or not re.fullmatch(r"[A-Za-z0-9_+%'-]+(?:\.[A-Za-z0-9_+%'-]+)*", local)):
        raise argparse.ArgumentTypeError(EMAIL_HINT)
    return f"{local}@{domain}"


def send_lease_email(recipient: str, lease: dict) -> None:
    recipient = email_address(recipient)
    # Reload on every grant so certificate and token rotations apply to queued jobs.
    config = read_json(NOTIFY_CONFIG) or {}
    if not all(isinstance(config.get(key), str) and config[key].strip()
               for key in ("host", "cert_pem", "token_file")):
        print("租约已发放，邮件通知配置缺失或无效，请联系管理员", file=sys.stderr)
        return
    context = ssl.create_default_context(cadata=config["cert_pem"])
    token_path = os.path.join(os.path.dirname(NOTIFY_CONFIG), config["token_file"])
    # Read one byte beyond the longest valid file (64 hex digits plus CRLF).
    with open(token_path, "rb") as f:
        match = re.fullmatch(rb"([0-9a-f]{64})(?:\r?\n)?", f.read(67))
    if not match:
        raise ValueError("Invalid notification token")
    token = match.group(1).decode("ascii")
    client = http.client.HTTPSConnection(config["host"], port=443, timeout=5, context=context)
    body = json.dumps({"email": recipient, "lease_id": lease["id"], "nodes": len(lease["hosts"])})
    try:
        client.request("POST", "/v1/lease", body, {"Content-Type": "application/json",
                                                  "Authorization": "Bearer " + token})
        status = client.getresponse().status
        if status != 204:
            print(f"租约通知服务返回 HTTP {status}，本次未确认发信", file=sys.stderr)
    finally:
        client.close()


def notify_grant(recipient: str, lease: dict) -> None:
    # Never hold the scheduler lock or delay starting the job for mail delivery.
    def deliver():
        try:
            send_lease_email(recipient, lease)
        except argparse.ArgumentTypeError as exc:
            print(f"租约已发放，未发送通知。{exc}", file=sys.stderr)
        except Exception as exc:
            # Avoid logging addresses or server-supplied text.
            print(f"租约已发放，邮件通知失败（{type(exc).__name__}）", file=sys.stderr)

    def finish():
        worker.join(timeout=5)
        if worker.is_alive():
            print("租约已发放，邮件发送超时，投递状态未知", file=sys.stderr)

    worker = threading.Thread(target=deliver, daemon=True)
    try:
        worker.start()
    except RuntimeError:
        print("租约已发放，无法启动邮件通知线程", file=sys.stderr)
        return
    atexit.register(finish)


def submit_task(home: str, pool: dict, args) -> str:
    owner = require_owner(args.owner)
    purpose = clean_text(args.purpose or "", 200)
    if not purpose:
        raise SystemExit("必须用 --purpose 写清这件任务，别人要靠它判断要不要让路")
    host_ids = requested_host_ids(pool, getattr(args, "hosts", "") or "")
    if host_ids:
        nodes = len(host_ids) if args.nodes is None else int(args.nodes)
        if nodes < 1 or nodes > len(host_ids):
            raise SystemExit("--nodes 必须在 1 到 --hosts 的台数之间")
    else:
        nodes = 1 if args.nodes is None else int(args.nodes)
    hours = float(args.hours)
    enabled = enabled_hosts(pool["hosts"])
    if nodes < 1 or nodes > len(enabled):
        raise SystemExit(f"--nodes 必须在 1 到 {len(enabled)} 之间。已冻结或已停用的机器不在分配池里。")
    max_hours = float(pool.get("max_hours") or 168)
    if hours <= 0 or hours > max_hours:
        raise SystemExit(f"--hours 必须大于 0 且不超过 {max_hours}")
    agent_id = sanitize_id(args.agent_id or default_agent_id(), "agent")
    touch_agent(home, owner, agent_id, purpose, "queued", None)
    task = {
        "v": 1,
        "id": new_id("task"),
        "owner": owner,
        "agent_id": agent_id,
        "purpose": purpose,
        "nodes": nodes,
        "hours": hours,
        "host_ids": host_ids,
        "submitted_at": iso(now_utc()),
        "state": "pending",
        "lease_id": None,
    }
    if args.email:
        task["email"] = args.email
    with with_lock(home, pool):
        atomic_write(os.path.join(home, "tasks", task["id"] + ".json"), task)
        append_event(
            home,
            "submit",
            task_id=task["id"],
            owner=owner,
            nodes=nodes,
            hours=hours,
            hosts=host_ids,
            purpose=purpose,
        )
    task.pop("email", None)
    emit({"kind": "submit", "message": f"TASK {task['id']}", "task": task}, args.json)
    return task["id"]


def do_submit(home: str, pool: dict, args) -> int:
    submit_task(home, pool, args)
    return 0


def resolve_task(world: dict, owner: str, task_id: str | None) -> dict:
    if task_id:
        task = find_task(world["tasks"], task_id)
        if task is None:
            raise SystemExit(f"没有任务 {task_id}")
        if task.get("owner") != owner:
            raise SystemExit("这个任务属于别人")
        return task
    mine = [
        task
        for task in world["tasks"]
        if task.get("owner") == owner and task.get("state") in ("pending", "paused", "running")
    ]
    if not mine:
        raise SystemExit("你没有排队中的任务。先 submit。")
    mine.sort(key=lambda item: item.get("submitted_at") or "")
    return mine[-1]


def try_acquire(home: str, pool: dict, owner: str, agent_id: str, task_id: str | None, purpose: str) -> dict:
    now = now_utc()
    touch_agent(home, owner, agent_id, purpose, "acquiring", task_id)
    with alloc_lock(home, pool):
        world = load_world(home, pool)
        maintain(home, world, now)
        world = load_world(home, pool)
        task = resolve_task(world, owner, task_id)
        if task.get("state") == "running" and task.get("lease_id"):
            lease = read_json(os.path.join(home, "leases", task["lease_id"] + ".json"))
            if lease and lease_active(lease, now):
                return {"granted": True, "lease": lease, "task": task}
        if task.get("state") == "paused":
            revive_task(home, task)
            task = read_json(os.path.join(home, "tasks", task["id"] + ".json")) or task
        # A new chat gets a new agent id. Rebind so the same owner can resume.
        if task.get("agent_id") != agent_id and task.get("state") in ("pending", "paused"):
            task["agent_id"] = agent_id
            task["state"] = "pending"
            atomic_write(os.path.join(home, "tasks", task["id"] + ".json"), task)
        if task.get("state") != "pending":
            return {"waiting": True, "reason": "not_pending", "message": f"任务状态是 {task.get('state')}，不能再申请"}
        world = load_world(home, pool)
        task = find_task(world["tasks"], task["id"]) or task
        extra_leases = external_lease_rows(home, pool, now)
        decision = decide(
            task,
            world["tasks"],
            world["leases"],
            world["observed"],
            world["agents"],
            world["hosts"],
            world["ledger"],
            now,
            pool,
            world.get("reservations") or [],
            extra_leases=extra_leases,
        )
        if decision["action"] != "grant":
            if "ahead" in decision:
                decision["ahead"] = {k: v for k, v in decision["ahead"].items() if k != "email"}
            return {"waiting": True, "reason": decision["reason"], "message": explain_wait(decision), "decision": decision}
        recipient = task.pop("email", None)
        lease = grant(home, world, task, decision, now)
        touch_agent(home, owner, agent_id, task.get("purpose") or "", "holding", task["id"])
    if recipient:
        notify_grant(recipient, lease)
    return {"granted": True, "lease": lease, "task": task}


def do_acquire(home: str, pool: dict, args) -> int:
    refresh_if_needed(home, pool, args.no_probe, only_if_free=True)
    owner = require_owner(args.owner)
    agent_id = sanitize_id(args.agent_id or default_agent_id(), "agent")
    try:
        result = try_acquire(home, pool, owner, agent_id, args.task, args.purpose or "")
    except TimeoutError as exc:
        emit({"waiting": True, "message": str(exc)}, args.json)
        return 4
    emit(result, args.json)
    return 0 if result.get("granted") else 2


def do_wait(home: str, pool: dict, args) -> int:
    owner = require_owner(args.owner)
    agent_id = sanitize_id(args.agent_id or default_agent_id(), "agent")
    result = poll_for_grant(home, pool, args, owner, agent_id, args.task, args.purpose or "")
    if result.get("granted"):
        emit(result, args.json)
        return 0
    return 2


def renew_lease(home: str, pool: dict, lease_id: str, owner: str) -> dict:
    now = now_utc()
    grace = float(pool.get("grace_sec") or 900)
    with with_lock(home, pool):
        path = os.path.join(home, "leases", lease_id + ".json")
        lease = read_json(path)
        if not lease or lease.get("state") != "held":
            raise SystemExit(f"租约不存在或已结束: {lease_id}")
        if lease.get("owner") != owner:
            raise SystemExit("不能续别人的租约")
        if not lease_active(lease, now):
            raise SystemExit("租约已过期，机器可能已经分给别人")
        lease["last_renew"] = iso(now)
        lease["expire_at"] = iso(now + timedelta(seconds=grace))
        atomic_write(path, lease)
    return lease


def do_renew(home: str, pool: dict, args) -> int:
    owner = require_owner(args.owner)
    lease = renew_lease(home, pool, args.lease, owner)
    emit({"kind": "renew", "message": f"RENEWED {lease['id']} until {lease['expire_at']}", "lease": lease}, args.json)
    return 0


def release_lease(home: str, pool: dict, lease_id: str, owner: str) -> dict:
    now = now_utc()
    with with_lock(home, pool):
        path = os.path.join(home, "leases", lease_id + ".json")
        lease = read_json(path)
        if not lease:
            raise SystemExit(f"没有租约 {lease_id}")
        if lease.get("owner") != owner:
            raise SystemExit("不能释放别人的租约")
        world = load_world(home, pool)
        if lease.get("state") == "held":
            record_usage(world["ledger"], lease, now)
            atomic_write(os.path.join(home, "ledger.json"), world["ledger"])
        lease["state"] = "released"
        task = find_task(world["tasks"], lease.get("task_id"))
        if task and task.get("state") == "running":
            task["state"] = "done"
            task["ended_at"] = iso(now)
            archive(home, "tasks", task)
        archive(home, "leases", lease)
        append_event(home, "release", lease_id=lease_id, owner=owner, task_id=lease.get("task_id"))
    return lease


def do_release(home: str, pool: dict, args) -> int:
    owner = require_owner(args.owner)
    lease_id = args.lease
    if not lease_id and args.task:
        task = read_json(os.path.join(home, "tasks", args.task + ".json"))
        if not task:
            raise SystemExit(f"没有任务 {args.task}")
        lease_id = task.get("lease_id")
    if not lease_id:
        raise SystemExit("要 --lease 或 --task")
    release_lease(home, pool, lease_id, owner)
    touch_agent(home, owner, sanitize_id(args.agent_id or default_agent_id(), "agent"), "", "idle", None)
    emit({"kind": "release", "message": f"RELEASED {lease_id}"}, args.json)
    return 0


def do_cancel(home: str, pool: dict, args) -> int:
    owner = require_owner(args.owner)
    with with_lock(home, pool):
        path = os.path.join(home, "tasks", args.task + ".json")
        task = read_json(path)
        if not task:
            raise SystemExit(f"没有任务 {args.task}")
        if task.get("owner") != owner:
            raise SystemExit("不能取消别人的任务")
        if task.get("state") == "running":
            raise SystemExit("任务还占着机器。先 release，不要直接删队列记录。")
        task["state"] = "cancelled"
        task["ended_at"] = iso(now_utc())
        archive(home, "tasks", task)
        append_event(home, "cancel", task_id=task["id"], owner=owner)
    emit({"kind": "cancel", "message": f"CANCELLED {args.task}"}, args.json)
    return 0


def do_extend(home: str, pool: dict, args) -> int:
    owner = require_owner(args.owner)
    hours = float(args.hours)
    if hours <= 0:
        raise SystemExit("--hours 必须大于 0")
    with with_lock(home, pool):
        path = os.path.join(home, "leases", args.lease + ".json")
        lease = read_json(path)
        if not lease or lease.get("owner") != owner:
            raise SystemExit("不能延长这条租约")
        base = now_utc()
        if lease.get("eta_end"):
            try:
                current = parse_iso(lease["eta_end"])
                if current > base:
                    base = current
            except ValueError:
                pass
        lease["eta_end"] = iso(base + timedelta(hours=hours))
        atomic_write(path, lease)
        append_event(home, "extend", lease_id=lease["id"], owner=owner, eta_end=lease["eta_end"])
    emit({"kind": "extend", "message": f"ETA {lease['id']} {lease['eta_end']}", "lease": lease}, args.json)
    return 0


def do_status(home: str, pool: dict, args) -> int:
    refresh_if_needed(home, pool, args.no_probe)
    with with_lock(home, pool):
        now = now_utc()
        world = load_world(home, pool)
        maintain(home, world, now)
        world = load_world(home, pool)
        world["external_leases"] = external_lease_rows(home, pool, now)
        board = write_board(home, world, now)
    emit({"kind": "status", "board": board}, args.json)
    return 0


def do_observe(home: str, pool: dict, args, targets: list[tuple[str, str, dict]] | None = None) -> int:
    row = observe_groups(targets) if targets is not None else observe_self(home, pool)
    state = "占用" if row["busy"] else "空闲"
    emit({"kind": "observe", "message": f"OBSERVE {row['host_id']} {state} {row['reason']}", "observed": row}, args.json)
    return 0


def do_groups(root: str, args) -> int:
    names = list_groups(root)
    message = "\n".join(names) if names else "（还没有资源池）"
    emit({"kind": "groups", "message": message, "groups": names}, args.json)
    return 0


def resolve_observe_group(root: str) -> tuple[str, str, dict]:
    targets = shared_observation_groups(root)
    return targets[0]


def lease_child_env(home: str, lease_id: str) -> dict:
    env = os.environ.copy()
    lease = read_json(os.path.join(home, "leases", lease_id + ".json")) or {}
    env.update(lease_role_env(lease.get("hosts") or []))
    env["COORD_LEASE"] = lease_id
    return env


def renew_lease_resilient(home: str, pool: dict, lease_id: str, owner: str) -> dict:
    """Renew even when the coord lock is busy. Do not drop a running job for a short lock wait."""
    wait_sec = float(pool.get("lock_wait_sec") or 30)
    deadline = time.time() + max(float(pool.get("grace_sec") or 900) - 60.0, wait_sec * 3)
    last_error: Exception | None = None
    while True:
        try:
            return renew_lease(home, pool, lease_id, owner)
        except TimeoutError as exc:
            last_error = exc
            if time.time() >= deadline:
                raise
            time.sleep(min(5.0, max(1.0, wait_sec / 3)))
        except SystemExit:
            raise
    raise last_error or TimeoutError("协调锁忙，稍后重试")


def release_lease_resilient(home: str, pool: dict, lease_id: str, owner: str) -> dict:
    wait_sec = float(pool.get("lock_wait_sec") or 30)
    deadline = time.time() + max(wait_sec * 6, 120.0)
    while True:
        try:
            return release_lease(home, pool, lease_id, owner)
        except TimeoutError:
            if time.time() >= deadline:
                raise
            time.sleep(min(5.0, max(1.0, wait_sec / 3)))


def hold_until_done(home: str, pool: dict, lease_id: str, owner: str, command: list[str], agent_id: str) -> int:
    proc = None
    lease_row = read_json(os.path.join(home, "leases", lease_id + ".json")) or {}
    task_id = lease_row.get("task_id")
    purpose = lease_row.get("purpose") or ""
    if command:
        proc = subprocess.Popen(command, env=lease_child_env(home, lease_id))
    heartbeat = float(pool.get("heartbeat_sec") or 120)
    try:
        while True:
            try:
                renew_lease_resilient(home, pool, lease_id, owner)
            except SystemExit:
                if proc and proc.poll() is None:
                    proc.terminate()
                raise
            except TimeoutError:
                if proc and proc.poll() is None:
                    proc.terminate()
                raise
            touch_agent(home, owner, agent_id, purpose, "holding", task_id)
            if proc is None:
                time.sleep(heartbeat)
                continue
            waited = 0.0
            while waited < heartbeat:
                if proc.poll() is not None:
                    release_lease_resilient(home, pool, lease_id, owner)
                    touch_agent(home, owner, agent_id, purpose, "idle", None)
                    return int(proc.returncode or 0)
                time.sleep(min(2.0, heartbeat - waited))
                waited += 2.0
    except KeyboardInterrupt:
        if proc and proc.poll() is None:
            proc.terminate()
        try:
            release_lease_resilient(home, pool, lease_id, owner)
        except TimeoutError:
            pass
        touch_agent(home, owner, agent_id, purpose, "idle", None)
        raise


def do_hold(home: str, pool: dict, args) -> int:
    owner = require_owner(args.owner)
    agent_id = sanitize_id(args.agent_id or default_agent_id(), "agent")
    return hold_until_done(home, pool, args.lease, owner, args.command or [], agent_id)


def do_run(home: str, pool: dict, args) -> int:
    if not args.command:
        raise SystemExit("run 需要 -- 后面的命令，例如 coord.py run --owner 工号 --purpose 训练 --nodes 1 --hours 2 -- bash train.sh")
    owner = require_owner(args.owner)
    agent_id = sanitize_id(args.agent_id or default_agent_id(), "agent")
    submit_args = argparse.Namespace(
        owner=owner,
        email=args.email,
        purpose=args.purpose,
        nodes=args.nodes,
        hours=args.hours,
        hosts=getattr(args, "hosts", "") or "",
        agent_id=agent_id,
        json=False,
    )
    task_id = submit_task(home, pool, submit_args)
    result = poll_for_grant(home, pool, args, owner, agent_id, task_id, args.purpose)
    if not result.get("granted"):
        return 2
    lease = result["lease"]
    if not args.json:
        emit(result, False)
    if args.detach:
        cmd = [
            sys.executable,
            os.path.abspath(__file__),
            "--home",
            args.root,
        ]
        if getattr(args, "group", ""):
            cmd.extend(["--group", args.group])
        cmd.extend([
            "hold",
            "--owner",
            owner,
            "--agent-id",
            agent_id,
            "--lease",
            lease["id"],
            "--",
            *args.command,
        ])
        subprocess.Popen(cmd, start_new_session=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        emit({"granted": True, "detached": True, "lease": lease, "message": f"DETACHED {lease['id']}"}, args.json)
        return 0
    return hold_until_done(home, pool, lease["id"], owner, args.command, agent_id)


def do_init(home: str, pool: dict, args) -> int:
    emit({"kind": "init", "message": f"INIT {home} hosts={len(pool['hosts'])}"}, args.json)
    return 0


def save_pool(home: str, pool: dict) -> None:
    path = getattr(load_pool, "path", None)
    if not path:
        raise SystemExit("缺少资源池路径")
    clean = {key: value for key, value in pool.items() if not key.startswith("__")}
    atomic_write(path, clean)


def admin_file(home: str) -> str:
    return os.path.join(home, "admin.json")


def token_digest(token: str) -> str:
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


def require_admin(home: str, args) -> tuple[dict, str]:
    admin = read_json(admin_file(home))
    if not admin or not admin.get("token_sha256"):
        raise SystemExit("还没有管理员。先执行 python3 coord.py admin init --owner <工号>")
    token = (os.environ.get("COORD_ADMIN_TOKEN") or "").strip()
    if not token:
        raise SystemExit("缺少管理员令牌。把令牌放在本机 COORD_ADMIN_TOKEN，不要写进共享盘或规则。")
    stored = str(admin.get("token_sha256") or "")
    digest = token_digest(token)
    if len(digest) != len(stored) or not hmac.compare_digest(digest, stored):
        raise SystemExit("管理员令牌不对")
    owner = require_owner(getattr(args, "owner", ""))
    owners = admin.get("owners") or []
    if owners and owner not in owners:
        raise SystemExit(f"{owner} 不在管理员名单里")
    return admin, owner


def parse_duration(text: str) -> timedelta:
    raw = text.strip().lower()
    if len(raw) < 2:
        raise SystemExit(f"无法解析时长 {text}，用 3h、90m 或 2d")
    unit = raw[-1]
    try:
        amount = float(raw[:-1])
    except ValueError as exc:
        raise SystemExit(f"无法解析时长 {text}，用 3h、90m 或 2d") from exc
    if amount <= 0:
        raise SystemExit("时长必须大于 0")
    if unit == "h":
        return timedelta(hours=amount)
    if unit == "m":
        return timedelta(minutes=amount)
    if unit == "d":
        return timedelta(days=amount)
    raise SystemExit(f"无法解析时长 {text}，用 3h、90m 或 2d")


def parse_when(text: str, now: datetime) -> datetime:
    raw = text.strip()
    lowered = raw.lower()
    if lowered in ("now", "现在"):
        return now
    if raw.startswith("+"):
        return now + parse_duration(raw[1:])
    if raw.endswith("Z"):
        return parse_iso(raw)
    if raw.endswith("+08:00") or raw.endswith("+0800"):
        stamp = raw[:-5] + "+08:00" if raw.endswith("+0800") else raw
        parsed = datetime.fromisoformat(stamp)
        return parsed.astimezone(timezone.utc)
    normalized = raw.replace("/", "-").replace("T", " ")
    for fmt in ("%Y-%m-%d %H:%M", "%Y-%m-%d %H:%M:%S"):
        try:
            local = datetime.strptime(normalized, fmt)
        except ValueError:
            continue
        return local.replace(tzinfo=CN_TZ).astimezone(timezone.utc)
    raise SystemExit(f"无法解析时间 {text}。用 2026-12-09 22:00（北京时间）、+3h 或 now")


def find_host(pool: dict, key: str) -> dict | None:
    for host in pool["hosts"]:
        if key in (host.get("id"), host.get("ssh"), host.get("node_ip")):
            return host
    return None


def resolve_host_ids(pool: dict, text: str, take_all: bool) -> list[str]:
    if take_all:
        return [host["id"] for host in pool["hosts"]]
    wanted = [part.strip() for part in (text or "").split(",") if part.strip()]
    if not wanted:
        raise SystemExit("用 --hosts rack09os1,rack09os6，或 --all")
    found = []
    for item in wanted:
        host = find_host(pool, item)
        if host is None:
            raise SystemExit(f"没有这台机器: {item}")
        if host["id"] not in found:
            found.append(host["id"])
    return found


def do_admin_init(home: str, pool: dict, args) -> int:
    owner = require_owner(args.owner)
    path = admin_file(home)
    existing = read_json(path)
    if existing and not args.rotate:
        raise SystemExit("管理员已经存在。更换令牌用 admin init --rotate，并带上旧令牌。")
    if existing and args.rotate:
        require_admin(home, args)
    token = secrets.token_urlsafe(24)
    owners = list((existing or {}).get("owners") or [])
    if owner not in owners:
        owners.append(owner)
    row = {
        "v": 1,
        "token_sha256": token_digest(token),
        "owners": owners,
        "created_at": (existing or {}).get("created_at") or iso(now_utc()),
        "rotated_at": iso(now_utc()) if existing else None,
    }
    with with_lock(home, pool):
        atomic_write(path, row)
        append_event(home, "admin_init", owner=owner, rotate=bool(existing))
    # One line, so the caller can keep the token off the share.
    print(f"ADMIN_TOKEN {token}")
    emit({"kind": "admin_init", "message": f"ADMIN_READY {owner}", "owner": owner}, args.json)
    return 0


def do_admin_hosts(home: str, pool: dict, args) -> int:
    require_admin(home, args)
    lines = []
    for host in pool["hosts"]:
        if host.get("frozen", False):
            flag = "冻结"
        elif host.get("enabled", True):
            flag = "启用"
        else:
            flag = "停用"
        lines.append(
            f"{flag}  {host['id']}  ssh={host['ssh']}  node={host['node_ip']}  npus={host.get('npus')}  {host.get('model') or ''}"
        )
    emit({"kind": "hosts", "message": "\n".join(lines) or "（池里没有机器）"}, args.json)
    return 0


def do_admin_host_add(home: str, pool: dict, args) -> int:
    _, owner = require_admin(home, args)
    host_id = sanitize_id(args.id, "")
    ssh_addr = (args.ssh or "").strip()
    node_ip = (args.node_ip or "").strip()
    if not host_id or not ssh_addr or not node_ip:
        raise SystemExit("host-add 需要 --id --ssh --node-ip")
    npus = int(args.npus)
    if npus < 1 or npus > 16:
        raise SystemExit("--npus 必须在 1 到 16")
    with with_lock(home, pool):
        pool = load_pool(home)
        if find_host(pool, host_id) or find_host(pool, ssh_addr) or find_host(pool, node_ip):
            raise SystemExit("同名或同地址的机器已经在池里")
        shared_flag = getattr(args, "shared", False)
        for key in (host_id, ssh_addr, node_ip):
            other = other_group_host(args.root, args.group, key)
            if other and not shared_flag:
                raise SystemExit(f"{key} 已经在 {other} 的资源池里；跨组共用需要两边都加 --shared")
        entry = {
            "id": host_id,
            "ssh": ssh_addr,
            "node_ip": node_ip,
            "user": "root",
            "npus": npus,
            "model": clean_text(args.model or "Ascend950DT", 80),
            "enabled": True,
            "frozen": False,
        }
        if shared_flag:
            entry["shared"] = True
        pool["hosts"].append(entry)
        validate_candidate_pool(args.root, args.group, pool)
        save_pool(home, pool)
        append_event(home, "host_add", owner=owner, host_id=host_id, ssh=ssh_addr, node_ip=node_ip, npus=npus)
    emit({"kind": "host_add", "message": f"HOST_ADDED {host_id}"}, args.json)
    return 0


def do_admin_host_set(home: str, pool: dict, args) -> int:
    _, owner = require_admin(home, args)
    with with_lock(home, pool):
        pool = load_pool(home)
        host = find_host(pool, args.id)
        if host is None:
            raise SystemExit(f"没有这台机器: {args.id}")
        shared_flag = host.get("shared") or getattr(args, "shared", False)
        if args.ssh:
            other = find_host(pool, args.ssh.strip())
            if other and other["id"] != host["id"]:
                raise SystemExit("这个 SSH 地址已经属于别的机器")
            taken = other_group_host(args.root, args.group, args.ssh.strip())
            if taken and not shared_flag:
                raise SystemExit(f"{args.ssh.strip()} 已经在 {taken} 的资源池里；跨组共用需要两边都加 --shared")
            host["ssh"] = args.ssh.strip()
        if args.node_ip:
            other = find_host(pool, args.node_ip.strip())
            if other and other["id"] != host["id"]:
                raise SystemExit("这个训练网地址已经属于别的机器")
            taken = other_group_host(args.root, args.group, args.node_ip.strip())
            if taken and not shared_flag:
                raise SystemExit(f"{args.node_ip.strip()} 已经在 {taken} 的资源池里；跨组共用需要两边都加 --shared")
            host["node_ip"] = args.node_ip.strip()
        if args.npus is not None:
            npus = int(args.npus)
            if npus < 1 or npus > 16:
                raise SystemExit("--npus 必须在 1 到 16")
            host["npus"] = npus
        if args.model:
            host["model"] = clean_text(args.model, 80)
        if getattr(args, "shared", False):
            host["shared"] = True
        validate_candidate_pool(args.root, args.group, pool)
        save_pool(home, pool)
        append_event(home, "host_set", owner=owner, host_id=host["id"], ssh=host["ssh"], node_ip=host["node_ip"], npus=host.get("npus"))
    emit({"kind": "host_set", "message": f"HOST_SET {host['id']} ssh={host['ssh']} node={host['node_ip']} npus={host.get('npus')}"}, args.json)
    return 0


def do_admin_host_enabled(home: str, pool: dict, args, enabled: bool) -> int:
    _, owner = require_admin(home, args)
    with with_lock(home, pool):
        pool = load_pool(home)
        host = find_host(pool, args.id)
        if host is None:
            raise SystemExit(f"没有这台机器: {args.id}")
        host["enabled"] = enabled
        save_pool(home, pool)
        append_event(home, "host_enable" if enabled else "host_disable", owner=owner, host_id=host["id"])
    word = "HOST_ENABLED" if enabled else "HOST_DISABLED"
    emit({"kind": word.lower(), "message": f"{word} {host['id']}"}, args.json)
    return 0


def do_admin_host_remove(home: str, pool: dict, args) -> int:
    _, owner = require_admin(home, args)
    now = now_utc()
    with with_lock(home, pool):
        pool = load_pool(home)
        host = find_host(pool, args.id)
        if host is None:
            raise SystemExit(f"没有这台机器: {args.id}")
        world = load_world(home, pool)
        if lease_covering(world["leases"], host["id"], now):
            raise SystemExit("这台机器还有未过期租约。可先 admin revoke 收回租约记录；那样不会杀掉进程。")
        pool["hosts"] = [item for item in pool["hosts"] if item["id"] != host["id"]]
        save_pool(home, pool)
        for row in world["reservations"]:
            if host["id"] not in (row.get("hosts") or []):
                continue
            row["hosts"] = [item for item in row["hosts"] if item != host["id"]]
            if row["hosts"]:
                atomic_write(os.path.join(home, "reservations", row["id"] + ".json"), row)
            else:
                row["state"] = "cancelled"
                archive(home, "reservations", row)
        append_event(home, "host_remove", owner=owner, host_id=host["id"])
    emit({"kind": "host_remove", "message": f"HOST_REMOVED {host['id']}"}, args.json)
    return 0


def do_admin_reserve(home: str, pool: dict, args) -> int:
    _, owner = require_admin(home, args)
    purpose = clean_text(args.purpose or "", 200)
    if not purpose:
        raise SystemExit("用 --purpose 写明这段时间为什么不把机器分给其他 agent")
    now = now_utc()
    start = parse_when(args.start, now) if args.start else now
    if args.until and args.span:
        raise SystemExit("--until 和 --for 只写一个")
    if args.until:
        until = parse_when(args.until, now)
    elif args.span:
        until = start + parse_duration(args.span)
    else:
        raise SystemExit('要写 --for 3h，或 --until "2026-12-09 22:00"')
    if until <= max(start, now):
        raise SystemExit("结束时间必须晚于现在，也要晚于开始时间")
    if until - start > timedelta(days=14):
        raise SystemExit("单次预留最长 14 天，到点后续约即可")
    with with_lock(home, pool):
        pool = load_pool(home)
        host_ids = resolve_host_ids(pool, args.hosts, args.all)
        world = load_world(home, pool)
        notes = []
        for host_id in host_ids:
            lease = lease_covering(world["leases"], host_id, now)
            if lease:
                notes.append(f"{host_id} 仍有租约 {lease['id']} owner={lease.get('owner')}")
        row = {
            "v": 1,
            "id": new_id("hold"),
            "owner": owner,
            "purpose": purpose,
            "hosts": host_ids,
            "start_at": iso(start),
            "until": iso(until),
            "created_at": iso(now),
            "state": "active",
        }
        atomic_write(os.path.join(home, "reservations", row["id"] + ".json"), row)
        append_event(
            home,
            "admin_reserve",
            owner=owner,
            reserve_id=row["id"],
            hosts=host_ids,
            start_at=row["start_at"],
            until=row["until"],
            purpose=purpose,
        )
    lines = [
        f"RESERVED {row['id']}",
        f"WINDOW {cn_clock(start)} 至 {cn_clock(until)} 北京时间",
        f"HOSTS {','.join(host_ids)}",
    ]
    if notes:
        lines.append("NOTE 这些机器上的进程不会被杀掉。租约结束后，预留继续生效，其他 agent 拿不到：")
        lines.extend(f"  {item}" for item in notes)
    emit({"kind": "reserve", "message": "\n".join(lines), "reservation": row}, args.json)
    return 0


def do_admin_unreserve(home: str, pool: dict, args) -> int:
    _, owner = require_admin(home, args)
    with with_lock(home, pool):
        path = os.path.join(home, "reservations", args.id + ".json")
        row = read_json(path)
        if not row:
            raise SystemExit(f"没有预留 {args.id}")
        row["state"] = "cancelled"
        archive(home, "reservations", row)
        append_event(home, "admin_unreserve", owner=owner, reserve_id=args.id)
    emit({"kind": "unreserve", "message": f"UNRESERVED {args.id}"}, args.json)
    return 0


def do_admin_revoke(home: str, pool: dict, args) -> int:
    _, owner = require_admin(home, args)
    now = now_utc()
    with with_lock(home, pool):
        path = os.path.join(home, "leases", args.lease + ".json")
        lease = read_json(path)
        if not lease:
            raise SystemExit(f"没有租约 {args.lease}")
        world = load_world(home, pool)
        if lease.get("state") == "held":
            record_usage(world["ledger"], lease, now)
            atomic_write(os.path.join(home, "ledger.json"), world["ledger"])
        lease["state"] = "revoked"
        lease["revoked_by"] = owner
        task = find_task(world["tasks"], lease.get("task_id"))
        if task and task.get("state") == "running":
            task["state"] = "revoked"
            task["ended_at"] = iso(now)
            atomic_write(os.path.join(home, "tasks", task["id"] + ".json"), task)
        archive(home, "leases", lease)
        append_event(home, "admin_revoke", owner=owner, lease_id=lease.get("id"), task_owner=lease.get("owner"))
    emit(
        {
            "kind": "revoke",
            "message": f"REVOKED {args.lease} 已收回租约记录，没有杀进程。若 NPU 仍在跑，看板会显示未登记占用。",
        },
        args.json,
    )
    return 0


def do_admin_owner_add(home: str, pool: dict, args) -> int:
    _, actor = require_admin(home, args)
    person = sanitize_id(args.id, "")
    if not person:
        raise SystemExit("需要 --id 工号")
    with with_lock(home, pool):
        admin = read_json(admin_file(home)) or {}
        owners = list(admin.get("owners") or [])
        if person not in owners:
            owners.append(person)
        admin["owners"] = owners
        atomic_write(admin_file(home), admin)
        append_event(home, "owner_add", owner=actor, added=person)
    emit({"kind": "owner_add", "message": f"OWNER_ADDED {person}"}, args.json)
    return 0


def do_admin_owner_remove(home: str, pool: dict, args) -> int:
    _, actor = require_admin(home, args)
    person = sanitize_id(args.id, "")
    with with_lock(home, pool):
        admin = read_json(admin_file(home)) or {}
        owners = [item for item in (admin.get("owners") or []) if item != person]
        if not owners:
            raise SystemExit("至少保留一个管理员")
        admin["owners"] = owners
        atomic_write(admin_file(home), admin)
        append_event(home, "owner_remove", owner=actor, removed=person)
    emit({"kind": "owner_remove", "message": f"OWNER_REMOVED {person}"}, args.json)
    return 0


def dispatch_admin(home: str, pool: dict, args) -> int:
    cmd = args.admin_cmd
    if cmd == "init":
        return do_admin_init(home, pool, args)
    if cmd == "hosts":
        return do_admin_hosts(home, pool, args)
    if cmd == "host-add":
        return do_admin_host_add(home, pool, args)
    if cmd == "host-set":
        return do_admin_host_set(home, pool, args)
    if cmd == "host-disable":
        return do_admin_host_enabled(home, pool, args, False)
    if cmd == "host-enable":
        return do_admin_host_enabled(home, pool, args, True)
    if cmd == "host-remove":
        return do_admin_host_remove(home, pool, args)
    if cmd == "reserve":
        return do_admin_reserve(home, pool, args)
    if cmd == "unreserve":
        return do_admin_unreserve(home, pool, args)
    if cmd == "revoke":
        return do_admin_revoke(home, pool, args)
    if cmd == "owner-add":
        return do_admin_owner_add(home, pool, args)
    if cmd == "owner-remove":
        return do_admin_owner_remove(home, pool, args)
    raise SystemExit(f"未知管理命令 {cmd}")


def split_global(argv: list[str]) -> tuple[str, str, bool, bool, list[str]]:
    """Pull --home/--group/--json/--no-probe from anywhere before the command '--'."""
    if "--" in argv:
        cut = argv.index("--")
        head, tail = argv[:cut], argv[cut:]
    else:
        head, tail = list(argv), []
    home = DEFAULT_HOME
    group = (os.environ.get("COORD_GROUP") or "").strip()
    as_json = False
    no_probe = False
    rest: list[str] = []
    index = 0
    while index < len(head):
        item = head[index]
        if item == "--home" and index + 1 < len(head):
            home = head[index + 1]
            index += 2
            continue
        if item == "--group" and index + 1 < len(head):
            group = head[index + 1]
            index += 2
            continue
        if item == "--json":
            as_json = True
            index += 1
            continue
        if item == "--no-probe":
            no_probe = True
            index += 1
            continue
        rest.append(item)
        index += 1
    return home, group, as_json, no_probe, rest + tail


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="共享昇腾机器的 agent 协调")
    sub = parser.add_subparsers(dest="cmd", required=True)

    def add_owner(p):
        p.add_argument("--owner", default=os.environ.get("COORD_OWNER", ""))
        p.add_argument("--agent-id", default=os.environ.get("COORD_AGENT", ""))

    hello = sub.add_parser("hello")
    add_owner(hello)
    hello.add_argument("--purpose", default="")

    submit = sub.add_parser("submit")
    add_owner(submit)
    submit.add_argument("--purpose", required=True)
    submit.add_argument("--nodes", type=int, default=None)
    submit.add_argument("--hosts", default="", help="仅当用户点名机器时使用；ssh、node_ip 或名字，逗号分隔；--nodes 小于列表台数时任选 N 台")
    submit.add_argument("--hours", type=float, required=True)
    submit.add_argument("--email", type=email_address, help="获得租约时发邮件。" + EMAIL_HINT)

    acquire = sub.add_parser("acquire")
    add_owner(acquire)
    acquire.add_argument("--task", default="")
    acquire.add_argument("--purpose", default="")

    wait = sub.add_parser("wait")
    add_owner(wait)
    wait.add_argument("--task", default="")
    wait.add_argument("--purpose", default="")
    wait.add_argument("--timeout", type=float, default=3600)
    wait.add_argument("--poll", type=float, default=20)

    renew = sub.add_parser("renew")
    add_owner(renew)
    renew.add_argument("--lease", required=True)

    release = sub.add_parser("release")
    add_owner(release)
    release.add_argument("--lease", default="")
    release.add_argument("--task", default="")

    cancel = sub.add_parser("cancel")
    add_owner(cancel)
    cancel.add_argument("--task", required=True)

    extend = sub.add_parser("extend")
    add_owner(extend)
    extend.add_argument("--lease", required=True)
    extend.add_argument("--hours", type=float, required=True)

    sub.add_parser("status")
    sub.add_parser("observe-self")
    sub.add_parser("init")
    sub.add_parser("groups")

    hold = sub.add_parser("hold")
    add_owner(hold)
    hold.add_argument("--lease", required=True)
    hold.add_argument("command", nargs=argparse.REMAINDER)

    run = sub.add_parser("run")
    add_owner(run)
    run.add_argument("--purpose", required=True)
    run.add_argument("--nodes", type=int, default=None)
    run.add_argument("--hosts", default="", help="仅当用户点名机器时使用；ssh、node_ip 或名字，逗号分隔；--nodes 小于列表台数时任选 N 台")
    run.add_argument("--hours", type=float, required=True)
    run.add_argument("--email", type=email_address, help="获得租约时发邮件。" + EMAIL_HINT)
    run.add_argument("--timeout", type=float, default=3600)
    run.add_argument("--poll", type=float, default=20)
    run.add_argument("--detach", action="store_true")
    run.add_argument("command", nargs=argparse.REMAINDER)

    admin = sub.add_parser("admin")
    admin_sub = admin.add_subparsers(dest="admin_cmd", required=True)

    init_admin = admin_sub.add_parser("init")
    add_owner(init_admin)
    init_admin.add_argument("--rotate", action="store_true")

    hosts_cmd = admin_sub.add_parser("hosts")
    add_owner(hosts_cmd)

    host_add = admin_sub.add_parser("host-add")
    add_owner(host_add)
    host_add.add_argument("--id", required=True)
    host_add.add_argument("--ssh", required=True)
    host_add.add_argument("--node-ip", required=True)
    host_add.add_argument("--npus", type=int, default=8)
    host_add.add_argument("--model", default="Ascend950DT")
    host_add.add_argument("--shared", action="store_true", help="跨组共用机器；需在相关各组的池里都标 shared")

    host_set = admin_sub.add_parser("host-set")
    add_owner(host_set)
    host_set.add_argument("--id", required=True)
    host_set.add_argument("--ssh", default="")
    host_set.add_argument("--node-ip", default="")
    host_set.add_argument("--npus", type=int, default=None)
    host_set.add_argument("--model", default="")
    host_set.add_argument("--shared", action="store_true")

    host_disable = admin_sub.add_parser("host-disable")
    add_owner(host_disable)
    host_disable.add_argument("--id", required=True)

    host_enable = admin_sub.add_parser("host-enable")
    add_owner(host_enable)
    host_enable.add_argument("--id", required=True)

    host_remove = admin_sub.add_parser("host-remove")
    add_owner(host_remove)
    host_remove.add_argument("--id", required=True)

    reserve = admin_sub.add_parser("reserve")
    add_owner(reserve)
    reserve.add_argument("--hosts", default="")
    reserve.add_argument("--all", action="store_true")
    reserve.add_argument("--from", dest="start", default="")
    reserve.add_argument("--until", default="")
    reserve.add_argument("--for", dest="span", default="")
    reserve.add_argument("--purpose", required=True)

    unreserve = admin_sub.add_parser("unreserve")
    add_owner(unreserve)
    unreserve.add_argument("--id", required=True)

    revoke = admin_sub.add_parser("revoke")
    add_owner(revoke)
    revoke.add_argument("--lease", required=True)

    owner_add = admin_sub.add_parser("owner-add")
    add_owner(owner_add)
    owner_add.add_argument("--id", required=True)

    owner_remove = admin_sub.add_parser("owner-remove")
    add_owner(owner_remove)
    owner_remove.add_argument("--id", required=True)
    return parser


def strip_dashdash(command: list[str] | None) -> list[str]:
    if not command:
        return []
    if command[0] == "--":
        return command[1:]
    return command


def main(argv: list[str] | None = None) -> int:
    _utf8_stdio()
    if argv is None:
        argv = sys.argv[1:]
    home_arg, group_arg, as_json, no_probe, rest = split_global(list(argv))
    parser = build_parser()
    args = parser.parse_args(rest)
    args.home = home_arg
    args.group = group_arg
    args.json = as_json
    args.no_probe = no_probe
    root = os.path.abspath(args.home)
    args.root = root
    args.command = strip_dashdash(getattr(args, "command", None))
    if args.cmd == "groups":
        return do_groups(root, args)
    if legacy_pool_path(root):
        home, pool = ensure_legacy(root)
        if args.cmd == "observe-self":
            return do_observe(home, pool, args)
        if args.cmd == "init":
            return do_init(home, pool, args)
        if args.cmd == "hello":
            return do_hello(home, pool, args)
        if args.cmd == "submit":
            return do_submit(home, pool, args)
        if args.cmd == "acquire":
            return do_acquire(home, pool, args)
        if args.cmd == "wait":
            return do_wait(home, pool, args)
        if args.cmd == "renew":
            return do_renew(home, pool, args)
        if args.cmd == "release":
            return do_release(home, pool, args)
        if args.cmd == "cancel":
            return do_cancel(home, pool, args)
        if args.cmd == "extend":
            return do_extend(home, pool, args)
        if args.cmd == "status":
            return do_status(home, pool, args)
        if args.cmd == "hold":
            return do_hold(home, pool, args)
        if args.cmd == "run":
            return do_run(home, pool, args)
        if args.cmd == "admin":
            return dispatch_admin(home, pool, args)
        parser.error("未知命令")
        return 1
    if args.cmd == "observe-self":
        targets = shared_observation_groups(root)
        _group, home, pool = targets[0]
        args.group = _group
        return do_observe(home, pool, args, targets=targets)
    if not args.group:
        known = " ".join(list_groups(root)) or "（还没有资源池）"
        raise SystemExit(f"需要 --group。当前有: {known}")
    home, pool = ensure_group(root, args.group)
    args.group = require_group_name(args.group)
    if args.cmd == "init":
        return do_init(home, pool, args)
    if args.cmd == "hello":
        return do_hello(home, pool, args)
    if args.cmd == "submit":
        return do_submit(home, pool, args)
    if args.cmd == "acquire":
        return do_acquire(home, pool, args)
    if args.cmd == "wait":
        return do_wait(home, pool, args)
    if args.cmd == "renew":
        return do_renew(home, pool, args)
    if args.cmd == "release":
        return do_release(home, pool, args)
    if args.cmd == "cancel":
        return do_cancel(home, pool, args)
    if args.cmd == "extend":
        return do_extend(home, pool, args)
    if args.cmd == "status":
        return do_status(home, pool, args)
    if args.cmd == "hold":
        return do_hold(home, pool, args)
    if args.cmd == "run":
        return do_run(home, pool, args)
    if args.cmd == "admin":
        return dispatch_admin(home, pool, args)
    parser.error("未知命令")
    return 1


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except TimeoutError as exc:
        print(str(exc), file=sys.stderr)
        raise SystemExit(4)
