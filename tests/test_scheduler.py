#!/usr/bin/env python3
"""Scheduler and ledger tests. They do not touch the real servers."""

import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
import unittest
from datetime import datetime, timedelta, timezone
from io import StringIO
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import coord  # noqa: E402


def _hosts():
    hosts = [
        {"id": "rack09os1", "ssh": "10.0.0.11", "node_ip": "192.168.10.11", "user": "root", "npus": 8, "model": "Ascend950DT"},
        {"id": "rack09os5", "ssh": "10.0.0.15", "node_ip": "192.168.10.15", "user": "root", "npus": 8, "model": "Ascend950DT"},
        {"id": "rack09os6", "ssh": "10.0.0.16", "node_ip": "192.168.10.16", "user": "root", "npus": 8, "model": "Ascend950DT"},
        {"id": "rack09os7", "ssh": "10.0.0.17", "node_ip": "192.168.10.17", "user": "root", "npus": 8, "model": "Ascend950DT"},
    ]
    for host in hosts:
        host["frozen"] = False
        host["enabled"] = True
    return hosts


def _cfg():
    return {
        "agent_ttl_sec": 1800,
        "observe_ttl_sec": 180,
        "fairness_cap_sec": 21600,
        "short_backfill_hours": 2,
        "grace_sec": 900,
    }


def _obs(now, busy=()):
    rows = {}
    for host in _hosts():
        rows[host["id"]] = {
            "host_id": host["id"],
            "busy": host["id"] in busy,
            "probed_at": coord.iso(now),
            "reason": "npu" if host["id"] in busy else "idle",
        }
    return rows


def _agent(agent_id, owner, now, skew_sec=0):
    return {
        "agent_id": agent_id,
        "owner": owner,
        "last_seen": coord.iso(now - timedelta(seconds=skew_sec)),
        "status": "acquiring",
    }


def _task(task_id, owner, agent_id, nodes, hours, now, age_sec=0):
    return {
        "id": task_id,
        "owner": owner,
        "agent_id": agent_id,
        "purpose": task_id,
        "nodes": nodes,
        "hours": hours,
        "submitted_at": coord.iso(now - timedelta(seconds=age_sec)),
        "state": "pending",
    }


def _lease(host_id, eta, now):
    return {
        "id": "lease-" + host_id,
        "state": "held",
        "owner": "held",
        "expire_at": coord.iso(now + timedelta(minutes=10)),
        "eta_end": coord.iso(eta),
        "acquired_at": coord.iso(now - timedelta(minutes=5)),
        "hosts": [{"id": host_id, "ssh": "x", "node_ip": "y", "npus": list(range(8))}],
    }


class ParseObserveTest(unittest.TestCase):
    def test_idle_ignores_zombies(self):
        npu = "\n".join(f"No running processes found in NPU {i}" for i in range(8))
        ps = "Z    [raylet] <defunct>\n"
        row = coord.parse_observe(npu, ps, 8)
        self.assertFalse(row["busy"])
        self.assertEqual(row["reason"], "idle")

    def test_npu_process_is_busy(self):
        row = coord.parse_observe("NPU processes listed\n", "", 8)
        self.assertTrue(row["busy"])
        self.assertEqual(row["reason"], "npu")

    def test_live_ray_without_npu_process_is_not_occupancy(self):
        npu = "\n".join(f"No running processes found in NPU {i}" for i in range(8))
        ps = "R    /usr/bin/ray start --head\n"
        row = coord.parse_observe(npu, ps, 8)
        self.assertFalse(row["busy"])
        self.assertEqual(row["reason"], "runtime")
        self.assertIn("ray start", row["detail"])


class DecideTest(unittest.TestCase):
    def setUp(self):
        self.now = coord.now_utc()
        self.hosts = _hosts()
        self.cfg = _cfg()

    def decide(self, task, tasks, leases=None, busy=(), agents=None, ledger=None, reservations=None):
        if agents is None:
            agents = [_agent(item["agent_id"], item["owner"], self.now) for item in tasks]
        return coord.decide(
            task,
            tasks,
            leases or [],
            _obs(self.now, busy),
            agents,
            self.hosts,
            ledger or {"entries": []},
            self.now,
            self.cfg,
            reservations or [],
        )

    def test_first_leased_host_is_the_ray_head(self):
        roles = coord.lease_role_env(
            [
                {"ssh": "10.0.0.11", "node_ip": "192.168.10.11"},
                {"ssh": "10.0.0.15", "node_ip": "192.168.10.15"},
            ]
        )
        self.assertEqual(roles["RAY_HEAD"], "192.168.10.11")
        self.assertEqual(roles["RAY_HEAD_SSH"], "10.0.0.11")
        self.assertEqual(roles["RAY_WORKERS"], "192.168.10.15")
        self.assertEqual(roles["RAY_WORKER_SSH"], "10.0.0.15")
        self.assertEqual(roles["NODE_IPS"].split(",")[0], roles["RAY_HEAD"])

    def test_specific_host_is_granted_in_requested_order(self):
        task = _task("pin", "a", "a1", 2, 1, self.now, 10)
        task["host_ids"] = ["rack09os5", "rack09os1"]
        decision = self.decide(task, [task])
        self.assertEqual(decision["action"], "grant")
        self.assertEqual([host["id"] for host in decision["hosts"]], ["rack09os5", "rack09os1"])

    def test_candidate_subset_picks_free_one_in_requested_order(self):
        task = _task("pick", "a", "a1", 1, 1, self.now, 10)
        task["host_ids"] = ["rack09os5", "rack09os1"]
        decision = self.decide(task, [task])
        self.assertEqual(decision["action"], "grant")
        self.assertEqual([host["id"] for host in decision["hosts"]], ["rack09os5"])

        decision = self.decide(task, [task], busy=("rack09os5",))
        self.assertEqual(decision["action"], "grant")
        self.assertEqual([host["id"] for host in decision["hosts"]], ["rack09os1"])

    def test_candidate_subset_never_uses_hosts_outside_candidates(self):
        task = _task("pick", "a", "a1", 1, 1, self.now, 10)
        task["host_ids"] = ["rack09os1", "rack09os5"]
        decision = self.decide(task, [task], busy=("rack09os1", "rack09os5"))
        self.assertEqual(decision["action"], "wait")
        self.assertEqual(decision["reason"], "insufficient")
        self.assertEqual(decision["need"], 1)

    def test_candidate_subset_still_waits_for_enough_candidates(self):
        task = _task("pick", "a", "a1", 2, 1, self.now, 10)
        task["host_ids"] = ["rack09os1", "rack09os5", "rack09os6"]
        decision = self.decide(task, [task], busy=("rack09os1", "rack09os6"))
        self.assertEqual(decision["action"], "wait")
        self.assertEqual(decision["reason"], "insufficient")
        self.assertEqual([host["id"] for host in self.decide(_task("g", "b", "b1", 1, 1, self.now), [_task("g", "b", "b1", 1, 1, self.now)], busy=("rack09os1", "rack09os5", "rack09os6"))["hosts"]], ["rack09os7"])

    def test_other_requests_leave_a_specified_machine(self):
        pin = _task("pin", "a", "a1", 1, 2, self.now, 60)
        pin["host_ids"] = ["rack09os1"]
        other = _task("other", "b", "b1", 1, 1, self.now, 10)
        decision = self.decide(other, [pin, other])
        self.assertEqual(decision["action"], "grant")
        self.assertEqual(decision["hosts"][0]["id"], "rack09os5")
        granted = self.decide(pin, [pin, other])
        self.assertEqual([host["id"] for host in granted["hosts"]], ["rack09os1"])

    def test_only_free_machine_still_goes_to_the_earlier_specific_request(self):
        pin = _task("pin", "a", "a1", 1, 2, self.now, 60)
        pin["host_ids"] = ["rack09os1"]
        other = _task("other", "b", "b1", 1, 1, self.now, 10)
        decision = self.decide(other, [pin, other], busy=("rack09os5", "rack09os6", "rack09os7"))
        self.assertEqual(decision["reason"], "behind")

    def test_busy_specific_request_does_not_hold_other_idle_machines(self):
        pin = _task("pin", "a", "a1", 1, 3, self.now, 60)
        pin["host_ids"] = ["rack09os7"]
        other = _task("other", "b", "b1", 1, 2, self.now, 10)
        leases = [
            _lease("rack09os1", self.now + timedelta(minutes=15), self.now),
            _lease("rack09os5", self.now + timedelta(hours=1), self.now),
            _lease("rack09os7", self.now + timedelta(hours=3), self.now),
        ]
        decision = self.decide(other, [pin, other], leases=leases)
        self.assertEqual(decision["action"], "grant")
        self.assertEqual(decision["hosts"][0]["id"], "rack09os6")

    def test_short_job_can_use_idle_half_of_a_waiting_specific_pair(self):
        pin = _task("pin", "a", "a1", 2, 3, self.now, 60)
        pin["host_ids"] = ["rack09os6", "rack09os7"]
        short = _task("short", "b", "b1", 1, 1, self.now, 10)
        long = _task("long", "c", "c1", 1, 10, self.now, 5)
        leases = [
            _lease("rack09os1", self.now + timedelta(hours=3), self.now),
            _lease("rack09os5", self.now + timedelta(hours=3), self.now),
            _lease("rack09os7", self.now + timedelta(hours=3), self.now),
        ]
        granted = self.decide(short, [pin, short], leases=leases)
        self.assertEqual(granted["action"], "grant")
        self.assertEqual(granted["hosts"][0]["id"], "rack09os6")
        held = self.decide(long, [pin, long], leases=leases)
        self.assertEqual(held["reason"], "hold_for_gang")

    def test_grants_one_whole_machine(self):
        task = _task("b", "b", "b1", 1, 1, self.now, 10)
        decision = self.decide(task, [task])
        self.assertEqual(decision["action"], "grant")
        self.assertEqual([host["id"] for host in decision["hosts"]], ["rack09os1"])
        self.assertFalse(decision["backfill"])

    def test_does_not_take_a_partial_gang(self):
        task = _task("gang", "a", "a1", 4, 6, self.now, 30)
        decision = self.decide(task, [task], busy=("rack09os6", "rack09os7"))
        self.assertEqual(decision["action"], "wait")
        self.assertEqual(decision["reason"], "insufficient")
        self.assertEqual(decision["hosts"], [])

    def test_earlier_feasible_task_keeps_the_queue(self):
        first = _task("first", "a", "a1", 1, 2, self.now, 60)
        second = _task("second", "b", "b1", 1, 1, self.now, 10)
        decision = self.decide(second, [first, second])
        self.assertEqual(decision["reason"], "behind")

    def test_holder_yields_the_idle_machine_to_someone_with_none(self):
        more = _task("more", "a", "a1", 1, 2, self.now, 60)
        needy = _task("needy", "b", "b1", 1, 1, self.now, 10)
        lease = _lease("rack09os5", self.now + timedelta(hours=2), self.now)
        lease["owner"] = "a"
        decision = self.decide(needy, [more, needy], leases=[lease])
        self.assertEqual(decision["action"], "grant")
        self.assertEqual(decision["hosts"][0]["id"], "rack09os1")
        blocked = self.decide(more, [more, needy], leases=[lease])
        self.assertEqual(blocked["reason"], "behind")
        alone = self.decide(more, [more], leases=[lease])
        self.assertEqual(alone["action"], "grant")

    def test_two_holders_keep_submit_order(self):
        first = _task("a-more", "a", "a1", 1, 1, self.now, 60)
        second = _task("b-more", "b", "b1", 1, 1, self.now, 10)
        one = _lease("rack09os5", self.now + timedelta(hours=2), self.now)
        one["owner"] = "a"
        two = _lease("rack09os6", self.now + timedelta(hours=2), self.now)
        two["owner"] = "b"
        decision = self.decide(second, [first, second], leases=[one, two])
        self.assertEqual(decision["reason"], "behind")

    def test_short_job_backfills_while_gang_waits_on_unknown_busy(self):
        gang = _task("gang", "a", "a1", 4, 8, self.now, 60)
        short = _task("short", "b", "b1", 1, 1, self.now, 10)
        decision = self.decide(short, [gang, short], busy=("rack09os6", "rack09os7"))
        self.assertEqual(decision["action"], "grant")
        self.assertTrue(decision["backfill"])
        self.assertEqual(decision["hosts"][0]["id"], "rack09os1")

    def test_long_job_does_not_backfill_when_eta_unknown(self):
        gang = _task("gang", "a", "a1", 4, 8, self.now, 60)
        long = _task("long", "b", "b1", 1, 6, self.now, 10)
        decision = self.decide(long, [gang, long], busy=("rack09os6", "rack09os7"))
        self.assertEqual(decision["reason"], "hold_for_gang")

    def test_backfill_must_not_push_a_gang_past_known_eta(self):
        gang = _task("gang", "a", "a1", 4, 8, self.now, 60)
        long = _task("long", "b", "b1", 2, 20, self.now, 10)
        leases = [
            _lease("rack09os6", self.now + timedelta(hours=10), self.now),
            _lease("rack09os7", self.now + timedelta(hours=10), self.now),
        ]
        decision = self.decide(long, [gang, long], leases=leases)
        self.assertEqual(decision["reason"], "hold_for_gang")

    def test_backfill_allowed_when_it_finishes_before_the_gang(self):
        gang = _task("gang", "a", "a1", 4, 8, self.now, 60)
        short = _task("short", "b", "b1", 2, 1, self.now, 10)
        leases = [
            _lease("rack09os6", self.now + timedelta(hours=10), self.now),
            _lease("rack09os7", self.now + timedelta(hours=10), self.now),
        ]
        decision = self.decide(short, [gang, short], leases=leases)
        self.assertEqual(decision["action"], "grant")
        self.assertTrue(decision["backfill"])

    def test_submitted_task_does_not_block_until_it_is_acquiring(self):
        parked = _task("parked", "a", "a1", 1, 2, self.now, 600)
        live = _task("live", "b", "b1", 1, 1, self.now, 10)
        agents = [
            {**_agent("a1", "a", self.now), "status": "queued"},
            _agent("b1", "b", self.now),
        ]
        decision = self.decide(live, [parked, live], agents=agents)
        self.assertEqual(decision["action"], "grant")
        self.assertEqual(decision["hosts"][0]["id"], "rack09os1")

    def test_stale_acquire_does_not_keep_the_queue(self):
        parked = _task("parked", "a", "a1", 1, 2, self.now, 600)
        live = _task("live", "b", "b1", 1, 1, self.now, 10)
        agents = [
            _agent("a1", "a", self.now, skew_sec=600),
            _agent("b1", "b", self.now),
        ]
        decision = self.decide(live, [parked, live], agents=agents)
        self.assertEqual(decision["action"], "grant")

    def test_offline_agent_does_not_block(self):
        stale = _task("stale", "a", "a1", 4, 8, self.now, 60)
        live = _task("live", "b", "b1", 1, 1, self.now, 10)
        agents = [
            _agent("a1", "a", self.now, skew_sec=7200),
            _agent("b1", "b", self.now),
        ]
        decision = self.decide(live, [stale, live], agents=agents)
        self.assertEqual(decision["action"], "grant")

    def test_recent_heavy_user_yields(self):
        heavy = _task("heavy", "a", "a1", 1, 1, self.now, 600)
        light = _task("light", "b", "b1", 1, 1, self.now, 60)
        ledger = {
            "entries": [
                {"owner": "a", "host_hours": 48, "recorded_at": coord.iso(self.now), "task_id": "old", "lease_id": "old"}
            ]
        }
        decision = self.decide(heavy, [heavy, light], ledger=ledger)
        self.assertEqual(decision["reason"], "behind")

    def test_current_reservation_is_not_given_to_agents(self):
        task = _task("b", "b", "b1", 1, 1, self.now, 10)
        hold = {
            "id": "hold-1",
            "state": "active",
            "owner": "admin",
            "purpose": "人工",
            "hosts": ["rack09os1"],
            "start_at": coord.iso(self.now - timedelta(minutes=5)),
            "until": coord.iso(self.now + timedelta(hours=2)),
        }
        decision = self.decide(task, [task], reservations=[hold])
        self.assertEqual(decision["action"], "grant")
        self.assertEqual(decision["hosts"][0]["id"], "rack09os5")

    def test_future_reservation_lets_a_short_task_through(self):
        hold = {
            "id": "hold-1",
            "state": "active",
            "owner": "admin",
            "purpose": "今晚",
            "hosts": [host["id"] for host in self.hosts],
            "start_at": coord.iso(self.now + timedelta(hours=2)),
            "until": coord.iso(self.now + timedelta(hours=4)),
        }
        short = _task("short", "b", "b1", 1, 1, self.now, 10)
        long = _task("long", "b", "b1", 1, 6, self.now, 10)
        self.assertEqual(self.decide(short, [short], reservations=[hold])["action"], "grant")
        self.assertEqual(self.decide(long, [long], reservations=[hold])["reason"], "insufficient")

    def test_reservation_end_is_a_known_time(self):
        gang = _task("gang", "a", "a1", 4, 8, self.now, 60)
        long = _task("long", "b", "b1", 2, 20, self.now, 10)
        hold = {
            "id": "hold-1",
            "state": "active",
            "owner": "admin",
            "purpose": "维护",
            "hosts": ["rack09os6", "rack09os7"],
            "start_at": coord.iso(self.now - timedelta(minutes=1)),
            "until": coord.iso(self.now + timedelta(hours=10)),
        }
        decision = self.decide(long, [gang, long], reservations=[hold])
        self.assertEqual(decision["reason"], "hold_for_gang")

    def test_disabled_host_cannot_block_the_rest(self):
        hosts = [dict(host) for host in self.hosts]
        hosts[0]["enabled"] = False
        gang = _task("gang", "a", "a1", 4, 6, self.now, 60)
        one = _task("one", "b", "b1", 1, 1, self.now, 10)
        agents = [_agent("a1", "a", self.now), _agent("b1", "b", self.now)]
        decision = coord.decide(
            one,
            [gang, one],
            [],
            _obs(self.now),
            agents,
            hosts,
            {"entries": []},
            self.now,
            self.cfg,
        )
        self.assertEqual(decision["action"], "grant")
        self.assertNotEqual(decision["hosts"][0]["id"], "rack09os1")

    def test_frozen_host_is_not_granted_and_does_not_block(self):
        hosts = [dict(host) for host in self.hosts]
        for host in hosts:
            host.pop("frozen", None)
        hosts[0]["frozen"] = True
        self.assertEqual(
            [host["id"] for host in coord.enabled_hosts(hosts)],
            ["rack09os5", "rack09os6", "rack09os7"],
        )
        gang = _task("gang", "a", "a1", 4, 8, self.now, 60)
        long = _task("long", "b", "b1", 1, 6, self.now, 10)
        agents = [_agent("a1", "a", self.now), _agent("b1", "b", self.now)]
        decision = coord.decide(
            long,
            [gang, long],
            [],
            _obs(self.now),
            agents,
            hosts,
            {"entries": []},
            self.now,
            self.cfg,
        )
        self.assertEqual(decision["action"], "grant")
        self.assertEqual([host["id"] for host in decision["hosts"]], ["rack09os5"])
        self.assertFalse(decision["backfill"])
        board = coord.render_board(
            {
                "cfg": self.cfg,
                "hosts": hosts,
                "leases": [],
                "observed": _obs(self.now),
                "tasks": [],
                "agents": [],
                "ledger": {"entries": []},
                "reservations": [],
            },
            self.now,
        )
        self.assertIn("[已冻结] rack09os1", board)
        self.assertIn("已冻结\n  rack09os1  ssh=10.0.0.11  node=192.168.10.11", board)
        self.assertNotIn("管理员预留", board)

    def test_missing_frozen_means_not_frozen(self):
        bare = {"id": "rack", "ssh": "1", "node_ip": "2"}
        self.assertTrue(coord.host_allocatable(bare))
        self.assertFalse(coord.host_allocatable({**bare, "frozen": True}))
        self.assertFalse(coord.host_allocatable({**bare, "enabled": False}))
        self.assertTrue(coord.host_allocatable({**bare, "frozen": False, "enabled": True}))

    def test_beijing_clock_is_used_for_naive_times(self):
        now = coord.now_utc()
        got = coord.parse_when("2026-12-09 22:00", now)
        self.assertEqual(got, datetime(2026, 12, 9, 14, 0, tzinfo=timezone.utc))

    def test_stale_observation_is_not_free(self):
        task = _task("only", "a", "a1", 1, 1, self.now, 10)
        observed = _obs(self.now - timedelta(minutes=10))
        decision = coord.decide(
            task, [task], [], observed, [_agent("a1", "a", self.now)], self.hosts, {"entries": []}, self.now, self.cfg
        )
        self.assertEqual(decision["reason"], "insufficient")


class GroupCliTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        for group, host in zip(("beta", "alpha"), _hosts()):
            coord.atomic_write(str(self.root / f"pool_{group}.json"), {**_cfg(), "hosts": [host]})

    def cli(self, *args):
        buf = StringIO()
        with redirect_stdout(buf):
            code = coord.main(["--home", str(self.root), "--no-probe", *args])
        self.assertEqual(code, 0)
        return buf.getvalue()

    def test_groups_require_explicit_selection(self):
        self.assertEqual(self.cli("groups").splitlines(), ["alpha", "beta"])
        with self.assertRaisesRegex(SystemExit, "--group"):
            self.cli("status")
        with self.assertRaises(SystemExit):
            self.cli("--group", "../alpha", "init")

    def test_status_and_state_are_isolated(self):
        for group, included, excluded in (("alpha", 1, 0), ("beta", 0, 1)):
            board = self.cli("--group", group, "status")
            self.assertIn(_hosts()[included]["id"], board)
            self.assertNotIn(_hosts()[excluded]["id"], board)
            self.assertTrue((self.root / "groups" / group / "leases").is_dir())

    def test_legacy_leases_stay_with_designated_group(self):
        (self.root / "leases").mkdir()
        (self.root / "legacy_group").write_text("alpha", encoding="utf-8")
        for group in ("alpha", "beta"):
            self.cli("--group", group, "init")
        self.assertFalse((self.root / "groups/alpha/leases").exists())
        self.assertTrue((self.root / "groups/beta/leases").is_dir())

    def test_other_group_host_matches_id_and_addresses(self):
        for field in ("id", "ssh", "node_ip"):
            key = _hosts()[0][field]
            self.assertEqual(coord.other_group_host(str(self.root), "alpha", key), "beta")
            self.assertIsNone(coord.other_group_host(str(self.root), "beta", key))

    def test_observe_rejects_ambiguous_membership(self):
        with patch.object(coord, "match_self", return_value=_hosts()[0]):
            with self.assertRaisesRegex(SystemExit, "alpha beta"):
                self.cli("observe-self")


class LedgerCliTest(unittest.TestCase):
    def setUp(self):
        self.home = tempfile.mkdtemp(prefix="coord-test-")
        shutil.copyfile(ROOT / "pool_demo.json", Path(self.home) / "pool.json")
        with redirect_stdout(StringIO()):
            coord.main(["--home", self.home, "init"])
        pool = coord.read_json(os.path.join(self.home, "pool.json"))
        pool["hosts"] = _hosts()
        coord.atomic_write(os.path.join(self.home, "pool.json"), pool)
        self.mark()

    def tearDown(self):
        shutil.rmtree(self.home, ignore_errors=True)

    def mark(self, busy=()):
        pool = coord.read_json(os.path.join(self.home, "pool.json"))
        now = coord.iso(coord.now_utc())
        for host in pool["hosts"]:
            coord.atomic_write(
                os.path.join(self.home, "observed", host["id"] + ".json"),
                {
                    "v": 1,
                    "host_id": host["id"],
                    "ssh": host["ssh"],
                    "node_ip": host["node_ip"],
                    "probed_at": now,
                    "busy": host["id"] in busy,
                    "reason": "npu" if host["id"] in busy else "idle",
                    "idle_npus": 0 if host["id"] in busy else 8,
                    "detail": "",
                    "containers": "",
                },
            )

    def run_cmd(self, *args):
        buf = StringIO()
        with redirect_stdout(buf):
            code = coord.main(["--home", self.home, "--no-probe", *args])
        return code, buf.getvalue()

    def set_age(self, owner, seconds):
        when = coord.iso(coord.now_utc() - timedelta(seconds=seconds))
        for task in coord.list_json(os.path.join(self.home, "tasks")):
            if task.get("owner") == owner and task.get("state") == "pending":
                task["submitted_at"] = when
                coord.atomic_write(os.path.join(self.home, "tasks", task["id"] + ".json"), task)

    def test_email_only_on_new_grant_outside_lock(self):
        address = "user+test@h-partners.com"
        locks = []
        with patch.object(coord, "notify_grant", side_effect=lambda *_: locks.append(Path(self.home, "lock").exists())) as notify:
            _, output = self.run_cmd("--json", "submit", "--owner", "a", "--purpose", "test",
                                     "--hours", "1", "--email", address)
            self.assertNotIn(address, output)
            self.mark(busy=[h["id"] for h in _hosts()])
            self.assertEqual(self.run_cmd("acquire", "--owner", "a")[0], 2)
            notify.assert_not_called()
            self.mark()
            code, output = self.run_cmd("--json", "wait", "--owner", "a", "--timeout", "0")
            self.assertEqual(code, 0)
            self.assertNotIn(address, output)
            self.assertEqual(self.run_cmd("acquire", "--owner", "a")[0], 0)
            lease = coord.list_json(os.path.join(self.home, "leases"))[0]
            self.assertEqual(self.run_cmd("renew", "--owner", "a", "--lease", lease["id"])[0], 0)
            notify.assert_called_once_with(address, lease)
            self.assertEqual(locks, [False])
            self.assertNotIn("email", coord.list_json(os.path.join(self.home, "tasks"))[0])

    def test_no_email_by_default(self):
        with patch.object(coord, "notify_grant") as notify:
            self.run_cmd("submit", "--owner", "a", "--purpose", "test", "--hours", "1")
            self.assertEqual(self.run_cmd("acquire", "--owner", "a")[0], 0)
            notify.assert_not_called()

    def test_cancel_removes_email(self):
        self.run_cmd("submit", "--owner", "a", "--purpose", "test", "--hours", "1", "--email", "a@huawei.com")
        task = coord.list_json(os.path.join(self.home, "tasks"))[0]
        self.run_cmd("cancel", "--owner", "a", "--task", task["id"])
        self.assertNotIn("email", coord.list_json(os.path.join(self.home, "history", "tasks"))[0])

    def test_reject_invalid_email_before_submission(self):
        for address in ("bad", "a@huawei.com,b@huawei.com", "a@huawei.com\nBcc: b@huawei.com",
                        "a..b@huawei.com", "a@huawei.co", "a@sub.huawei.com", "a@h-partners.com.example.org"):
            with redirect_stderr(StringIO()), self.assertRaises(SystemExit):
                self.run_cmd("submit", "--owner", "a", "--purpose", "test", "--hours", "1", "--email", address)
        self.assertFalse(coord.list_json(os.path.join(self.home, "tasks")))

    def test_run_explains_allowed_domains_before_submission(self):
        errors = StringIO()
        with redirect_stderr(errors), self.assertRaises(SystemExit):
            self.run_cmd("run", "--owner", "a", "--purpose", "test", "--hours", "1",
                         "--email", "a@example.org", "--", "dummy")
        self.assertIn("@huawei.com", errors.getvalue())
        self.assertIn("@h-partners.com", errors.getvalue())
        self.assertFalse(coord.list_json(os.path.join(self.home, "tasks")))

    def test_revalidate_previously_queued_recipient(self):
        errors = StringIO()
        with patch.object(coord.http.client, "HTTPSConnection") as https, \
                patch.object(coord.atexit, "register") as register, redirect_stderr(errors):
            coord.notify_grant("private@example.org", {"id": "lease-1", "hosts": [{}]})
            register.call_args[0][0]()
        https.assert_not_called()
        self.assertIn("@huawei.com", errors.getvalue())
        self.assertNotIn("private@example.org", errors.getvalue())

    def test_run_notifies_relay(self):
        with patch.object(coord, "send_lease_email") as send, \
                patch.object(coord.atexit, "register") as register, patch.object(coord, "hold_until_done"):
            self.run_cmd("run", "--owner", "a", "--purpose", "private", "--hours", "1",
                         "--email", "a@huawei.com", "--", "dummy")
            register.call_args[0][0]()
            lease = coord.list_json(os.path.join(self.home, "leases"))[0]
            send.assert_called_once_with("a@huawei.com", lease)

    def relay_config(self):
        directory = Path(self.home, "lease-notify")
        directory.mkdir()
        path = directory / "config.json"
        token = directory / "token"
        path.write_text(json.dumps({"host": "relay.example.org", "cert_pem": "public certificate",
                                    "token_file": token.name}), encoding="utf8")
        config_patch = patch.object(coord, "NOTIFY_CONFIG", str(path))
        config_patch.start()
        self.addCleanup(config_patch.stop)
        return path, token

    def test_relay_template_matches_repository_layout(self):
        config = Path(coord.NOTIFY_CONFIG)
        self.assertEqual(config, ROOT / "lease-notify" / "config.json")
        example = json.loads(config.with_name("config.example.json").read_text(encoding="utf8"))
        self.assertEqual(set(example), {"host", "cert_pem", "token_file"})
        self.assertEqual(example["token_file"], "token")

    def test_relay_only_sends_fixed_fields(self):
        _, token_file = self.relay_config()
        token_file.write_bytes(b"a" * 64 + b"\r\n")
        lease = {"id": "lease-20261224-010203-aabbcc", "hosts": [{}, {}], "purpose": "private"}
        errors = StringIO()
        with patch.object(coord.ssl, "create_default_context") as tls, \
                patch.object(coord.http.client, "HTTPSConnection") as https, redirect_stderr(errors):
            client = https.return_value
            client.getresponse.return_value.status = 429
            coord.send_lease_email("User@HUAWEI.COM", lease)
            tls.assert_called_once_with(cadata="public certificate")
            https.assert_called_once_with("relay.example.org", port=443, timeout=5, context=tls.return_value)
            method, path, body, headers = client.request.call_args[0]
            self.assertEqual((method, path), ("POST", "/v1/lease"))
            self.assertEqual(headers["Content-Type"], "application/json")
            self.assertEqual(headers["Authorization"], "Bearer " + "a" * 64)
            self.assertNotIn("a" * 64, errors.getvalue())
            self.assertEqual(json.loads(body), {"email": "User@huawei.com", "lease_id": lease["id"], "nodes": 2})
            self.assertIn("429", errors.getvalue())
            client.close.assert_called_once()

    def test_relay_rejects_missing_or_malformed_token_before_connect(self):
        _, path = self.relay_config()
        with patch.object(coord.ssl, "create_default_context"), patch.object(coord.http.client, "HTTPSConnection") as https:
            with self.assertRaises(FileNotFoundError):
                coord.send_lease_email("test@huawei.com", {})
            for raw in (b"bad-token", b"a" * 65, b"a" * 64 + b"\n\nextra", b"a" * 64 + b"\r\nextra"):
                path.write_bytes(raw)
                with self.assertRaises(ValueError):
                    coord.send_lease_email("test@huawei.com", {})
            https.assert_not_called()

    def test_missing_or_incomplete_shared_config_skips_notification(self):
        config, _ = self.relay_config()
        config.unlink()
        with patch.object(coord.http.client, "HTTPSConnection") as https:
            for raw in (None, "bad json", "{}", '{"host": "example.org", "token_file": "/token"}'):
                if raw is not None:
                    config.write_text(raw, encoding="utf8")
                errors = StringIO()
                with redirect_stderr(errors):
                    coord.send_lease_email("user@huawei.com", {})
                self.assertIn("配置缺失或无效", errors.getvalue())
            https.assert_not_called()

    def test_invalid_certificate_does_not_connect(self):
        self.relay_config()
        with patch.object(coord.http.client, "HTTPSConnection") as https:
            with self.assertRaises(coord.ssl.SSLError):
                coord.send_lease_email("user@huawei.com", {})
            https.assert_not_called()

    def test_relay_reloads_shared_config_on_next_grant(self):
        path, token = self.relay_config()
        lease = {"id": "lease-1", "hosts": [{}]}
        with patch.object(coord.ssl, "create_default_context") as tls, patch.object(coord.http.client, "HTTPSConnection") as https:
            https.return_value.getresponse.return_value.status = 204
            for key in ("a", "b"):
                token.write_bytes((key * 64).encode("ascii") + (b"\n" if key == "a" else b""))
                path.write_text(json.dumps({"host": key + ".example.org", "cert_pem": key, "token_file": str(token)}))
                coord.send_lease_email("user@huawei.com", lease)
                tls.assert_called_with(cadata=key)
                self.assertEqual(https.call_args[0][0], key + ".example.org")
                headers = https.return_value.request.call_args[0][3]
                self.assertEqual(headers["Authorization"], "Bearer " + key * 64)

    def test_email_failure_does_not_change_grant(self):
        errors = StringIO()
        with patch.object(coord, "send_lease_email", side_effect=TimeoutError("sensitive")), \
                patch.object(coord.atexit, "register") as register, redirect_stderr(errors):
            self.run_cmd("submit", "--owner", "a", "--purpose", "test", "--hours", "1", "--email", "a@huawei.com")
            self.assertEqual(self.run_cmd("acquire", "--owner", "a")[0], 0)
            register.call_args[0][0]()
        self.assertIn("TimeoutError", errors.getvalue())
        self.assertNotIn("sensitive", errors.getvalue())

    def test_submit_records_requested_hosts(self):
        code, _ = self.run_cmd(
            "submit",
            "--owner",
            "a",
            "--agent-id",
            "a1",
            "--purpose",
            "pin",
            "--hosts",
            "192.168.10.16,10.0.0.17",
            "--hours",
            "1",
        )
        self.assertEqual(code, 0)
        task = coord.list_json(os.path.join(self.home, "tasks"))[0]
        self.assertEqual(task["host_ids"], ["rack09os6", "rack09os7"])
        self.assertEqual(task["nodes"], 2)
        with self.assertRaises(SystemExit):
            self.run_cmd("submit", "--owner", "a", "--agent-id", "a1", "--purpose", "missing", "--hosts", "10.0.0.9", "--hours", "1")

    def test_submit_candidate_hosts_with_fewer_nodes(self):
        code, text = self.run_cmd(
            "submit", "--owner", "a", "--agent-id", "a1", "--purpose", "one of two",
            "--hosts", "192.168.10.11,192.168.10.15", "--nodes", "1", "--hours", "1",
        )
        self.assertEqual(code, 0, text)
        task = coord.list_json(os.path.join(self.home, "tasks"))[0]
        self.assertEqual(task["host_ids"], ["rack09os1", "rack09os5"])
        self.assertEqual(task["nodes"], 1)
        for bad_nodes in ("0", "3"):
            with self.assertRaises(SystemExit):
                self.run_cmd(
                    "submit", "--owner", "a", "--agent-id", "a1", "--purpose", "bad",
                    "--hosts", "192.168.10.11,192.168.10.15", "--nodes", bad_nodes, "--hours", "1",
                )

    def test_queue_grant_release(self):
        self.assertEqual(self.run_cmd("submit", "--owner", "a", "--agent-id", "a1", "--purpose", "first", "--nodes", "1", "--hours", "1")[0], 0)
        self.assertEqual(self.run_cmd("submit", "--owner", "b", "--agent-id", "b1", "--purpose", "second", "--nodes", "1", "--hours", "1")[0], 0)
        self.set_age("a", 120)
        self.set_age("b", 10)
        waiting = coord.read_json(os.path.join(self.home, "agents", "a1.json"))
        waiting["status"] = "acquiring"
        waiting["last_seen"] = coord.iso(coord.now_utc())
        coord.atomic_write(os.path.join(self.home, "agents", "a1.json"), waiting)
        code, _ = self.run_cmd("acquire", "--owner", "b", "--agent-id", "b1")
        self.assertEqual(code, 2)
        code, text = self.run_cmd("acquire", "--owner", "a", "--agent-id", "a1")
        self.assertEqual(code, 0)
        self.assertIn("GRANTED", text)
        self.assertIn("192.168.10.11", text)
        leases = coord.list_json(os.path.join(self.home, "leases"))
        self.assertEqual(len(leases), 1)
        with self.assertRaises(SystemExit):
            self.run_cmd("release", "--owner", "b", "--agent-id", "b1", "--lease", leases[0]["id"])
        code, text = self.run_cmd("release", "--owner", "a", "--agent-id", "a1", "--lease", leases[0]["id"])
        self.assertEqual(code, 0)
        self.assertIn("RELEASED", text)
        self.assertEqual(coord.list_json(os.path.join(self.home, "leases")), [])
        code, _ = self.run_cmd("acquire", "--owner", "b", "--agent-id", "b1")
        self.assertEqual(code, 0)

    def test_expired_lease_returns_the_machine(self):
        now = coord.now_utc()
        lease = _lease("rack09os1", now + timedelta(hours=2), now)
        lease["expire_at"] = coord.iso(now - timedelta(minutes=2))
        lease["owner"] = "ghost"
        task = _task("task-old", "ghost", "g", 1, 2, now, 3600)
        task["state"] = "running"
        task["lease_id"] = lease["id"]
        coord.atomic_write(os.path.join(self.home, "leases", lease["id"] + ".json"), lease)
        coord.atomic_write(os.path.join(self.home, "tasks", task["id"] + ".json"), task)
        code, board = self.run_cmd("status")
        self.assertEqual(code, 0)
        self.assertEqual(coord.list_json(os.path.join(self.home, "leases")), [])
        self.assertTrue(os.path.exists(os.path.join(self.home, "history", "leases", lease["id"] + ".json")))
        self.assertEqual(self.run_cmd("submit", "--owner", "b", "--agent-id", "b1", "--purpose", "after", "--nodes", "1", "--hours", "1")[0], 0)
        code, text = self.run_cmd("acquire", "--owner", "b", "--agent-id", "b1")
        self.assertEqual(code, 0, text)
        granted = coord.list_json(os.path.join(self.home, "leases"))[0]
        self.assertEqual(granted["hosts"][0]["id"], "rack09os1")

    def test_unregistered_runtime_shows_on_the_board(self):
        self.mark(busy=("rack09os7",))
        code, board = self.run_cmd("status")
        self.assertEqual(code, 0)
        self.assertIn("未登记占用", board)
        self.assertIn("rack09os7", board)
        self.assertIn("[空闲] rack09os1", board)
        pool = coord.read_json(os.path.join(self.home, "pool.json"))
        host = next(item for item in pool["hosts"] if item["id"] == "rack09os5")
        coord.atomic_write(
            os.path.join(self.home, "observed", "rack09os5.json"),
            {
                "v": 1,
                "host_id": "rack09os5",
                "ssh": host["ssh"],
                "node_ip": host["node_ip"],
                "probed_at": coord.iso(coord.now_utc()),
                "busy": False,
                "reason": "runtime",
                "detail": "Sl raylet",
                "idle_npus": 8,
                "containers": "",
            },
        )
        _, board = self.run_cmd("status")
        self.assertIn("[空闲] rack09os5", board)
        self.assertIn("仍有 Ray 进程（不算占用）", board)
        self.assertNotIn("[未登记占用] rack09os5", board)

    def test_run_releases_when_the_command_exits(self):
        code, text = self.run_cmd(
            "run",
            "--owner",
            "a",
            "--agent-id",
            "a1",
            "--purpose",
            "local command",
            "--nodes",
            "1",
            "--hours",
            "1",
            "--timeout",
            "20",
            "--poll",
            "1",
            "--",
            sys.executable,
            "-c",
            "import os,sys; open(sys.argv[1],'w',encoding='utf-8').write(os.environ['SSH_HOSTS']+'\\n'+os.environ['NODE_IPS']+'\\n'+os.environ['RAY_HEAD'])",
            os.path.join(self.home, "hosts.txt"),
        )
        self.assertEqual(code, 0, text)
        written = Path(self.home, "hosts.txt").read_text(encoding="utf-8")
        self.assertIn("10.0.0.11", written)
        self.assertIn("192.168.10.11", written)
        self.assertTrue(written.strip().endswith("192.168.10.11"))
        self.assertEqual(coord.list_json(os.path.join(self.home, "leases")), [])
        self.assertEqual(coord.list_json(os.path.join(self.home, "tasks")), [])
        archived = coord.list_json(os.path.join(self.home, "history", "tasks"))
        self.assertEqual(archived[0]["state"], "done")

    def test_wait_prints_why_it_is_waiting(self):
        self.mark(busy=("rack09os1", "rack09os5", "rack09os6", "rack09os7"))
        self.assertEqual(
            self.run_cmd("submit", "--owner", "a", "--agent-id", "a1", "--purpose", "need", "--nodes", "1", "--hours", "1")[0],
            0,
        )
        code, text = self.run_cmd("wait", "--owner", "a", "--agent-id", "a1", "--timeout", "0.4", "--poll", "0.1")
        self.assertEqual(code, 2)
        self.assertIn("WAITING", text)

    def test_does_not_probe_while_waiting_on_a_leased_machine(self):
        now = coord.now_utc()
        lease = _lease("rack09os1", now + timedelta(hours=1), now)
        coord.atomic_write(os.path.join(self.home, "leases", lease["id"] + ".json"), lease)
        pool = coord.read_json(os.path.join(self.home, "pool.json"))
        host = next(item for item in pool["hosts"] if item["id"] == "rack09os1")
        called = {"n": 0}

        def fake_observe(home, pool_arg):
            called["n"] += 1
            return {}

        with patch("coord.match_self", return_value=host), patch("coord.observe_self", side_effect=fake_observe):
            coord.refresh_if_needed(self.home, pool, False, only_if_free=True)
            self.assertEqual(called["n"], 0)
            coord.refresh_if_needed(self.home, pool, False, only_if_free=False)
            self.assertEqual(called["n"], 1)

    def test_admin_can_update_pool_and_hold_a_window(self):
        code, text = self.run_cmd("admin", "init", "--owner", "rootadmin")
        self.assertEqual(code, 0, text)
        token = next(line.split()[1] for line in text.splitlines() if line.startswith("ADMIN_TOKEN "))
        os.environ["COORD_ADMIN_TOKEN"] = token
        try:
            with self.assertRaises(SystemExit):
                self.run_cmd(
                    "admin",
                    "reserve",
                    "--owner",
                    "stranger",
                    "--hosts",
                    "rack09os1",
                    "--for",
                    "1h",
                    "--purpose",
                    "不行",
                )
            code, text = self.run_cmd(
                "admin",
                "reserve",
                "--owner",
                "rootadmin",
                "--hosts",
                "10.0.0.11",
                "--for",
                "2h",
                "--purpose",
                "我先用",
            )
            self.assertEqual(code, 0, text)
            self.assertNotIn(token, text)
            self.assertNotIn(token, Path(self.home, "events.jsonl").read_text(encoding="utf-8"))
            self.assertNotIn(token, Path(self.home, "admin.json").read_text(encoding="utf-8"))
            self.assertEqual(
                self.run_cmd("submit", "--owner", "b", "--agent-id", "b1", "--purpose", "job", "--nodes", "1", "--hours", "1")[0],
                0,
            )
            code, text = self.run_cmd("acquire", "--owner", "b", "--agent-id", "b1")
            self.assertEqual(code, 0, text)
            lease = coord.list_json(os.path.join(self.home, "leases"))[0]
            self.assertEqual(lease["hosts"][0]["id"], "rack09os5")
            _, board = self.run_cmd("status")
            self.assertIn("管理员预留", board)
            self.assertNotIn(token, board)
            os.environ["COORD_ADMIN_TOKEN"] = "not-the-token"
            with self.assertRaises(SystemExit):
                self.run_cmd("admin", "hosts", "--owner", "rootadmin")
            os.environ["COORD_ADMIN_TOKEN"] = token
            reserve_id = coord.list_json(os.path.join(self.home, "reservations"))[0]["id"]
            self.assertEqual(self.run_cmd("admin", "unreserve", "--owner", "rootadmin", "--id", reserve_id)[0], 0)
            self.assertEqual(self.run_cmd("admin", "revoke", "--owner", "rootadmin", "--lease", lease["id"])[0], 0)
            self.assertEqual(coord.list_json(os.path.join(self.home, "leases")), [])
            self.assertEqual(self.run_cmd("admin", "host-disable", "--owner", "rootadmin", "--id", "rack09os6")[0], 0)
            self.assertEqual(
                self.run_cmd(
                    "admin",
                    "host-add",
                    "--owner",
                    "rootadmin",
                    "--id",
                    "rack09os8",
                    "--ssh",
                    "10.0.0.18",
                    "--node-ip",
                    "192.168.10.18",
                )[0],
                0,
            )
            pool = coord.read_json(os.path.join(self.home, "pool.json"))
            by_id = {host["id"]: host for host in pool["hosts"]}
            self.assertFalse(by_id["rack09os6"]["enabled"])
            self.assertEqual(by_id["rack09os8"]["ssh"], "10.0.0.18")
            self.assertEqual(by_id["rack09os8"]["node_ip"], "192.168.10.18")
            self.assertFalse(by_id["rack09os8"]["frozen"])
        finally:
            os.environ.pop("COORD_ADMIN_TOKEN", None)


class OnlineAgentsTest(unittest.TestCase):
    def test_dedupes_same_owner_and_purpose(self):
        now = coord.now_utc()
        agents = [
            {
                "owner": "a",
                "agent_id": "old",
                "status": "acquiring",
                "purpose": "same job",
                "task_id": None,
                "last_seen": coord.iso(now - timedelta(minutes=2)),
            },
            {
                "owner": "a",
                "agent_id": "new",
                "status": "holding",
                "purpose": "same job",
                "task_id": "task-1",
                "last_seen": coord.iso(now - timedelta(seconds=10)),
            },
            {
                "owner": "b",
                "agent_id": "other",
                "status": "idle",
                "purpose": "else",
                "task_id": None,
                "last_seen": coord.iso(now - timedelta(seconds=5)),
            },
        ]
        rows = coord.online_agents(agents, now, 1800)
        self.assertEqual(len(rows), 2)
        by_owner = {row["owner"]: row for row in rows}
        self.assertEqual(by_owner["a"]["agent_id"], "new")
        self.assertEqual(by_owner["a"]["status"], "holding")
        self.assertEqual(by_owner["b"]["agent_id"], "other")

    def test_same_purpose_keeps_newer_acquiring(self):
        now = coord.now_utc()
        agents = [
            {
                "owner": "a",
                "agent_id": "one",
                "status": "acquiring",
                "purpose": "smoke",
                "task_id": None,
                "last_seen": coord.iso(now - timedelta(seconds=30)),
            },
            {
                "owner": "a",
                "agent_id": "two",
                "status": "acquiring",
                "purpose": "smoke",
                "task_id": None,
                "last_seen": coord.iso(now - timedelta(seconds=5)),
            },
        ]
        rows = coord.online_agents(agents, now, 1800)
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["agent_id"], "two")


class DirLockStaleTest(unittest.TestCase):
    def test_future_mtime_counts_as_stale(self):
        home = tempfile.mkdtemp(prefix="coord-lock-")
        try:
            lock = coord.DirLock(home, stale_sec=45, wait_sec=1)
            os.mkdir(lock.path)
            meta = lock.meta
            with open(meta, "w", encoding="utf-8") as handle:
                handle.write("{}\n")
            future = time.time() + 120
            os.utime(meta, (future, future))
            self.assertTrue(lock._stale())
            past = time.time() - 10
            os.utime(meta, (past, past))
            self.assertFalse(lock._stale())
            old = time.time() - 60
            os.utime(meta, (old, old))
            self.assertTrue(lock._stale())
        finally:
            shutil.rmtree(home, ignore_errors=True)


class RunLimitedTest(unittest.TestCase):
    def test_timeout_returns_without_waiting_out_the_command(self):
        started = time.time()
        with self.assertRaises(subprocess.TimeoutExpired):
            coord.run_limited([sys.executable, "-c", "import time; time.sleep(30)"], 0.3)
        self.assertLess(time.time() - started, 8)


class SharedHostTest(unittest.TestCase):
    def setUp(self):
        self.home = tempfile.mkdtemp(prefix="coord-shared-")
        os.environ.pop("COORD_GROUP", None)
        base = {
            "version": 1,
            "heartbeat_sec": 120,
            "grace_sec": 900,
            "observe_ttl_sec": 180,
            "lock_stale_sec": 45,
            "lock_wait_sec": 10,
            "agent_ttl_sec": 1800,
            "fairness_cap_sec": 21600,
            "short_backfill_hours": 2,
            "max_hours": 168,
        }
        shared_host = {
            "id": "rack12os6",
            "ssh": "10.1.1.12",
            "node_ip": "192.168.1.12",
            "user": "root",
            "npus": 8,
            "model": "Ascend950DT",
            "frozen": False,
            "shared": True,
        }
        rl1 = dict(base)
        rl1["hosts"] = [
            {
                "id": "rack01os1",
                "ssh": "10.1.0.1",
                "node_ip": "192.168.0.1",
                "user": "root",
                "npus": 8,
                "model": "Ascend950DT",
                "frozen": False,
            },
            dict(shared_host),
        ]
        rl2 = dict(base)
        rl2["hosts"] = [
            {
                "id": "rack02os1",
                "ssh": "10.2.0.1",
                "node_ip": "192.168.2.1",
                "user": "root",
                "npus": 8,
                "model": "Ascend950DT",
                "frozen": False,
            },
            dict(shared_host),
        ]
        coord.atomic_write(os.path.join(self.home, "pool_rl1.json"), rl1)
        coord.atomic_write(os.path.join(self.home, "pool_rl2.json"), rl2)
        for group in ("rl1", "rl2"):
            with redirect_stdout(StringIO()):
                coord.main(["--home", self.home, "--group", group, "init"])
        self.mark_idle()

    def tearDown(self):
        shutil.rmtree(self.home, ignore_errors=True)

    def group_home(self, group):
        return coord.group_home(self.home, group)

    def mark_idle(self, busy=False):
        now = coord.iso(coord.now_utc())
        for group in ("rl1", "rl2"):
            pool = coord.read_json(os.path.join(self.home, f"pool_{group}.json"))
            for host in pool["hosts"]:
                is_shared = host.get("shared")
                host_busy = busy if is_shared else False
                coord.atomic_write(
                    os.path.join(self.group_home(group), "observed", host["id"] + ".json"),
                    {
                        "v": 1,
                        "host_id": host["id"],
                        "ssh": host["ssh"],
                        "node_ip": host["node_ip"],
                        "probed_at": now,
                        "busy": host_busy,
                        "reason": "npu" if host_busy else "idle",
                        "idle_npus": 0 if host_busy else 8,
                    },
                )

    def run_cmd(self, group, *args):
        buf = StringIO()
        with redirect_stdout(buf):
            code = coord.main(["--home", self.home, "--group", group, "--no-probe", *args])
        return code, buf.getvalue()

    def run_plain(self, *args):
        buf = StringIO()
        with redirect_stdout(buf):
            code = coord.main(["--home", self.home, *args])
        return code, buf.getvalue()

    def test_observe_self_writes_all_shared_groups(self):
        fake_npu = "\n".join(f"No running processes found in NPU {i}" for i in range(8)) + "\n"
        target_host = {
            "id": "rack12os6",
            "ssh": "10.1.1.12",
            "node_ip": "192.168.1.12",
            "npus": 8,
            "shared": True,
        }
        with patch("coord.match_self", return_value=target_host), patch(
            "coord.collect_local_signals", return_value=(fake_npu, "", "")
        ):
            code, text = self.run_plain("observe-self")
        self.assertEqual(code, 0, text)
        for group in ("rl1", "rl2"):
            row = coord.read_json(
                os.path.join(self.group_home(group), "observed", "rack12os6.json")
            )
            self.assertFalse(row["busy"])
            age = (coord.now_utc() - coord.parse_iso(row["probed_at"])).total_seconds()
            self.assertLess(abs(age), 30)

    def test_unmarked_duplicate_pool_is_rejected(self):
        pool1 = coord.read_json(os.path.join(self.home, "pool_rl1.json"))
        pool2 = coord.read_json(os.path.join(self.home, "pool_rl2.json"))
        for pool in (pool1, pool2):
            for host in pool["hosts"]:
                if host["id"] == "rack12os6":
                    host.pop("shared", None)
        coord.atomic_write(os.path.join(self.home, "pool_rl1.json"), pool1)
        coord.atomic_write(os.path.join(self.home, "pool_rl2.json"), pool2)
        with self.assertRaises(SystemExit):
            self.run_cmd("rl1", "status")
        with self.assertRaises(SystemExit):
            self.run_cmd("rl2", "status")

    def test_cross_group_mutual_exclusion_and_release(self):
        code, text = self.run_cmd(
            "rl1", "submit", "--owner", "u1", "--agent-id", "u1a", "--purpose", "rl1 job",
            "--hosts", "rack12os6", "--hours", "1",
        )
        self.assertEqual(code, 0, text)
        code, text = self.run_cmd(
            "rl2", "submit", "--owner", "u2", "--agent-id", "u2a", "--purpose", "rl2 job",
            "--hosts", "rack12os6", "--hours", "1",
        )
        self.assertEqual(code, 0, text)

        code, text = self.run_cmd("rl1", "acquire", "--owner", "u1", "--agent-id", "u1a")
        self.assertEqual(code, 0, text)
        self.assertIn("GRANTED", text)

        code, text = self.run_cmd("rl2", "acquire", "--owner", "u2", "--agent-id", "u2a")
        self.assertEqual(code, 2, text)
        self.assertIn("WAITING", text)

        code, board = self.run_cmd("rl2", "status")
        self.assertEqual(code, 0)
        line = next(ln for ln in board.splitlines() if ln.startswith("[") and "rack12os6" in ln)
        self.assertIn("[租约中]", line)
        self.assertIn("来自 rl1", line)

        self.assertEqual(len(coord.list_json(os.path.join(self.group_home("rl1"), "leases"))), 1)
        self.assertEqual(len(coord.list_json(os.path.join(self.group_home("rl2"), "leases"))), 0)

        leases = coord.list_json(os.path.join(self.group_home("rl1"), "leases"))
        lease_id = leases[0]["id"]
        code, text = self.run_cmd("rl1", "release", "--owner", "u1", "--lease", lease_id)
        self.assertEqual(code, 0, text)
        code, text = self.run_cmd("rl2", "acquire", "--owner", "u2", "--agent-id", "u2a")
        self.assertEqual(code, 0, text)
        self.assertIn("GRANTED", text)

        code, board = self.run_cmd("rl1", "status")
        self.assertIn("来自 rl2", board)

    def test_dead_holder_lease_expires_without_other_group_archiving(self):
        code, _ = self.run_cmd(
            "rl2", "submit", "--owner", "u2", "--agent-id", "u2a", "--purpose", "rl2 job",
            "--hosts", "rack12os6", "--hours", "1",
        )
        self.assertEqual(code, 0)
        code, _ = self.run_cmd("rl2", "acquire", "--owner", "u2", "--agent-id", "u2a")
        self.assertEqual(code, 0)

        lease_file = coord.list_json(os.path.join(self.group_home("rl2"), "leases"))[0]
        lease_file["expire_at"] = coord.iso(coord.now_utc() - timedelta(seconds=10))
        lease_file["state"] = "held"
        coord.atomic_write(os.path.join(self.group_home("rl2"), "leases", lease_file["id"] + ".json"), lease_file)

        code, _ = self.run_cmd(
            "rl1", "submit", "--owner", "u1", "--agent-id", "u1a", "--purpose", "rl1 job",
            "--hosts", "rack12os6", "--hours", "1",
        )
        code, text = self.run_cmd("rl1", "acquire", "--owner", "u1", "--agent-id", "u1a")
        self.assertEqual(code, 0, text)
        rl2_lease_path = os.path.join(self.group_home("rl2"), "leases", lease_file["id"] + ".json")
        self.assertTrue(os.path.exists(rl2_lease_path), "other group must not archive or rewrite foreign leases")

    def test_admin_host_add_shared_flag_and_cross_pool_protection(self):
        pool1 = coord.read_json(os.path.join(self.home, "pool_rl1.json"))
        pool1["hosts"].append(
            {
                "id": "rack00os1", "ssh": "10.9.0.1", "node_ip": "192.168.9.1",
                "user": "root", "npus": 8, "model": "Ascend950DT", "frozen": False,
            }
        )
        coord.atomic_write(os.path.join(self.home, "pool_rl1.json"), pool1)

        _, text = self.run_cmd("rl2", "admin", "init", "--owner", "admin1")
        token = next(line.split()[1] for line in text.splitlines() if line.startswith("ADMIN_TOKEN "))
        os.environ["COORD_ADMIN_TOKEN"] = token
        try:
            with self.assertRaises(SystemExit):
                self.run_cmd(
                    "rl2", "admin", "host-add", "--owner", "admin1",
                    "--id", "rack00os1", "--ssh", "10.9.0.1", "--node-ip", "192.168.9.1",
                )
        finally:
            os.environ.pop("COORD_ADMIN_TOKEN", None)

    def test_concurrent_cross_group_acquire_grants_only_one(self):
        import threading

        results = {}
        barrier = threading.Barrier(2)

        def worker(group, owner, agent_id):
            barrier.wait(timeout=5)
            results[group] = self.run_cmd(group, "acquire", "--owner", owner, "--agent-id", agent_id)[0]

        for group, owner, agent_id in (("rl1", "u1", "u1a"), ("rl2", "u2", "u2a")):
            self.run_cmd(
                group, "submit", "--owner", owner, "--agent-id", agent_id,
                "--purpose", f"{group} job", "--hosts", "rack12os6", "--hours", "1",
            )
        t1 = threading.Thread(target=worker, args=("rl1", "u1", "u1a"))
        t2 = threading.Thread(target=worker, args=("rl2", "u2", "u2a"))
        t1.start()
        t2.start()
        t1.join(timeout=20)
        t2.join(timeout=20)
        self.assertEqual(sorted(results.values()), [0, 2], results)

    def test_legacy_bridge_group_reads_shared_leases(self):
        pool2 = coord.read_json(os.path.join(self.home, "pool_rl2.json"))
        with open(os.path.join(self.home, "legacy_group"), "w", encoding="utf-8") as fh:
            fh.write("rl2\n")
        os.makedirs(os.path.join(self.home, "leases"), exist_ok=True)
        os.rmdir(os.path.join(self.home, "groups", "rl2", "leases"))
        now = coord.iso(coord.now_utc())
        for host in pool2["hosts"]:
            coord.atomic_write(
                os.path.join(self.home, "observed", host["id"] + ".json"),
                {
                    "v": 1, "host_id": host["id"], "probed_at": now,
                    "busy": False, "reason": "idle", "idle_npus": 8,
                },
            )
        self.assertEqual(self.group_home("rl2"), self.home)

        code, _ = self.run_cmd(
            "rl2", "submit", "--owner", "u2", "--agent-id", "u2a", "--purpose", "rl2 bridged",
            "--hosts", "rack12os6", "--hours", "1",
        )
        self.assertEqual(code, 0)
        code, text = self.run_cmd("rl2", "acquire", "--owner", "u2", "--agent-id", "u2a")
        self.assertEqual(code, 0, text)

        code, board = self.run_cmd("rl1", "status")
        self.assertEqual(code, 0)
        self.assertIn("来自 rl2", board)

        code, _ = self.run_cmd(
            "rl1", "submit", "--owner", "u1", "--agent-id", "u1a", "--purpose", "rl1 job",
            "--hosts", "rack12os6", "--hours", "1",
        )
        code, text = self.run_cmd("rl1", "acquire", "--owner", "u1", "--agent-id", "u1a")
        self.assertEqual(code, 2, text)


if __name__ == "__main__":
    unittest.main(verbosity=2)
