"""事件回放评测单元测试，只用标准库 unittest。

跑法（在仓库根目录）：
    python3 -m unittest discover -s tests -v
"""

from __future__ import annotations

import sys
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT / "src"))

from event_replay import (  # noqa: E402
    compute_metrics,
    compute_truth_groups,
    generate_event_stream,
    high_priority_waits,
    run_policy_s0,
    run_policy_s1,
    run_policy_s2,
)


def _event(event_id, t_ms, source, topic, payload=None, priority_true="normal"):
    return {
        "event_id": event_id,
        "t_ms": t_ms,
        "source": source,
        "topic": topic,
        "payload": payload if payload is not None else f"{topic} payload {event_id}",
        "priority_true": priority_true,
    }


class TestGenerator(unittest.TestCase):
    def test_deterministic_same_seed(self) -> None:
        first = generate_event_stream(seed=42)
        second = generate_event_stream(seed=42)
        self.assertEqual(first["events"], second["events"])
        self.assertEqual(first["truth_groups"], second["truth_groups"])
        other = generate_event_stream(seed=43)
        self.assertNotEqual(first["events"], other["events"])

    def test_scale_fields_and_segments(self) -> None:
        stream = generate_event_stream(seed=20261216)
        events = stream["events"]
        self.assertGreaterEqual(len(events), 1000)
        ids = [e["event_id"] for e in events]
        self.assertEqual(len(ids), len(set(ids)))
        times = [e["t_ms"] for e in events]
        self.assertEqual(times, sorted(times))
        for e in events:
            self.assertEqual(
                set(e),
                {"event_id", "t_ms", "source", "topic", "payload", "priority_true"},
            )
            self.assertIn(e["priority_true"], {"high", "normal", "low"})
        for segment in ("duplicate", "corroborated", "burst", "noise", "high_singleton"):
            self.assertGreater(stream["segment_counts"].get(segment, 0), 0, segment)
        self.assertGreaterEqual(len(stream["truth_groups"]), 50)


class TestTruthRule(unittest.TestCase):
    def test_handcrafted_rule(self) -> None:
        events = [
            _event("a", 0, "mail", "T1", priority_true="high"),          # 高优先单发 → 真值
            _event("b1", 1000, "mail", "T2"),                            # 同题多源 → 真值
            _event("b2", 2000, "chat", "T2"),
            _event("b3", 3000, "iot", "T2"),
            _event("c1", 4000, "mail", "T3"),                            # 双源不足 → 非真值
            _event("c2", 5000, "chat", "T3"),
            _event("d", 6000, "news", "T4", priority_true="low"),        # 低优单发 → 非真值
            _event("e", 1000 + 31_000, "chat", "T2"),                    # 超窗新簇单发 → 非真值
        ]
        groups = compute_truth_groups(events)
        flat = [set(g["event_ids"]) for g in groups]
        self.assertIn({"a"}, flat)
        self.assertIn({"b1", "b2", "b3"}, flat)
        self.assertEqual(len(groups), 2)
        reasons = {g["event_ids"][0]: g["reason"] for g in groups}
        self.assertEqual(reasons["a"], "high_priority")
        self.assertEqual(reasons["b1"], "multi_source")

    def test_generated_truth_satisfies_rule(self) -> None:
        stream = generate_event_stream(seed=7)
        by_id = {e["event_id"]: e for e in stream["events"]}
        for g in stream["truth_groups"]:
            members = [by_id[eid] for eid in g["event_ids"]]
            has_high = any(e["priority_true"] == "high" for e in members)
            distinct = len({e["source"] for e in members})
            self.assertTrue(has_high or distinct >= 3, g)
            self.assertEqual(len({e["topic"] for e in members}), 1)


class TestPolicies(unittest.TestCase):
    def test_s0_calls_every_event(self) -> None:
        events = [_event(f"e{i}", i * 1000, "mail", f"T{i}") for i in range(5)]
        result = run_policy_s0(events)
        self.assertEqual(result["model_calls"], 5)
        self.assertEqual(len(result["groups"]), 5)

    def test_s1_dedup_duplicate_no_extra_calls(self) -> None:
        events = [
            _event(f"e{i}", i * 1000, "mail", "T", payload="same payload")
            for i in range(5)
        ]
        result = run_policy_s1(events, debounce_ms=20_000)
        self.assertEqual(result["model_calls"], 1)
        self.assertEqual(result["groups"][0]["event_ids"], ["e0"])

    def test_s2_high_priority_not_delayed(self) -> None:
        events = [
            _event("low1", 0, "news", "T"),
            _event("low2", 1000, "social", "T"),
            _event("hi", 2000, "calendar", "T"),
        ]
        s2 = run_policy_s2(events, debounce_ms=60_000)
        # 高优事件到达即发其组：emit_step == 该事件步序 2，等待步数 0
        owner = [g for g in s2["groups"] if "hi" in g["event_ids"]]
        self.assertEqual(len(owner), 1)
        self.assertEqual(owner[0]["emit_step"], 2)
        self.assertEqual(high_priority_waits(events, s2), [0])
        # 对照：S1 同流在组关闭（流终）才发，高优事件被攒批等待 ≥1 步
        s1 = run_policy_s1(events, debounce_ms=60_000)
        self.assertEqual(high_priority_waits(events, s1), [1])

    def test_s1_s2_fewer_calls_than_s0_on_generated(self) -> None:
        stream = generate_event_stream(seed=20261216)
        events = stream["events"]
        s0_calls = run_policy_s0(events)["model_calls"]
        self.assertLess(run_policy_s1(events)["model_calls"], s0_calls)
        self.assertLess(run_policy_s2(events)["model_calls"], s0_calls)


class TestMetricsHandCalc(unittest.TestCase):
    def test_small_example(self) -> None:
        events = [
            _event("a", 0, "mail", "T1"),
            _event("b", 1, "mail", "T1"),
            _event("c", 2, "mail", "T2"),
            _event("x", 3, "mail", "T3"),
            _event("y", 4, "mail", "T4"),
            _event("z", 5, "mail", "T5"),
        ]
        truth = [
            {"group_id": "t1", "topic": "T1", "reason": "high_priority",
             "event_ids": ["a", "b"]},
            {"group_id": "t2", "topic": "T2", "reason": "high_priority",
             "event_ids": ["c"]},
        ]
        # G1 提醒且含 a → TP 且检出 t1；G2 提醒但无真值 → FP；
        # G3 不提醒含 c → t2 漏检；G4 不提醒无真值 → 正确抑制。
        policy_result = {
            "policy": "S0",
            "params": {},
            "groups": [
                {"event_ids": ["a", "x"], "alert": True, "emit_step": 0, "first_step": 0},
                {"event_ids": ["z"], "alert": True, "emit_step": 5, "first_step": 5},
                {"event_ids": ["c"], "alert": False, "emit_step": 2, "first_step": 2},
                {"event_ids": ["y"], "alert": False, "emit_step": 4, "first_step": 4},
            ],
            "model_calls": 4,
        }
        m = compute_metrics(policy_result, truth, events, elapsed_s=0.01)
        self.assertAlmostEqual(m["precision"], 0.5)
        self.assertAlmostEqual(m["recall"], 0.5)
        self.assertAlmostEqual(m["f1"], 0.5)
        self.assertAlmostEqual(m["miss_rate"], 0.5)
        # 与真值零相交的组 = {z 组, y 组} 共 2，FP=1 → 误报率 1/2
        self.assertAlmostEqual(m["false_alarm_rate"], 0.5)
        self.assertEqual(m["tp_pred_groups"], 1)
        self.assertEqual(m["fp_groups"], 1)
        self.assertEqual(m["detected_truth_groups"], 1)
        self.assertEqual(m["model_calls"], 4)
        self.assertAlmostEqual(m["per_event_ms"], 10.0 / 6)


if __name__ == "__main__":
    unittest.main()
