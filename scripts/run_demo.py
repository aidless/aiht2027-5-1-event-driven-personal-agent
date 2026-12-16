"""课题 5.1 回放评测 demo：固定种子跑 S0/S1/S2 + 防抖窗口小扫。

用法（仓库根目录）：
    python3 scripts/run_demo.py

结果写 results/demo.json。判据在跑数前按 dossier §2.4 预先写死：
S1/S2 相对 S0 须同时满足 recall 降幅 ≤5 个百分点 且 调用次数降幅 ≥50%。

明示：「调用模型」为计数 + 规则判定仿真，没有调用任何真实模型 API；
每事件耗时为进程内规则处理墙钟，不是推理延迟（真实延迟/Token 未测）。
"""

from __future__ import annotations

import json
import sys
import time
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT / "src"))

from event_replay import (  # noqa: E402
    DEFAULT_BATCH_SIZE,
    DEFAULT_DEDUP_WINDOW_MS,
    DEFAULT_SEED,
    TRUTH_K,
    TRUTH_WINDOW_MS,
    compute_metrics,
    generate_event_stream,
    run_policy_s0,
    run_policy_s1,
    run_policy_s2,
)

DEBOUNCE_SWEEP_MS = [5_000, 20_000, 60_000]
RECALL_DROP_LIMIT_PP = 5.0
CALL_REDUCTION_LIMIT = 0.50

CRITERIA_TEXT = (
    "预先写死判据（dossier §2.4）：S1/S2 相对 S0 须同时满足 "
    "「recall 降幅 ≤5 个百分点」且「调用次数降幅 ≥50%」才算合并策略成立；"
    "不成立如实报，不换口径。"
)


def _timed(fn, events, **kwargs):
    start = time.perf_counter()
    result = fn(events, **kwargs)
    return result, time.perf_counter() - start


def main() -> None:
    stream = generate_event_stream(seed=DEFAULT_SEED)
    events = stream["events"]
    truth_groups = stream["truth_groups"]

    configs = []
    s0_result, s0_elapsed = _timed(run_policy_s0, events)
    s0_metrics = compute_metrics(s0_result, truth_groups, events, s0_elapsed)
    s0_metrics["call_reduction_vs_s0"] = 0.0
    s0_metrics["recall_drop_pp_vs_s0"] = 0.0
    s0_metrics["criteria_pass_vs_s0"] = None
    configs.append(s0_metrics)

    for window_ms in DEBOUNCE_SWEEP_MS:
        for fn in (run_policy_s1, run_policy_s2):
            result, elapsed = _timed(fn, events, debounce_ms=window_ms)
            metrics = compute_metrics(result, truth_groups, events, elapsed)
            reduction = 1.0 - metrics["model_calls"] / s0_metrics["model_calls"]
            recall_drop_pp = (s0_metrics["recall"] - metrics["recall"]) * 100.0
            metrics["call_reduction_vs_s0"] = reduction
            metrics["recall_drop_pp_vs_s0"] = recall_drop_pp
            metrics["criteria_pass_vs_s0"] = bool(
                recall_drop_pp <= RECALL_DROP_LIMIT_PP and reduction >= CALL_REDUCTION_LIMIT
            )
            configs.append(metrics)

    report = {
        "seed": DEFAULT_SEED,
        "truth_rule": {
            "description": (
                "按 topic、簇窗自簇首起 TRUTH_WINDOW_MS 分簇；簇内任一 "
                "priority_true=high 或不同 source 数≥TRUTH_K 即为应提醒真值组；"
                "真值由生成器同期算出，策略不参与。"
            ),
            "k_distinct_sources": TRUTH_K,
            "window_ms": TRUTH_WINDOW_MS,
        },
        "truth_scale": {
            "events": len(events),
            "truth_groups": len(truth_groups),
            "truth_events": len(stream["truth_event_ids"]),
            "segment_counts": stream["segment_counts"],
        },
        "criteria_predeclared": CRITERIA_TEXT,
        "simulated_model_note": (
            "未调用任何真实模型 API：「模型调用」仅计数，提醒与否由规则仿真判定"
            "（组内出现高优先源 calendar/sensor 或不同源≥3 则提醒）；"
            "策略只读 source/topic/payload/t_ms，不读 priority_true。"
        ),
        "timing_note": (
            "per_event_ms / processing_total_s 为进程内规则处理墙钟实测，"
            "非模型推理延迟；真实推理延迟与 Token 开销未测。"
        ),
        "dedup_window_ms": DEFAULT_DEDUP_WINDOW_MS,
        "batch_size_s2": DEFAULT_BATCH_SIZE,
        "configs": configs,
    }

    out_path = REPO_ROOT / "results" / "demo.json"
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(
        json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8"
    )

    print(f"events={len(events)} truth_groups={len(truth_groups)} "
          f"truth_events={len(stream['truth_event_ids'])}")
    print(f"{'policy':<22}{'P':>7}{'R':>7}{'F1':>7}{'calls':>8}"
          f"{'call降幅':>9}{'R降幅pp':>10}{'判据':>7}{'ms/evt':>9}{'高优等待max':>12}")
    for m in configs:
        label = m["policy"]
        if m["params"].get("debounce_ms"):
            label += f" w={m['params']['debounce_ms']}"
        verdict = (
            "-"
            if m["criteria_pass_vs_s0"] is None
            else ("成立" if m["criteria_pass_vs_s0"] else "不成立")
        )
        print(
            f"{label:<22}{m['precision']:>7.3f}{m['recall']:>7.3f}{m['f1']:>7.3f}"
            f"{m['model_calls']:>8}{m['call_reduction_vs_s0']:>9.1%}"
            f"{m['recall_drop_pp_vs_s0']:>10.2f}{verdict:>7}"
            f"{m['per_event_ms']:>9.4f}{m['high_wait_steps']['max']:>12}"
        )
    print(f"wrote {out_path}")


if __name__ == "__main__":
    main()
