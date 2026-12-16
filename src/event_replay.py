"""课题 5.1 事件驱动 Personal Agent 回放评测（纯标准库，合成流）。

本模块只做规则回放仿真，不调用任何真实模型 API：
- 「调用模型」= 计数 +1，并用一条显式规则仿真模型判定（见 ``simulate_decision``）；
- 每事件处理耗时为进程内规则处理的墙钟，不是推理延迟（见 demo 输出说明）。

真值规则（生成器同期产出，不由被测策略产生）
------------------------------------------------
``compute_truth_groups`` 按 topic 分簇（簇窗 = 自簇首事件起 ``TRUTH_WINDOW_MS``），
簇满足任一条件即为一个应提醒真值组：
  (a) 簇内任一事件 ``priority_true == "high"``；或
  (b) 簇内不同 ``source`` 数 >= ``TRUTH_K``（同题多源佐证）。
生成器按该规则的要素植入事件段（高优先单发、同题多源、双源不足、重复、洪峰、噪声），
背景/噪声正常事件按构造不满足 (a)(b)（``priority_true`` 非 high 且同题源数不足）。

可观测边界（防泄漏）
--------------------
策略与仿真判定只能用 ``source/topic/payload/t_ms``；``priority_true`` 是生成器的
潜在真值优先级，策略代码不读取它。策略侧的可观测优先级由来源先验给出
（``HIGH_SOURCES`` 等），与 ``priority_true`` 不完全一致——这种不一致正是
提醒漏报/误报的来源之一，属仿真假设，见 RESEARCH.md 限制节。
"""

from __future__ import annotations

import random
from collections import Counter

HIGH_SOURCES = {"calendar", "sensor"}
NORMAL_SOURCES = {"mail", "chat", "iot"}
LOW_SOURCES = {"news", "social"}
ALL_SOURCES = ["calendar", "sensor", "mail", "chat", "iot", "news", "social"]
_SOURCE_WEIGHTS = [1, 1, 3, 3, 2, 2, 2]

TRUTH_K = 3
TRUTH_WINDOW_MS = 30_000
ALERT_DISTINCT_K = 3
DEFAULT_DEDUP_WINDOW_MS = 120_000
DEFAULT_DEBOUNCE_MS = 20_000
DEFAULT_BATCH_SIZE = 8
DEFAULT_SEED = 20261216

_BG_TOPICS = [f"topic-{i:02d}" for i in range(60)]
_BURST_TOPICS = [f"burst-{i}" for i in range(6)]
_NOISE_TOPICS = [f"noise-{i}" for i in range(8)]


def observable_priority(source: str) -> str:
    """来源先验给出的可观测优先级（策略唯一可用的优先级信号）。"""
    if source in HIGH_SOURCES:
        return "high"
    if source in NORMAL_SOURCES:
        return "normal"
    return "low"


def simulate_decision(group_events: list[dict]) -> bool:
    """仿真模型判定（规则模拟，非真实推理）：高优先源出现或同题 ≥3 源佐证则提醒。"""
    if any(e["source"] in HIGH_SOURCES for e in group_events):
        return True
    distinct = {e["source"] for e in group_events}
    return len(distinct) >= ALERT_DISTINCT_K


def compute_truth_groups(
    events: list[dict], k: int = TRUTH_K, window_ms: int = TRUTH_WINDOW_MS
) -> list[dict]:
    """按真值规则从事件流本身算出应提醒组（生成器同期调用，策略不参与）。"""
    by_topic: dict[str, list[dict]] = {}
    for e in events:
        by_topic.setdefault(e["topic"], []).append(e)
    groups: list[dict] = []
    for topic in sorted(by_topic):
        topic_events = sorted(by_topic[topic], key=lambda x: x["t_ms"])
        cluster: list[dict] = []
        clusters: list[list[dict]] = []
        for e in topic_events:
            if cluster and e["t_ms"] - cluster[0]["t_ms"] > window_ms:
                clusters.append(cluster)
                cluster = []
            cluster.append(e)
        if cluster:
            clusters.append(cluster)
        for cl in clusters:
            has_high = any(e["priority_true"] == "high" for e in cl)
            distinct = len({e["source"] for e in cl})
            if has_high or distinct >= k:
                if has_high and distinct >= k:
                    reason = "high_priority+multi_source"
                elif has_high:
                    reason = "high_priority"
                else:
                    reason = "multi_source"
                groups.append(
                    {
                        "group_id": f"truth-{len(groups):04d}",
                        "topic": topic,
                        "reason": reason,
                        "event_ids": [e["event_id"] for e in cl],
                    }
                )
    return groups


def generate_event_stream(seed: int = DEFAULT_SEED) -> dict:
    """确定性合成事件流：≥1000 条，含重复/同题多源/洪峰/低价值噪声段。

    返回 {events, truth_groups, truth_event_ids, segment_counts, params}，
    events 每条仅含 event_id/t_ms/source/topic/payload/priority_true。
    """
    rng = random.Random(seed)
    raw: list[dict] = []
    stats_counter = [0]
    cursor = [0]

    def add(source: str, topic: str, payload: str, priority_true: str, segment: str) -> None:
        stats_counter[0] += 1
        raw.append(
            {
                "event_id": f"tmp-{stats_counter[0]:05d}",
                "t_ms": cursor[0],
                "source": source,
                "topic": topic,
                "payload": payload,
                "priority_true": priority_true,
                "_segment": segment,
            }
        )

    def tick(lo: int, hi: int) -> None:
        cursor[0] += rng.randint(lo, hi)

    def unique_payload(topic: str) -> str:
        stats_counter[0] += 1
        return f"{topic} update {stats_counter[0]}"

    def background_event() -> None:
        tick(2000, 9000)
        source = rng.choices(ALL_SOURCES, weights=_SOURCE_WEIGHTS)[0]
        # 背景事件按构造非应提醒: priority_true 非 high（高优源的日常事件记为 normal）
        priority_true = "low" if source in LOW_SOURCES else "normal"
        topic = rng.choice(_BG_TOPICS)
        add(source, topic, unique_payload(topic), priority_true, "background")

    def corroborated_episode(segment: str = "corroborated") -> None:
        topic = rng.choice(_BG_TOPICS)
        k = rng.choice([3, 3, 4])
        sources = rng.sample(sorted(NORMAL_SOURCES | LOW_SOURCES), k=k)
        for source in sources:
            tick(1200, 2500)
            priority_true = "low" if source in LOW_SOURCES else "normal"
            add(source, topic, unique_payload(topic), priority_true, segment)

    # 1) 背景单发流
    for _ in range(180):
        background_event()

    # 2) 同题多源应提醒段
    for _ in range(45):
        corroborated_episode()
        for _ in range(rng.randint(1, 2)):
            background_event()

    # 3) 高优先单发段（约半数为普通来源，制造可观测优先级误差）
    for _ in range(45):
        tick(4000, 15000)
        if rng.random() < 0.5:
            source = rng.choice(sorted(HIGH_SOURCES))
        else:
            source = rng.choice(sorted(NORMAL_SOURCES | LOW_SOURCES))
        topic = rng.choice(_BG_TOPICS)
        add(source, topic, unique_payload(topic), "high", "high_singleton")
        if rng.random() < 0.4:
            background_event()

    # 4) 双源不足段（不应提醒：同题仅 2 源）
    for _ in range(35):
        topic = rng.choice(_BG_TOPICS)
        for source in rng.sample(sorted(NORMAL_SOURCES | LOW_SOURCES), k=2):
            tick(1000, 2000)
            priority_true = "low" if source in LOW_SOURCES else "normal"
            add(source, topic, unique_payload(topic), priority_true, "insufficient")

    # 5) 同源重复段（幂等键 source+topic+payload 完全相同，非应提醒）
    for _ in range(70):
        topic = rng.choice(_BG_TOPICS)
        source = rng.choices(ALL_SOURCES, weights=_SOURCE_WEIGHTS)[0]
        priority_true = "low" if source in LOW_SOURCES else "normal"
        payload = f"{topic} repeated notice"
        for _ in range(rng.randint(3, 5)):
            tick(800, 3000)
            add(source, topic, payload, priority_true, "duplicate")

    # 6) 突发洪峰段：300 条挤在数秒内、少量 topic 与 payload 变体（大量重复键）
    tick(5000, 10000)
    for topic in _BURST_TOPICS[:2]:
        for source in rng.sample(sorted(NORMAL_SOURCES | LOW_SOURCES), k=3):
            tick(10, 25)
            priority_true = "low" if source in LOW_SOURCES else "normal"
            add(source, topic, unique_payload(topic), priority_true, "burst")
    planted_high_at = {40, 90, 150, 210, 260}
    for i in range(300):
        tick(5, 25)
        topic = rng.choice(_BURST_TOPICS)
        if i in planted_high_at:
            source = rng.choice(sorted(HIGH_SOURCES)) if i % 2 == 0 else rng.choice(
                sorted(NORMAL_SOURCES)
            )
            add(source, topic, unique_payload(topic), "high", "burst")
            continue
        source = rng.choices(ALL_SOURCES, weights=_SOURCE_WEIGHTS)[0]
        priority_true = "low" if source in LOW_SOURCES else "normal"
        payload = f"{topic} burst note {rng.randrange(6)}"
        add(source, topic, payload, priority_true, "burst")
    tick(15000, 25000)

    # 7) 低价值噪声段：仅 news/social 两源、同题源数恒 <3、priority_true=low
    for _ in range(160):
        tick(200, 700)
        source = rng.choice(sorted(LOW_SOURCES))
        topic = rng.choice(_NOISE_TOPICS)
        add(source, topic, unique_payload(topic), "low", "noise")

    # 8) 背景流收尾
    for _ in range(170):
        background_event()

    raw_sorted = sorted(raw, key=lambda e: e["t_ms"])
    events: list[dict] = []
    segment_counts: Counter = Counter()
    for idx, e in enumerate(raw_sorted, start=1):
        segment_counts[e["_segment"]] += 1
        events.append(
            {
                "event_id": f"e{idx:05d}",
                "t_ms": e["t_ms"],
                "source": e["source"],
                "topic": e["topic"],
                "payload": e["payload"],
                "priority_true": e["priority_true"],
            }
        )
    truth_groups = compute_truth_groups(events)
    return {
        "events": events,
        "truth_groups": truth_groups,
        "truth_event_ids": sorted({eid for g in truth_groups for eid in g["event_ids"]}),
        "segment_counts": dict(segment_counts),
        "params": {
            "seed": seed,
            "truth_k": TRUTH_K,
            "truth_window_ms": TRUTH_WINDOW_MS,
        },
    }


# ---------------------------------------------------------------------------
# 三档策略。组以（组内任一成员命中真值组）口径评测；模型调用按组计。
# ---------------------------------------------------------------------------


def _make_dedupper(window_ms: int):
    last_kept_t: dict[tuple[str, str, str], int] = {}

    def keep(event: dict) -> bool:
        key = (event["source"], event["topic"], event["payload"])
        prev = last_kept_t.get(key)
        if prev is not None and event["t_ms"] - prev <= window_ms:
            return False
        last_kept_t[key] = event["t_ms"]
        return True

    return keep


def _finalize(pairs: list[tuple[int, dict]], emit_step: int) -> dict:
    group_events = [e for _, e in pairs]
    return {
        "event_ids": [e["event_id"] for e in group_events],
        "alert": simulate_decision(group_events),
        "emit_step": emit_step,
        "first_step": pairs[0][0],
    }


def _result(policy: str, params: dict, groups: list[dict]) -> dict:
    return {
        "policy": policy,
        "params": params,
        "groups": groups,
        "model_calls": len(groups),
        "alert_group_event_ids": [g["event_ids"] for g in groups if g["alert"]],
    }


def run_policy_s0(events: list[dict]) -> dict:
    """S0 全量直调：每事件调一次模型（计数），单事件仿真判定。"""
    groups = [_finalize([(idx, e)], emit_step=idx) for idx, e in enumerate(events)]
    return _result("S0", {"debounce_ms": 0, "dedup_window_ms": 0}, groups)


def run_policy_s1(
    events: list[dict],
    debounce_ms: int = DEFAULT_DEBOUNCE_MS,
    dedup_window_ms: int = DEFAULT_DEDUP_WINDOW_MS,
) -> dict:
    """S1 幂等键去重 + 防抖合并：同 topic 且与组内末事件间隔 ≤ 窗口则并组，组关闭时调用一次。"""
    keep = _make_dedupper(dedup_window_ms)
    open_groups: dict[str, dict] = {}
    groups: list[dict] = []
    for idx, e in enumerate(events):
        if not keep(e):
            continue
        topic = e["topic"]
        current = open_groups.get(topic)
        if current is not None and e["t_ms"] - current["last_t"] <= debounce_ms:
            current["pairs"].append((idx, e))
            current["last_t"] = e["t_ms"]
        else:
            if current is not None:
                groups.append(_finalize(current["pairs"], emit_step=idx))
            open_groups[topic] = {"pairs": [(idx, e)], "last_t": e["t_ms"]}
    for current in open_groups.values():
        groups.append(_finalize(current["pairs"], emit_step=len(events)))
    groups.sort(key=lambda g: g["emit_step"])
    return _result(
        "S1",
        {"debounce_ms": debounce_ms, "dedup_window_ms": dedup_window_ms},
        groups,
    )


def run_policy_s2(
    events: list[dict],
    debounce_ms: int = DEFAULT_DEBOUNCE_MS,
    dedup_window_ms: int = DEFAULT_DEDUP_WINDOW_MS,
    batch_size: int = DEFAULT_BATCH_SIZE,
) -> dict:
    """S2 = S1 + 优先级队列：可观测高优事件到达即发其组（等待步数 0），
    低/普通组攒到防抖关闭或组内事件数达 batch_size 才发，流终强制 flush。"""
    keep = _make_dedupper(dedup_window_ms)
    open_groups: dict[str, dict] = {}
    groups: list[dict] = []

    def emit(topic: str, emit_step: int) -> None:
        current = open_groups.pop(topic)
        groups.append(_finalize(current["pairs"], emit_step=emit_step))

    for idx, e in enumerate(events):
        if not keep(e):
            continue
        topic = e["topic"]
        current = open_groups.get(topic)
        if current is not None and e["t_ms"] - current["last_t"] > debounce_ms:
            emit(topic, emit_step=idx)
            current = None
        if current is None:
            current = {"pairs": [], "last_t": e["t_ms"]}
            open_groups[topic] = current
        current["pairs"].append((idx, e))
        current["last_t"] = e["t_ms"]
        if observable_priority(e["source"]) == "high":
            emit(topic, emit_step=idx)
        elif len(current["pairs"]) >= batch_size:
            emit(topic, emit_step=idx)
    for topic in list(open_groups):
        emit(topic, emit_step=len(events))
    groups.sort(key=lambda g: g["emit_step"])
    return _result(
        "S2",
        {
            "debounce_ms": debounce_ms,
            "dedup_window_ms": dedup_window_ms,
            "batch_size": batch_size,
        },
        groups,
    )


def high_priority_waits(events: list[dict], policy_result: dict) -> list[int]:
    """可观测高优先事件的等待步数 = 其组 emit_step − 事件到达步序（idx）。"""
    emit_by_id: dict[str, int] = {}
    for g in policy_result["groups"]:
        for eid in g["event_ids"]:
            emit_by_id[eid] = g["emit_step"]
    waits: list[int] = []
    for idx, e in enumerate(events):
        if observable_priority(e["source"]) != "high":
            continue
        if e["event_id"] in emit_by_id:
            waits.append(emit_by_id[e["event_id"]] - idx)
    return waits


def compute_metrics(
    policy_result: dict,
    truth_groups: list[dict],
    events: list[dict],
    elapsed_s: float,
) -> dict:
    """组口径指标：预测组与任一真值组相交即 TP（预测侧）；真值组被任一预测组
    相交即检出（召回侧）。误报率 = FP预测组 / 与真值零相交的预测组总数。"""
    truth_sets = [set(g["event_ids"]) for g in truth_groups]
    groups = policy_result["groups"]
    alert_groups = [g for g in groups if g["alert"]]

    def overlaps_truth(event_ids: list[str]) -> bool:
        ids = set(event_ids)
        return any(ids & ts for ts in truth_sets)

    tp_pred = sum(1 for g in alert_groups if overlaps_truth(g["event_ids"]))
    fp = len(alert_groups) - tp_pred
    detected = sum(
        1 for ts in truth_sets if any(set(g["event_ids"]) & ts for g in alert_groups)
    )
    precision = tp_pred / len(alert_groups) if alert_groups else 0.0
    recall = detected / len(truth_sets) if truth_sets else 0.0
    f1 = 2 * precision * recall / (precision + recall) if (precision + recall) > 0 else 0.0
    no_overlap_groups = sum(1 for g in groups if not overlaps_truth(g["event_ids"]))
    false_alarm_rate = fp / no_overlap_groups if no_overlap_groups else 0.0
    waits = high_priority_waits(events, policy_result)
    return {
        "policy": policy_result["policy"],
        "params": policy_result["params"],
        "precision": precision,
        "recall": recall,
        "f1": f1,
        "miss_rate": 1.0 - recall,
        "false_alarm_rate": false_alarm_rate,
        "tp_pred_groups": tp_pred,
        "fp_groups": fp,
        "detected_truth_groups": detected,
        "truth_groups": len(truth_sets),
        "pred_alert_groups": len(alert_groups),
        "total_groups": len(groups),
        "model_calls": policy_result["model_calls"],
        "processing_total_s": elapsed_s,
        "per_event_ms": (elapsed_s * 1000.0 / len(events)) if events else 0.0,
        "high_wait_steps": {
            "count": len(waits),
            "mean": (sum(waits) / len(waits)) if waits else 0.0,
            "max": max(waits) if waits else 0,
            "min": min(waits) if waits else 0,
        },
    }
