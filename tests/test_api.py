"""端到端自测：API 层 + 推演引擎语义不变量。"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from fastapi.testclient import TestClient  # noqa: E402

from app.main import SAMPLE_SCENARIOS, app  # noqa: E402
from app.models import ScenarioInput  # noqa: E402
from app.simulator import (  # noqa: E402
    EV_CREATE,
    EV_PUBLISH,
    EV_READY,
    PENDING,
    simulate,
)
from app.solver import _pod_components, solve  # noqa: E402

client = TestClient(app)
FAILS: list[str] = []


def check(cond: bool, msg: str) -> None:
    if cond:
        print(f"  PASS  {msg}")
    else:
        FAILS.append(msg)
        print(f"  FAIL  {msg}")


def check_invariants(events: list[dict], total: int, expected_created: int | None = None) -> None:
    """所有推演都必须满足的顺序不变量。

    total: 场景 Pod 总数；expected_created: 实际应被创建的 Pod 数
    （无解时 OrderedReady 可能只创建部分 Pod）。
    """
    created: set[str] = set()
    published: set[tuple[str, str]] = set()
    ready: set[str] = set()
    last_seq = 0

    for ev in events:
        check(ev["seq"] == last_seq + 1, f"事件 seq 连续（{ev['seq']}）")
        last_seq = ev["seq"]

        if ev["type"] == EV_CREATE:
            check(ev["pod"] not in created, f"{ev['pod']} 只创建一次")
            created.add(ev["pod"])
        elif ev["type"] == EV_PUBLISH:
            check(ev["pod"] in created, f"发布前 {ev['pod']} 必须已创建")
            key = (ev["service"], ev["pod"])
            check(key not in published, f"记录 {key} 只发布一次")
            published.add(key)
        elif ev["type"] == EV_READY:
            check(ev["pod"] in created, f"就绪前 {ev['pod']} 必须已创建")
            check(ev["pod"] not in ready, f"{ev['pod']} 只就绪一次")
            ready.add(ev["pod"])

    check(len(created) == (total if expected_created is None else expected_created),
          f"应创建 {total if expected_created is None else expected_created} 个 Pod"
          f"（实际 {len(created)}）")


def test_health_and_docs():
    print("\n[基础] health / docs / 场景列表")
    r = client.get("/health")
    check(r.status_code == 200 and r.json()["status"] == "ok", "GET /health")
    r = client.get("/docs")
    check(r.status_code == 200, "Swagger 文档可打开")
    r = client.get("/api/scenarios")
    check(r.status_code == 200 and len(r.json()["scenarios"]) == 5, "列出 5 个示例")


def test_ordered_mutual():
    print("\n[场景1] OrderedReady 互等，最小解 = Parallel + PNRA（2 项）")
    payload = SAMPLE_SCENARIOS["ordered-mutual"]["scenario"]
    scenario = ScenarioInput.model_validate(payload)

    baseline = simulate(scenario)
    check(not baseline["solvable"], "零改动卡死")
    check(
        {s["pod"] for s in baseline["stuck"]} == {"web-0", "web-1"},
        "web-0/web-1 均报告卡住",
    )
    web0 = next(s for s in baseline["stuck"] if s["pod"] == "web-0")
    check(web0["reason"] == "waiting_dns", "web-0 卡在等待 DNS")
    check(web0["waiting_for"] == ["web-hs/web-1"], "web-0 等 web-hs/web-1")
    # web-1 从未创建，原因应指向同伴尚未创建而非 PNRA
    check("尚未创建" in web0["detail"][0]["why"], "原因说明指出同伴尚未创建")
    check_invariants(baseline["events"], 2, expected_created=1)

    r = client.post("/api/solve", json=payload)
    check(r.status_code == 200, "POST /api/solve 200")
    data = r.json()
    check(data["solvable"] and data["minimum_changes"] == 2, "最小改动为 2")
    kinds = {(c["kind"], c["target"]) for c in data["changes"]}
    check(
        kinds == {("parallel", "web"), ("pnra", "web-hs")},
        "改动 = web→Parallel 且 web-hs 开 PNRA",
    )
    check(data["ready_order"] == ["web-0", "web-1"], "就绪顺序 web-0 → web-1")
    check_invariants(data["events"], 2)
    creates = [e["pod"] for e in data["events"] if e["type"] == EV_CREATE]
    check(creates == ["web-0", "web-1"], "Parallel 下两个 Pod 同一轮创建")


def test_acyclic_zero_change():
    print("\n[场景2] 无环依赖，零改动通过")
    payload = SAMPLE_SCENARIOS["acyclic-zero-change"]["scenario"]
    r = client.post("/api/solve", json=payload)
    data = r.json()
    check(r.status_code == 200, "求解 200")
    check(
        data["solvable"] and data["minimum_changes"] == 0 and data["changes"] == [],
        "零改动可行",
    )
    check(data["ready_order"] == ["db-0", "db-1", "db-2"], "按序号顺序就绪")
    check_invariants(data["events"], 3)


def test_unsolvable():
    print("\n[场景3] 允许项全改仍无解，输出卡住详情")
    payload = SAMPLE_SCENARIOS["unsolvable-self-lock"]["scenario"]
    r = client.post("/api/solve", json=payload)
    data = r.json()
    check(r.status_code == 200, "无解场景仍返回 200（业务结果而非 5xx）")
    check(not data["solvable"], "判定无解")
    check(data["minimum_changes"] is None, "minimum_changes 为 null")
    stuck = {s["pod"]: s for s in data["stuck"]}
    check(set(stuck) == {"web-0", "web-1"}, "web-0/web-1 卡住")
    check(
        stuck["web-0"]["waiting_for"] == ["web-hs/web-0"],
        "web-0 在等自身记录 web-hs/web-0",
    )
    check(stuck["web-1"]["state"] == "Pending", "web-1 未创建（OrderedReady 阻塞）")
    check(
        stuck["web-1"]["reason"] == "waiting_predecessor",
        "web-1 卡在等待前序 Pod web-0",
    )
    check_invariants(data["events"], 2, expected_created=1)  # 只有 web-0 被创建


def test_lexicographic_tie():
    print("\n[场景4] 并列最小解取字典序最小（pnra/a-hs）")
    payload = SAMPLE_SCENARIOS["lexicographic-tie"]["scenario"]
    scenario = ScenarioInput.model_validate(payload)

    # 零改动基线：两个 Pod 都已创建但互相等记录，原因须指向未开 PNRA
    baseline = simulate(scenario)
    check(not baseline["solvable"], "零改动基线卡死")
    a0 = next(s for s in baseline["stuck"] if s["pod"] == "a-0")
    check("未开启 PNRA" in a0["detail"][0]["why"], "已创建未就绪 → 原因指出未开 PNRA")

    r = client.post("/api/solve", json=payload)
    data = r.json()
    check(data["solvable"] and data["minimum_changes"] == 1, "最小改动为 1")
    check(
        [(c["kind"], c["target"]) for c in data["changes"]] == [("pnra", "a-hs")],
        "并列时选字典序最小的 a-hs",
    )
    check(data["ready_order"] == ["a-0", "b-0", "b-1"], "就绪顺序 a-0 → b-0 → b-1")
    check_invariants(data["events"], 3)

    # 另一个并列解同样可行（通过 /api/simulate 手工验证）
    r2 = client.post(
        "/api/simulate",
        json={"scenario": payload, "applyParallel": [], "applyPnra": ["b-hs"]},
    )
    d2 = r2.json()
    check(r2.status_code == 200 and d2["solvable"], "改 b-hs 同样可解")
    check(
        d2["effective_policy"]["services"] == {"a-hs": False, "b-hs": True},
        "生效配置回显正确",
    )

    # 不在允许名单里的改动必须被拒
    r3 = client.post(
        "/api/simulate",
        json={"scenario": payload, "applyParallel": ["ghost"], "applyPnra": []},
    )
    check(r3.status_code == 422, "非法改动目标返回 422")


def test_validation_limits():
    print("\n[校验] 24 Pod / 12 可改对象上限与引用完整性")
    base = SAMPLE_SCENARIOS["ordered-mutual"]["scenario"]

    too_many_pods = {
        **base,
        "statefulsets": [
            {"name": "big", "replicas": 25, "policy": "OrderedReady", "pods": []}
        ],
        "services": [
            {"name": "big-hs", "selectorStatefulSet": "big",
             "publishNotReadyAddresses": False}
        ],
        "allowParallel": ["big"],
        "allowPublishNotReady": ["big-hs"],
    }
    check(client.post("/api/solve", json=too_many_pods).status_code == 422, "25 Pod 被拒")

    too_many_objects = {
        **base,
        "allowParallel": ["x"] * 0,  # 先构造 13 个不同名对象
        "allowPublishNotReady": [f"s{i}" for i in range(13)],
    }
    check(client.post("/api/solve", json=too_many_objects).status_code == 422,
          "13 个可改对象被拒（引用缺失或超限均 422）")

    bad_ref = {
        **base,
        "statefulsets": [
            {
                "name": "web",
                "replicas": 1,
                "policy": "OrderedReady",
                "pods": [{"ordinal": 0, "requires": [["web-hs", "ghost-9"]]}],
            }
        ],
    }
    check(client.post("/api/solve", json=bad_ref).status_code == 422, "依赖不存在的 Pod 被拒")

    # 恰好 24 Pod 应通过校验并可求解
    ok = {
        "statefulsets": [
            {"name": "ok", "replicas": 24, "policy": "Parallel", "pods": []}
        ],
        "services": [
            {"name": "ok-hs", "selectorStatefulSet": "ok",
             "publishNotReadyAddresses": True}
        ],
        "allowParallel": [],
        "allowPublishNotReady": [],
    }
    r = client.post("/api/solve", json=ok)
    check(r.status_code == 200 and r.json()["solvable"], "24 Pod 边界值可求解")


def test_parallel_creation_batch():
    print("\n[语义] Parallel 批量创建 + PNRA 驱动同轮级联就绪")
    payload = {
        "statefulsets": [
            {
                "name": "w",
                "replicas": 3,
                "policy": "Parallel",
                "pods": [
                    {"ordinal": 1, "requires": [["w-hs", "w-0"]]},
                    {"ordinal": 2, "requires": [["w-hs", "w-1"]]},
                ],
            }
        ],
        "services": [
            {"name": "w-hs", "selectorStatefulSet": "w",
             "publishNotReadyAddresses": True}
        ],
        "allowParallel": [],
        "allowPublishNotReady": [],
    }
    data = client.post("/api/solve", json=payload).json()
    check(data["solvable"] and data["minimum_changes"] == 0, "零改动通过")
    r1_events = [e for e in data["events"] if e["round"] == 1]
    creates_r1 = [e["pod"] for e in r1_events if e["type"] == EV_CREATE]
    check(creates_r1 == ["w-0", "w-1", "w-2"], "同一轮批量创建 3 个 Pod")
    check(
        [e["pod"] for e in r1_events if e["type"] == EV_READY]
        == ["w-0", "w-1", "w-2"],
        "PNRA 记录驱动同轮级联就绪",
    )
    check_invariants(data["events"], 3)


def test_six_independent_pairs():
    print("\n[场景5] 6 对单副本互等：分组枚举，推演 ≤ 32，最小改动 6 项")
    payload = SAMPLE_SCENARIOS["six-independent-pairs"]["scenario"]
    scenario = ScenarioInput.model_validate(payload)

    # 依赖图应切成 6 个两两连通的分量
    comps = _pod_components(scenario)
    check(len(comps) == 6 and all(len(c) == 2 for c in comps),
          "依赖连通分量为 6 组、每组 2 个 Pod")

    # 零改动基线：12 个 Pod 全部创建并互等，卡死
    baseline = simulate(scenario)
    check(not baseline["solvable"], "零改动整场卡死")
    check(len(baseline["stuck"]) == 12, "12 个 Pod 全部报告卡住")

    r = client.post("/api/solve", json=payload)
    check(r.status_code == 200, "POST /api/solve 200")
    data = r.json()
    check(data["solvable"] and data["minimum_changes"] == 6, "最小改动为 6（每组 1 个 PNRA）")
    check(data["simulation_count"] <= 32,
          f"冷启动推演次数 {data['simulation_count']} 不超过 32")
    targets = [c["target"] for c in data["changes"]]
    check(targets == ["a-hs", "c-hs", "e-hs", "g-hs", "i-hs", "k-hs"],
          "每组取字典序最小的 Service，并列结果可复现")
    check(all(c["kind"] == "pnra" for c in data["changes"]), "改动全部为 PNRA")
    check(data["summary"]["ready_pods"] == 12, "12 个 Pod 全部就绪")
    check_invariants(data["events"], 12)

    # 返回轨迹必须与按所选改动手工 /api/simulate 的结果逐字段一致
    r2 = client.post(
        "/api/simulate",
        json={"scenario": payload, "applyParallel": [],
              "applyPnra": targets},
    )
    d2 = r2.json()
    check(r2.status_code == 200, "按所选改动手工推演 200")
    for key in ("events", "ready_order", "summary", "stuck", "reason"):
        check(d2.get(key) == data.get(key), f"solve 与 simulate 的 {key} 完全一致")

    # 只开一个组的 PNRA：该组解锁，其余 5 组仍卡（局部试算互不影响）
    r3 = client.post(
        "/api/simulate",
        json={"scenario": payload, "applyParallel": [],
              "applyPnra": ["a-hs"]},
    )
    d3 = r3.json()
    check(not d3["solvable"] and d3["summary"]["ready_pods"] == 2,
          "只开 a-hs 时仅 a-0/b-0 就绪，其余组不受影响")


def test_grouping_semantics():
    print("\n[分组] 跨组依赖合并 / 共享对象只决一次 / 无解按全开核对")
    # 跨组 DNS 依赖：a->b->c 单向链，三个 STS 必须落进同一分量
    cross = {
        "statefulsets": [
            {"name": "a", "replicas": 1, "policy": "OrderedReady",
             "pods": [{"ordinal": 0, "requires": [["b-hs", "b-0"]]}]},
            {"name": "b", "replicas": 1, "policy": "OrderedReady",
             "pods": [{"ordinal": 0, "requires": [["c-hs", "c-0"]]}]},
            {"name": "c", "replicas": 1, "policy": "OrderedReady",
             "pods": [{"ordinal": 0, "requires": []}]},
        ],
        "services": [
            {"name": "a-hs", "selectorStatefulSet": "a",
             "publishNotReadyAddresses": False},
            {"name": "b-hs", "selectorStatefulSet": "b",
             "publishNotReadyAddresses": False},
            {"name": "c-hs", "selectorStatefulSet": "c",
             "publishNotReadyAddresses": False},
        ],
        "allowParallel": [], "allowPublishNotReady": ["b-hs"],
    }
    scn = ScenarioInput.model_validate(cross)
    check(len(_pod_components(scn)) == 1, "跨组 DNS 依赖合并为单一分量")
    r = solve(scn)
    check(r["solvable"] and r["minimum_changes"] == 0, "单向链零改动可解")

    # 两条等待链共用 b-hs：同一分量内只对 b-hs 做一个决定、只算一次
    shared = {
        "statefulsets": [
            {"name": "a", "replicas": 1, "policy": "OrderedReady",
             "pods": [{"ordinal": 0, "requires": [["b-hs", "b-0"]]}]},
            {"name": "b", "replicas": 1, "policy": "OrderedReady",
             "pods": [{"ordinal": 0, "requires": [["a-hs", "a-0"]]}]},
            {"name": "d", "replicas": 1, "policy": "OrderedReady",
             "pods": [{"ordinal": 0, "requires": [["b-hs", "b-0"]]}]},
        ],
        "services": [
            {"name": "a-hs", "selectorStatefulSet": "a",
             "publishNotReadyAddresses": False},
            {"name": "b-hs", "selectorStatefulSet": "b",
             "publishNotReadyAddresses": False},
            {"name": "d-hs", "selectorStatefulSet": "d",
             "publishNotReadyAddresses": False},
        ],
        "allowParallel": [],
        "allowPublishNotReady": ["a-hs", "b-hs", "d-hs"],
    }
    scn2 = ScenarioInput.model_validate(shared)
    check(len(_pod_components(scn2)) == 1, "共用 Service 的等待链同属一个分量")
    r2 = solve(scn2)
    check(r2["minimum_changes"] == 1
          and sum(c.target == "b-hs" for c in r2["changes"]) <= 1,
          "共享对象只做一个决定、只算一次改动")

    # 多分量无解：一组自依赖且无白名单，另一组互等有白名单
    unsolvable = {
        "statefulsets": [
            {"name": "x", "replicas": 1, "policy": "OrderedReady",
             "pods": [{"ordinal": 0, "requires": [["x-hs", "x-0"]]}]},
            {"name": "p", "replicas": 1, "policy": "OrderedReady",
             "pods": [{"ordinal": 0, "requires": [["q-hs", "q-0"]]}]},
            {"name": "q", "replicas": 1, "policy": "OrderedReady",
             "pods": [{"ordinal": 0, "requires": [["p-hs", "p-0"]]}]},
        ],
        "services": [
            {"name": "x-hs", "selectorStatefulSet": "x",
             "publishNotReadyAddresses": False},
            {"name": "p-hs", "selectorStatefulSet": "p",
             "publishNotReadyAddresses": False},
            {"name": "q-hs", "selectorStatefulSet": "q",
             "publishNotReadyAddresses": False},
        ],
        "allowParallel": [], "allowPublishNotReady": ["p-hs", "q-hs"],
    }
    scn3 = ScenarioInput.model_validate(unsolvable)
    check(len(_pod_components(scn3)) == 2, "无依赖关系的两组拆成两个分量")
    r3 = solve(scn3)
    check(not r3["solvable"], "存在不可解分量时整场无解")
    direct = simulate(scn3, set(), {"p-hs", "q-hs"})  # 所有允许项全开
    check(direct["events"] == r3["events"] and direct["stuck"] == r3["stuck"],
          "无解卡点与允许项全开的整场推演一致")
    check(r3["simulation_count"] <= 32, "无解路径推演次数同样不超过 32")


def main():
    test_health_and_docs()
    test_ordered_mutual()
    test_acyclic_zero_change()
    test_unsolvable()
    test_lexicographic_tie()
    test_validation_limits()
    test_parallel_creation_batch()
    test_six_independent_pairs()
    test_grouping_semantics()
    print("\n" + "=" * 60)
    if FAILS:
        print(f"自测失败 {len(FAILS)} 项：")
        for f in FAILS:
            print(" -", f)
        sys.exit(1)
    print("全部自测通过")


if __name__ == "__main__":
    main()
