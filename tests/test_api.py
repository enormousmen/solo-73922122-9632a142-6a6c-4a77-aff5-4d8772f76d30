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
from app.solver import solve  # noqa: E402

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
    check(r.status_code == 200 and len(r.json()["scenarios"]) == 4, "列出 4 个示例")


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


def main():
    test_health_and_docs()
    test_ordered_mutual()
    test_acyclic_zero_change()
    test_unsolvable()
    test_lexicographic_tie()
    test_validation_limits()
    test_parallel_creation_batch()
    print("\n" + "=" * 60)
    if FAILS:
        print(f"自测失败 {len(FAILS)} 项：")
        for f in FAILS:
            print(" -", f)
        sys.exit(1)
    print("全部自测通过")


if __name__ == "__main__":
    main()
