"""最小改动求解器（按依赖连通分量分组枚举）。

旧实现对全部允许改动做全集枚举（最多 2^12 = 4096 次推演）。当场景由
多组互相独立的服务拼成时（例如 6 对单副本 StatefulSet 组内互等 DNS），
会产生大量冷启动推演。本模块先把 Pod 按依赖关系划成连通分量，再对每个
分量在其**隔离子场景**上独立枚举白名单子集，最后把各分量选中的改动
合并后整场推演一次，生成与 /api/simulate 完全一致的轨迹。

分组依据（无向图，节点为 Pod）：
1. OrderedReady 前序边：同一 StatefulSet 的 Pod i-1 与 i 相连——前序
   未就绪会阻塞后续创建，属于同一冷启动问题；
2. DNS 依赖边：Pod 与其 requires 中每个同伴 Pod 相连（跨组依赖自然落入
   同一分量）。
前序边保证同一 StatefulSet 的全部 Pod 同属一个分量；又因 Headless
Service 的后端正好是其选择器 StatefulSet 的 Pod，每个可改对象
（StatefulSet 或 Service）只会落在一个分量里——多条等待链共用同一可改
对象时也只会对它做一个决定、只算一次改动。

正确性要点：
- 不同分量之间不存在任何依赖路径，候选集合互不相交；分量 A 的改动只
  发布 A 内 Service 的记录、只影响 A 内 Pod 的创建顺序，与分量 B 完全
  无关，故可解性相互独立，全局可行解 = 各分量可行解的并；
- 局部试算必须在隔离子场景上进行：若直接跑整场，本分量无白名单的 Pod
  可能因等待“别的分量”的记录而未就绪，被误判为本分量无解；
- 全局最小改动数 = 各分量最小改动数之和；每个分量内部仍按
  (改动类型, 对象名) 字典序枚举，首个可行子集即该分量最小且字典序最小
  的选择，分量按其最小 Pod 名排序后取并集，即全局字典序最小的最小解。

推演计数：每个分量的每次局部试算、无解时的全开核对、以及生成最终轨迹
的整场推演都计入 simulation_count。12 个候选、6 个独立分量（每组 2 个
Service 候选）的典型场景：各分量 2 次 + 最终 1 次 = 13 次，不超过 32。
"""

from __future__ import annotations

from itertools import combinations

from .models import Change, ScenarioInput
from .simulator import simulate


def _candidates(scenario: ScenarioInput) -> list[tuple[str, str]]:
    """全部可改对象，按 (kind, target) 固定字典序，保证并列解可复现。"""
    candidates: list[tuple[str, str]] = []
    for name in sorted(scenario.allow_parallel):
        candidates.append(("parallel", name))
    for name in sorted(scenario.allow_publish_not_ready):
        candidates.append(("pnra", name))
    return sorted(candidates, key=lambda c: (c[0], c[1]))


def _describe(kind: str, target: str) -> str:
    if kind == "parallel":
        return f"StatefulSet {target}：OrderedReady → Parallel"
    return f"Service {target}：开启 publishNotReadyAddresses"


def _split(chosen: tuple[tuple[str, str], ...]):
    parallel = {t for k, t in chosen if k == "parallel"}
    pnra = {t for k, t in chosen if k == "pnra"}
    return parallel, pnra


def _pod_components(scenario: ScenarioInput) -> list[set[str]]:
    """按 OrderedReady 前序边与 DNS 依赖边求 Pod 的连通分量。

    返回的分量按各自最小 Pod 名排序，保证结果可复现。
    """
    parent: dict[str, str] = {}

    def find(x: str) -> str:
        while parent[x] != x:
            parent[x] = parent[parent[x]]
            x = parent[x]
        return x

    def union(a: str, b: str) -> None:
        ra, rb = find(a), find(b)
        if ra != rb:
            if ra < rb:  # 字典序较小者作根，顺带获得稳定顺序
                parent[rb] = ra
            else:
                parent[ra] = rb

    pod_names: list[str] = []
    explicit_req: dict[str, set[tuple[str, str]]] = {}
    for sts in scenario.statefulsets:
        names = [sts.pod_name(i) for i in range(sts.replicas)]
        pod_names.extend(names)
        explicit = {p.ordinal: p for p in sts.pods}
        for i, name in enumerate(names):
            parent.setdefault(name, name)
            req = explicit.get(i)
            explicit_req[name] = (
                {tuple(pair) for pair in req.requires} if req else set()
            )
            # 1) OrderedReady 前序边：i-1 与 i 同属一个冷启动问题
            if i > 0:
                union(names[i - 1], name)

    # 2) DNS 依赖边（含跨组依赖；自依赖指向自身，不影响连通性）
    for pod, reqs in explicit_req.items():
        for _svc, peer in reqs:
            if peer in parent:
                union(pod, peer)

    groups: dict[str, set[str]] = {}
    for name in pod_names:
        groups.setdefault(find(name), set()).add(name)
    return sorted(groups.values(), key=lambda g: min(g))


def _build_subscenario(
    scenario: ScenarioInput, sts_names: set[str]
) -> ScenarioInput:
    """构造只包含指定 StatefulSet 集合的隔离子场景。

    依赖边的连通性保证：这些 STS 的 Pod 不会依赖分量外同伴，因此过滤后
    不丢失任何分量内依赖；白名单也只保留落在本分量上的可改对象。
    """
    sub_sts = [s for s in scenario.statefulsets if s.name in sts_names]
    sub_svc = [
        s for s in scenario.services if s.selector_statefulset in sts_names
    ]
    payload = {
        "statefulsets": [s.model_dump(by_alias=True) for s in sub_sts],
        "services": [s.model_dump(by_alias=True) for s in sub_svc],
        "allowParallel": [
            n for n in scenario.allow_parallel if n in sts_names
        ],
        "allowPublishNotReady": [
            s.name for s in sub_svc
            if s.name in scenario.allow_publish_not_ready
        ],
    }
    return ScenarioInput.model_validate(payload)


def solve(scenario: ScenarioInput) -> dict:
    candidates = _candidates(scenario)
    components = _pod_components(scenario)

    # StatefulSet 名 -> 分量下标（同一 STS 的 Pod 已由前序边保证连通）
    sts_comp: dict[str, int] = {}
    for idx, comp in enumerate(components):
        for sts in scenario.statefulsets:
            if sts.pod_name(0) in comp:
                sts_comp[sts.name] = idx

    # 候选按分量分组，组内保持全局 (kind, target) 字典序
    grouped: list[list[tuple[str, str]]] = [[] for _ in components]
    for kind, target in candidates:
        owner = target if kind == "parallel" else next(
            s.selector_statefulset
            for s in scenario.services if s.name == target
        )
        grouped[sts_comp[owner]].append((kind, target))

    # 每个分量对应的隔离子场景
    sub_scenarios: list[ScenarioInput] = []
    for idx in range(len(components)):
        owners = {name for name, c in sts_comp.items() if c == idx}
        sub_scenarios.append(_build_subscenario(scenario, owners))

    simulation_count = 0
    chosen_all: list[tuple[str, str]] = []
    last_result: dict | None = None
    multi_component = len(components) > 1

    # ---- 逐分量局部枚举：每组改动只在本组隔离子场景中试算 --------------
    for sub, local in zip(sub_scenarios, grouped):
        found = False
        for size in range(len(local) + 1):
            for chosen in combinations(local, size):
                parallel, pnra = _split(chosen)
                result = simulate(sub, parallel, pnra)
                simulation_count += 1
                last_result = result
                if result["solvable"]:
                    chosen_all.extend(chosen)
                    found = True
                    break
            if found:
                break
        if not found:
            # 该分量把自身全部允许项打开仍无法解锁 => 整场无解。
            # 多分量时此前的试算都是隔离子场景，按题目要求用“所有允许
            # 项全开”的整场推演核对卡点；单分量时最后一次试算即全开。
            if multi_component:
                parallel_all, pnra_all = _split(tuple(candidates))
                last_result = simulate(scenario, parallel_all, pnra_all)
                simulation_count += 1
            return _unsolvable(simulation_count, last_result)

    # ---- 合并各分量决定，整场推演生成最终轨迹 --------------------------
    # 各分量内部已按全局 (kind, target) 字典序选出最小可行子集；再按全局
    # 候选序统一重排，保证跨分量拼接后仍是全局字典序最小的最小解。
    order = {cand: i for i, cand in enumerate(candidates)}
    chosen_all.sort(key=lambda c: order[c])
    final_parallel, final_pnra = _split(tuple(chosen_all))
    if multi_component:
        # 单分量时最后一次局部试算用的就是选中的改动集合，直接复用其轨迹，
        # 保持与历史版本一致的推演计数。
        final_result = simulate(scenario, final_parallel, final_pnra)
        simulation_count += 1
    else:
        final_result = last_result

    return {
        "solvable": True,
        "minimum_changes": len(chosen_all),
        "changes": [
            Change(
                kind=kind,
                target=target,
                description=_describe(kind, target),
            )
            for kind, target in chosen_all
        ],
        "simulation_count": simulation_count,
        **{k: v for k, v in final_result.items() if k != "solvable"},
    }


def _unsolvable(simulation_count: int, last_result: dict) -> dict:
    return {
        "solvable": False,
        "minimum_changes": None,
        "changes": [],
        "simulation_count": simulation_count,
        **{k: v for k, v in (last_result or {}).items() if k != "solvable"},
    }


def describe_effective_policy(scenario: ScenarioInput, parallel: set[str], pnra: set[str]) -> dict:
    """供 /simulate 返回生效后的对象配置，便于核对改动确实生效。"""
    return {
        "statefulsets": {
            s.name: "Parallel"
            if s.policy.value == "Parallel" or s.name in parallel
            else "OrderedReady"
            for s in scenario.statefulsets
        },
        "services": {
            s.name: bool(s.publish_not_ready_addresses or s.name in pnra)
            for s in scenario.services
        },
    }
