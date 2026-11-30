"""最小改动求解器。

枚举所有允许的改动子集，按改动数量升序；同一数量下按候选对象的
字典序枚举，首个可行解即“改动最少且字典序最小”的方案。
候选最多 12 个，全集枚举 <= 4096 次推演，规模可控。
"""

from __future__ import annotations

from itertools import combinations

from .models import Change, ScenarioInput
from .simulator import simulate


def _candidates(scenario: ScenarioInput) -> list[tuple[str, str]]:
    candidates: list[tuple[str, str]] = []
    for name in sorted(scenario.allow_parallel):
        candidates.append(("parallel", name))
    for name in sorted(scenario.allow_publish_not_ready):
        candidates.append(("pnra", name))
    # 按 (kind, target) 固定字典序，保证并列解可复现
    return sorted(candidates, key=lambda c: (c[0], c[1]))


def _describe(kind: str, target: str) -> str:
    if kind == "parallel":
        return f"StatefulSet {target}：OrderedReady → Parallel"
    return f"Service {target}：开启 publishNotReadyAddresses"


def _split(chosen: tuple[tuple[str, str], ...]):
    parallel = {t for k, t in chosen if k == "parallel"}
    pnra = {t for k, t in chosen if k == "pnra"}
    return parallel, pnra


def solve(scenario: ScenarioInput) -> dict:
    candidates = _candidates(scenario)
    simulation_count = 0
    last_result = None

    for size in range(len(candidates) + 1):
        for chosen in combinations(candidates, size):
            parallel, pnra = _split(chosen)
            result = simulate(scenario, parallel, pnra)
            simulation_count += 1
            last_result = result
            if result["solvable"]:
                return {
                    "solvable": True,
                    "minimum_changes": size,
                    "changes": [
                        Change(
                            kind=kind,
                            target=target,
                            description=_describe(kind, target),
                        )
                        for kind, target in chosen
                    ],
                    "simulation_count": simulation_count,
                    **{k: v for k, v in result.items() if k != "solvable"},
                }

    # 允许项全改仍无解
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
