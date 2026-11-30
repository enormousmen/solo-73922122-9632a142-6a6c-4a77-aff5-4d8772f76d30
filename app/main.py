"""FastAPI 入口：推演、求解与示例场景。"""

from __future__ import annotations

from fastapi import FastAPI
from fastapi.responses import RedirectResponse

from .models import Change, ScenarioInput, SimulateRequest, SolverResponse
from .simulator import simulate
from .solver import describe_effective_policy, solve

app = FastAPI(
    title="StatefulSet 冷启动 DNS 推演器",
    version="1.0.0",
    description=(
        "录入 StatefulSet / Headless Service / Pod 的 DNS 依赖，"
        "推演 OrderedReady 与 publishNotReadyAddresses 对冷启动的影响，"
        "并求改动对象最少的可行方案。"
    ),
)


@app.get("/", include_in_schema=False)
def root():
    return RedirectResponse(url="/docs")


@app.get("/health")
def health():
    return {"status": "ok"}


@app.post("/api/solve", response_model=SolverResponse)
def solve_endpoint(req: ScenarioInput):
    """求最小改动方案；无解时返回卡住的 Pod 及其等待项。"""
    return solve(req)


@app.post("/api/simulate")
def simulate_endpoint(req: SimulateRequest):
    """按显式指定的改动集合执行一次推演（用于手工核对）。"""
    parallel = set(req.apply_parallel)
    pnra = set(req.apply_pnra)
    result = simulate(req.scenario, parallel, pnra)
    result["applied_changes"] = {
        "parallel": sorted(parallel),
        "publishNotReadyAddresses": sorted(pnra),
    }
    result["effective_policy"] = describe_effective_policy(
        req.scenario, parallel, pnra
    )
    return result


@app.get("/api/scenarios")
def list_scenarios():
    return {"scenarios": list(SAMPLE_SCENARIOS.keys())}


@app.get("/api/scenarios/{name}")
def get_scenario(name: str):
    if name not in SAMPLE_SCENARIOS:
        from fastapi import HTTPException

        raise HTTPException(status_code=404, detail=f"示例 {name} 不存在")
    return SAMPLE_SCENARIOS[name]


# --------------------------------------------------------------------------
# 示例场景
# --------------------------------------------------------------------------

SAMPLE_SCENARIOS: dict[str, dict] = {
    # 1) 经典双副本互相等待：需要 2 项改动（Parallel + PNRA）
    "ordered-mutual": {
        "description": "OrderedReady 双副本，两个 Pod 互相等对方 DNS，最小解 2 项改动",
        "scenario": {
            "statefulsets": [
                {
                    "name": "web",
                    "replicas": 2,
                    "policy": "OrderedReady",
                    "pods": [
                        {"ordinal": 0, "requires": [["web-hs", "web-1"]]},
                        {"ordinal": 1, "requires": [["web-hs", "web-0"]]},
                    ],
                }
            ],
            "services": [
                {
                    "name": "web-hs",
                    "selectorStatefulSet": "web",
                    "publishNotReadyAddresses": False,
                }
            ],
            "allowParallel": ["web"],
            "allowPublishNotReady": ["web-hs"],
        },
    },
    # 2) 无环 DAG：零改动即可全部就绪
    "acyclic-zero-change": {
        "description": "单向依赖链 web-1 等 web-0，OrderedReady 下零改动通过",
        "scenario": {
            "statefulsets": [
                {
                    "name": "db",
                    "replicas": 3,
                    "policy": "OrderedReady",
                    "pods": [
                        {"ordinal": 1, "requires": [["db-hs", "db-0"]]},
                        {
                            "ordinal": 2,
                            "requires": [
                                ["db-hs", "db-0"],
                                ["db-hs", "db-1"],
                            ],
                        },
                    ],
                }
            ],
            "services": [
                {
                    "name": "db-hs",
                    "selectorStatefulSet": "db",
                    "publishNotReadyAddresses": False,
                }
            ],
            "allowParallel": ["db"],
            "allowPublishNotReady": ["db-hs"],
        },
    },
    # 3) 允许项全改仍无解：STS 不允许改 Parallel，Service 不允许开 PNRA
    "unsolvable-self-lock": {
        "description": "web-0 等自身记录且无任何允许改动，必然卡死",
        "scenario": {
            "statefulsets": [
                {
                    "name": "web",
                    "replicas": 2,
                    "policy": "OrderedReady",
                    "pods": [
                        {"ordinal": 0, "requires": [["web-hs", "web-0"]]},
                        {"ordinal": 1, "requires": [["web-hs", "web-0"]]},
                    ],
                }
            ],
            "services": [
                {
                    "name": "web-hs",
                    "selectorStatefulSet": "web",
                    "publishNotReadyAddresses": False,
                }
            ],
            "allowParallel": [],
            "allowPublishNotReady": [],
        },
    },
    # 4) 并列最小解：跨两个 StatefulSet 的循环，开任一 Service 的 PNRA 都能解
    "lexicographic-tie": {
        "description": (
            "a-0 与 b-0 跨集互等；单独开启 a-hs 或 b-hs 的 PNRA 均可行，"
            "字典序最小者（a-hs）胜出"
        ),
        "scenario": {
            "statefulsets": [
                {
                    "name": "a",
                    "replicas": 1,
                    "policy": "OrderedReady",
                    "pods": [
                        {"ordinal": 0, "requires": [["b-hs", "b-0"]]}
                    ],
                },
                {
                    "name": "b",
                    "replicas": 2,
                    "policy": "OrderedReady",
                    "pods": [
                        {"ordinal": 0, "requires": [["a-hs", "a-0"]]},
                        {"ordinal": 1, "requires": []},
                    ],
                },
            ],
            "services": [
                {
                    "name": "a-hs",
                    "selectorStatefulSet": "a",
                    "publishNotReadyAddresses": False,
                },
                {
                    "name": "b-hs",
                    "selectorStatefulSet": "b",
                    "publishNotReadyAddresses": False,
                },
            ],
            "allowParallel": ["a", "b"],
            "allowPublishNotReady": ["a-hs", "b-hs"],
        },
    },
    # 5) 值班员合表试算：6 对单副本 StatefulSet 组内互等 DNS，可改项只有
    #    12 个 Headless Service 的 PNRA。分组枚举后只需 13 次推演（旧全集
    #    枚举需 1873 次），最小改动 6 项（每组开 1 个 PNRA）。
    "six-independent-pairs": {
        "description": (
            "6 对单副本 StatefulSet 各自在组内互等 DNS，仅 12 个 Service 的 "
            "PNRA 可改；分组求解仅 13 次冷启动推演（上限 32），最小改动 6 项"
        ),
        "scenario": {
            "statefulsets": [
                {
                    "name": name,
                    "replicas": 1,
                    "policy": "OrderedReady",
                    "pods": [
                        {"ordinal": 0, "requires": [[f"{peer}-hs", f"{peer}-0"]]}
                    ],
                }
                for pair in [
                    ("a", "b"), ("c", "d"), ("e", "f"),
                    ("g", "h"), ("i", "j"), ("k", "l"),
                ]
                for name, peer in [(pair[0], pair[1]), (pair[1], pair[0])]
            ],
            "services": [
                {
                    "name": f"{name}-hs",
                    "selectorStatefulSet": name,
                    "publishNotReadyAddresses": False,
                }
                for pair in [
                    ("a", "b"), ("c", "d"), ("e", "f"),
                    ("g", "h"), ("i", "j"), ("k", "l"),
                ]
                for name in pair
            ],
            "allowParallel": [],
            "allowPublishNotReady": [
                f"{name}-hs"
                for pair in [
                    ("a", "b"), ("c", "d"), ("e", "f"),
                    ("g", "h"), ("i", "j"), ("k", "l"),
                ]
                for name in pair
            ],
        },
    },
}
