"""请求/响应数据模型与输入校验。

约束（题目硬性上限）：
- 全场景 Pod 总数 <= 24
- 可改对象总数 <= 12
- 允许的改动只有两类：
  1. 把指定 StatefulSet 从 OrderedReady 改为 Parallel
  2. 给指定 Headless Service 开启 publishNotReadyAddresses
"""

from __future__ import annotations

from enum import Enum
from typing import Optional

from pydantic import BaseModel, Field, model_validator

MAX_PODS = 24
MAX_MUTABLE_OBJECTS = 12


class PodManagementPolicy(str, Enum):
    ORDERED_READY = "OrderedReady"
    PARALLEL = "Parallel"


class PodInput(BaseModel):
    """单个 Pod 就绪前必须查到的 DNS 记录。

    每条记录形如 (service_name, peer_pod_name)，表示该 Pod 在 Ready
    之前必须能从 Headless Service 解析出同伴 Pod 的地址。
    """

    ordinal: int = Field(..., ge=0, description="Pod 序号，如 web-2 的 2")
    requires: list[list[str]] = Field(
        default_factory=list,
        description="DNS 依赖，每项为 [service_name, peer_pod_name]，可包含自身",
    )


class StatefulSetInput(BaseModel):
    name: str = Field(..., min_length=1)
    replicas: int = Field(..., ge=1, le=MAX_PODS)
    policy: PodManagementPolicy = PodManagementPolicy.ORDERED_READY
    pods: list[PodInput] = Field(default_factory=list)

    def pod_name(self, ordinal: int) -> str:
        return f"{self.name}-{ordinal}"


class ServiceInput(BaseModel):
    name: str = Field(..., min_length=1)
    # 该 Headless Service 后端覆盖的 StatefulSet 名称
    selector_statefulset: str = Field(..., alias="selectorStatefulSet")
    publish_not_ready_addresses: bool = Field(
        default=False, alias="publishNotReadyAddresses"
    )

    model_config = {"populate_by_name": True}


class ScenarioInput(BaseModel):
    statefulsets: list[StatefulSetInput] = Field(..., min_length=1)
    services: list[ServiceInput] = Field(..., min_length=1)
    # 允许改为 Parallel 的 StatefulSet 名称（其当前策略必须是 OrderedReady）
    allow_parallel: list[str] = Field(default_factory=list, alias="allowParallel")
    # 允许开启 publishNotReadyAddresses 的 Service 名称
    allow_publish_not_ready: list[str] = Field(
        default_factory=list, alias="allowPublishNotReady"
    )

    model_config = {"populate_by_name": True}

    @model_validator(mode="after")
    def _validate(self) -> "ScenarioInput":
        sts_names = [s.name for s in self.statefulsets]
        svc_names = [s.name for s in self.services]

        if len(set(sts_names)) != len(sts_names):
            raise ValueError("StatefulSet 名称重复")
        if len(set(svc_names)) != len(svc_names):
            raise ValueError("Service 名称重复")

        sts_by_name = {s.name: s for s in self.statefulsets}
        svc_by_name = {s.name: s for s in self.services}

        # Service 的选择器必须指向已录入的 StatefulSet
        for svc in self.services:
            if svc.selector_statefulset not in sts_by_name:
                raise ValueError(
                    f"Service {svc.name} 的 selectorStatefulSet="
                    f"{svc.selector_statefulset} 不存在"
                )

        total_pods = 0
        all_pod_names: set[str] = set()
        for sts in self.statefulsets:
            total_pods += sts.replicas
            ordinals: set[int] = set()
            for pod in sts.pods:
                if pod.ordinal >= sts.replicas:
                    raise ValueError(
                        f"{sts.name}-{pod.ordinal} 超出 replicas={sts.replicas}"
                    )
                if pod.ordinal in ordinals:
                    raise ValueError(f"{sts.name} 内 ordinal={pod.ordinal} 重复录入")
                ordinals.add(pod.ordinal)
                for pair in pod.requires:
                    if len(pair) != 2 or not pair[0] or not pair[1]:
                        raise ValueError(
                            f"{sts.name}-{pod.ordinal} 的依赖必须是 "
                            "[service_name, peer_pod_name]"
                        )
                    svc_name, peer = pair
                    if svc_name not in svc_by_name:
                        raise ValueError(
                            f"{sts.name}-{pod.ordinal} 依赖的 Service "
                            f"{svc_name} 不存在"
                        )
                    # all_pod_names 在所有 StatefulSet 遍历完后统一校验
            for i in range(sts.replicas):
                all_pod_names.add(sts.pod_name(i))

        if total_pods > MAX_PODS:
            raise ValueError(f"Pod 总数 {total_pods} 超过上限 {MAX_PODS}")

        # 统一校验依赖中的同伴 Pod 确实存在
        for sts in self.statefulsets:
            for pod in sts.pods:
                for svc_name, peer in pod.requires:
                    if peer not in all_pod_names:
                        raise ValueError(
                            f"{sts.name}-{pod.ordinal} 等待的同伴 Pod "
                            f"{peer} 不存在"
                        )
                    target_svc = svc_by_name[svc_name]
                    owner = sts_by_name[target_svc.selector_statefulset]
                    if not peer.startswith(f"{owner.name}-"):
                        raise ValueError(
                            f"{sts.name}-{pod.ordinal} 期望从 Service "
                            f"{svc_name}（后端 {owner.name}）解析 {peer}，"
                            f"该记录永远不会发布"
                        )

        # 允许 Parallel 的对象必须存在且当前是 OrderedReady
        if len(set(self.allow_parallel)) != len(self.allow_parallel):
            raise ValueError("allowParallel 存在重复项")
        for name in self.allow_parallel:
            if name not in sts_by_name:
                raise ValueError(f"allowParallel 中的 StatefulSet {name} 不存在")
            if sts_by_name[name].policy == PodManagementPolicy.PARALLEL:
                raise ValueError(
                    f"StatefulSet {name} 已经是 Parallel，无需再改"
                )

        # 允许开启 PNRA 的对象必须存在且当前未开启
        if len(set(self.allow_publish_not_ready)) != len(
            self.allow_publish_not_ready
        ):
            raise ValueError("allowPublishNotReady 存在重复项")
        for name in self.allow_publish_not_ready:
            if name not in svc_by_name:
                raise ValueError(
                    f"allowPublishNotReady 中的 Service {name} 不存在"
                )
            if svc_by_name[name].publish_not_ready_addresses:
                raise ValueError(f"Service {name} 已开启 publishNotReadyAddresses")

        mutable = len(self.allow_parallel) + len(self.allow_publish_not_ready)
        if mutable > MAX_MUTABLE_OBJECTS:
            raise ValueError(
                f"可改对象 {mutable} 个，超过上限 {MAX_MUTABLE_OBJECTS}"
            )

        return self


class Change(BaseModel):
    kind: str = Field(..., description="parallel 或 publishNotReadyAddresses")
    target: str = Field(..., description="被修改的 StatefulSet 或 Service 名称")
    description: str


class SimulateRequest(BaseModel):
    scenario: ScenarioInput
    apply_parallel: list[str] = Field(default_factory=list, alias="applyParallel")
    apply_pnra: list[str] = Field(default_factory=list, alias="applyPnra")

    model_config = {"populate_by_name": True}

    @model_validator(mode="after")
    def _validate_applied(self) -> "SimulateRequest":
        allowed_p = set(self.scenario.allow_parallel)
        allowed_s = set(self.scenario.allow_publish_not_ready)
        bad_p = [n for n in self.apply_parallel if n not in allowed_p]
        bad_s = [n for n in self.apply_pnra if n not in allowed_s]
        if bad_p:
            raise ValueError(f"不允许把 {bad_p} 改为 Parallel（不在 allowParallel 中）")
        if bad_s:
            raise ValueError(
                f"不允许给 {bad_s} 开启 PNRA（不在 allowPublishNotReady 中）"
            )
        if len(set(self.apply_parallel)) != len(self.apply_parallel):
            raise ValueError("applyParallel 存在重复项")
        if len(set(self.apply_pnra)) != len(self.apply_pnra):
            raise ValueError("applyPnra 存在重复项")
        return self


class SolverResponse(BaseModel):
    solvable: bool
    minimum_changes: Optional[int]
    changes: list[Change]
    simulation_count: int
    events: list[dict]
    ready_order: list[str]
    summary: dict
    stuck: Optional[list[dict]] = None
    reason: Optional[str] = None
