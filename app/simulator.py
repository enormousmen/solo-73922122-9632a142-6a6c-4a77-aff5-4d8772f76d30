"""冷启动 DNS 推演引擎。

建模规则（对齐 Kubernetes 语义）：
1. OrderedReady 的 StatefulSet：只有序号 i-1 的 Pod 已就绪，才创建 Pod i；
   每轮最多创建一个。Parallel：所有尚未创建的 Pod 立即一起创建。
2. Pod 创建后才属于 Headless Service 后端，才可能有 DNS 记录发布。
3. 已就绪 Pod 的记录始终发布；未就绪 Pod 的记录仅在 Service 开启
   publishNotReadyAddresses（PNRA）时发布。
4. Pod 的全部 DNS 依赖记录都可解析时，Pod 才能就绪；就绪在同一轮内
   级联传播（固定点迭代）。
"""

from __future__ import annotations

from typing import Optional

from .models import PodManagementPolicy, ScenarioInput, StatefulSetInput

PENDING = "Pending"
NOT_READY = "NotReady"
READY = "Ready"

EV_CREATE = "create"
EV_PUBLISH = "publish"
EV_READY = "ready"


def _build_indices(scenario: ScenarioInput):
    sts_by_name = {s.name: s for s in scenario.statefulsets}
    svc_by_name = {s.name: s for s in scenario.services}

    # pod_name -> owner StatefulSet
    owner_of: dict[str, StatefulSetInput] = {}
    # pod_name -> set[(service_name, peer_pod_name)]
    requirements: dict[str, set[tuple[str, str]]] = {}
    for sts in scenario.statefulsets:
        explicit = {p.ordinal: p for p in sts.pods}
        for i in range(sts.replicas):
            name = sts.pod_name(i)
            owner_of[name] = sts
            req = explicit.get(i)
            requirements[name] = (
                {tuple(pair) for pair in req.requires} if req else set()
            )

    # service_name -> 该 Service 覆盖的全部 Pod 名
    pods_of_service: dict[str, list[str]] = {}
    for svc in scenario.services:
        owner = sts_by_name[svc.selector_statefulset]
        pods_of_service[svc.name] = [owner.pod_name(i) for i in range(owner.replicas)]

    return sts_by_name, svc_by_name, owner_of, requirements, pods_of_service


def simulate(
    scenario: ScenarioInput,
    apply_parallel: Optional[set[str]] = None,
    apply_pnra: Optional[set[str]] = None,
) -> dict:
    """执行一次完整推演。

    返回 solvable / events / ready_order / stuck / 统计信息。
    事件含全局 seq，顺序即真实发生顺序：create -> publish -> ready 级联。
    """

    apply_parallel = apply_parallel or set()
    apply_pnra = apply_pnra or set()

    (
        sts_by_name,
        svc_by_name,
        owner_of,
        requirements,
        pods_of_service,
    ) = _build_indices(scenario)

    all_pods = list(owner_of.keys())
    state: dict[str, str] = {p: PENDING for p in all_pods}
    # 已发布 DNS 记录：(service_name, pod_name)
    published: set[tuple[str, str]] = set()
    events: list[dict] = []
    seq = 0

    def log(kind: str, round_no: int, **payload) -> None:
        nonlocal seq
        seq += 1
        events.append({"seq": seq, "round": round_no, "type": kind, **payload})

    def is_parallel(sts: StatefulSetInput) -> bool:
        return sts.policy == PodManagementPolicy.PARALLEL or sts.name in apply_parallel

    def pnra_on(service_name: str) -> bool:
        return (
            svc_by_name[service_name].publish_not_ready_addresses
            or service_name in apply_pnra
        )

    def publish(pod: str, round_no: int) -> None:
        """Pod 状态变化后，按各 Service 的发布规则同步 DNS 记录。"""
        for svc_name, members in pods_of_service.items():
            if pod not in members:
                continue
            record = (svc_name, pod)
            if record in published:
                continue
            if state[pod] == READY or pnra_on(svc_name):
                published.add(record)
                log(
                    EV_PUBLISH,
                    round_no,
                    service=svc_name,
                    pod=pod,
                    pod_state=state[pod],
                    via_pnra=state[pod] != READY,
                )

    def create(pod: str, round_no: int) -> None:
        state[pod] = NOT_READY
        log(EV_CREATE, round_no, pod=pod, statefulset=owner_of[pod].name)
        publish(pod, round_no)

    def dependencies_satisfied(pod: str) -> bool:
        return all(record in published for record in requirements[pod])

    max_rounds = len(all_pods) * 2 + 4
    round_no = 0

    while True:
        round_no += 1
        if round_no > max_rounds:
            # 理论上不会到这里：无进展即退出。留作安全兜底。
            raise RuntimeError("推演超过最大轮数仍未收敛")

        progressed = False

        # ---- 阶段 1：创建（同一轮内按 StatefulSet 录入顺序、序号顺序处理）----
        for sts in scenario.statefulsets:
            names = [sts.pod_name(i) for i in range(sts.replicas)]
            if is_parallel(sts):
                for name in names:  # 批量创建，互不阻塞
                    if state[name] == PENDING:
                        create(name, round_no)
                        progressed = True
            else:  # OrderedReady：前一 Pod 就绪才能创建下一个，每轮最多一个
                for name in names:
                    if state[name] != PENDING:
                        continue
                    ordinal = int(name.rsplit("-", 1)[1])
                    if ordinal == 0 or state[sts.pod_name(ordinal - 1)] == READY:
                        create(name, round_no)
                        progressed = True
                    break  # 第一个未创建的 Pod 被挡住，其后同集 Pod 本轮不再尝试

        # ---- 阶段 2：就绪固定点（依赖满足即 Ready，级联传播）----
        changed = True
        while changed:
            changed = False
            for pod in all_pods:  # 确定性顺序
                if state[pod] == NOT_READY and dependencies_satisfied(pod):
                    state[pod] = READY
                    log(EV_READY, round_no, pod=pod)
                    publish(pod, round_no)
                    changed = True
                    progressed = True

        ready_order = [p for p in all_pods if state[p] == READY]
        if len(ready_order) == len(all_pods):
            return _result(True, events, ready_order, state, requirements, round_no)

        if not progressed:
            return _result(
                False,
                events,
                ready_order,
                state,
                requirements,
                round_no,
                published,
                owner_of,
                pods_of_service,
                svc_by_name,
                apply_parallel,
                apply_pnra,
            )


def _result(
    solvable: bool,
    events: list[dict],
    ready_order: list[str],
    state: dict[str, str],
    requirements: dict[str, set[tuple[str, str]]],
    rounds: int,
    published: Optional[set[tuple[str, str]]] = None,
    owner_of=None,
    pods_of_service: Optional[dict[str, list[str]]] = None,
    svc_by_name=None,
    apply_parallel: Optional[set[str]] = None,
    apply_pnra: Optional[set[str]] = None,
) -> dict:
    result = {
        "solvable": solvable,
        "events": events,
        "ready_order": ready_order,
        "summary": {
            "total_pods": len(state),
            "ready_pods": len(ready_order),
            "not_ready_pods": sum(1 for s in state.values() if s == NOT_READY),
            "pending_pods": sum(1 for s in state.values() if s == PENDING),
            "rounds": rounds,
            "events": len(events),
        },
        "stuck": None,
    }
    if solvable:
        return result

    stuck = []
    for pod, pod_state in state.items():
        if pod_state == READY:
            continue
        missing = sorted(
            f"{svc}/{peer}" for svc, peer in requirements[pod] if (svc, peer) not in published
        )
        if pod_state == PENDING:
            ordinal = int(pod.rsplit("-", 1)[1])
            sts = owner_of[pod]
            if sts.name in (apply_parallel or set()):
                reason = "pending_should_not_happen"
            else:
                predecessor = sts.pod_name(ordinal - 1)
                reason = (
                    "waiting_predecessor"
                    if ordinal > 0 and state.get(predecessor) != READY
                    else "blocked_without_missing_record"
                )
            stuck.append(
                {
                    "pod": pod,
                    "state": pod_state,
                    "reason": reason,
                    "waiting_for": (
                        [f"predecessor:{predecessor}"]
                        if reason == "waiting_predecessor"
                        else []
                    ),
                    "missing_dns": missing,
                }
            )
            continue

        # NotReady：逐条解释缺的记录为什么还没发布
        detail = []
        for svc_name, peer in sorted(requirements[pod]):
            if (svc_name, peer) in published:
                continue
            peer_state = state.get(peer, "Unknown")
            if peer_state == PENDING:
                hint = (
                    f"{peer} 尚未创建（其 StatefulSet 仍为 OrderedReady，"
                    "被前序 Pod 阻塞）"
                )
            elif not (
                svc_by_name[svc_name].publish_not_ready_addresses
                or svc_name in (apply_pnra or set())
            ):
                hint = f"{peer} 已创建但未就绪，且 Service {svc_name} 未开启 PNRA"
            else:
                hint = f"{peer} 状态 {peer_state}，记录仍不可用"
            detail.append({"record": f"{svc_name}/{peer}", "why": hint})
        stuck.append(
            {
                "pod": pod,
                "state": pod_state,
                "reason": "waiting_dns",
                "waiting_for": missing,
                "missing_dns": missing,
                "detail": detail,
            }
        )

    result["stuck"] = stuck
    result["reason"] = (
        "存在 Pod 的 DNS 依赖在当前改动集合下无法发布，形成冷启动死锁"
    )
    return result
