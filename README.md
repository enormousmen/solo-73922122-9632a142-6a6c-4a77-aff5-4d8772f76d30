# StatefulSet 冷启动 DNS 推演器

FastAPI 服务，推演 **StatefulSet + Headless Service** 在 Pod 冷启动时的
DNS 发布/解析过程，并求出**改动对象最少**的解锁方案。

## 1. 背景与建模规则

StatefulSet 的 Pod 冷启动时可能卡在「等待同伴的 DNS 记录」。本服务按
Kubernetes 真实语义建模：

1. **创建顺序**
   - `OrderedReady`：序号 `i-1` 的 Pod 就绪后才创建 Pod `i`，每轮最多创建一个；
   - `Parallel`：所有未创建的 Pod 同一轮批量创建。
2. **DNS 发布时机**
   - Pod **创建之后**才成为 Headless Service 后端，才有记录可发布；
   - 已就绪 Pod 的记录始终发布；
   - 未就绪 Pod 的记录仅在 Service 开启
     `publishNotReadyAddresses`（下文简称 **PNRA**）时发布。
3. **就绪条件**：Pod 声明的每条 DNS 依赖 `(service, peer-pod)` 都能解析，
   Pod 才 Ready；同轮内就绪级联传播（固定点迭代）。
4. 允许的改动只有两类（受 `allowParallel` / `allowPublishNotReady` 白名单约束）：
   - 把指定 StatefulSet 改为 `Parallel`；
   - 给指定 Service 开启 PNRA。
5. 硬性上限：Pod 总数 **≤ 24**，可改对象 **≤ 12**（超限或引用非法返回 422）。

求解器先把 Pod 按依赖关系划成**连通分量**，再逐分量枚举其白名单子集
（分量内仍按改动数从小到大、并列时按 `(改动类型, 对象名)` 字典序），
最后合并各分量决定并整场推演一次生成轨迹。可改对象 ≤ 12，单分量最坏
2^12 = 4096 次推演；但多组互相独立的服务合表试算时，枚举规模随分量
**相乘式下降**——例如 6 对单副本 StatefulSet（每组 2 个 Service 候选）
只需 `6×2 + 1 = 13` 次推演（上限 32 次），而旧的全集枚举需要 1873 次。

### 分组规则（无向图，节点为 Pod）

1. **OrderedReady 前序边**：同一 StatefulSet 的 Pod `i-1` 与 `i` 相连，
   前序未就绪会阻塞后续创建，属于同一冷启动问题；
2. **DNS 依赖边**：Pod 与其 `requires` 中的每个同伴 Pod 相连。

因此跨组 DNS 依赖会把相关 Pod 自然并入同一分量统一考虑；每个可改对象
（StatefulSet 或 Headless Service）只归属一个分量，多条等待链共用同一
可改对象时只会对它做一个决定、只算一次改动。分量间不存在任何依赖路径，
候选集合互不相交，可解性相互独立，故全局最小改动数 = 各分量最小改动数
之和。局部试算在**隔离子场景**上进行，避免其他分量的死锁误伤本组判定。

### 推演计数（`simulation_count`）

- 每个分量的每次局部试算都计入；
- 多分量无解时，额外按“所有允许项全开”整场推演一次核对卡点；
- 有解时合并各分量决定后，整场推演一次生成最终轨迹（单分量时复用最后
  一次局部试算，不重复计数）。

返回的事件、轮次与卡点与 `/api/simulate` 完全一致：有解时按选中的改动
集合核对，无解时按所有允许项全开核对。

## 2. 项目结构

```
.
├── app/
│   ├── main.py        # FastAPI 路由 + 4 个内置示例场景
│   ├── models.py      # Pydantic 模型与全部输入校验
│   ├── simulator.py   # 冷启动推演引擎（创建→发布→就绪级联）
│   └── solver.py      # 最小改动枚举求解器
├── tests/test_api.py  # 自测（TestClient + 引擎不变量 + 分组语义）
├── examples/          # curl 样例请求体（含 6 对独立服务合表场景）
├── Dockerfile
├── docker-compose.yml
└── requirements.txt
```

## 3. 用 Docker Compose 启动

```bash
docker compose up --build
# 服务监听 http://localhost:8000
# 交互式文档：http://localhost:8000/docs
```

无 Docker 时本地运行：

```bash
python3 -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt
uvicorn app.main:app --host 0.0.0.0 --port 8000
```

## 4. API

| 方法 | 路径 | 说明 |
|---|---|---|
| GET | `/health` | 健康检查 |
| GET | `/docs` | Swagger UI |
| GET | `/api/scenarios` | 内置示例列表 |
| GET | `/api/scenarios/{name}` | 取示例请求体 |
| POST | `/api/solve` | 求最小改动方案（无解时返回卡住详情） |
| POST | `/api/simulate` | 按显式改动集合手工推演一次 |

### 4.1 请求体结构（`/api/solve`）

```json
{
  "statefulsets": [
    {
      "name": "web",
      "replicas": 2,
      "policy": "OrderedReady",
      "pods": [
        {"ordinal": 0, "requires": [["web-hs", "web-1"]]},
        {"ordinal": 1, "requires": [["web-hs", "web-0"]]}
      ]
    }
  ],
  "services": [
    {"name": "web-hs", "selectorStatefulSet": "web",
     "publishNotReadyAddresses": false}
  ],
  "allowParallel": ["web"],
  "allowPublishNotReady": ["web-hs"]
}
```

- `pods[].requires`：该 Pod 就绪前必须查到的同伴记录，每项为
  `[Headless Service 名, 同伴 Pod 名]`，允许依赖自身（自依赖必然卡死）。
- `allowParallel` / `allowPublishNotReady`：白名单，名单外对象禁止改动。

### 4.2 curl 样例

```bash
# 求最小改动方案
curl -s -X POST http://localhost:8000/api/solve \
  -H 'Content-Type: application/json' \
  --data @examples/solve-ordered-mutual.json

# 手工指定改动（只给 b-hs 开 PNRA）
curl -s -X POST http://localhost:8000/api/simulate \
  -H 'Content-Type: application/json' \
  --data @examples/simulate-bhs-pnra.json

# 无解场景
curl -s -X POST http://localhost:8000/api/solve \
  -H 'Content-Type: application/json' \
  --data @examples/solve-unsolvable.json

# 6 对独立服务合表试算（13 次推演，上限 32）
curl -s -X POST http://localhost:8000/api/solve \
  -H 'Content-Type: application/json' \
  --data @examples/solve-six-pairs.json

# 手工只开一组的 PNRA：仅该组解锁，其余组不受影响
curl -s -X POST http://localhost:8000/api/simulate \
  -H 'Content-Type: application/json' \
  --data @examples/simulate-six-pairs-one-pnra.json
```

## 5. 响应解读

### 有解

```json
{
  "solvable": true,
  "minimum_changes": 2,
  "changes": [
    {"kind": "parallel", "target": "web",
     "description": "StatefulSet web：OrderedReady → Parallel"},
    {"kind": "pnra", "target": "web-hs",
     "description": "Service web-hs：开启 publishNotReadyAddresses"}
  ],
  "simulation_count": 4,
  "events": [
    {"seq": 1, "round": 1, "type": "create",  "pod": "web-0", "statefulset": "web"},
    {"seq": 2, "round": 1, "type": "publish", "service": "web-hs", "pod": "web-0",
     "pod_state": "NotReady", "via_pnra": true},
    {"seq": 3, "round": 1, "type": "create",  "pod": "web-1", "statefulset": "web"},
    {"seq": 4, "round": 1, "type": "publish", "service": "web-hs", "pod": "web-1",
     "pod_state": "NotReady", "via_pnra": true},
    {"seq": 5, "round": 1, "type": "ready",   "pod": "web-0"},
    {"seq": 6, "round": 1, "type": "ready",   "pod": "web-1"}
  ],
  "ready_order": ["web-0", "web-1"],
  "summary": {"total_pods": 2, "ready_pods": 2, "not_ready_pods": 0,
              "pending_pods": 0, "rounds": 1, "events": 6}
}
```

`events` 按全局 `seq` 给出**创建 → 发布 → 就绪**的完整顺序，`round` 为推演轮次。

### 无解（允许项全改仍无法解锁）

`stuck[]` 逐个列出卡住的 Pod、状态、在等什么以及为什么记录发不出来：

```json
{
  "solvable": false,
  "minimum_changes": null,
  "stuck": [
    {"pod": "web-0", "state": "NotReady", "reason": "waiting_dns",
     "waiting_for": ["web-hs/web-0"],
     "detail": [{"record": "web-hs/web-0",
                 "why": "web-0 已创建但未就绪，且 Service web-hs 未开启 PNRA"}]},
    {"pod": "web-1", "state": "Pending", "reason": "waiting_predecessor",
     "waiting_for": ["predecessor:web-0"]}
  ],
  "reason": "存在 Pod 的 DNS 依赖在当前改动集合下无法发布，形成冷启动死锁"
}
```

- `waiting_dns`：Pod 已创建，缺 DNS 记录；`detail.why` 区分「同伴尚未创建」
  与「同伴未就绪且 Service 未开 PNRA」。
- `waiting_predecessor`：OrderedReady 下前序 Pod 未就绪，本 Pod 尚未创建。

## 6. 自测

```bash
python -I tests/test_api.py
```

覆盖：五个内置场景、最小解/零改动/无解/字典序并列、24 Pod 与 12 对象边界、
非法引用与越权改动 422、Parallel 批量创建与同轮级联就绪、6 对独立服务的
分组枚举（推演 ≤ 32）与 solve/simulate 逐字段一致、跨组依赖合并与共享
对象只决一次，以及每条事件流的顺序不变量（发布前必先创建、就绪前必先
创建、记录只发布一次等）。

## 7. 内置示例场景

| 名称 | 说明 | 期望结果 |
|---|---|---|
| `ordered-mutual` | 双副本互相等对方 DNS | 2 项改动（Parallel + PNRA） |
| `acyclic-zero-change` | 单向依赖链 | 零改动，按序号依次就绪 |
| `unsolvable-self-lock` | 自依赖且无白名单 | 无解，输出卡住详情 |
| `lexicographic-tie` | 跨集循环，开任一 PNRA 都能解 | 1 项改动，字典序取 `a-hs` |
| `six-independent-pairs` | 6 对单副本 STS 组内互等，仅 12 个 Service 可改 | 6 项改动，13 次推演（≤32） |
