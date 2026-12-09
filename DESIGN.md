# 设计说明：Object Placement Generation Reconciler

## 1. 问题抽象

一次并发修复中存在三个时间相关状态：

1. **拓扑事件**：节点失联、成员恢复、故障域重平衡。
2. **两个修复代次**：`G1` 是失联后的失败修复方案，`G2` 是成员恢复后的重平衡方案。
3. **元数据切换与数据迁移不同步**：`G2` 已成为当前 metadata epoch，但 `G1` 的副本
   迁移和提交仍在进行；旧客户端还可能按旧路由写入 `G1` 副本集合。

危险结果有三类：

- 已确认写入只存在于即将被放弃的 `G1` 集合；
- 同一对象版本被 `G1/G2` 分别声明为权威；
- 旧代次任务在 `G2` 发布后仍提交副本，或并发迁移使故障域冗余继续下降。

本项目把上述过程做成可重复执行的离散事件模拟器，同时把决策逻辑实现为不依赖具体
存储的纯 Python 组件。

## 2. 核心身份与顺序

### 2.1 Placement Generation

`PlacementGeneration` 表示一个不可变放置方案：

- `generation_id`：如 `G1/G2`；
- `fence_epoch`：元数据发布时由 `MetadataStore` 分配的单调递增 epoch；
- `assignments`：对象版本到目标节点集合的显式映射；
- `placement_groups`：对象 key 到放置组目标集合的映射，用于恢复切换后新出现的版本；
- `published/current/published_tick`：发布状态。

元数据发布是一次 CAS 风格切换：

```text
reserve(generation.metadata_bytes())
epoch += 1
generation.fence_epoch = epoch
previous.current = False
current_generation_id = generation.id
generation_epochs[generation.id] = epoch
```

若元数据内存预算不足，发布在翻转指针前抛出 `MetadataBudgetExceeded`，不会产生
半发布代次。旧代次的完整索引可压缩，但 `generation_id -> epoch` 的 fence 墓碑保留。

### 2.2 Object Version 与 Replica Copy

`ObjectVersion` 的身份是 `(key, version_id)` 派生的 `uid`；`digest` 标识内容。
一个版本可以有多个 `ReplicaCopy`，每个副本记录所在节点、所属代次、校验状态、
确认状态和关联任务。

这里区分两个概念：

- **副本产生代次** `ReplicaCopy.generation_id`：数据最初由哪个方案复制；
- **权威放置代次** `ObjectVersion.authority_generation_id` /
  `AuthorityRecord.generation_id`：该版本当前被元数据承认的唯一放置代次。

旧代次产生的完好副本可以被当前代次复用；复用后该副本会在当前权威发布时标记为
`COMMITTED`，但它不会让旧代次重新成为权威。

## 3. 竞态解决流程

`ReconciliationOrchestrator.run()` 按以下顺序执行。

### 阶段 A：内容清点与冲突隔离

遍历所有对象版本的耐久副本并按 `digest` 分组：

- 只有一个 digest：设为 `canonical_digest`。
- 同一 `(key, version_id)` 出现多个不同 digest：不选择、不覆盖。每个 digest 被迁移到
  一个新的 recovered `ObjectVersion`，UID 带内容摘要后缀；原版本移除并计入
  `content_conflicts_preserved`。

相同 digest 的两份“权威版本”属于放置冲突，不进入内容分叉路径，而由代次 fence 和
权威发布合并。

### 阶段 B：Fence 旧任务

当前代次为 `MetadataStore.current_generation_id`（默认剧情是 `G2/epoch=3`）。

- 非当前代次的 `RepairJob` 标记为 `FENCED`。
- 旧代次 `READY` 且等待提交的任务立即执行一次 fence 检查；失败则任务 `REJECTED`，
  增加 `fence_rejections` 并写审计事件。默认剧情中的
  `T-R1-DATA-N4-COMMIT` 走这条路径。
- 旧代次 `QUEUED/COPYING` 任务取消，并释放其目标节点容量预留；不会提交。

已经在 `G2` 发布前完成的历史 `DONE` 任务是合法历史，不追溯拒绝；报告检查的是
reconciler 运行期间以及最终权威记录中是否存在旧代次。

### 阶段 C：生成统一修复计划

对每个版本按优先级排序：已确认写入 `100`，冲突 `90`，普通迁移 `10`。

目标节点选择顺序：

1. 当前代次显式 `assignment.target_nodes`；
2. 当前代次 `placement_groups[key]`；
3. 基于已有耐久副本偏好和最小利用率的 `select_placement()`。

所有候选目标必须满足：

- 节点存在且 `ONLINE`；
- 目标数不少于 `replica_factor`；
- 同一配置故障域（默认 rack）内不重复；
- 故障域数不少于 `min_failure_domains`；
- 容量不超过 `capacity_watermark`。

对每个缺失目标：

- 若已有同 digest 耐久副本，直接复用；
- 若已有当前代次、同 `(uid,target)` 的非终态迁移任务，直接采纳；
- 否则选择一个在线、同 digest 的源副本，创建统一 `MigrationTask`。

对所有不在目标集合中的旧耐久副本，创建 `RETIRE_OLD` 任务。退役任务只有在该对象
权威已发布后才执行，并通过 `deletion_is_safe()` 再检查删除后的副本数和域数。

### 阶段 D：有界 tick 调度

每个 tick：

1. 启动 `QUEUED` 传输任务，受 `max_active_tasks` 和
   `max_active_tasks_per_source` 限制。
2. `SLOThrottler.bandwidth_allowance(active_tasks)` 计算本 tick 带宽上限。
3. `_allocate_bandwidth()` 先做公平份额，再把剩余带宽按优先级分配给仍有剩余的任务。
4. 任务传满后生成/更新 `ReplicaCopy`，模拟校验通过；当前任务通过 fence 后标记
   `DONE` 且副本 `COMMITTED`。
5. 若一个版本的全部目标节点都有耐久副本，`_publish_authority()` 写唯一
   `AuthorityRecord`，更新版本权威代次。
6. 执行满足冗余门的退役任务。
7. `WorkloadMonitor.tick()` 记录前台吞吐和读延迟。
8. 更新最小冗余/故障域指标和 SLO 自适应节流因子。

循环最多运行 `window_ticks = maintenance_window_seconds / tick_seconds`。若仍有
非终态任务或未发布权威，报告为 `WINDOW_EXCEEDED` 且 `success=false`。

## 4. 红线如何被测试证明

| 要求 | 实现位置 | 验证 |
| --- | --- | --- |
| 每版本唯一权威放置代次 | `MetadataStore.put_authority`、`_publish_authority`、报告 `invariants.one_authoritative_generation_per_version` | `tests/test_narrative_acceptance.py::test_each_object_version_has_one_g2_authority` |
| 已确认写入不丢 | `ObjectVersion.acknowledged_write`、`_plan_unified_repair`、源副本选择 | `test_acknowledged_stale_write_is_recovered`、`test_content_conflict.py` |
| 旧代次新元数据后不能提交 | `MetadataStore.check_fence`、`_begin_fence_sweep` | `test_duplicate_authority_claims_merge_into_new_generation`、`test_publish_epoch_fences_old_generation` |
| 故障域冗余不下降 | `topology.validate_target_set`、`deletion_is_safe`、每 tick `_update_safety_metrics` | 默认报告 `redundancy_violations=0`、最小域数 3；拓扑/删除门测试 |
| 维护窗口 | `ResourceLimits.window_ticks`、`_run_loop` | `test_tight_window_returns_failed_report_not_exception` |
| 吞吐 ≥ 基线 80% | `slo.SLOThrottler`、`WorkloadMonitor` | 默认种子和 12 种子测试；`test_throttler_reserves_throughput_floor` |
| 读 P99 增幅 ≤ 15% | 确定性延迟模型与自适应 throttle | 默认报告比值约 1.09；多种子测试 |
| 迁移带宽上限 | `migration_bandwidth_limit_bps`、每 tick allocation | 每个 `tick_metrics.migration_bytes <= limit` |
| 副本任务数上限 | `max_active_tasks`、单源上限、启动闸门 | `test_small_task_cap_is_respected_and_still_completes`（峰值 2） |
| 元数据内存上限 | `MetadataStore._reserve` 和峰值统计 | `test_metadata_memory_cap_is_hard_at_publication`、CAS/内存测试 |

## 5. SLO 与预算公式

仿真使用离散 tick（默认 1 秒）。迁移服务成本单位为：

```text
migration_units =
    running_tasks * task_service_units
  + migrated_mib * migration_byte_service_units_per_mib
```

前台可用容量为：

```text
available_capacity =
    service_capacity_ops_per_tick - migration_units
```

调度器预先把迁移服务成本限制在吞吐保底预算内：

```text
throughput_budget_units =
    baseline_ops_per_tick * (1 - throughput_floor_ratio) * slo_safety_factor

bandwidth_allowance =
    min(
        migration_bandwidth_limit_bps * tick_seconds,
        (throughput_budget_units - active_tasks * task_service_units)
            / migration_byte_service_units_per_mib * MiB
    ) * adaptive_factor
```

默认参数下，即使 8 个任务并发且打满 12 MiB/tick 硬带宽，迁移成本约为
`8 + 12*0.25 = 11`，低于 `100 * 0.2 * 0.9 = 18` 的保守预算，因此前台容量仍高于
80% 基线。读延迟模型的附加开销最多约
`1.2 * bandwidth_utilization + 0.6 * task_utilization = 1.8 ms`，相对约
18.95 ms 的确定性基线 P99 留有低于 15% 的余量。

这是一个**可验证的容量/调度模型**，不是真实网络延迟测量；接入生产时应把
`WorkloadMonitor` 替换为真实客户端指标，并由控制器根据滚动 P99/吞吐反馈调整
`adaptive_factor`。

## 6. 确定性与可复现性

- 不使用墙钟、随机网络或真实线程；
- 随机数仅用于读延迟抖动，使用固定 LCG seed；
- 调度排序使用 `(priority, created_tick, task_id)`，选点使用
  `(utilization_ratio, node_id)`；
- `build_narrative_scenario()` 每次构造相同对象图；
- `test_deterministic_seeds_remain_safe` 用 12 个 workload seed 重放，安全结论不变。

## 7. 映射到真实系统

本仓库的决策层可以保留，执行层替换为真实适配器：

- `Node`/`ReplicaCopy` 来自节点心跳、Placement Manager 和副本校验报告；
- `MetadataStore` 对应 Etcd/Consul/ZooKeeper 或对象元数据服务中的 CAS 事务；
- `fence_epoch` 对应 metadata revision / lease epoch / Raft term；
- `MigrationTask` 对应复制任务队列，需要持久化和重试；
- `_allocate_bandwidth()` 对应令牌桶或 cgroup/TC 带宽限制；
- `AuthorityRecord` 提交应与副本 `checksum + quorum` 校验处于同一提交边界；
- 退役删除必须在目标权威提交并通过冗余门之后执行；
- 维护窗口应持久化 deadline，进程重启后重放 audit/journal 并继续同一代次 fence。

生产实现还应增加真实崩溃注入、持久化 journal、跨控制器 leader election 和
端到端混沌测试；当前模拟器已覆盖并发方案冲突、旧提交栅栏、写入恢复和资源约束的
核心决策路径。
