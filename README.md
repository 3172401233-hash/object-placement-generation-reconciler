# object-placement-generation-reconciler

对象存储并发修复的**放置代次协调器与确定性模拟器**。它用纯 Python 标准库建模
“节点失联 → 旧修复方案迁移中 → 成员恢复 → 故障域重平衡发布新代次 → 旧写入滞留 /
双权威声明”的竞态，并验证单一权威代次、已确认写入不丢、故障域冗余不下降、旧代次
不可提交、维护窗口和资源/SLO 上限。

> 本仓库不连接真实对象存储、不调用节点管理命令。所有节点、副本、元数据 epoch、
> 迁移字节和客户端延迟均为内存中的确定性模拟；核心状态机和 fencing 规则可直接作为
> 生产协调器的设计与测试基线。

## 运行

```bash
# 全量测试（23 个 unittest，零第三方依赖）
./run_tests.sh

# 中文文本演示默认事故剧情
PYTHONPATH=. python3 -m placement_generation.cli demo

# 机器可读完整报告
PYTHONPATH=. python3 -m placement_generation.cli demo --format json --out /tmp/report.json

# 验收命令：成功退出码 0，失败退出码 1
PYTHONPATH=. python3 -m placement_generation.cli acceptance
```

Python 3.8+ 即可运行；当前开发环境使用 Python 3.14 验证。

## 快速 API

```python
from placement_generation import ResourceLimits, build_narrative_scenario

limits = ResourceLimits(
    maintenance_window_seconds=90,
    migration_bandwidth_limit_bps=12 * 1024 * 1024,
    max_active_tasks=8,
    metadata_memory_bytes=16 * 1024 * 1024,
    replica_factor=3,
    min_failure_domains=3,
    failure_domain_level="rack",
    throughput_floor_ratio=0.80,
    read_p99_max_ratio=1.15,
)

report = build_narrative_scenario(limits).run()
print(report.success, report.status)
print(report.slo)
print(report.invariants)
```

默认剧情的确定性结果为 `COMPLETED / success=True`：4 个调度 tick 完成，迁移
45 MiB，旧代次提交被 fence 拒绝 1 次，退役 12 个旧副本；吞吐比例约 `0.91`，
读 P99 比值约 `1.09`，均满足 `>=0.80` 与 `<=1.15`。

## 事故模型

默认场景包含 6 个节点，分布在 3 个 rack（每个 rack 2 个节点），副本因子为 3：

- `G0`：初始三 rack 放置 `n1/n3/n5` 或 `n2/n4/n6`。
- `n3` 失联后，`JOB-R1` 生成并发布 `G1`，把受影响副本改放到同 rack 的替代节点；
  部分旧迁移仍在 `COPYING`，一个旧副本已完成传输但等待提交。
- `n3` 恢复后，`JOB-R2` 生成 rack 重平衡方案 `G2`，并以更大的 metadata epoch
  原子切换元数据到 `n2/n4/n6`、`n2/n4/n5` 等新节点组。
- 一个已确认的 `report.pdf#v2` 写入仍被旧客户端路由到 `G1` 集合 `n1/n4/n5`；
  `G2` 不持有该版本的权威记录。
- `data.bin#v1` 同时存在 `G1=[n1,n4,n5]` 与 `G2=[n2,n4,n6]` 两份权威声明，
  但内容摘要相同。

协调器不会简单“以新代次覆盖旧状态”，而是先清点所有已验证副本，再把旧集合中的
已确认数据迁入当前 `G2` 目标组。

## 核心规则

- **一个对象版本一个权威代次**：`MetadataStore` 维护单调 epoch 和当前
  `generation_id`；每个对象版本只有一条最终 `AuthorityRecord`，报告逐项校验。
- **旧代次提交 fence**：发布 `G2` 后 epoch 递增；携带旧 `fence_epoch` 的
  `READY` 旧任务提交会抛出/记录 `FenceViolation`，任务标记 `REJECTED`。旧任务
  不能在新元数据发布后把副本提交为权威。
- **已确认写入不丢失**：所有 `acknowledged_write=True` 的版本按 digest 清点；
  滞留旧集合的副本被选为源，缺失的当前目标通过统一任务补齐。相同 digest 的旧副本
  可被新代次复用；不同 digest 的真实内容分叉会保留为独立 recovered version，
  绝不静默覆盖。
- **先增后删与冗余门**：删除旧副本前调用 `deletion_is_safe()`，确认剩余耐久副本数
  和故障域数仍达到下限；目标选点强制 rack/host/zone 隔离、在线状态和容量水位。
- **并发去重与统一调度**：所有新修复任务进入同一调度器，按确认写入/冗余/普通迁移
  排序；按 `(uid, target_node)` 复用已有当前代次任务，限制全局活跃任务、单源活跃
  任务和每 tick 带宽。
- **固定资源上限**：`migration_bandwidth_limit_bps`、`max_active_tasks`、
  `metadata_memory_bytes`、`maintenance_window_seconds` 均为硬配置；报告记录峰值
  和逐项 budget check。窗口不足时返回 `WINDOW_EXCEEDED` 失败报告，而不是输出不安全
  的“完成”。
- **业务 SLO 闭环**：`SLOThrottler` 用吞吐保底预算推导每 tick 迁移字节上限；
  `WorkloadMonitor` 记录前台完成量和确定性读延迟样本，计算吞吐比例与 P99 比值。
  若近期 P99 接近阈值，节流因子自动下降。

## 代码结构

- `placement_generation/models.py` — 节点、副本、对象版本、代次、任务、权威记录和预算。
- `placement_generation/errors.py` — fence、冗余、容量、元数据预算等类型化错误。
- `placement_generation/metadata.py` — 单调 epoch、代次发布、fence 校验、CAS 权威记录和内存记账。
- `placement_generation/topology.py` — 故障域选点、目标校验、冗余状态和删除安全门。
- `placement_generation/slo.py` — 确定性随机工作负载、P99 统计和带宽/任务联合节流。
- `placement_generation/reconciler.py` — 冲突清点、旧任务栅栏、统一计划、tick 调度、权威发布、退役和报告。
- `placement_generation/scenario.py` — 可重复的中文事故剧情与默认验收场景。
- `placement_generation/cli.py` — `demo` / `acceptance` 命令和文本/JSON 输出。
- `tests/` — 23 个 `unittest` 测试，覆盖默认剧情、12 个随机种子、fence、CAS、
  拓扑、删除门、窗口、任务上限、元数据内存、内容冲突和 CLI 子进程。

更详细的状态机、时序和生产映射见 [DESIGN.md](DESIGN.md)。

## 测试覆盖

```bash
./run_tests.sh
```

关键测试包括：

- `tests/test_narrative_acceptance.py`：默认事故端到端成功、5 个版本的最终 `G2`
  放置、旧写入恢复、双权威合并、旧提交拒绝、旧在途任务取消、预算/SLO 和多种子复现。
- `tests/test_fencing_topology.py`：epoch fence、权威 CAS、元数据内存硬上限、
  故障域隔离、离线/未知节点、删除冗余门。
- `tests/test_budget_slo_cli.py`：1 tick 窗口失败、2 并发任务上限、吞吐保底节流、
  空闲工作负载、CLI JSON 和 `acceptance` 子进程。
- `tests/test_content_conflict.py`：同一版本出现两种已确认内容时，两份数据都保留并
  分别获得唯一权威代次。
