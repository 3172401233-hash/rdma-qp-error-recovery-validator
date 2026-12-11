# RDMA QP Error Recovery Validator

这是一个零第三方依赖的 RDMA QP 错误恢复参考实现与确定性验收套件。它把题面中的链路抖动、QP 错误恢复、MR 重新注册、lkey/rkey 复用、迟到 completion、wr_id 复用、SQ/RQ 水位分叉和远端重复写建成可执行状态机，并用同一套事件剧本证明安全恢复路径不会出现跨租户访问、重复完成、静默丢写或队列错位。

项目不打开真实 `/dev/infiniband*`、不加载 `libibverbs`、不发送真实 RoCE 报文，也不依赖 root、网卡或网络。所有 QP、CQ、WR、MR、key、completion、远端写入账本和队列水位都是进程内显式对象。Python 3.10+ 可运行；当前环境使用 Python 3.14 验证。

## 一键验证

```bash
bash run_checks.sh
```

该脚本依次执行：

1. `python3 -m compileall -q rdma_qp_recovery_validator tests`
2. `python3 -m unittest discover -s tests -v`：当前 19 个测试全部通过。
3. 完整确定性验收并写入 `artifacts/acceptance-report.json`：当前 13/13 项检查通过。
4. 1000 次、8 线程真实进程内守卫探针并写入 `artifacts/benchmark.json`。

也可以单独运行：

```bash
python3 -m unittest discover -s tests -v
python3 -m rdma_qp_recovery_validator acceptance --seed 81724 --json artifacts/acceptance-report.json
python3 validate.py acceptance --seed 81724 --quick
python3 -m rdma_qp_recovery_validator demo
python3 -m rdma_qp_recovery_validator benchmark --operations 1000 --workers 8 --json artifacts/benchmark.json
```

验收命令在所有正确性和 SLO 门禁通过时退出码为 0，否则为 1。

## 事故剧本

默认种子 `81724` 使用虚拟时间线复现题面事故：

- `conn-a` / `qp-a` 属于 `tenant-a`，初始 QP 代次为 0，使用 `mr-a-src` 的 lkey `0x1000` 和 `mr-a-dst` 的 rkey `0x2000`。
- `op-a-dup-reset` 使用原始 `user_wr_id=42`，在 QP 重置前完成第一次 CQE；重置后同一 raw wr_id 又被新一代请求复用，旧 QP 的迟到 CQE 进入新 worker `worker-a-2` 的 `cq-a-2`。
- `op-a-late-cqe` 和 `op-a-ambiguous-applied` 的写入已经到达远端账本，但 CQE 延迟到重建后才出现。
- `op-a-stale-cross` 和 `op-a-missing-retry` 是重置时仍未裁决的旧工作请求。
- `tenant-a` 旧 MR 在 `t=0.25s` 注销；`tenant-b` 在 `t=0.30s` 注册 `mr-b-reused`，分配器把刚回收的 `0x1000/0x2000` 复用给新租户。
- 旧 `MemoryRef` 随后尝试写旧 rkey、读旧 lkey，并尝试执行被 fence 的旧 WR；所有访问都在版本/租户绑定层被拒绝，`tenant-b` 内存保持不变。
- `tenant-a` 在 `t=0.40s` 以 version 2 和新 key（`0x1100/0x2100`）重新注册同一逻辑 MR；`t=0.50s` 迁移到 QP generation 1、新 QPN、新 worker/CQ 和 `path-migrated-2`。
- 两个旧代次 CQE 在 `t=0.60s/0.65s` 进入新 CQ，均被代次围栏隔离到 quarantine，不能完成任何新 WR。
- `t=0.80s` 恢复协调器查询远端幂等账本：两个已应用操作按 peer ledger 对账为 `RECONCILED`；两个未应用操作使用相同稳定 `operation_id` 和新 MR 绑定重试一次并完成。旧 WR 被显式标记为 `SUPERSEDED`。
- `t=0.90s` 后新一代流量继续，其中新请求再次使用 raw `user_wr_id=42`，但内部 `wr_uid`、QP generation 和绑定均不同。
- `conn-b`（复用 key 的 `tenant-b` 自身连接）在故障窗口内完成 7 次写入；`conn-c`（`tenant-c` 未受影响连接）完成 12 次写入。
- `conn-dead` 发生不可恢复 QP 错误，在 `t=1.80s` 被明确终止，耗时 `1.70s`；终止后的迟到 CQE 被拒绝，之后向该连接 post WR 也返回 `connection_terminated`。

同一剧本还运行 `LegacyRdmaReplay` 无围栏旧语义负面对照。它确定性复现：跨租户写 2 次、跨租户读 1 次、旧 CQE 完成新 raw wr_id 请求 2 次、重复远端写 1 次、重复 completion 1 次、静默丢写 1 次、SQ/RQ 游标分叉 1 次、失败连接继续消费旧 CQE 1 次。安全路径的 invariant 问题数为 0。

## 核心协议

### 四重身份绑定

每个 WR 在 post 时冻结一个不可变绑定：

```text
(connection_id, qp_id, qp_generation, local_qpn,
 remote_identity.node_id/tenant/endpoint/address,
 source MemoryRef, destination MemoryRef,
 sequence, internal wr_uid, stable operation_id)
```

`MemoryRef` 不只保存数字 key，还保存 `(endpoint, tenant_id, mr_id, version, lkey, rkey, mr_iova, interval)`。因此：

- QP 代次变化后，旧 CQE 的 `qp_generation` 不等于当前代次，直接进入 quarantine。
- 相同 raw `user_wr_id` 不再是关联键；安全关联使用内部唯一 `wr_uid` 加代次。
- key 被另一租户复用后，旧 `(tenant, mr_id, version)` 与当前 key owner 不匹配，抛出 `lkey/rkey_reused_cross_tenant`。
- MR 版本过期、key 不匹配、读写权限不足或 IOVA 区间越界都会 fail-closed。

### 完成围栏与去重

`SafeRdmaGuard.handle_completion()` 的处理顺序是：

1. 按内部 `wr_uid` 查找 WR；找不到则隔离 CQE。
2. 校验 CQE 的 QP 代次同时等于 WR 绑定代次和连接当前代次。
3. 已终止连接不再消费 CQE。
4. 已终态 WR 收到第二个 CQE 时计为 `duplicate_completion` 并隔离。
5. 只有合法且未完成的 CQE 才能把 WR 和逻辑操作推进到 `COMPLETED/FAILED`。

被拒绝的旧 CQE 保存在有界 `BoundedRing` quarantine 中，同时审计事件记录原始路由 CQ、新 worker、两代 QP 和 raw wr_id。

### 恢复顺序与 exactly-once

`RecoveryCoordinator` 执行的安全顺序为：

1. `begin_recovery()`：进入 `RECOVERING`，先排空旧 CQ，再 fence 旧 SQ/RQ 槽位和所有未终态旧 WR，释放 MR 引用。
2. 注销旧 MR 版本；若其他租户回收 key，注册表仍保留旧版本/key owner 证据。
3. 以新版本和新 key 重新注册同一逻辑 MR；保留应用缓冲区内容。
4. `rebuild_qp()`：单调递增 QP generation，分配新 QPN，可切换 worker/CQ/path 和远端 QPN/身份，完成迁移握手模型。
5. `reconcile_operation()`：查询响应端 `WriteDedupLedger` 中的稳定 `operation_id`。
   - 已有相同 digest 的回执：旧操作标记 `RECONCILED`，不重试、不重复写。
   - 无回执：用同一 `operation_id`、同一 payload 和新 QP/MR 绑定创建重试 WR；旧 attempt 标记 `SUPERSEDED`。
6. 重试写入经过幂等账本：即使对账响应丢失导致再次调用，同一 `(connection_id, operation_id)` 也只允许一次内存变更，重复调用返回原 receipt。
7. `finish_recovery()` 检查恢复耗时；不可恢复连接调用 `terminate_connection()`，所有未完成 WR 明确失败，后续 post/CQE 均被拒绝。

这保证重建前后每个逻辑操作至多一个终态 completion 和一次远端内存应用；缺失结果通过对账/重试补齐，不会静默丢写。

### 队列对齐

- `SendQueueLedger` 使用连接级单调 `sequence`，记录每个 WR 的代次和状态、已完成序列和被 fence 的代次。
- `ReceiveQueueLedger` 记录 RQ buffer slot、代次和 `POSTED/CONSUMED/FENCED` 状态。
- 恢复时旧代次槽位统一 fence；新 QP 上重新 post RQ buffer。
- `invariants.validate_guard()` 检查残留 `FENCED` WR、旧代次活动槽、未知 completion sequence、未排空 CQ、重复 completion ID 和所有资源预算。

### 内存硬上限

所有长生命周期状态都由 `BoundedRegistry` 或 `CompletionQueue` 实施 entry 数和估算字节数双重上限；活动表不会静默淘汰，超限抛出 `LimitExceeded` 或 `CompletionQueueOverflow`。审计/隔离/去重证据使用有界 ring，淘汰最旧记录但保留计数。

默认剧本最终内存快照：

| 结构 | 默认上限 | 剧本使用 |
| --- | ---: | ---: |
| QP/连接会话 | 256 条 / 4 MiB | 4 条 / 3,288 B |
| Work Request | 8,192 条 / 16 MiB | 32 条 / 29,130 B |
| 逻辑操作账本 | 8,192 条 / 8 MiB | 30 条 / 10,305 B |
| CQ 聚合 CQE | 16,384 条 / 8 MiB；每 CQ 256 条 / 512 KiB | 最终 0；5 个 CQ 均在预算内 |
| 本地内存注册表 | 512 条 / 32 MiB | 4 条 / 14,463 B（含 MR backing 估算） |
| 远端内存注册表 | 512 条 / 32 MiB | 4 条 / 14,467 B（含 MR backing 估算） |
| 远端写幂等账本 | 8,192 条 / 8 MiB | 29 条 / 10,849 B |
| Completion quarantine | 4,096 条 / 4 MiB | 3 条 / 1,275 B |
| Audit ring | 20,000 条 / 8 MiB | 116 条 / 48,166 B |

`artifacts/benchmark.json` 的 1000 次真实线程探针同时验证 1000 个 WR 仍在工作请求预算内，`invariant_ok=true`、`memory_within_budget=true`。

## SLO 结果

固定种子 `81724` 的确定性延迟模型使用 12,000 个样本和同一随机序列比较基线 RDMA 路径与围栏/账本路径：

- 恢复窗口：`conn-a` 从 `t=0.10s` 到 `t=1.37s`，耗时 `1.27s`；`conn-dead` 终止耗时 `1.70s`，均不超过 `2s`。
- 吞吐比：`0.9471`，门禁 `>= 0.80`。
- P99 延迟比：`1.0141`，即增加约 `1.41%`，门禁 `<= 1.15`。
- 未受影响的 `conn-b`/`conn-c` 共 19 次写入全部成功，时间点跨越整个故障窗口。

`benchmark` 命令运行真实线程守卫路径，但共享主机调度会影响绝对 RPS/P99；它只作为并发和预算冒烟。稳定门禁由固定种子模型和 unittest 裁决，避免 CI 共享机器噪声导致假失败。最近一次 1000 operations / 8 workers 冒烟为 1000 成功、0 失败、约 `7,212 ops/s`、P99 `14.17 ms`；该数字是进程内状态机探针，不是真实网卡吞吐。

## Python API

```python
from rdma_qp_recovery_validator import (
    SafeRdmaGuard,
    RecoveryCoordinator,
    Limits,
    RemoteIdentity,
    run_acceptance,
)

report = run_acceptance(seed=81724)
assert report["success"]
assert all(check["passed"] for check in report["checks"])

guard = SafeRdmaGuard(Limits())
remote = RemoteIdentity("node-b", "tenant-a", "qp-a-remote", "10.0.0.11:4791")
src = guard.local_memory.register("tenant-a", "mr-src", 4096)
dst = guard.remote_memory.register("tenant-a", "mr-dst", 4096)
guard.create_connection(
    "conn-a",
    tenant_id="tenant-a",
    local_node_id="node-a",
    local_worker_id="worker-a-1",
    local_cq_id="cq-a-1",
    remote_identity=remote,
)
wr = guard.post_write(
    "conn-a",
    b"EXACTLY_16_BYTES",
    operation_id="op-1",
    user_wr_id=42,
    source=src.ref(src.iova, 16),
    destination=dst.ref(dst.iova, 16),
)
decision = guard.complete_write_trip(wr.wr_uid)
assert decision.accepted
```

完整事故编排见 `rdma_qp_recovery_validator/scenario.py`，可复用恢复流程见 `rdma_qp_recovery_validator/recovery.py`。

## 目录结构

```text
rdma_qp_recovery_validator/
  models.py        # QP/WR/CQE/MR/identity/Limits/错误码
  bounded.py       # BoundedRegistry、BoundedRing、对象字节估算
  clock.py         # 虚拟时钟与 wall-clock
  memory.py        # 租户 MR 注册表、key 回收、绑定校验、写幂等账本
  queues.py        # CQ、SQ/RQ 水位和连接会话
  guard.py        # 线程安全守卫：post/execute/CQE 分发/fence/terminate/retry
  recovery.py      # 两阶段恢复、peer 对账和一次重试协调器
  invariants.py    # 全局不变量与内存预算校验
  legacy.py        # 无围栏旧语义事故复现
  performance.py   # 固定种子 SLO 模型和真实线程探针
  scenario.py      # 默认复合剧本、13 项验收和 JSON 报告
  cli.py           # acceptance / demo / benchmark
  __main__.py      # python -m 入口
tests/
  factories.py
  test_bounded_and_memory.py
  test_completion_fencing.py
  test_recovery_scenario.py
  test_performance_and_cli.py
run_checks.sh
pyproject.toml
artifacts/
  acceptance-report.json
  benchmark.json
  run-checks.log
```

## 需求映射

| 题面要求 | 实现位置 | 回归证据 |
| --- | --- | --- |
| QP 操作绑定有效 QP 代次、远端身份和 MR 注册版本 | `models.QpGeneration/MemoryRef`、`guard.post_write/rebuild_qp` | `test_stale_cqe_entering_new_worker...`、验收第 3/4 项 |
| 旧 completion 不能释放或完成新请求 | `guard.handle_completion`、`queues.CompletionQueue`、quarantine | `test_stale_cqe...`、`test_duplicate_cqe...`、验收第 3 项 |
| lkey/rkey 复用不能跨租户访问 | `memory.MemoryRegistry.validate_ref/perform_*` | `test_recycled_key_is_tenant_and_version_fenced`、验收第 4 项 |
| 一个请求在 QP 重置前后各完成一次不能重复完成 | 内部 `wr_uid`、终态去重、`LogicalOperation.completion_count` | `test_duplicate_cqe_for_terminal_wr...`、验收第 2/3 项 |
| SQ/RQ 对已完成工作认识一致、不队列错位 | `queues.SendQueueLedger/ReceiveQueueLedger`、`invariants.validate_guard` | `test_default_acceptance...`、验收第 6 项 |
| 远端不能收到重复写、不能静默丢写 | `memory.WriteDedupLedger`、`RecoveryCoordinator.reconcile_and_retry` | `test_write_ledger...`、`test_applied_before_reset...`、`test_missing_outcome...` |
| 失败连接明确终止而不是继续消费旧工作 | `guard.terminate_connection`、终止后 CQE/post 拒绝 | `test_terminated_connection...`、验收第 7 项 |
| 恢复不超过 2 秒 | 虚拟时间线、`Limits.recovery_deadline_s`、`finish_recovery` | 验收第 8 项、`test_rebuild_after_deadline...` |
| 吞吐不低于基线 80%、P99 增加不超过 15% | `performance.evaluate_slo` | `test_deterministic_slo_model...`、验收第 11 项 |
| QP、WR、CQ、内存注册表有真实上限 | `BoundedRegistry`、`CompletionQueue`、`Limits` | `test_registry...`、`test_memory_registry...`、`test_completion_queue...`、验收第 10 项 |
| 未受影响连接持续传输 | `scenario.run_acceptance` 中 `conn-b/conn-c` | 验收第 9 项、并发探针测试 |
| 事故类别可重复复现并对照旧实现 | `legacy.LegacyRdmaReplay` | `test_legacy_replay_reproduces_all_symptoms`、验收第 12 项 |

## 模型边界

这是 RDMA 恢复协议的可执行参考模型和验收器，不是完整 RDMA 驱动、verbs 库或硬件仿真器。它验证的是身份绑定、代次围栏、完成关联、内存注册版本、幂等恢复、队列水位、资源预算和 SLO 裁决；真实网卡的 CQE 格式、PCIe/内核队列、RoCE 重传、硬件原子性和线上延迟不在本仓库范围内。幂等写在真实部署中需要由稳定操作 ID、应用层/控制内存去重表或等价事务协议提供，本仓库把该协议边界显式建模为 `WriteDedupLedger`。
