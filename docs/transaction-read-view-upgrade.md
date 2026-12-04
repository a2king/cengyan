# 事务读视图和后台维护升级

本次升级需要更新 **Storage 和 Compute**。先滚动更新所有 Storage，再滚动更新 Compute。未配置 JVM 开关时，节点沿用旧行为。Studio 新建集群时，会在初始配置中为 Storage 启用索引化事务维护。已有集群继续使用已保存的配置，可在三台 Storage 都升到支持索引维护的版本后启用。

| JVM 参数 | 启用位置 | 行为 |
| --- | --- | --- |
| `-Dcengyan.transaction_read_views=true` | Compute。Storage 也可启用，用于后台恢复中的图读取 | 通用查询在各协调分片固定事务决定，按实际遇到的事务 ID 批量点读。PR1 的定向路径继续使用。|
| `-Dcengyan.indexed_transaction_maintenance=true` | Storage。Compute 也可启用，用于索引构建等 DDL 事务检查 | 分片 Leader 增量补齐旧事务的待办索引。每轮处理已发现的未完成事务和已到期的回收项。 |
| `-Dcengyan.transaction_terminal_archive=true` | Storage，依赖待办索引 | 历史版本回收完成后，把终态摘要移到 `__tx_terminal/`，保留事务 ID、内容摘要和决定，用于识别重复请求。延后打开时也会分批发现旧终态摘要。 |

## 启用顺序

1. 保持开关关闭，更新全部 Storage，逐节点确认副本就绪。新版 Storage 的事务写入会在同一批次维护待办索引。所有 Storage 都运行新版后再启用后台索引，确保回填期间新增事务也维护索引。
2. 更新 Compute。先在一个 Compute 启用读视图，用通用图查询对比结果、延迟和监控，再逐个启用。通用读视图每个协调分片建立一次快照，快照受请求期限约束。分片切主导致该查询需要的视图不可用时，客户端应重试整条查询。
3. 在 Storage 启用后台索引。历史记录按分片持续回填，每轮最多 8 页、每页最多 256 条，断点持久化。已索引的待办从首轮开始处理，未被回填发现的旧事务随后进入待办。稳态每轮每分片最多查看 128 条未完成事务和 128 条到期回收候选。原有的版本保留期与读保护期继续生效。
4. 在新版集群运行稳定后，按需启用终态归档。归档会把事务终态移出旧版使用的键空间。需要保留旧版二进制的回退能力时，保持归档关闭。关闭开关可以停止继续归档，已归档记录仍由新版读取。

使用部署脚本时，按进程把参数加到 `bin/java.env` 的 `STORAGE_JAVA_OPTS` 或 `COMPUTE_JAVA_OPTS`，保留原有 JVM 参数。查询最大期限应在各 Storage 的 `version_read_protection_ms` 以内。

已有的 Studio 托管集群在「集群管理 → 配置 → 存储节点」中修改。选中「所有存储节点（角色默认）」，把开关追加到 `JAVA_OPTS`。单独设置过 `JAVA_OPTS` 的节点也要修改各自的值。保存后逐个滚动重启 Storage。Studio 下发的节点文件位于 `/opt/cengyan/nodes/<节点ID>/node.env`，在 Studio 保存配置可让修改在后续部署中持续生效。

回退读视图或待办索引时，可先关相应开关并保留新版二进制。归档启用前，如果曾降级到旧 Storage 并继续写入，下次升回新版后应将 Storage 和启用了待办索引的 Compute 都改用更大的 `-Dcengyan.transaction_index_epoch`（默认 `1`），例如 `-Dcengyan.transaction_index_epoch=2`。旧 Storage 没有维护新增事务的待办索引，新的回填批次会从头补齐这段数据。

## 验收指标

| 位置 | 指标 | 预期 |
| --- | --- | --- |
| Compute `ops.metrics.transactionReadPaths` | `pinnedViews`、`pinnedDecisionReads` | 通用查询增加固定视图计数。遇到尚未物化的版本时产生决定点读。 |
| Compute `ops.metrics.transactionReadPaths` | `fullViewScanPages` | 对已启用新视图的查询，历史事务全扫页数保持不变。 |
| Storage `ops.metrics` | `indexedTransactionMaintenance`、`transactionIndexPages`、`legacyTransactionRecoveryPages` | 启用后待办索引页数增长，旧恢复全扫页数停止增长。 |

上线对比分别测空闲和持续更新时的同一条通用查询，记录 P50、P95、错误率和写入吞吐。回收会产生 RocksDB 删除标记，磁盘空间由后续压实逐步回收。

## PR 4 定时回收与管理命令

启用 `cengyan.indexed_transaction_maintenance` 后，未完成事务恢复继续使用 `transaction_recovery_interval_ms`。历史索引补建与版本回收使用独立的调度，已索引的到期项可以直接回收。

| Storage 配置 | 默认值 | 作用 |
| --- | --- | --- |
| `transaction_reclaim_interval_ms` | 沿用恢复间隔，通常 60 秒 | 两轮自动回收之间的等待时间 |
| `transaction_reclaim_batch_size` | 128 | 一轮每分片最多尝试的到期项数，范围 1 到 128 |
| `transaction_reclaim_budget_ms` | 8000 | 到达时间预算后停止发起下一个回收项或回填页，在处理的事务可以收尾 |

Storage 发现数据请求或写入排队，或者磁盘繁忙达到 65% 时，将回收批次缩到四分之一，最少 1 条。历史回填同时缩到每分片 1 页。限流依据来自 Storage 请求队列和本机磁盘采样。

更新全部 Storage、启用索引维护并更新 Compute 后，管理员可以从 GQL 工作台逐条执行以下命令。分片编号从 0 开始。

```gql
CALL cengyan.txReclaim('企业关系', 0)
CALL cengyan.txReclaim('企业关系')
CALL cengyan.txReclaimStatus('任务 ID')
```

集群保留一个最新任务，重复触发同一活动范围会返回原任务。任务状态为 `PARTIAL` 时，可以查看是否还有候选项、延期和失败。自动调度继续处理剩余待办。手动命令沿用定时回收的版本保留期、读保护期和限流。

Studio 运维页的节点表显示已采样 Leader 分片中最老到期项的逾期时间。也可读取 Storage 的 `ops.metrics.transactionMaintenance`，对比 `oldestDueLagMs`、`reclaimCompleted`、`reclaimDeferred`、`reclaimFailed`、`throttledShardPasses`。
