# Kafka 学习路线（Go 实践版）

目标：**会用 + 懂原理**。每个阶段都配「能跑的 Go 代码」和「能在本地验证现象的动手实验」，而不是只看文档。

```text
阶段一 基本用法（已完成）   →  阶段二 高级特性  →  阶段三 底层原理
生产者/消费者/消费组/分区      事务/幂等/rebalance/压缩   日志存储/ISR/controller/协调器
单节点 KRaft 足够             需要 3 broker 才能看副本    需要 3 broker + 直接读日志文件
```

环境约定：podman（macOS 上用 `podman machine start` 拉起虚拟机）+ `apache/kafka:3.9.1` **3 节点 KRaft**（`deploy/kafka.sh` 管理 kafka-1/2/3，宿主机端口 19092/19094/19095）；Go 客户端统一用 `franz-go`。
集群启停见 [deploy/kafka.sh](../deploy/kafka.sh)，用法见 [README](../README.md)。

---

## 阶段一：基本用法（已落地，可直接跑）

**要建立的心智模型**

1. topic 是逻辑概念，真正的读写单位是 **partition**；
2. 消息在分区内**只追加**，每条有递增的 `offset`；
3. key 决定分区：相同 key 同分区（分区内有序），分区之间无序；
4. 消费组负责「分摊分区」和「记住位点」，一个分区同一时刻只属于组内一个消费者；
5. 位点提交决定「至少一次 / 至多一次」，因此消费逻辑必须考虑重复。

**配套 Go 示例**

| 示例 | 覆盖的知识点 |
| --- | --- |
| `examples/producer` | 同步发送、`acks=all`、幂等写入、key 路由、拿到 partition/offset |
| `examples/consumer` | 不建组的裸消费、`ConsumeResetOffset` 从最早/最新开始、分区与位点含义 |
| `examples/group` | 消费组、rebalance 回调、关闭自动提交后手动 `CommitRecords` |
| `examples/partition` | 默认 key 哈希分区、`ManualPartitioner` 显式分区、分区负载不均 |
| `examples/admin` | 创建/查看/删除 topic，看分区 leader/replicas/ISR |

**动手实验与预期现象**

1. 连续两次 `producer`，再 `kafka-get-offsets.sh`：分区位点只增不减，说明日志只是追加。
2. `consumer` 退出后重跑：仍然从头读到尾 → 说明「位点不属于客户端」。
3. 两个 `group` 实例同组运行：分区分摊（如 `[0]` 和 `[1 2]`）；杀掉一个，另一个接管（观察 rebalance 回调）。
4. 用 `kafka-consumer-groups.sh --describe` 看 `CURRENT-OFFSET / LOG-END-OFFSET / LAG`，再跑一次消费者确认 `LAG=0` 且不重复消费。
5. `partition` 示例连跑两次：同一个 key 的分区不变；同时看到分区负载不均 → 引出「热点分区」。

**验收标准**：能独立解释「为什么同一订单的消息必须同 key」「LAG 是什么」「rebalance 时会发生什么」，并能用命令行复现位点变化。

---

## 阶段二：高级特性（已完成，下面是实测结论）

集群已扩到 **3 节点 KRaft**：`deploy/kafka.sh` 管理 `kafka-1/2/3`（宿主机端口 19092/19094/19095），
默认 `replication.factor=3`、`min.insync.replicas=2`、`unclean.leader.election.enable=false`，
并提供 `stop-broker N` / `start-broker N` 做故障实验。

### 2.1 幂等与事务（exactly-once 的基础）

- 知识点：producer id / epoch、幂等去重、`transactional.id`、transaction coordinator、`read_committed` 与 LSO、`sendOffsetsToTransaction`。
- 示例：`examples/idempotent`、`examples/idempotent-retry`、`examples/transaction`（`-mode commit|abort|eos|read`）。
- 实测结论：
  - 幂等开启时日志段里是 `producerId: 2000, baseSequence: 0/1`，关闭时是 `producerId: -1`；同一业务消息发两次仍然落两条 → **幂等 ≠ 业务去重**。
  - 重试去重（`examples/idempotent-retry`）：冻结分区的一个 follower + `acks=all` + 短请求超时，制造「已写入 leader 但响应被卡住 → 客户端重发」的场景。关闭幂等时 broker 上真实落了 **10 条**（offset 0–9，同一 payload），开启幂等时只有 **1 条**（重试被 producerId+sequence 去重）。
  - 事务未结束时 `read_committed=0`、`read_uncommitted=1`（LSO 挡住未决事务）；abort 后 `read_committed` 不变、`read_uncommitted` 增加（脏数据留在日志里但对读已提交不可见）。
  - EOS：6 条输入 → 输出 6 条且组位点 3+3；`-fail` 中止后位点仍 3/3（LAG=3）、输出 `read_committed=6 / read_uncommitted=12`。
  - **踩坑**：`CommitRecords` 是普通 `OffsetCommit`，不参与事务（abort 后位点仍被推进）；正确做法是 `kgo.NewGroupTransactSession`，由 `End()` 发 `TxnOffsetCommit`。
- 验收：能说清「幂等只解决单分区单会话重试重复，事务解决跨分区原子性与位点原子提交」，并能解释 `examples/idempotent-retry` 里 `acks=all` 的「已写 leader、未确认」窗口。

### 2.2 消费组进阶与 rebalance

- 知识点：eager vs cooperative-sticky、`session.timeout` / `heartbeat.interval`、静态成员（`group.instance.id`）、`__consumer_offsets` 与 coordinator。
- 示例：`examples/rebalance`（`-cooperative`、`-instance-id`、`-session-timeout`、`-slow`）。
- 实测结论：
  - cooperative：实例1 初始 `[0 1 2]`，新实例加入时只回收 `[2]`；
  - eager：实例1 先被回收 `[0 1 2]` 再重新分配到 `[1 2]`，新实例拿 `[0]`；
  - `kill -9` 一个实例，约 10s（session timeout）后另一实例接管 `[0 1]`；
  - 静态成员在 session timeout 内用同一 `instance-id` 重启，直接拿回原分区，其他成员无 rebalance 事件；
  - franz-go 不强制 Java 的 `max.poll.interval.ms`（心跳独立），因此「被踢出」用进程强杀 + session timeout 复现。
- 验收：能解释「rebalance 期间为什么可能重复消费」「静态成员如何减少 rebalance」。

### 2.3 压缩、批量与发送可靠性

- 知识点：`compression.type`（lz4/zstd/gzip）、`linger` + `batch`、`acks` 与 `min.insync.replicas`、`delivery.timeout`。
- 示例：`examples/throughput`（`-mode sync|batch`、`-compression`）。
- 实测（256B/条）：

  | 模式 | 条数 | 耗时 | 吞吐 |
  | --- | --- | --- | --- |
  | sync | 2000 | 4.49s | 445 msg/s，0.11 MB/s |
  | batch + none | 20000 | 0.13s | 156858 msg/s，38.30 MB/s |
  | batch + zstd | 20000 | 0.09s | 224510 msg/s，54.81 MB/s |

- 可靠性实验：把 topic 的 `min.insync.replicas` 调成 3 后停 1 个 broker，写入停止增长并最终以
  `records have timed out before they were able to be produced` 失败（底层 `NOT_ENOUGH_REPLICAS`，客户端重试到 `delivery.timeout`）。
- 验收：能给出「低延迟」与「高吞吐」两组参数，并说清各自代价。

### 2.4 多分区、多副本与容错

- 知识点：replication factor、leader/follower、ISR、leader 迁移、`unclean.leader.election`。
- 示例：`examples/replication`（持续写入 + 周期打印 leader/ISR，`-min-isr` 可建严格 topic）。
- 实测结论：
  - 停 kafka-2：约 2s 内 `p0 leader:2→3`、三个分区 ISR 由 3 收缩到 2，写入零失败（min ISR=2 仍满足）；
  - 恢复 kafka-2：ISR 扩张回 3（`[3,1,2]`）；
  - 优雅停机时 broker 主动离组，ISR **立刻**收缩；异常挂掉才会等 `replica.lag.time.max.ms`。
- 验收：能画出「写入时 leader 与 follower 的交互」，并解释 HW 之前的消息为什么对消费者不可见。

### 2.5 消息保留、清理与 compaction

- 知识点：`retention.ms/bytes`、segment 滚动、`cleanup.policy=compact`、tombstone、`__consumer_offsets` 本身是 compact topic。
- 示例：`examples/compaction`、`examples/retention`。
- 实测结论：
  - compaction：3 个 key × 4 版 = 12 条，压缩后只剩 4 条（3 条最新值 + 1 条 roll 记录），offset 从 9 开始、不连续；
  - **活跃 segment 不会被压缩**：必须再写一条记录把最后一个 segment 顶成非活跃段（第一版实验只清到 v3 就是因为这个）；
  - retention：`retention.ms=10s` 时 `log-start-offset` 从 0 前移到 20，从头消费读到 0 条；删除以 segment 为单位整段进行。
- 验收：能解释「为什么 compact 适合存状态快照」「retention 为什么会让起始位点前移而不是变小」。

### 2.6 生态与工程化（选做，未做）

- Schema Registry / Avro-Protobuf、Kafka Connect、可观测性（consumer lag、JMX）、用 `kadm` 做扩分区等运维自动化。

---

## 阶段三：底层原理（用实验而不是源码去理解）

原则：每个原理都对应一个「配置开关 + 容器内命令 + 少量 Go 代码」的组合，用现象反推机制。

### 3.1 日志存储与索引

- 要理解：partition 目录结构、`.log` 追加写、`.index`（稀疏 offset 索引）、`.timeindex`、segment 生命周期、页缓存（page cache）与「Kafka 不自己缓存消息」。
- 实验：`podman exec kafka-1 sh -c 'ls -l /var/lib/kafka/data/demo-basic-0'`（3 节点下每个 broker 各持有一份副本，重点看同一个分区在不同 broker 上的文件）；用 `kafka-dump-log.sh --files ... --deep-iteration` 直接读 segment，对照 Go 消费者看到的 offset；把 `segment.bytes` 调小后观察文件切分。
- Go 侧：`examples/storage`——按 offset 精确消费（`kgo.ConsumePartitions` 指定起始 offset），验证「任意 offset 都能定位」。

### 3.2 副本同步、ISR 与 HW/LEO

- 要理解：LEO（日志末端位点）、HW（高水位，消费者只能读到 HW 之前）、follower 拉取复制、ISR 收缩/扩张、`replica.lag.time.max.ms`。
- 实验：3 broker 下停掉一个 follower → 几秒后 ISR 从 3 变 2（`kafka-topics.sh --describe` 观察）；恢复后 ISR 回到 3；把 `acks=1` 与 `acks=all` 在故障下的表现做对比。
- Go 侧：`examples/isr`——持续写 + 定期打印分区 ISR，配合手动停 broker，输出 ISR 变化时间线。

### 3.3 Controller 与选举（KRaft）

- 要理解：KRaft 中 controller quorum（Raft）、active controller 的职责（分区 leader 选举、ISR 变更、集群元数据）、broker 注册与心跳、`meta.properties`、`__cluster_metadata` 日志。
- 实验：三节点 KRaft 中杀掉 active controller，观察新 controller 选出与客户端短暂错误；用 `kafka-metadata-quorum.sh --describe --status` 查看 quorum 状态和 leader。
- Go 侧：`examples/controller`——写入过程中打印 `client.BrokerMetadata`/请求错误，观察切换期间的错误码与自动恢复。

### 3.4 消费组协调器与 `__consumer_offsets`

- 要理解：coordinator 如何由 `groupId` 哈希定位到 `__consumer_offsets` 的某个分区、JoinGroup/SyncGroup 流程、位点提交写入的就是这个内部 topic、`__consumer_offsets` 的 compact 特性。
- 实验：用 `kafka-console-consumer.sh --topic __consumer_offsets --formatter "kafka.coordinator.group.GroupMetadataManager\$OffsetsMessageFormatter"` 直接读位点提交记录；对照 `--describe` 里的数值。
- Go 侧：`examples/offsets`——消费 `__consumer_offsets`，把「提交位点」这个动作还原成一条条真实消息。

### 3.5 事务的内部实现

- 要理解：`__transaction_state`、transaction coordinator、prepare/commit/abort marker、LSO（last stable offset）如何让 `read_committed` 消费者跳过未提交数据、超时中止。
- 实验：事务进行中（未 commit）用 `read_committed` 与 `read_uncommitted` 两个消费者同时读，对比可见性；abort 后再看 marker 记录。
- Go 侧：复用阶段二的 `examples/transaction`，增加「读取 `__transaction_state`」的观察代码。

### 3.6 网络与请求处理（选读）

- 要理解：请求/响应协议（Produce/Fetch/ListOffsets/Metadata）、Acceptor + 网络线程 + 请求队列 + 处理线程池、零拷贝（sendfile）在 Fetch 上的作用、为什么「顺序读写 + 页缓存」让 Kafka 快。
- 实验：调 `num.network.threads`/`num.io.threads`、`socket.request.max.bytes` 并观察吞吐；用 `kafka-producer-perf-test.sh` 与自己的 Go 压测结果对照。

---

## 推进节奏建议

1. 阶段二每完成一个小节，都在 `examples/` 下留下可重跑的示例（保持「一个示例只讲一件事」）。
2. 阶段二已完成三节点脚本与全部实验；后续阶段三的副本/故障实验直接复用 `./deploy/kafka.sh stop-broker`、`start-broker`。
3. 阶段三每个实验都记录一份「命令 + 现象 + 结论」到自己的笔记里，重点是能向别人解释现象，而不是记配置项。

## 自检清单

- [x] 能解释 key 与分区、分区与顺序的关系
- [x] 能说清 LAG、位点提交与重复消费的因果
- [x] 能写事务生产/消费并解释 `read_committed`
- [x] 能在 3 节点上复现 leader 切换与 ISR 收缩/扩张
- [ ] 能说明 KRaft controller 的作用与选举过程（阶段三）
- [ ] 能解释 HW 与 LEO 的关系（阶段三）
- [ ] 能直接读 `__consumer_offsets`（阶段三；日志 segment 已能读）
