# Kafka 学习路线（Go 实践版）

目标：**会用 + 懂原理**。每个阶段都配「能跑的 Go 代码」和「能在本地验证现象的动手实验」，而不是只看文档。

```text
阶段一 基本用法（已完成）   →  阶段二 高级特性  →  阶段三 底层原理
生产者/消费者/消费组/分区      事务/幂等/rebalance/压缩   日志存储/ISR/controller/协调器
单节点 KRaft 足够             需要 3 broker 才能看副本    需要 3 broker + 直接读日志文件
```

环境约定：podman（macOS 上用 `podman machine start` 拉起虚拟机）+ `apache/kafka:3.9.1` 单节点 KRaft；Go 客户端统一用 `franz-go`。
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

## 阶段二：高级特性

本阶段开始需要 **3 broker** 集群（单节点无法验证副本、ISR、leader 迁移）。建议新增 `deploy/` 下的三节点脚本（每 broker 一个容器 + 各自 controller 端口 + 副本因子 3 的 topic），保留当前单节点脚本用于快速实验。

### 2.1 幂等与事务（exactly-once 的基础）

- 知识点：producer id / epoch、幂等去重、`transactional.id`、transaction coordinator、`read_committed` 与 LSO、`sendOffsetsToTransaction`（consume-transform-produce 模式）。
- Go 示例：`examples/transaction`——事务内写两个 topic，中途 `abort` 与 `commit` 各跑一次；消费者分别用 `ReadCommitted` / `ReadUncommitted` 对比结果。
- 实验：abort 后 `read_committed` 消费者看不到消息，`read_uncommitted` 能看到（脏读）；再看 `__transaction_state` topic 的作用。
- 验收：能说清「幂等只解决单分区单会话重复，事务解决跨分区原子性」。

### 2.2 消费组进阶与 rebalance

- 知识点：eager vs cooperative-sticky（增量 rebalance）、`session.timeout` / `heartbeat.interval`、`max.poll.interval` 导致的踢出、static membership（`group.instance.id`）、`__consumer_offsets` 的分区与 coordinator 定位。
- Go 示例：`examples/rebalance`——显式设置 `kgo.Balancer(kgo.CooperativeStickyBalancer())`，打印每轮分配结果；配合静态成员对比「重启是否触发 rebalance」。
- 实验：让一个消费者处理消息时故意 sleep 超过 `max.poll.interval`，观察它被踢出、分区被重新分配；对比 cooperative 与 eager 的 revoke 行为差异。
- 验收：能解释「为什么 rebalance 期间可能重复消费」「如何减少 rebalance 次数」。

### 2.3 压缩、批量与发送可靠性

- 知识点：`compression.type`（lz4/zstd/gzip）、`linger.ms` + `batch.size` 的权衡、`acks` 与 `min.insync.replicas`、重试与 `delivery.timeout`、`enable.idempotence`。
- Go 示例：`examples/throughput`——同一批消息在「无压缩/逐条发送」与「zstd + 批量 + linger」两种配置下的吞吐与延迟对比。
- 实验：固定消息量，改参数跑多轮，记录耗时；再把 `min.insync.replicas=2` 后停掉一个 broker，观察 `acks=all` 是否开始失败（NOT_ENOUGH_REPLICAS）。
- 验收：能给出「低延迟」与「高吞吐」两组参数，并说明代价。

### 2.4 多分区、多副本与容错

- 知识点：replication factor、leader/follower、ISR、`unclean.leader.election`、leader 迁移、分区再分配（`kafka-reassign-partitions.sh`）、机架感知。
- Go 示例：`examples/replication`——生产持续写入，同时用 `kadm` 打印各分区 leader 与 ISR；杀掉 leader 所在 broker，观察 leader 切换与新 ISR。
- 实验：3 broker、`replication.factor=3`、`min.insync.replicas=2`，停一个 broker 仍可写；停两个 broker 写入失败（`NOT_ENOUGH_REPLICAS`）。
- 验收：能画出「写入时 leader 与 follower 的交互」和「HW 之前的消息对消费者不可见」。

### 2.5 消息保留、清理与 compaction

- 知识点：`retention.ms/bytes`、segment 滚动（`segment.bytes`/`segment.ms`）、`cleanup.policy=compact`、tombstone 删除、`__consumer_offsets` 就是 compact topic。
- Go 示例：`examples/compact`——建 compact topic，对同一 key 反复写，再用消费者从头读，验证「只保留每个 key 的最新值」。
- 实验：把 `segment.bytes` 调小（如 1MB），写入后到容器里 `ls /var/lib/kafka/data/<topic>-0`，看 `.log/.index/.timeindex` 按滚动出现。
- 验收：能解释「为什么 compact 适合存状态快照类数据」。

### 2.6 生态与工程化（选做）

- Schema Registry / Avro-Protobuf 序列化与版本兼容；Kafka Connect；可观测性（consumer lag、JMX 指标）；`kadm` 做运维自动化（扩分区、查副本）。
- Go 示例：`examples/observability`——用 `kadm` 定时采集 lag 并打印，模拟监控面板。

---

## 阶段三：底层原理（用实验而不是源码去理解）

原则：每个原理都对应一个「配置开关 + 容器内命令 + 少量 Go 代码」的组合，用现象反推机制。

### 3.1 日志存储与索引

- 要理解：partition 目录结构、`.log` 追加写、`.index`（稀疏 offset 索引）、`.timeindex`、segment 生命周期、页缓存（page cache）与「Kafka 不自己缓存消息」。
- 实验：`podman exec kafka sh -c 'ls -l /var/lib/kafka/data/demo-basic-0'`；用 `kafka-dump-log.sh --files ... --deep-iteration` 直接读 segment，对照 Go 消费者看到的 offset；把 `segment.bytes` 调小后观察文件切分。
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
2. 阶段二开始时先补三节点脚本，后续副本/故障实验都复用它；单节点脚本继续用于快速验证。
3. 阶段三每个实验都记录一份「命令 + 现象 + 结论」到自己的笔记里，重点是能向别人解释现象，而不是记配置项。

## 自检清单

- [ ] 能解释 key 与分区、分区与顺序的关系
- [ ] 能说清 LAG、位点提交与重复消费的因果
- [ ] 能写事务生产/消费并解释 `read_committed`
- [ ] 能解释 ISR、HW、LEO 三者关系，并在 3 节点上复现 leader 切换
- [ ] 能说明 KRaft controller 的作用与选举过程
- [ ] 能直接读 `__consumer_offsets` 和日志 segment 文件
