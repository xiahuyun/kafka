# Kafka 学习路线（Go 实践版）

目标：**会用 + 懂原理**。每个阶段都配「能跑的 Go 代码」和「能在本地验证现象的动手实验」，而不是只看文档。

```text
阶段一 基本用法（已完成）   →  阶段二 高级特性（已完成）  →  阶段三 底层原理（已完成）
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

## 阶段三：底层原理（已完成，下面是实测结论）

原则：每个原理都对应一个「配置开关 + 容器内命令 + 少量 Go 代码」的组合，用现象反推机制。
所有结论都来自本机 3 节点 KRaft 实跑，命令与完整输出见 [README 阶段三](../README.md)。

### 3.1 日志存储与索引（已完成）

- 知识点：partition 目录结构、`.log` 追加写、`.index`（稀疏 offset 索引）、`.timeindex`、segment 滚动、page cache。
- 示例：`examples/storage`（查 log start / LEO，按任意 offset 精确消费）。
- 实测结论：
  - `segment.bytes=1MB` + 20000 条 1KB 记录 → 20 个 segment，文件名即起始 offset（0、1005、2010…19095），每段 1042252 字节 / 1005 条；
  - `.index` 里是稀疏条目：9045 段共 1005 条记录只留 **66 个索引项**（每 ~15 条一个），`od -tu4 --endian=big` 解出 `(29,15556)`、`(44,31112)`… 与 dump 出的 batch `position: 0 size: 15556` 一一对应；
  - 段滚完后索引文件被裁回真实大小（528B），活跃段索引仍预分配 10MB；
  - `examples/storage -offset 9074` 正好读到 9074/9075/9076；`-offset -2` 停在 LEO=20000 读 0 条；超过 LEO 直接报错。
- 验收：能解释「offset 是逻辑位点，broker 靠稀疏索引找到近似位置后顺序扫描」，以及为什么索引文件远小于日志文件。

### 3.2 副本同步、ISR 与 HW/LEO（已完成）

- 知识点：LEO、HW（消费者只能读到 HW 之前）、follower 拉取复制、ISR 收缩/扩张、`replica.lag.time.max.ms`、broker metrics。
- 示例：`examples/isr`（`-mode produce -acks 1 -interval …` + `-mode status`），`examples/metrics`（直接读 Fetch 响应里的 HW/LSO）。
- 实测结论：
  - 冻结 1 个 follower 后 `acks=1` 写 5 条：`ListOffsets`/消费者的 end offset 停在 0，leader 日志实际已有 5 条（385B），**LEO > HW**；
  - 约 12s（等 `replica.lag.time.max.ms`=5s 的检查周期）后该 follower 被踢出 ISR（`Isr: 2,1`），HW 立刻追到 5，数据才可读；
  - 解冻后 ISR 回到 2,1,3，`kafka-replica-verification` 报 `max lag is 0 … at offset 8`；
  - 同时冻结 2 个 follower 时 ISR **一直不收缩**（仍 2,1,3）、HW 卡在 5：因为 controller quorum 也丢了多数派，ISR 变更提交不了；
  - **不再靠「数能读几条」反推**：JMX 的 `kafka.log:type=Log,name=LogEndOffset` 给出每个副本自己的 LEO（实测 leader=25、in-sync follower=25），
    Fetch 响应的 `HighWatermark=19`/`LastStableOffset=19` 是 broker 直接报的；ISR 收缩后 HW=25 与 LEO 相等。
- 验收：能说清「HW = ISR 中最小 LEO」「ISR 收缩为什么能让 HW 前进」，并能解释 `acks=1` 下写入成功但消费者读不到的窗口。

### 3.3 Controller 与选举（KRaft）（已完成）

- 知识点：controller quorum（Raft）、active controller 的职责、broker 注册、`meta.properties`、`__cluster_metadata` 日志与快照。
- 示例：`examples/controller`（持续写 + 打印 controller id / `DescribeQuorum` 的 active controller、epoch、各 voter LEO）。
- 实测结论：
  - `kafka-metadata-quorum describe --status` 的 `LeaderId` 就是 active controller；`--replication` 里三个 voter 的 LEO/Lag 与 leader 一致（3429 / lag 0）；
  - 元数据日志在 `/var/lib/kafka/data/__cluster_metadata-0/`（干净集群 238KB；跑久或 Raft 触发快照后会多出 `.snapshot` 与 `.checkpoint`），`meta.properties` 里有 cluster.id / directory.id / node.id；
  - 停掉 active controller（1）：active controller 换成 2、`LeaderEpoch` 22→23、挂掉的 voter 显示 `LEO=-1`；期间**写入 255 条全成功、0 失败、最大耗时 539ms** —— produce 不经过 controller；
  - 反过来，需要 controller 的操作（建 topic）在 controller 不可用时会失败并卡住重试（实测 `UNKNOWN_TOPIC_OR_PARTITION`，单次卡 15.5s）。
- 验收：能说明「controller 是元数据唯一写入者，数据面只要分区 leader 在就不受影响」，并解释 Raft 多数派与元数据冻结的关系。

### 3.4 消费组协调器与 `__consumer_offsets`（已完成）

- 知识点：`partition = abs(hash(groupId)) % 50` → 该分区 leader 即 coordinator、JoinGroup/SyncGroup、位点提交就是写这个内部 topic、compact 特性。
- 示例：`examples/offsets`（自己解 key/value 二进制，不依赖 Java formatter）。
- 实测结论：
  - `hash('stage3-g1') = 1835858050` → 分区 0；`__consumer_offsets-0` 的 leader 是 broker 3，`kafka-consumer-groups --state` 也报 coordinator = kafka-3；
  - Java formatter 与 `examples/offsets` 解出的位点一致：p0=1、p1=3、p2=5，与 `--describe` 的 `CURRENT-OFFSET` 完全对上；
  - key 29 字节（version+group+topic+partition）、value 64 字节（version+offset+leaderEpoch+metadata+commitTimestamp），该 topic 是 `cleanup.policy=compact`。
- 验收：能解释「位点存在哪、为什么换消费者进程位点还在、coordinator 为什么是固定的某个 broker」。

### 3.5 事务的内部实现（已完成）

- 知识点：`__transaction_state`、control batch / commit-abort marker、LSO 与 `read_committed`、epoch 递增与 fencing。
- 示例：复用 `examples/transaction`（`-mode commit|abort|eos|read`）。
- 实测结论：
  - 事务输出 topic 的日志里，数据 batch 之后紧跟一个 `isControl: true`、`count: 1`、`baseSequence: -1` 的控制 batch；
  - dump 出来能看到 `endTxnMarker: COMMIT coordinatorEpoch: 2` 与 `endTxnMarker: ABORT coordinatorEpoch: 2`，marker 会写进每个参与分区，且每次新事务 `producerEpoch` 递增（4 → 5）；
  - 协调器状态在 `__transaction_state-38`（`transactional.id` 哈希），同一 key 每次状态迁移追加一条（本次自检该分区累计 27 个 batch），topic 为 compact；
  - 未结束时 `read_committed` 看不到数据、`read_uncommitted` 能看到（阶段二已量化：0 条 vs 2 条）。
- 验收：能画出「写数据 → 写 marker → 更新 `__transaction_state`」的流程，并说明 LSO 如何决定 `read_committed` 的可见边界。

### 3.6 网络与请求处理（已完成）

- 知识点：Acceptor + network 线程 + 请求队列 + io 线程池、Produce/Fetch 协议、零拷贝（sendfile）与 page cache。
- 实测结论：
  - broker 默认 `num.network.threads=3`、`num.io.threads=8`，线程 dump 里对应 `data-plane-kafka-network-thread-*` 9 个（3 套 listener）、`socket-acceptor-*` 3 个、`request-handler-0..7` 8 个；
  - 写 300MB（`acks=1`，无压缩）：8212 records/s、8.02 MB/s（首次实测 17312/16.91，随机器负载波动）；写前后 VM 的 `buff/cache` 从 1212MB 涨到 2108MB（+896MB ≈ 3 副本 × 293MB），JVM RSS 仍只有 449MB（`-Xmx512m`）→ 消息进内核页缓存而不是 Java 堆；
  - 紧接着读同一份数据：292.97MB / 2.705s = 108.31 MB/s（fetch 133.29 MB/s），说明命中页缓存；
  - 零拷贝无法直接观测：fetch 走 `FileChannel.transferTo` → `sendfile(2)`，数据从页缓存直接进 socket buffer，省两次拷贝；本实验只能从「读取速度接近内存 + JVM 堆不增长」间接印证。
- 调 `num.io.threads` 对照压测（客户端放在 broker 容器内直连 `localhost:19092`，每档 200000 条 × 1KB、`acks=1`）：

  | io 线程 | 写入 | 读取 |
  | --- | --- | --- |
  | 2 | 35657 rec/s（34.82 MB/s） | 208 MB/s |
  | 8（默认） | 23886 rec/s（23.33 MB/s） | 210 MB/s |
  | 16 | 32648 / 36798 / 33222 rec/s（31.88–35.94 MB/s） | 213 MB/s |

  结论：**没有可观测的正相关**——读取几乎不变，写入波动（24k–37k）与同配置重复跑的波动（32k–37k）同量级；
  这套负载没打到 io 线程（页缓存 + 内部 listener + 客户端同机），瓶颈是单机 CPU/网络栈，不是磁盘。
- 验收：能解释「顺序写 + 页缓存 + sendfile」为什么让 Kafka 快，以及为什么调大 `num.io.threads` 对 IO 密集（非缓存命中）负载才有明显作用。

### 3.7 非优雅宕机与 unclean leader 选举（已完成）

- 知识点：`unclean.leader.election.enable`、ISR 全灭时的取舍（可用性 vs 数据完整性）、断电式宕机（SIGKILL）与优雅停机的区别。
- 做法：`min.insync.replicas=1` + `acks=1` 冻结两个副本写入 → 等 ISR 收缩到只剩 leader → SIGKILL leader → 解冻并观察选举结果。
- 实测结论：
  - **3 节点全 controller 做不出对比**：冻结两个 follower 会让 controller quorum 只剩 1/3，ISR 收缩提交不了，
    controller 仍以为 follower 在 ISR 里 → `unclean=true` 和 `false` 都会选出一个 LEO=0 的副本，各丢 10 条（老 leader 日志被截断成 0）。
  - 临时加一个 broker-only 的 kafka-4、把副本放在 `1:2:4`（quorum 仍是 1,2,3）后才能真正对比：
    - `true`：ISR=`[1]`、leader 有 10 条（2151B），SIGKILL 后从落后副本硬选出 leader=2，可读 **0 条，数据丢失**，三副本 LEO 全 0；
    - `false`：同样操作后 `Leader: none`（分区离线，读不到但不丢），老 leader 重启后 `Leader: 1`，三副本 LEO=10，数据完好。
  - 结论：unclean 只解决「ISR 全灭」这种情况；**ISR 信息过期时两种配置都可能丢数据**，前提是 controller 健康、ISR 是最新的。

---

## 推进节奏建议

1. 每完成一个小节，都在 `examples/` 下留下可重跑的示例（保持「一个示例只讲一件事」）。
2. 副本/故障实验统一复用 `./deploy/kafka.sh stop-broker`、`start-broker`、`podman pause/unpause`。
3. 每个实验都记录一份「命令 + 真实输出 + 结论」，重点是能向别人解释现象，而不是记配置项。

## 自检清单

- [x] 能解释 key 与分区、分区与顺序的关系
- [x] 能说清 LAG、位点提交与重复消费的因果
- [x] 能写事务生产/消费并解释 `read_committed`
- [x] 能在 3 节点上复现 leader 切换与 ISR 收缩/扩张
- [x] 能说明 KRaft controller 的作用与选举过程
- [x] 能解释 HW 与 LEO 的关系（并用冻结 follower 制造 LEO > HW）
- [x] 能直接读 `__consumer_offsets` 与日志 segment、稀疏索引
- [x] 能说明事务的 control batch / marker / `__transaction_state` / LSO
- [x] 能解释请求处理线程模型与「页缓存 + sendfile」为什么快
- [x] 能用 broker 报的指标（JMX `LogEndOffset` + Fetch 响应 `HighWatermark`）复核 HW/LEO，而不是靠「数能读几条」
- [x] 能解释 `unclean.leader.election.enable` 的取舍，并用断电式宕机复现「丢数据 vs 分区离线」
