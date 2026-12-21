# Kafka 学习项目

纯自学用途：用 Go 代码练「会用」，用本地 3 节点集群和日志文件看「原理」。
不研究 Kafka 源码本身。

- 学习路线（三个阶段 + 配套实验）：[docs/roadmap.md](docs/roadmap.md)
- 当前进度：**阶段一（基本用法）已完成**，**阶段二（高级特性）已完成**，阶段三待开始

## 本机环境

| 项目 | 本机情况 |
| --- | --- |
| 容器工具 | podman 5.3.1（applehv 虚拟机，rootless），**没有 docker / colima** |
| Kafka | `apache/kafka:3.9.1`，**3 节点 KRaft**（每个节点 broker + controller，controller quorum 3 副本，无 ZooKeeper） |
| 宿主机端口 | kafka-1→`19092`，kafka-2→`19094`，kafka-3→`19095` |
| 副本配置 | `default.replication.factor=3`、`min.insync.replicas=2`、`unclean.leader.election.enable=false` |
| Go | 1.25.4（franz-go v1.22.4 会通过 toolchain 自动用 1.26） |
| 客户端库 | `github.com/twmb/franz-go`（纯 Go、无 cgo、支持事务/幂等/rebalance 钩子） |

## 目录结构

```text
.
├── deploy/kafka.sh           # 3 节点 KRaft 集群启停/单节点故障脚本（podman）
├── docs/roadmap.md           # 分阶段学习路线、实验与结论
├── examples/
│   ├── admin/                # 阶段一：topic 创建/列表/删除 + 分区详情
│   ├── producer/             # 阶段一：同步发送、acks=all、打印 PID/seq/分区/位点
│   ├── consumer/             # 阶段一：不建组消费、按分区/按 key 消费
│   ├── group/                # 阶段一：消费组 + 手动提交 + rebalance 回调
│   ├── partition/            # 阶段一：key 路由与显式分区
│   ├── idempotent/           # 阶段二：幂等生产者（producerId/sequence 验证）
│   ├── idempotent-retry/     # 阶段二：重试去重实验（冻结 follower 逼出客户端重试）
│   ├── transaction/          # 阶段二：事务、read_committed、EOS（sendOffsetsToTransaction）
│   ├── rebalance/            # 阶段二：cooperative/eager、静态成员、被踢出
│   ├── throughput/           # 阶段二：同步 vs 批量/压缩吞吐对比
│   ├── replication/          # 阶段二：leader 故障、ISR 收缩/扩张、min.insync.replicas
│   ├── compaction/           # 阶段二：日志压缩（cleanup.policy=compact）
│   └── retention/            # 阶段二：按时间过期删除（retention.ms）
└── go.mod
```

## 一、启动集群

podman 的虚拟机必须先起来（macOS 上它就是 Linux 后端）：

```bash
podman machine start
```

然后启动 3 节点集群：

```bash
./deploy/kafka.sh start
```

脚本为 kafka-1/2/3 各建一个容器和数据卷，共用 podman 网络 `kafka-net`，等 3 个 broker 都注册成功后返回：

```bash
./deploy/kafka.sh start
# 已创建 kafka-1（宿主机端口 19092）…
# 等待 3 个 broker 就绪 （就绪，bootstrap-server=localhost:19092,localhost:19094,localhost:19095）
```

常用命令：

```bash
./deploy/kafka.sh status                # 3 个容器状态
./deploy/kafka.sh logs 2                # 跟踪 kafka-2 日志
./deploy/kafka.sh brokers               # 打印 bootstrap-server
./deploy/kafka.sh stop-broker 2         # 只停 kafka-2（做 ISR/leader 故障实验）
./deploy/kafka.sh start-broker 2        # 把 kafka-2 拉起来
./deploy/kafka.sh stop                  # 删 3 个容器，保留数据卷
./deploy/kafka.sh clean                 # 删容器 + 删数据卷
./deploy/kafka.sh cli kafka-topics.sh --bootstrap-server localhost:19092 --list
```

关键配置（都在 `deploy/kafka.sh` 里，可自行改）：

| 配置 | 值 | 作用 |
| --- | --- | --- |
| `KAFKA_PROCESS_ROLES` | `broker,controller` | 每个节点兼任两种角色 |
| `KAFKA_CONTROLLER_QUORUM_VOTERS` | `1@kafka-1:9093,2@kafka-2:9093,3@kafka-3:9093` | controller 选举 quorum（阶段三重点） |
| `KAFKA_LISTENERS` | `INTERNAL://:19092,EXTERNAL://:9092,CONTROLLER://:9093` | 内部通信 / 宿主机访问 / controller 三套 listener |
| `KAFKA_ADVERTISED_LISTENERS` | `INTERNAL://kafka-N:19092,EXTERNAL://localhost:1909X` | 客户端拿到的地址：宿主机用 1909X |
| `KAFKA_DEFAULT_REPLICATION_FACTOR` | `3` | 自动建 topic 的默认副本数 |
| `KAFKA_MIN_INSYNC_REPLICAS` | `2` | `acks=all` 至少要 2 个副本确认 |
| `KAFKA_UNCLEAN_LEADER_ELECTION_ENABLE` | `false` | 不允许非 ISR 副本当 leader（不丢数据） |
| `KAFKA_REPLICA_LAG_TIME_MAX_MS` | `5000` | 默认 30s；调小后 ISR 收缩更快，便于做重试/故障实验 |
| `KAFKA_LOG_RETENTION_CHECK_INTERVAL_MS` | `5000` | 默认 5 分钟，调小便于做 retention 实验 |
| `KAFKA_LOG_CLEANER_BACKOFF_MS` | `2000` | 调小便于做 compaction 实验 |
| `KAFKA_HEAP_OPTS` | `-Xmx512m` | 3 个 JVM 在 6GB 虚拟机里跑得下 |

> 数据在各自的 podman 卷里（容器内 `/var/lib/kafka/data`），可以翻看日志分段文件，做阶段三的实验。

## 二、阶段一：基本用法

依赖固定在 `go.mod`，默认连接 `localhost:19092,localhost:19094,localhost:19095`，可用 `-brokers` 覆盖。

### 1. 基础生产：`examples/producer`

```bash
go run ./examples/producer -topic demo-basic -count 6
```

观察点：

- 每条消息都拿到 `partition`、`offset`、`pid`（Producer ID）、`epoch`；
- `pid` 由 broker 分配且整个 producer 生命周期不变；`seq` 按**分区独立递增**——这就是幂等写入的序列号；
- `acks=all` + 幂等是「不丢不重」的基础，阶段二用事务再强化；
- 相同 key 落同一分区，分区内 seq 连续，这就是「分区内有序」的直接证据。

### 2. 基础消费：`examples/consumer`

```bash
go run ./examples/consumer -topic demo-basic -timeout 10s          # 全部 3 个分区
go run ./examples/consumer -topic demo-basic -partition 1          # 只看分区 1
go run ./examples/consumer -topic demo-basic -key user-1           # 反推分区 + 客户端按 key 过滤
```

观察点：

- 不加入消费组时客户端自己消费全部分区，每条消息带 `partition` + `offset`（位点的直观形态）；
- `-key` 模式先按 `murmur2(key) % 分区数` 反推分区，再在客户端过滤（broker 不按 key 过滤）；
- 退出不提交位点，下次仍从头读——位点是**消费组**记住的，不是客户端。

### 3. 消费组 + 手动提交：`examples/group`

```bash
go run ./examples/producer -topic demo-group -count 9 -keys 9
go run ./examples/group -topic demo-group -group g1 -timeout 60s   # 开两个终端各跑一份
```

观察点：

- `[rebalance] 分配到 ...`：两个实例分摊 3 个分区（如 `[0]` 与 `[1 2]`）；
- 关掉一个，另一个接管分区；
- 处理完一条才 `CommitRecords`，输出里「处理 → 已提交位点」一一对应；
- 确认位点持久化：

```bash
./deploy/kafka.sh cli kafka-consumer-groups.sh --bootstrap-server localhost:19092 --group g1 --describe
```

| 列 | 含义 |
| --- | --- |
| `CURRENT-OFFSET` | 该组在该分区最后提交的位点（下一条要消费的 offset） |
| `LOG-END-OFFSET` | 分区日志末尾位点（LEO） |
| `LAG` | 积压 = `LOG-END-OFFSET - CURRENT-OFFSET` |
| `CONSUMER-ID` | 当前持有该分区的消费者；`-` 表示没有活动成员 |

`LAG=0` 说明进度已提交到末尾；`CONSUMER-ID` 全为 `-` 但位点还在，说明位点存在 `__consumer_offsets` 里，与消费者进程无关。

### 4. 分区与 key 路由：`examples/partition`

```bash
go run ./examples/admin -topic demo-partition
go run ./examples/partition -topic demo-partition
```

- 同一个 key 连发两次，分区相同（murmur2 哈希）；
- 不同 key 分布不均（示例会打印各分区 key 数，能看到热点）；
- `ManualPartitioner` 可以直接指定 `Record.Partition`；
- 结论：key 决定「谁和谁有序」，分区之间不保证顺序。

### 5. topic 管理：`examples/admin`

```bash
go run ./examples/admin -list
go run ./examples/admin -topic demo-partition -partitions 6 -replicas 3
go run ./examples/admin -topic demo-partition -delete
```

### 6. 文件系统观察：`/var/lib/kafka/data` 里有什么

3 节点下每个 broker 只持有**自己那份副本**，所以要进对应容器看：

```bash
go run ./examples/admin -topic demo-fs -partitions 3
go run ./examples/producer -topic demo-fs -count 6

for b in 1 2 3; do echo "== kafka-$b =="; podman exec kafka-$b sh -c 'ls /var/lib/kafka/data | grep demo-fs'; done
```

你会看到每个 broker 上都有 `demo-fs-0/1/2`（副本因子 3），目录内：

| 文件 | 作用 |
| --- | --- |
| `00000000000000000000.log` | 真正的消息数据，按 offset 追加；文件名是该 segment 起始 offset |
| `00000000000000000000.index` | 稀疏 offset 索引，支持按 offset 跳读 |
| `00000000000000000000.timeindex` | 稀疏时间戳索引 |
| `leader-epoch-checkpoint` / `partition.metadata` | leader 纪元、分区元数据 |

直接解析日志文件，验证「offset 就是文件里的位置」：

```bash
podman exec kafka-1 /opt/kafka/bin/kafka-dump-log.sh \
  --files /var/lib/kafka/data/demo-fs-0/00000000000000000000.log --print-data-log
```

删 topic 后目录会被物理删除（`DeleteTopics` 先返回，controller 再异步通知各 broker 删目录，中间有几百毫秒到几秒的窗口）。

## 三、阶段二：高级特性（已实测）

### 1. 幂等生产者：`examples/idempotent`

> 幂等写入的完整机制（PID / epoch / baseSequence 含义、去重流程、僵尸 fencing、普通幂等 vs 事务 producer 的区别）见 [docs/idempotence.md](docs/idempotence.md)。

```bash
go run ./examples/idempotent            # 默认开启幂等
go run ./examples/idempotent -disable   # 关闭幂等
```

然后看 broker 侧日志段里的 producer 信息：

```bash
podman exec kafka-1 /opt/kafka/bin/kafka-dump-log.sh \
  --files /var/lib/kafka/data/demo-idempotent-0/00000000000000000000.log --print-data-log \
  | grep -oE "baseSequence: [0-9-]+ lastSequence: [0-9-]+ producerId: [0-9-]+ producerEpoch: [0-9-]+"
```

实测结论：

- 开启幂等：`producerId: 2000 producerEpoch: 0 baseSequence: 0 / 1` —— 同一 producer、分区内序列号连续；
- 关闭幂等：`producerId: -1 producerEpoch: -1` —— 没有序列号，重试就可能重复；
- 两条「业务重复」的消息都写成功（offset 0 和 1）：**幂等只解决客户端重试造成的重复，不解决业务重复发送**，业务去重还是要靠 key + 下游幂等。

#### 重试去重实验：`examples/idempotent-retry`

上面只是「发两次」的对比，真正要证明的是**同一次发送因超时重发时，broker 会不会写两遍**。做法：

1. topic 建成 1 分区 3 副本、`min.insync.replicas=1`，`acks=all`；
2. 生产前把该分区的某个 **follower** 冻结（`podman pause`）：leader 收到请求会立刻写进自己的日志，但要等 ISR 全部确认才回响应，于是响应被卡住；
3. 客户端请求超时（500ms + 200ms 断开重试，重试间隔 200ms）→ 重发同一批数据；
4. broker 侧 `replica.lag.time.max.ms=5s`，超时后把冻结的 follower 移出 ISR，挂起的请求才被确认；
5. 最后不看客户端输出，直接消费 topic 数 broker 上真实落了几条。

```bash
go run ./examples/idempotent-retry                  # 开启幂等
go run ./examples/idempotent-retry -idempotent=false # 关闭幂等
```

实测：

```text
# 开启幂等
topic=demo-retry-dup 单分区：leader=broker 3，冻结 follower=broker 1（容器 kafka-1）
客户端结果：成功 partition=0 offset=0，耗时 5.87s
broker 上实际落盘 1 条：
  partition=0 offset=0   key=biz-key-1 value=payload-once

# 关闭幂等
broker 上实际落盘 10 条：
  partition=0 offset=0 … offset=9  全部是 key=biz-key-1 value=payload-once
```

结论：

- **关闭幂等**：客户端每次重试都真的追加一次，同一 payload 落了 10 条（offset 0–9），客户端却只看到一次「成功」；
- **开启幂等**：重试携带相同的 `producerId + sequence`，broker 直接去重，只保留 1 条；
- 幂等消除的只是「客户端重试」造成的重复；**业务自己发两遍仍会写两条**，业务去重还是要靠 key + 下游幂等（或事务 + 唯一约束）；
- 顺带观察：`acks=all` 下数据「已写入 leader 但还没确认」的窗口是真实存在的，这也是 `min.insync.replicas` 与 HW 概念的由来（阶段三细讲）。

### 2. 事务与 EOS：`examples/transaction`

> 事务的完整机制（control batch、read_committed / read_uncommitted、LSO、abortedTransactions、EOS、`transactional.id` 跨重启）见 [docs/transactions.md](docs/transactions.md)。

```bash
go run ./examples/transaction -mode commit    # 提交：跨两个 topic 原子写
go run ./examples/transaction -mode abort     # 中止：read_committed 看不到
go run ./examples/transaction -mode eos       # 消费-处理-写输出 + 事务内提交位点
go run ./examples/transaction -mode eos -fail # 故意中止，验证位点与输出都不生效
go run ./examples/transaction -mode read -topic tx-out-a -isolation committed
```

实测结论（commit）：

```text
事务内写入 topic=tx-out-a partition=2 offset=0
事务尚未结束时的可见性：
  read_committed 读到 0 条（未结束事务的数据被 LSO 挡住）
  read_uncommitted 读到 1 条（能看到未提交/未决的事务数据）
提交事务
事务结束后 topic=tx-out-a：read_committed=1 条，read_uncommitted=1 条
```

实测结论（abort）：事务结束后 `read_committed` 仍是 1 条（中止的批次不可见），`read_uncommitted` 变 2 条（脏数据还在日志里）。

EOS 实测（6 条输入）：

```text
本轮 poll 到 3 条，写入输出并提交事务（输出与位点同时生效）   # 跑两轮
消费组 eos-g2 已提交位点：partition=1 offset=3 / partition=2 offset=3
```

再跑 `-fail`：位点仍是 3/3（`kafka-consumer-groups.sh` 显示 `LAG=3`），输出 topic `read_committed` 仍是 6 条、`read_uncommitted` 变成 12 条 —— **输出与位点要么都生效，要么都不生效**。

踩坑记录（很重要）：`CommitRecords` 走的是普通 `OffsetCommit`，**不参与事务**，用它提交位点在 abort 后会真的把位点推进（实测位点从 3 跳到 4/6，导致数据被跳过）。正确做法是用 `kgo.NewGroupTransactSession`，`End()` 会把本轮 poll 的位点作为 `TxnOffsetCommit` 一起提交（等价 Java 的 `sendOffsetsToTransaction`）。

### 3. rebalance：cooperative / eager / 静态成员 / 被踢出

```bash
# 造数据（自动建 topic，默认 3 副本）
go run ./examples/producer -topic stage2-rebalance -count 9 -keys 9

# 两个终端各起一个实例
go run ./examples/rebalance -group rb1
```

实测（cooperative，默认）：

```text
实例1 12:02:10 [rebalance] 分配到 stage2-rebalance:[0 1 2]
实例1 12:02:12 [rebalance] 被回收 stage2-rebalance:[2]      # 只动一个分区
实例2 12:02:13 [rebalance] 分配到 stage2-rebalance:[2]
```

`kill -9` 实例1 后约 10s（`session.timeout`），实例2 打印 `分配到 [0 1]` 接管。

对比 eager（`-cooperative=false`）：

```text
实例1 12:03:03 [rebalance] 被回收 stage2-rebalance:[0 1 2]   # 全量回收
实例1 12:03:03 [rebalance] 分配到 stage2-rebalance:[1 2]
实例2 12:03:03 [rebalance] 分配到 stage2-rebalance:[0]
```

#### rebalance 模式对比

| 模式 | 分区回收行为 | 停顿范围 | 适用场景 |
| --- | --- | --- | --- |
| **Eager（旧版）** | 所有成员**先回收全部分区**，再全量重分配 | 全组成员停消费 | 兼容老客户端、简单场景（已被淘汰） |
| **Cooperative（新版，默认）** | **两轮**：第一轮只回收"要移动"的分区，其余分区继续消费；第二轮才把移动的分区分配给新成员 | 只有涉及分区的成员停消费 | 生产环境默认，减少整体停顿 |
| **静态成员（Static Membership）** | 配合 `group.instance.id`，成员在 `session.timeout` 内重启后**直接拿回原分区**，不触发全组 rebalance | 几乎不停顿 | 部署频繁滚动重启的消费组（K8s  Pod 重建、发布场景） |

核心差异：

- **Eager vs Cooperative**：Eager 是「先全停再分」，Cooperative 是「只动需要动的分区」。Cooperative 的两轮协议让没被移动的分区继续消费，停顿时间从「全组」缩小到「只涉及分区」。
- **静态成员**：不是一种 rebalance 协议，而是**让 rebalance 不发生**——成员用固定的 `instance.id` 标识自己，协调器记住"这个成员该持有哪些分区"，重启后直接恢复，其他成员无感。

#### 静态成员实测

```bash
# 两个终端，同一个 instance-id
go run ./examples/rebalance -group rb1 -instance-id c1
go run ./examples/rebalance -group rb1 -instance-id c2
```

`kill -9` 实例1 后在 `session.timeout` 内用同一个 instance id 重启，直接拿回 `[0 1]`，另一个成员**没有任何 rebalance 事件**——这就是静态成员减少 rebalance 的价值。

> 注意：franz-go 不强制 Java 客户端的 `max.poll.interval.ms`（心跳在后台线程），所以「处理太慢被踢出」这里用「进程被 kill + session timeout」来复现。

### 4. 吞吐与压缩：`examples/throughput`

```bash
go run ./examples/throughput -mode sync  -count 2000
go run ./examples/throughput -mode batch -count 20000 -compression none
go run ./examples/throughput -mode batch -count 20000 -compression zstd
```

本机实测（256B/条）：

| 模式 | 条数 | 耗时 | 吞吐 |
| --- | --- | --- | --- |
| 逐条同步 `sync` | 2000 | 4.49s | 445 msg/s，0.11 MB/s |
| 批量 `batch`，不压缩 | 20000 | 0.13s | 156858 msg/s，38.30 MB/s |
| 批量 `batch`，zstd | 20000 | 0.09s | 224510 msg/s，54.81 MB/s |

结论：同步逐条发送被网络往返卡死；攒批（`linger` + `batch`）带来两个数量级提升；压缩在低熵数据上还能再省带宽、提吞吐。代价是延迟变大（linger 5ms）与 CPU 占用。

### 5. 多副本、leader 故障与 ISR：`examples/replication`

```bash
go run ./examples/replication -duration 90s
# 另一个终端
./deploy/kafka.sh stop-broker 2     # 观察 ISR 收缩 + leader 迁移
./deploy/kafka.sh start-broker 2    # 观察 ISR 扩张
```

实测（RF=3，min.insync.replicas=2）：

```text
12:06:46 p0 leader=2 isr=[2,3,1]     # 停 kafka-2 前
12:06:51 p0 leader=3 isr=[3,1] leader:2→3 isr:[2,3,1]→[3,1]
12:06:51 p1 leader=3 isr=[3,1] isr:[3,1,2]→[3,1]
12:06:51 p2 leader=1 isr=[1,3] isr:[1,2,3]→[1,3]
12:06:51 已发送=176 失败=0            # 仍有 2 副本在线，acks=all 可写
...
恢复 kafka-2 后：p0/p1/p2 isr=[3,1,2] / [3,1,2] / [1,3,2]   # ISR 扩张回 3
```

- 优雅停机时 broker 主动退出集群，ISR **立刻**收缩（不是等 `replica.lag.time.max.ms` 超时；只有进程异常挂掉才会等超时）；
- leader 所在的 broker 停机时，controller 会从剩余 ISR 中选新 leader；
- `min.insync.replicas=2` 时停 1 个 broker 仍可写；把某个 topic 的 `min.insync.replicas` 调成 3 再停 1 个 broker：

```bash
./deploy/kafka.sh cli kafka-configs.sh --bootstrap-server localhost:19092 \
  --alter --entity-type topics --entity-name stage2-strict --add-config min.insync.replicas=3
./deploy/kafka.sh stop-broker 2
```

实测：发送条数停在 106 不再增长，随后 30 条失败，客户端报
`records have timed out before they were able to be produced`——底层是 broker 一直返回 `NOT_ENOUGH_REPLICAS`，客户端重试到 `delivery.timeout` 才放弃。恢复 broker 后 ISR 回到 3，写入恢复。

### 6. compaction：`examples/compaction`

> compaction 的完整机制（与 retention 的区别、segment 与活跃段、cleaner 四步工作流、offsetMap、tombstone、`min.cleanable.dirty.ratio`）见 [docs/compaction.md](docs/compaction.md)。

```bash
go run ./examples/compaction
```

实测（3 个 key × 4 个版本 = 12 条）：

```text
已写入第 1..4 版（3 个 key）
等待 compaction …
压缩后从头消费，共 4 条：
  partition=0 offset=9   key=key-0 value=value-v4
  partition=0 offset=10  key=key-1 value=value-v4
  partition=0 offset=11  key=key-2 value=value-v4
  partition=0 offset=12  key=__roll__ value=roll
```

结论：

- 每个 key 只剩最新值，旧版本被清理，**offset 不连续是正常的**（compaction 删消息不复用 offset）；
- **活跃 segment 永远不会被压缩**，所以最后要写一条 `__roll__` 把最后一个 segment 顶成非活跃段，否则最新版本所在的 segment 一直不参与压缩（第一版实验就卡在这里，只清到 v3）；
- 相关配置：`cleanup.policy=compact`、`min.cleanable.dirty.ratio=0.01`、`segment.ms=1s`（本实验为了快速触发），broker 侧 `log.cleaner.backoff.ms=2000`。

### 7. retention（按时间删除）：`examples/retention`

```bash
go run ./examples/retention -count 20
```

实测（`retention.ms=10000`，`segment.ms=1s`，broker 每 5s 检查一次）：

```text
已重建 topic=demo-retention（cleanup.policy=delete, retention.ms=10000, segment.ms=1s）
写入 20 条后：partition=0 start=0 end=20
等待旧 segment 被删除 …
  12:34:34 partition=0 start=0 end=20
  12:34:49 partition=0 start=20 end=20
从头消费只能读到 0 条（原始写入 20 条）
```

结论：retention 以 **segment 为单位整段删除**，`log-start-offset` 从 0 前移到 20，旧数据不可再读；最后写入的活跃 segment 在过期前会保留，所以删除后不一定立刻清零。

## 四、命令行观察

```bash
# 分区起止位点（配合 producer 重复运行，看位点只增不减）
./deploy/kafka.sh cli kafka-get-offsets.sh --bootstrap-server localhost:19092 --topic demo-basic

# 分区 leader / ISR / 副本
./deploy/kafka.sh cli kafka-topics.sh --bootstrap-server localhost:19092 --describe --topic stage2-replication

# 消费组位点与 LAG
./deploy/kafka.sh cli kafka-consumer-groups.sh --bootstrap-server localhost:19092 --group g1 --describe

# KRaft controller quorum（阶段三会细讲）
./deploy/kafka.sh cli kafka-metadata-quorum.sh --bootstrap-server localhost:19092 describe --status

# 事务状态内部 topic
./deploy/kafka.sh cli kafka-topics.sh --bootstrap-server localhost:19092 --describe --topic __transaction_state
```

## 五、常见问题

- **`Cannot connect to Podman` / `connection refused`**：虚拟机没启动，先 `podman machine start`。
- **多地址连接报 `broker closed the connection immediately during api versions negotiation`**：检查传给 franz-go 的地址。`kgo.SeedBrokers` **不会按逗号拆分字符串**，必须写 `kgo.SeedBrokers(strings.Split(brokers, ",")...)`，否则整个 `"a,b,c"` 会被当成一个主机名（本项目的示例都已修正）。
- **停/启 broker 后客户端短暂失败**：leader 迁移、ISR 收缩需要几秒；客户端会自动重连，`replication` 示例里能看到恢复过程。
- **`UNKNOWN_TOPIC_OR_PARTITION`**：topic 还没建好或元数据没刷新，先跑 `examples/admin`。
- **日志里出现 `NOT_ENOUGH_REPLICAS` / 写入超时**：ISR 里可写的副本数小于 `min.insync.replicas`，把停掉的 broker 拉回来即可。
- **第一次 `go run` 很慢**：需要下载依赖；franz-go 1.22 要求 Go ≥ 1.26，会自动下载 toolchain。
- **数据想推倒重来**：`./deploy/kafka.sh clean && ./deploy/kafka.sh start`。

## 六、下一步

按 [docs/roadmap.md](docs/roadmap.md) 进入阶段三：日志存储与索引、ISR/HW/LEO、controller 选举、`__consumer_offsets` 与组协调、事务实现细节。
3 节点集群已经就位，`deploy/kafka.sh stop-broker` 可以直接用来做 controller 选举和 leader 故障实验。
