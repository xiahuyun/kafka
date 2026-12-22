# Kafka 学习项目

纯自学用途：用 Go 代码练「会用」，用本地 3 节点集群和日志文件看「原理」。
不研究 Kafka 源码本身。

- 学习路线（三个阶段 + 配套实验）：[docs/roadmap.md](docs/roadmap.md)
- 当前进度：**阶段一（基本用法）已完成**，**阶段二（高级特性）已完成**，**阶段三（底层原理）已完成**

## 本机环境

| 项目 | 本机情况 |
| --- | --- |
| 容器工具 | podman 5.3.1（applehv 虚拟机，rootless），**没有 docker / colima** |
| Kafka | `apache/kafka:3.9.1`，**3 节点 KRaft**（每个节点 broker + controller，controller quorum 3 副本，无 ZooKeeper） |
| 宿主机端口 | kafka-1→`19092`，kafka-2→`19094`，kafka-3→`19095` |
| 副本配置 | `default.replication.factor=3`、`min.insync.replicas=2`、`unclean.leader.election.enable=false` |
| JMX | 每个节点在容器内开了 JMX（registry `9100+节点号`、RMI `9200+节点号`，不映射到宿主机），用于直接读 `LogEndOffset` 等指标 |
| 请求线程 | 默认 `num.io.threads=8`、`num.network.threads=3`，可用 `KAFKA_NUM_IO_THREADS=2 ./deploy/kafka.sh start` 覆盖做对照实验 |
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
│   ├── retention/            # 阶段二：按时间过期删除（retention.ms）
│   ├── storage/              # 阶段三：按任意 offset 精确消费 + log start/LEO
│   ├── isr/                  # 阶段三：HW/LEO/ISR 观察（配合冻结 follower）
│   ├── controller/           # 阶段三：controller 切换与 KRaft quorum 状态
│   ├── offsets/              # 阶段三：直接解码 __consumer_offsets 里的位点记录
│   └── metrics/              # 阶段三：直接读 broker 报的 HW / LSO / ISR（Fetch 响应）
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
# 注意：这 6 条消息按 key 哈希只会落到部分分区，demo-fs-0 很可能是 0 字节
podman exec kafka-1 sh -c 'for p in 0 1 2; do echo -n "demo-fs-$p: "; stat -c%s /var/lib/kafka/data/demo-fs-$p/00000000000000000000.log; done'
# demo-fs-0: 0
# demo-fs-1: 174
# demo-fs-2: 348

podman exec kafka-1 /opt/kafka/bin/kafka-dump-log.sh \
  --files /var/lib/kafka/data/demo-fs-1/00000000000000000000.log --print-data-log
```

删 topic 并不是立刻 `rm -rf`，而是两阶段：controller 先通知各 broker 把目录改名成
`demo-partition-0.<uuid>-delete`，再等 `file.delete.delay.ms`（默认 60s）才真正删文件。
所以刚删完能看到 `-delete` 目录，实测约 6 分钟后再看已经彻底消失。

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

- 开启幂等：`producerId: 1000 producerEpoch: 0 baseSequence: 0 / 1` —— 同一 producer、分区内序列号连续
  （PID 由 broker 按 producer 创建顺序分配，具体数值会变，关键是 **不是 -1** 且 seq 连续）；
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

# 关闭幂等（本次自检落盘 18 条）
broker 上实际落盘 18 条：
  partition=0 offset=0 … offset=17  全部是 key=biz-key-1 value=payload-once
```

> 条数取决于这次重试了几轮（第一次实测是 10 条），但一定远多于 1 条。

结论：

- **关闭幂等**：客户端每次重试都真的追加一次，同一 payload 落了 18 条（offset 0–17），客户端却只看到一次「成功」；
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

实测结论（commit，干净的 topic 上第一次跑）：

```text
事务内写入 topic=tx-out-a partition=2 offset=0（事务里写了 2 条到 tx-out-a、1 条到 tx-out-b）
事务尚未结束时的可见性：
  read_committed 读到 0 条（未结束事务的数据被 LSO 挡住）
  read_uncommitted 读到 2 条（能看到未提交/未决的事务数据）
提交事务
事务结束后 topic=tx-out-a：read_committed=2 条，read_uncommitted=2 条
```

> 示例是往同一批 topic 追加写的，重跑第二次时 `read_committed` 会读到上次已提交的条数。
> 判断方法看差值：未结束事务新写的 2 条只会出现在 `read_uncommitted` 里。

实测结论（abort，同样是干净 topic）：事务结束后 `read_committed` 仍是 **0 条**（中止的批次不可见），
`read_uncommitted` 是 **2 条**（脏数据还在日志里，只是被 abort marker 标记掉了）。

EOS 实测（需要先给输入 topic 造 6 条数据，消费者不会自动建 topic）：

```bash
go run ./examples/producer -topic tx-in -count 6 -keys 6
go run ./examples/transaction -mode eos
```

```text
本轮 poll 到 3 条，写入输出并提交事务（输出与位点同时生效）   # 跑两轮
消费组 tx-eos-group 已提交位点：partition=1 offset=3 / partition=2 offset=3
```

`-fail` 要在「位点没提交」的前提下才看得出效果，所以先把组删掉（等价重置位点）再跑：

```bash
./deploy/kafka.sh cli kafka-consumer-groups.sh --bootstrap-server localhost:19092 --delete --group tx-eos-group
go run ./examples/transaction -mode eos -fail
```

实测：

```text
本轮 poll 到 3 条，写入输出后中止事务（输出与位点都不生效）   # 两轮，共 6 条
消费组 tx-eos-group 已提交位点：                    # 为空：一条位点都没提交
tx-out-a：read_committed=0 条，read_uncommitted=6 条
```

然后再跑一次正常的 `-mode eos`：位点变成 3/3，输出 `read_committed=6 条`、`read_uncommitted=12 条`（6 条中止 + 6 条提交）。
这 6 条输入被重新处理了一次，正是因为上一次的位点没有生效 —— **输出与位点要么都生效，要么都不生效**。

踩坑记录（很重要）：`CommitRecords` 走的是普通 `OffsetCommit`，**不参与事务**，用它提交位点在 abort 后会真的把位点推进（实测位点从 3 跳到 4/6，导致数据被跳过）。正确做法是用 `kgo.NewGroupTransactSession`，`End()` 会把本轮 poll 的位点作为 `TxnOffsetCommit` 一起提交（等价 Java 的 `sendOffsetsToTransaction`）。

### 3. rebalance：cooperative / eager / 静态成员 / 被踢出

```bash
# 先造数据：消费者不会自动建 topic，topic 必须先存在，否则实例启动后一直没分配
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

`kill -9` 实例2 后约 10s（`session.timeout`），实例1 打印 `分配到 [2]` 把它那部分拿回来。

对比 eager（`-cooperative=false`）：

```text
实例1 12:03:03 [rebalance] 被回收 stage2-rebalance:[0 1 2]   # 全量回收
实例1 12:03:03 [rebalance] 分配到 stage2-rebalance:[0]
实例2 12:03:03 [rebalance] 分配到 stage2-rebalance:[1 2]
```

（谁拿哪几个分区由分配策略的平衡结果决定，每次可能不同；不变的是「先全部回收再重新分配」。）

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
| 逐条同步 `sync` | 2000 | 3.18s | 630 msg/s，0.15 MB/s |
| 批量 `batch`，不压缩 | 20000 | 0.28s | 70685 msg/s，17.26 MB/s |
| 批量 `batch`，zstd | 20000 | 0.09s | 225703 msg/s，55.10 MB/s |

> 表里是自检重跑的数据（宿主机经 podman 端口转发，数字会随机器负载波动；第一次实测 batch+none 是 156858 msg/s）。
> 结论只看量级：批量比同步快两个数量级，压缩在低熵数据上还能再提吞吐。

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
10:24:06 p0 leader=1 isr=[1,2,3]     # 停 kafka-2 前：三个分区 leader 分别是 1/2/3
10:24:08 p0 leader=1 isr=[1,3] isr:[1,2,3]→[1,3]
10:24:08 p1 leader=3 isr=[3,1] leader:2→3 isr:[2,3,1]→[3,1]
10:24:08 p2 leader=3 isr=[3,1] isr:[3,1,2]→[3,1]
10:24:08 已发送=69 失败=0              # 仍有 2 副本在线，acks=all 可写
...
10:24:26 p1 isr=[3,1]→[3,1,2]         # 恢复 kafka-2 后 ISR 扩张
10:24:32 p0 isr=[1,3]→[1,3,2]
10:24:48 已发送=269 失败=0
```

- 优雅停机时 broker 主动退出集群，ISR **立刻**收缩（不是等 `replica.lag.time.max.ms` 超时；只有进程异常挂掉才会等超时）；
- leader 所在的 broker 停机时，controller 会从剩余 ISR 中选新 leader；
- `min.insync.replicas=2` 时停 1 个 broker 仍可写；把 `min.insync.replicas` 改成 3 再停 1 个 broker 就写不进去了
  （注意 `examples/replication -min-isr 3` 只在**建 topic 时**生效，topic 已存在要用 `kafka-configs --alter` 改）：

```bash
./deploy/kafka.sh cli kafka-configs.sh --bootstrap-server localhost:19092 \
  --alter --entity-type topics --entity-name stage2-replication --add-config min.insync.replicas=3
./deploy/kafka.sh stop-broker 2
```

实测：发送条数停在 62 不再增长，随后累计 45 次失败，客户端报
`records have timed out before they were able to be produced`——底层是 broker 一直返回 `NOT_ENOUGH_REPLICAS`，客户端重试到 `delivery.timeout` 才放弃。恢复 broker 后 ISR 回到 3，写入继续（62 → 90 → 100）。

```bash
# 实验完记得改回去
./deploy/kafka.sh cli kafka-configs.sh --bootstrap-server localhost:19092 \
  --alter --entity-type topics --entity-name stage2-replication --delete-config min.insync.replicas
```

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

## 四、阶段三：底层原理（已实测）

原则：每个原理都用「改一个配置 + 进容器看文件 + 一条命令行 + 少量 Go 代码」去验证，结论全部来自本机实跑输出。

### 1. 日志 segment 与稀疏索引：`examples/storage`

建一个 segment 很小的 topic，让写入把日志切成很多段：

```bash
./deploy/kafka.sh cli kafka-topics.sh --bootstrap-server localhost:19092 \
  --create --topic stage3-seg --partitions 1 --replication-factor 3 \
  --config segment.bytes=1048576 --config segment.ms=60000 --config index.interval.bytes=4096

./deploy/kafka.sh cli kafka-producer-perf-test.sh --topic stage3-seg \
  --num-records 20000 --record-size 1024 --throughput -1 \
  --producer-props bootstrap.servers=localhost:19092 acks=all
```

三个 broker 上都有一份副本，目录长得一样（`ls -l /var/lib/kafka/data/stage3-seg-0/`，节选）：

```text
00000000000000000000.log   1042252     ← 文件名 = 这段的第一条 offset
00000000000000000000.index     528
00000000000000000000.timeindex 336       # 时间戳索引，条目数跟着时间戳分布变
00000000000000001005.log   1042252     ← 1005 条之后滚出新段
00000000000000001005.index     528
...
00000000000000019095.log    938586     ← 活跃段（还没写满，不滚）
00000000000000019095.index 10485760    ← 活跃段的索引文件被预分配成 10MB
```

- 20000 条 × 1KB → 20 个 segment，每段 1005 条 / 1042252 字节，正好卡在 `segment.bytes=1MB` 上；
- segment 只在「写满 + 再追加」时滚动，所以活跃段（19095）比 1MB 略小；
- 段滚完之后索引文件会被裁回真实大小（528B），活跃段的索引才是预分配的 10MB。

稀疏索引到底有多稀疏：把 9045 段的 `.index` 按大端解出来（每条 8 字节 = 相对 offset + 物理位置）：

```bash
podman exec kafka-1 od -An -tu4 --endian=big -w8 -N48 /var/lib/kafka/data/stage3-seg-0/00000000000000009045.index
#     29      15556
#     44      31112
#     59      46668
#     74      62224
#     89      77780
#    104      93336
podman exec kafka-1 sh -c 'echo $(( $(stat -c%s /var/lib/kafka/data/stage3-seg-0/00000000000000009045.index) / 8 ))'
# 66
```

- 该段 1005 条记录，只留 **66 个索引项**：每 ~15 条（= 一个 ~15KB 的 batch）才记一个「offset → 文件位置」；
- 第一个索引项 `(29, 15556)`：相对 offset 29 即绝对 9074，位置 15556 —— 与 dump 出来的第一个 batch 完全对应：

```text
Log starting offset: 9045
baseOffset: 9045 lastOffset: 9059 count: 15 ... position: 0 size: 15556
```

所以读 offset=9080 时，broker 先在 `.index` 里二分找到 `(29, 15556)`，再从 15556 顺序扫到 9080，不用从文件头开始 —— 这就是「任意 offset 都能定位」。

Go 侧验证（[examples/storage](examples/storage/main.go)）：

```bash
go run ./examples/storage -topic stage3-seg                      # 从 start 读 5 条，打印 start/LEO
go run ./examples/storage -topic stage3-seg -offset 9074 -limit 3 # 精确命中索引项指向的位置
go run ./examples/storage -topic stage3-seg -offset -2 -limit 2   # -2 = 从 LEO 开始
go run ./examples/storage -topic stage3-seg -offset 30000         # 超过 LEO
```

实测：

```text
topic=stage3-seg 各分区位点：
  partition=0  start=0  LEO(end)=20000  消息条数≈20000

从 partition=0 offset=9074 开始读：
  offset=9074   key="" valueSize=1024
  offset=9075   key="" valueSize=1024
  offset=9076   key="" valueSize=1024

从 partition=0 offset=20000 开始读： 没有读到记录（offset 可能已等于 LEO…）
起始 offset 30000 已经超过 LEO 20000
```

结论：`.log` 只追加；`.index`/`.timeindex` 是**稀疏**索引（记录粒度是 batch，不是每条消息）；offset 是逻辑位置，物理位置由索引近似定位 + 顺序扫描；段文件名就是起始 offset，所以「删了哪些数据」看目录就能知道。

### 2. HW / LEO / ISR：`examples/isr`

topic 用 1 分区 3 副本、`min.insync.replicas=1`，方便用 `acks=1` 写出「leader 已落盘、HW 还没推进」的窗口：

```bash
./deploy/kafka.sh cli kafka-topics.sh --bootstrap-server localhost:19092 \
  --create --topic stage3-hw --partitions 1 --replication-factor 3 \
  --config min.insync.replicas=1
```

`examples/isr` 有两个模式：`-mode produce`（按 `-acks` 写入）和 `-mode status`（打印 leader/ISR/LEO，并从 start 消费一遍数出「实际可读条数」）。

**实验 A：只冻结一个 follower**（先 `-mode status` 看 leader；本例 leader=kafka-2，冻结 follower kafka-3）：

```bash
podman pause kafka-3
go run ./examples/isr -mode produce -acks 1 -records 5 -brokers localhost:19094   # 直连 leader，避免在冻结的 broker 上重试
go run ./examples/isr -mode status  -brokers localhost:19094
./deploy/kafka.sh cli kafka-get-offsets.sh --bootstrap-server localhost:19092 --topic stage3-hw
```

实测（写入后立刻查，全新 topic）：

```text
写入 topic=stage3-hw partition=0 acks=1 共 5 条：
  第 1 条 acks=1 返回耗时=107ms offset=0
  第 2 条 acks=1 返回耗时=2ms   offset=1      … 一直到 offset=4

topic=stage3-hw partition=0
  leader=2  replicas=[2 3 1]  ISR=[2 3 1]
  logStartOffset=0  LEO(end offset)=0  其中未同步=0
  消费者从 start 开始实际可读=0 条 → 推断 HW≈0（HW=start+可读条数）

stage3-hw:0:0
```

也就是说：**5 条已经写进 leader 的日志（385 字节），但客户端查到的末尾位点和能读到的数据都是 0**。

```bash
podman exec kafka-2 sh -c 'stat -c%s /var/lib/kafka/data/stage3-hw-0/00000000000000000000.log'
# 385
```

等 `replica.lag.time.max.ms`（本集群 5s）把冻结的 follower 踢出 ISR 之后（约 12s 后查）：

```text
	Topic: stage3-hw	Partition: 0	Leader: 2	Replicas: 2,3,1	Isr: 2,1
  ISR=[2 1]
  logStartOffset=0  LEO(end offset)=5  其中未同步=0
  消费者从 start 开始实际可读=5 条 → 推断 HW≈5
```

解冻后 ISR 扩张回 `2,1,3`，副本校验也一致：

```bash
podman exec kafka-1 /opt/kafka/bin/kafka-replica-verification.sh \
  --broker-list localhost:19092,localhost:19094,localhost:19095 \
  --topics-include 'stage3-hw' --max-wait-ms 2000 --report-interval-ms 3000
# max lag is 0 for partition stage3-hw-0 at offset 8 among 1 partitions
```

**实验 B：同时冻结两个 follower**（本例就是 kafka-1、kafka-3）：

```text
写入 acks=1 共 3 条，offset 5..7（每条 1~34ms 就返回）
leader 日志继续增长，但 status 仍是：ISR=[2 1 3]、LEO(end offset)=5、可读 5 条
kafka-topics --describe → Isr: 2,1,3（一直没收缩）
```

原因在存活 broker 自己的日志里：controller quorum 3 个 voter 被冻结了 2 个，Raft 失去多数派，集群元数据写不进去，于是 ISR 变更也提交不了：

```text
[RaftManager id=2] Attempting durable transition to CandidateState(…) epoch=…, retries=…
（kafka-2 日志里这一类行反复出现，8s 内 6 次）
```

> 小坑：`./deploy/kafka.sh cli` 默认在 kafka-1 里执行，冻结 kafka-1 时它会直接报 `cannot create exec session … container is paused`，
> 这时用 `KAFKA_SHELL_BROKER=2 ./deploy/kafka.sh cli …` 换一台存活 broker。

解冻后 ISR 恢复成 `2,1,3`，`kafka-get-offsets` 立刻追到 8。

**用 broker 报的指标复核（不再靠「数能读几条」）**

上面 `examples/isr -mode status` 是靠「从 start 消费一遍，数出条数」推断 HW 的，只适合快速看个大概。
`deploy/kafka.sh` 现在给每个节点都开了 JMX，可以直接拿到每个副本自己的 LEO：

```bash
podman exec kafka-2 env -u KAFKA_JMX_OPTS /opt/kafka/bin/kafka-run-class.sh kafka.tools.JmxTool \
  --jmx-url "service:jmx:rmi://localhost:9202/jndi/rmi://localhost:9102/jmxrmi" \
  --object-name 'kafka.log:type=Log,name=LogEndOffset,topic=stage3-metrics,partition=0' --one-time true
# 1797909561632,25        ← 时间戳,LogEndOffset=25
```

> `env -u KAFKA_JMX_OPTS` 不能省：容器里带着这个环境变量，`kafka-run-class.sh` 会顺手再起一个 JMX agent，
> 抢同一个端口直接 `BindException`。

HW / LSO 不在 JMX 里，但 Fetch 响应的分区字段就是 broker 报的原始值，[examples/metrics](examples/metrics/main.go) 直接读它：

```bash
go run ./examples/metrics -topic stage3-metrics -partition 0
#   leader=1 replicas=[1 2 3] ISR=[3 1 2]（ISR 长度=3）
#   ListOffsets end offset=19（= HW）
#   Fetch(offset=19, isolation=uncommitted) → HighWatermark=19 LastStableOffset=19 LogStartOffset=0
```

这里有个坑：Fetch 请求必须用 `ReplicaID=-1`（普通消费者），`>=0` 会被当成 follower 拉取，响应里的位点字段全是 -1；
新版本 Fetch 还用 topic id 定位，所以要把元数据里的 `TopicID` 一起带上。

开着 `acks=1` 连续写、中途冻结一个 follower，同一时刻抓到：

```text
JMX  LEO: kafka-1(leader)=25  kafka-3=25   kafka-2 冻结中，查不到
Fetch:    HighWatermark=19  LastStableOffset=19  LogStartOffset=0
          ISR=[3 1 2]
```

即 **LEO=25 > HW=19**：leader 上多出的 6 条正是因为 ISR 里的 kafka-2 还停在 19。
约 6s 后 ISR 收缩成 `[3 1]`，Fetch 返回 `HighWatermark=25`，与 LEO 相等——**HW 卡住不是消费者慢，而是 ISR 里有人没跟上**。

结论：

- **LEO 是每个副本自己日志的末尾位点（JMX 的 `LogEndOffset`），HW 是所有 ISR 副本 LEO 的最小值（Fetch 响应里直接给）**；
- 消费者/`ListOffsets` 看到的「末尾位点」是 HW，所以 `acks=1` 写成功但 follower 没跟上时，客户端能查到的 end offset 停在旧值，实际 leader 已经多写了若干条；
- ISR 收缩 = 该 follower 超过 `replica.lag.time.max.ms` 没追上，被从 ISR 移除后 HW 立刻可以前进（本实验正是靠这个才让那 5 条变得可读）；
- ISR 变更要经过 controller，**controller quorum 失去多数派时整个集群的元数据冻结**（ISR 不收缩、也不选举），但已经存在的分区仍能按旧信息读写 —— 这条在 3.7 的实验里还会看到副作用。

### 3. controller 与 KRaft quorum：`examples/controller`

```bash
# 先建 topic：controller 只管元数据、不负责建 topic 之外的写入，produce 需要目标 topic 已存在
./deploy/kafka.sh cli kafka-topics.sh --bootstrap-server localhost:19092 \
  --create --topic stage3-ctl --partitions 1 --replication-factor 3

./deploy/kafka.sh cli kafka-metadata-quorum.sh --bootstrap-server localhost:19092 describe --status
./deploy/kafka.sh cli kafka-metadata-quorum.sh --bootstrap-server localhost:19092 describe --replication
```

实测（干净集群）：

```text
ClusterId:              4L6g3nShT-eMCtK--X86sw
LeaderId:               2
LeaderEpoch:            21
HighWatermark:          3426
MaxFollowerLag:         0
CurrentVoters:          [{"id": 1, …}, {"id": 2, …}, {"id": 3, …}]

NodeId  LogEndOffset  Lag  Status
2       3429          0    Leader
1       3429          0    Follower
3       3429          0    Follower
```

`LeaderId` 就是 active controller（Raft leader）。它自己也是一份日志，落在每个节点的 `__cluster_metadata-0/`：

```text
00000000000000000000.log    237994       # 元数据日志（topic 创建、ISR 变更、leader 选举都在这里）
00000000000000000000.index  10485760
00000000000000000000.timeindex
meta.properties: cluster.id=4L6g3nShT-eMCtK--X86sw / directory.id=W7UntU… / node.id=1
```

> 集群跑久了、或者 Raft 触发快照之后，这个目录里还会多出 `*.snapshot` 与 `*-000000000N.checkpoint`（首次实测时是 5.5MB 日志 + 快照）。

写入过程中停掉 active controller（[examples/controller](examples/controller/main.go) 每 300ms 写一条，并每 3s 打一次 controller id + `DescribeQuorum`）：

```bash
go run ./examples/controller -duration 80s      # 另一个终端：
./deploy/kafka.sh stop-broker 1                 # 换成当时的 active controller
```

实测（节选）：

```text
元数据：controller=1 brokers=[1@localhost:19092 2@localhost:19094 3@localhost:19095]
  quorum：active controller=1 epoch=22 HW=4011
元数据：controller=3 brokers=[1@localhost:19092 2@localhost:19094 3@localhost:19095]
  quorum：active controller=2 epoch=23 HW=4413      ← 停掉 kafka-1 之后
    voter 1 LEO=-1                                  ← 挂掉的 voter 已无 LEO
写入成功 255 条，写入失败 0 条，最大耗时 539ms
```

- 元数据里的 `controller` 会在 1/3 之间跳（每个 broker 各自缓存、Raft 传播有延迟），真正权威的是 `DescribeQuorum` 的 active controller；
- active controller 从 1 换成 2，`LeaderEpoch` 22 → 23，`voter 1 LEO=-1`；
- **produce 完全不经过 controller**，所以切换期间写入零失败（这 255 条只依赖 topic 已有分区的 leader）。

反证：如果 topic 还没建（需要 controller 才能建），produce 会失败并卡住重试。自检时先跑示例、后建 topic，结果：

```text
[10:31:14.220] 写入失败 耗时=1.074s  错误=UNKNOWN_TOPIC_OR_PARTITION: This server does not host this topic-partition.
[10:31:29.997] 写入失败 耗时=15.476s 错误=UNKNOWN_TOPIC_OR_PARTITION: This server does not host this topic-partition.
```

结论：controller 是「元数据的唯一写入者」——建删 topic、分区 leader 选举、ISR 变更都要它；数据面（produce/fetch）只要 leader 在就能继续。KRaft 用 Raft 把这份元数据日志复制到 quorum，多数派存活才能改元数据。

### 4. `__consumer_offsets` 与组协调器：`examples/offsets`

先跑一次消费组产生位点提交：

```bash
go run ./examples/producer -topic demo-group -count 9 -keys 9
go run ./examples/group -topic demo-group -group stage3-g1 -timeout 12s
./deploy/kafka.sh cli kafka-consumer-groups.sh --bootstrap-server localhost:19092 --group stage3-g1 --describe
./deploy/kafka.sh cli kafka-consumer-groups.sh --bootstrap-server localhost:19092 --group stage3-g1 --describe --state
```

```text
GROUP      TOPIC       PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG
stage3-g1  demo-group  0          1               1               0
stage3-g1  demo-group  1          3               3               0
stage3-g1  demo-group  2          5               5               0

GROUP        COORDINATOR (ID)  STATE
stage3-g1    kafka-3:19092 (3) Empty
```

> `--state` 必须和 `--describe` 一起用（单独写会被参数解析拒绝）。

coordinator 不是随机的：`partition = abs(hash(groupId)) % 50`，该分区的 leader 就是这组的 coordinator。

```bash
python3 -c "…" # Java 版 String.hashCode('stage3-g1') = 1835858050 → abs()%50 = 0
./deploy/kafka.sh cli kafka-topics.sh --bootstrap-server localhost:19092 --describe --topic __consumer_offsets | grep "Partition: 0"
# Topic: __consumer_offsets  Partition: 0  Leader: 3  Replicas: 2,3,1  Isr: 3,2,1
```

分区 0 的 leader 是 3，正好就是 `--state` 里显示的 coordinator kafka-3。

把位点当普通消息读出来（Java formatter）：

```bash
./deploy/kafka.sh cli kafka-console-consumer.sh --bootstrap-server localhost:19092 \
  --topic __consumer_offsets --partition 0 --from-beginning --max-messages 400 --timeout-ms 6000 \
  --formatter "kafka.coordinator.group.GroupMetadataManager\$OffsetsMessageFormatter"
```

```text
[stage3-g1,demo-group,2]::OffsetAndMetadata(offset=5, leaderEpoch=Optional[0], metadata=kgo-e2ed0db2-…, commitTimestamp=1797903776224, …)
[stage3-g1,demo-group,1]::OffsetAndMetadata(offset=3, …)
[stage3-g1,demo-group,0]::OffsetAndMetadata(offset=1, …)
```

[examples/offsets](examples/offsets/main.go) 不依赖 Java，自己解 key/value 二进制：

```bash
go run ./examples/offsets -group stage3-g1
# partition=0 offset=9 group=stage3-g1 topic=demo-group p=0 提交位点=1 leaderEpoch=0 metadata="kgo-…" 提交时间=09:42:57.059
```

- key 是 29 字节：`version(2) + group(2+9) + topic(2+10) + partition(4)`；
- value 是 64 字节：`version(2) + offset(8) + leaderEpoch(4) + metadata(2+40) + commitTimestamp(8)`；
- 解出来的 `p=0/1/2 提交位点=1/3/5` 与 `--describe` 的 `CURRENT-OFFSET` 完全一致（Java formatter 的输出也能对上）；
- 这个内部 topic 是 `cleanup.policy=compact`（只保留每个 key 的最新值），所以「位点提交」在磁盘上就是不断追加、再被压缩的消息。

结论：位点 = 一条写到 `__consumer_offsets` 的普通消息；key 由 `(group, topic, partition)` 构成，value 是位点 + 元数据；组用 `groupId` 哈希到固定分区，因此**每个组的协调器是确定的**，换 coordinator 只有两种原因：该分区 leader 迁移，或者 `__consumer_offsets` 分区数变了。

### 5. 事务的内部实现

先跑一次提交、一次中止（复用阶段二的示例）：

```bash
go run ./examples/transaction -mode commit -topic-a tx3-a -topic-b tx3-b
go run ./examples/transaction -mode abort  -topic-a tx3-c -topic-b tx3-d
```

dump 事务输出 topic 的日志，能看到「数据 batch + 控制 batch」：

```bash
podman exec kafka-1 /opt/kafka/bin/kafka-dump-log.sh \
  --files /var/lib/kafka/data/tx3-a-2/00000000000000000000.log --print-data-log
```

```text
baseOffset: 0 lastOffset: 1 count: 2 producerId: 5 producerEpoch: 4 isTransactional: true isControl: false position: 0 size: 106
baseOffset: 2 lastOffset: 2 count: 1 baseSequence: -1 producerId: 5 producerEpoch: 4 isTransactional: true isControl: true position: 106 size: 78
| offset: 2 … keySize: 4 valueSize: 6 … endTxnMarker: COMMIT coordinatorEpoch: 2
```

abort 的那次（tx3-c）：

```text
| offset: 2 … endTxnMarker: ABORT coordinatorEpoch: 2
（producerEpoch 从 4 变成 5：每开一个新事务 epoch 就递增）
```

> `producerId` / `coordinatorEpoch` 的具体数值取决于这是第几个 producer、协调器换过几次，关注点是「数据 batch 带 `isTransactional` + 事务末尾一条 `isControl` batch」。

- 控制 batch 只有 1 条记录、`baseSequence=-1`、不带业务数据，value 只有 6 字节（version + marker 类型 + coordinator epoch）；
- marker 写进**每个参与的分区**（tx3-a-2 和 tx3-b-2 各有一条），这就是「一次事务的提交状态变成多条控制记录」；
- 在 marker 落盘之前，这些分区上属于该事务的 LSO 之前的消息对 `read_committed` 不可见（阶段二实测：未提交时 `read_committed=0`、`read_uncommitted=2`）。

事务协调器自己的状态在 `__transaction_state`（50 分区，`cleanup.policy=compact`）：

```bash
podman exec kafka-1 /opt/kafka/bin/kafka-dump-log.sh \
  --files /var/lib/kafka/data/__transaction_state-38/00000000000000000000.log --print-data-log | tail -2
```

```text
| offset: 26 … key: tx-demo payload: <二进制：超时时间 / 状态 / 涉及的分区列表>
```

- `tx-demo` 落在 `__transaction_state-38`（`transactional.id` 哈希；同一个 id 每次都落在同一分区），本次自检时该分区累计 27 个 batch —— 事务的每次状态迁移（Ongoing → PrepareCommit → CompleteCommit）都追加一条，靠 compact 只留最新状态；
- `transactional.id` 绑定 producer，重启后用同一个 id 能拿回未完成的事务（`InitProducerId` 会递增 epoch，把旧会话 fence 掉）。

结论：事务 = 「数据 batch 带 `isTransactional` 标记」+「写完数据再写控制 marker」+「协调器在 `__transaction_state` 记录状态」。`read_committed` 消费者读到的边界是 LSO（第一条未结束事务的位置），`read_uncommitted` 能越过 LSO 读到脏数据。

### 6. 请求模型与零拷贝

先确认 broker 的线程配置（本集群用默认值）和真实线程：

```bash
./deploy/kafka.sh cli kafka-configs.sh --bootstrap-server localhost:19092 \
  --entity-type brokers --entity-name 1 --describe --all | grep -E "num.io.threads|num.network.threads|num.replica.fetchers"
# num.io.threads=8  num.network.threads=3  num.replica.fetchers=1

podman exec kafka-1 kill -3 1     # SIGQUIT → 线程 dump 进容器日志
podman logs --tail 4000 kafka-1 | grep -oE '"data-plane-kafka-[a-z-]+-?[0-9]*' | sort | uniq -c
```

```text
   9 data-plane-kafka-network-thread-1          ← 3 套 listener × 3 线程
   3 data-plane-kafka-socket-acceptor-          ← 每个 listener 1 个 acceptor
   8 data-plane-kafka-request-handler-0..7      ← 对应 num.io.threads=8
```

即 Acceptor（每 listener 一个）→ network 线程（读写 socket、排队请求）→ request queue → io 线程（真正读日志/写日志）→ response。

**调 `num.io.threads` 做对照压测**（8 是默认值，脚本用 `KAFKA_NUM_IO_THREADS` 覆盖；每次都是重建容器、数据卷保留）：

```bash
KAFKA_NUM_IO_THREADS=2 ./deploy/kafka.sh stop && KAFKA_NUM_IO_THREADS=2 ./deploy/kafka.sh start
# 客户端放在 kafka-1 容器里直连 localhost:19092，避开宿主机端口转发的抖动
podman exec -e KAFKA_JMX_OPTS= kafka-1 /opt/kafka/bin/kafka-producer-perf-test.sh --topic stage3-io \
  --num-records 200000 --record-size 1024 --throughput -1 \
  --producer-props bootstrap.servers=localhost:19092 acks=1 compression.type=none
podman exec -e KAFKA_JMX_OPTS= kafka-1 /opt/kafka/bin/kafka-consumer-perf-test.sh \
  --bootstrap-server localhost:19092 --topic stage3-io --messages 200000
```

实测（每档跑一次，io=16 额外重复两次看波动）：

| `num.io.threads` | 写入 | 读取 | 线程 dump 里的 request-handler 数 |
| --- | --- | --- | --- |
| 2 | 35657 rec/s（34.82 MB/s） | 208 MB/s | 2 |
| 8（默认） | 23886 rec/s（23.33 MB/s） | 210 MB/s | 8 |
| 16 | 32648 / 36798 / 33222 rec/s（31.88–35.94 MB/s） | 213 MB/s | 16 |

结论：**在这台机器上 io 线程数对吞吐没有可观测的正相关**——读取完全一样（208–213 MB/s），写入在 24k–37k rec/s 之间波动，
而同一配置（io=16）重复跑就有 32k→37k 的波动，说明测量噪声比配置差异还大。原因是这套负载根本没打到 io 线程：
数据先进页缓存、副本走内部 listener、客户端还在同一台 broker 上，瓶颈是单机 CPU/GC 和网络栈，不是磁盘 IO。
真实环境下 io 线程的意义在于「并发处理多个 partition 的读写/刷盘/flush」，只有当请求真的阻塞在磁盘上时才需要调大。

吞吐与页缓存（写 300MB 再立刻读，全部落在同一台机器上）：

```bash
podman machine ssh -- free -m
./deploy/kafka.sh cli kafka-producer-perf-test.sh --topic stage3-rw \
  --num-records 300000 --record-size 1024 --throughput -1 \
  --producer-props bootstrap.servers=localhost:19092 acks=1 compression.type=none
podman machine ssh -- free -m
./deploy/kafka.sh cli kafka-consumer-perf-test.sh --bootstrap-server localhost:19092 --topic stage3-rw --messages 300000
```

实测（自检重跑；吞吐随机器负载波动，看量级和内存变化即可）：

```text
写入：300000 records sent, 8212 records/sec (8.02 MB/sec), 3423ms avg latency
内存（写之前）：Mem 5900 used 1737 free 3101 buff/cache 1212
内存（写之后）：Mem 5900 used 1880 free 2063 buff/cache 2108      ← buff/cache +896MB
读取：data.consumed.in.MB 292.9688 / 2.705s = 108.31 MB/s（fetch 133.29 MB/s）
kafka-1 java RSS = 449MB（-Xmx512m）
```

> 首次实测是写入 17312 records/s、读取 125.68 MB/s —— 宿主机经 podman 端口转发，绝对数字会变，
> 但两次的 `buff/cache` 增量都正好是 895MB 左右（3 副本 × 293MB）。

对得上：写入 293MB、3 副本 → 约 879MB 落盘，`buff/cache` 涨了 896MB；JVM 堆没变（还是 449MB RSS，受 `-Xmx512m` 限制）。**消息不进 Java 堆，进的是内核页缓存**，读的时候直接命中缓存，所以速度远超磁盘。

零拷贝没法直接观测，但可以这样推断：fetch 路径上 broker 用 `FileChannel.transferTo` → `sendfile(2)`，把页缓存里的数据直接送进 socket buffer，省掉两次用户态拷贝；如果数据不在页缓存里，`sendfile` 会先触发页错误把磁盘数据读进缓存，再走同一条路径。这也是「顺序写 + 页缓存 + sendfile」三件套让 Kafka 快的根本原因：
顺序追加避免随机 IO；页缓存让读写不依赖堆大小；`sendfile` 减少上下文切换和内存拷贝。

### 7. 非优雅宕机与 unclean leader 选举（数据丢失对比）

`unclean.leader.election.enable` 决定「ISR 里没有存活副本时」怎么办：允许就从落后副本里硬选一个（可用性优先，丢数据），
不允许就让分区离线（一致性优先）。要复现它，得先造出「HW 追平了、但数据只在一个副本上」的局面：

```bash
# 1) min.insync.replicas=1 + acks=1，冻结两个 follower 后写入：leader 有数据、follower 没有
# 2) 等 ISR 收缩到只剩 leader（此时 HW=LEO，这 10 条算「已提交」）
# 3) SIGKILL 掉 leader：模拟断电，不走优雅退出，数据来不及复制
```

**坑先踩给你看：3 节点全 controller 时这个实验做不出对比。** 冻结两个 follower → controller quorum 也只剩 1/3，
ISR 收缩提交不了，controller 仍然以为 follower 在 ISR 里，于是：

```text
（unclean=true） topic=stage5-unclean-a：写完 10 条（2151 字节）→ SIGKILL leader → 新 leader=2，可读 0 条，各副本 LEO=0
（unclean=false）topic=stage5-unclean-b：同样操作                   → 新 leader=3，可读 0 条，各副本 LEO=0
```

两种配置都丢了数据，因为「ISR 里还有谁」这个信息本身就是旧的 —— **unclean 只处理「ISR 全灭」，不处理「ISR 过期」**。

**正确做法：临时加一个只做 broker、不参与投票的 kafka-4**，把分区副本放到 1,2,4 上，
这样冻结 2 和 4 时 quorum（1,2,3）仍活着，ISR 能正常收缩并提交：

```bash
# 4 号节点：PROCESS_ROLES=broker，宿主机端口 19096，VOTERS 仍是 1,2,3
podman run -d --name kafka-4 --hostname kafka-4 --network kafka-net -p 19096:9092 \
  -v kafka-4-data:/var/lib/kafka/data:Z -e CLUSTER_ID=4L6g3nShT-eMCtK--X86sw \
  -e KAFKA_NODE_ID=4 -e KAFKA_PROCESS_ROLES=broker \
  -e KAFKA_LISTENERS="INTERNAL://:19092,EXTERNAL://:9092" \
  -e KAFKA_ADVERTISED_LISTENERS="INTERNAL://kafka-4:19092,EXTERNAL://localhost:19096" \
  -e KAFKA_INTER_BROKER_LISTENER_NAME=INTERNAL -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
  -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP="INTERNAL:PLAINTEXT,EXTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT" \
  -e KAFKA_CONTROLLER_QUORUM_VOTERS="1@kafka-1:9093,2@kafka-2:9093,3@kafka-3:9093" \
  -e KAFKA_LOG_DIRS=/var/lib/kafka/data docker.io/apache/kafka:3.9.1

# 单分区、副本顺序 1,2,4（注意 --replica-assignment 用冒号分隔分区内的副本）
./deploy/kafka.sh cli kafka-topics.sh --bootstrap-server localhost:19092 --create \
  --topic stage5-clean --replica-assignment 1:2:4 \
  --config unclean.leader.election.enable=true --config min.insync.replicas=1
```

实测（同一套步骤，只改 `unclean.leader.election.enable`）：

| 配置 | 写入后 ISR | SIGKILL leader 后 | 新 leader | 消费者可读 | 老 leader 回来后各副本 LEO |
| --- | --- | --- | --- | --- | --- |
| `true` | `[1]`（leader 有 10 条，2151 字节） | 从落后副本中硬选 | 2 | **0 条（数据丢了）** | 0 / 0 / 0 —— 老 leader 的 10 条被截断 |
| `false` | `[1]` | 拒绝选举 | **none（分区离线）** | 0 条（读不到 ≠ 丢） | 10 / 10 / 10 —— 老 leader 回来立刻恢复 |

```text
unclean=true ：Leader: 2   Replicas: 1,2,4   Isr: 2,4,1        ← 选了个 LEO=0 的副本
unclean=false：Leader: none Replicas: 1,2,4  Isr: 1            ← 没有 ISR 成员存活，宁可不服务
               （老 leader 重启后）Leader: 1  Isr: 1,4,2  LEO=10/10/10
```

结论：`unclean.leader.election.enable=true` 用「可能丢数据」换可用性，`false` 用「分区暂时不可用」换数据不丢；
而且它只在 **controller 还活着、ISR 是最新的** 前提下才有意义——ISR 信息过期时，两种配置都可能丢数据。
实验完记得删掉临时节点：`podman rm -f kafka-4 && podman volume rm -f kafka-4-data`。

## 五、命令行观察

```bash
# 分区起止位点（配合 producer 重复运行，看位点只增不减）
./deploy/kafka.sh cli kafka-get-offsets.sh --bootstrap-server localhost:19092 --topic demo-basic

# 分区 leader / ISR / 副本
./deploy/kafka.sh cli kafka-topics.sh --bootstrap-server localhost:19092 --describe --topic stage2-replication

# 消费组位点与 LAG
./deploy/kafka.sh cli kafka-consumer-groups.sh --bootstrap-server localhost:19092 --group g1 --describe

# KRaft controller quorum（active controller / 各 voter 的 LEO）
./deploy/kafka.sh cli kafka-metadata-quorum.sh --bootstrap-server localhost:19092 describe --status

# 事务状态内部 topic
./deploy/kafka.sh cli kafka-topics.sh --bootstrap-server localhost:19092 --describe --topic __transaction_state
```

## 六、常见问题

- **`Cannot connect to Podman` / `connection refused`**：虚拟机没启动，先 `podman machine start`。
- **多地址连接报 `broker closed the connection immediately during api versions negotiation`**：检查传给 franz-go 的地址。`kgo.SeedBrokers` **不会按逗号拆分字符串**，必须写 `kgo.SeedBrokers(strings.Split(brokers, ",")...)`，否则整个 `"a,b,c"` 会被当成一个主机名（本项目的示例都已修正）。
- **停/启 broker 后客户端短暂失败**：leader 迁移、ISR 收缩需要几秒；客户端会自动重连，`replication` 示例里能看到恢复过程。
- **`UNKNOWN_TOPIC_OR_PARTITION`**：topic 还没建好或元数据没刷新，先跑 `examples/admin`。
- **日志里出现 `NOT_ENOUGH_REPLICAS` / 写入超时**：ISR 里可写的副本数小于 `min.insync.replicas`，把停掉的 broker 拉回来即可。
- **第一次 `go run` 很慢**：需要下载依赖；franz-go 1.22 要求 Go ≥ 1.26，会自动下载 toolchain。
- **`kafka-1` 重建后偶尔起不来，日志里是 `Port already in use: 9101` / `JMX connector server communication error`**：
  `KAFKA_JMX_OPTS` 会被 entrypoint 和 `kafka-run-class.sh` 各应用一次，启动瞬间的 format 检查 JVM 和 broker JVM 抢同一个 JMX 端口。
  再 `podman start kafka-1` 一次即可；`start_broker`/`start` 失败时都可以这样重试。
- **在容器里跑 Kafka 自带脚本报 `BindException`**：容器带着 `KAFKA_JMX_OPTS`，脚本会顺手再起一个 JMX agent。
  用 `podman exec -e KAFKA_JMX_OPTS= …` 或 `env -u KAFKA_JMX_OPTS …` 清掉它（`./deploy/kafka.sh cli` 已经内置了这一步）。
- **数据想推倒重来**：`./deploy/kafka.sh clean && ./deploy/kafka.sh start`。

## 七、选型：什么场景该选谁

前面所有实验都在 Kafka 3.9（KRaft）上做的；这张表里的其它产品只用来说明定位差异，**没有在本机实测**。

**核心机制**

| 产品 | 消息模型 | 吞吐 / 延迟 | 顺序与分区 | 存储与副本 |
| --- | --- | --- | --- | --- |
| **Kafka** | 分区日志 + 拉取；有消费组、事务（EOS） | 吞吐最高一档；批量化后延迟毫秒级，单条不批量时是「毫秒~几十毫秒」 | 只有分区内有序，key 决定分区；rebalance 会重分配 | broker 本地磁盘 + 页缓存 + sendfile；ISR 复制、HW/LEO、可 compact |
| **Redpanda** | Kafka 协议兼容（客户端/生态基本可直接换） | 同为高吞吐，尾延迟更稳（无线程池/JVM 停顿） | 同 Kafka（分区内有序） | 本地 NVMe + 自带 Raft 复制，无 JVM、无 ZooKeeper/KRaft 双轨 |
| **Pulsar** | 存算分离：broker 无状态 + BookKeeper 存数据；队列订阅（shared）与流订阅（exclusive/failover）统一 | 吞吐高但链路更长（broker→bookie），延迟略高于 Kafka | 分区内有序；支持 key-shared 订阅 | 数据在 BookKeeper（多副本写）；支持分层存储 offload 到对象存储 |
| **RocketMQ** | 队列 + commitlog；原生支持事务消息、定时/延迟消息、消息回溯 | 吞吐高（比 Kafka 略低），延迟低 | 队列内有序，支持「顺序消息」按队列投递 | commitlog 顺序写 + consumequeue 索引；主从同步，DLedger 选主 |
| **RabbitMQ** | AMQP 队列 + exchange/binding 路由；broker 推送 | 吞吐中等，堆积能力弱（内存换页后明显下降）；延迟最低一档 | 没有分区概念，只有单队列有序 + 多消费者竞争 | 队列持久化/镜像队列或 quorum queue（Raft）；适合「短队列」 |

**工程与选型**

| 产品 | 生态 | 运维成本 | 典型适用场景 |
| --- | --- | --- | --- |
| **Kafka** | 最大：Connect、Streams、Schema Registry、Flink/Spark 原生对接、云厂商全托管 | 中（KRaft 后不用 ZooKeeper；仍要调分区/副本/页缓存/JVM） | 日志与事件流、CDC、数据管道、流处理底座、埋点/指标汇聚 |
| **Redpanda** | 复用 Kafka 客户端与大部分 Connect；自身生态较新 | 低（单二进制、无 JVM 调优），但**源码可用许可（BSL），商用要看授权** | 想沿用 Kafka 协议、又不想运维 JVM/ZooKeeper 的中小集群 |
| **Pulsar** | 中（Functions/IO 连接器、Flink connector），不如 Kafka 广 | 高（broker + bookie + 元数据服务三类组件） | 多租户平台、队列与流统一、跨地域复制、冷数据下沉对象存储 |
| **RocketMQ** | 国内活跃（5.x Proxy/云上阿里云），事务/定时消息是杀手特性 | 中 | 电商/金融交易链路、订单与支付、需要事务消息和延迟消息 |
| **RabbitMQ** | 成熟（各语言客户端、Spring AMQP、好用的管理台） | 低（单机即可跑得很稳） | 业务解耦、任务分发、RPC/复杂路由、规模不大的异步消息 |

**一句话选型**

- 要**最大生态 + 高吞吐数据管道/流处理** → Kafka（也就是本仓库这套，3 节点 KRaft 足够跑通全部机制）。
- 想**直接复用 Kafka 协议但省掉 JVM 运维**、且能接受其许可 → Redpanda。
- 需要**多租户、队列和流一套系统、冷数据落对象存储** → Pulsar。
- 业务要求**事务消息、定时/延迟消息、严格顺序**，团队在国内 → RocketMQ。
- 只是**业务解耦、任务队列、复杂路由**，QPS 不高但要求低延迟和易运维 → RabbitMQ（别拿它做大数据管道）。

> 本仓库的 Kafka 实测可对照阶段二/三：批量写入 7 万~22 万 msg/s、页缓存命中读取 108~213 MB/s、
> 3 副本下停 1 个 broker 写入不中断（`min.insync.replicas=2`）。

## 八、下一步

三个阶段的核心机制都已实测。继续深挖可以挑：[docs/roadmap.md](docs/roadmap.md) 里留下的选做项（Schema Registry、Connect、可观测性），
或者拿本仓库的 `examples/` 当基准，做「压测 → 改 broker 参数 → 再压测」的调优对比。
