# Kafka 学习项目

纯自学用途：用 Go 代码练「会用」，用本地单节点集群和日志文件看「原理」。
不研究 Kafka 源码本身。

- 学习路线（三个阶段 + 配套实验）：[docs/roadmap.md](docs/roadmap.md)
- 当前已完成：**阶段一（基本用法）**，含可运行环境与 5 个 Go 示例

## 本机环境

| 项目 | 本机情况 |
| --- | --- |
| 容器工具 | podman 5.3.1（applehv 虚拟机，rootless），**没有 docker / colima** |
| Kafka | `apache/kafka:3.9.1`，单节点 KRaft 模式（broker + controller 同一进程，无 ZooKeeper） |
| Go | 1.25.4（franz-go v1.22.4 会通过 toolchain 自动用 1.26） |
| 客户端库 | `github.com/twmb/franz-go`（纯 Go、无 cgo、支持事务/幂等/rebalance 钩子） |

## 目录结构

```text
.
├── deploy/kafka.sh          # 单节点 KRaft 集群启停脚本（podman）
├── docs/roadmap.md          # 分阶段学习路线与实验清单
├── examples/
│   ├── admin/               # topic 创建 / 列表 / 删除 + 分区详情
│   ├── producer/            # 基础生产：同步发送、acks=all、打印分区与位点
│   ├── consumer/            # 基础消费：不加入消费组，从最早位点读
│   ├── group/               # 消费组 + 手动提交位点 + rebalance 回调
│   └── partition/           # key 路由与显式指定分区
└── go.mod
```

## 一、启动 Kafka

podman 的虚拟机必须先起来（macOS 上它就是 Linux 后端）：

```bash
podman machine start
```

然后启动单节点集群：

```bash
./deploy/kafka.sh start
```

脚本做三件事：建数据卷 `kafka-data` → 用 `apache/kafka:3.9.1` 起容器 `kafka`（映射 9092）→ 轮询直到 broker 可响应。
数据落在数据卷里（容器内 `/var/lib/kafka/data`），支持翻看日志分段文件，方便阶段三观察存储结构。

常用命令：

```bash
./deploy/kafka.sh status     # 容器状态
./deploy/kafka.sh logs       # 跟踪 broker 日志
./deploy/kafka.sh stop       # 删容器，保留数据卷
./deploy/kafka.sh clean      # 删容器 + 删数据卷（数据清空）
./deploy/kafka.sh cli kafka-topics.sh --bootstrap-server localhost:9092 --list
```

脚本里的关键配置（都在 `deploy/kafka.sh` 中，可自行改）：

| 配置 | 值 | 作用 |
| --- | --- | --- |
| `KAFKA_PROCESS_ROLES` | `broker,controller` | KRaft 模式下单节点兼任两种角色 |
| `KAFKA_CONTROLLER_QUORUM_VOTERS` | `1@localhost:9093` | controller 选举的 quorum（阶段三重点） |
| `KAFKA_ADVERTISED_LISTENERS` | `PLAINTEXT://localhost:9092` | 客户端拿到的地址，宿主机上的 Go 程序才能连上 |
| `KAFKA_NUM_PARTITIONS` | `3` | 自动建 topic 时的默认分区数 |
| `KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR` | `1` | 单节点副本数只能为 1 |
| `KAFKA_LOG_DIRS` | `/var/lib/kafka/data` | 指向数据卷，便于观察日志文件 |

## 二、运行 Go 示例

依赖已经固定在 `go.mod`，直接跑即可。默认连 `localhost:9092`，可用 `-brokers` 覆盖。

### 1. 基础生产：`examples/producer`

```bash
go run ./examples/producer -topic demo-basic -count 6
```

观察点：

- 每条消息都拿到了 broker 返回的 `partition`、`offset`、`pid`（Producer ID）和 `epoch`（`ProduceSync` 是同步发送）；
- `pid` 在第一次发送后由 broker 分配，整个 producer 生命周期内不变；`epoch` 在 `PID` 过期或 producer 重启后才会变化；
- `seq` 按**分区独立递增**（示例中每条消息占一个 seq），同一分区内 seq 连续；不同分区从 0 重新开始计数；
- `acks=all` + 幂等写入是「不丢不重」的基础，阶段二会用事务再强化；
- 相同 key 的消息总落在同一分区，`seq` 也按分区连续——这正是「分区内有序」的直接证据。

### 2. 基础消费：`examples/consumer`

默认消费 topic 的所有分区（从最早位点开始）：

```bash
go run ./examples/consumer -topic demo-basic -timeout 10s
```

也可以只消费某个分区或只看某个 key 的消息（手动调试用）：

```bash
# 只消费分区 1（不过滤 key）
go run ./examples/consumer -topic demo-basic -partition 1

# 只看 key=user-1 的消息：先反推 user-1 所在分区，再在客户端按 key 过滤
go run ./examples/consumer -topic demo-basic -key user-1
```

观察点：

- 本例**不加入消费组**，默认消费 topic 的全部 3 个分区；加 `-partition` 或 `-key` 后只消费单个分区；
- `-key` 模式分两步：先用 `murmur2(key) % 分区数` 算出 key 落到的分区（和 producer 默认分区器一致），再用 `ConsumePartitions` 只消费那一个分区；最后在客户端按 `record.Key` 过滤，跳过同分区里 hash 碰撞的其它 key；
- 注意「按 key 过滤」是在**客户端**做的，broker 不帮你筛 key——同分区里可能有多个 key 的消息（murmur2 hash 碰撞），只有过滤后才只看到你要的 key；
- 每条消息都带 `partition` + `offset`，这就是「位点」的最直观形态；
- 程序退出不提交位点，下次运行仍从头读——这说明了位点是由**别人**（消费组）记住的。

### 3. 消费组 + 手动提交：`examples/group`

先造一点分布在多个分区的数据：

```bash
go run ./examples/producer -topic demo-group -count 9 -keys 9
```

再开两个终端，用同一个 group 各起一个消费者：

```bash
go run ./examples/group -topic demo-group -group g1 -timeout 60s
```

观察点：

- `[rebalance] 分配到 ...`：两个实例会把 3 个分区分摊掉，比如一个拿 `[0]`、另一个拿 `[1 2]`；
- 关闭其中一个实例，另一个会收到 `[rebalance] 被回收/分配` 并接管分区；
- 程序关闭自动提交，处理完一条才 `CommitRecords`，输出里能看到「处理 → 已提交位点」的对应关系；
- 用命令行确认位点已持久化：

```bash
./deploy/kafka.sh cli kafka-consumer-groups.sh --bootstrap-server localhost:9092 --group g1 --describe
```

示例输出：

```text
Consumer group 'g1' has no active members.

GROUP  TOPIC        PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG  CONSUMER-ID  HOST  CLIENT-ID
g1     demo-group   0          1               1               0    -            -     -
g1     demo-group   2          5               5               0    -            -     -
g1     demo-group   1          3               3               0    -            -     -
```

各列含义：

| 列 | 含义 |
| --- | --- |
| `GROUP` | 消费组 id |
| `TOPIC` | 该组正在消费的 topic |
| `PARTITION` | 分区 id（一个分区一行） |
| `CURRENT-OFFSET` | 这个组在该分区**最后提交**的位点（即下一条要消费的 offset） |
| `LOG-END-OFFSET` | 该分区日志当前最新位点（LEO） |
| `LAG` | 积压量 = `LOG-END-OFFSET - CURRENT-OFFSET` |
| `CONSUMER-ID` / `HOST` / `CLIENT-ID` | 当前持有该分区的消费者是谁；无活动成员时为 `-` |

读懂这张表：

- `LAG=0` 说明消费进度已经提交到日志末尾，没有积压；再次启动同组消费者不会重复消费。
- `CONSUMER-ID` 全是 `-` 表示当前没有消费者进程在运行（`has no active members`），但位点仍然持久化在内部 topic `__consumer_offsets` 里——这就是「位点属于消费组，不属于客户端」的最直观证据：消费者进程没了，位点还在。
- 调试时看 `LAG` 是否持续增大（消费者卡住/太慢）、`CURRENT-OFFSET` 是否不动（消费了但没提交）。

### 4. 分区与 key 路由：`examples/partition`

```bash
go run ./examples/admin -topic demo-partition      # 先建 3 分区 topic
go run ./examples/partition -topic demo-partition
```

观察点：

- 同一个 key 连发两次，`partition` 相同（默认分区器对 key 做 murmur2 哈希）；
- 不同 key 分布到不同分区，但**不保证均匀**（示例故意打出各分区 key 数，能看到热点）；
- 换成 `ManualPartitioner` 后可以直接指定 `Record.Partition` 写入；
- 结论：key 决定「谁和谁有序」，分区之间不保证顺序。

### 5. topic 管理：`examples/admin`

```bash
go run ./examples/admin -list
go run ./examples/admin -topic demo-partition -partitions 6
go run ./examples/admin -topic demo-partition -delete
```

### 6. 文件系统观察：`/var/lib/kafka/data` 里到底有什么

Kafka 的「位点」「分区」「日志」这些概念，最终都落到 broker 的磁盘目录里。单节点 KRaft 容器把数据挂载在 `/var/lib/kafka/data`，下面这个实验让你亲眼看到每个分区、每条消息对应的文件。

#### 6.1 先认识目录结构

先起一个 topic 并发几条消息，再看磁盘：

```bash
# 建 3 分区 topic，写 6 条消息
go run ./examples/admin -topic demo-fs -partitions 3
go run ./examples/producer -topic demo-fs -count 6 -keys 3

# 看 data 根目录：每个分区一个文件夹，外加一些内部 topic
podman exec kafka sh -c 'ls -l /var/lib/kafka/data'
```

典型输出（内部 topic 的具体名字可能不同）：

```text
drwxr-xr-x ... demo-fs-0
drwxr-xr-x ... demo-fs-1
drwxr-xr-x ... demo-fs-2
drwxr-xr-x ... __consumer_offsets-0
drwxr-xr-x ... __transaction_state-0
-rw-r--r-- ... meta.properties
```

逐个解释：

| 名字 | 是什么 |
| --- | --- |
| `demo-fs-0` / `demo-fs-1` / `demo-fs-2` | 用户 topic `demo-fs` 的 3 个分区，**命名规则永远是 `<topic>-<分区id>`**。分区是真正的读写单位，目录就以分区为粒度 |
| `__consumer_offsets-*` | 内部 topic，存消费组位点（默认 50 个分区，单节点副本因子 1，这里只展示一个） |
| `__transaction_state-*` | 内部 topic，存事务状态 |
| `meta.properties` | 这个 broker 的元数据（`cluster.id`、`broker.id`、版本号），首次启动时写入，删了 broker 就不认了 |

#### 6.2 一个分区目录里有什么

```bash
podman exec kafka sh -c 'ls -l /var/lib/kafka/data/demo-fs-0'
```

典型输出：

```text
-rw-r--r-- ... 00000000000000000000.index
-rw-r--r-- ... 00000000000000000000.log
-rw-r--r-- ... 00000000000000000000.timeindex
```

| 文件 | 作用 |
| --- | --- |
| `00000000000000000000.log` | **真正的消息数据**，按 offset 顺序追加写入，文件名就是这个 segment 起始 offset。你发的所有消息都在这 |
| `00000000000000000000.index` | 稀疏 offset 索引：记录「第 N 条消息在 .log 文件的多少字节处」，让消费者跳到任意 offset 时不用从头扫 |
| `00000000000000000000.timeindex` | 稀疏时间戳索引：按时间定位消息 |
| （写入量大了以后会看到）`00000000000000000001.log` 等 | segment 滚动：当 `.log` 到 `segment.bytes`（默认 1GB）或 `segment.ms`（默认 7 天）就切一个新文件，文件名是新 segment 的起始 offset |

阶段一会看到只有一个 segment（因为消息太少），阶段三的「调小 segment.bytes 观察切分」实验会引出多 segment 现象。

#### 6.3 直接读日志文件验证「offset 就是文件位置」

用 Kafka 自带的 dump 工具把 `.log` 文件解析出来：

```bash
./deploy/kafka.sh cli kafka-dump-log.sh \
  --files /var/lib/kafka/data/demo-fs-0/00000000000000000000.log \
  --print-data-log
```

你会看到每条消息的 `offset`、`key`、`payload`——**和 producer 输出的 offset 完全对得上**。这就是「位点不是抽象概念，就是 .log 文件里的位置」的直接证据。

#### 6.4 删除实验：删 topic 后文件系统发生了什么

接着上面的 `demo-fs` 做：

```bash
# 1. 删除前：目录里有 demo-fs-0/1/2
podman exec kafka sh -c 'ls /var/lib/kafka/data | grep demo-fs'

# 2. 删 topic
go run ./examples/admin -topic demo-fs -delete

# 3. 立刻再看（删除是异步的，可能还在）
podman exec kafka sh -c 'ls /var/lib/kafka/data | grep demo-fs'

# 4. 等 1-2 秒再看（应该已经没了）
sleep 2
podman exec kafka sh -c 'ls /var/lib/kafka/data | grep demo-fs'
# 预期：grep 不到任何 demo-fs 目录 —— 物理删除完成
```

**为什么删除是异步的、为什么目录会整个消失**：

1. 客户端发 `DeleteTopicsRequest` 给 controller（KRaft 模式下是 active controller 节点）；
2. controller 把 topic 标记为 `deletion` 状态，写进集群元数据日志（`__cluster_metadata`），**立刻返回客户端「已接受删除」**——你看到的 `已删除 topic=demo-fs` 是这一步；
3. controller 后台异步遍历该 topic 的所有分区，向每个分区的所有副本所在 broker 发「删分区」指令；
4. broker 收到后把 `/var/lib/kafka/data/demo-fs-<id>/` **整个目录 rm -rf 掉**，包括 `.log` / `.index` / `.timeindex`；
5. 全部副本删完后，controller 才从元数据里彻底移除这个 topic。

所以「已删除」打印出来 ≠ 磁盘目录立刻消失。中间有几百毫秒到几秒的窗口，目录还在但已经不接受新写入了。

**几个关键边界**：

- 删 topic 是**物理删除**，磁盘空间立即释放（不像 `retention.ms` 只是删老消息）；
- 消费组在 `__consumer_offsets` 里指向该 topic 的位点记录也会被清掉；
- 如果 `auto.create.topics.enable=true`，删除后 producer 立刻写同名消息，topic 会被自动重建——但**分区数、副本数都是默认值**，不是你原来的配置；
- 删内部 topic（`__consumer_offsets`、`__transaction_state`）会立即影响集群，**不要删**。

## 三、用命令行观察内部行为

```bash
# 每个分区的起止位点（配合 producer 重复运行，看位点只增不减）
./deploy/kafka.sh cli kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic demo-basic

# 所有 topic 及其分区数
./deploy/kafka.sh cli kafka-topics.sh --bootstrap-server localhost:9092 --describe

# 消费组位点与 lag
./deploy/kafka.sh cli kafka-consumer-groups.sh --bootstrap-server localhost:9092 --list

# 日志目录结构详见上文「6. 文件系统观察」一节
```

## 四、常见问题

- **`Cannot connect to Podman` / `connection refused`**：虚拟机没启动，先 `podman machine start`。
- **`UNKNOWN_TOPIC_OR_PARTITION`**：topic 还没建好或元数据没刷新；示例里已用 `AllowAutoTopicCreation`，自定义 topic 建议先跑 `examples/admin`。
- **端口 9092 被占用**：`KAFKA_PORT=19092 ./deploy/kafka.sh start`，示例里用 `-brokers localhost:19092` 连即可（脚本会把 advertised address 一起改掉）。
- **第一次 `go run` 很慢**：需要下载依赖；franz-go 1.22 要求 Go ≥ 1.26，会自动下载 toolchain。
- **数据想推倒重来**：`./deploy/kafka.sh clean && ./deploy/kafka.sh start`。

## 五、下一步

按 [docs/roadmap.md](docs/roadmap.md) 进入阶段二：幂等/事务、rebalance 策略、压缩、多分区多副本与性能调优。
阶段二/三需要把集群扩成 3 broker（单节点无法验证副本与 ISR），届时会在 `deploy/` 里补充多节点脚本。
