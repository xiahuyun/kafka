# Kafka 日志清理：compaction 与 retention

`cleanup.policy` 决定分区的旧数据怎么清除，两个取值：

| 策略 | 配置 | 依据 |
| --- | --- | --- |
| **retention** | `cleanup.policy=delete`（默认） | 时间或大小 |
| **compaction** | `cleanup.policy=compact` | key 的版本新旧 |

两者可以组合成 `delete,compact`：先按 key 压实，再按时间过期。

## 一、两种策略的区别

| 维度 | retention | compaction |
| --- | --- | --- |
| 触发依据 | `retention.ms` / `retention.bytes` | key 是否被更新版本覆盖 |
| 删除粒度 | **整个 segment 文件** | segment 内的**单条消息**（重写段） |
| offset 变化 | 只前移 `log-start-offset`，段内 offset 保留 | 留下空洞，offset 不复用、不连续 |
| 是否需要读消息内容 | 不需要，只看段的 mtime / 大小 | **必须解析**每条消息的 key |
| 磁盘操作 | `unlink` 删文件 | 生成 `.cleaned` → 原子替换 → 删原文件 |
| 活跃 segment | 过期也不删（`Cannot delete the active segment`） | **永远不参与**，必须先滚动封口 |
| 数据能否长期保留 | 不能，必被过期 | 可以，每个 key 的最新值理论上无限期保留 |
| 典型场景 | 事件流、日志采集、监控指标 | changelog、状态快照、`__consumer_offsets`、KTable |

一句话：**retention 看时间，整段丢；compaction 看 key，只留最新值。**

## 二、compaction 要解决什么问题

普通 topic 的每条消息都独立存在：

```text
offset=0  user-1  {"city":"北京"}
offset=1  user-1  {"city":"上海"}
offset=2  user-1  {"city":"深圳"}
```

下游如果只关心「user-1 现在在哪」，前两条纯属浪费。`cleanup.policy=compact` 之后：

```text
offset=2  user-1  {"city":"深圳"}   ← 只剩最新值，offset 保持原值
```

三个典型用途：

| 场景 | 为什么需要 compaction |
| --- | --- |
| `__consumer_offsets` | 位点只需最新值，且必须长期保留 |
| Kafka Streams 的 changelog / KTable | 状态快照，重启时靠它恢复当前状态 |
| 配置/维表分发 | 下游要的是当前配置，不是变更历史 |

`__consumer_offsets` 是最直观的例子：它用 compaction，所以位点永久保留——这就是杀掉消费者后 `kafka-consumer-groups.sh --describe` 仍能看到位点的原因。

## 三、三个硬前提

| 前提 | 原因 |
| --- | --- |
| **只处理非活跃 segment** | 活跃段还在追加写，重写会丢新写入。实验里必须补一条 `__roll__` 把最后一段顶成非活跃 |
| **脏比例 ≥ `min.cleanable.dirty.ratio`** | 清理很贵，要攒够量再干 |
| **消息必须有 key** | 没有 key 无法判断谁覆盖谁，broker 直接拒绝：`Compacted topic messages must have a key` |

## 四、segment 与活跃段

compaction 的最小工作对象是**一个段文件**，所以先理解 segment。

### 4.1 segment 是什么

分区日志不是一个大文件，而是切成若干连续编号的段，命名是该段第一条消息的 offset（20 位补零）：

```text
/var/lib/kafka/data/demo-compact-0/
  00000000000000000000.log        ← 段 #0（offset 0 起）
  00000000000000000000.index      ← 该段的稀疏 offset 索引
  00000000000000000000.timeindex  ← 该段的稀疏时间戳索引
  00000000000000001000.log        ← 段 #1（offset 1000 起）
  00000000000000001000.index
  00000000000000001000.timeindex
  00000000000000002500.log        ← 段 #2（当前活跃段）
  00000000000000002500.index
  00000000000000002500.timeindex
```

索引**按段一份**。这也是「按 offset 定位」高效的原因：先用文件名定位段，再用段内 `.index` 定位 batch。

### 4.2 什么时候滚动出新段

Kafka 在**每次追加消息时**检查当前活跃段是否该封口：

| 触发条件 | 默认值 |
| --- | --- |
| `segment.bytes` | 1GB |
| `segment.ms` | 7 天 |
| `.index` 写满（`log.index.size.max.bytes`） | 10MB |

**关键细节**：`segment.ms` 不是定时器，而是「下次写入时才发现超时」。如果段到期后一直没人写，它就一直不封口——这就是 `examples/compaction` 需要写一条 `__roll__` 的原因：既触发一次 roll 检查，又把最后一段顶成非活跃。

### 4.3 活跃段 vs 非活跃段

| | 活跃段 | 非活跃段 |
| --- | --- | --- |
| 数量 | **每个分区有且只有一个** | 若干个 |
| 位置 | 一定是**最后一个**（baseOffset 最大） | 排在它前面 |
| 可写 | 可以，producer 的写入都落这里 | **只读**，永不再追加 |
| 文件大小 | 持续增长 | 固定不变 |
| `mtime` | 每次写入都更新 | 封口后不再变化 |

Kafka 的判据极简：`activeSegment == segments.lastSegment()`，即「段列表里最后一个」。

**文件系统上怎么区分**——连续两次 `ls -l` 看大小和 mtime：

```bash
podman exec kafka sh -c 'ls -l --time-style=full-iso /var/lib/kafka/data/demo-compact-0/*.log'
sleep 5
podman exec kafka sh -c 'ls -l --time-style=full-iso /var/lib/kafka/data/demo-compact-0/*.log'
```

```text
-rw-r--r-- ... 10:00:01  1048576  00000000000000000000.log   ← 正好 1MB，mtime 不变 → 非活跃
-rw-r--r-- ... 10:05:33  1048576  00000000000000001000.log   ← 正好 1MB → 非活跃
-rw-r--r-- ... 10:07:41     4096  00000000000000002500.log   ← 没到上限、mtime 最新 → 活跃段
```

### 4.4 为什么必须跳过活跃段

- **compaction**：cleaner 要重写整段（生成 `.cleaned` 再 rename）。若段正在被追加写，复制出的新文件会缺掉新增消息，造成数据丢失。
- **retention**：删除同样只对非活跃段下手。所以会出现反直觉现象——分区只有一个段且早超过 `retention.ms`，数据也不会被删，broker 打印 `Cannot delete the active segment`。删活跃段等于删分区。

## 五、cleaner 的四步工作流

compaction 由 broker 后台的 **Log Cleaner 线程**执行，与 producer/consumer 无关。

### 第 1 步：挑段

按分区计算脏比例，达标的分区进入清理队列（详见第七节）。

### 第 2 步：建 offsetMap —— 谁是最新版本

从待清理段**往后（更新方向）扫描所有段**，记录每个 key 的最终存活 offset：

```text
offsetMap = {
  "key-0": 9,
  "key-1": 10,
  "key-2": 11,
}
```

map 存在内存里（`log.cleaner.dedupe.buffer.size` 默认 128MB），超限会拆成多轮（multi-pass）。

### 第 3 步：逐条重写

回头读待清理段，逐条判断：

```text
读 offset=0  key=key-0  value-v1
  → offsetMap["key-0"] = 9 ≠ 0  → 旧版本，丢弃

读 offset=9  key=key-0  value-v4
  → offsetMap["key-0"] = 9 == 9 → 最新版本，保留
```

保留的消息 **offset 原样复制**到新文件。这一步必须逐条解析消息，是 compaction 比 retention 昂贵得多的根本原因。

### 第 4 步：原子替换

```text
/var/lib/kafka/data/demo-compact-0/
  00000000000000000000.log          ← 旧段（12 条）
  00000000000000000000.log.cleaned  ← 新段（4 条）
  00000000000000000000.index
  00000000000000000000.index.cleaned

替换：
  1. rm     00000000000000000000.log
  2. rename 00000000000000000000.log.cleaned → 00000000000000000000.log
```

替换后磁盘上只剩保留记录。被删消息占过的 offset **不回收、不重排**。

## 六、offsetMap 实例

`3 个 key × 4 版本 = 12 条`：

```text
offset=0   key-0  v1   ┐
offset=1   key-1  v1   │ 第 1 版
offset=2   key-2  v1   ┘
offset=3   key-0  v2   ┐
offset=4   key-1  v2   │ 第 2 版
offset=5   key-2  v2   ┘
offset=6   key-0  v3   ┐
offset=7   key-1  v3   │ 第 3 版
offset=8   key-2  v3   ┘
offset=9   key-0  v4   ← offsetMap["key-0"]=9   保留
offset=10  key-1  v4   ← offsetMap["key-1"]=10  保留
offset=11  key-2  v4   ← offsetMap["key-2"]=11  保留
```

前 9 条判为旧版本丢弃，只剩 3 条，offset 从 9 开始。实际因为 `segment.ms=1s`，4 个版本分落不同段，cleaner 逐段处理，效果等价。

### 6.1 offset 为什么会空洞

```text
压实前:  offset 0 1 2 3 4 5 6 7 8 9 10 11
压实后:  offset                       9 10 11
```

不是 bug：offset 是日志的物理位置，回收重排会让所有消费者位点失效。所以消费 compact topic 时看到 offset 跳号是正常现象。

### 6.2 tombstone：怎么「删 key」

compaction 只有覆盖，没有删除。删掉一个 key 要写一条 `value=null` 的**墓碑**：

```text
写: key=user-1  value=null    ← 表示删掉 user-1
```

cleaner 会删掉该 key 的所有历史版本，但墓碑本身保留 `delete.retention.ms`（默认 24h，项目实验设 1s）后才真正消失。留这段时间是为了让下游消费者能读到「这个 key 被删了」，否则它们永远不知道该清理本地缓存。

## 七、min.cleanable.dirty.ratio

### 7.1 定义

> 「脏数据占比达到多少才值得动手清理」的阈值。清理很贵，攒够量再批量干。

### 7.2 什么是「脏」

不是「被覆盖的消息字节数」，而是「上次清理点之后、活跃段之前的所有字节数」：

```text
[段0][段1][段2] │ [段3][段4] │ [段5 活跃段]
     ↑                        ↑
已清理完                activeSegment.baseOffset

          └──── dirtyBytes ────┘

dirtyRatio = dirtyBytes / 分区所有段总字节数
```

用区间估算而非精确统计，是因为精确统计需要扫描全部消息——等于先把清理工作做一遍。

### 7.3 算例

`3 key × 4 版本`，`segment.ms=1s`、每条 100 字节：

```text
段0（v1）300 + 段1（v2）300 + 段2（v3）300 = dirtyBytes 900
段3（v4）300 是活跃段，不计入
totalBytes = 1200
dirtyRatio = 900 / 1200 = 0.75
```

| 配置值 | 0.75 是否达标 | 结果 |
| --- | --- | --- |
| `0.01`（项目实验值） | ✅ | 立刻清理 |
| `0.5`（默认） | ✅ | 会清理 |
| `1.0` | ❌ | **永远不清理**（等于关掉 compaction） |

### 7.4 权衡

| ratio 调低 | ratio 调高 |
| --- | --- |
| 清理频繁，磁盘几乎不留垃圾 | 清理稀疏，单次量大更高效 |
| IO/CPU 压力大，可能与正常读写抢资源 | 磁盘浪费多，最坏 50% 是重复数据 |
| 适合小数据量、磁盘紧张 | 适合高吞吐、IO 敏感的生产集群 |

### 7.5 两个易踩点

**① 比例按「分区」算，不是按「段」算**

达标后 cleaner 清理的是所有可清理段（从上次清理点开始），不是只清某一个。

**② 阈值不够时还有兜底**

Kafka 2.6+ 的 `max.compaction.lag.ms`：即使比例没达标，只要最早未清理消息的年龄超过它，也强制清理。两者是**或**关系：

```text
触发 = (dirtyRatio >= min.cleanable.dirty.ratio)
    OR (最早未清理消息年龄 >= max.compaction.lag.ms)
```

## 八、项目实验与验证

### 8.1 配置对照

`examples/compaction` 建 topic 时的配置：

| 配置 | 值 | 作用 |
| --- | --- | --- |
| `cleanup.policy` | `compact` | 启用 compaction |
| `segment.ms` | `1000` | 1 秒滚动新段 → 旧段快速变非活跃 |
| `segment.bytes` | `1048576` | 1MB 小段，滚动更快 |
| `min.cleanable.dirty.ratio` | `0.01` | 1% 脏就触发（默认 0.5 实验等不起） |
| `delete.retention.ms` | `1000` | 墓碑只保留 1 秒 |
| `min.insync.replicas` | `2` | 保证 `acks=all` 可写 |

broker 侧（`deploy/kafka.sh`）：`log.cleaner.backoff.ms=2000`，cleaner 每 2 秒跑一轮（默认 15s）。

### 8.2 验证步骤

```bash
# 1. 跑实验：写 3 key × 4 版本，等 cleaner 压实，再从头消费
go run ./examples/compaction

# 2. 看段文件：随写入不断出现，最后一段最小且 mtime 最新（活跃段）
podman exec kafka sh -c 'ls -l /var/lib/kafka/data/demo-compact-0/'

# 3. 用 dump-log 看物理结果：baseOffset / lastOffset / count，空洞一目了然
./deploy/kafka.sh cli kafka-dump-log.sh \
  --files /var/lib/kafka/data/demo-compact-0/00000000000000000000.log \
  --print-data-log

# 4. 对比 retention：整段文件消失，而不是段内消息变少
go run ./examples/retention -count 20
podman exec kafka sh -c 'ls -l /var/lib/kafka/data/demo-retention-0/'
```

### 8.3 预期结果

```text
压缩后从头消费，共 4 条：
  partition=0 offset=9   key=key-0 value=value-v4
  partition=0 offset=10  key=key-1 value=value-v4
  partition=0 offset=11  key=key-2 value=value-v4
  partition=0 offset=12  key=__roll__ value=roll
```

- 每个 key 只剩最新值，offset 从 9 开始且不连续；
- `__roll__` 那条只为把最后一段顶成非活跃，否则 v4 永远压不掉。

## 九、代价

| 环节 | 成本 |
| --- | --- |
| 读整个段 | IO 读 |
| 逐条解析消息 | CPU |
| 写新文件 + 新索引 | IO 写 ×2 |
| rename 替换 | 替换窗口内新旧文件共存，磁盘占用短时翻倍 |

所以 cleaner 是低优先级后台线程，默认 15 秒一轮、默认只有 1 个线程。生产环境的 compact topic 要预留 IO 余量。

## 十、一句话总结

> compaction 是 broker 后台 cleaner 的**离线重写**：先往后扫出「每个 key 的最新 offset」建 offsetMap，再回头逐条读旧段、只把「offset == offsetMap[key]」的消息复制到 `.cleaned` 文件，最后 rename 原子替换。它**只处理非活跃段**（所以需要滚动封口）、**offset 不复用**（所以结果不连续）、**删除靠墓碑**（墓碑保留 `delete.retention.ms` 后才消失）。是否开工由 `min.cleanable.dirty.ratio` 控制：`(上次清理点 → 活跃段起点) 字节数 / 分区总字节数` 达标才动手。而 retention 简单得多——看段的 mtime/大小，整段 `unlink`。
