# Kafka 事务机制

事务是幂等写入的「再强化」：幂等只解决单分区单会话的重复，事务把这个范围扩到跨分区、跨 producer 重启、以及「消费 → 处理 → 生产」整条链路。本文整理事务的核心概念：control batch、read_committed / read_uncommitted、LSO、abortedTransactions、以及 EOS。

## 一、事务解决什么问题

幂等写入的边界：

- **单分区**：一个事务要跨多个 topic / 多个分区写，幂等管不到跨分区的原子性；
- **单会话**：producer 重启后 PID 会变，去重失效；
- **消费-处理-生产链路**：消费 A topic → 处理 → 写 B topic，这三步要么全成功、要么全不生效。

事务通过 `transactional.id` 把「会话」从进程生命周期里解放出来，并把「写多个分区」打包成一个原子单元。配合消费组位点提交，实现端到端 exactly-once（EOS）。

## 二、事务在日志里留下什么

### 1. 用户数据 batch

事务内的每条消息 batch，在 batch header 里带上事务标记：

- `producer ID`、`producer epoch`、`isTransactional=true`

这是协议告诉消费者「这条数据属于某个事务」。但光看这个标记，**无法知道事务最后是 commit 还是 abort**。

### 2. control batch（控制消息）

事务结束时（不管 commit 还是 abort），broker 会为**每个参与事务的分区**追加一个特殊的 batch，里面只有一条控制消息：

```
offset=25  用户数据 batch (isTransactional=true)  ← 业务数据
offset=26  control batch: ABORT marker          ← 告诉消费者该事务被中止
offset=27  用户数据 batch (isTransactional=true)
offset=28  control batch: COMMIT marker         ← 告诉消费者该事务已提交
```

**control batch 必须物理占用一个 offset**，因为 Kafka 的 offset 是日志的物理位置，不能跳过。这也是为什么消费者看到的「用户数据 offset 列表」天然不连续——中间被吃掉的那些 offset 就是 control batch。

franz-go 客户端在 `EachRecord` 时会**自动跳过 control batch**，不把它暴露给业务代码。所以你看到的输出没有 26、28 这些 offset，只有 25、27 的用户数据。

### 3. abort 不删数据，只写 abort marker

这是 Kafka 事务和传统数据库最大的差异：

```
事务写入 → 数据物理追加到日志（占用 offset）
         ↓
abort    → broker 写一个 "abort marker" 到日志（不是删数据）
         ↓
read_committed 消费者 → 看到 abort marker，跳过这段 offset，不返回这些数据
read_uncommitted 消费者 → 看不到过滤逻辑，直接返回日志里所有数据
```

为什么要保留 abort 的数据？为了**保持 offset 连续性**：如果 abort 把数据删掉，后面的 offset 全部要前移，消费者位点就乱了。

所以反复跑 abort 实验，那些 aborted 数据会一直堆在日志里，只能被 `retention.ms` / `retention.bytes` 过期清理掉，不会因为 abort 而消失。

## 三、两种隔离级别

| 隔离级别 | 能看到什么 |
| --- | --- |
| **read_committed** | 只看到已提交事务的数据，跳过已中止事务的数据和未决事务的数据 |
| **read_uncommitted** | 看到日志里的所有数据，不管事务状态（等价于普通 consumer） |

### 输出标签的歧义说明

示例里 `committed:` / `uncommitted:` 是**两次读取的标签**，不是数据的提交状态：

```go
committed := dump(ctx, brokers, t, kgo.ReadCommitted(), 3*time.Second)    // read_committed 读的结果
uncommitted := dump(ctx, brokers, t, kgo.ReadUncommitted(), 3*time.Second) // read_uncommitted 读的结果

for _, r := range committed   { fmt.Printf("  committed: ...")   }  // 标签 = 读取级别
for _, r := range uncommitted { fmt.Printf("  uncommitted: ...") }  // 标签 = 读取级别
```

同一个 topic 的同一批数据，被读了两遍，只是隔离级别不同。uncommitted 列表多出的那些行，就是之前 abort 的事务数据。

## 四、消费者如何判断事务结局

### 1. 分流逻辑

read_committed 客户端处理一批 fetch 结果：

```
1. 收到 records[] + abortedTransactions[]
2. 遍历每个 batch：
   ├── 非事务 batch（isTransactional=false）→ 直接返回业务代码
   ├── control batch → 直接跳过
   └── 事务 batch（isTransactional=true）:
       ├── 在 abortedTransactions[] 里能匹配到 (PID, epoch)？
       │       → 是：丢弃这个 batch（已中止）
       │       → 否：保留（已提交事务的一部分）
       └── 匹配不上 = 这个事务已经 COMMIT
```

### 2. 判断单位是 batch，不是单条消息

`isTransactional` 是 batch header 里的标志，不是每条消息独立带的。一个 batch 要么整体是事务的、要么整体不是。过滤的单位是整个 batch。

### 3. abortedTransactions：broker 递过来的"判决书摘要"

大多数人不知道的优化点：FetchResponse 里有一个字段 `abortedTransactions`，broker 把本轮拉取范围内**所有已 abort 的事务**列出来：

```json
FetchResponse:
  records: [batch-21(事务数据), batch-22(事务数据), ...]
  abortedTransactions: [
    { producerId: 100, firstOffset: 25 }   ← PID=100 从 offset=25 开始的事务被 abort 了
  ]
```

消费者客户端拿到这个列表，直接按 `producerId + epoch` 匹配——**根本不需要真的去往后翻 control batch**，broker 已经把"哪些事务被中止"打包告诉你了。

control batch 是持久化的"判决书"（重启后还能判断），`abortedTransactions` 是每次拉取时 broker 递过来的"判决书摘要"。

## 五、LSO：read_committed 的安全边界

### 1. 定义

> LSO（Last Stable Offset）是分区日志里**第一个未完成事务的起始 offset**。它之前的数据事务结局已定（可安全消费），它之后的数据事务未决（read_committed 不读）。

### 2. 为什么需要 LSO

如果没有 LSO，read_committed 消费者读到未决事务的用户数据怎么办？事务什么时候结束没人知道，消费者没法等。LSO 就是明确的"安全分界线"：「你最多读到这里，后面的先别动」。

### 3. LSO 怎么动态推进

```
场景 1：没有未决事务
  日志: [committed 0..100]
  LSO = 101

场景 2：新事务从 offset=101 开始写入
  日志: [committed 0..100] [未决数据 101..105]
  LSO = 101（停在这个未决事务的起点）

场景 3：事务 commit 了，control batch 写到 offset=106
  日志: [committed 0..100] [committed 101..106] [后续]
  LSO 推进到下一个未决事务的起点
```

规律：有未决事务 → LSO 停在未决事务起点；事务结束 → LSO 跳过该事务区间，推进到下一个未决事务起点。

### 4. LSO 和 HW 的区别

| | HW（High Watermark） | LSO（Last Stable Offset） |
| --- | --- | --- |
| 含义 | 所有副本都已同步到的 offset | 第一个未决事务的起始 offset |
| 作用 | 控制消费者能看到**已同步**的数据 | 控制 read_committed 消费者能看到**事务已决**的数据 |
| 谁在维护 | broker 根据 ISR 副本同步进度 | broker 根据事务状态 |
| 关系 | LSO ≤ HW | LSO 永远不超过 HW |

```
分区日志位置:  0----100----106----120----130
              ↑      ↑      ↑      ↑
            最早   LSO=106   HW=120   LEO=130
                   ↑        ↑
          read_committed   所有消费者
          最多读到 106     最多读到 120
```

- **所有消费者**（含 read_uncommitted）：最多读到 HW=120；
- **read_committed 消费者**：最多读到 LSO=106。

## 六、EOS（Exactly-Once Semantics）

### 1. 消费-处理-生产的原子性

EOS 解决的是「consume-transform-produce」链路：

```
消费 A topic（拿位点）→ 处理 → 写 B topic → 提交 A 的位点
```

这四步必须原子：要么全成功，要么全不生效。否则会出现：

- 写 B 成功了但位点没提交 → 下次重复处理；
- 位点提交了但写 B 失败 → 数据丢失。

### 2. sendOffsetsToTransaction（franz-go 的 GroupTransactSession）

franz-go 提供 `kgo.NewGroupTransactSession`，把「写输出」和「提交输入位点」放进同一个事务：

```go
sess, _ := kgo.NewGroupTransactSession(
    kgo.ConsumerGroup("my-group"),
    kgo.ConsumeTopics("input-topic"),
    kgo.TransactionalID("my-txn"),
    kgo.FetchIsolationLevel(kgo.ReadCommitted()),  // 只读已提交数据
)

for {
    sess.Begin()
    fetches := sess.PollFetches(ctx)
    
    // 处理 + 写输出
    outs := transform(fetches.Records())
    sess.ProduceSync(ctx, outs...)
    
    // End() 内部会把本轮 poll 的位点作为 TxnOffsetCommit 一起提交
    // 等价于 Java 的 sendOffsetsToTransaction
    sess.End(ctx, kgo.TryCommit)
}
```

**关键**：`End()` 内部把「本轮 poll 的位点」和「本轮写的输出」打包成一个事务，要么都 commit，要么都 abort。

### 3. 踩坑：CommitRecords 不参与事务

`CommitRecords` 走的是普通 `OffsetCommit`，**不参与事务**。用它提交位点在 abort 后会真的把位点推进，导致数据被跳过。

正确做法是用 `kgo.NewGroupTransactSession`，让 `End()` 内部通过 `TxnOffsetCommit` 提交位点。

## 七、用 dump-log 亲眼验证事务机制

事务机制在日志文件里是完全可见的。用 `kafka-dump-log.sh` 直接解析分区的 `.log` 文件，能看到每个 batch 的完整元数据。

### 1. 命令

```bash
./deploy/kafka.sh cli kafka-dump-log.sh \
  --files /var/lib/kafka/data/tx-out-a-2/00000000000000000000.log \
  --print-data-log
```

### 2. 输出关键字段

每个 batch 的输出长这样：

```
baseOffset: 38 lastOffset: 39 count: 2 producerId: 2001 producerEpoch: 13
isTransactional: true  isControl: false
| offset: 38 key: user-1 payload: processed:hello-kafka-1
| offset: 39 key: user-1 payload: processed:hello-kafka-3

baseOffset: 40 lastOffset: 40 count: 1 producerId: 2001 producerEpoch: 13
isTransactional: true  isControl: true
| offset: 40 endTxnMarker: ABORT coordinatorEpoch: 4
```

| 字段 | 含义 |
| --- | --- |
| `baseOffset` / `lastOffset` | 这个 batch 占用的 offset 区间 |
| `count` | 这个 batch 有几条消息 |
| `producerId` / `producerEpoch` | 发送这个 batch 的 producer 身份（僵尸 fencing 用） |
| `isTransactional: true` | 这个 batch 是事务的一部分（区别于普通消息） |
| `isControl: false` | 业务数据 batch |
| `isControl: true` | control batch（事务结束标记） |
| `endTxnMarker: ABORT/COMMIT` | control batch 的结局——ABORT 表示事务被中止 |

### 3. 一次 EOS `-fail` 运行在日志里留下的痕迹

跑完 `go run ./examples/transaction -mode eos -fail` 后，日志末尾会出现这样的连续两个 batch：

```
batch 1（业务数据）:  offset 38-39, isControl=false, isTransactional=true
                     内容: processed:hello-kafka-1, processed:hello-kafka-3

batch 2（控制标记）:  offset 40,   isControl=true,  isTransactional=true
                     内容: endTxnMarker: ABORT
```

**机制就在这里**：

1. 你的 2 条消息**物理写入了日志**（offset 38-39），不是被丢弃；
2. 紧接着 broker 写了一个 ABORT control batch（offset 40），告诉 read_committed 消费者「这个事务被中止了，38-39 跳过」；
3. 位点没推进——因为 `TxnOffsetCommit` 也被 abort 了。

### 4. read_committed 消费者如何过滤

客户端库按「control batch 的结局」决定每个业务 batch 的去留：

| 业务 batch 的 offset | 对应 control batch 的 offset | endTxnMarker | read_committed 动作 |
| --- | --- | --- | --- |
| 0 | 1 | COMMIT | 保留 |
| 2 | 3 | ABORT | 跳过 |
| 4-6 | 7 | ABORT | 跳过 |
| 8-19 | 20 | COMMIT | 保留 |
| 38-39 | 40 | ABORT | 跳过 |

**所有 control batch（1, 3, 7, 20, 40...）都被过滤掉**，消费者永远看不到。

### 5. 验证方法

```bash
# read_committed 读：看不到被 ABORT 的数据（offset 2, 4-6, 25, 38-39 等）
go run ./examples/transaction -mode read -topic tx-out-a -isolation committed

# read_uncommitted 读：能看到所有数据（包括被 ABORT 的）
go run ./examples/transaction -mode read -topic tx-out-a -isolation uncommitted
```

两次输出的差额就是被 ABORT 的那些 offset。

## 八、一句话总结

> 事务通过 `transactional.id` 跨重启延续会话，把跨分区写入打包成原子单元。日志里每条事务数据带 `isTransactional=true`，事务结束时追加一个 control batch（commit/abort 标记）占用一个 offset。read_committed 消费者靠 LSO 挡住未决事务数据，靠 `abortedTransactions` 字段快速识别已中止事务。abort 不删数据，只写 abort marker——保持 offset 连续性。配合 `GroupTransactSession` 的 `TxnOffsetCommit`，实现消费-处理-生产整条链路的 exactly-once。
