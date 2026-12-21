# Kafka 幂等写入机制

`acks=all` + `enable.idempotence=true` 是「不丢不重」的基础。本文整理幂等写入的完整机制：PID、epoch、baseSequence 三个字段的含义、去重流程、两种 producer 场景的差异、以及僵尸 fencing 原理。

## 一、为什么需要幂等

producer 发消息时，broker 可能已经写成功了，但响应在网络上丢了。producer 以为失败就重试，导致同一条消息在日志里出现两次。

```
第一次发：  消息 → broker 写入成功，分配 offset=100
            （响应在网络上丢了）
重试发：    同一条消息 → broker 又写一遍 → offset=101
            日志里出现两条内容相同的消息
```

**重试的必要性**：网络抖动、leader 切换、ISR 暂时不满足等瞬时故障需要重试来抹平。但没有幂等去重，重试就会引发重复。

**幂等的作用**：让重试同一个 batch 时，broker 能认出"这是上次那个 batch 的重投"，只写一次。

## 二、三个核心字段

每次写请求都带上 `(PID, epoch, baseSequence)` 三元组，broker 靠它判断"这个 batch 我见过吗"。

### 1. PID（Producer ID）

broker 在 producer 第一次启动时分配的**长整数**（int64），producer 实例的"身份证号"。

- 由 broker 通过 `InitProducerId` 接口分配，producer 自己不能选；
- 同一 producer 进程在整个生命周期内不变；
- broker 端按 PID 区分"这是哪个 producer 发的"。

### 2. Epoch（Producer Epoch）

**这个 PID 的"辈分号"**，int16，初始为 0，每次升级 +1。

光有 PID 不够：如果 producer 假死后重启，broker 怎么区分"老 producer 的重发"和"新 producer 的首次发送"？epoch 就是答案——每次 producer 重新认证，broker 把 epoch +1，老实例自然被挡在外面。

详见下文「僵尸 fencing」一节。

### 3. baseSequence（base seq）

**一个 batch 的起始 seq 号**。

Kafka 去重的单位是 **batch**，不是单条消息。一个 batch 内多条消息占用连续的 seq 区间：

```
batch A: 3 条消息 → baseSequence=0, 占用 seq [0, 1, 2]
batch B: 2 条消息 → baseSequence=3, 占用 seq [3, 4]
batch C: 5 条消息 → baseSequence=5, 占用 seq [5, 6, 7, 8, 9]
```

producer 按分区维护一个计数器，每个分区各自从 0 开始。发新 batch 时把一段连续号段分配出去，计数器往后滚。

**注意：重试同一个 batch 时 seq 不变**。seq 是 batch 的身份证号，不是递增计数器——只有全新的 batch 才领新号。

## 三、去重流程

broker 对每个 `(PID, epoch, 分区)` 记住最近一个已写 batch 的 baseSequence：

| 收到 batch 的 baseSequence | broker 判断 | 动作 |
| --- | --- | --- |
| == 期望的下一个值 | 新 batch | 正常写入，分配新 offset |
| ≤ 已写最大 baseSequence | **重复**（上次其实写成功了） | 返回成功，不写入，把上次的 offset 返回给 producer |
| > 期望的下一个值（跳号） | 异常 | 抛 `OutOfOrderSequenceException`，producer 实例废掉 |

### 重试去重示例

```
producer 第一次发 batch [seq=0,1,2] → broker 写入，offset=100,101,102
                                      broker 记住 (PID=100, epoch=0, 分区0, 已写maxBaseSeq=2)
（响应在网络上丢了，producer 重试同一 batch，seq 不变）

producer 重试发 batch [seq=0,1,2] → broker 看到 baseSeq=0 ≤ 已写maxBaseSeq=2
                                    → 判定重复 → 返回成功，不写入
                                    → 把上次的 offset=100,101,102 返回给 producer
```

producer 拿到的 offset 和第一次完全一样，日志里只有一份。

## 四、为什么 seq 按分区独立

分区是真正的写入单位。producer 写分区 0 和分区 1 是两条独立的"流"：

```
分区 0 的 seq 计数器: 0 → 3 → 5 → ...
分区 1 的 seq 计数器: 0 → 2 → 4 → ...   ← 各自从 0 开始，互不影响
分区 2 的 seq 计数器: 0 → 1 → 6 → ...
```

broker 端也是按 `(PID, epoch, 分区)` 分别记各自的已写最大 seq。

## 五、两种 producer 场景

PID 是否复用、epoch 是否升级，取决于 producer 是否配了 `transactional.id`。

### 场景 A：普通幂等 producer（无 transactional.id）

```
producer 进程重启 → 没有任何逻辑标识让 broker 认出"这是上次那个 producer"
                 → broker 分配一个全新的 PID（比如 200）
                 → 旧 PID=100 的去重状态废弃，新 PID=200 从 seq=0 重新开始
```

**这就是为什么幂等只覆盖「单会话」**：producer 一重启，PID 就换，broker 端的去重状态全部失效。

### 场景 B：事务 producer（有 transactional.id）

`transactional.id` 是一个**稳定的逻辑标识**，独立于进程生命周期。

```
producer 进程 1 启动 → InitProducerId(transactional.id="order-producer")
                    → broker: 没见过这个 txn_id → 分配 PID=100, epoch=0
                    → 写入 mapping: "order-producer" → (PID=100, epoch=0)

producer 进程 1 挂了

producer 进程 2 启动 → InitProducerId(transactional.id="order-producer")
                    → broker: 见过这个 txn_id → 返回 (PID=100, epoch=1)
```

**同一个 PID，epoch 升级**。这是下文僵尸 fencing 机制的关键。

## 六、僵尸 fencing（栅栏）

为什么事务 producer 要复用同一个 PID、而不是给新 PID？为了杀掉僵尸实例。

### 没有 fencing 会怎样

```
进程 1 网络分区"假死"，但进程本身还在跑，还在写事务
进程 2 起来了，也开始写同一个 transactional.id 的事务

如果 broker 给进程 2 分配新 PID=200：
  进程 1（PID=100）还在写 → 两个进程并发写同一个业务实体 → 事务冲突、重复提交
```

### 有 epoch 升级

```
进程 2 拿到 (PID=100, epoch=1)
broker 端记录: (PID=100) 的最新 epoch=1

进程 1 还在用 (PID=100, epoch=0) 发写请求
broker 一看: epoch=0 < 当前最新 epoch=1 → 拒绝（这是僵尸）
进程 1 收到 ProducerFencedException → 必须退出
```

**epoch 升级就是"杀掉"老实例的手段**。broker 复用同一个 PID，是为了让"老 PID 低 epoch"和"新 PID 高 epoch"形成同一身份下的辈分关系——老实例自然被栅栏挡在外面。

如果给新 PID，老实例就成了"另一个独立身份"，broker 没法区分谁是合法的、谁是僵尸——fencing 机制就失效了。

## 七、三个字段的分工

| 字段 | 回答的问题 | 粒度 |
| --- | --- | --- |
| **PID** | 是哪个 producer 发的？ | producer 实例级 |
| **epoch** | 这个 producer 是第几次重生？ | 会话级（重启/升辈分） |
| **baseSequence** | 这个 batch 是这个分区下的第几个 batch？ | batch 级（按分区独立计数） |

## 八、边界与代价

幂等不是万能的，它有明确的边界：

| 边界 | 说明 |
| --- | --- |
| **只覆盖单分区单会话** | 跨分区原子性、producer 重启后的去重，都需要事务来补 |
| **seq 跳号会废掉 producer** | 如果某个 batch 重试到 `delivery.timeout.ms` 耗尽被放弃，broker 端已写最大 seq 不动，下一个新 batch 的 baseSequence 跳号，broker 抛 `OutOfOrderSequenceException`。所以**必须给 `delivery.timeout.ms` 足够大**，让重试有机会把瞬时故障磨过去 |
| **重试是内部的，不抛给业务** | 瞬时故障被 producer 内部重试抹平，只有真的重试到超时才上报错误 |

## 九、一句话总结

> `acks=all` 保证消息不丢，幂等写入保证重试不重——两者只在「单分区单会话」范围内成立。事务通过 `transactional.id` 把"会话"从进程生命周期里解放出来，broker 才能跨重启认出"还是你"，并用 epoch 升级把僵尸实例挡在外面。
