// 事务与精确一次（EOS）。
//
// 四种模式：
//
//	-mode commit   事务内写入两个 topic 后提交，并用 read_committed / read_uncommitted 各读一遍
//	-mode abort    事务内写入后中止，观察「脏数据」只对 read_uncommitted 可见
//	-mode eos      消费 → 处理 → 事务内写输出 + 提交消费位点（sendOffsetsToTransaction 的等价物）
//	-mode read     按指定隔离级别把某个 topic 从头读一遍
//
// 关键机制：
//   - transactional.id 绑定 producer，使重试/重启后仍能延续同一个事务上下文；
//   - 事务未提交时，read_committed 消费者只能读到 LSO（last stable offset）之前的数据；
//   - abort 会写入 abort marker，被中止的批次永远对 read_committed 不可见；
//   - EOS 模式把「写输出」和「提交位点」放进同一个事务，要么都生效要么都不生效。
//
// 运行示例：
//
//	go run ./examples/transaction -mode commit
//	go run ./examples/transaction -mode abort
//	go run ./examples/transaction -mode eos -fail=false
//	go run ./examples/transaction -mode eos -fail=true
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"sort"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

func main() {
	mode := flag.String("mode", "commit", "commit | abort | eos | read")
	brokers := flag.String("brokers", "localhost:19092,localhost:19094,localhost:19095", "broker 地址")
	topicA := flag.String("topic-a", "tx-out-a", "事务输出的第一个 topic")
	topicB := flag.String("topic-b", "tx-out-b", "事务输出的第二个 topic")
	topicIn := flag.String("topic-in", "tx-in", "eos 模式的输入 topic")
	group := flag.String("group", "tx-eos-group", "eos 模式的消费组")
	count := flag.Int("count", 5, "eos 模式最多处理多少条")
	fail := flag.Bool("fail", false, "eos 模式故意中止事务，用来验证原子性")
	isolation := flag.String("isolation", "committed", "read 模式：committed | uncommitted")
	topic := flag.String("topic", "tx-out-a", "read 模式要读的 topic")
	timeout := flag.Duration("timeout", 5*time.Second, "read 模式最长等待时间")
	flag.Parse()

	ctx := context.Background()
	switch *mode {
	case "commit":
		runProduce(ctx, *brokers, *topicA, *topicB, kgo.TryCommit)
	case "abort":
		runProduce(ctx, *brokers, *topicA, *topicB, kgo.TryAbort)
	case "eos":
		runEOS(ctx, *brokers, *topicIn, *topicA, *group, *count, *fail)
	case "read":
		level := kgo.ReadCommitted()
		if *isolation == "uncommitted" {
			level = kgo.ReadUncommitted()
		}
		records := dump(ctx, *brokers, *topic, level, *timeout)
		fmt.Printf("read_%s 读到 %d 条\n", *isolation, len(records))
		for _, r := range records {
			fmt.Printf("  partition=%d offset=%d key=%s value=%s\n", r.Partition, r.Offset, r.Key, r.Value)
		}
	default:
		log.Fatalf("未知模式 %q", *mode)
	}
}

// runProduce 演示「事务内跨 topic 写入」以及提交/中止后的可见性差异。
func runProduce(ctx context.Context, brokers, topicA, topicB string, end kgo.TransactionEndTry) {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(strings.Split(brokers, ",")...),
		kgo.TransactionalID("tx-demo"),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.AllowAutoTopicCreation(),
		kgo.TransactionTimeout(30*time.Second),
		kgo.ProduceRequestTimeout(10*time.Second),
	)
	if err != nil {
		log.Fatalf("创建事务生产者失败: %v", err)
	}
	defer client.Close()

	if err := client.BeginTransaction(); err != nil {
		log.Fatalf("开启事务失败: %v", err)
	}
	fmt.Println("已开启事务（transactional.id=tx-demo）")

	results := client.ProduceSync(ctx,
		&kgo.Record{Topic: topicA, Key: []byte("k1"), Value: []byte("txn-payload-a")},
		&kgo.Record{Topic: topicA, Key: []byte("k1"), Value: []byte("txn-payload-aa")},
		&kgo.Record{Topic: topicB, Key: []byte("k1"), Value: []byte("txn-payload-b")},
	)
	if err := results.FirstErr(); err != nil {
		log.Fatalf("事务内写入失败: %v", err)
	}
	for _, r := range results {
		fmt.Printf("事务内写入 topic=%s partition=%d offset=%d\n", r.Record.Topic, r.Record.Partition, r.Record.Offset)
	}

	// 事务还没结束时先读一次：read_committed 看不到，read_uncommitted 能看到
	fmt.Println("\n事务尚未结束时的可见性：")
	beforeCommitted := dump(ctx, brokers, topicA, kgo.ReadCommitted(), 3*time.Second)
	fmt.Printf("  read_committed 读到 %d 条（未结束事务的数据被 LSO 挡住）\n", len(beforeCommitted))
	beforeUncommitted := dump(ctx, brokers, topicA, kgo.ReadUncommitted(), 3*time.Second)
	fmt.Printf("  read_uncommitted 读到 %d 条（能看到未提交/未决的事务数据）\n", len(beforeUncommitted))

	if end == kgo.TryCommit {
		fmt.Println("\n提交事务")
	} else {
		fmt.Println("\n中止事务")
	}
	if err := client.EndTransaction(ctx, end); err != nil {
		log.Fatalf("结束事务失败: %v", err)
	}

	for _, t := range []string{topicA, topicB} {
		committed := dump(ctx, brokers, t, kgo.ReadCommitted(), 3*time.Second)
		uncommitted := dump(ctx, brokers, t, kgo.ReadUncommitted(), 3*time.Second)
		fmt.Printf("\n事务结束后 topic=%s：read_committed=%d 条，read_uncommitted=%d 条\n",
			t, len(committed), len(uncommitted))
		for _, r := range committed {
			fmt.Printf("  committed: partition=%d offset=%d value=%s\n", r.Partition, r.Offset, r.Value)
		}
		for _, r := range uncommitted {
			fmt.Printf("  uncommitted: partition=%d offset=%d value=%s\n", r.Partition, r.Offset, r.Value)
		}
	}
}

// runEOS 演示 transactional consume-transform-produce：
// 在同一事务里「写输出」+「提交输入位点」，两者原子生效。
// franz-go 为此提供了 GroupTransactSession：End() 内部会把本轮 poll 到的位点
// 作为 TxnOffsetCommit 一起提交（等价于 Java 的 sendOffsetsToTransaction）。
func runEOS(ctx context.Context, brokers, topicIn, topicOut, group string, count int, fail bool) {
	sess, err := kgo.NewGroupTransactSession(
		kgo.SeedBrokers(strings.Split(brokers, ",")...),
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(topicIn),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.TransactionalID("tx-eos"),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.TransactionTimeout(30*time.Second),
		// 只读已提交数据，避免把未决事务的数据带进下一次处理
		kgo.FetchIsolationLevel(kgo.ReadCommitted()),
		kgo.AllowAutoTopicCreation(),
	)
	if err != nil {
		log.Fatalf("创建 EOS 会话失败: %v", err)
	}
	defer sess.Close()

	ctx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()

	processed := 0
	for processed < count {
		if err := sess.Begin(); err != nil {
			log.Fatalf("开启事务失败: %v", err)
		}

		fetches := sess.PollFetches(ctx)
		if ctx.Err() != nil {
			// ctx 已过期，不能用它去发 EndTxnRequest（会被直接取消）
			// 用全新的短超时 ctx 去 abort 当前事务
			abortCtx, cancelAbort := context.WithTimeout(context.Background(), 5*time.Second)
			if _, err := sess.End(abortCtx, kgo.TryAbort); err != nil {
				log.Printf("超时收尾失败: %v", err)
			}
			cancelAbort()
			break
		}
		if errs := fetches.Errors(); len(errs) > 0 {
			for _, e := range errs {
				if e.Err != context.DeadlineExceeded {
					log.Printf("拉取出错 %s:%d: %v", e.Topic, e.Partition, e.Err)
				}
			}
		}

		records := fetches.Records()
		if len(records) == 0 {
			// 没消息了，直接退出循环，不要 continue 死等到 ctx 超时
			// 用独立的短超时 ctx 收尾，避免复用主 ctx
			endCtx, cancelEnd := context.WithTimeout(context.Background(), 5*time.Second)
			if _, err := sess.End(endCtx, kgo.TryAbort); err != nil {
				log.Printf("收尾失败: %v", err)
			}
			cancelEnd()
			break
		}

		// 业务处理：这里只是加个前缀来区分「输入」与「输出」
		outs := make([]*kgo.Record, 0, len(records))
		for _, record := range records {
			outs = append(outs, &kgo.Record{
				Topic: topicOut,
				Key:   record.Key,
				Value: []byte("processed:" + string(record.Value)),
			})
		}
		if err := sess.ProduceSync(ctx, outs...).FirstErr(); err != nil {
			log.Fatalf("事务内写入失败: %v", err)
		}
		processed += len(records)

		end := kgo.TryCommit
		if fail {
			end = kgo.TryAbort
		}
		committed, err := sess.End(ctx, end)
		if err != nil {
			log.Fatalf("结束事务失败: %v", err)
		}
		if committed {
			fmt.Printf("本轮 poll 到 %d 条，写入输出并提交事务（输出与位点同时生效）\n", len(records))
		} else {
			fmt.Printf("本轮 poll 到 %d 条，写入输出后中止事务（输出与位点都不生效）\n", len(records))
		}
	}

	fmt.Printf("\n本轮共处理 %d 条\n", processed)

	// 打印消费组已提交位点：abort 时应该停在上一次提交的位置
	metaClient, err := kgo.NewClient(kgo.SeedBrokers(strings.Split(brokers, ",")...))
	if err == nil {
		defer metaClient.Close()
		adm := kadm.NewClient(metaClient)
		offsets, err := adm.FetchOffsets(context.Background(), group)
		if err != nil {
			log.Printf("查询消费组位点失败: %v", err)
		} else {
			fmt.Printf("消费组 %s 已提交位点：\n", group)
			var lines []string
			for topicName, partitions := range offsets {
				if topicName != topicIn {
					continue
				}
				for partition, o := range partitions {
					lines = append(lines, fmt.Sprintf("  partition=%d offset=%d", partition, o.At))
				}
			}
			sort.Strings(lines)
			for _, line := range lines {
				fmt.Println(line)
			}
		}
	}
}

// dump 用指定隔离级别把一个 topic 从头读一遍，返回读到的记录。
func dump(ctx context.Context, brokers, topic string, level kgo.IsolationLevel, wait time.Duration) []*kgo.Record {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(strings.Split(brokers, ",")...),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.FetchIsolationLevel(level),
		kgo.AllowAutoTopicCreation(),
	)
	if err != nil {
		log.Fatalf("创建读取客户端失败: %v", err)
	}
	defer client.Close()

	ctx, cancel := context.WithTimeout(ctx, wait)
	defer cancel()

	var records []*kgo.Record
	for {
		fetches := client.PollFetches(ctx)
		if ctx.Err() != nil {
			return records
		}
		fetches.EachRecord(func(r *kgo.Record) {
			records = append(records, r)
		})
	}
}
