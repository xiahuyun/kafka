// compaction（日志压缩）实验。
//
// 步骤：
//  1. 删除并重建一个 cleanup.policy=compact 的 topic（segment 1s 滚动，便于快速触发清理）；
//  2. 对同一批 key 反复写入多个版本，每个版本之间等 segment 滚动；
//  3. 等 cleaner 把旧版本压掉，然后从头消费，验证「每个 key 只剩最新值」。
//
// 运行：
//
//	go run ./examples/compaction
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

func main() {
	brokers := flag.String("brokers", "localhost:19092,localhost:19094,localhost:19095", "broker 地址")
	topic := flag.String("topic", "demo-compact", "实验 topic")
	keys := flag.Int("keys", 3, "key 数量")
	versions := flag.Int("versions", 4, "每个 key 写入几个版本")
	wait := flag.Duration("wait", 90*time.Second, "等待压缩完成的最长时间")
	flag.Parse()

	ctx := context.Background()
	client, err := kgo.NewClient(kgo.SeedBrokers(strings.Split(*brokers, ",")...))
	if err != nil {
		log.Fatalf("连接失败: %v", err)
	}
	defer client.Close()
	adm := kadm.NewClient(client)

	// ---- 1. 重建 topic，确保配置符合实验需要 ----
	recreate(ctx, adm, *topic)

	// ---- 2. 写入多个版本 ----
	producer, err := kgo.NewClient(
		kgo.SeedBrokers(strings.Split(*brokers, ",")...),
		kgo.DefaultProduceTopic(*topic),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProduceRequestTimeout(10*time.Second),
	)
	if err != nil {
		log.Fatalf("创建生产者失败: %v", err)
	}
	defer producer.Close()

	for v := 1; v <= *versions; v++ {
		for k := 0; k < *keys; k++ {
			record := &kgo.Record{
				Key:   []byte(fmt.Sprintf("key-%d", k)),
				Value: []byte(fmt.Sprintf("value-v%d", v)),
			}
			if err := producer.ProduceSync(ctx, record).FirstErr(); err != nil {
				log.Fatalf("写入失败: %v", err)
			}
		}
		fmt.Printf("已写入第 %d 版（%d 个 key）\n", v, *keys)
		// 等待超过 segment.ms，让当前 segment 封口，旧数据才有机会被压缩
		time.Sleep(1500 * time.Millisecond)
	}

	// 再写一条无关记录，把最后一个版本所在的 segment 也「顶」成非活跃 segment；
	// 否则活跃 segment 永远不会被 compaction 处理。
	if err := producer.ProduceSync(ctx, &kgo.Record{Key: []byte("__roll__"), Value: []byte("roll")}).FirstErr(); err != nil {
		log.Fatalf("写入 roll 记录失败: %v", err)
	}

	// ---- 3. 从头消费，直到每个 key 只剩一条（或超时）----
	fmt.Println("\n等待 compaction …")
	expected := *keys + 1 // 加上那条 roll 记录
	deadline := time.Now().Add(*wait)
	var records []*kgo.Record
	for time.Now().Before(deadline) {
		records = readAll(ctx, *brokers, *topic, 3*time.Second)
		latest := make(map[string]*kgo.Record)
		for _, r := range records {
			latest[string(r.Key)] = r
		}
		if len(records) == expected && len(latest) == expected {
			break
		}
		fmt.Printf("  当前剩余 %d 条（去重后 %d 个 key），继续等待…\n", len(records), len(latest))
		time.Sleep(5 * time.Second)
	}

	// ---- 4. 结果 ----
	fmt.Printf("\n压缩后从头消费，共 %d 条：\n", len(records))
	for _, r := range records {
		fmt.Printf("  partition=%d offset=%-3d key=%s value=%s\n", r.Partition, r.Offset, r.Key, r.Value)
	}
	if len(records) == expected {
		fmt.Printf("\n结论：%d 个业务 key 各只剩最新值（value-v%d），被覆盖的旧版本已被清理；\n", *keys, *versions)
		fmt.Println("offset 不连续是正常的：compaction 只删除消息，不会重排或复用 offset。")
		fmt.Println("注意 __roll__ 那条：它把最后一个 segment 顶成非活跃段，否则活跃 segment 永远不会被压缩。")
	} else {
		fmt.Printf("\n未在 %s 内压缩完成，可稍后重跑读取部分，或检查 broker 的 log.cleaner 配置。\n", *wait)
	}
}

// recreate 删除同名 topic 并等待删除完成后，按实验配置重新创建。
func recreate(ctx context.Context, adm *kadm.Client, topic string) {
	if _, err := adm.DeleteTopics(ctx, topic); err != nil {
		log.Printf("删除 topic 失败（可能本来不存在）: %v", err)
	}
	// 删除是异步的，等它真的消失
	for i := 0; i < 30; i++ {
		topics, err := adm.ListTopics(ctx, topic)
		if err == nil {
			if _, exists := topics[topic]; !exists {
				break
			}
		}
		time.Sleep(time.Second)
	}

	compact := "compact"
	segmentMs := "1000"
	segmentBytes := "1048576"
	minCleanable := "0.01"
	deleteRetention := "1000"
	configs := map[string]*string{
		"cleanup.policy":            &compact,
		"segment.ms":                &segmentMs,
		"segment.bytes":             &segmentBytes,
		"min.cleanable.dirty.ratio": &minCleanable,
		"delete.retention.ms":       &deleteRetention,
		"min.insync.replicas":       stringPtr("2"),
	}
	if _, err := adm.CreateTopic(ctx, 1, 3, configs, topic); err != nil {
		log.Fatalf("创建 topic 失败: %v", err)
	}
	fmt.Printf("已重建 topic=%s（cleanup.policy=compact，segment.ms=1s）\n\n", topic)
}

func readAll(ctx context.Context, brokers, topic string, wait time.Duration) []*kgo.Record {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(strings.Split(brokers, ",")...),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	if err != nil {
		log.Fatalf("创建消费者失败: %v", err)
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

func stringPtr(s string) *string { return &s }
