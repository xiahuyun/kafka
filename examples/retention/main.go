// retention（按时间删除）实验。
//
// 步骤：
//  1. 删除并重建一个 retention.ms 很短的 topic（segment 1s 滚动，broker 每 5s 检查一次过期）；
//  2. 写入一批消息并记下起止位点；
//  3. 轮询 log-start-offset，观察旧 segment 被整段删除、起始位点前移；
//  4. 再从最早位点消费，确认只有存活的数据还在。
//
// 运行：
//
//	go run ./examples/retention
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
	topic := flag.String("topic", "demo-retention", "实验 topic")
	count := flag.Int("count", 20, "写入条数")
	retention := flag.String("retention", "10000", "retention.ms（毫秒）")
	wait := flag.Duration("wait", 90*time.Second, "等待删除完成的最长时间")
	flag.Parse()

	ctx := context.Background()
	client, err := kgo.NewClient(kgo.SeedBrokers(strings.Split(*brokers, ",")...))
	if err != nil {
		log.Fatalf("连接失败: %v", err)
	}
	defer client.Close()
	adm := kadm.NewClient(client)

	recreate(ctx, adm, *topic, *retention)

	// ---- 写入数据 ----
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

	for i := 0; i < *count; i++ {
		record := &kgo.Record{Key: []byte(fmt.Sprintf("k-%d", i)), Value: []byte(fmt.Sprintf("payload-%d", i))}
		if err := producer.ProduceSync(ctx, record).FirstErr(); err != nil {
			log.Fatalf("写入失败: %v", err)
		}
	}
	producer.Close()

	startOffsets := fetchBoundaries(ctx, adm, *topic)
	fmt.Printf("写入 %d 条后：%s\n", *count, startOffsets)
	fmt.Printf("topic 的 retention.ms=%s，broker 每 5s 检查一次过期 segment\n\n", *retention)

	// ---- 等待 log-start-offset 前移 ----
	fmt.Println("等待旧 segment 被删除 …")
	var last string
	deadline := time.Now().Add(*wait)
	advanced := false
	for time.Now().Before(deadline) {
		line := fetchBoundaries(ctx, adm, *topic)
		if line != last {
			fmt.Printf("  %s %s\n", time.Now().Format("15:04:05"), line)
			last = line
		}
		if startAdvanced(ctx, adm, *topic) {
			advanced = true
			break
		}
		time.Sleep(5 * time.Second)
	}

	// ---- 从最早位点消费，看看还剩什么 ----
	remaining := readAll(ctx, *brokers, *topic, 3*time.Second)
	fmt.Printf("\n从头消费只能读到 %d 条（原始写入 %d 条）：\n", len(remaining), *count)
	for _, r := range remaining {
		fmt.Printf("  partition=%d offset=%-3d key=%s value=%s\n", r.Partition, r.Offset, r.Key, r.Value)
	}
	if advanced && len(remaining) < *count {
		fmt.Println("\n结论：retention 以 segment 为单位整段删除，log-start-offset 前移，旧数据不可再读；")
		fmt.Println("      最后写入的活跃 segment 在过期前仍会保留，所以删除后不一定立刻清零。")
	} else if !advanced {
		fmt.Printf("\n未在 %s 内观察到删除，可调长等待时间或检查 broker 的 log.retention.check.interval.ms。\n", *wait)
	} else {
		fmt.Println("\n起始位点已前移，但剩余条数没有减少，属正常现象：说明删除发生在活跃 segment 之外。")
	}
}

func recreate(ctx context.Context, adm *kadm.Client, topic, retention string) {
	if _, err := adm.DeleteTopics(ctx, topic); err != nil {
		log.Printf("删除 topic 失败（可能本来不存在）: %v", err)
	}
	for i := 0; i < 30; i++ {
		topics, err := adm.ListTopics(ctx, topic)
		if err == nil {
			if _, exists := topics[topic]; !exists {
				break
			}
		}
		time.Sleep(time.Second)
	}

	cleanup := "delete"
	segmentMs := "1000"
	segmentBytes := "1048576"
	configs := map[string]*string{
		"cleanup.policy":      &cleanup,
		"retention.ms":        &retention,
		"segment.ms":          &segmentMs,
		"segment.bytes":       &segmentBytes,
		"min.insync.replicas": stringPtr("2"),
	}
	if _, err := adm.CreateTopic(ctx, 1, 3, configs, topic); err != nil {
		log.Fatalf("创建 topic 失败: %v", err)
	}
	fmt.Printf("已重建 topic=%s（cleanup.policy=delete, retention.ms=%s, segment.ms=1s）\n", topic, retention)
}

// fetchBoundaries 返回形如 "partition=0 start=12 end=20" 的一行摘要。
func fetchBoundaries(ctx context.Context, adm *kadm.Client, topic string) string {
	starts, err := adm.ListStartOffsets(ctx, topic)
	if err != nil {
		return fmt.Sprintf("读取起始位点失败: %v", err)
	}
	ends, err := adm.ListEndOffsets(ctx, topic)
	if err != nil {
		return fmt.Sprintf("读取结束位点失败: %v", err)
	}
	var parts []string
	for _, byPartition := range starts {
		for partition, r := range byPartition {
			end, ok := ends.Lookup(r.Topic, partition)
			if !ok {
				continue
			}
			parts = append(parts, fmt.Sprintf("partition=%d start=%d end=%d", partition, r.Offset, end.Offset))
		}
	}
	return strings.Join(parts, "；")
}

func startAdvanced(ctx context.Context, adm *kadm.Client, topic string) bool {
	starts, err := adm.ListStartOffsets(ctx, topic)
	if err != nil {
		return false
	}
	for _, byPartition := range starts {
		for _, r := range byPartition {
			if r.Offset > 0 {
				return true
			}
		}
	}
	return false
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
