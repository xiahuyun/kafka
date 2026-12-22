// HW / LEO / ISR 观察实验。
//
// 两个模式配合使用，用来「制造 LEO 跑在 HW 前面」的局面：
//
//	isr -mode produce -acks 1   # 用 acks=1 写入：leader 一落盘就回响应
//	isr -mode status            # 打印 leader / ISR / 日志末端位点 / 消费者实际能读到几条
//
// 关键现象：把两个 follower 冻结（podman pause）后，leader 的 LEO 立刻增长，
// 但 follower 不再拉取 → HW 不推进 → 消费者读不到新数据。
// 直到 replica.lag.time.max.ms（本集群 5s）把冻结的 follower 踢出 ISR，
// HW 才能追上 leader 的 LEO。
//
// 运行：
//
//	podman pause kafka-2 kafka-3          # 冻结 follower（先用 -mode status 确认 leader）
//	go run ./examples/isr -mode produce -acks 1 -records 5
//	go run ./examples/isr -mode status
//	sleep 6
//	go run ./examples/isr -mode status     # ISR 收缩到 1 后，数据突然可读了
//	podman unpause kafka-2 kafka-3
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
	topic := flag.String("topic", "stage3-hw", "实验 topic（建议 1 分区 3 副本、min.insync.replicas=1）")
	partition := flag.Int("partition", 0, "观察的分区")
	mode := flag.String("mode", "status", "produce=写入；status=打印 leader/ISR/LEO/可读条数")
	records := flag.Int("records", 5, "produce 模式下写入条数")
	acks := flag.String("acks", "1", "produce 模式的 acks：1=只等 leader，all=等 ISR 全部确认")
	valueSize := flag.Int("size", 64, "每条消息大小（字节）")
	interval := flag.Duration("interval", 0, "两条消息之间的间隔（用于边写边做故障实验）")
	flag.Parse()

	ctx := context.Background()
	seed := strings.Split(*brokers, ",")

	switch *mode {
	case "produce":
		produce(ctx, seed, *topic, int32(*partition), *records, *acks, *valueSize, *interval)
	case "status":
		status(ctx, seed, *topic, int32(*partition))
	default:
		log.Fatalf("未知 -mode=%s（可选 produce|status）", *mode)
	}
}

// produce 用指定的 acks 写入，并打印每条消息的 offset。
// acks=1 时不需要等 ISR 确认，所以「leader 已写、HW 未推进」的窗口会很明显。
func produce(ctx context.Context, seed []string, topic string, partition int32, n int, acks string, size int, interval time.Duration) {
	opts := []kgo.Opt{
		kgo.SeedBrokers(seed...),
		kgo.RecordPartitioner(kgo.ManualPartitioner()),
	}
	switch acks {
	case "all":
		opts = append(opts, kgo.RequiredAcks(kgo.AllISRAcks()))
	case "1":
		// 幂等写入要求 acks=all，acks=1 必须先关掉幂等
		opts = append(opts, kgo.RequiredAcks(kgo.LeaderAck()), kgo.DisableIdempotentWrite())
	default:
		log.Fatalf("不支持的 -acks=%s（可选 1|all）", acks)
	}

	client, err := kgo.NewClient(opts...)
	if err != nil {
		log.Fatalf("创建生产者失败: %v", err)
	}
	defer client.Close()

	payload := strings.Repeat("x", size)
	fmt.Printf("写入 topic=%s partition=%d acks=%s 共 %d 条：\n", topic, partition, acks, n)
	for i := 0; i < n; i++ {
		r := &kgo.Record{Topic: topic, Partition: partition, Value: []byte(payload)}
		start := time.Now()
		res := client.ProduceSync(ctx, r)
		if err := res.FirstErr(); err != nil {
			log.Fatalf("第 %d 条写入失败: %v", i+1, err)
		}
		got := res[0].Record
		fmt.Printf("  第 %d 条 acks=%s 返回耗时=%s offset=%d\n", i+1, acks, time.Since(start).Round(time.Millisecond), got.Offset)
		if interval > 0 {
			time.Sleep(interval)
		}
	}
}

// status 打三样东西：
//   - leader / replicas / ISR（Metadata 请求）；
//   - 日志末端位点 LEO（ListOffsets 请求，end 位点）；
//   - 从 log start 读能读到多少条 —— 这个数字等于 HW - logStartOffset，
//     因为消费者只能读到 HW 之前的数据。
//
// 注意：这里的 HW 是「数出来的」，只适合快速看个大概。要 broker 报的原始值，
// 用 examples/metrics 读 Fetch 响应的 HighWatermark，用 JMX 读每个副本的 LogEndOffset。
func status(ctx context.Context, seed []string, topic string, partition int32) {
	raw, err := kgo.NewClient(kgo.SeedBrokers(seed...))
	if err != nil {
		log.Fatalf("创建客户端失败: %v", err)
	}
	adm := kadm.NewClient(raw)

	topics, err := adm.ListTopics(ctx, topic)
	if err != nil {
		raw.Close()
		log.Fatalf("查询 topic 失败: %v", err)
	}
	pd, ok := topics[topic].Partitions[partition]
	if !ok {
		raw.Close()
		log.Fatalf("topic=%s 没有分区 %d", topic, partition)
	}

	starts, err := adm.ListStartOffsets(ctx, topic)
	if err != nil {
		raw.Close()
		log.Fatalf("查询 start offset 失败: %v", err)
	}
	ends, err := adm.ListEndOffsets(ctx, topic)
	if err != nil {
		raw.Close()
		log.Fatalf("查询 end offset 失败: %v", err)
	}
	raw.Close()

	startOff := starts[topic][partition].Offset
	endOff := ends[topic][partition].Offset

	visible := countVisible(ctx, seed, topic, partition, startOff)

	fmt.Printf("topic=%s partition=%d\n", topic, partition)
	fmt.Printf("  leader=%d  replicas=%v  ISR=%v\n", pd.Leader, pd.Replicas, pd.ISR)
	fmt.Printf("  logStartOffset=%d  LEO(end offset)=%d  其中未同步=%d\n", startOff, endOff, endOff-startOff-int64(visible))
	fmt.Printf("  消费者从 start 开始实际可读=%d 条 → 推断 HW≈%d（HW=start+可读条数）\n", visible, startOff+int64(visible))
}

// countVisible 从 log start 读到无数据为止，只统计条数（消费者只能看到 HW 之前的数据）。
func countVisible(ctx context.Context, seed []string, topic string, partition int32, at int64) int {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(seed...),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{
			topic: {partition: kgo.NewOffset().At(at)},
		}),
	)
	if err != nil {
		log.Fatalf("创建消费者失败: %v", err)
	}
	defer client.Close()

	ctx, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
	defer cancel()

	count := 0
	for {
		fetches := client.PollFetches(ctx)
		if ctx.Err() != nil {
			break
		}
		if errs := fetches.Errors(); len(errs) > 0 {
			continue
		}
		count += fetches.NumRecords()
	}
	return count
}
