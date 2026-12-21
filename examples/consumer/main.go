// 基础消费者：不加入消费组，直接消费指定 topic 的分区（从最早位点开始）。
//
// 消费范围有三种模式（默认消费所有分区）：
//   - 默认：不带 -partition 和 -key，消费 topic 的全部分区；
//   - -partition=1：只消费分区 1（不过滤 key）；
//   - -key=user-1：先反推出 user-1 所在的分区，只消费那个分区，并在客户端按 key 过滤，只打印 key=user-1 的消息。
//
// 注意：Kafka 的最小读取单位是分区，broker 不帮你按 key 筛选。同分区里可能有多个 key
// 的消息（murmur2 hash 碰撞），所以 -key 模式需要在客户端再做一层 key 过滤。
//
// 运行：
//
//	# 消费所有分区（默认）
//	go run ./examples/consumer -topic demo-basic -timeout 10s
//
//	# 只消费分区 1
//	go run ./examples/consumer -topic demo-basic -partition 1
//
//	# 只看 key=user-1 的消息（反推分区 + 客户端过滤）
//	go run ./examples/consumer -topic demo-basic -key user-1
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

// murmur2 是 Kafka 默认的 key 哈希算法（来自 Apache Kafka 源码 Utils::murmur2）。
// franz-go 内部使用同一算法（pkg/kgo/partitioner.go），但未导出，这里按它的源码原样复制。
// 用法与 Kafka 默认分区器一致：partition = (murmur2(key) & 0x7fffffff) % numPartitions。
func murmur2(b []byte) uint32 {
	const (
		seed uint32 = 0x9747b28c
		m    uint32 = 0x5bd1e995
		r           = 24
	)
	h := seed ^ uint32(len(b))
	for len(b) >= 4 {
		k := uint32(b[3])<<24 + uint32(b[2])<<16 + uint32(b[1])<<8 + uint32(b[0])
		b = b[4:]
		k *= m
		k ^= k >> r
		k *= m

		h *= m
		h ^= k
	}
	switch len(b) {
	case 3:
		h ^= uint32(b[2]) << 16
		fallthrough
	case 2:
		h ^= uint32(b[1]) << 8
		fallthrough
	case 1:
		h ^= uint32(b[0])
		h *= m
	}

	h ^= h >> 13
	h *= m
	h ^= h >> 15
	return h
}

// kafkaPartitionForKey 复刻 Kafka 默认分区器的公式：
// partition = (murmur2(key) & 0x7fffffff) % numPartitions
// 这样算出的分区与 producer 实际发送时 key 落到的分区完全一致。
func kafkaPartitionForKey(key []byte, numPartitions int) int32 {
	hash := murmur2(key)
	return int32(int(hash&0x7fffffff) % numPartitions)
}

func main() {
	brokers := flag.String("brokers", "localhost:19092,localhost:19094,localhost:19095", "broker 地址")
	topic := flag.String("topic", "demo-basic", "要消费的 topic")
	timeout := flag.Duration("timeout", 10*time.Second, "最长运行时间，到时自动退出")
	partition := flag.Int("partition", -1, "只消费指定分区 id（与 -key 互斥）")
	key := flag.String("key", "", "按 key 反推所在分区并只消费那个分区；同时在客户端按 key 过滤，只打印 key 匹配的消息（与 -partition 互斥）")
	flag.Parse()

	if *partition != -1 && *key != "" {
		log.Fatal("-partition 和 -key 不能同时指定")
	}

	ctx := context.Background()

	// ---- 第一步：拿到 topic 的分区列表，用于解析 -key 模式 ----
	metaClient, err := kgo.NewClient(kgo.SeedBrokers(strings.Split(*brokers, ",")...))
	if err != nil {
		log.Fatalf("创建元数据客户端失败: %v", err)
	}
	details, err := kadm.NewClient(metaClient).ListTopics(ctx, *topic)
	if err != nil {
		metaClient.Close()
		log.Fatalf("查询 topic 元数据失败: %v", err)
	}
	metaClient.Close()

	detail, ok := details[*topic]
	if !ok {
		log.Fatalf("topic %s 不存在", *topic)
	}
	partitions := make([]int32, 0, len(detail.Partitions))
	for id := range detail.Partitions {
		partitions = append(partitions, id)
	}
	numPartitions := len(partitions)
	fmt.Printf("topic=%s 共 %d 个分区\n", *topic, numPartitions)

	// ---- 第二步：根据模式确定要消费哪些分区 ----
	var consumePartitions map[string]map[int32]kgo.Offset
	mode := "全部分区"
	switch {
	case *partition != -1:
		// 模式 1：消费指定分区
		found := false
		for _, id := range partitions {
			if id == int32(*partition) {
				found = true
				break
			}
		}
		if !found {
			log.Fatalf("分区 %d 不存在，可选分区：%v", *partition, partitions)
		}
		consumePartitions = map[string]map[int32]kgo.Offset{
			*topic: {int32(*partition): kgo.NewOffset().AtStart()},
		}
		mode = fmt.Sprintf("指定分区 partition=%d", *partition)

	case *key != "":
		// 模式 2：按 key 反推分区，只消费那个分区，再在客户端按 key 过滤
		target := kafkaPartitionForKey([]byte(*key), numPartitions)
		consumePartitions = map[string]map[int32]kgo.Offset{
			*topic: {target: kgo.NewOffset().AtStart()},
		}
		mode = fmt.Sprintf("按 key=%q 反推分区 partition=%d，并在客户端按 key 过滤", *key, target)
	}

	// ---- 第三步：构造消费者客户端 ----
	clientOpts := []kgo.Opt{
		kgo.SeedBrokers(strings.Split(*brokers, ",")...),
		// 没有已提交位点时从最早开始读；改成 kgo.NewOffset().AtEnd() 则只看新消息
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	}
	if consumePartitions != nil {
		clientOpts = append(clientOpts, kgo.ConsumePartitions(consumePartitions))
	} else {
		clientOpts = append(clientOpts, kgo.ConsumeTopics(*topic))
	}

	client, err := kgo.NewClient(clientOpts...)
	if err != nil {
		log.Fatalf("创建消费者失败: %v", err)
	}
	defer client.Close()

	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()

	fmt.Printf("消费模式：%s\n开始消费 topic=%s（最多 %s，Ctrl+C 可提前退出）\n\n", mode, *topic, *timeout)
	for {
		fetches := client.PollFetches(ctx)
		if err := ctx.Err(); err != nil {
			break
		}

		// 拉取错误（例如 leader 切换）不致命，打印后继续
		if errs := fetches.Errors(); len(errs) > 0 {
			for _, e := range errs {
				log.Printf("拉取出错 topic=%s partition=%d: %v", e.Topic, e.Partition, e.Err)
			}
			continue
		}

		fetches.EachRecord(func(record *kgo.Record) {
			// -key 模式：客户端按 key 过滤，跳过同分区里 hash 碰撞的其它 key
			if *key != "" && string(record.Key) != *key {
				return
			}
			fmt.Printf("收到 partition=%d offset=%-3d key=%-7s value=%s\n",
				record.Partition, record.Offset, record.Key, record.Value)
		})
	}

	fmt.Println("\n消费结束。注意：本例没有提交位点，下次仍从头开始读。")
}
