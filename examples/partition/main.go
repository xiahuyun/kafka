// 分区与 key 路由实验。
//
// 演示：
//  1. 相同 key 的消息一定进入同一个分区（默认分区器对 key 做 murmur2 哈希）；
//  2. 不同 key 可能落到不同分区，从而实现"同一业务实体有序"；
//  3. 也可以显式指定分区（ManualPartitioner），适合自己控制负载的场景。
//
// 运行（先创建 3 分区的 topic）：
//
//	go run ./examples/admin -topic demo-partition
//	go run ./examples/partition -topic demo-partition
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"sort"
	"strings"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

func main() {
	brokers := flag.String("brokers", "localhost:19092,localhost:19094,localhost:19095", "broker 地址")
	topic := flag.String("topic", "demo-partition", "实验用 topic（建议 3 分区）")
	flag.Parse()

	ctx := context.Background()

	// ---- 1. 先看看这个 topic 有几个分区、leader 是谁 ----
	metaClient, err := kgo.NewClient(kgo.SeedBrokers(strings.Split(*brokers, ",")...))
	must(err)
	details, err := kadm.NewClient(metaClient).ListTopics(ctx, *topic)
	must(err)
	metaClient.Close()

	detail, ok := details[*topic]
	if !ok {
		log.Fatalf("topic %s 不存在，先运行：go run ./examples/admin -topic %s", *topic, *topic)
	}

	partitions := make([]int32, 0, len(detail.Partitions))
	for id, p := range detail.Partitions {
		partitions = append(partitions, id)
		fmt.Printf("分区 %d  leader=%d  replicas=%v  isr=%v\n", id, p.Leader, p.Replicas, p.ISR)
	}
	sort.Slice(partitions, func(i, j int) bool { return partitions[i] < partitions[j] })
	fmt.Printf("topic=%s 共 %d 个分区\n\n", *topic, len(partitions))

	// ---- 2. 相同 key 重复发送，观察是否总是进入同一分区 ----
	routingClient, err := kgo.NewClient(
		kgo.SeedBrokers(strings.Split(*brokers, ",")...),
		kgo.DefaultProduceTopic(*topic),
		// 默认分区器：有 key 时按 key 哈希（murmur2），保证同 key 同分区
		kgo.RecordPartitioner(kgo.StickyKeyPartitioner(nil)),
	)
	must(err)
	defer routingClient.Close()

	fmt.Println("== 相同 key 重复发送（默认分区器）==")
	keys := []string{
		"order-1001", "order-1002", "order-1003", "order-1004",
		"order-1005", "order-1006", "order-1007", "order-1008",
		"order-1009", "order-1010", "order-1011", "order-1012",
	}
	keyToPartition := make(map[string]int32)
	perPartition := make(map[int32]int)
	for _, key := range keys {
		var offsets []int64
		partition := int32(-1)
		stable := true
		for i := 0; i < 2; i++ {
			results := routingClient.ProduceSync(ctx, &kgo.Record{
				Key:   []byte(key),
				Value: []byte(fmt.Sprintf("%s-payload-%d", key, i)),
			})
			must(results.FirstErr())
			sent := results[0].Record
			if partition == -1 {
				partition = sent.Partition
			} else if partition != sent.Partition {
				stable = false
			}
			offsets = append(offsets, sent.Offset)
		}
		keyToPartition[key] = partition
		perPartition[partition]++
		fmt.Printf("key=%-11s partition=%d offsets=%v 两次落在同一分区=%v\n", key, partition, offsets, stable)
	}

	// ---- 3. 显式指定分区 ----
	manualClient, err := kgo.NewClient(
		kgo.SeedBrokers(strings.Split(*brokers, ",")...),
		kgo.DefaultProduceTopic(*topic),
		// ManualPartitioner 会直接使用 Record.Partition 字段
		kgo.RecordPartitioner(kgo.ManualPartitioner()),
	)
	must(err)
	defer manualClient.Close()

	fmt.Println("\n== 显式指定分区（ManualPartitioner）==")
	for _, id := range partitions {
		results := manualClient.ProduceSync(ctx, &kgo.Record{
			Partition: id,
			Key:       []byte("manual"),
			Value:     []byte(fmt.Sprintf("写入指定分区 %d", id)),
		})
		must(results.FirstErr())
		fmt.Printf("直接写入 partition=%d offset=%d\n", id, results[0].Record.Offset)
	}

	// ---- 4. 小结 ----
	fmt.Println("\n== 结论 ==")
	fmt.Println("每个 key 的落点（同一个 key 多次发送结果一致）：")
	for _, key := range keys {
		fmt.Printf("  key=%-11s partition=%d\n", key, keyToPartition[key])
	}
	fmt.Println("按 key 去重后的分区负载：")
	for _, id := range partitions {
		fmt.Printf("  partition=%d keys=%d\n", id, perPartition[id])
	}
	fmt.Println("所以：按业务主键做 key 只能保证「同一实体的消息在同一分区内有序」，分区之间不保证顺序；")
	fmt.Println("     key 分布不均会导致分区热点，需要设计好 key 或改用自定义分区器。")
}

func must(err error) {
	if err != nil {
		log.Fatalf("%v", err)
	}
}
