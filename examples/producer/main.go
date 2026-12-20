// 基础生产者：同步发送若干条带 key 的消息，打印每条消息的 PID、分区、seq 与位点。
//
// 运行：
//
//	go run ./examples/producer -topic demo-basic -count 6
package main

import (
	"context"
	"flag"
	"fmt"
	"log"

	"github.com/twmb/franz-go/pkg/kgo"
)

func main() {
	brokers := flag.String("brokers", "localhost:9092", "broker 地址，多个用逗号分隔")
	topic := flag.String("topic", "demo-basic", "目标 topic（不存在时会按 auto.create.topics 自动创建）")
	count := flag.Int("count", 6, "发送条数")
	keyCount := flag.Int("keys", 3, "不同 key 的数量，消息按 key 循环取用")
	flag.Parse()

	client, err := kgo.NewClient(
		kgo.SeedBrokers(*brokers),
		kgo.DefaultProduceTopic(*topic),
		// acks=all：等所有 ISR 副本写入成功才返回，是"不丢消息"的前提
		kgo.RequiredAcks(kgo.AllISRAcks()),
		// topic 不存在时允许 broker 自动创建（依赖 auto.create.topics.enable=true）
		kgo.AllowAutoTopicCreation(),
	)
	if err != nil {
		log.Fatalf("创建生产者失败: %v", err)
	}
	defer client.Close()

	ctx := context.Background()

	// 模拟 producer 内部的 seq 计数器：每个分区独立递增，用于展示幂等写入的 seq 分配
	// 注意：franz-go 内部的真实 seq 是按 batch 分配的，这里我们按"每条消息一个 seq"来近似展示
	// 实际 batch 场景下，一个 batch 内的多条消息会占用连续的 seq 区间
	seqCounter := make(map[int32]int32)

	for i := 0; i < *count; i++ {
		// key 在若干个取值间循环：相同 key 一定进同一分区，便于验证分区路由
		key := fmt.Sprintf("user-%d", i%*keyCount)
		record := &kgo.Record{
			Key:   []byte(key),
			Value: []byte(fmt.Sprintf("hello-kafka-%d", i)),
		}

		// ProduceSync 内部会等待 broker 返回，便于打印真实的分区/位点
		results := client.ProduceSync(ctx, record)
		if err := results.FirstErr(); err != nil {
			log.Fatalf("发送失败: %v", err)
		}

		sent := results[0].Record

		// 从返回的 record 中读取 broker 分配的 ProducerID（PID）和 epoch
		// 幂等写入开启时，第一次发送后 broker 会分配 PID，之后所有重试复用同一 PID
		pid := sent.ProducerID
		epoch := sent.ProducerEpoch

		// 按分区维护的模拟 seq：展示"每个分区独立、逐条递增"的规律
		// 实际 franz-go 内部是按 batch 分配连续 seq 区间，这里简化为每条一个 seq 来帮助理解
		partSeq := seqCounter[sent.Partition]
		seqCounter[sent.Partition]++

		fmt.Printf("已发送 key=%-7s partition=%d pid=%-3d epoch=%-2d seq=%-3d offset=%-3d value=%s\n",
			sent.Key, sent.Partition, pid, epoch, partSeq, sent.Offset, sent.Value)
	}

	// 打印当前 client 实际的 PID 和 epoch（通过 ProducerID 接口获取）
	realPID, realEpoch, err := client.ProducerID(ctx)
	if err != nil {
		log.Fatalf("获取 PID 失败: %v", err)
	}

	fmt.Printf("\n共发送 %d 条到 topic=%s\n", *count, *topic)
	fmt.Printf("当前 producer PID=%d, epoch=%d（同一分区内 seq 从此继续递增）\n", realPID, realEpoch)
	fmt.Println("查看位点变化：./deploy/kafka.sh cli kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic " + *topic)
}
