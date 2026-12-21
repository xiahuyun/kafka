// 幂等生产者实验。
//
// 想验证的两件事：
//  1. 幂等（idempotence）解决的是「客户端重试导致的重复写入」，不是「业务重复发送」。
//     所以同一条消息发两次，仍然会落两条 —— 业务去重要靠 key + 下游幂等。
//  2. 幂等是否真的生效，可以从 broker 侧的日志段里看到 producerId / baseSequence：
//     开启幂等时 producerId >= 0，关闭时 producerId = -1。
//
// 运行：
//
//	go run ./examples/idempotent                 # 默认开启幂等（franz-go 默认行为）
//	go run ./examples/idempotent -disable        # 关闭幂等，用于对比
//
// 然后对比日志段（主题分区目录里的 .log 文件；自动建 topic 为 3 分区，按实际落到的分区调整路径）：
//
//	./deploy/kafka.sh cli kafka-dump-log.sh --files /var/lib/kafka/data/demo-idempotent-0/00000000000000000000.log --print-data-log | grep -E "producerId|baseSequence"
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"strings"

	"github.com/twmb/franz-go/pkg/kgo"
)

func main() {
	brokers := flag.String("brokers", "localhost:19092,localhost:19094,localhost:19095", "broker 地址")
	topic := flag.String("topic", "demo-idempotent", "实验用 topic（自动建 topic 为 3 分区，记录会落到其中某个分区）")
	disable := flag.Bool("disable", false, "关闭幂等写入（kgo.DisableIdempotentWrite）")
	flag.Parse()

	opts := []kgo.Opt{
		kgo.SeedBrokers(strings.Split(*brokers, ",")...),
		kgo.DefaultProduceTopic(*topic),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.AllowAutoTopicCreation(),
	}
	if *disable {
		opts = append(opts, kgo.DisableIdempotentWrite())
	}

	client, err := kgo.NewClient(opts...)
	if err != nil {
		log.Fatalf("创建生产者失败: %v", err)
	}
	defer client.Close()

	ctx := context.Background()
	// 同一条业务消息发送两次：这是应用层重复，幂等生产者不会替你去重
	for i := 1; i <= 2; i++ {
		results := client.ProduceSync(ctx, &kgo.Record{
			Key:   []byte("biz-key-1"),
			Value: []byte("same-payload"),
		})
		if err := results.FirstErr(); err != nil {
			log.Fatalf("发送失败: %v", err)
		}
		sent := results[0].Record
		fmt.Printf("第 %d 次发送同一内容 → partition=%d offset=%d\n", i, sent.Partition, sent.Offset)
	}

	if *disable {
		fmt.Println("\n当前：幂等已关闭（producerId 会是 -1，redux 批次里没有序列号）")
	} else {
		fmt.Println("\n当前：幂等已开启（franz-go 默认开启，除非显式 DisableIdempotentWrite）")
	}
	fmt.Println("两条消息都写成功了 —— 说明幂等不等于业务去重。")
	fmt.Println("想确认 broker 端是否记录了 producerId/sequence，运行上面注释里的 kafka-dump-log.sh 命令。")
}
