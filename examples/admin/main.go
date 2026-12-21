// Topic 管理：创建 / 查看 / 删除。
//
// 运行：
//
//	go run ./examples/admin -list                                    # 列出所有 topic
//	go run ./examples/admin -topic demo-partition                     # 创建 3 分区 topic
//	go run ./examples/admin -topic demo-partition -partitions 6       # 自定义分区数
//	go run ./examples/admin -topic demo-partition -delete             # 删除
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
	topic := flag.String("topic", "demo-partition", "目标 topic")
	partitions := flag.Int("partitions", 3, "分区数（只有创建时生效）")
	replicas := flag.Int("replicas", 3, "副本数（3 节点集群默认 3，单节点时改 -replicas 1）")
	listOnly := flag.Bool("list", false, "只列出 topic 后退出")
	deleteTopic := flag.Bool("delete", false, "删除指定 topic")
	flag.Parse()

	client, err := kgo.NewClient(kgo.SeedBrokers(strings.Split(*brokers, ",")...))
	if err != nil {
		log.Fatalf("连接 Kafka 失败: %v", err)
	}
	defer client.Close()

	ctx := context.Background()
	adm := kadm.NewClient(client)

	if *listOnly {
		topics, err := adm.ListTopics(ctx)
		if err != nil {
			log.Fatalf("列出 topic 失败: %v", err)
		}
		names := topics.Names()
		sort.Strings(names)
		fmt.Println("现有 topic：")
		for _, name := range names {
			fmt.Printf("  %-30s partitions=%d\n", name, len(topics[name].Partitions))
		}
		return
	}

	if *deleteTopic {
		responses, err := adm.DeleteTopics(ctx, *topic)
		if err != nil {
			log.Fatalf("删除失败: %v", err)
		}
		for _, r := range responses {
			if r.Err != nil {
				log.Fatalf("删除 %s 失败: %v", r.Topic, r.Err)
			}
			fmt.Printf("已删除 topic=%s\n", r.Topic)
		}
		return
	}

	// CreateTopic 是幂等的：已存在时返回的错误码会被单独放在 resp.Err 中
	resp, err := adm.CreateTopic(ctx, int32(*partitions), int16(*replicas), nil, *topic)
	if err != nil {
		log.Fatalf("创建 topic 失败: %v", err)
	}
	if resp.Err != nil {
		fmt.Printf("topic=%s 已存在（%v），直接查看现有配置\n", resp.Topic, resp.Err)
	} else {
		fmt.Printf("已创建 topic=%s partitions=%d replicas=%d\n", resp.Topic, *partitions, *replicas)
	}

	// 打印实际的分区分布，确认创建结果
	details, err := adm.ListTopics(ctx, *topic)
	if err != nil {
		log.Fatalf("查询 topic 详情失败: %v", err)
	}
	detail := details[*topic]
	ids := make([]int32, 0, len(detail.Partitions))
	for id := range detail.Partitions {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })

	fmt.Printf("topic=%s 分区详情：\n", *topic)
	for _, id := range ids {
		p := detail.Partitions[id]
		fmt.Printf("  partition=%d leader=%d replicas=%v isr=%v\n", id, p.Leader, p.Replicas, p.ISR)
	}
}
