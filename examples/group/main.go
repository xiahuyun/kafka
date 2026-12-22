// 消费组 + 手动提交位点。
//
// 演示三件事：
//  1. 加入消费组（同一 group 的多个实例会分摊分区）；
//  2. 关闭自动提交，处理成功后再手动 CommitRecords（至少一次语义）；
//  3. 观察 rebalance 回调：分区何时被分配 / 回收。
//
// 运行（开两个终端，观察分区如何分摊、以及关掉一个时的 rebalance）：
//
//	go run ./examples/group -group g1 -timeout 60s
//	go run ./examples/group -group g1 -timeout 60s
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

func main() {
	brokers := flag.String("brokers", "localhost:19092,localhost:19094,localhost:19095", "broker 地址")
	topic := flag.String("topic", "demo-group", "消费的 topic")
	group := flag.String("group", "demo-group-1", "消费组 ID")
	timeout := flag.Duration("timeout", 30*time.Second, "最长运行时间")
	flag.Parse()

	client, err := kgo.NewClient(
		kgo.SeedBrokers(strings.Split(*brokers, ",")...),
		kgo.ConsumerGroup(*group),
		kgo.ConsumeTopics(*topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		// 关键：关掉自动提交，改为处理成功后再提交
		kgo.DisableAutoCommit(),
		kgo.OnPartitionsAssigned(func(_ context.Context, _ *kgo.Client, assigned map[string][]int32) {
			for t, partitions := range assigned {
				fmt.Printf("[rebalance] 分配到 %s:%v\n", t, partitions)
			}
		}),
		kgo.OnPartitionsRevoked(func(_ context.Context, _ *kgo.Client, revoked map[string][]int32) {
			for t, partitions := range revoked {
				fmt.Printf("[rebalance] 被回收 %s:%v\n", t, partitions)
			}
		}),
		kgo.OnPartitionsLost(func(_ context.Context, _ *kgo.Client, lost map[string][]int32) {
			for t, partitions := range lost {
				fmt.Printf("[rebalance] 已丢失 %s:%v（未提交的消息可能被重复消费）\n", t, partitions)
			}
		}),
	)
	if err != nil {
		log.Fatalf("创建消费者失败: %v", err)
	}
	defer client.Close()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if *timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, *timeout)
		defer cancel()
	}

	fmt.Printf("消费组 %s 已启动，等待分配分区…\n\n", *group)

	for {
		fetches := client.PollFetches(ctx)
		if ctx.Err() != nil {
			break
		}
		if errs := fetches.Errors(); len(errs) > 0 {
			for _, e := range errs {
				log.Printf("拉取出错 %s:%d: %v", e.Topic, e.Partition, e.Err)
			}
			continue
		}

		fetches.EachRecord(func(record *kgo.Record) {
			// 模拟业务处理耗时；如果这里 panic 或进程被杀，位点没提交，消息会被重投
			time.Sleep(200 * time.Millisecond)
			fmt.Printf("处理 partition=%d offset=%-3d key=%-7s value=%s\n",
				record.Partition, record.Offset, record.Key, record.Value)

			// 手动提交：提交后该分区下次从 offset+1 继续
			if err := client.CommitRecords(ctx, record); err != nil {
				log.Printf("提交位点失败 %s:%d: %v", record.Topic, record.Partition, err)
				return
			}
			fmt.Printf("        └─ 已提交位点 partition=%d offset=%d\n", record.Partition, record.Offset)
		})
	}

	fmt.Printf("\n退出。消费组位点保存在内部 topic __consumer_offsets 中，可用下面的命令查看：\n"+
		"  ./deploy/kafka.sh cli kafka-consumer-groups.sh --bootstrap-server localhost:19092 --group %s --describe\n", *group)
}
