// rebalance 实验：cooperative-sticky / eager、静态成员、被踢出。
//
// 输出会带时间戳打印三类事件：分配到分区、被回收、分区丢失，方便对照另一个实例的输出观察分工。
//
// 典型实验（细节见 README 阶段二）：
//  1. cooperative 增量 rebalance（默认）：起两个实例，再启停一个，观察是否只动了部分分区
//  2. eager rebalance：加 -cooperative=false，对比「一次性全部回收再分配」
//  3. 静态成员：加 -instance-id c1，重启（甚至 kill -9）后是否还会触发 rebalance
//  4. 被踢出：kill -9 一个实例，超过 session timeout 后，另一个实例接管它的分区
//
// 运行：
//
//	go run ./examples/rebalance -group rb1
//	go run ./examples/rebalance -group rb1 -cooperative=false
//	go run ./examples/rebalance -group rb2 -instance-id c1 -session-timeout 6s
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
	topic := flag.String("topic", "stage2-rebalance", "消费的 topic")
	group := flag.String("group", "rb1", "消费组 ID")
	cooperative := flag.Bool("cooperative", true, "true=cooperative-sticky，false=eager(sticky)")
	instanceID := flag.String("instance-id", "", "静态成员 ID（group.instance.id），空表示动态成员")
	sessionTimeout := flag.Duration("session-timeout", 10*time.Second, "session.timeout.ms")
	heartbeat := flag.Duration("heartbeat", 2*time.Second, "heartbeat.interval.ms")
	slow := flag.Duration("slow", 0, "每条消息的模拟处理耗时，用来观察 rebalance 卡在什么位置")
	timeout := flag.Duration("timeout", 60*time.Second, "最长运行时间")
	flag.Parse()

	opts := []kgo.Opt{
		kgo.SeedBrokers(strings.Split(*brokers, ",")...),
		kgo.ConsumerGroup(*group),
		kgo.ConsumeTopics(*topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
		kgo.SessionTimeout(*sessionTimeout),
		kgo.HeartbeatInterval(*heartbeat),
		kgo.OnPartitionsAssigned(func(_ context.Context, _ *kgo.Client, assigned map[string][]int32) {
			for t, partitions := range assigned {
				fmt.Printf("%s [rebalance] 分配到 %s:%v\n", stamp(), t, partitions)
			}
		}),
		kgo.OnPartitionsRevoked(func(_ context.Context, _ *kgo.Client, revoked map[string][]int32) {
			for t, partitions := range revoked {
				fmt.Printf("%s [rebalance] 被回收 %s:%v\n", stamp(), t, partitions)
			}
		}),
		kgo.OnPartitionsLost(func(_ context.Context, _ *kgo.Client, lost map[string][]int32) {
			for t, partitions := range lost {
				fmt.Printf("%s [rebalance] 分区丢失 %s:%v\n", stamp(), t, partitions)
			}
		}),
	}
	if *cooperative {
		opts = append(opts, kgo.Balancers(kgo.CooperativeStickyBalancer()))
	} else {
		opts = append(opts, kgo.Balancers(kgo.StickyBalancer()))
	}
	if *instanceID != "" {
		opts = append(opts, kgo.InstanceID(*instanceID))
	}

	client, err := kgo.NewClient(opts...)
	if err != nil {
		log.Fatalf("创建消费者失败: %v", err)
	}
	defer client.Close()

	mode := "cooperative-sticky"
	if !*cooperative {
		mode = "eager(sticky)"
	}
	identity := "动态成员"
	if *instanceID != "" {
		identity = "静态成员 " + *instanceID
	}
	fmt.Printf("%s 启动：group=%s topic=%s balancer=%s %s session.timeout=%s\n",
		stamp(), *group, *topic, mode, identity, *sessionTimeout)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()

	consumed := 0
	for {
		fetches := client.PollFetches(ctx)
		if ctx.Err() != nil {
			break
		}
		if errs := fetches.Errors(); len(errs) > 0 {
			for _, e := range errs {
				if e.Err != context.DeadlineExceeded {
					log.Printf("拉取出错 %s:%d: %v", e.Topic, e.Partition, e.Err)
				}
			}
			continue
		}
		fetches.EachRecord(func(r *kgo.Record) {
			if *slow > 0 {
				time.Sleep(*slow)
			}
			consumed++
			fmt.Printf("%s 处理 partition=%d offset=%d key=%s\n", stamp(), r.Partition, r.Offset, r.Key)
		})
		// 每轮处理完提交一次，避免重启后从头再读
		if err := client.CommitUncommittedOffsets(ctx); err != nil && ctx.Err() == nil {
			log.Printf("提交位点失败: %v", err)
		}
	}

	fmt.Printf("%s 退出，本次共处理 %d 条\n", stamp(), consumed)
}

func stamp() string {
	return time.Now().Format("15:04:05.000")
}
