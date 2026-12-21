// 重试去重实验：证明「幂等只在客户端重试时生效」。
//
// 制造「消息已写入，但客户端拿不到响应只能重发」的场景：
//   topic 用 1 分区 3 副本、acks=all，生产前把一个 **follower** 冻结（podman pause）。
//   leader 收到请求后会立刻把消息写进自己的日志，但要等 ISR 里所有副本确认才返回响应；
//   被冻结的 follower 迟迟不确认，于是客户端请求超时 → 重发同一批数据。
//   （broker 侧 replica.lag.time.max.ms=5s，超时后 leader 把该 follower 移出 ISR，挂起的请求才被确认。）
//
// 于是 broker 会收到「原始请求 + 若干次重试」：
//   - 关闭幂等：每次重试都真的追加一遍 → 同一 payload 落多条，offset 连续增长；
//   - 开启幂等：重试携带相同的 producerId + sequence，broker 直接去重 → 只落一条。
//
// 判断依据不看客户端输出，而是直接数 broker 上的记录（消费全量）。
//
// 运行：
//
//	go run ./examples/idempotent-retry                  # 开启幂等
//	go run ./examples/idempotent-retry -idempotent=false # 关闭幂等
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os/exec"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

func main() {
	brokers := flag.String("brokers", "localhost:19092,localhost:19094,localhost:19095", "broker 地址")
	topic := flag.String("topic", "demo-retry-dup", "实验 topic（每次运行重建为 1 分区 3 副本）")
	idempotent := flag.Bool("idempotent", true, "是否开启幂等写入")
	flag.Parse()

	ctx := context.Background()
	admin, err := kgo.NewClient(kgo.SeedBrokers(strings.Split(*brokers, ",")...))
	if err != nil {
		log.Fatalf("连接失败: %v", err)
	}
	adm := kadm.NewClient(admin)

	recreate(ctx, adm, *topic)

	// ---- 1. 等 leader 选出来，挑一个 follower 冻结 ----
	detail, err := waitTopic(ctx, adm, *topic)
	if err != nil {
		log.Fatalf("%v", err)
	}
	partition := detail.Partitions[0]
	leader := partition.Leader
	var follower int32 = -1
	for _, replica := range partition.Replicas {
		if replica != leader {
			follower = replica
			break
		}
	}
	admin.Close()
	if follower < 0 {
		log.Fatalf("找不到 leader=%d 之外的副本: %v", leader, partition.Replicas)
	}

	container := fmt.Sprintf("kafka-%d", follower)
	fmt.Printf("topic=%s 单分区：leader=broker %d，冻结 follower=broker %d（容器 %s）\n", *topic, leader, follower, container)
	if err := podman("pause", container); err != nil {
		log.Fatalf("冻结 %s 失败: %v（本实验需要真的冻结 follower）", container, err)
	}

	// ---- 2. 生产者：acks=all + 短请求超时，逼出客户端重试 ----
	opts := []kgo.Opt{
		kgo.SeedBrokers(strings.Split(*brokers, ",")...),
		kgo.DefaultProduceTopic(*topic),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		// broker 侧请求超时 500ms，客户端额外等 200ms 就断开重试
		kgo.ProduceRequestTimeout(500 * time.Millisecond),
		kgo.RequestTimeoutOverhead(200 * time.Millisecond),
		kgo.RecordDeliveryTimeout(60 * time.Second),
		kgo.RecordRetries(30),
		kgo.RetryBackoffFn(func(int) time.Duration { return 200 * time.Millisecond }),
	}
	if !*idempotent {
		opts = append(opts, kgo.DisableIdempotentWrite())
	}
	producer, err := kgo.NewClient(opts...)
	if err != nil {
		log.Fatalf("创建生产者失败: %v", err)
	}
	defer producer.Close()

	fmt.Printf("开始发送（acks=all，请求超时 500ms+200ms，重试间隔 200ms）…\n")
	start := time.Now()
	results := producer.ProduceSync(ctx, &kgo.Record{
		Key:   []byte("biz-key-1"),
		Value: []byte("payload-once"),
	})
	elapsed := time.Since(start)

	if err := results.FirstErr(); err != nil {
		fmt.Printf("客户端结果：最终失败（%v），耗时 %s\n", err, elapsed.Round(10*time.Millisecond))
		fmt.Println("注意：客户端报错不代表没写进去，继续看 broker 上的真实条数")
	} else {
		sent := results[0].Record
		fmt.Printf("客户端结果：成功 partition=%d offset=%d，耗时 %s\n",
			sent.Partition, sent.Offset, elapsed.Round(10*time.Millisecond))
	}

	// ---- 3. 解冻并等 ISR 恢复，然后数 broker 上的真实条数 ----
	if err := podman("unpause", container); err != nil {
		log.Printf("解冻失败: %v", err)
	}
	time.Sleep(2 * time.Second)

	records := readAll(ctx, *brokers, *topic, 3*time.Second)
	fmt.Printf("\nbroker 上实际落盘 %d 条：\n", len(records))
	for _, r := range records {
		fmt.Printf("  partition=%d offset=%-3d key=%s value=%s\n", r.Partition, r.Offset, r.Key, r.Value)
	}

	// ---- 4. 结论 ----
	fmt.Println()
	switch {
	case *idempotent && len(records) == 1:
		fmt.Println("结论：开启幂等后，即使客户端重试多次，broker 也只保留 1 条 —— 重试被 producerId+sequence 去重。")
	case *idempotent && len(records) > 1:
		fmt.Printf("结论：开启幂等却落了 %d 条，说明重复请求超出了 broker 的去重窗口（或发生 epoch 变更），可重跑一次观察。\n", len(records))
	case !*idempotent && len(records) > 1:
		fmt.Printf("结论：关闭幂等后同一条消息落了 %d 条 —— 客户端每次重试都真的追加了一次。\n", len(records))
	case !*idempotent && len(records) == 1:
		fmt.Println("结论：只落了 1 条，说明这次没触发重试，可重跑（ISR 收缩需要约 5s，重试窗口足够）。")
	}
	fmt.Println("补充：幂等只消除「客户端重试」造成的重复；业务代码自己发两遍，broker 仍会写两条 ——")
	fmt.Println("      业务去重需要 key + 下游幂等（或事务 + 唯一约束）来保证。")
}

func podman(action, container string) error {
	out, err := exec.Command("podman", action, container).CombinedOutput()
	if err != nil {
		return fmt.Errorf("%s: %w", strings.TrimSpace(string(out)), err)
	}
	return nil
}

// recreate 删除同名 topic 并等待删除完成，再按 1 分区 3 副本重建。
func recreate(ctx context.Context, adm *kadm.Client, topic string) {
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
	// min.insync.replicas=1：ISR 收缩到 2 时挂起的写请求可以正常确认
	minISR := "1"
	configs := map[string]*string{"min.insync.replicas": &minISR}
	if _, err := adm.CreateTopic(ctx, 1, 3, configs, topic); err != nil {
		log.Fatalf("创建 topic 失败: %v", err)
	}
}

func waitTopic(ctx context.Context, adm *kadm.Client, topic string) (kadm.TopicDetail, error) {
	for i := 0; i < 20; i++ {
		details, err := adm.ListTopics(ctx, topic)
		if err == nil {
			if detail, ok := details[topic]; ok {
				if p, ok := detail.Partitions[0]; ok && p.Leader > 0 && len(p.Replicas) == 3 {
					return detail, nil
				}
			}
		}
		time.Sleep(500 * time.Millisecond)
	}
	return kadm.TopicDetail{}, fmt.Errorf("等不到 topic %s 的 leader/副本信息", topic)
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
