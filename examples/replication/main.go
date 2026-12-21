// 多分区多副本下的 leader 故障与 ISR 收缩/扩张实验。
//
// 程序做两件事：
//  1. 后台持续写入一个 RF=3 的 topic；
//  2. 每隔一段时间打印每个分区的 leader 与 ISR，并标出相对上一轮的变化。
//
// 你在另一个终端执行：
//
//	./deploy/kafka.sh stop-broker 2     # 观察 ISR 从 3 收缩到 2
//	./deploy/kafka.sh start-broker 2    # 观察 ISR 扩张回 3
//	./deploy/kafka.sh stop-broker 1     # 如果 1 是某个分区的 leader，观察 leader 迁移
//
// 运行：
//
//	go run ./examples/replication -duration 90s
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"sort"
	"strings"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

func main() {
	brokers := flag.String("brokers", "localhost:19092,localhost:19094,localhost:19095", "broker 地址")
	topic := flag.String("topic", "stage2-replication", "实验 topic（RF=3）")
	partitions := flag.Int("partitions", 3, "分区数（仅创建时生效）")
	duration := flag.Duration("duration", 60*time.Second, "实验时长")
	report := flag.Duration("report", 2*time.Second, "打印 leader/ISR 的间隔")
	writeInterval := flag.Duration("write-interval", 200*time.Millisecond, "写入间隔")
	minISR := flag.Int("min-isr", 2, "创建 topic 时的 min.insync.replicas（仅创建时生效）")
	flag.Parse()

	ctx, cancel := context.WithTimeout(context.Background(), *duration)
	defer cancel()

	// ---- 准备 topic（已存在则复用）----
	metaClient, err := kgo.NewClient(kgo.SeedBrokers(strings.Split(*brokers, ",")...))
	if err != nil {
		log.Fatalf("连接失败: %v", err)
	}
	adm := kadm.NewClient(metaClient)
	minISRValue := fmt.Sprint(*minISR)
	configs := map[string]*string{"min.insync.replicas": &minISRValue}
	if _, err := adm.CreateTopic(ctx, int32(*partitions), 3, configs, *topic); err != nil {
		log.Printf("创建 topic 失败（可能已存在）: %v", err)
	}
	metaClient.Close()

	// ---- 后台持续写入 ----
	producer, err := kgo.NewClient(
		kgo.SeedBrokers(strings.Split(*brokers, ",")...),
		kgo.DefaultProduceTopic(*topic),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProduceRequestTimeout(5*time.Second),
		kgo.RecordDeliveryTimeout(10*time.Second),
		kgo.RecordRetries(3),
	)
	if err != nil {
		log.Fatalf("创建生产者失败: %v", err)
	}
	defer producer.Close()

	var sent, failed atomic.Int64
	var lastErr atomic.Value
	var printedFirstErr atomic.Bool
	writeCtx, stopWriting := context.WithCancel(ctx)
	defer stopWriting()
	go func() {
		ticker := time.NewTicker(*writeInterval)
		defer ticker.Stop()
		i := 0
		for {
			select {
			case <-writeCtx.Done():
				return
			case <-ticker.C:
				i++
				record := &kgo.Record{Key: []byte(fmt.Sprintf("k-%d", i%5)), Value: []byte(fmt.Sprintf("payload-%d", i))}
				producer.Produce(writeCtx, record, func(_ *kgo.Record, err error) {
					if err != nil {
						failed.Add(1)
						lastErr.Store(err.Error())
						if printedFirstErr.CompareAndSwap(false, true) {
							fmt.Printf("%s 首次写入失败: %v\n", stamp(), err)
						}
						return
					}
					sent.Add(1)
				})
			}
		}
	}()

	// ---- 周期性打印 leader/ISR ----
	watchClient, err := kgo.NewClient(kgo.SeedBrokers(strings.Split(*brokers, ",")...))
	if err != nil {
		log.Fatalf("连接失败: %v", err)
	}
	defer watchClient.Close()
	watchAdm := kadm.NewClient(watchClient)

	prevLeader := make(map[int32]int32)
	prevISR := make(map[int32]string)
	leaderChanges, isrEvents := 0, 0

	fmt.Printf("开始观察 topic=%s，共 %d 分区，RF=3；另开终端执行 ./deploy/kafka.sh stop-broker N\n\n", *topic, *partitions)

	ticker := time.NewTicker(*report)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			fmt.Printf("\n结束：成功发送 %d 条，失败 %d 条；leader 切换 %d 次，ISR 变化 %d 次\n",
				sent.Load(), failed.Load(), leaderChanges, isrEvents)
			if v := lastErr.Load(); v != nil {
				fmt.Printf("最近一次写入错误：%v\n", v)
			}
			return
		case <-ticker.C:
			fetchCtx, cancelFetch := context.WithTimeout(ctx, *report)
			details, err := watchAdm.ListTopics(fetchCtx, *topic)
			cancelFetch()
			if err != nil {
				fmt.Printf("%s 元数据读取失败: %v\n", stamp(), err)
				continue
			}
			detail, ok := details[*topic]
			if !ok {
				continue
			}
			ids := make([]int32, 0, len(detail.Partitions))
			for id := range detail.Partitions {
				ids = append(ids, id)
			}
			sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })

			for _, id := range ids {
				p := detail.Partitions[id]
				isr := formatInts(p.ISR)
				marks := ""
				if old, ok := prevLeader[id]; ok && old != p.Leader {
					leaderChanges++
					marks += fmt.Sprintf(" leader:%d→%d", old, p.Leader)
				}
				if old, ok := prevISR[id]; ok && old != isr {
					isrEvents++
					marks += fmt.Sprintf(" isr:%s→%s", old, isr)
				}
				prevLeader[id] = p.Leader
				prevISR[id] = isr
				fmt.Printf("%s p%d leader=%d isr=%s\n", stamp(), id, p.Leader, isr+marks)
			}
			fmt.Printf("%s 已发送=%d 失败=%d\n", stamp(), sent.Load(), failed.Load())
		}
	}
}

func formatInts(in []int32) string {
	parts := make([]string, len(in))
	for i, v := range in {
		parts[i] = fmt.Sprint(v)
	}
	return "[" + strings.Join(parts, ",") + "]"
}

func stamp() string {
	return time.Now().Format("15:04:05")
}
