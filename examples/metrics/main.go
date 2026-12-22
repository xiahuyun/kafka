// 直接读 broker 报的位点，而不是「数消费者能读几条」。
//
// 三个数字各有出处：
//   - ISR / leader / replicas：Metadata 响应；
//   - HighWatermark、LastStableOffset、LogStartOffset：Fetch 响应的分区级字段（broker 直接告诉我们）；
//   - LEO：每个副本自己的 LogEndOffset 在 JMX 里（kafka.log:type=Log,name=LogEndOffset），
//     本程序不查 JMX，只打印 HW 与 ListOffsets 的 end offset，配合 README 里的 JmxTool 命令对齐。
//
// 运行：
//
//	go run ./examples/metrics -topic stage3-hw -partition 0
//	go run ./examples/metrics -topic stage3-hw -partition 0 -offset 3
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"strings"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

func main() {
	brokers := flag.String("brokers", "localhost:19092,localhost:19094,localhost:19095", "broker 地址")
	topic := flag.String("topic", "stage3-hw", "要看的 topic")
	partition := flag.Int("partition", 0, "要看的分区")
	offset := flag.Int64("offset", -1, "Fetch 的起始位点；-1 表示用 ListOffsets 拿到的 end offset")
	isolation := flag.String("isolation", "uncommitted", "uncommitted|committed（committed 时看 LastStableOffset 的作用）")
	flag.Parse()

	ctx := context.Background()
	raw, err := kgo.NewClient(
		kgo.SeedBrokers(strings.Split(*brokers, ",")...),
		// 只用来发 Metadata / ListOffsets / Fetch，不消费数据，所以关掉后台消费逻辑
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{}),
	)
	if err != nil {
		log.Fatalf("创建客户端失败: %v", err)
	}
	defer raw.Close()
	adm := kadm.NewClient(raw)

	// 1) Metadata：leader / ISR / replicas
	topics, err := adm.ListTopics(ctx, *topic)
	if err != nil {
		log.Fatalf("查询元数据失败: %v", err)
	}
	pd, ok := topics[*topic].Partitions[int32(*partition)]
	if !ok {
		log.Fatalf("topic=%s 没有分区 %d", *topic, *partition)
	}
	fmt.Printf("topic=%s partition=%d\n", *topic, *partition)
	fmt.Printf("  leader=%d replicas=%v ISR=%v（ISR 长度=%d）\n", pd.Leader, pd.Replicas, pd.ISR, len(pd.ISR))

	// 2) ListOffsets：客户端视角的 end offset（注意：它等于 HW，不是 leader 本地 LEO）
	ends, err := adm.ListEndOffsets(ctx, *topic)
	if err != nil {
		log.Fatalf("查询 end offset 失败: %v", err)
	}
	endOff := ends[*topic][int32(*partition)].Offset
	fmt.Printf("  ListOffsets end offset=%d（= HW，见下面的 Fetch 响应）\n", endOff)

	at := *offset
	if at < 0 {
		at = endOff
	}

	// 3) Fetch：broker 在分区级响应里直接给出 HighWatermark / LastStableOffset / LogStartOffset
	req := kmsg.NewPtrFetchRequest()
	req.ReplicaID = -1 // -1 = 普通消费者；>=0 会被当成 follower 拉取，响应里的位点字段是 -1
	req.MaxWaitMillis = 0
	req.MinBytes = 0
	if *isolation == "committed" {
		req.IsolationLevel = 1
	}
	rt := kmsg.NewFetchRequestTopic()
	rt.Topic = *topic
	// 新版 Fetch 用 topic id 定位（v12 起），元数据里已经给了，一并带上
	rt.TopicID = [16]byte(topics[*topic].ID)
	rp := kmsg.NewFetchRequestTopicPartition()
	rp.Partition = int32(*partition)
	rp.FetchOffset = at
	rp.PartitionMaxBytes = 1 // 不需要数据，只要头里的位点
	rt.Partitions = append(rt.Partitions, rp)
	req.Topics = append(req.Topics, rt)

	// Fetch 必须发给 leader，不能随便挑一台
	resp, err := raw.Broker(int(pd.Leader)).Request(ctx, req)
	if err != nil {
		log.Fatalf("Fetch 请求失败（leader=%d）: %v", pd.Leader, err)
	}
	fr := resp.(*kmsg.FetchResponse)
	for _, t := range fr.Topics {
		for _, p := range t.Partitions {
			if p.ErrorCode != 0 {
				fmt.Printf("  分区错误 code=%d\n", p.ErrorCode)
				continue
			}
			fmt.Printf("  Fetch(offset=%d, isolation=%s) → HighWatermark=%d LastStableOffset=%d LogStartOffset=%d\n",
				at, *isolation, p.HighWatermark, p.LastStableOffset, p.LogStartOffset)
			fmt.Printf("  → 由此可直接算出：HW-start=%d 条对消费者可见，LSO-HW=%d 条尚未提交\n",
				p.HighWatermark-p.LogStartOffset, p.LastStableOffset-p.HighWatermark)
		}
	}
}
