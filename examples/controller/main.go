// controller 与 KRaft quorum 观察实验。
//
// 程序做两件事：
//  1. 后台每 interval 写一条消息（acks=all），把每次成功/失败和耗时打出来；
//  2. 每 3 秒打一次「当前 controller id + broker 列表 + 用 DescribeQuorum 查到的
//     KRaft quorum leader（active controller）/epoch/HW 与各 voter 的 LEO」。
//
// 配合在另一个终端停止 active controller：
//
//	./deploy/kafka.sh cli kafka-metadata-quorum.sh --bootstrap-server localhost:19092 describe --status
//	./deploy/kafka.sh stop-broker 3        # 如果 3 是 active controller
//	./deploy/kafka.sh start-broker 3
//
// 运行：
//
//	go run ./examples/controller -duration 90s
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

func main() {
	brokers := flag.String("brokers", "localhost:19092,localhost:19094,localhost:19095", "broker 地址")
	topic := flag.String("topic", "stage3-ctl", "写入的 topic")
	duration := flag.Duration("duration", 60*time.Second, "总运行时间")
	interval := flag.Duration("interval", 300*time.Millisecond, "两次写入之间的间隔")
	flag.Parse()

	client, err := kgo.NewClient(
		kgo.SeedBrokers(strings.Split(*brokers, ",")...),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		// 超时调短，故障切换期间的卡顿能立刻在输出里看到，而不是干等 30s
		kgo.ProduceRequestTimeout(2*time.Second),
		kgo.RequestTimeoutOverhead(1*time.Second),
	)
	if err != nil {
		log.Fatalf("创建客户端失败: %v", err)
	}
	defer client.Close()

	ctx, cancel := context.WithTimeout(context.Background(), *duration)
	defer cancel()

	go produceLoop(ctx, client, *topic, *interval)

	ticker := time.NewTicker(3 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			fmt.Println("\n结束。")
			return
		case <-ticker.C:
			printCluster(ctx, client)
		}
	}
}

func produceLoop(ctx context.Context, client *kgo.Client, topic string, interval time.Duration) {
	for i := 1; ; i++ {
		if ctx.Err() != nil {
			return
		}
		rec := &kgo.Record{Topic: topic, Value: []byte(fmt.Sprintf("ctl-%d", i))}
		start := time.Now()
		res := client.ProduceSync(ctx, rec)
		lat := time.Since(start).Round(time.Millisecond)
		if err := res.FirstErr(); err != nil {
			// 这里的错误正是 controller 切换/broker 挂掉时客户端看到的东西
			fmt.Printf("[%s] 写入失败 耗时=%s 错误=%v\n", time.Now().Format("15:04:05.000"), lat, err)
		} else {
			got := res[0].Record
			fmt.Printf("[%s] 写入成功 partition=%d offset=%d 耗时=%s\n",
				time.Now().Format("15:04:05.000"), got.Partition, got.Offset, lat)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(interval):
		}
	}
}

// printCluster 先问 Metadata（拿到 controller id 与 broker 列表），
// 再直接问 controller 要 DescribeQuorum（KRaft 的 Raft 状态：谁是 active controller、
// 每个 voter 的 LEO），两边对照就能看出「controller 换人了」。
func printCluster(ctx context.Context, client *kgo.Client) {
	mreq := kmsg.NewPtrMetadataRequest()
	mreq.AllowAutoTopicCreation = false
	resp, err := client.Request(ctx, mreq)
	if err != nil {
		fmt.Printf("  元数据请求失败: %v\n", err)
		return
	}
	md := resp.(*kmsg.MetadataResponse)

	brokers := make([]string, 0, len(md.Brokers))
	for _, b := range md.Brokers {
		brokers = append(brokers, fmt.Sprintf("%d@%s:%d", b.NodeID, b.Host, b.Port))
	}
	// ControllerID 就是 controller 监听端口（9093）上的“当前 controller”视图
	fmt.Printf("元数据：controller=%d brokers=[%s]\n", md.ControllerID, strings.Join(brokers, " "))

	if md.ControllerID < 0 {
		fmt.Println("  controller 未知（正在选举）")
		return
	}

	qreq := kmsg.NewPtrDescribeQuorumRequest()
	qt := kmsg.NewDescribeQuorumRequestTopic()
	qt.Topic = "__cluster_metadata"
	qp := kmsg.NewDescribeQuorumRequestTopicPartition()
	qp.Partition = 0
	qt.Partitions = append(qt.Partitions, qp)
	qreq.Topics = append(qreq.Topics, qt)

	qresp, err := client.Broker(int(md.ControllerID)).Request(ctx, qreq)
	if err != nil {
		// 例如 active controller 刚挂：连接失败 / 超时
		fmt.Printf("  DescribeQuorum 失败: %v\n", err)
		return
	}
	qr := qresp.(*kmsg.DescribeQuorumResponse)
	if qr.ErrorCode != 0 {
		fmt.Printf("  DescribeQuorum 错误: %v\n", kerr.ErrorForCode(qr.ErrorCode))
		return
	}
	for _, t := range qr.Topics {
		for _, p := range t.Partitions {
			if p.ErrorCode != 0 {
				fmt.Printf("  quorum 分区错误: %v\n", kerr.ErrorForCode(p.ErrorCode))
				continue
			}
			fmt.Printf("  quorum：active controller=%d epoch=%d HW=%d\n", p.LeaderID, p.LeaderEpoch, p.HighWatermark)
			for _, v := range p.CurrentVoters {
				fmt.Printf("    voter %d LEO=%d\n", v.ReplicaID, v.LogEndOffset)
			}
		}
	}
}
