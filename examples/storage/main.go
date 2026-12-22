// 日志存储实验：从「任意 offset」精确消费，并打印分区的 log start offset 与 LEO。
//
// 想验证的事情：分区日志不是一整块文件，而是被切成多个 segment（文件名 = 起始 offset），
// 每个 segment 旁边有稀疏的 .index / .timeindex。客户端给出 offset 后，
// broker 先用 .index 找到「最后一个 offset <= 目标」的物理位置，再从那里顺序扫进 .log，
// 所以任意 offset 都能定位，不需要从文件头扫。
//
// 运行（配合 stage3-seg 这种小 segment 的 topic 效果最直观）：
//
//	go run ./examples/storage -topic stage3-seg
//	go run ./examples/storage -topic stage3-seg -offset 9074 -limit 3
//	go run ./examples/storage -topic stage3-seg -offset -2 -limit 3   # -2 = 从末尾（只看新消息）
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

func main() {
	brokers := flag.String("brokers", "localhost:19092,localhost:19094,localhost:19095", "broker 地址")
	topic := flag.String("topic", "stage3-seg", "要观察的 topic")
	partition := flag.Int("partition", 0, "要观察的分区")
	offset := flag.Int64("offset", -1, "起始 offset；-1=从 log start offset 开始，-2=从末尾（LEO）开始")
	limit := flag.Int("limit", 5, "读够多少条就退出（0=一直读到超时）")
	timeout := flag.Duration("timeout", 8*time.Second, "最长运行时间")
	flag.Parse()

	ctx := context.Background()
	raw, err := kgo.NewClient(kgo.SeedBrokers(strings.Split(*brokers, ",")...))
	if err != nil {
		log.Fatalf("创建客户端失败: %v", err)
	}
	adm := kadm.NewClient(raw)

	// 位点查询走 ListOffsets 请求：start = 最老可读位点（retention 删掉后会长大），end = LEO。
	starts, err := adm.ListStartOffsets(ctx, *topic)
	if err != nil {
		raw.Close()
		log.Fatalf("查询 log start offset 失败: %v", err)
	}
	ends, err := adm.ListEndOffsets(ctx, *topic)
	if err != nil {
		raw.Close()
		log.Fatalf("查询 LEO 失败: %v", err)
	}
	raw.Close()

	fmt.Printf("topic=%s 各分区位点：\n", *topic)
	for p, s := range starts[*topic] {
		e := ends[*topic][p]
		fmt.Printf("  partition=%d  start=%d  LEO(end)=%d  消息条数≈%d\n",
			p, s.Offset, e.Offset, e.Offset-s.Offset)
	}

	var startAt int64
	switch *offset {
	case -1:
		startAt = starts[*topic][int32(*partition)].Offset
	case -2:
		startAt = ends[*topic][int32(*partition)].Offset
	default:
		startAt = *offset
	}

	if startAt > ends[*topic][int32(*partition)].Offset {
		log.Fatalf("起始 offset %d 已经超过 LEO %d", startAt, ends[*topic][int32(*partition)].Offset)
	}

	// ConsumePartitions + At(offset)：绕过消费组，直接指定「从哪个 offset 读」。
	// 这一步能成功本身就是在验证「offset 可以随机定位到 segment 内的物理位置」。
	client, err := kgo.NewClient(
		kgo.SeedBrokers(strings.Split(*brokers, ",")...),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{
			*topic: {int32(*partition): kgo.NewOffset().At(startAt)},
		}),
	)
	if err != nil {
		log.Fatalf("创建消费者失败: %v", err)
	}
	defer client.Close()

	ctx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()

	fmt.Printf("\n从 partition=%d offset=%d 开始读：\n", *partition, startAt)
	read := 0
	for {
		fetches := client.PollFetches(ctx)
		if ctx.Err() != nil {
			break
		}
		if errs := fetches.Errors(); len(errs) > 0 {
			for _, e := range errs {
				log.Printf("拉取出错 partition=%d: %v", e.Partition, e.Err)
			}
			continue
		}
		stop := false
		fetches.EachRecord(func(r *kgo.Record) {
			if stop {
				return
			}
			fmt.Printf("  offset=%-6d key=%q valueSize=%d\n", r.Offset, string(r.Key), len(r.Value))
			read++
			if *limit > 0 && read >= *limit {
				stop = true
			}
		})
		if stop {
			break
		}
	}

	if read == 0 {
		fmt.Println("  没有读到记录（offset 可能已等于 LEO，或被 retention 删掉了）")
	}
	fmt.Printf("\n共读 %d 条；该 offset 在 broker 上由 .index 命中最近的前一条索引项，再从 .log 顺序扫到目标。\n", read)
}
