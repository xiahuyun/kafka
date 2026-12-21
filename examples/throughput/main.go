// 吞吐对比：逐条同步发送 vs 批量 + linger + 压缩。
//
// 用法：
//
//	go run ./examples/throughput -mode sync  -count 20000
//	go run ./examples/throughput -mode batch -count 20000 -compression zstd
//	go run ./examples/throughput -mode batch -count 20000 -compression none
//
// 观察：同样的消息量下 msg/s 与 MB/s 的差异，以及压缩率（发送字节 / 原始字节）。
package main

import (
	"bytes"
	"context"
	"flag"
	"fmt"
	"log"
	"strings"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

func main() {
	brokers := flag.String("brokers", "localhost:19092,localhost:19094,localhost:19095", "broker 地址")
	topic := flag.String("topic", "stage2-throughput", "目标 topic")
	mode := flag.String("mode", "batch", "sync=逐条同步；batch=批量异步后 Flush")
	count := flag.Int("count", 20000, "消息条数")
	size := flag.Int("size", 256, "单条消息字节数")
	compression := flag.String("compression", "zstd", "none|gzip|lz4|zstd（仅 batch 生效）")
	linger := flag.Duration("linger", 5*time.Millisecond, "批量攒批时间（仅 batch 生效）")
	batchBytes := flag.Int("batch-bytes", 1<<20, "单批最大字节（仅 batch 生效）")
	flag.Parse()

	payload := bytes.Repeat([]byte("k"), *size)

	opts := []kgo.Opt{
		kgo.SeedBrokers(strings.Split(*brokers, ",")...),
		kgo.DefaultProduceTopic(*topic),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.AllowAutoTopicCreation(),
	}
	if *mode == "batch" {
		opts = append(opts,
			kgo.ProducerLinger(*linger),
			kgo.ProducerBatchMaxBytes(int32(*batchBytes)),
			kgo.ProducerBatchCompression(codec(*compression)),
		)
	} else {
		// 逐条发送：不攒批、不压缩，作为对照基线
		opts = append(opts, kgo.ProducerBatchCompression(kgo.NoCompression()))
	}

	client, err := kgo.NewClient(opts...)
	if err != nil {
		log.Fatalf("创建生产者失败: %v", err)
	}
	defer client.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	fmt.Printf("开始：mode=%s count=%d size=%dB compression=%s\n", *mode, *count, *size, *compression)
	start := time.Now()

	if *mode == "sync" {
		for i := 0; i < *count; i++ {
			if err := client.ProduceSync(ctx, &kgo.Record{Key: []byte("bench"), Value: payload}).FirstErr(); err != nil {
				log.Fatalf("第 %d 条发送失败: %v", i, err)
			}
		}
	} else {
		var okCount atomic.Int64
		var failed atomic.Int64
		for i := 0; i < *count; i++ {
			client.Produce(ctx, &kgo.Record{Key: []byte("bench"), Value: payload}, func(_ *kgo.Record, err error) {
				if err != nil {
					failed.Add(1)
					return
				}
				okCount.Add(1)
			})
		}
		if err := client.Flush(ctx); err != nil {
			log.Fatalf("Flush 失败: %v", err)
		}
		if failed.Load() > 0 {
			log.Fatalf("有 %d 条发送失败", failed.Load())
		}
		if int(okCount.Load()) != *count {
			log.Fatalf("成功条数 %d 与预期 %d 不一致", okCount.Load(), *count)
		}
	}

	elapsed := time.Since(start)
	totalBytes := float64(*count) * float64(*size)
	fmt.Printf("完成：耗时 %.2fs，吞吐 %.0f msg/s，%.2f MB/s\n",
		elapsed.Seconds(),
		float64(*count)/elapsed.Seconds(),
		totalBytes/elapsed.Seconds()/1024/1024)
	fmt.Println("换一组参数再跑一次对比，例如：-mode sync（基线）、-mode batch -compression none（只开批量）、-mode batch -compression zstd")
}

func codec(name string) kgo.CompressionCodec {
	switch name {
	case "none":
		return kgo.NoCompression()
	case "gzip":
		return kgo.GzipCompression()
	case "lz4":
		return kgo.Lz4Compression()
	case "zstd":
		return kgo.ZstdCompression()
	default:
		log.Fatalf("未知压缩算法 %q", name)
		return kgo.NoCompression()
	}
}
