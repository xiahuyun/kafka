// 直接消费内部 topic __consumer_offsets，把「提交位点」还原成一条条真实消息。
//
// 位点不是 broker 内存里的一个数字，而是普通 Kafka 消息：
//   - key   = 版本 + group + topic + partition（本例的是 v1 结构）
//   - value = 版本 + offset + leaderEpoch + metadata + commitTimestamp
//
// 这条消息被写到 __consumer_offsets 的某个分区，分区的 leader 就是该 group 的 coordinator。
//
// 运行（先跑 examples/group 产生提交，再对照 kafka-consumer-groups.sh --describe）：
//
//	go run ./examples/offsets -group stage3-g1
package main

import (
	"context"
	"encoding/binary"
	"flag"
	"fmt"
	"log"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

const offsetsTopic = "__consumer_offsets"

func main() {
	brokers := flag.String("brokers", "localhost:19092,localhost:19094,localhost:19095", "broker 地址")
	group := flag.String("group", "", "只打印包含该字符串的 group（为空则打印全部）")
	timeout := flag.Duration("timeout", 6*time.Second, "读多久后退出")
	flag.Parse()

	client, err := kgo.NewClient(
		kgo.SeedBrokers(strings.Split(*brokers, ",")...),
		kgo.ConsumeTopics(offsetsTopic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	if err != nil {
		log.Fatalf("创建消费者失败: %v", err)
	}
	defer client.Close()

	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()

	fmt.Printf("读取 %s（%s 内没有新数据就退出）：\n\n", offsetsTopic, *timeout)
	count := 0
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
		fetches.EachRecord(func(r *kgo.Record) {
			k, ok := decodeOffsetKey(r.Key)
			if !ok {
				return // 不是位点提交（例如组元数据记录），跳过
			}
			if *group != "" && !strings.Contains(k.group, *group) {
				return
			}
			v, ok := decodeOffsetValue(r.Value)
			count++
			if !ok {
				fmt.Printf("partition=%-3d offset=%-4d group=%-12s topic=%-12s p=%d  value(hex)=%x\n",
					r.Partition, r.Offset, k.group, k.topic, k.partition, r.Value)
				return
			}
			fmt.Printf("partition=%-3d offset=%-4d group=%-12s topic=%-12s p=%d 提交位点=%d leaderEpoch=%d metadata=%q 提交时间=%s\n",
				r.Partition, r.Offset, k.group, k.topic, k.partition, v.offset, v.leaderEpoch, v.metadata,
				time.UnixMilli(v.commitTimestamp).Format("15:04:05.000"))
		})
	}

	if count == 0 {
		fmt.Println("没有读到位点记录（先跑一次 ./examples/group 提交位点）")
	} else {
		fmt.Printf("\n共 %d 条位点记录。注意 partition 是 __consumer_offsets 的分区号，不是业务 topic 的分区号。\n", count)
	}
}

type offsetKey struct {
	group     string
	topic     string
	partition int32
}

// decodeOffsetKey 解析位点键。
// v1 结构：version(int16) + group(string) + topic(string) + partition(int32)，
// 其中 string 是「长度 int16 + UTF-8 字节」；v0 少一个 version 前缀。
func decodeOffsetKey(b []byte) (offsetKey, bool) {
	var k offsetKey
	if len(b) < 4 {
		return k, false
	}
	pos := 0
	version := int16(binary.BigEndian.Uint16(b[pos:]))
	if version != 0 && version != 1 {
		return k, false // 其它版本是组元数据等其它记录类型
	}
	pos += 2
	readString := func() (string, bool) {
		if pos+2 > len(b) {
			return "", false
		}
		n := int(binary.BigEndian.Uint16(b[pos:]))
		pos += 2
		if pos+n > len(b) {
			return "", false
		}
		s := string(b[pos : pos+n])
		pos += n
		return s, true
	}
	var ok bool
	if k.group, ok = readString(); !ok {
		return k, false
	}
	if k.topic, ok = readString(); !ok {
		return k, false
	}
	if pos+4 > len(b) {
		return k, false
	}
	k.partition = int32(binary.BigEndian.Uint32(b[pos:]))
	return k, true
}

type offsetValue struct {
	offset          int64
	leaderEpoch     int32
	metadata        string
	commitTimestamp int64
}

// decodeOffsetValue 解析位点值（本集群实际写入的 v3 结构）：
// version(int16=3) + offset(int64) + leaderEpoch(int32) + metadata(string) + commitTimestamp(int64)。
// 其它版本直接放弃解析，交给调用方打印十六进制。
func decodeOffsetValue(b []byte) (offsetValue, bool) {
	var v offsetValue
	if len(b) < 2 {
		return v, false
	}
	if int16(binary.BigEndian.Uint16(b)) != 3 {
		return v, false
	}
	pos := 2
	if pos+8+4+2 > len(b) {
		return v, false
	}
	v.offset = int64(binary.BigEndian.Uint64(b[pos:]))
	pos += 8
	v.leaderEpoch = int32(binary.BigEndian.Uint32(b[pos:]))
	pos += 4
	n := int(binary.BigEndian.Uint16(b[pos:]))
	pos += 2
	if pos+n+8 > len(b) {
		return v, false
	}
	v.metadata = string(b[pos : pos+n])
	pos += n
	v.commitTimestamp = int64(binary.BigEndian.Uint64(b[pos:]))
	return v, true
}
