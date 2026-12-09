package main

import (
	"fmt"

	"tlvbudget/tlv"
)

func leaf(tag uint16, val []byte) []byte {
	return encode(tag, val, false)
}

func container(tag uint16, children ...[]byte) []byte {
	return encode(tag, nil, true, children...)
}

func encode(tag uint16, val []byte, constructed bool, children ...[]byte) []byte {
	raw := tag
	if constructed {
		raw |= tlv.ConstructedBit
	}
	value := val
	if len(children) > 0 {
		value = nil
		for _, c := range children {
			value = append(value, c...)
		}
	}
	out := make([]byte, 0, tlv.HeaderLen+len(value))
	out = append(out, byte(raw>>8), byte(raw),
		byte(len(value)>>8), byte(len(value)))
	return append(out, value...)
}

func main() {
	// Business-selected per-batch limits: depth, message size, node count.
	limits := tlv.Limits{
		MaxDepth:        16,
		MaxMessageBytes: 64 << 10, // 64 KiB per message
		MaxNodes:        10_000,
	}
	// Batch-wide quotas: 8 MiB of input bytes and 200k nodes total.
	budget := tlv.NewBudget(limits, 8<<20, 200_000)

	good := container(0x10,
		container(0x11, leaf(0x20, []byte("temperature=21.5"))),
		leaf(0x21, []byte("humidity=55%")),
	)

	messages := make([]tlv.Message, 1_000)
	for i := range messages {
		if i == 999 {
			messages[i] = tlv.Message{ID: i, Input: []byte{0x80, 0x01, 0x00, 0x05, 0xAA}}
			continue
		}
		messages[i] = tlv.Message{ID: i, Input: good}
	}

	guard := tlv.NewMemoryGuard()
	outcomes, stats := tlv.Batch(messages, budget, tlv.BatchConfig{
		Workers:        12,
		MaxDegradation: 0.20,
		Feedback:       guard.Pressure,
	})

	classTally := map[tlv.ErrorClass]int{}
	for _, o := range outcomes {
		classTally[o.Class]++
	}

	rss, _ := guard.RSS()
	fmt.Println("== nested TLV batch report ==")
	fmt.Printf("messages        : %d\n", stats.Total)
	fmt.Printf("succeeded       : %d (%.4f success rate)\n",
		stats.Succeeded, stats.SuccessRate())
	fmt.Printf("failed classes  : %v\n", classTally)
	fmt.Printf("worker panics   : %d\n", stats.Panics)
	fmt.Printf("parallelism     : base=%d floor=%d peak=%d (max drop 20%%)\n",
		12, stats.MinWorkers, stats.PeakWorkers)
	fmt.Printf("budget consumed : %d bytes, %d nodes, %d denials\n",
		stats.Budget.BytesUsed, stats.Budget.NodesUsed, stats.Budget.Denied)
	fmt.Printf("peak RSS        : %.2f MiB (ceiling 128 MiB)\n",
		float64(rss)/(1<<20))
}
