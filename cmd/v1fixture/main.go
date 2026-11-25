package main

import (
	"flag"
	"log"
	"os"
	"peggedstream/replay"
)

func main() {
	out := flag.String("out", "representative.json", "output path")
	flag.Parse()
	snapshot := replay.V1Snapshot{Records: []replay.V1Record{{Side: "left", Source: "orders", Partition: "p0", Sequence: 1, Key: "acct-7", Timestamp: 100, Payload: map[string]string{"order": "o-1"}}, {Side: "right", Source: "payments", Partition: "p0", Sequence: 1, Key: "acct-7", Timestamp: 108, Payload: map[string]string{"payment": "p-1"}}}, Frontiers: map[string]int64{"left/orders/p0": 130, "right/payments/p0": 138}, Cursors: map[string]uint64{"settlement": 1}}
	raw, err := replay.EncodeV1(snapshot)
	if err != nil {
		log.Fatal(err)
	}
	raw = append(raw, '\n')
	if err = os.WriteFile(*out, raw, 0o600); err != nil {
		log.Fatal(err)
	}
}
