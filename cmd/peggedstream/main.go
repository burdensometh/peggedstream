package main

import (
	"flag"
	"log"
	"net/http"
	"path/filepath"
	"time"

	"peggedstream/domain"
	"peggedstream/runtime"
	"peggedstream/server"
)

func main() {
	defaultData, _ := filepath.Abs("./var")
	data := flag.String("data", defaultData, "absolute data directory")
	listen := flag.String("listen", "127.0.0.1:8086", "HTTP listen address")
	before := flag.Int64("before", 30, "allowed time before left record")
	after := flag.Int64("after", 30, "allowed time after left record")
	mode := flag.String("mode", "windowed", "join mode: windowed or as-of")
	flag.Parse()
	joinMode, err := domain.ParseJoinMode(*mode)
	if err != nil {
		log.Fatal(err)
	}
	rt, err := runtime.Open(runtime.Config{DataDir: *data, Contract: "bounded-v1", Mode: joinMode, Window: domain.Window{Before: *before, After: *after, LowerInclusive: true, UpperInclusive: true}}, time.Now)
	if err != nil {
		log.Fatal(err)
	}
	httpServer := &http.Server{Addr: *listen, Handler: server.New(rt).Handler(), ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 15 * time.Second, WriteTimeout: 30 * time.Second, IdleTimeout: 60 * time.Second}
	log.Printf("PeggedStream listening on %s with data %s", *listen, *data)
	if err = httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatal(err)
	}
}
