package main

import (
	"flag"
	"fmt"
	"log"
	"net/http"
	"path/filepath"
	"strconv"
	"time"

	"peggedstream/domain"
	"peggedstream/runtime"
	"peggedstream/server"
)

// graceFlag accepts either a raw integer number of clock nanoseconds (the
// same unit used by the injected clock and output timestamps) or a Go
// duration string such as "250ms" or "5s".
type graceFlag struct{ nanos int64 }

func (f *graceFlag) Set(raw string) error {
	if n, err := strconv.ParseInt(raw, 10, 64); err == nil {
		if n < 0 {
			return fmt.Errorf("grace must be non-negative")
		}
		f.nanos = n
		return nil
	}
	d, err := time.ParseDuration(raw)
	if err != nil {
		return fmt.Errorf("invalid grace %q: expected nanoseconds or a duration like 5s", raw)
	}
	if d < 0 {
		return fmt.Errorf("grace must be non-negative")
	}
	f.nanos = int64(d)
	return nil
}

func (f *graceFlag) String() string {
	if f == nil || f.nanos == 0 {
		return "0"
	}
	return time.Duration(f.nanos).String()
}

func main() {
	defaultData, _ := filepath.Abs("./var")
	data := flag.String("data", defaultData, "absolute data directory")
	listen := flag.String("listen", "127.0.0.1:8086", "HTTP listen address")
	before := flag.Int64("before", 30, "allowed time before left record")
	after := flag.Int64("after", 30, "allowed time after left record")
	var grace graceFlag
	flag.Var(&grace, "grace", "post-seal grace period: nanoseconds or duration (e.g. 2s); late peers inside it revoke unmatched")
	flag.Var(&grace, "grace-period", "alias of -grace")
	flag.Parse()
	rt, err := runtime.Open(runtime.Config{
		DataDir:  *data,
		Contract: "bounded-v1",
		Window:   domain.Window{Before: *before, After: *after, LowerInclusive: true, UpperInclusive: true},
		Grace:    grace.nanos,
	}, time.Now)
	if err != nil {
		log.Fatal(err)
	}
	httpServer := &http.Server{Addr: *listen, Handler: server.New(rt).Handler(), ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 15 * time.Second, WriteTimeout: 30 * time.Second, IdleTimeout: 60 * time.Second}
	log.Printf("PeggedStream listening on %s with data %s (grace=%s)", *listen, *data, grace.String())
	if err = httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatal(err)
	}
}
