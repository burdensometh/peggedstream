package main

import (
	"flag"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"time"

	"peggedstream/domain"
	"peggedstream/runtime"
	"peggedstream/server"
)

func main() {
	if len(os.Args) > 1 && os.Args[1] == "migrate" {
		runMigrate(os.Args[2:])
		return
	}

	defaultData, _ := filepath.Abs("./var")
	data := flag.String("data", defaultData, "absolute data directory")
	listen := flag.String("listen", "127.0.0.1:8086", "HTTP listen address")
	before := flag.Int64("before", 30, "allowed time before left record")
	after := flag.Int64("after", 30, "allowed time after left record")
	contract := flag.String("contract", "bounded-v1", "join contract identity")
	migrateSnapshot := flag.String("migrate-snapshot", "", "optional peggedstream-v1 snapshot to migrate into -data before serving")
	flag.Parse()

	dataDir := *data
	if abs, err := filepath.Abs(dataDir); err == nil {
		dataDir = abs
	}
	cfg := runtime.Config{
		DataDir:  dataDir,
		Contract: *contract,
		Window:   domain.Window{Before: *before, After: *after, LowerInclusive: true, UpperInclusive: true},
	}
	if *migrateSnapshot != "" {
		report, err := runtime.MigrateV1(cfg, runtime.MigrateOptions{SnapshotPath: *migrateSnapshot, Clock: time.Now})
		if err != nil {
			log.Fatalf("v1 migration failed: %v", err)
		}
		log.Printf("migrated v1 snapshot %s: %d records, %d frontiers, %d outputs, digest %s",
			*migrateSnapshot, report.Records, report.Frontiers, len(report.Outputs), report.SnapshotDigest[:12])
	}
	rt, err := runtime.Open(cfg, time.Now)
	if err != nil {
		log.Fatal(err)
	}
	httpServer := &http.Server{Addr: *listen, Handler: server.New(rt).Handler(), ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 15 * time.Second, WriteTimeout: 30 * time.Second, IdleTimeout: 60 * time.Second}
	log.Printf("PeggedStream listening on %s with data %s", *listen, dataDir)
	if err = httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatal(err)
	}
}
