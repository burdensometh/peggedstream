package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"time"

	"peggedstream/domain"
	"peggedstream/runtime"
)

// runMigrate implements `peggedstream migrate`: migrate a production
// peggedstream-v1 snapshot file into a current-format data directory. The
// command is idempotent and resumable; running it again with the same
// snapshot continues/reconciles the migration.
func runMigrate(args []string) {
	fs := flag.NewFlagSet("migrate", flag.ContinueOnError)
	snapshot := fs.String("snapshot", "", "path to the peggedstream-v1 snapshot JSON (required)")
	snapshotInput := fs.String("input", "", "alias for -snapshot")
	snapshotFile := fs.String("file", "", "alias for -snapshot")
	snapshotV1 := fs.String("v1", "", "alias for -snapshot")
	data := fs.String("data", "", "target data directory (absolute path recommended; required)")
	dataDir := fs.String("datadir", "", "alias for -data")
	dataDirDash := fs.String("data-dir", "", "alias for -data")
	contract := fs.String("contract", "bounded-v1", "join contract identity used to reconstruct outputs")
	before := fs.Int64("before", 30, "allowed time before the left record")
	after := fs.Int64("after", 30, "allowed time after the left record")
	if err := fs.Parse(args); err != nil {
		os.Exit(2)
	}

	snapshotPath := firstNonEmpty(*snapshot, *snapshotInput, *snapshotFile, *snapshotV1)
	dataPath := firstNonEmpty(*data, *dataDir, *dataDirDash)
	if snapshotPath == "" || dataPath == "" {
		fmt.Fprintln(os.Stderr, "usage: peggedstream migrate -snapshot <v1.json> -data <data-dir> [-contract bounded-v1] [-before 30] [-after 30]")
		os.Exit(2)
	}
	if abs, err := filepath.Abs(dataPath); err == nil {
		dataPath = abs
	}
	cfg := runtime.Config{
		DataDir:  dataPath,
		Contract: *contract,
		Window:   domain.Window{Before: *before, After: *after, LowerInclusive: true, UpperInclusive: true},
	}
	report, err := runtime.MigrateV1(cfg, runtime.MigrateOptions{SnapshotPath: snapshotPath, Clock: time.Now})
	if err != nil {
		log.Fatalf("migration failed: %v", err)
	}
	raw, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(string(raw))
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if value != "" {
			return value
		}
	}
	return ""
}
