// Command migrate-v1 migrates a stored peggedstream-v1 snapshot into a
// current PeggedStream data directory. It is the standalone entry point for
// the same staged, idempotent migration exposed by `peggedstream migrate`
// and POST /v1/migrate.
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

func main() {
	snapshot := flag.String("snapshot", "", "path to the peggedstream-v1 snapshot JSON (required)")
	snapshotInput := flag.String("input", "", "alias for -snapshot")
	snapshotFile := flag.String("file", "", "alias for -snapshot")
	data := flag.String("data", "", "target data directory (absolute path recommended; required)")
	dataDir := flag.String("datadir", "", "alias for -data")
	dataDirDash := flag.String("data-dir", "", "alias for -data")
	contract := flag.String("contract", "bounded-v1", "join contract identity used to reconstruct outputs")
	before := flag.Int64("before", 30, "allowed time before the left record")
	after := flag.Int64("after", 30, "allowed time after the left record")
	flag.Parse()

	snapshotPath := firstNonEmpty(*snapshot, *snapshotInput, *snapshotFile)
	dataPath := firstNonEmpty(*data, *dataDir, *dataDirDash)
	if snapshotPath == "" || dataPath == "" {
		fmt.Fprintln(os.Stderr, "usage: migrate-v1 -snapshot <v1.json> -data <data-dir> [-contract bounded-v1] [-before 30] [-after 30]")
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
