package publish

import (
	"bufio"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"

	"peggedstream/domain"
)

const maxBatchBytes = 64 << 20

type Batch struct {
	ID        uint64          `json:"id"`
	CreatedAt int64           `json:"created_at"`
	Events    []domain.Output `json:"events"`
}

// Store persists the outbox log. Batch frames carry full output bodies; compact
// markers declare that a contiguous batch prefix has been replaced by compact
// evidence. Both frame kinds are checksummed and fsynced, so an interrupted
// reclaim leaves either no marker or a fully durable one.
//
// Rewrite atomically replaces the log with the surviving live batches plus the
// latest compaction marker. It is called only after a marker is built, so a
// crash at any point leaves either the old complete log (reclaim resumes) or
// the new compacted log (evidence already retained).
type Store interface {
	Append(batch Batch) error
	Rewrite(liveBatches []Batch, latestMarker *CompactMarker) error
	Load() (batches []Batch, markers []CompactMarker, err error)
}

type MemoryStore struct {
	mu      sync.Mutex
	batches []Batch
	markers []CompactMarker
}

func NewMemoryStore() *MemoryStore { return &MemoryStore{} }

func (s *MemoryStore) Append(batch Batch) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.batches = append(s.batches, cloneBatch(batch))
	return nil
}

// Rewrite collapses the memory log to the surviving batches plus the single
// latest marker. Prior markers are fully superseded because their units are
// included in the latest marker's prefix.
func (s *MemoryStore) Rewrite(liveBatches []Batch, latestMarker *CompactMarker) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.batches = make([]Batch, len(liveBatches))
	for i, b := range liveBatches {
		s.batches[i] = cloneBatch(b)
	}
	if latestMarker == nil {
		s.markers = nil
	} else {
		s.markers = []CompactMarker{cloneMarker(*latestMarker)}
	}
	return nil
}

func (s *MemoryStore) Load() ([]Batch, []CompactMarker, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Batch, len(s.batches))
	for i, b := range s.batches {
		out[i] = cloneBatch(b)
	}
	markers := make([]CompactMarker, len(s.markers))
	for i, m := range s.markers {
		markers[i] = cloneMarker(m)
	}
	return out, markers, nil
}

// framedRecord is the on-disk envelope. The type tag lets Load distinguish
// batch frames from compaction markers within a single append-only file.
type framedRecord struct {
	Type   string         `json:"type"`
	Batch  *Batch         `json:"batch,omitempty"`
	Marker *CompactMarker `json:"marker,omitempty"`
}

type FileStore struct {
	mu   sync.Mutex
	path string
}

func NewFileStore(path string) (*FileStore, error) {
	if path == "" {
		return nil, errors.New("outbox path is required")
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, err
	}
	return &FileStore{path: path}, nil
}

func (s *FileStore) Append(batch Batch) error {
	raw, err := json.Marshal(framedRecord{Type: "batch", Batch: &batch})
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return writeFrame(s.path, raw)
}

// Rewrite rebuilds the log in a sibling temp file — one frame per surviving
// batch followed by the latest compact marker — fsyncs it, and renames it over
// the original. The rename is atomic on the same directory, so readers always
// see either the old complete log or the fully compacted one.
func (s *FileStore) Rewrite(liveBatches []Batch, latestMarker *CompactMarker) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	dir, name := filepath.Split(s.path)
	temp, err := os.CreateTemp(dir, "."+name+".compact-*")
	if err != nil {
		return err
	}
	tempPath := temp.Name()
	cleanup := func() { _ = os.Remove(tempPath) }
	if err = temp.Chmod(0o600); err != nil {
		_ = temp.Close()
		cleanup()
		return err
	}
	writeRecord := func(record framedRecord) error {
		raw, err := json.Marshal(record)
		if err != nil {
			return err
		}
		if len(raw) > maxBatchBytes {
			return errors.New("outbox frame exceeds size limit")
		}
		sum := sha256.Sum256(raw)
		header := make([]byte, 8)
		binary.BigEndian.PutUint64(header, uint64(len(raw)))
		if _, err = temp.Write(header); err != nil {
			return err
		}
		if _, err = temp.Write(sum[:]); err != nil {
			return err
		}
		_, err = temp.Write(raw)
		return err
	}
	for i := range liveBatches {
		batch := liveBatches[i]
		if err = writeRecord(framedRecord{Type: "batch", Batch: &batch}); err != nil {
			_ = temp.Close()
			cleanup()
			return err
		}
	}
	if latestMarker != nil {
		marker := *latestMarker
		if err = writeRecord(framedRecord{Type: "compact", Marker: &marker}); err != nil {
			_ = temp.Close()
			cleanup()
			return err
		}
	}
	if err = temp.Sync(); err != nil {
		_ = temp.Close()
		cleanup()
		return err
	}
	if err = temp.Close(); err != nil {
		cleanup()
		return err
	}
	if err = os.Rename(tempPath, s.path); err != nil {
		cleanup()
		return err
	}
	return syncDir(dir)
}

func writeFrame(path string, raw []byte) error {
	if len(raw) > maxBatchBytes {
		return errors.New("outbox frame exceeds size limit")
	}
	sum := sha256.Sum256(raw)
	file, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return err
	}
	defer file.Close()
	header := make([]byte, 8)
	binary.BigEndian.PutUint64(header, uint64(len(raw)))
	if _, err = file.Write(header); err == nil {
		_, err = file.Write(sum[:])
	}
	if err == nil {
		_, err = file.Write(raw)
	}
	if err == nil {
		err = file.Sync()
	}
	return err
}

// syncDir flushes the directory entry so a rename survives a power loss even
// when the data file itself has already been fsynced.
func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

func (s *FileStore) Load() ([]Batch, []CompactMarker, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	file, err := os.Open(s.path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil, nil
	}
	if err != nil {
		return nil, nil, err
	}
	defer file.Close()
	reader := bufio.NewReader(file)
	var batches []Batch
	var markers []CompactMarker
	for {
		header := make([]byte, 8)
		_, err = io.ReadFull(reader, header)
		if errors.Is(err, io.EOF) {
			return batches, markers, nil
		}
		if err != nil {
			return nil, nil, fmt.Errorf("torn outbox length: %w", err)
		}
		length := binary.BigEndian.Uint64(header)
		if length > maxBatchBytes {
			return nil, nil, errors.New("outbox frame exceeds size limit")
		}
		expected := make([]byte, sha256.Size)
		if _, err = io.ReadFull(reader, expected); err != nil {
			return nil, nil, fmt.Errorf("torn outbox checksum: %w", err)
		}
		raw := make([]byte, int(length))
		if _, err = io.ReadFull(reader, raw); err != nil {
			return nil, nil, fmt.Errorf("torn outbox payload: %w", err)
		}
		actual := sha256.Sum256(raw)
		if string(actual[:]) != string(expected) {
			return nil, nil, errors.New("outbox checksum mismatch")
		}
		var record framedRecord
		if err = json.Unmarshal(raw, &record); err != nil {
			return nil, nil, err
		}
		switch record.Type {
		case "batch":
			if record.Batch == nil {
				return nil, nil, errors.New("outbox batch frame missing body")
			}
			batches = append(batches, *record.Batch)
		case "compact":
			if record.Marker == nil {
				return nil, nil, errors.New("outbox compact frame missing marker")
			}
			markers = append(markers, *record.Marker)
		default:
			return nil, nil, fmt.Errorf("unknown outbox frame type %q", record.Type)
		}
	}
}

func cloneBatch(batch Batch) Batch {
	copy := batch
	copy.Events = append([]domain.Output(nil), batch.Events...)
	return copy
}

func cloneMarker(marker CompactMarker) CompactMarker {
	copy := marker
	copy.Units = append([]ReclaimUnit(nil), marker.Units...)
	return copy
}
