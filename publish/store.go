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

type Store interface {
	Append(Batch) error
	Load() ([]Batch, error)
}

type MemoryStore struct {
	mu      sync.Mutex
	batches []Batch
}

func (s *MemoryStore) Append(batch Batch) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.batches = append(s.batches, cloneBatch(batch))
	return nil
}
func (s *MemoryStore) Load() ([]Batch, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Batch, len(s.batches))
	for i, b := range s.batches {
		out[i] = cloneBatch(b)
	}
	return out, nil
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
	raw, err := json.Marshal(batch)
	if err != nil {
		return err
	}
	if len(raw) > maxBatchBytes {
		return errors.New("outbox batch exceeds size limit")
	}
	sum := sha256.Sum256(raw)
	s.mu.Lock()
	defer s.mu.Unlock()
	file, err := os.OpenFile(s.path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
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

func (s *FileStore) Load() ([]Batch, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	file, err := os.Open(s.path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer file.Close()
	reader := bufio.NewReader(file)
	var batches []Batch
	for {
		header := make([]byte, 8)
		_, err = io.ReadFull(reader, header)
		if errors.Is(err, io.EOF) {
			return batches, nil
		}
		if err != nil {
			return nil, fmt.Errorf("torn outbox length: %w", err)
		}
		length := binary.BigEndian.Uint64(header)
		if length > maxBatchBytes {
			return nil, errors.New("outbox frame exceeds size limit")
		}
		expected := make([]byte, sha256.Size)
		if _, err = io.ReadFull(reader, expected); err != nil {
			return nil, fmt.Errorf("torn outbox checksum: %w", err)
		}
		raw := make([]byte, int(length))
		if _, err = io.ReadFull(reader, raw); err != nil {
			return nil, fmt.Errorf("torn outbox payload: %w", err)
		}
		actual := sha256.Sum256(raw)
		if string(actual[:]) != string(expected) {
			return nil, errors.New("outbox checksum mismatch")
		}
		var batch Batch
		if err = json.Unmarshal(raw, &batch); err != nil {
			return nil, err
		}
		batches = append(batches, batch)
	}
}

func cloneBatch(batch Batch) Batch {
	copy := batch
	copy.Events = append([]domain.Output(nil), batch.Events...)
	return copy
}
