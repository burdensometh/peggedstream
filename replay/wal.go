package replay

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
)

const maxFrameBytes = 64 << 20

type Frame struct {
	Offset uint64          `json:"offset"`
	Kind   string          `json:"kind"`
	At     int64           `json:"at"`
	Data   json.RawMessage `json:"data"`
}

type WAL struct {
	mu   sync.Mutex
	path string
	next uint64
}

func OpenWAL(path string) (*WAL, error) {
	if path == "" {
		return nil, errors.New("wal path is required")
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, err
	}
	w := &WAL{path: path, next: 1}
	frames, err := w.readLocked()
	if err != nil {
		return nil, err
	}
	if len(frames) > 0 {
		w.next = frames[len(frames)-1].Offset + 1
	}
	return w, nil
}

func (w *WAL) Append(kind string, at int64, value any) (Frame, error) {
	if kind == "" {
		return Frame{}, errors.New("wal kind is required")
	}
	data, err := json.Marshal(value)
	if err != nil {
		return Frame{}, err
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	frame := Frame{Offset: w.next, Kind: kind, At: at, Data: data}
	raw, err := json.Marshal(frame)
	if err != nil {
		return Frame{}, err
	}
	if err = appendFrame(w.path, raw); err != nil {
		return Frame{}, err
	}
	w.next++
	return frame, nil
}

func (w *WAL) ReadAll() ([]Frame, error) { w.mu.Lock(); defer w.mu.Unlock(); return w.readLocked() }
func (w *WAL) NextOffset() uint64        { w.mu.Lock(); defer w.mu.Unlock(); return w.next }

func (w *WAL) readLocked() ([]Frame, error) {
	file, err := os.Open(w.path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer file.Close()
	reader := bufio.NewReader(file)
	var frames []Frame
	for {
		raw, err := readFrame(reader)
		if errors.Is(err, io.EOF) {
			return frames, nil
		}
		if err != nil {
			return nil, err
		}
		var frame Frame
		if err := json.Unmarshal(raw, &frame); err != nil {
			return nil, err
		}
		if frame.Offset != uint64(len(frames)+1) {
			return nil, errors.New("wal offsets are not contiguous")
		}
		frames = append(frames, frame)
	}
}

func appendFrame(path string, raw []byte) error {
	if len(raw) > maxFrameBytes {
		return errors.New("wal frame exceeds size limit")
	}
	file, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	defer file.Close()
	header := make([]byte, 8)
	binary.BigEndian.PutUint64(header, uint64(len(raw)))
	sum := sha256.Sum256(raw)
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

func readFrame(reader io.Reader) ([]byte, error) {
	header := make([]byte, 8)
	if _, err := io.ReadFull(reader, header); err != nil {
		return nil, err
	}
	length := binary.BigEndian.Uint64(header)
	if length > maxFrameBytes {
		return nil, errors.New("wal frame exceeds size limit")
	}
	expected := make([]byte, sha256.Size)
	if _, err := io.ReadFull(reader, expected); err != nil {
		return nil, fmt.Errorf("torn wal checksum: %w", err)
	}
	raw := make([]byte, int(length))
	if _, err := io.ReadFull(reader, raw); err != nil {
		return nil, fmt.Errorf("torn wal payload: %w", err)
	}
	actual := sha256.Sum256(raw)
	if string(actual[:]) != string(expected) {
		return nil, errors.New("wal checksum mismatch")
	}
	return raw, nil
}
