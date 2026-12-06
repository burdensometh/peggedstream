package replay

import (
	"bufio"
	"bytes"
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

// walMagic prefixes every WAL file written by this version. It is followed by
// an 8-byte big-endian base offset: the absolute offset of the first frame in
// the file. Legacy headerless files are treated as base offset 1.
var walMagic = []byte("PSWAL\x01")

type Frame struct {
	Offset uint64          `json:"offset"`
	Kind   string          `json:"kind"`
	At     int64           `json:"at"`
	Data   json.RawMessage `json:"data"`
}

type WAL struct {
	mu   sync.Mutex
	path string
	base uint64 // absolute offset assigned to the first frame currently in the file
	next uint64 // next absolute offset to assign
}

func OpenWAL(path string) (*WAL, error) {
	if path == "" {
		return nil, errors.New("wal path is required")
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, err
	}
	w := &WAL{path: path, base: 1, next: 1}
	base, frames, err := w.readLocked()
	if err != nil {
		return nil, err
	}
	w.base = base
	w.next = base + uint64(len(frames))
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
	if len(raw) > maxFrameBytes {
		return Frame{}, errors.New("wal frame exceeds size limit")
	}
	if err = w.appendLocked(raw); err != nil {
		return Frame{}, err
	}
	w.next++
	return frame, nil
}

func (w *WAL) ReadAll() ([]Frame, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	_, frames, err := w.readLocked()
	return frames, err
}

func (w *WAL) NextOffset() uint64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.next
}

// BaseOffset reports the absolute offset of the first frame still held by the
// WAL. A freshly truncated WAL starts at the checkpoint boundary plus one.
func (w *WAL) BaseOffset() uint64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.base
}

// TruncateResult describes a physical prefix truncation.
type TruncateResult struct {
	KeptFromOffset uint64 `json:"kept_from_offset"`
	RemovedFrames  int    `json:"removed_frames"`
	KeptFrames     int    `json:"kept_frames"`
}

// TruncatePrefix physically removes every frame whose offset is below
// keepFrom. The replacement file is built in the same directory, fsynced, and
// swapped in atomically; a crash at any point leaves either the old file or a
// fully valid new file, never a mixture. The new file header records keepFrom
// as its base so absolute offset numbering continues across truncations.
func (w *WAL) TruncatePrefix(keepFrom uint64) (TruncateResult, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	_, frames, err := w.readLocked()
	if err != nil {
		return TruncateResult{}, err
	}
	if keepFrom < w.base || keepFrom > w.next {
		return TruncateResult{}, fmt.Errorf("truncate offset %d is outside wal range [%d,%d]", keepFrom, w.base, w.next)
	}
	kept := make([]Frame, 0, len(frames))
	removed := 0
	for _, frame := range frames {
		if frame.Offset < keepFrom {
			removed++
			continue
		}
		kept = append(kept, frame)
	}
	dir := filepath.Dir(w.path)
	temp, err := os.CreateTemp(dir, ".wal-*.tmp")
	if err != nil {
		return TruncateResult{}, err
	}
	tempPath := temp.Name()
	defer os.Remove(tempPath)
	rollback := func(cause error) (TruncateResult, error) {
		_ = temp.Close()
		return TruncateResult{}, cause
	}
	if err = temp.Chmod(0o600); err != nil {
		return rollback(err)
	}
	header := make([]byte, len(walMagic)+8)
	copy(header, walMagic)
	binary.BigEndian.PutUint64(header[len(walMagic):], keepFrom)
	if _, err = temp.Write(header); err != nil {
		return rollback(err)
	}
	for _, frame := range kept {
		raw, marshalErr := json.Marshal(frame)
		if marshalErr != nil {
			return rollback(marshalErr)
		}
		if err = writeFrame(temp, raw); err != nil {
			return rollback(err)
		}
	}
	if err = temp.Sync(); err != nil {
		return rollback(err)
	}
	if err = temp.Close(); err != nil {
		return TruncateResult{}, err
	}
	if err = os.Rename(tempPath, w.path); err != nil {
		return TruncateResult{}, err
	}
	if err = syncDir(dir); err != nil {
		return TruncateResult{}, err
	}
	w.base = keepFrom
	w.next = keepFrom + uint64(len(kept))
	return TruncateResult{KeptFromOffset: keepFrom, RemovedFrames: removed, KeptFrames: len(kept)}, nil
}

func (w *WAL) appendLocked(raw []byte) error {
	file, err := os.OpenFile(w.path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return err
	}
	if info.Size() == 0 {
		// New file (or a fully truncated one that was removed): stamp the
		// header so the first frame's absolute offset survives reopening.
		header := make([]byte, len(walMagic)+8)
		copy(header, walMagic)
		binary.BigEndian.PutUint64(header[len(walMagic):], w.next)
		if _, err = file.Write(header); err != nil {
			return err
		}
		w.base = w.next
	}
	if err = writeFrame(file, raw); err != nil {
		return err
	}
	return file.Sync()
}

// readLocked opens the WAL and returns the base offset and every frame that
// passes framing and checksum validation.
func (w *WAL) readLocked() (uint64, []Frame, error) {
	file, err := os.Open(w.path)
	if errors.Is(err, os.ErrNotExist) {
		return 1, nil, nil
	}
	if err != nil {
		return 0, nil, err
	}
	defer file.Close()
	reader := bufio.NewReader(file)
	base := uint64(1)
	if peek, peekErr := reader.Peek(len(walMagic)); peekErr == nil && bytes.Equal(peek, walMagic) {
		header := make([]byte, len(walMagic)+8)
		if _, err = io.ReadFull(reader, header); err != nil {
			return 0, nil, err
		}
		base = binary.BigEndian.Uint64(header[len(walMagic):])
		if base == 0 {
			return 0, nil, errors.New("wal base offset cannot be zero")
		}
	}
	var frames []Frame
	for {
		raw, err := readFrame(reader)
		if errors.Is(err, io.EOF) {
			return base, frames, nil
		}
		if err != nil {
			return 0, nil, err
		}
		var frame Frame
		if err := json.Unmarshal(raw, &frame); err != nil {
			return 0, nil, err
		}
		if frame.Offset != base+uint64(len(frames)) {
			return 0, nil, errors.New("wal offsets are not contiguous")
		}
		frames = append(frames, frame)
	}
}

func writeFrame(writer io.Writer, raw []byte) error {
	if len(raw) > maxFrameBytes {
		return errors.New("wal frame exceeds size limit")
	}
	header := make([]byte, 8)
	binary.BigEndian.PutUint64(header, uint64(len(raw)))
	sum := sha256.Sum256(raw)
	if _, err := writer.Write(header); err != nil {
		return err
	}
	if _, err := writer.Write(sum[:]); err != nil {
		return err
	}
	_, err := writer.Write(raw)
	return err
}

func syncDir(dir string) error {
	handle, err := os.Open(dir)
	if err != nil {
		return err
	}
	err = handle.Sync()
	if closeErr := handle.Close(); err == nil {
		err = closeErr
	}
	return err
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
	return writeFrame(file, raw)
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
