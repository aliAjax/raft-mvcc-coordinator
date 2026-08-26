package infrastructure

import (
	"bufio"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sort"
	"sync"

	"github.com/enterprise-labs/raft-mvcc-coordinator/internal/logstore/domain"
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)
var ErrCorruptSegment = errors.New("corrupt WAL segment")

type FileWAL struct {
	mu           sync.Mutex
	dir          string
	file         *os.File
	segmentStart uint64
	segmentBytes int64
	maxBytes     int64
	fsync        bool
	entries      []domain.Entry
	quarantined  []string
}

func Open(dir string, maxBytes int64, fsync bool) (*FileWAL, error) {
	if maxBytes < 4096 {
		return nil, fmt.Errorf("segment size too small")
	}
	if err := os.MkdirAll(dir, 0750); err != nil {
		return nil, fmt.Errorf("create WAL: %w", err)
	}
	w := &FileWAL{dir: dir, maxBytes: maxBytes, fsync: fsync}
	if err := w.recover(); err != nil {
		return nil, err
	}
	start := uint64(1)
	if len(w.entries) > 0 {
		start = w.entries[len(w.entries)-1].Index + 1
	}
	if err := w.openSegment(start); err != nil {
		return nil, err
	}
	return w, nil
}

func (w *FileWAL) recover() error {
	paths, err := filepath.Glob(filepath.Join(w.dir, "*.wal"))
	if err != nil {
		return fmt.Errorf("glob WAL: %w", err)
	}
	sort.Strings(paths)
	for _, path := range paths {
		entries, err := readSegment(path)
		if err != nil {
			bad := path + ".corrupt"
			if renameErr := os.Rename(path, bad); renameErr != nil {
				return fmt.Errorf("quarantine corrupt WAL: %w", renameErr)
			}
			w.quarantined = append(w.quarantined, bad)
			continue
		}
		for _, e := range entries {
			if len(w.entries) > 0 && e.Index != w.entries[len(w.entries)-1].Index+1 {
				return fmt.Errorf("non-contiguous WAL at %d", e.Index)
			}
			w.entries = append(w.entries, e)
		}
	}
	return nil
}

func readSegment(path string) ([]domain.Entry, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	r := bufio.NewReader(f)
	var result []domain.Entry
	for {
		header := make([]byte, 8)
		if _, err := io.ReadFull(r, header); err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return nil, fmt.Errorf("read record header: %w", err)
		}
		sz := binary.BigEndian.Uint32(header[:4])
		checksum := binary.BigEndian.Uint32(header[4:])
		if sz == 0 || sz > 64<<20 {
			return nil, fmt.Errorf("invalid WAL record size %d", sz)
		}
		data := make([]byte, sz)
		if _, err := io.ReadFull(r, data); err != nil {
			return nil, fmt.Errorf("read record body: %w", err)
		}
		if crc32.Checksum(data, castagnoli) != checksum {
			return nil, fmt.Errorf("WAL checksum mismatch")
		}
		var e domain.Entry
		if err := json.Unmarshal(data, &e); err != nil {
			return nil, fmt.Errorf("decode WAL: %w", err)
		}
		result = append(result, e)
	}
	return result, nil
}

func (w *FileWAL) openSegment(start uint64) error {
	path := filepath.Join(w.dir, fmt.Sprintf("%020d.wal", start))
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_RDWR, 0640)
	if err != nil {
		return fmt.Errorf("open segment: %w", err)
	}
	w.file, w.segmentStart = f, start
	info, _ := f.Stat()
	if info != nil {
		w.segmentBytes = info.Size()
	}
	return nil
}

func (w *FileWAL) Append(ctx context.Context, entry domain.Entry) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	expected := uint64(1)
	if len(w.entries) > 0 {
		expected = w.entries[len(w.entries)-1].Index + 1
	}
	if entry.Index != expected {
		return fmt.Errorf("append index %d, expected %d", entry.Index, expected)
	}
	data, err := json.Marshal(entry)
	if err != nil {
		return fmt.Errorf("encode WAL entry: %w", err)
	}
	if w.segmentBytes+int64(len(data)+8) > w.maxBytes {
		if err := w.file.Close(); err != nil {
			return err
		}
		if err := w.openSegment(entry.Index); err != nil {
			return err
		}
	}
	header := make([]byte, 8)
	binary.BigEndian.PutUint32(header[:4], uint32(len(data)))
	binary.BigEndian.PutUint32(header[4:], crc32.Checksum(data, castagnoli))
	if _, err := w.file.Write(append(header, data...)); err != nil {
		return fmt.Errorf("append WAL: %w", err)
	}
	if w.fsync {
		if err := w.file.Sync(); err != nil {
			return fmt.Errorf("sync WAL: %w", err)
		}
	}
	w.segmentBytes += int64(len(data) + 8)
	w.entries = append(w.entries, entry)
	return nil
}

func (w *FileWAL) Entries(ctx context.Context, from uint64) ([]domain.Entry, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	result := make([]domain.Entry, 0)
	for _, e := range w.entries {
		if e.Index >= from {
			result = append(result, e)
		}
	}
	return result, nil
}
func (w *FileWAL) Truncate(ctx context.Context, through uint64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return nil
}
func (w *FileWAL) LastIndex() uint64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	if len(w.entries) == 0 {
		return 0
	}
	return w.entries[len(w.entries)-1].Index
}
func (w *FileWAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.file == nil {
		return nil
	}
	return w.file.Close()
}
