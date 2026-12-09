package raft

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync"

	"raftkv/internal/transport"
)

const (
	raftStateFileName = "raft-state.json"
	snapshotFileName  = "raft-snapshot.json"
	walFileName       = "raft-log.wal"
	maxRecordSize     = 64 << 20 // 64 MiB guard against corrupt length fields
	recordHeaderSize  = 4
	recordCRCSize     = 4
)

// PersistentState is the part of Raft state that must survive restarts.
type PersistentState struct {
	CurrentTerm int    `json:"current_term"`
	VotedFor    string `json:"voted_for"`
}

// Snapshot is the state machine's compacted state at LastIncludedIndex.
type Snapshot struct {
	LastIncludedIndex int    `json:"last_included_index"`
	LastIncludedTerm  int    `json:"last_included_term"`
	Data              []byte `json:"data"`
}

// Storage persists Raft's hard state, replicated log and snapshots. Log and
// snapshot writes must be durable before the corresponding RPC or Propose is
// acknowledged.
type Storage interface {
	SaveState(state PersistentState) error
	LoadState() (PersistentState, error)

	LoadLog() ([]transport.LogEntry, error)
	AppendLog(entries ...transport.LogEntry) error
	TruncateLog(fromIndex int) error
	CompactLog(lastIncludedIndex int) error

	SaveSnapshot(snapshot Snapshot) error
	LoadSnapshot() (*Snapshot, error)
}

// MemoryStorage is an in-memory Storage for tests.
type MemoryStorage struct {
	mu        sync.Mutex
	state     PersistentState
	log       []transport.LogEntry
	baseIndex int
	snapshot  *Snapshot
}

// NewMemoryStorage returns an empty in-memory storage.
func NewMemoryStorage() *MemoryStorage { return &MemoryStorage{} }

// SaveState stores the state in memory.
func (s *MemoryStorage) SaveState(state PersistentState) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.state = state
	return nil
}

// LoadState returns the last saved state.
func (s *MemoryStorage) LoadState() (PersistentState, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.state, nil
}

// LoadLog returns a copy of the in-memory log (entries after the snapshot).
func (s *MemoryStorage) LoadLog() ([]transport.LogEntry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]transport.LogEntry(nil), s.log...), nil
}

// AppendLog appends contiguous entries.
func (s *MemoryStorage) AppendLog(entries ...transport.LogEntry) error {
	if len(entries) == 0 {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	expected := s.baseIndex + 1
	if len(s.log) > 0 {
		expected = s.log[len(s.log)-1].Index + 1
	}
	for _, entry := range entries {
		if entry.Index != expected {
			return fmt.Errorf("storage: append index %d, want %d", entry.Index, expected)
		}
		s.log = append(s.log, entry)
		expected++
	}
	return nil
}

// TruncateLog removes fromIndex and everything after it.
func (s *MemoryStorage) TruncateLog(fromIndex int) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if fromIndex <= 0 || len(s.log) == 0 {
		return nil
	}
	first := s.log[0].Index
	if fromIndex <= first {
		s.log = nil
		return nil
	}
	last := s.log[len(s.log)-1].Index
	if fromIndex > last {
		return nil
	}
	s.log = s.log[:fromIndex-first]
	return nil
}

// CompactLog drops entries up to and including lastIncludedIndex.
func (s *MemoryStorage) CompactLog(lastIncludedIndex int) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if lastIncludedIndex <= s.baseIndex {
		return nil
	}
	kept := make([]transport.LogEntry, 0, len(s.log))
	for _, entry := range s.log {
		if entry.Index > lastIncludedIndex {
			kept = append(kept, entry)
		}
	}
	s.log = kept
	s.baseIndex = lastIncludedIndex
	return nil
}

// SaveSnapshot stores a copy of the snapshot.
func (s *MemoryStorage) SaveSnapshot(snapshot Snapshot) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	copied := snapshot
	copied.Data = append([]byte(nil), snapshot.Data...)
	s.snapshot = &copied
	return nil
}

// LoadSnapshot returns a copy of the stored snapshot, or nil.
func (s *MemoryStorage) LoadSnapshot() (*Snapshot, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.snapshot == nil {
		return nil, nil
	}
	copied := *s.snapshot
	copied.Data = append([]byte(nil), s.snapshot.Data...)
	return &copied, nil
}

// FileStorage stores term/vote in a JSON file, the log in a checksummed
// append-only WAL and the snapshot in a JSON file. A partial or corrupt WAL
// tail is truncated on load, which gives crash consistency for an interrupted
// append.
type FileStorage struct {
	dir          string
	statePath    string
	snapshotPath string
	walPath      string

	mu        sync.Mutex
	wal       *os.File
	entries   []transport.LogEntry
	offsets   map[int]int64 // entry index -> record start offset
	baseIndex int
}

// NewFileStorage creates dir if needed, opens the WAL and recovers its valid
// prefix. The snapshot, if present, sets the log's base index.
func NewFileStorage(dir string) (*FileStorage, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("create data dir %s: %w", dir, err)
	}

	s := &FileStorage{
		dir:          dir,
		statePath:    filepath.Join(dir, raftStateFileName),
		snapshotPath: filepath.Join(dir, snapshotFileName),
		walPath:      filepath.Join(dir, walFileName),
		offsets:      make(map[int]int64),
	}
	if err := s.openWAL(); err != nil {
		return nil, err
	}
	return s, nil
}

func (s *FileStorage) openWAL() error {
	snapshot, err := s.loadSnapshotFile()
	if err != nil {
		return err
	}
	baseIndex := 0
	if snapshot != nil {
		baseIndex = snapshot.LastIncludedIndex
	}

	f, err := os.OpenFile(s.walPath, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return fmt.Errorf("open wal %s: %w", s.walPath, err)
	}

	data, err := io.ReadAll(f)
	if err != nil {
		_ = f.Close()
		return fmt.Errorf("read wal %s: %w", s.walPath, err)
	}

	entries, offsets, goodOffset, err := decodeWAL(data, baseIndex)
	if err != nil {
		_ = f.Close()
		return fmt.Errorf("scan wal %s: %w", s.walPath, err)
	}

	if int64(len(data)) > goodOffset {
		if err := f.Truncate(goodOffset); err != nil {
			_ = f.Close()
			return fmt.Errorf("truncate wal to %d: %w", goodOffset, err)
		}
	}
	if _, err := f.Seek(0, io.SeekEnd); err != nil {
		_ = f.Close()
		return fmt.Errorf("seek wal end: %w", err)
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return fmt.Errorf("fsync wal: %w", err)
	}
	if err := syncDir(s.dir); err != nil {
		_ = f.Close()
		return err
	}

	s.wal = f
	s.entries = entries
	s.offsets = offsets
	s.baseIndex = baseIndex
	return nil
}

// Close releases the WAL file handle. It is safe to call more than once.
func (s *FileStorage) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.wal == nil {
		return nil
	}
	err := s.wal.Close()
	s.wal = nil
	return err
}

// SaveState atomically replaces the state file and fsyncs file and directory.
func (s *FileStorage) SaveState(state PersistentState) error {
	data, err := json.Marshal(state)
	if err != nil {
		return fmt.Errorf("marshal raft state: %w", err)
	}
	return writeFileAtomic(s.dir, s.statePath, "raft-state-*.tmp", data)
}

// LoadState reads the state file; a missing file means fresh state.
func (s *FileStorage) LoadState() (PersistentState, error) {
	data, err := os.ReadFile(s.statePath)
	if errors.Is(err, os.ErrNotExist) {
		return PersistentState{}, nil
	}
	if err != nil {
		return PersistentState{}, fmt.Errorf("read state file: %w", err)
	}

	var state PersistentState
	if err := json.Unmarshal(data, &state); err != nil {
		return PersistentState{}, fmt.Errorf("parse state file: %w", err)
	}
	return state, nil
}

// LoadLog returns a copy of the recovered log.
func (s *FileStorage) LoadLog() ([]transport.LogEntry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]transport.LogEntry(nil), s.entries...), nil
}

// AppendLog writes and fsyncs entries before exposing them. On any error the
// WAL is rolled back to its prior size.
func (s *FileStorage) AppendLog(entries ...transport.LogEntry) error {
	if len(entries) == 0 {
		return nil
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.wal == nil {
		return errors.New("storage: wal is closed")
	}

	expected := s.baseIndex + 1
	if len(s.entries) > 0 {
		expected = s.entries[len(s.entries)-1].Index + 1
	}
	for _, entry := range entries {
		if entry.Index != expected {
			return fmt.Errorf("storage: append index %d, want %d", entry.Index, expected)
		}
		expected++
	}

	start, err := s.wal.Seek(0, io.SeekEnd)
	if err != nil {
		return fmt.Errorf("seek wal end: %w", err)
	}

	newOffsets := make(map[int]int64, len(entries))
	offset := start
	for _, entry := range entries {
		record := encodeRecord(encodeEntryPayload(entry))
		if _, err := s.wal.WriteAt(record, offset); err != nil {
			_ = s.wal.Truncate(start)
			_, _ = s.wal.Seek(0, io.SeekEnd)
			return fmt.Errorf("write wal record: %w", err)
		}
		newOffsets[entry.Index] = offset
		offset += int64(len(record))
	}

	if err := s.wal.Sync(); err != nil {
		_ = s.wal.Truncate(start)
		_, _ = s.wal.Seek(0, io.SeekEnd)
		return fmt.Errorf("fsync wal: %w", err)
	}

	s.entries = append(s.entries, entries...)
	for index, offset := range newOffsets {
		s.offsets[index] = offset
	}
	return nil
}

// TruncateLog removes fromIndex and everything after it from the WAL.
func (s *FileStorage) TruncateLog(fromIndex int) error {
	if fromIndex <= 0 {
		return nil
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.wal == nil {
		return errors.New("storage: wal is closed")
	}
	if len(s.entries) == 0 {
		return nil
	}

	first := s.entries[0].Index
	last := s.entries[len(s.entries)-1].Index
	if fromIndex > last {
		return nil
	}

	var offset int64
	if fromIndex <= first {
		offset = 0
	} else {
		var ok bool
		offset, ok = s.offsets[fromIndex]
		if !ok {
			return fmt.Errorf("storage: missing offset for index %d", fromIndex)
		}
	}

	if err := s.wal.Truncate(offset); err != nil {
		return fmt.Errorf("truncate wal to %d: %w", offset, err)
	}
	if _, err := s.wal.Seek(0, io.SeekEnd); err != nil {
		return fmt.Errorf("seek wal end: %w", err)
	}
	if err := s.wal.Sync(); err != nil {
		return fmt.Errorf("fsync wal: %w", err)
	}

	if fromIndex <= first {
		s.entries = nil
		s.offsets = make(map[int]int64)
		return nil
	}
	s.entries = append([]transport.LogEntry(nil), s.entries[:fromIndex-first]...)
	for index := range s.offsets {
		if index >= fromIndex {
			delete(s.offsets, index)
		}
	}
	return nil
}

// CompactLog rewrites the WAL with only entries after lastIncludedIndex. It is
// called after the snapshot covering that index has been fsynced.
func (s *FileStorage) CompactLog(lastIncludedIndex int) error {
	if lastIncludedIndex <= 0 {
		return nil
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.wal == nil {
		return errors.New("storage: wal is closed")
	}
	if lastIncludedIndex <= s.baseIndex {
		return nil
	}

	kept := make([]transport.LogEntry, 0, len(s.entries))
	for _, entry := range s.entries {
		if entry.Index > lastIncludedIndex {
			kept = append(kept, entry)
		}
	}
	expected := lastIncludedIndex + 1
	for _, entry := range kept {
		if entry.Index != expected {
			return fmt.Errorf("storage: compact log gap at index %d, want %d", entry.Index, expected)
		}
		expected++
	}

	tmp, err := os.CreateTemp(s.dir, "raft-log-*.tmp")
	if err != nil {
		return fmt.Errorf("create temp wal: %w", err)
	}
	tmpName := tmp.Name()

	offsets := make(map[int]int64, len(kept))
	var offset int64
	for _, entry := range kept {
		record := encodeRecord(encodeEntryPayload(entry))
		if _, err := tmp.Write(record); err != nil {
			_ = tmp.Close()
			_ = os.Remove(tmpName)
			return fmt.Errorf("write temp wal: %w", err)
		}
		offsets[entry.Index] = offset
		offset += int64(len(record))
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		return fmt.Errorf("fsync temp wal: %w", err)
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return fmt.Errorf("close temp wal: %w", err)
	}
	if err := os.Rename(tmpName, s.walPath); err != nil {
		_ = os.Remove(tmpName)
		return fmt.Errorf("replace wal: %w", err)
	}

	// The old handle still points at the unlinked file; close it and reopen
	// the new WAL so subsequent appends use the compacted file.
	_ = s.wal.Close()
	newFile, err := os.OpenFile(s.walPath, os.O_RDWR, 0o644)
	if err != nil {
		s.wal = nil
		return fmt.Errorf("reopen compacted wal: %w", err)
	}
	if _, err := newFile.Seek(0, io.SeekEnd); err != nil {
		_ = newFile.Close()
		s.wal = nil
		return fmt.Errorf("seek compacted wal: %w", err)
	}
	if err := newFile.Sync(); err != nil {
		_ = newFile.Close()
		s.wal = nil
		return fmt.Errorf("fsync compacted wal: %w", err)
	}
	if err := syncDir(s.dir); err != nil {
		_ = newFile.Close()
		s.wal = nil
		return err
	}

	s.wal = newFile
	s.entries = kept
	s.offsets = offsets
	s.baseIndex = lastIncludedIndex
	return nil
}

// SaveSnapshot atomically writes the snapshot file.
func (s *FileStorage) SaveSnapshot(snapshot Snapshot) error {
	data, err := json.Marshal(snapshot)
	if err != nil {
		return fmt.Errorf("marshal snapshot: %w", err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return writeFileAtomic(s.dir, s.snapshotPath, "raft-snapshot-*.tmp", data)
}

// LoadSnapshot reads the snapshot file; a missing file returns nil.
func (s *FileStorage) LoadSnapshot() (*Snapshot, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.loadSnapshotFile()
}

func (s *FileStorage) loadSnapshotFile() (*Snapshot, error) {
	data, err := os.ReadFile(s.snapshotPath)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read snapshot file: %w", err)
	}

	var snapshot Snapshot
	if err := json.Unmarshal(data, &snapshot); err != nil {
		return nil, fmt.Errorf("parse snapshot file: %w", err)
	}
	snapshot.Data = append([]byte(nil), snapshot.Data...)
	return &snapshot, nil
}

func writeFileAtomic(dir, path, prefix string, data []byte) error {
	tmp, err := os.CreateTemp(dir, prefix)
	if err != nil {
		return fmt.Errorf("create temp file: %w", err)
	}
	tmpName := tmp.Name()
	cleanup := func() {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
	}

	if _, err := tmp.Write(data); err != nil {
		cleanup()
		return fmt.Errorf("write temp file: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		cleanup()
		return fmt.Errorf("fsync temp file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return fmt.Errorf("close temp file: %w", err)
	}
	if err := os.Rename(tmpName, path); err != nil {
		_ = os.Remove(tmpName)
		return fmt.Errorf("rename temp file: %w", err)
	}
	return syncDir(dir)
}

func encodeEntryPayload(entry transport.LogEntry) []byte {
	payload := make([]byte, 8+8+4+len(entry.Command))
	binary.BigEndian.PutUint64(payload[0:8], uint64(entry.Term))
	binary.BigEndian.PutUint64(payload[8:16], uint64(entry.Index))
	binary.BigEndian.PutUint32(payload[16:20], uint32(len(entry.Command)))
	copy(payload[20:], entry.Command)
	return payload
}

func decodeEntryPayload(payload []byte) (transport.LogEntry, error) {
	if len(payload) < 20 {
		return transport.LogEntry{}, errors.New("short entry payload")
	}
	term := int(int64(binary.BigEndian.Uint64(payload[0:8])))
	index := int(int64(binary.BigEndian.Uint64(payload[8:16])))
	cmdLen := int(binary.BigEndian.Uint32(payload[16:20]))
	if cmdLen < 0 || 20+cmdLen != len(payload) {
		return transport.LogEntry{}, errors.New("invalid command length")
	}
	command := append([]byte(nil), payload[20:20+cmdLen]...)
	return transport.LogEntry{Term: term, Index: index, Command: command}, nil
}

func encodeRecord(payload []byte) []byte {
	record := make([]byte, recordHeaderSize+len(payload)+recordCRCSize)
	binary.BigEndian.PutUint32(record[0:recordHeaderSize], uint32(len(payload)))
	copy(record[recordHeaderSize:], payload)
	binary.BigEndian.PutUint32(record[recordHeaderSize+len(payload):], crc32.ChecksumIEEE(payload))
	return record
}

// decodeWAL returns the valid prefix of entries, their offsets and the byte
// length of that prefix. Records at or below baseIndex are skipped; the first
// kept entry must be baseIndex+1. A short, oversized or checksum-invalid record
// ends the prefix and is treated as a crash tail.
func decodeWAL(data []byte, baseIndex int) ([]transport.LogEntry, map[int]int64, int64, error) {
	entries := make([]transport.LogEntry, 0)
	offsets := make(map[int]int64)

	offset := 0
	prevIndex := 0
	for offset < len(data) {
		recordStart := offset
		if len(data)-offset < recordHeaderSize {
			break
		}
		payloadLen := int(binary.BigEndian.Uint32(data[offset : offset+recordHeaderSize]))
		if payloadLen <= 0 || payloadLen > maxRecordSize {
			break
		}
		recordLen := recordHeaderSize + payloadLen + recordCRCSize
		if len(data)-offset < recordLen {
			break
		}

		payload := data[offset+recordHeaderSize : offset+recordHeaderSize+payloadLen]
		wantCRC := binary.BigEndian.Uint32(data[offset+recordHeaderSize+payloadLen : offset+recordLen])
		if crc32.ChecksumIEEE(payload) != wantCRC {
			break
		}

		entry, err := decodeEntryPayload(payload)
		if err != nil {
			break
		}

		if prevIndex == 0 {
			// A fresh WAL starts at index 1; a compacted WAL starts at
			// baseIndex+1.
			if entry.Index != 1 && entry.Index != baseIndex+1 {
				break
			}
		} else if entry.Index != prevIndex+1 {
			break
		}
		prevIndex = entry.Index

		if entry.Index > baseIndex {
			if len(entries) == 0 && entry.Index != baseIndex+1 {
				break
			}
			entries = append(entries, entry)
			offsets[entry.Index] = int64(recordStart)
		}

		offset += recordLen
	}

	return entries, offsets, int64(offset), nil
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return fmt.Errorf("open data dir for fsync: %w", err)
	}
	defer d.Close()
	if err := d.Sync(); err != nil {
		return fmt.Errorf("fsync data dir: %w", err)
	}
	return nil
}
