package raft

import "raftkv/internal/transport"

// Log is the replicated log. entries are contiguous and start at baseIndex+1;
// baseIndex/baseTerm describe the snapshot boundary (used from W5).
type Log struct {
	entries   []transport.LogEntry
	baseIndex int
	baseTerm  int
}

// BaseIndex returns the last index covered by the snapshot (0 before any
// snapshot exists).
func (l *Log) BaseIndex() int { return l.baseIndex }

// BaseTerm returns the term of the entry at BaseIndex.
func (l *Log) BaseTerm() int { return l.baseTerm }

// LastIndex returns the index of the last entry, or BaseIndex if empty.
func (l *Log) LastIndex() int {
	if len(l.entries) == 0 {
		return l.baseIndex
	}
	return l.entries[len(l.entries)-1].Index
}

// LastTerm returns the term of the last entry, or BaseTerm if empty.
func (l *Log) LastTerm() int {
	if len(l.entries) == 0 {
		return l.baseTerm
	}
	return l.entries[len(l.entries)-1].Term
}

// Term returns the term at index, or 0 if the index is outside the log.
func (l *Log) Term(index int) int {
	if index == l.baseIndex {
		return l.baseTerm
	}
	if index < l.baseIndex || index > l.LastIndex() {
		return 0
	}
	return l.entries[index-l.baseIndex-1].Term
}

// Entry returns the entry at index.
func (l *Log) Entry(index int) (transport.LogEntry, bool) {
	if index <= l.baseIndex || index > l.LastIndex() {
		return transport.LogEntry{}, false
	}
	return l.entries[index-l.baseIndex-1], true
}

// Slice returns entries in [from, to). Out-of-range bounds are clamped.
func (l *Log) Slice(from, to int) []transport.LogEntry {
	if from < l.baseIndex+1 {
		from = l.baseIndex + 1
	}
	if to > l.LastIndex()+1 {
		to = l.LastIndex() + 1
	}
	if from >= to {
		return nil
	}

	out := make([]transport.LogEntry, to-from)
	copy(out, l.entries[from-l.baseIndex-1:to-l.baseIndex-1])
	return out
}

// Append adds an entry that must immediately follow the current last index.
func (l *Log) Append(entry transport.LogEntry) {
	l.entries = append(l.entries, entry)
}

// TruncateFrom removes index and everything after it.
func (l *Log) TruncateFrom(index int) {
	if index > l.LastIndex() {
		return
	}
	if index <= l.baseIndex {
		l.entries = nil
		return
	}
	l.entries = l.entries[:index-l.baseIndex-1]
}

// FirstIndexForTerm returns the first index with the given term, or 0.
func (l *Log) FirstIndexForTerm(term int) int {
	if term == l.baseTerm {
		return l.baseIndex
	}
	for i, entry := range l.entries {
		if entry.Term == term {
			return l.baseIndex + i + 1
		}
	}
	return 0
}

// LastIndexForTerm returns the last index with the given term, or 0.
func (l *Log) LastIndexForTerm(term int) int {
	if term == l.baseTerm {
		return l.baseIndex
	}
	for i := len(l.entries) - 1; i >= 0; i-- {
		if l.entries[i].Term == term {
			return l.entries[i].Index
		}
	}
	return 0
}

// InstallSnapshot resets the log to start after the snapshot. The caller is
// responsible for having persisted the snapshot first.
func (l *Log) InstallSnapshot(lastIncludedIndex, lastIncludedTerm int) {
	if lastIncludedIndex <= l.baseIndex {
		return
	}
	l.entries = nil
	l.baseIndex = lastIncludedIndex
	l.baseTerm = lastIncludedTerm
}

// Compact discards entries up to lastIncludedIndex and records the snapshot
// boundary.
func (l *Log) Compact(lastIncludedIndex, lastIncludedTerm int) {
	if lastIncludedIndex <= l.baseIndex {
		return
	}
	kept := make([]transport.LogEntry, 0, len(l.entries))
	for _, entry := range l.entries {
		if entry.Index > lastIncludedIndex {
			kept = append(kept, entry)
		}
	}
	l.entries = kept
	l.baseIndex = lastIncludedIndex
	l.baseTerm = lastIncludedTerm
}
