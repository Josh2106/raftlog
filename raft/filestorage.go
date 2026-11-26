package raft

import (
	"bufio"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sync"
)

// FileStorage is a durable Storage backed by two files in a directory:
//
//	wal       an append-only write-ahead log of HardState and entry records
//	snapshot  the latest snapshot, replaced atomically via rename
//
// Every WAL record is framed as
//
//	| length uint32 | crc32c uint32 | type uint8 | payload (length bytes) |
//
// with the CRC covering type and payload. Every Save is a single write
// followed by fsync. On open, a torn or corrupt final record (a crash in the
// middle of a write) is truncated away; corruption anywhere else is reported
// as ErrCorrupt rather than silently dropping acknowledged data.
//
// After a snapshot is saved the WAL is rewritten to contain only the current
// HardState and the entries after the snapshot (write to wal.tmp, fsync,
// rename). A crash between the snapshot rename and the WAL rename is handled
// on recovery by discarding WAL entries covered by the snapshot.
type FileStorage struct {
	mu  sync.Mutex
	dir string
	wal *os.File

	// In-memory mirror of what is on disk, used to rewrite the WAL after
	// compaction and to answer InitialState.
	hs      HardState
	snap    *Snapshot
	entries []Entry
}

const (
	walName      = "wal"
	walTmpName   = "wal.tmp"
	snapName     = "snapshot"
	snapTmpName  = "snapshot.tmp"
	recHardState = 1
	recEntries   = 2
	recHeaderLen = 9
	maxRecordLen = 1 << 30
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// OpenFileStorage opens (creating if necessary) a FileStorage in dir and
// recovers its contents.
func OpenFileStorage(dir string) (*FileStorage, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("filestorage: create dir: %w", err)
	}
	s := &FileStorage{dir: dir}
	_ = os.Remove(filepath.Join(dir, walTmpName))
	_ = os.Remove(filepath.Join(dir, snapTmpName))
	if err := s.loadSnapshot(); err != nil {
		return nil, err
	}
	if err := s.loadWAL(); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(filepath.Join(dir, walName), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return nil, fmt.Errorf("filestorage: open wal: %w", err)
	}
	s.wal = f
	return s, nil
}

// InitialState implements Storage.
func (s *FileStorage) InitialState() (PersistentState, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var snap *Snapshot
	if s.snap != nil {
		cp := *s.snap
		snap = &cp
	}
	return PersistentState{HardState: s.hs, Snapshot: snap, Entries: slices.Clone(s.entries)}, nil
}

// Save implements Storage.
func (s *FileStorage) Save(hs *HardState, entries []Entry) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.wal == nil {
		return errors.New("filestorage: closed")
	}
	var buf []byte
	if len(entries) > 0 {
		buf = appendRecord(buf, recEntries, encodeEntries(entries))
	}
	if hs != nil {
		buf = appendRecord(buf, recHardState, encodeHardState(*hs))
	}
	if len(buf) == 0 {
		return nil
	}
	if _, err := s.wal.Write(buf); err != nil {
		return fmt.Errorf("filestorage: write wal: %w", err)
	}
	if err := s.wal.Sync(); err != nil {
		return fmt.Errorf("filestorage: sync wal: %w", err)
	}
	if len(entries) > 0 {
		s.entries = truncateAppend(s.entries, s.snapIndex(), entries)
	}
	if hs != nil {
		s.hs = *hs
	}
	return nil
}

// SaveSnapshot implements Storage.
func (s *FileStorage) SaveSnapshot(snap Snapshot) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.wal == nil {
		return errors.New("filestorage: closed")
	}
	if s.snap != nil && snap.Meta.Index <= s.snap.Meta.Index {
		return nil
	}
	if err := s.writeSnapshotFile(snap); err != nil {
		return err
	}
	retained := retainAfterSnapshot(s.entries, s.snapIndex(), snap.Meta)
	cp := snap
	s.snap = &cp
	s.entries = retained
	return s.rewriteWAL()
}

// Close implements Storage.
func (s *FileStorage) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.wal == nil {
		return nil
	}
	err := s.wal.Close()
	s.wal = nil
	if err != nil {
		return fmt.Errorf("filestorage: close: %w", err)
	}
	return nil
}

func (s *FileStorage) snapIndex() uint64 {
	if s.snap == nil {
		return 0
	}
	return s.snap.Meta.Index
}

// writeSnapshotFile writes snap atomically: tmp file, fsync, rename, fsync
// directory. Layout: | crc32c uint32 | metaLen uint32 | meta JSON | data |.
func (s *FileStorage) writeSnapshotFile(snap Snapshot) error {
	meta, err := json.Marshal(snap.Meta)
	if err != nil {
		return fmt.Errorf("filestorage: encode snapshot meta: %w", err)
	}
	body := make([]byte, 4, 4+len(meta)+len(snap.Data))
	binary.LittleEndian.PutUint32(body, uint32(len(meta)))
	body = append(append(body, meta...), snap.Data...)
	out := binary.LittleEndian.AppendUint32(nil, crc32.Checksum(body, crcTable))
	out = append(out, body...)

	tmp := filepath.Join(s.dir, snapTmpName)
	if err := writeFileSync(tmp, out); err != nil {
		return fmt.Errorf("filestorage: write snapshot: %w", err)
	}
	if err := os.Rename(tmp, filepath.Join(s.dir, snapName)); err != nil {
		return fmt.Errorf("filestorage: install snapshot: %w", err)
	}
	return syncDir(s.dir)
}

// rewriteWAL replaces the WAL with one holding only the current HardState
// and retained entries.
func (s *FileStorage) rewriteWAL() error {
	var buf []byte
	buf = appendRecord(buf, recHardState, encodeHardState(s.hs))
	if len(s.entries) > 0 {
		buf = appendRecord(buf, recEntries, encodeEntries(s.entries))
	}
	tmp := filepath.Join(s.dir, walTmpName)
	if err := writeFileSync(tmp, buf); err != nil {
		return fmt.Errorf("filestorage: write compacted wal: %w", err)
	}
	// Windows cannot rename over an open file, so close first.
	if err := s.wal.Close(); err != nil {
		return fmt.Errorf("filestorage: close wal: %w", err)
	}
	walPath := filepath.Join(s.dir, walName)
	renameErr := os.Rename(tmp, walPath)
	f, err := os.OpenFile(walPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		s.wal = nil
		return fmt.Errorf("filestorage: reopen wal: %w", err)
	}
	s.wal = f
	if renameErr != nil {
		return fmt.Errorf("filestorage: install compacted wal: %w", renameErr)
	}
	return syncDir(s.dir)
}

func (s *FileStorage) loadSnapshot() error {
	data, err := os.ReadFile(filepath.Join(s.dir, snapName))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("filestorage: read snapshot: %w", err)
	}
	if len(data) < 8 {
		return fmt.Errorf("%w: snapshot file too short", ErrCorrupt)
	}
	if crc32.Checksum(data[4:], crcTable) != binary.LittleEndian.Uint32(data) {
		return fmt.Errorf("%w: snapshot checksum mismatch", ErrCorrupt)
	}
	metaLen := binary.LittleEndian.Uint32(data[4:])
	if uint64(metaLen) > uint64(len(data)-8) {
		return fmt.Errorf("%w: snapshot metadata length", ErrCorrupt)
	}
	var snap Snapshot
	if err := json.Unmarshal(data[8:8+metaLen], &snap.Meta); err != nil {
		return fmt.Errorf("%w: snapshot metadata: %v", ErrCorrupt, err)
	}
	snap.Data = data[8+metaLen:]
	s.snap = &snap
	return nil
}

// loadWAL replays the WAL, truncating a torn tail.
func (s *FileStorage) loadWAL() error {
	path := filepath.Join(s.dir, walName)
	f, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("filestorage: open wal: %w", err)
	}
	info, err := f.Stat()
	if err != nil {
		f.Close()
		return fmt.Errorf("filestorage: stat wal: %w", err)
	}
	size := info.Size()
	r := bufio.NewReader(f)
	var (
		offset int64
		log    []Entry
	)
	truncateAt := int64(-1)
	for offset < size {
		typ, payload, n, rerr := readRecord(r, size-offset)
		if rerr != nil {
			if errors.Is(rerr, errTorn) {
				truncateAt = offset
				break
			}
			f.Close()
			return fmt.Errorf("filestorage: wal offset %d: %w", offset, rerr)
		}
		offset += n
		switch typ {
		case recHardState:
			hs, derr := decodeHardState(payload)
			if derr != nil {
				f.Close()
				return derr
			}
			s.hs = hs
		case recEntries:
			ents, derr := decodeEntries(payload)
			if derr != nil {
				f.Close()
				return derr
			}
			if log, derr = walApply(log, ents); derr != nil {
				f.Close()
				return derr
			}
		default:
			f.Close()
			return fmt.Errorf("%w: unknown wal record type %d", ErrCorrupt, typ)
		}
	}
	f.Close()
	if truncateAt >= 0 {
		if err := os.Truncate(path, truncateAt); err != nil {
			return fmt.Errorf("filestorage: truncate torn wal tail: %w", err)
		}
	}
	s.entries = reconcileWithSnapshot(log, s.snap)
	return nil
}

// reconcileWithSnapshot drops WAL entries covered by the snapshot. If the WAL
// disagrees with the snapshot about the snapshot's last entry, or there is a
// gap, the WAL entries are discarded entirely.
func reconcileWithSnapshot(log []Entry, snap *Snapshot) []Entry {
	if snap == nil || len(log) == 0 {
		return log
	}
	si, st := snap.Meta.Index, snap.Meta.Term
	first, last := log[0].Index, log[len(log)-1].Index
	switch {
	case first > si+1 || last <= si:
		return nil
	case first == si+1:
		return log
	default:
		if log[si-first].Term != st {
			return nil
		}
		return slices.Clone(log[si-first+1:])
	}
}

// walApply applies one entries record (truncate-then-append) during replay.
func walApply(log, batch []Entry) ([]Entry, error) {
	if len(batch) == 0 {
		return log, nil
	}
	if len(log) == 0 || batch[0].Index <= log[0].Index {
		return slices.Clone(batch), nil
	}
	base, first := log[0].Index, batch[0].Index
	if first > log[len(log)-1].Index+1 {
		return nil, fmt.Errorf("%w: wal gap before index %d", ErrCorrupt, first)
	}
	k := first - base
	return append(log[:k:k], batch...), nil
}

var errTorn = errors.New("torn record")

// readRecord reads one framed record. remaining is the number of bytes left
// in the file; a record that cannot fit, or that fails its CRC while being
// the last record in the file, is reported as errTorn.
func readRecord(r *bufio.Reader, remaining int64) (typ byte, payload []byte, n int64, err error) {
	if remaining < recHeaderLen {
		return 0, nil, 0, errTorn
	}
	var hdr [recHeaderLen]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return 0, nil, 0, errTorn
	}
	length := binary.LittleEndian.Uint32(hdr[0:4])
	crc := binary.LittleEndian.Uint32(hdr[4:8])
	typ = hdr[8]
	total := int64(recHeaderLen) + int64(length)
	if length > maxRecordLen || total > remaining {
		return 0, nil, 0, errTorn
	}
	payload = make([]byte, length)
	if _, err := io.ReadFull(r, payload); err != nil {
		return 0, nil, 0, errTorn
	}
	h := crc32.New(crcTable)
	h.Write(hdr[8:9])
	h.Write(payload)
	if h.Sum32() != crc {
		if total == remaining {
			return 0, nil, 0, errTorn
		}
		return 0, nil, 0, fmt.Errorf("%w: wal record checksum mismatch", ErrCorrupt)
	}
	return typ, payload, total, nil
}

func appendRecord(buf []byte, typ byte, payload []byte) []byte {
	h := crc32.New(crcTable)
	h.Write([]byte{typ})
	h.Write(payload)
	buf = binary.LittleEndian.AppendUint32(buf, uint32(len(payload)))
	buf = binary.LittleEndian.AppendUint32(buf, h.Sum32())
	buf = append(buf, typ)
	return append(buf, payload...)
}

func encodeHardState(hs HardState) []byte {
	b := binary.LittleEndian.AppendUint64(nil, hs.Term)
	return binary.LittleEndian.AppendUint64(b, uint64(hs.Vote))
}

func decodeHardState(b []byte) (HardState, error) {
	if len(b) != 16 {
		return HardState{}, fmt.Errorf("%w: hardstate record length %d", ErrCorrupt, len(b))
	}
	return HardState{Term: binary.LittleEndian.Uint64(b), Vote: NodeID(binary.LittleEndian.Uint64(b[8:]))}, nil
}

// Entry encoding: count uint32, then per entry
// | index uint64 | term uint64 | type uint8 | dataLen uint32 | data |.
func encodeEntries(ents []Entry) []byte {
	size := 4
	for _, e := range ents {
		size += 21 + len(e.Data)
	}
	b := make([]byte, 0, size)
	b = binary.LittleEndian.AppendUint32(b, uint32(len(ents)))
	for _, e := range ents {
		b = binary.LittleEndian.AppendUint64(b, e.Index)
		b = binary.LittleEndian.AppendUint64(b, e.Term)
		b = append(b, byte(e.Type))
		b = binary.LittleEndian.AppendUint32(b, uint32(len(e.Data)))
		b = append(b, e.Data...)
	}
	return b
}

func decodeEntries(b []byte) ([]Entry, error) {
	bad := fmt.Errorf("%w: malformed entries record", ErrCorrupt)
	if len(b) < 4 {
		return nil, bad
	}
	n := binary.LittleEndian.Uint32(b)
	b = b[4:]
	if uint64(n) > uint64(len(b))/21 {
		return nil, bad
	}
	ents := make([]Entry, 0, n)
	for i := uint32(0); i < n; i++ {
		if len(b) < 21 {
			return nil, bad
		}
		e := Entry{
			Index: binary.LittleEndian.Uint64(b),
			Term:  binary.LittleEndian.Uint64(b[8:]),
			Type:  EntryType(b[16]),
		}
		dl := binary.LittleEndian.Uint32(b[17:])
		b = b[21:]
		if uint64(dl) > uint64(len(b)) {
			return nil, bad
		}
		if dl > 0 {
			e.Data = slices.Clone(b[:dl])
		}
		b = b[dl:]
		if len(ents) > 0 && e.Index != ents[len(ents)-1].Index+1 {
			return nil, bad
		}
		ents = append(ents, e)
	}
	return ents, nil
}

func writeFileSync(path string, data []byte) error {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}

// syncDir fsyncs a directory so a rename is durable. Windows does not
// support syncing directory handles (NTFS journals metadata), so it is a
// no-op there.
func syncDir(dir string) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	d, err := os.Open(dir)
	if err != nil {
		return fmt.Errorf("filestorage: open dir: %w", err)
	}
	defer d.Close()
	if err := d.Sync(); err != nil {
		return fmt.Errorf("filestorage: sync dir: %w", err)
	}
	return nil
}
