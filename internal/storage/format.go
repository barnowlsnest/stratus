package storage

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io/fs"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

// A record is stored in the WAL as a header followed by the client payload:
//
//	version (1 byte) | dedup key (8 bytes) | written at (8 bytes, Unix ns)
//
// both numbers big-endian. Records up to the legacy boundary kept in formatFile
// were written before the header existed and are the bare payload.
const (
	formatVersion   byte = 1
	keyOffset            = 1
	writtenAtOffset      = keyOffset + 8
	headerSize           = writtenAtOffset + 8

	// walRecordOverhead is what the WAL adds to each record on disk and counts
	// towards its max record size: length, checksum and ID.
	walRecordOverhead = 16

	// formatFile in the WAL directory holds the last ID written without a
	// header. The WAL lists only its *.wal segment files, so it ignores it.
	formatFile = "stratus.format"
)

// writeClock hands out record write times that never go back, so the startup
// binary search over write times is exact even when the wall clock moves back:
// while it is behind, records keep the last time handed out. It is used only on
// the WAL writer goroutine.
type writeClock struct {
	now  func() time.Time
	last time.Time
}

func (c *writeClock) next() time.Time {
	// Round(0) drops the monotonic reading, so Before compares wall-clock
	// times, the only ones stored; the monotonic clock never moves back and
	// would let a rolled-back wall time through.
	at := c.now().Round(0)
	if at.Before(c.last) {
		at = c.last
	}
	c.last = at

	return at
}

// encodeRecord returns body behind a header holding key. The write time is
// set later by stampWrittenAt, when the WAL writer reaches the record.
func encodeRecord(key uint64, body []byte) []byte {
	buf := make([]byte, headerSize+len(body))
	buf[0] = formatVersion
	binary.BigEndian.PutUint64(buf[keyOffset:], key)
	copy(buf[headerSize:], body)

	return buf
}

// stampWrittenAt sets the write time in the header of an encoded record. A time
// before 1970 is stored as 1970.
func stampWrittenAt(buf []byte, at time.Time) {
	nanos := max(at.UnixNano(), 0)
	binary.BigEndian.PutUint64(buf[writtenAtOffset:], uint64(nanos))
}

// decodeRecord splits a stored record into its header fields and its payload,
// which shares payload's memory.
func decodeRecord(payload []byte) (key uint64, writtenAt time.Time, body []byte, err error) {
	if len(payload) < headerSize || payload[0] != formatVersion {
		return 0, time.Time{}, nil, ErrBadRecordHeader
	}

	nanos := binary.BigEndian.Uint64(payload[writtenAtOffset:])
	if nanos > math.MaxInt64 {
		return 0, time.Time{}, nil, ErrBadRecordHeader
	}

	key = binary.BigEndian.Uint64(payload[keyOffset:])

	return key, time.Unix(0, int64(nanos)), payload[headerSize:], nil
}

// loadLegacyLast reads the last ID written without a header from formatFile in
// dir. The first time it runs on a directory it writes the file with
// currentLast, so every record already in the WAL is read as a bare payload and
// every later one with a header.
func loadLegacyLast(dir string, currentLast uint64) (uint64, error) {
	path := filepath.Clean(filepath.Join(dir, formatFile))

	data, err := os.ReadFile(path)
	switch {
	case err == nil:
		last, errParse := strconv.ParseUint(strings.TrimSpace(string(data)), 10, 64)
		if errParse != nil {
			return 0, fmt.Errorf("%w: %s: %w", ErrBadFormatFile, path, errParse)
		}

		return last, nil
	case errors.Is(err, fs.ErrNotExist):
		if err := writeFileAtomic(dir, path, strconv.FormatUint(currentLast, 10)+"\n"); err != nil {
			return 0, err
		}

		return currentLast, nil
	default:
		return 0, err
	}
}

// writeFileAtomic writes data to path through a synced temporary file and a
// rename, then syncs dir, so a crash leaves either no file or the whole one.
func writeFileAtomic(dir, path, data string) error {
	tmpPath, err := writeTemp(dir, data)
	if err != nil {
		return err
	}

	if err := os.Rename(tmpPath, path); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}

	d, err := os.Open(filepath.Clean(dir))
	if err != nil {
		return err
	}
	defer func() { _ = d.Close() }()

	return d.Sync()
}

// writeTemp writes data to a new synced file in dir and returns its path. On
// failure it removes the file.
func writeTemp(dir, data string) (string, error) {
	tmp, err := os.CreateTemp(dir, formatFile+".*.tmp")
	if err != nil {
		return "", err
	}

	_, errWrite := tmp.WriteString(data)
	errSync := tmp.Sync()
	errClose := tmp.Close()
	if err := errors.Join(errWrite, errSync, errClose); err != nil {
		_ = os.Remove(tmp.Name())
		return "", err
	}

	return tmp.Name(), nil
}
