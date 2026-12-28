package groups

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
)

const (
	fileVersion = 1
	dirMode     = 0o750

	// Temporary files are named group.<random>.tmp. That is no hex, so none can
	// be taken for a group's file.
	tempPrefix = "group."
	tempSuffix = ".tmp"
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// fileState is what a group's file holds: one line of JSON, then a line with
// the CRC-32C of the first in hex. Without the checksum a damaged digit would
// move the group and skip records silently.
type fileState struct {
	// Acked are the records acked beyond Position.
	Acked   []idRange `json:"acked,omitempty"`
	Version int       `json:"version"`
	// Position is the last ID up to which every record is acked or removed.
	Position uint64 `json:"position"`
	Removed  uint64 `json:"removed_records"`
}

func (f *fileState) encode() ([]byte, error) {
	line, err := json.Marshal(f)
	if err != nil {
		return nil, err
	}

	return fmt.Appendf(line, "\n%08x\n", crc32.Checksum(line, castagnoli)), nil
}

// decodeFile returns the state in data. last is the topic's last ID: a group
// past it would skip the records that get those IDs later.
func decodeFile(data []byte, last uint64) (fileState, error) {
	var state fileState

	line, sum, _ := bytes.Cut(data, []byte("\n"))
	if string(sum) != fmt.Sprintf("%08x\n", crc32.Checksum(line, castagnoli)) {
		return state, errors.New("checksum does not match")
	}
	if err := json.Unmarshal(line, &state); err != nil {
		return state, err
	}
	if state.Version != fileVersion {
		return state, fmt.Errorf("version %d is not supported", state.Version)
	}

	// Checked before the ranges too: position+1 must not overflow.
	end := state.Position
	for _, r := range state.Acked {
		if end > last {
			break
		}
		if r.From <= end+1 || r.To < r.From {
			return state, errors.New("acked ranges are not in order")
		}
		end = r.To
	}
	if end > last {
		return state, fmt.Errorf("acked up to ID %d, the topic's last is %d", end, last)
	}

	return state, nil
}

func fileName(group string) string {
	return hex.EncodeToString([]byte(group))
}

// groupOfFile returns the group whose file is called name. Encoding it back
// refuses upper-case hex, which would be a second file for the same group.
func groupOfFile(name string) (group string, ok bool) {
	decoded, err := hex.DecodeString(name)
	if err != nil || checkName(string(decoded)) != nil || fileName(string(decoded)) != name {
		return "", false
	}

	return string(decoded), true
}

func isTemp(name string) bool {
	return strings.HasPrefix(name, tempPrefix) && strings.HasSuffix(name, tempSuffix)
}

// writeFile replaces the file at path through a synced temporary file and a
// rename, then syncs the directory, so a crash leaves the old file or the new
// one. After an error either may be there.
func (s *Groups) writeFile(path string, data []byte) error {
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, tempPrefix+"*"+tempSuffix)
	if err != nil {
		return err
	}

	_, errWrite := tmp.Write(data)
	err = errors.Join(errWrite, s.sync(tmp), tmp.Close())
	if err == nil {
		err = os.Rename(tmp.Name(), path)
	}
	if err != nil {
		return errors.Join(err, os.Remove(tmp.Name()))
	}

	return s.syncDir(dir)
}

// removeFile removes the file at path, which may be gone already, and syncs its
// directory, so a power loss does not bring it back.
func (s *Groups) removeFile(path string) error {
	if err := os.Remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}

	return s.syncDir(filepath.Dir(path))
}

func (s *Groups) syncDir(dir string) error {
	d, err := os.Open(filepath.Clean(dir))
	if err != nil {
		return err
	}

	return errors.Join(s.sync(d), d.Close())
}
