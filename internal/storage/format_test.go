package storage

import (
	"bytes"
	"encoding/binary"
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"
)

type FormatSuite struct {
	suite.Suite
}

func TestFormatSuite(t *testing.T) {
	suite.Run(t, new(FormatSuite))
}

// Every record Write builds decodes back to its key, payload and write time, so
// the live feed, which only sees records this process wrote, cannot fail on a
// header. A time before 1970 is stored as 1970.
func (s *FormatSuite) TestRoundTrip() {
	now := time.Now()
	header := encodeRecord(7, []byte("x"))

	tests := []struct {
		name              string
		key               uint64
		body              []byte
		writtenAt         time.Time
		expectedWrittenAt time.Time
	}{
		{name: "now", key: 1, body: []byte("a"), writtenAt: now, expectedWrittenAt: now},
		{name: "largest key", key: math.MaxUint64, body: []byte("a"), writtenAt: now, expectedWrittenAt: now},
		{name: "zero bytes body", key: 2, body: make([]byte, 64), writtenAt: now, expectedWrittenAt: now},
		{name: "body that looks like a header", key: 3, body: header, writtenAt: now, expectedWrittenAt: now},
		{name: "large body", key: 4, body: bytes.Repeat([]byte("b"), 1<<20), writtenAt: now, expectedWrittenAt: now},
		{name: "unix epoch", key: 5, body: []byte("a"), writtenAt: time.Unix(0, 0), expectedWrittenAt: time.Unix(0, 0)},
		{name: "before 1970", key: 6, body: []byte("a"), writtenAt: time.Unix(-3600, 0), expectedWrittenAt: time.Unix(0, 0)},
		{
			name: "largest time", key: 7, body: []byte("a"),
			writtenAt: time.Unix(0, math.MaxInt64), expectedWrittenAt: time.Unix(0, math.MaxInt64),
		},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			buf := encodeRecord(tc.key, tc.body)
			stampWrittenAt(buf, tc.writtenAt)

			actualKey, actualWrittenAt, actualBody, err := decodeRecord(buf)
			s.Require().NoError(err)
			s.Equal(tc.key, actualKey)
			s.Equal(tc.body, actualBody)
			s.True(tc.expectedWrittenAt.Equal(actualWrittenAt), "expected %v, got %v", tc.expectedWrittenAt, actualWrittenAt)
		})
	}
}

// Stored bytes that no Write could have built fail to decode.
func (s *FormatSuite) TestDecodeRejects() {
	tooLate := encodeRecord(1, []byte("a"))
	binary.BigEndian.PutUint64(tooLate[writtenAtOffset:], math.MaxInt64+1)

	wrongVersion := encodeRecord(1, []byte("a"))
	wrongVersion[0] = formatVersion + 1

	tests := []struct {
		name    string
		payload []byte
	}{
		{name: "empty", payload: nil},
		{name: "shorter than header", payload: make([]byte, headerSize-1)},
		{name: "unknown version", payload: wrongVersion},
		{name: "write time past int64", payload: tooLate},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			_, _, _, actual := decodeRecord(tc.payload)
			s.Require().ErrorIs(actual, ErrBadRecordHeader)
		})
	}
}
