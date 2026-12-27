package options

import (
	"testing"
	"time"

	"github.com/stretchr/testify/suite"
)

type OptionsSuite struct {
	suite.Suite
}

func TestOptionsSuite(t *testing.T) {
	suite.Run(t, new(OptionsSuite))
}

// Every format but RFC 3339 is read in now's time zone, and only a duration
// and a time of today are relative.
func (s *OptionsSuite) TestParseTime() {
	zone := time.FixedZone("zone", 2*60*60)
	now := time.Date(2026, 1, 2, 0, 30, 15, 7, zone)

	tests := []struct {
		value    string
		expected time.Time
		relative bool
		invalid  bool
	}{
		{value: "1h", expected: time.Date(2026, 1, 1, 23, 30, 15, 7, zone), relative: true},
		{value: "1h30m", expected: time.Date(2026, 1, 1, 23, 0, 15, 7, zone), relative: true},
		{value: "0", expected: now, relative: true},
		{value: "09:05", expected: time.Date(2026, 1, 2, 9, 5, 0, 0, zone), relative: true},
		{value: "2025-12-31", expected: time.Date(2025, 12, 31, 0, 0, 0, 0, zone)},
		{value: "2025-12-31 09:05", expected: time.Date(2025, 12, 31, 9, 5, 0, 0, zone)},
		{value: "2025-12-31T09:05:00Z", expected: time.Date(2025, 12, 31, 9, 5, 0, 0, time.UTC)},
		{value: "2025-12-31T09:05:00.5+01:00", expected: time.Date(2025, 12, 31, 8, 5, 0, 5e8, time.UTC)},
		{value: "-1h", invalid: true},
		{value: "9am", invalid: true},
		{value: "25:00", invalid: true},
		{value: "2026-02-30", invalid: true},
		{value: "", invalid: true},
	}

	for _, tc := range tests {
		s.Run(tc.value, func() {
			actual, relative, err := ParseTime(tc.value, now)
			if tc.invalid {
				s.ErrorIs(err, ErrTimeFormat)
				return
			}
			s.Require().NoError(err)
			s.True(tc.expected.Equal(actual), "expected %v, got %v", tc.expected, actual)
			s.Equal(tc.relative, relative)
		})
	}
}
