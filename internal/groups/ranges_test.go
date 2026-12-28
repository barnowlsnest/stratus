package groups

import (
	"testing"

	"github.com/stretchr/testify/suite"
)

type RangesSuite struct {
	suite.Suite
}

func TestRangesSuite(t *testing.T) {
	suite.Run(t, new(RangesSuite))
}

func (s *RangesSuite) TestAddIDs() {
	tests := []struct {
		name     string
		ranges   []idRange
		ids      []uint64
		expected []idRange
	}{
		{name: "nothing", expected: []idRange{}},
		{name: "first", ids: []uint64{3}, expected: []idRange{{3, 3}}},
		{name: "consecutive", ids: []uint64{3, 4, 5}, expected: []idRange{{3, 5}}},
		{name: "scattered", ids: []uint64{3, 5, 7}, expected: []idRange{{3, 3}, {5, 5}, {7, 7}}},
		{name: "fills a gap", ranges: []idRange{{3, 4}, {6, 7}}, ids: []uint64{5}, expected: []idRange{{3, 7}}},
		{name: "touches the end", ranges: []idRange{{3, 4}}, ids: []uint64{5}, expected: []idRange{{3, 5}}},
		{name: "touches the start", ranges: []idRange{{3, 4}}, ids: []uint64{2}, expected: []idRange{{2, 4}}},
		{name: "already there", ranges: []idRange{{3, 6}}, ids: []uint64{3, 4, 6}, expected: []idRange{{3, 6}}},
		{name: "before, between and after", ranges: []idRange{{5, 6}, {10, 12}}, ids: []uint64{1, 8, 14},
			expected: []idRange{{1, 1}, {5, 6}, {8, 8}, {10, 12}, {14, 14}}},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			s.Equal(tc.expected, addIDs(tc.ranges, tc.ids))
		})
	}
}

func (s *RangesSuite) TestDropBelow() {
	ranges := []idRange{{3, 5}, {8, 9}}
	tests := []struct {
		name            string
		first           uint64
		expected        []idRange
		expectedDropped uint64
	}{
		{name: "none", first: 3, expected: ranges},
		{name: "part of a range", first: 5, expected: []idRange{{5, 5}, {8, 9}}, expectedDropped: 2},
		{name: "in a gap", first: 7, expected: []idRange{{8, 9}}, expectedDropped: 3},
		{name: "all", first: 10, expectedDropped: 5},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			actual, dropped := dropBelow(ranges, tc.first)
			s.Equal(tc.expected, actual)
			s.Equal(tc.expectedDropped, dropped)
			s.Equal([]idRange{{3, 5}, {8, 9}}, ranges, "the input is changed")
		})
	}
}
