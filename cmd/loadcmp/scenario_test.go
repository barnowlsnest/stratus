package main

import (
	"errors"
	"io"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"

	pb "github.com/barnowlsnest/stratus/api/grpc/stratus/v1"
)

var errBroken = errors.New("connection lost")

// fakeStream returns one message per ID list, then end.
type fakeStream struct {
	messages [][]uint64
	end      error
}

func (f *fakeStream) Recv() (*pb.ReadResponse, error) {
	if len(f.messages) == 0 {
		return nil, f.end
	}
	msg := &pb.ReadResponse{}
	for _, id := range f.messages[0] {
		msg.Records = append(msg.Records, &pb.OutputRecord{Id: id})
	}
	f.messages = f.messages[1:]

	return msg, nil
}

type ScenarioTestSuite struct {
	suite.Suite
}

func TestScenarioSuite(t *testing.T) {
	suite.Run(t, new(ScenarioTestSuite))
}

func (s *ScenarioTestSuite) TestCheckRecords() {
	testCases := []struct {
		name     string
		messages [][]uint64
		end      error
		expected error
	}{
		{name: "every record in order", messages: [][]uint64{{5, 6}, {7, 8}}, end: io.EOF},
		{name: "first record missing", messages: [][]uint64{{6, 7, 8}}, end: io.EOF, expected: errWrongRecords},
		{name: "gap inside a message", messages: [][]uint64{{5, 7, 8}}, end: io.EOF, expected: errWrongRecords},
		{name: "gap between messages", messages: [][]uint64{{5, 6}, {8}}, end: io.EOF, expected: errWrongRecords},
		{name: "record sent twice", messages: [][]uint64{{5, 6}, {6, 7, 8}}, end: io.EOF, expected: errWrongRecords},
		{name: "ends early", messages: [][]uint64{{5, 6, 7}}, end: io.EOF, expected: errWrongRecords},
		{name: "too many records", messages: [][]uint64{{5, 6, 7, 8, 9}}, end: io.EOF, expected: errWrongRecords},
		{name: "empty message", messages: [][]uint64{{}}, end: io.EOF, expected: errWrongRecords},
		{name: "stream fails", messages: [][]uint64{{5, 6}}, end: errBroken, expected: errBroken},
	}

	for _, tc := range testCases {
		s.Run(tc.name, func() {
			actual := checkRecords(&fakeStream{messages: tc.messages, end: tc.end}, span{first: 5, count: 4}, func([]*pb.OutputRecord) {})
			s.ErrorIs(actual, tc.expected)
		})
	}
}

func (s *ScenarioTestSuite) TestPercentile() {
	hundred := make([]time.Duration, 100)
	for i := range hundred {
		hundred[i] = time.Duration(i)
	}
	testCases := []struct {
		name     string
		sorted   []time.Duration
		p        int
		expected time.Duration
	}{
		{name: "empty", p: 99, expected: 0},
		{name: "one value", sorted: []time.Duration{7}, p: 99, expected: 7},
		{name: "median", sorted: hundred, p: 50, expected: 50},
		{name: "p99", sorted: hundred, p: 99, expected: 99},
	}

	for _, tc := range testCases {
		s.Run(tc.name, func() {
			s.Equal(tc.expected, percentile(tc.sorted, tc.p))
		})
	}
}
