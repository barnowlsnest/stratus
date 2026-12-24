package storage

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/suite"
)

type FailureSuite struct {
	suite.Suite
}

func TestFailureSuite(t *testing.T) {
	suite.Run(t, new(FailureSuite))
}

func (s *FailureSuite) TestSet() {
	first, second := errors.New("first"), errors.New("second")
	cases := []struct {
		name     string
		set      []error
		expected error
		done     bool
	}{
		{name: "not set", set: nil, expected: nil, done: false},
		{name: "set once", set: []error{first}, expected: first, done: true},
		{name: "first cause kept", set: []error{first, second}, expected: first, done: true},
	}

	for _, tc := range cases {
		s.Run(tc.name, func() {
			f := newFailure()
			for _, err := range tc.set {
				f.set(err)
			}

			actual := f.Err()
			s.Equal(tc.expected, actual)
			s.Equal(tc.done, isDone(f.Done()))
		})
	}
}

func isDone(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}
