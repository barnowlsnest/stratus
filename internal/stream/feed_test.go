package stream_test

import (
	"context"
	"time"

	"github.com/barnowlsnest/stratus/internal/storage"
	"github.com/barnowlsnest/stratus/internal/stream"
)

// A live feed that fails ends Start with the failure, and Add then refuses new
// records without writing them instead of reporting records that would never
// become readable. A normal stop is not a failure, and Add still writes.
func (s *StreamSuite) TestFeedEnd() {
	tests := []struct {
		name             string
		end              func(st *started) error
		expectedStartErr error
		expectedAddErr   error
	}{
		{
			name: "feed fails on a bad record",
			end: func(st *started) error {
				_, err := st.wal.Append(context.Background(), []byte("no header"))
				return err
			},
			expectedStartErr: storage.ErrBadRecordHeader,
			expectedAddErr:   stream.ErrFeedStopped,
		},
		{
			name: "stream stopped",
			end: func(st *started) error {
				st.stream.Stop(context.Background())
				return nil
			},
			expectedStartErr: nil,
			expectedAddErr:   nil,
		},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			st := s.start(2)
			s.Require().NoError(tc.end(st))

			select {
			case actual := <-st.startErr:
				if tc.expectedStartErr == nil {
					s.Require().NoError(actual)
				} else {
					s.Require().ErrorIs(actual, stream.ErrFeedStopped)
					s.Require().ErrorIs(actual, tc.expectedStartErr)
				}
			case <-time.After(startTimeout):
				s.FailNow("Start did not return")
			}
			s.False(st.stream.IsStarted())

			_, before := st.storage.Range()
			_, actualErr := st.stream.Add(context.Background(), s.newRecords(1))
			_, actualLast := st.storage.Range()

			if tc.expectedAddErr == nil {
				s.Require().NoError(actualErr)
				s.Equal(before+1, actualLast)
				return
			}
			s.Require().ErrorIs(actualErr, tc.expectedAddErr)
			s.Equal(before, actualLast, "a refused Add must not write")
		})
	}
}
