package tui

import (
	"context"
	"time"

	"google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"
)

// A live-tail read that the server ends with an error reports that error after
// the records it got. The tail used to drop it, so an UNAUTHENTICATED read
// looked like an empty one and was retried without a word.
func (s *SeedSuite) TestTailReportsReadError() {
	tests := []struct {
		name         string
		sent         uint64
		expectedIDs  []uint64
		expectedCode codes.Code
	}{
		{name: "after records", sent: 2, expectedIDs: []uint64{1, 2}, expectedCode: codes.Unauthenticated},
		{name: "without records", sent: 0, expectedIDs: []uint64{}, expectedCode: codes.Unauthenticated},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			client := s.serve(&partialTail{sent: tc.sent, err: grpcstatus.Error(codes.Unauthenticated, "bad token")})

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			events := startTail(ctx, client, "", 1)

			actualIDs := []uint64{}
			deadline := time.After(5 * time.Second)
			for {
				select {
				case event := <-events:
					if event.err == nil {
						actualIDs = append(actualIDs, event.record.ID)
						continue
					}
					s.Equal(tc.expectedIDs, actualIDs)
					s.Equal(tc.expectedCode, grpcstatus.Code(event.err))
					return
				case <-deadline:
					s.FailNow("tail reported no error")
				}
			}
		})
	}
}
