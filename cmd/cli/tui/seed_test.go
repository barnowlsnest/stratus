package tui

import (
	"context"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/barnowlsnest/go-datalib/v5/pkg/ring"
	"github.com/barnowlsnest/go-wallib/pkg/wal"
	"github.com/stretchr/testify/suite"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	stratusv1api "github.com/barnowlsnest/stratus/api/grpc/stratus/v1"
	"github.com/barnowlsnest/stratus/cmd/app/server"
	"github.com/barnowlsnest/stratus/cmd/cli/options"
	"github.com/barnowlsnest/stratus/internal/dedup"
	"github.com/barnowlsnest/stratus/internal/groups"
	"github.com/barnowlsnest/stratus/internal/storage"
	"github.com/barnowlsnest/stratus/internal/stream"
	"github.com/barnowlsnest/stratus/pkg/stratusv1"
)

type SeedSuite struct {
	suite.Suite
}

func TestSeedSuite(t *testing.T) {
	suite.Run(t, new(SeedSuite))
}

// serve runs svc over an in-memory listener and returns a client for it.
func (s *SeedSuite) serve(svc stratusv1api.StreamServiceServer) *stratusv1.Client {
	s.T().Helper()

	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	stratusv1api.RegisterStreamServiceServer(srv, svc)

	var wg sync.WaitGroup
	wg.Go(func() { _ = srv.Serve(lis) })

	client, err := stratusv1.Dial("passthrough:///bufnet", stratusv1.WithInsecure(),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }))
	s.Require().NoError(err)

	s.T().Cleanup(func() {
		_ = client.Close()
		srv.Stop()
		wg.Wait()
	})

	return client
}

// startServer runs the real server over a stream of count records whose
// ReadRange allows at most maxRange records.
func (s *SeedSuite) startServer(count int, maxRange uint64) *stratusv1.Client {
	s.T().Helper()

	dir := s.T().TempDir()
	w, _, err := wal.Open(dir)
	s.Require().NoError(err)

	st, err := storage.New(context.Background(),
		storage.WithWAL(w),
		storage.WithDir(dir),
		storage.WithDeduplicator(dedup.New(0)),
		storage.WithMaxRangeRecords(maxRange),
	)
	s.Require().NoError(err)

	records := make([]*storage.Record, 0, count)
	for i := range count {
		records = append(records, &storage.Record{DedupKey: uint64(i + 1), Bytes: []byte("v")})
	}
	_, err = st.Write(context.Background(), records)
	s.Require().NoError(err)

	str, err := stream.New(
		stream.WithStorage(st),
		stream.WithCache(ring.New[storage.Record](1024)),
		stream.WithSubscriberBuffer(16),
	)
	s.Require().NoError(err)

	var wg sync.WaitGroup
	wg.Go(func() { _ = str.Start(context.Background()) })
	s.Require().NoError(str.WaitForStart(context.Background(), callTimeout))

	set, err := groups.New(groups.WithDir(dir), groups.WithMaxGroups(4), groups.WithMaxUnacked(8), groups.WithRange(str.ReadableRange))
	s.Require().NoError(err)
	client := s.serve(server.New(oneTopic{str: str, groups: set}))

	s.T().Cleanup(func() {
		str.Stop(context.Background())
		wg.Wait()
		_ = w.Close()
	})

	return client
}

func seedIDs(msg seedMsg) []uint64 {
	ids := make([]uint64, 0, len(msg.records))
	for _, r := range msg.records {
		ids = append(ids, r.ID)
	}

	return ids
}

func idsFrom(first, last uint64) []uint64 {
	ids := make([]uint64, 0, last-first+1)
	for id := first; id <= last; id++ {
		ids = append(ids, id)
	}

	return ids
}

// The seed reads the last seedRecords records even when the server's
// max_range_records is far below that, since it does not go through ReadRange.
func (s *SeedSuite) TestSeedIgnoresRangeLimit() {
	tests := []struct {
		name        string
		count       int
		expectedIDs []uint64
	}{
		{name: "fewer records than the seed", count: 10, expectedIDs: idsFrom(1, 10)},
		{name: "more records than the seed", count: seedRecords + 50, expectedIDs: idsFrom(51, seedRecords+50)},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			client := s.startServer(tc.count, 3)

			actual, ok := seedCmd(context.Background(), client, "", stratusv1.Range{Start: 1, End: uint64(tc.count)})().(seedMsg)
			s.Require().True(ok)
			s.Require().NoError(actual.err)
			s.Equal(tc.expectedIDs, seedIDs(actual))
			s.Equal(uint64(tc.count+1), actual.nextID)
		})
	}
}

// partialTail is a server whose ReadOffset sends sent records from the start
// ID, if any, and then ends with err.
type partialTail struct {
	stratusv1api.UnimplementedStreamServiceServer
	err  error
	sent uint64
}

func (p *partialTail) ReadOffset(
	req *stratusv1api.ReadOffsetRequest, str grpc.ServerStreamingServer[stratusv1api.ReadResponse],
) error {
	records := make([]*stratusv1api.OutputRecord, 0, p.sent)
	for id := req.GetStartId(); id < req.GetStartId()+p.sent; id++ {
		records = append(records, &stratusv1api.OutputRecord{Id: id, RawData: []byte("v")})
	}
	if len(records) > 0 {
		if err := str.Send(&stratusv1api.ReadResponse{Records: records}); err != nil {
			return err
		}
	}

	return p.err
}

// A seed that stops partway keeps the records it got and reports why, and the
// live tail resumes after the last record it got, or from the first ID asked
// for when it got none, so no record is skipped.
func (s *SeedSuite) TestSeedStopsPartway() {
	tests := []struct {
		svcErr         error
		expectedErr    error
		name           string
		sent           uint64
		expectedCode   codes.Code
		expectedIDs    []uint64
		expectedNextID uint64
	}{
		{
			name:           "server error",
			svcErr:         grpcstatus.Error(codes.OutOfRange, "deleted"),
			sent:           3,
			expectedCode:   codes.OutOfRange,
			expectedIDs:    []uint64{1, 2, 3},
			expectedNextID: 4,
		},
		{
			name:           "ended early",
			sent:           3,
			expectedErr:    errSeedIncomplete,
			expectedCode:   codes.Unknown,
			expectedIDs:    []uint64{1, 2, 3},
			expectedNextID: 4,
		},
		{
			name:           "nothing received",
			svcErr:         grpcstatus.Error(codes.Unavailable, "down"),
			expectedCode:   codes.Unavailable,
			expectedIDs:    []uint64{},
			expectedNextID: 1,
		},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			client := s.serve(&partialTail{sent: tc.sent, err: tc.svcErr})

			actual, ok := seedCmd(context.Background(), client, "", stratusv1.Range{Start: 1, End: 10})().(seedMsg)
			s.Require().True(ok)
			s.Require().Error(actual.err)
			if tc.expectedErr != nil {
				s.Require().ErrorIs(actual.err, tc.expectedErr)
			}
			s.Equal(tc.expectedCode, grpcstatus.Code(actual.err))
			s.Equal(tc.expectedIDs, seedIDs(actual))
			s.Equal(tc.expectedNextID, actual.nextID)
		})
	}
}

// oneTopic is a Topics where every topic is str.
type oneTopic struct {
	str    server.Stream
	groups *groups.Groups
}

func (t oneTopic) Get(string) (server.Stream, error) { return t.str, nil }

func (t oneTopic) GetOrCreate(context.Context, string, []*storage.Record) (server.Stream, error) {
	return t.str, nil
}

func (t oneTopic) Groups(string) (*groups.Groups, error) { return t.groups, nil }

func (oneTopic) Names() []string { return []string{"", "a\tb", ordersTopic} }

func (oneTopic) StopCreating() {}

// A search in the TUI pages through a real server's records.
func (s *SeedSuite) TestFindAgainstServer() {
	client := s.startServer(5, 2)
	m := NewModel(context.Background(), client, &options.Options{})

	cmd := m.find(time.Unix(0, 1), time.Time{})
	for _, expected := range []int{2, 4, 5} {
		s.Require().NotNil(cmd)
		m.Update(cmd())
		s.Equal(statusOK, m.status.level, m.status.text)
		s.Equal(expected, m.found.count)
		cmd = m.nextPage()
	}
	s.Nil(cmd)
}
