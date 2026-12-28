package server

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"

	stratusv1api "github.com/barnowlsnest/stratus/api/grpc/stratus/v1"
	"github.com/barnowlsnest/stratus/internal/groups"
	"github.com/barnowlsnest/stratus/internal/storage"
)

const (
	workers = "workers"
	hold    = time.Minute
)

// removingStream is a stream of the records 1 to last in the middle of a
// Delete: reads find no record below inWAL, while its first ID is still first.
type removingStream struct {
	Stream
	wake chan struct{}
	// onRead, when set, runs at the end of every GetBatch.
	onRead func()
	// readErr, when set, is what GetBatch returns.
	readErr error
	// unwatched is set when the call stops watching.
	unwatched atomic.Bool
	// perMessage is the most records GetBatch has room for.
	perMessage uint64
	maxBatch   uint64

	mu    sync.Mutex
	first uint64
	inWAL uint64
	last  uint64
}

func (r *removingStream) readable() (first, last uint64) {
	r.mu.Lock()
	defer r.mu.Unlock()

	return r.first, r.last
}

func (r *removingStream) FirstID() uint64 {
	first, _ := r.readable()

	return first
}

func (r *removingStream) MaxBatchRecords() uint64 { return r.maxBatch }

func (r *removingStream) Watch() (wake <-chan struct{}, stop func()) {
	return r.wake, func() { r.unwatched.Store(true) }
}

func (r *removingStream) GetBatch(_ context.Context, from, to uint64, dst []*storage.Record) ([]*storage.Record, error) {
	if r.onRead != nil {
		defer r.onRead()
	}
	if r.readErr != nil {
		return dst, r.readErr
	}
	r.mu.Lock()
	defer r.mu.Unlock()

	if to < r.inWAL {
		return dst, storage.ErrOutOfBounds
	}
	for id := max(from, r.inWAL); id <= to && uint64(len(dst)) < r.perMessage; id++ {
		dst = append(dst, &storage.Record{ID: id, Bytes: []byte("a")})
	}

	return dst, nil
}

// endDelete moves the first ID to where the WAL now starts.
func (r *removingStream) endDelete() {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.first = r.inWAL
}

// groupTopics is a Topics where every topic is str with groups.
type groupTopics struct {
	oneTopic
	groups *groups.Groups
}

func (t groupTopics) Groups(string) (*groups.Groups, error) { return t.groups, nil }

// idSender passes on the IDs of each message. Send blocks until they are taken.
type idSender struct {
	grpc.ServerStreamingServer[stratusv1api.ReadResponse]
	ctx     context.Context
	sent    chan []uint64
	sendErr error
}

func (c *idSender) Context() context.Context { return c.ctx }

func (c *idSender) Send(resp *stratusv1api.ReadResponse) error {
	if c.sendErr != nil {
		return c.sendErr
	}

	ids := make([]uint64, 0, len(resp.GetRecords()))
	for _, r := range resp.GetRecords() {
		ids = append(ids, r.GetId())
	}
	select {
	case c.sent <- ids:
		return nil
	case <-c.ctx.Done():
		return status.FromContextError(c.ctx.Err()).Err()
	}
}

// groupFixture serves the groups of str inside a synctest bubble.
type groupFixture struct {
	s      *ServerSuite
	server *Server
	groups *groups.Groups
}

// reader is one ReadGroup call.
type reader struct {
	sent   chan []uint64
	ended  chan error
	cancel context.CancelFunc
}

// inGroupBubble runs test on the groups of str, with room for 100 unacked
// records, and ends every call it left open.
func (s *ServerSuite) inGroupBubble(str *removingStream, test func(f *groupFixture)) {
	s.T().Helper()
	dir := s.T().TempDir()

	synctest.Test(s.T(), func(*testing.T) {
		str.wake = make(chan struct{}, 1)
		all, err := groups.New(groups.WithDir(dir), groups.WithMaxGroups(1), groups.WithMaxUnacked(100), groups.WithRange(str.readable))
		s.Require().NoError(err)

		f := &groupFixture{s: s, server: New(groupTopics{oneTopic{str}, all}), groups: all}
		defer f.server.Shutdown()
		test(f)
	})
}

func (f *groupFixture) read(maxUnacked uint64, sendErr error) *reader {
	ctx, cancel := context.WithCancel(context.Background())
	r := &reader{sent: make(chan []uint64), ended: make(chan error, 1), cancel: cancel}
	go func() {
		defer cancel()
		r.ended <- f.server.ReadGroup(
			&stratusv1api.ReadGroupRequest{Group: workers, MaxUnacked: maxUnacked, AckTimeout: durationpb.New(hold)},
			&idSender{ctx: ctx, sent: r.sent, sendErr: sendErr})
	}()

	return r
}

// gets expects the next message to hold expected, without waiting for time to pass.
func (f *groupFixture) gets(r *reader, expected ...uint64) {
	f.s.T().Helper()
	synctest.Wait()

	select {
	case actual := <-r.sent:
		f.s.Equal(expected, actual)
	case err := <-r.ended:
		f.s.FailNow("the call ended", "%v", err)
	default:
		f.s.FailNow("no message")
	}
}

func (f *groupFixture) getsNothing(r *reader) {
	f.s.T().Helper()
	synctest.Wait()

	select {
	case actual := <-r.sent:
		f.s.Fail("unexpected message", "%v", actual)
	case err := <-r.ended:
		f.s.Fail("the call ended", "%v", err)
	default:
	}
}

func (f *groupFixture) info() groups.Info {
	f.s.T().Helper()
	infos := f.groups.List()
	f.s.Require().Len(infos, 1)

	return infos[0]
}

// A member that reads records a running Delete is removing waits for the Delete
// to end, then gets every record that is left.
func (s *ServerSuite) TestReadGroupDuringDelete() {
	tests := []struct {
		name       string
		maxUnacked uint64
		expected   []uint64
	}{
		{name: "some of the records removed", maxUnacked: 6, expected: []uint64{4, 5, 6}},
		{name: "all of the records removed", maxUnacked: 3, expected: []uint64{4, 5, 6}},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			str := &removingStream{first: 1, inWAL: 4, last: 6, perMessage: 10, maxBatch: 10}
			s.inGroupBubble(str, func(f *groupFixture) {
				r := f.read(tc.maxUnacked, nil)
				f.getsNothing(r)

				str.endDelete()
				str.wake <- struct{}{}
				f.gets(r, tc.expected...)
				s.Equal(uint64(3), f.info().Removed)
			})
		})
	}
}

// A Delete that ends while the member reads may have used up its wake-up, so
// the member must not wait for another.
func (s *ServerSuite) TestReadGroupDeleteEndsDuringRead() {
	str := &removingStream{first: 1, inWAL: 4, last: 6, perMessage: 10, maxBatch: 10}
	str.onRead = str.endDelete
	s.inGroupBubble(str, func(f *groupFixture) {
		f.gets(f.read(6, nil), 4, 5, 6)
	})
}

// Records that stay missing end the stream after the ack timeout, however often
// the member is woken meanwhile.
func (s *ServerSuite) TestReadGroupMissingRecords() {
	str := &removingStream{first: 1, inWAL: 4, last: 6, perMessage: 10, maxBatch: 10}
	s.inGroupBubble(str, func(f *groupFixture) {
		began := time.Now()
		r := f.read(3, nil)
		for range 5 {
			time.Sleep(hold / 6)
			str.wake <- struct{}{}
			f.getsNothing(r)
		}

		s.Equal(codes.Aborted, status.Code(<-r.ended))
		s.Equal(hold, time.Since(began))
	})
}

// A call ends at once on a shutdown and when its client goes away, whether it
// waits for new records or for a Delete to end.
func (s *ServerSuite) TestReadGroupEnds() {
	waits := map[string]*removingStream{
		"for records":  {first: 1, inWAL: 1, last: 0},
		"for a Delete": {first: 1, inWAL: 4, last: 6, perMessage: 10, maxBatch: 10},
	}
	ends := []struct {
		name     string
		end      func(f *groupFixture, r *reader)
		expected codes.Code
	}{
		{name: "client gone", expected: codes.Canceled, end: func(_ *groupFixture, r *reader) { r.cancel() }},
		{name: "shutdown", expected: codes.Unavailable, end: func(f *groupFixture, _ *reader) { f.server.Shutdown() }},
	}

	for waiting, str := range waits {
		for _, tc := range ends {
			s.Run(tc.name+" while waiting "+waiting, func() {
				s.inGroupBubble(str, func(f *groupFixture) {
					began := time.Now()
					r := f.read(3, nil)
					f.getsNothing(r)

					tc.end(f, r)
					s.Equal(tc.expected, status.Code(<-r.ended))
					s.Zero(time.Since(began))
					s.Zero(f.info().Members)
				})
			})
		}
	}
}

// After Shutdown a ReadGroup is refused before it creates the group.
func (s *ServerSuite) TestReadGroupAfterShutdown() {
	s.inGroupBubble(&removingStream{first: 1, inWAL: 1, last: 3, perMessage: 3, maxBatch: 3}, func(f *groupFixture) {
		f.server.Shutdown()
		s.Equal(codes.Unavailable, status.Code(<-f.read(1, nil).ended))
		s.Empty(f.groups.List())
	})
}

// Records a message has no room for go to another member while the message is
// still being sent.
func (s *ServerSuite) TestReadGroupGivesBackBeforeSend() {
	str := &removingStream{first: 1, inWAL: 1, last: 5, perMessage: 2, maxBatch: 10}
	s.inGroupBubble(str, func(f *groupFixture) {
		slow := f.read(5, nil)
		synctest.Wait()
		s.Equal(uint64(2), f.info().Held)

		f.gets(f.read(2, nil), 3, 4)
		f.gets(slow, 1, 2)
		f.gets(slow, 5)
	})
}

// A member takes no more records at once than a message may hold.
func (s *ServerSuite) TestReadGroupTakesOneBatch() {
	str := &removingStream{first: 1, inWAL: 1, last: 5, perMessage: 10, maxBatch: 3}
	s.inGroupBubble(str, func(f *groupFixture) {
		r := f.read(5, nil)
		f.gets(r, 1, 2, 3)
		f.gets(r, 4, 5)
	})
}

// A member that does not ack in time ends with ABORTED, and another gets the records.
func (s *ServerSuite) TestReadGroupAckTimeout() {
	str := &removingStream{first: 1, inWAL: 1, last: 2, perMessage: 10, maxBatch: 10}
	s.inGroupBubble(str, func(f *groupFixture) {
		stuck := f.read(2, nil)
		f.gets(stuck, 1, 2)
		other := f.read(2, nil)
		f.getsNothing(other)

		time.Sleep(hold)
		f.gets(other, 1, 2)
		s.Equal(codes.Aborted, status.Code(<-stuck.ended))
	})
}

// A read that fails for another reason than a Delete ends the call at once, and
// the call stops watching the stream.
func (s *ServerSuite) TestReadGroupReadFails() {
	str := &removingStream{first: 1, inWAL: 1, last: 2, maxBatch: 10, readErr: errors.New("damaged record")}
	s.inGroupBubble(str, func(f *groupFixture) {
		began := time.Now()
		s.Equal(codes.Internal, status.Code(<-f.read(2, nil).ended))
		s.Zero(time.Since(began))
		s.Zero(f.info().Held)
		s.True(str.unwatched.Load())
	})
}

// A failed send ends the call with its own error, and the records go back.
func (s *ServerSuite) TestReadGroupSendFails() {
	str := &removingStream{first: 1, inWAL: 1, last: 2, perMessage: 10, maxBatch: 10}
	s.inGroupBubble(str, func(f *groupFixture) {
		expected := status.Error(codes.ResourceExhausted, "too large")
		s.Equal(expected, <-f.read(2, expected).ended)

		actual := f.info()
		s.Zero(actual.Members)
		s.Zero(actual.Held)
	})
}

func (s *ServerSuite) TestCountConsecutive() {
	tests := []struct {
		name     string
		ids      []uint64
		expected int
	}{
		{name: "none"},
		{name: "all", ids: []uint64{3, 4, 5}, expected: 3},
		{name: "starts later", ids: []uint64{4, 5}},
		{name: "gap", ids: []uint64{3, 4, 7, 8}, expected: 2},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			recs := make([]*storage.Record, 0, len(tc.ids))
			for _, id := range tc.ids {
				recs = append(recs, &storage.Record{ID: id})
			}
			s.Equal(tc.expected, countConsecutive(recs, 3))
		})
	}
}

// The codes of group errors that no other test reaches through an RPC. A file
// that cannot be written tells the client nothing about the server.
func (s *ServerSuite) TestGroupErrorCodes() {
	s.Equal(codes.Unavailable, status.Code(toStatus(groups.ErrStopped)))
	s.Equal(ErrShuttingDown.Error(), status.Convert(toStatus(groups.ErrStopped)).Message())
	s.Equal(codes.ResourceExhausted, status.Code(toStatus(groups.ErrTooManyUnacked)))
	s.Equal(codes.Internal, status.Code(toStatus(errors.New("open groups/x: no space left"))))
}

// Every handler that changes a group passes its context on: a call whose client
// gave up changes nothing and says so.
func (s *ServerSuite) TestGroupCallerGone() {
	gone, cancel := context.WithCancel(context.Background())
	cancel()
	ids := []uint64{1}
	tests := []struct {
		name string
		// member keeps a member that holds record 1 in the group during the call.
		member bool
		call   func(srv *Server) error
	}{
		{name: "ack", member: true, call: func(srv *Server) error {
			_, err := srv.AckGroup(gone, &stratusv1api.AckGroupRequest{Group: workers, Ids: ids})
			return err
		}},
		{name: "nack", member: true, call: func(srv *Server) error {
			_, err := srv.NackGroup(gone, &stratusv1api.NackGroupRequest{Group: workers, Ids: ids, Delay: durationpb.New(hold)})
			return err
		}},
		{name: "move", call: func(srv *Server) error {
			_, err := srv.SetGroupPosition(gone, &stratusv1api.SetGroupPositionRequest{Group: workers, NextId: 3})
			return err
		}},
		{name: "delete", call: func(srv *Server) error {
			_, err := srv.DeleteGroup(gone, &stratusv1api.DeleteGroupRequest{Group: workers})
			return err
		}},
		{name: "read", call: func(srv *Server) error {
			return srv.ReadGroup(
				&stratusv1api.ReadGroupRequest{Group: "other", MaxUnacked: 1, AckTimeout: durationpb.New(hold)}, &idSender{ctx: gone})
		}},
	}

	for _, tc := range tests {
		s.Run(tc.name, func() {
			str := &removingStream{first: 1, inWAL: 1, last: 5, perMessage: 10, maxBatch: 10}
			str.wake = make(chan struct{}, 1)
			all, err := groups.New(
				groups.WithDir(s.T().TempDir()), groups.WithMaxGroups(2), groups.WithMaxUnacked(100), groups.WithRange(str.readable))
			s.Require().NoError(err)
			member, err := all.Join(context.Background(), workers, 0, 1, hold)
			s.Require().NoError(err)
			_, _, err = member.Next(context.Background(), 1, nil, nil)
			s.Require().NoError(err)
			if !tc.member {
				member.Leave()
			}
			before := all.List()

			s.Equal(codes.Canceled, status.Code(tc.call(New(groupTopics{oneTopic{str}, all}))))
			s.Equal(before, all.List())
		})
	}
}
