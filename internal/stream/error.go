package stream

import (
	"errors"
)

var (
	ErrAlreadyStarted = errors.New("stream: already started")
	ErrAllSkipped     = errors.New("stream: all records skipped as duplicates")
	ErrNilStorage     = errors.New("stream: nil storage")
	ErrNilCache       = errors.New("stream: nil cache")
	// ErrFeedStopped means the live feed that caches new records failed: new
	// records are written but never become readable until a restart.
	ErrFeedStopped = errors.New("stream: live feed stopped")
	// ErrStopped means the live feed ended without a Stop that saw Start
	// return: its context was canceled, or every Stop waiting gave up. The
	// Stream cannot start again.
	ErrStopped = errors.New("stream: stopped")
)
