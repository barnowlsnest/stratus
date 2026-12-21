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
)
