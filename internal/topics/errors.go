package topics

import (
	"errors"
)

var (
	ErrNameTooLong = errors.New("topics: topic name is longer than 127 bytes")
	ErrNotFound    = errors.New("topics: topic not found")
	// ErrLimit means an Add would create a topic past the max topics.
	ErrLimit = errors.New("topics: max topics reached")
	// ErrStopping means an Add would create a topic after StopCreating.
	ErrStopping = errors.New("topics: shutting down")
	// ErrBadDir means a directory under topics/ is not the hex of a topic name.
	ErrBadDir = errors.New("topics: directory name is not a topic")
	// ErrTooManyDirs means startup found more topics than the max topics.
	ErrTooManyDirs = errors.New("topics: more topics on disk than max_topics")
	// ErrSameDir means startup found a topic whose directory, through a link,
	// is the WAL directory or another topic's.
	ErrSameDir   = errors.New("topics: two topics in one directory")
	ErrNilOption = errors.New("topics: open, run and fail must be set")
)
