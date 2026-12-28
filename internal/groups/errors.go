package groups

import (
	"errors"
)

var (
	ErrNilOption = errors.New("groups: dir and range must be set")
	// ErrBadLimit means max groups is negative or max unacked is below 1.
	ErrBadLimit = errors.New("groups: bad limit")
	// ErrBadName means a group name is empty, longer than MaxNameLen or not valid
	// UTF-8, which no RPC could return.
	ErrBadName = errors.New("groups: group name must be 1 to 127 bytes of valid UTF-8")
	// ErrBadMember means a member asked for no records or gave no ack timeout.
	ErrBadMember = errors.New("groups: max unacked and ack timeout must be above zero")
	ErrNotFound  = errors.New("groups: group not found")
	// ErrLimit means a join would create a group past the max groups.
	ErrLimit = errors.New("groups: max groups reached")
	// ErrOutOfRange means an ID is not one of a record in the topic, or, where a
	// group is to start, not the one the next record will get either.
	ErrOutOfRange = errors.New("groups: ID is out of the topic's range")
	ErrNoIDs      = errors.New("groups: no IDs")
	ErrBadDelay   = errors.New("groups: delay must be 0 to 24h")
	// ErrTooManyUnacked means an ack of records no member holds would take the
	// group past the max unacked.
	ErrTooManyUnacked = errors.New("groups: too many records acked ahead of the group's position")
	// ErrHasMembers means a group with members was to be moved or deleted.
	ErrHasMembers = errors.New("groups: group has members")
	// ErrAckTimeout ends a member that held a record longer than its ack timeout.
	ErrAckTimeout = errors.New("groups: ack timeout passed")
	// ErrStopped ends a wait for records when the caller's stop channel closes.
	ErrStopped = errors.New("groups: stopped")
	// ErrLeft means Next was called after Leave.
	ErrLeft = errors.New("groups: member has left")
	// ErrBadFile means startup found a file that is not a group's, is damaged, or
	// is past the end of the topic.
	ErrBadFile = errors.New("groups: bad group file")
	// ErrTooManyFiles means startup found more groups than the max groups.
	ErrTooManyFiles = errors.New("groups: more groups on disk than max_groups")
)
