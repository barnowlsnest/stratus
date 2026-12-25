package storage

import "sync"

// failure is set once, with the first cause, and never cleared. It marks the
// Storage as failed after a panic on the WAL writer goroutine or once the WAL
// is broken.
type failure struct {
	once sync.Once
	done chan struct{}
	err  error
}

func newFailure() *failure {
	return &failure{done: make(chan struct{})}
}

// set records err as the cause and closes Done. Later calls do nothing.
func (f *failure) set(err error) {
	f.once.Do(func() {
		f.err = err
		close(f.done)
	})
}

// Done is closed once the failure is set.
func (f *failure) Done() <-chan struct{} {
	return f.done
}

// Err returns the cause once set, nil before.
func (f *failure) Err() error {
	select {
	case <-f.done:
		return f.err
	default:
		return nil
	}
}
