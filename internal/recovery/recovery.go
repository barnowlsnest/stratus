// Package recovery turns a recovered panic into an error.
package recovery

import (
	"errors"
	"fmt"
	"runtime/debug"
)

// ErrPanic is wrapped by every error made from a recovered panic.
var ErrPanic = errors.New("panic")

// Error returns the stack of the goroutine that panicked and an error wrapping
// ErrPanic that carries v, the value recover returned. Call it from the
// deferred function that recovered, so the stack still holds the panic's frames.
func Error(v any) (stack string, err error) {
	return string(debug.Stack()), fmt.Errorf("%w: %v", ErrPanic, v)
}
