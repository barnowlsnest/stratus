package server

import (
	"context"
	"errors"

	"github.com/barnowlsnest/go-logslib/v2/pkg/logger"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/barnowlsnest/stratus/internal/recovery"
)

// internalErrorText is all a client learns of an unexpected error or a panic.
const internalErrorText = "internal error"

const (
	methodField = "method"
	errorField  = "error"
	stackField  = "stack"
)

// internalError is the INTERNAL status of an error toStatus does not know, or
// of a recovered panic. The client gets only internalErrorText; the recovery
// interceptors log the cause.
type internalError struct {
	cause error
}

// Error is only the fixed text, so the cause cannot reach a client even when
// the error is wrapped and gRPC sends its text.
func (e *internalError) Error() string { return internalErrorText }

func (e *internalError) Unwrap() error { return e.cause }

// GRPCStatus is what gRPC sends the client in place of Error.
func (e *internalError) GRPCStatus() *status.Status {
	return status.New(codes.Internal, internalErrorText)
}

// UnaryRecoveryInterceptor turns a panic in a unary handler into INTERNAL for
// that RPC only, logging the panic with its stack, and logs the cause of every
// other INTERNAL error. Chain it first, so it also covers the interceptors after it.
func UnaryRecoveryInterceptor(log *logger.Logger) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (resp any, err error) {
		defer func() {
			if v := recover(); v != nil {
				resp, err = nil, recovered(log, info.FullMethod, v)
			}
		}()

		resp, err = handler(ctx, req)
		logInternal(log, info.FullMethod, err)

		return resp, err
	}
}

// StreamRecoveryInterceptor is UnaryRecoveryInterceptor for streaming RPCs.
func StreamRecoveryInterceptor(log *logger.Logger) grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) (err error) {
		defer func() {
			if v := recover(); v != nil {
				err = recovered(log, info.FullMethod, v)
			}
		}()

		err = handler(srv, ss)
		logInternal(log, info.FullMethod, err)

		return err
	}
}

// recovered logs the panic v of method with its stack and returns the error
// the client gets. It must be called from the deferred function that recovered.
func recovered(log *logger.Logger, method string, v any) error {
	stack, err := recovery.Error(v)
	log.Error("grpc: handler panicked",
		logger.StringField(methodField, method),
		logger.StringField(errorField, err.Error()),
		logger.StringField(stackField, stack),
	)

	return &internalError{cause: err}
}

// logInternal logs the cause of an INTERNAL error toStatus made from an error
// it does not know; the client never sees it.
func logInternal(log *logger.Logger, method string, err error) {
	if internal, ok := errors.AsType[*internalError](err); ok {
		log.Error("grpc: internal error",
			logger.StringField(methodField, method),
			logger.StringField(errorField, internal.cause.Error()),
		)
	}
}
