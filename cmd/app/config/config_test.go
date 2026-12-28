package config

import (
	"testing"
	"time"

	"github.com/stretchr/testify/suite"
)

type ConfigSuite struct {
	suite.Suite
}

func TestConfigSuite(t *testing.T) {
	suite.Run(t, new(ConfigSuite))
}

func (s *ConfigSuite) TestValidate() {
	const (
		shutdown = 30 * time.Second
		start    = 30 * time.Second
	)

	cases := []struct {
		name     string
		cfg      Config
		expected error
	}{
		{name: "no host, no token, no tls", cfg: Config{ShutdownTimeout: shutdown, StartTimeout: start, MaxGroupUnacked: 1}},
		{name: "loopback, no token, no tls", cfg: Config{Host: "127.0.0.1", ShutdownTimeout: shutdown, StartTimeout: start, MaxGroupUnacked: 1}},
		{name: "all interfaces, no token, no tls", cfg: Config{Host: "0.0.0.0", ShutdownTimeout: shutdown, StartTimeout: start, MaxGroupUnacked: 1}},
		{
			name: "all interfaces, with token, no tls",
			cfg:  Config{Host: "0.0.0.0", AuthToken: "t", ShutdownTimeout: shutdown, StartTimeout: start, MaxGroupUnacked: 1},
		},
		{
			name: "all interfaces, with token and tls",
			cfg: Config{
				Host: "0.0.0.0", AuthToken: "t",
				TLSCertFile: "c.pem", TLSKeyFile: "k.pem",
				ShutdownTimeout: shutdown, StartTimeout: start, MaxGroupUnacked: 1,
			},
		},
		{name: "cert without key", cfg: Config{TLSCertFile: "c.pem", ShutdownTimeout: shutdown, StartTimeout: start}, expected: ErrIncompleteTLS},
		{name: "key without cert", cfg: Config{TLSKeyFile: "k.pem", ShutdownTimeout: shutdown, StartTimeout: start}, expected: ErrIncompleteTLS},
		{name: "shutdown timeout unset", cfg: Config{}, expected: ErrInvalidShutdownTimeout},
		{name: "shutdown timeout negative", cfg: Config{ShutdownTimeout: -time.Second}, expected: ErrInvalidShutdownTimeout},
		{name: "shutdown timeout set", cfg: Config{ShutdownTimeout: time.Nanosecond, StartTimeout: start, MaxGroupUnacked: 1}},
		{name: "start timeout unset", cfg: Config{ShutdownTimeout: shutdown}, expected: ErrInvalidStartTimeout},
		{name: "start timeout negative", cfg: Config{ShutdownTimeout: shutdown, StartTimeout: -time.Second}, expected: ErrInvalidStartTimeout},
		{name: "start timeout set", cfg: Config{ShutdownTimeout: shutdown, StartTimeout: time.Nanosecond, MaxGroupUnacked: 1}},
		{name: "max topics negative", cfg: Config{MaxTopics: -1, ShutdownTimeout: shutdown, StartTimeout: start}, expected: ErrInvalidMaxTopics},
		{name: "max topics zero", cfg: Config{MaxTopics: 0, ShutdownTimeout: shutdown, StartTimeout: start, MaxGroupUnacked: 1}},
		{
			name:     "max groups negative",
			cfg:      Config{MaxGroups: -1, MaxGroupUnacked: 1, ShutdownTimeout: shutdown, StartTimeout: start},
			expected: ErrInvalidMaxGroups,
		},
		{name: "max group unacked unset", cfg: Config{ShutdownTimeout: shutdown, StartTimeout: start}, expected: ErrInvalidMaxGroupUnacked},
		{
			name:     "max group unacked negative",
			cfg:      Config{MaxGroupUnacked: -1, ShutdownTimeout: shutdown, StartTimeout: start},
			expected: ErrInvalidMaxGroupUnacked,
		},
	}

	for i := range cases {
		tc := &cases[i]
		s.Run(tc.name, func() {
			actual := tc.cfg.Validate()
			if tc.expected == nil {
				s.NoError(actual)
				return
			}

			s.ErrorIs(actual, tc.expected)
		})
	}
}

// Unset or non-positive sizes fall back to their defaults; set values are kept.
func (s *ConfigSuite) TestApplyDefaults() {
	cases := []struct {
		name     string
		cfg      Config
		expected Config
	}{
		{
			name: "unset",
			cfg:  Config{},
			expected: Config{
				WALBatchSize:         DefaultWALBatchSize,
				WALMaxSegmentSize:    DefaultWALMaxSegmentSize,
				WALMaxRecordSize:     DefaultWALMaxRecordSize,
				SubscriberBuffer:     DefaultSubscriberBuffer,
				MaxConcurrentStreams: DefaultMaxConcurrentStreams,
				GRPCKeepaliveTime:    DefaultGRPCKeepaliveTime,
				GRPCKeepaliveTimeout: DefaultGRPCKeepaliveTimeout,
				GRPCKeepaliveMinTime: DefaultGRPCKeepaliveMinTime,
				GRPCMaxRecvMsgSize:   DefaultGRPCMaxRecvMsgSize,
			},
		},
		{
			name: "negative",
			cfg:  Config{WALBatchSize: -1, WALMaxSegmentSize: -1, WALMaxRecordSize: -1, SubscriberBuffer: -1, GRPCMaxRecvMsgSize: -1},
			expected: Config{
				WALBatchSize:         DefaultWALBatchSize,
				WALMaxSegmentSize:    DefaultWALMaxSegmentSize,
				WALMaxRecordSize:     DefaultWALMaxRecordSize,
				SubscriberBuffer:     DefaultSubscriberBuffer,
				MaxConcurrentStreams: DefaultMaxConcurrentStreams,
				GRPCKeepaliveTime:    DefaultGRPCKeepaliveTime,
				GRPCKeepaliveTimeout: DefaultGRPCKeepaliveTimeout,
				GRPCKeepaliveMinTime: DefaultGRPCKeepaliveMinTime,
				GRPCMaxRecvMsgSize:   DefaultGRPCMaxRecvMsgSize,
			},
		},
		{
			name: "set",
			cfg: Config{
				WALBatchSize: 4, WALMaxSegmentSize: 1 << 20, WALMaxRecordSize: 1 << 10, SubscriberBuffer: 64,
				MaxConcurrentStreams: 512,
				GRPCKeepaliveTime:    30 * time.Second, GRPCKeepaliveTimeout: 5 * time.Second, GRPCKeepaliveMinTime: time.Second,
				GRPCMaxRecvMsgSize: 8 << 20,
			},
			expected: Config{
				WALBatchSize: 4, WALMaxSegmentSize: 1 << 20, WALMaxRecordSize: 1 << 10, SubscriberBuffer: 64,
				MaxConcurrentStreams: 512,
				GRPCKeepaliveTime:    30 * time.Second, GRPCKeepaliveTimeout: 5 * time.Second, GRPCKeepaliveMinTime: time.Second,
				GRPCMaxRecvMsgSize: 8 << 20,
			},
		},
		{
			name: "pprof unset stays disabled",
			cfg:  Config{PprofAddr: "", PprofBlockRate: 0, PprofMutexFrac: 0},
			expected: Config{
				WALBatchSize:         DefaultWALBatchSize,
				WALMaxSegmentSize:    DefaultWALMaxSegmentSize,
				WALMaxRecordSize:     DefaultWALMaxRecordSize,
				SubscriberBuffer:     DefaultSubscriberBuffer,
				MaxConcurrentStreams: DefaultMaxConcurrentStreams,
				GRPCKeepaliveTime:    DefaultGRPCKeepaliveTime,
				GRPCKeepaliveTimeout: DefaultGRPCKeepaliveTimeout,
				GRPCKeepaliveMinTime: DefaultGRPCKeepaliveMinTime,
				GRPCMaxRecvMsgSize:   DefaultGRPCMaxRecvMsgSize,
			},
		},
		{
			name: "pprof set is kept",
			cfg:  Config{PprofAddr: "127.0.0.1:6060", PprofBlockRate: 10_000, PprofMutexFrac: 100},
			expected: Config{
				WALBatchSize:         DefaultWALBatchSize,
				WALMaxSegmentSize:    DefaultWALMaxSegmentSize,
				WALMaxRecordSize:     DefaultWALMaxRecordSize,
				SubscriberBuffer:     DefaultSubscriberBuffer,
				MaxConcurrentStreams: DefaultMaxConcurrentStreams,
				GRPCKeepaliveTime:    DefaultGRPCKeepaliveTime,
				GRPCKeepaliveTimeout: DefaultGRPCKeepaliveTimeout,
				GRPCKeepaliveMinTime: DefaultGRPCKeepaliveMinTime,
				GRPCMaxRecvMsgSize:   DefaultGRPCMaxRecvMsgSize,
				PprofAddr:            "127.0.0.1:6060",
				PprofBlockRate:       10_000,
				PprofMutexFrac:       100,
			},
		},
	}

	for i := range cases {
		tc := &cases[i]
		s.Run(tc.name, func() {
			actual := tc.cfg
			actual.applyDefaults()
			s.Equal(tc.expected, actual)
		})
	}
}
