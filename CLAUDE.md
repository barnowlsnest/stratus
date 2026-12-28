# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Commands

`task sanity` (fmt → vet → lint → test) is the gate for every change; build and docker tasks depend
on it. Run it instead of the individual `go` commands.

```sh
task sanity                            # go fmt, go vet, golangci-lint --fix, go test -race -cover ./...
task go-build-app                      # sanity, then ./dist/app/stratus
task go-build-cli                      # sanity, then ./dist/cli/stratuscli
task go-build-cli-dist                 # cross-built CLI binaries (linux amd64/arm64, darwin arm64)
task load-compare                      # load test the working tree against origin/main (BASE=<ref>, flags after `--`)
task buf-gen                           # regenerate api/grpc from proto/
task docker-run                        # build the image and start compose.local.yaml
task docker-run-cli -- info            # CLI in a container; args after `--` go to stratuscli
```

Tests are testify suites, so a single case is addressed as `SuiteEntryPoint/MethodName`:

```sh
CGO_ENABLED=1 go test -race -run 'TestStorageSuite/TestReadStillCapped' ./internal/storage/
```

`-race` needs cgo, and the Taskfile sets `CGO_ENABLED=1` for tests because the rest of the build
runs with it off.

Run the server with `WAL_DIR` set — it is the one required setting. Every config field is both a
flag and an uppercased env var (`--dedup_window` / `DEDUP_WINDOW`); `auth_token` is env-only.
`task docker-run` publishes pprof on `127.0.0.1:6060`; e.g.
`go tool pprof http://127.0.0.1:6060/debug/pprof/profile?seconds=30`.

## Architecture

A single gRPC service (`stratus.v1.StreamService`) over one append-only WAL per topic, layered strictly:

```
cmd/app/server   gRPC handlers: proto <-> internal types, timeout clamping, error -> status code
internal/topics  topic name -> its own stream; creation, startup scan, limit
internal/stream  ring cache + WAL orchestration, live-tail fan-out (the `Stream` the server sees)
internal/storage WAL wrapper: range validation/clamping, dedup on write, follower subscriptions
internal/dedup   time-windowed dedup-key set
internal/groups  consumer groups of one topic and their files
```

`cmd/app/stratus.go` wires them bottom-up (`openTopic`: wal → storage+dedup → stream+ring → groups, once per
topic; then topics → grpc server) and runs in an errgroup: signal handling, one `stream.Start` per topic,
and `grpc.Serve`. On a signal, `stopServing`
calls `Server.Shutdown`, which ends every `ReadOffset` tail and `ReadGroup` stream with `UNAVAILABLE` (`server.ErrShuttingDown`),
then `GracefulStop` for unary RPCs, forced to `Stop` after `shutdown_timeout` (default 30s), which still waits for handlers to return
(each returns once canceled). Only then does
it cancel `stream.Start`'s own context: an `Add` in progress waits for the cache loop to cache its records.
When `health_addr` is set, `cmd/app/health` serves `/livez` and `/readyz` over plain HTTP without auth: grpc-gateway's health
endpoints over gRPC's own health service, called in the process, so they answer before the gRPC port is served. The listener
opens before any WAL and closes after them all; an error on it fails the start or goes down the failed-stream path.
`Ready` is called just before `grpc.Serve`, and `shutdown` calls `NotReady` first, after which `Ready` does nothing. It is a
package, not a file in `cmd/app`, because the build compiles `cmd/app/stratus.go` alone. `listen` in `stratus.go` is a
test-only hook that lets tests make the health or gRPC listener fail. An error from `grpc.Serve` goes down the failed-stream
path too, except `grpc.ErrServerStopped` (stopped before it served, a normal stop).
When `pprof_addr` is set, `startPprof` also serves `net/http/pprof` on its own mux and plain HTTP listener, outside the errgroup
and without auth or TLS: a pprof listen or serve error is only logged so streaming continues, and the
signal goroutine shuts it down before `GracefulStop`. `pprof_block_rate`/`pprof_mutex_fraction`
(default 0) are passed straight to `runtime.SetBlockProfileRate`/`SetMutexProfileFraction`.
`stream.Start` preloads the newest `cache_size` records of the WAL range (`stream.WithCacheSize`; `ReconcileCache` does the
same), then blocks forever consuming a `storage.Subscribe` follower channel
(buffered by `subscriber_buffer`, default 1024). It puts every record already waiting into the cache
and then fires one `notify()`, so each `ReadOffset` tail wakes to a batch and sends it as one
message; a `notify()` per record made gRPC socket writes and the notify lock the bottleneck with
many tails. If the follower ends with an error (a record that cannot be decoded, a follower failure, or a panic), the
`storage.Subscription`'s `Err()` reports it and `Start` returns it wrapped in `stream.ErrFeedStopped`;
`runStream` then cancels the signal context with it as the cause, so the server shuts down as on a
signal and `run` returns it (non-zero exit, for a supervisor to restart). From then on `Add` returns
`ErrFeedStopped` (`UNAVAILABLE`) instead of reporting records that will never become readable:
before writing, or after writing if the feed failed while it waited. A cancelled context is a
normal stop: `Err()` is nil and `Start` returns nil. A `Stream` is single-use: new, then running, then ended,
under `mu`. Only the first `Start` runs (another `Start` meanwhile gets `ErrAlreadyStarted`); once it returns,
for any reason, every later `Start` and `WaitForStart` returns why: `ErrStopped` (cancelled, including a
cache load cut short), `ErrFeedStopped` (failed), or the cache-loading error. A failed load is not retried.
`Stop` cancels a running `Start`, loading or following the WAL, and waits, bounded by its `ctx`, for it to
return; it changes no state, so any number can run at once. `WaitForStart` returns nil only while the
stream is started, and returns at once when `Start` returns. Startup waits on `WaitForStart` before
serving, so the cache is warm before the first RPC.

Topics: `topics.Topics` maps a name to its own `*stream.Stream`; everything below it knows nothing of
topics. The topic `""` is `WAL_DIR` itself, any other is `WAL_DIR/topics/<lower-case hex of name>`, which
may be a link to a directory on another disk (README "Topics on other disks"). At startup `namesOnDisk`
refuses with `ErrSameDir` a topic that `os.SameFile` finds is `WAL_DIR` or another topic's directory (one WAL
opened twice loses records), and a link whose target is missing fails startup. Only
`Add` creates one (`GetOrCreate`), holding `mu` from the directory to `WaitForStart`, so lookups wait for a
creation and two `Add`s create a topic once. A creation ignores its caller's cancellation, and fsyncs
`topics/` and `WAL_DIR`, because the WAL syncs only its own directory. `storage.CheckRecords` first refuses
what `Storage.Write` would, so an invalid `Add` creates nothing; it repeats the WAL's size check, framing
included (`walRecordOverhead`), and `TestCheckRecordsMatchesWrite` compares the two. If the directory or WAL
cannot be made, the directory is removed and only that `Add` fails (`INTERNAL`). If the new stream does not
start, the server shuts down, as on any stream's failure: `failure` in `stratus.go` keeps the first error and
`run` returns it. `Server.Shutdown` calls `StopCreating`, which must not take `mu`. A creation may add its
`Start` to the errgroup while `g.Wait` runs, because the shutdown goroutine in that group waits for handlers.
`beforeCreate` is a test-only hook. `Topics.WaitForStart` waits for the streams one after another,
up to `start_timeout` (default 30s) for each; a stream `Add` creates has a fixed 30s (`newTopicTimeout`), because its
creation holds `mu`.

Panics: `newGRPCServer` chains `server.UnaryRecoveryInterceptor`/`StreamRecoveryInterceptor` first,
before the auth interceptors, so a panic in any RPC fails only that RPC with `INTERNAL` and is logged
with its stack. A panic on a goroutine outside a request is logged with its stack and goes down the
failed-feed path (ordered shutdown, non-zero exit): `Stream.Start` recovers one in the cache-fill
loop, `Storage.follow` one in the subscription goroutine (reported through `Subscription.Err()`),
and `dedupHook.Prepare` one on the WAL writer goroutine. Prepare's recover writes none of the batch
and sets `Storage.failed` (a set-once failure, not a context) with the panic as its cause, which
ends every subscription with it. From then on Prepare writes nothing, because the dedup keys may be half-updated; the restart rebuilds them from the WAL.
A broken WAL (`wal.ErrBroken`: a failed append it could not roll back, after which it refuses every
append, truncate and cut until reopened) takes the same path: `Storage.Write` and `Storage.Del`
pass their WAL error to `failIfBroken`, which sets `Storage.failed` with it, and `toStatus` maps
`wal.ErrBroken` to `UNAVAILABLE`. Tests break a real WAL by appending with its directory
write-only (mode `0o300`) and a one-record segment size, so the roll cannot fsync the directory.
`internal/recovery` turns a recovered value into an error wrapping `recovery.ErrPanic`, plus the stack.
`Storage.beforeSend` and `Stream.beforeCache` are test-only hooks that let tests make those
goroutines panic; tests make Prepare panic with a `storage.WithClock` clock that panics.

Reads go through the cache: `Stream.Get` clamps the range in storage to the last ID the cache-fill
loop has put into the cache (`lastCached`), then takes what it can from the cache in one `GetRange`
lookup (one lock per read, not per ID); from the first miss it reads the rest of the range from the
WAL in one pass without caching it. The cache is go-datalib's `ring.Ring`: record ID modulo
`cache_size` picks the slot, so it holds the newest `cache_size` records. Reads change nothing in it
and share its lock (an LRU's exclusive lock was 37% of the stream's CPU with 512 tails), and an older
record never replaces a newer one, so a reload cannot undo what the feed cached meanwhile.
`cacheBatch` uses `PutRange`, which needs consecutive IDs: the WAL follower ends with `ErrTruncated`
rather than skip one. Keep `subscriber_buffer` at or below `cache_size`, or one batch replaces its
own first records before the tails read them. `Get` appends to a caller's slice, which
`ReadOffset` reuses between reads. `Stream.Add`
waits until `lastCached` reaches its last ID before returning, and reported stream ranges end at
`lastCached`.
`ReadOffset` is the live tail — the handler registers with `Stream.Watch()` before its first read,
drains what exists and then waits on its own wake channel (buffered by one; `notify()` leaves a
wake-up in every tail's channel without blocking) for more. Tails must not share one channel: every
woken tail re-locks it on the way out of `select`, which was 19% of CPU with 512 tails.
`Stream.DataReady()` (the channel `notify()` closes and replaces) stays for `Add`'s wait.

Boundary rules, so they stay in one place:

- Range validation and clamping live in `internal/storage` (`validateRange`, `checkRange`,
  `ClampRange`) — never in the stream/cache layer.
- Errors are sentinel values per package (`storage.ErrOutOfBounds`, `stream.ErrAllSkipped`, …) and
  are mapped to gRPC codes exactly once, in `server.toStatus`; a recovered panic becomes the same
  `internalError` in the recovery interceptors instead. An error `toStatus` does not know becomes
  `INTERNAL` with only the text `internal error` (`internalError`, whose `Error()` is that text too,
  so wrapping cannot leak the cause); the recovery interceptors log the cause.
- The `Server` depends on local `Topics` and `Stream` interfaces, not on `*topics.Topics` or `*stream.Stream`
  (`serverTopics` in `stratus.go` adapts the former).
- Dedup keys are remembered only through the `wal.AppendHook` that `Storage.Write` passes to
  `AppendBatchWithHook`: checked on the WAL writer goroutine after the whole batch is validated, and
  forgotten on `Abort`, so a failed or cancelled `Add` can be retried with the same keys.
  Each WAL record is a 17-byte header (version, dedup key, write time) plus the payload
  (`internal/storage/format.go`); records up to the ID in `WAL_DIR/stratus.format` predate it and
  are bare payloads. `storage.New` restores the keys of records written within `dedup_window`,
  found by binary search on write times, which is exact only because `writeClock` never hands
  out a time earlier than the last stored one (wall clock, monotonic reading dropped).
- `Delete` = `wal.TruncateContext` + `wal.CutOffsetContext`, so removal is exact and the record at
  `end_id` stays as the new first record; `Stream.Del` then removes the deleted IDs from the cache.
- `ReadOffset` stops when `nextID >= start + max_records - 1`, so a `max_records` of 1 sends nothing
  and a reader caught up with the tail gets one record fewer than asked.
- The gRPC server's receive limit is `grpc_max_recv_msg_size` (default 4 MiB, gRPC's own), lower
  than `wal_max_record_size` (8 MB) by default, so `Add` rejects records from just under 4 MiB.
  Clients have their own 4 MiB default: `stratusv1.WithMaxRecvMsgSize` and `stratuscli
  --max_recv_msg_size` raise it, and both refuse zero or less. Readers need the server's limit
  + 10 bytes: a record comes back with its ID (up to 10-byte varint) where the `Add` had its dedup
  key (never 0, so at least 1 byte), plus 1 byte when its length prefix crosses a boundary.

`api/grpc/` is generated by buf from `proto/stratus/v1/stratus.proto` — edit the proto and run
`task buf-gen`, never the generated files. `pkg/stratusv1` is the hand-written Go client: it has its
own DTOs (`dto.go`) so callers never import the protobuf package, which means a proto change usually
needs a matching DTO/conversion change there.

`cmd/cli` is a cobra CLI (one command per RPC) plus a bubbletea TUI (`--tui`) in `cmd/cli/tui`.

`cmd/loadcmp` is a development tool, not shipped: it starts two server binaries in turn under the same
load and prints Go benchmark lines for `benchstat -col /build`. Use it for changes to the stream, the
tails or gRPC settings, where a Go benchmark cannot show whether a difference matters on a running
server. It calls the generated stubs, not `stratusv1`, because it counts messages; its flow-control
windows must stay equal to those `stratusv1.Dial` sets. CPU time and peak RSS come from the exited
process, so they include startup and the preload.

`ReadOffset` reads through `Stream.GetBatch`, which bounds each message: at most
`max_batch_read_size` records (`storage.ClampBatch`) and `max_read_bytes` of encoded size, always
at least one record. The budget counts each record as its payload plus `recordOverhead` (20 bytes,
an upper bound on protobuf's per-record cost). The 32,000 default keeps messages under 32 KiB, so
gRPC encodes them into 32 KB pooled buffers: larger messages take 1 MB buffers, one per lagging
tail, which was 3.4 GiB RSS with 2048 tails. Before the limits, a tail far behind got its whole
backlog in one message and failed past the client's 4 MiB receive limit. `ReadRange` uses
`Get`, which has neither limit but goes through `storage.ClampReadRange`: both IDs must be non-zero
(`ErrZeroRangeBound`), and a range that still holds more than `max_range_records` (default 128)
once clamped to the stream is refused with `ErrTooLongRangeToRead`, both `INVALID_ARGUMENT`, before
any record is read. It is refused, not cut short, so one `ReadRange` never holds more than that many
records, wherever they are read from.

`FindByTime` returns the records written from `start` to `end` (both included), one page per call.
`storage.FindTimeRange` turns the times into the first and last ID with the binary search `restoreKeys`
also uses (`firstWrittenSince`); the page token (`timeToken` in `cmd/app/server/server.go`) carries
the next and last ID, the times and the topic, so later pages do not search. `storage.ReadTimed` reads
from the WAL, since cached records hold no write time, and returns `ErrOutOfBounds` rather than leave out a
record deleted after the first page began. A page is bounded by `max_range_records` and `max_read_bytes`.

Consumer groups: `groups.Groups` holds the groups of one topic. It knows the stream only as a function
that returns the first and last ID (`Stream.ReadableRange`), and reads no records. A member is an open
`ReadGroup`; `Member.Next` gives it a range of IDs and `groupReader` in `cmd/app/server/group.go` reads them.
Each record goes to one member, the lowest free ID first, and is acked by ID. No goroutine runs in the
background: `group.update` applies passed deadlines and removed records at the start of every operation whose
result depends on them, and waiting members set a timer to the earliest deadline. Locks are taken in the order `Groups.mu`,
`group.fileMu`, `group.mu`.

- An ack returns once `groups/<hex of name>` in the topic's directory is synced; acks that wait for another's
  write share the next one, and after a failed write the next ack writes again. Held records and nack delays are not stored.
- Every call that changes a group (`Join`, `Ack`, `Nack`, `SetPosition`, `Delete`) checks its context once it holds
  the locks: a cancelled one changes nothing. A change that has begun is finished, whatever the caller does.
- `Groups.Load` fails startup on a damaged file, one that is no group's, or a position past the end of the WAL.
- `ReadGroup` calls `Stream.Watch` before its first `Next`, so no record is missed, and gives back what one
  message has no room for before it sends, as a send may block.
- A `Delete` removes records from the WAL before the stream's first ID moves, so a read may come back short.
  `groupReader.read` then waits to be woken and reads again, and after `ack_timeout` ends with `ABORTED`; it never
  skips a record that is still there. `Stream.Del` wakes the tails also when it fails after removing some records.

## Conventions

- Go functions returning three or more values use named return values.
- Tests use `testify/suite` with table-driven cases and `actual`/`expected` naming.
- Durations cross the API as `google.protobuf.Duration` (`durationpb`) and `time.Duration` in the
  client DTOs — never a bare nanosecond integer.
- Every binary in `cmd/` takes its settings from a tagged struct resolved by `go-configlib` (flag, then
  uppercased env var, then default). `stratuscli`'s subcommands do so through `bindOptions`, which reads
  two tags go-configlib lacks, `short` and `required`, and ignores environment variables; IDs are string fields, as it has no `uint64`.
- Dependencies are constructor options (`storage.WithWAL`, `stream.WithCache`, …), validated in `New`.
- `golangci-lint` runs with `--fix` and enables `funlen`, `gocyclo`, `dupl`, `lll`, `gosec` among
  others — keep functions under 100 lines and lines under 150 chars.
