# Stratus

[![CI](https://github.com/barnowlsnest/stratus/actions/workflows/docker.yml/badge.svg)](https://github.com/barnowlsnest/stratus/actions/workflows/docker.yml)
[![Go Reference](https://pkg.go.dev/badge/github.com/barnowlsnest/stratus.svg)](https://pkg.go.dev/github.com/barnowlsnest/stratus)
[![Go](https://img.shields.io/badge/go-1.27-00ADD8?logo=go&logoColor=white)](go.mod)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

**An append-only record stream served over gRPC, persisted in a write-ahead log.**

Records are appended with a client-supplied dedup key, assigned a monotonic ID (the WAL LSN),
and read back by ID — either as a bounded range or as a live tail that blocks until new records
arrive. A cache of the newest records in front of the WAL serves recent reads without touching the
filesystem.

<img src="assets/architecture.svg" alt="Stratus architecture: clients call the stratus process over gRPC; inside it, cmd/app/server with its recovery and auth interceptors, internal/topics, and one set per topic of internal/stream, internal/storage with internal/dedup, and go-wallib writing segments to the topic's directory in WAL_DIR; internal/recovery, used by the server, stream and storage, turns a recovered panic into an error and its stack" width="720">

## Install

The server and CLI ship as container images on GHCR, tagged by release:

```sh
docker pull ghcr.io/barnowlsnest/stratus:<release>     # server
docker pull ghcr.io/barnowlsnest/stratuscli:<release>  # CLI
```

Each release also carries prebuilt `stratuscli` binaries for `linux-amd64`, `linux-arm64` and
`darwin-arm64` — grab one from the [releases page](https://github.com/barnowlsnest/stratus/releases).
With a Go toolchain, `go install github.com/barnowlsnest/stratus/cmd/cli@latest` works too, though
it names the binary `cli`; rename it if you want `stratuscli` on your `PATH`.

To talk to a server from your own Go code, take the client package only:

```sh
go get github.com/barnowlsnest/stratus
```

## Quick start

`wal_dir` is the only required setting. Run the server, then point the CLI at it:

```sh
mkdir -p /tmp/stratus-wal
WAL_DIR=/tmp/stratus-wal stratus          # or: task docker-run

stratuscli add -k 1 -d hello              # append one record
stratuscli get                            # read the whole stream
stratuscli info                           # range and record counts
stratuscli --tui                          # full-screen console
```

That runs unauthenticated and in plaintext on loopback — see [Security](#security) before exposing
it anywhere else.

## Concepts

- **Record ID** — the LSN the WAL assigns on append. IDs are monotonic and start at 1; `0` is
  never a valid record ID and is used as a "not set" sentinel in requests.
- **Dedup key** — a non-zero, client-generated `uint64`. A key seen again within the dedup window
  (`dedup_window`, default `1m`) causes the record to be dropped and counted as a duplicate.
  Each record is stored with its key and write time, and on startup the keys of the records
  written within `dedup_window` are loaded again, so a retry across a restart is still a
  duplicate. Stored write times never go back: while the clock is behind, records keep the last
  stored time, also across a restart. Limits: keys of records removed by `Delete` are not
  remembered after a restart; keys of records written while the clock was behind can expire
  early by up to the size of that rollback; and a clock that jumps forward across a restart makes
  keys expire early by the size of the jump.
  The first start on a WAL written by an older version writes a `stratus.format` file in
  `wal_dir`. Records already in the WAL are read as before but have no stored key. A WAL written
  by this version can't be read correctly by an older one.
- **Stream range** — the inclusive `[start, end]` window of IDs that can be read: from the WAL's
  first ID to the last ID the cache has received. `Delete` moves `start` forward; `Add` moves `end`
  forward.
- **Consumer group** — an optional way to read a topic: the server remembers what the group has
  processed and shares the records among its consumers. See [Consumer groups](#consumer-groups).

## How it works

`Add` writes straight through to the WAL. A follower on the WAL then puts each new record into the
cache and wakes any `ReadOffset` tails waiting for more; `Add` returns once its records are in
the cache. It caches every record already waiting (up to `subscriber_buffer`) before it wakes the
tails, so each tail sends them as one message instead of one message per record. Reads never go past the last record the cache has received, so a fresh record is always
served from the cache. At the first record not in the cache, the rest of the range is read from the WAL in one
pass, without caching it.

The cache is a ring: it holds the newest `cache_size` records, and each new one replaces the oldest.
Reads never change what it holds and share its lock, so a reader far behind can neither push out the
records the tails read nor make the tails wait.

<img src="assets/internals.svg" alt="Record flow with two topics, the default one and orders, each with its own cache, WAL and record IDs: an Add goes through its topic's entry in internal/topics and the dedup check to that topic's WAL, and returns once a follower has fed its records into the topic's cache; the follower fires notify(), which wakes only that topic's ReadOffset tails, so an Add to the default topic leaves the tail on orders waiting; ReadRange is served from the topic's cache, and from the first miss the rest of the range is read from its WAL in one pass; ReconcileCache clears the topic's cache and reloads the newest cache_size records from its WAL" width="720">

## Performance

CPU and memory depend on record size, batch size, how many tails are open and how much of the
reading stays inside the cache. Writes are bound by fsync, so the disk matters most for them.

### Sizing one server

RAM is mostly made of four parts:

- **Cache:** `cache_size` × record size.
- **Dedup keys:** every record's key is kept for `dedup_window` (default 1 min), so the key set
  grows with the write rate.
- **Follower queue:** up to `subscriber_buffer` (default 1024) waiting records, each with a copy of
  its payload. Keep it at or below `cache_size`: a larger batch of waiting records replaces its own
  first records before the tails read them, so the tails read those from the WAL.
- **Lagging tails:** each tail that is behind its reader holds one encoded message in gRPC's send
  buffers: 32 KB at the default `max_read_bytes`, 1 MB above it (see
  [Tail message size](#tail-message-size)).

Each `Add` in progress also holds its request twice, once as received and once as encoded WAL
records: about twice `grpc_max_recv_msg_size` per concurrent `Add` at worst. The number of
concurrent `Add` calls is not limited.

Go's garbage collector can roughly double the live heap. Set `GOMEMLIMIT` to about 80% of the
memory you give the server.

### Limits

- **Single node.** One stream, one WAL and one server, with no replication, failover or sharding.
- **Record and response size.** `grpc_max_recv_msg_size` (default 4 MiB) caps a whole `Add`, all its
  records together, and is checked before `wal_max_record_size`. The largest record that can be
  written is the smaller of the two, less a few bytes of protobuf framing and the 17-byte record
  header.
- **Readers need 10 bytes more than the server's limit.** A read returns a record with its ID where
  the `Add` carried its dedup key. The ID can take up to 9 more bytes: IDs can be as large as
  2⁶⁴−1, which takes 10 bytes, and a dedup key is never 0, so it takes at least 1. The record's length
  prefix can take 1 more byte when the larger record crosses a size boundary. A reader whose receive
  limit equals the server's fails with `RESOURCE_EXHAUSTED` on a record written at the limit: every
  `ReadRange` that holds it fails, and a `ReadOffset` tail stops on that record and never gets past
  it. Set every reader to at least `grpc_max_recv_msg_size` + 10 bytes: Go clients with
  `stratusv1.WithMaxRecvMsgSize`, `stratuscli` with `--max_recv_msg_size`; clients in other languages
  set their gRPC receive limit themselves. The defaults leave no margin: a default client (4 MiB) can
  fail on a record a default server (4 MiB) accepted.
- **The +10 covers one record per `ReadOffset` message.** A record near the limit travels alone on `ReadOffset`; `ReadRange` may include other records in the same response, so it needs room for all of them together, up to `max_range_records`, each with its own framing: 64 records of 64 KiB fail on a default client with `RESOURCE_EXHAUSTED`.
- **`FindByTime` needs 512 bytes more, not 10:** its response also carries the write time and the next
  page's token.
- **The margin is against the limit a record was written under.** Lowering `grpc_max_recv_msg_size`
  later does not shrink records already stored, and readers set for the new limit fail on them.
- **`ReadRange` reads at most `max_range_records`** (default 128) records; a longer range is
  refused with `INVALID_ARGUMENT` before any record is read. Read longer ranges in steps, or with
  `ReadOffset`.
- **Writes are fsynced before `Add` returns.** Group commits hold up to `wal_batch_size` requests,
  so a client doing single-record `Add` calls is bound by fsync latency. Batch records.
- **`Add` returns once its records are in the cache**, so they are readable as soon as it returns.
- **Reads outside the cache go to the WAL.** A WAL reader starts near the requested ID through the
  WAL's in-memory segment index, so a read that misses the cache reads from disk instead of memory
  but does not scan the whole segment. Size `cache_size` to cover how far behind readers and tails
  can fall.
- **Startup reads the newest `cache_size` records** of the WAL to warm the cache; with a
  `cache_size` of 0 it reads the whole WAL. A load that takes longer than `start_timeout` fails the
  start, so raise it for a large cache or a slow disk.
- **`ReadOffset`** sends at most `max_records` − 1 records per request, and its timeout must be
  between 61 ms and 24 h.
- **`Delete` cannot empty the stream:** the record at `end_id` stays.
- **`ReadOffset` messages are bounded:** each carries at most `max_batch_read_size` records and
  stops before the record that would take its encoded size past `max_read_bytes`, so a tail far
  behind catches up in steps. A single record larger than `max_read_bytes` is still sent, on its
  own. See [Tail message size](#tail-message-size) for the default.

### Scaling

Client side, which gives the biggest gains:

1. **Batch records in each `Add`.** Each call pays one fsync, so more records per call means more
   records per second.
2. **Share connections.** Run many `ReadOffset` streams over a few connections per client process.
   One connection per stream costs the server noticeably more CPU per record. A client not built
   with `stratusv1.Dial` should raise its flow-control windows (see below), which recovers most of
   that cost when it does open one connection per stream.
3. **Keep reads inside the cache.** Raise `cache_size` instead of reading old ranges.

Server side:

- **More cores help reads and tail fan-out.** Writes all go through one WAL writer and fsync, so
  extra cores don't raise single-record write throughput; batching does.
- **Separate streams on one server** are [topics](#topics). Each has its own WAL and fsync, so
  writes spread over many topics are not batched together.
- **To go beyond one server**, run one stratus server per partition and route keys to them on the
  client side. There are no built-in replicas.

An index inside each WAL segment, for reads outside the cache, would raise these ceilings.

### Comparing two builds

`task load-compare` measures what a change does to a running server. It builds the server from the
working tree (`head`) and from `BASE` (`base`), and puts the same load on both. A default run takes
about 3 minutes:

```sh
task load-compare                             # against origin/main
task load-compare BASE=main -- --runs 4       # against another ref, with other loadcmp flags
benchstat -col /build dist/load/results.txt   # go install golang.org/x/perf/cmd/benchstat@latest
```

| Scenario  | Load                                                                                         |
|-----------|----------------------------------------------------------------------------------------------|
| `Live`    | 512 caught-up `ReadOffset` tails, while one writer adds 64 records of 100 bytes every 10 ms   |
| `CatchUp` | 512 tails that each read the newest 3,000 records 30 times, from a cache of the default size  |

Each result has the wall time, the server's CPU time and peak RSS from its start to its exit, and the
number of messages the tails received. `Live` also has the time from just before an `Add` to a tail
receiving its records (`p50-us`, `p99-us`), which includes the fsync. A missing or out-of-order
record fails the run.

`loadcmp` takes its settings like the server, from flags or uppercased environment variables: `runs`
(default 6), `tails` (512), `adds` (1000 batches in `Live`) and `rounds` (30 reads per tail in
`CatchUp`).

Every run starts a new server with an empty temporary WAL, and the two builds take turns going first.
Server settings in the environment, such as `CACHE_SIZE`, apply to both builds, except the address,
WAL directory, log level, auth, TLS and pprof, which the tool sets itself. With a `CACHE_SIZE` below
3,000, `CatchUp` also reads from the WAL, so do not compare it with a default run. The clients run on the
same machine and compete with the server for CPU, so compare the two builds with each other and do
not read the numbers as what a server can handle.

### Tail message size

`max_read_bytes` caps the encoded size of each `ReadOffset` message, counting every record as its
payload plus 20 bytes of protobuf overhead. Keep the default of 32,000.

gRPC encodes each outgoing message into a buffer from a pool of fixed sizes: 256 B, 4 KB, 16 KB,
32 KB and then 1 MB. A message up to 32 KiB gets a 32 KB buffer; anything larger, even slightly,
gets a 1 MB one. A tail that keeps up sends small messages and returns its buffer at once, but a tail
that is behind its reader holds a full message until the reader takes it. With many slow readers at
the same time, that is one buffer per tail, so a budget above 32 KiB multiplies tail memory by about 30.

Larger messages buy little in return: a tail sends the same records in fewer `Send` calls, which
saves a small share of CPU and throughput, and latency is no better. The cost of the default falls
on streams of large records, where tails lose batching: a record over about 16 KB goes in a message
of its own.

Raise `max_read_bytes` only when tails rarely fall behind and records are large; keep it under the
clients' gRPC receive limit (4 MiB by default).

## API

The service is `stratus.v1.StreamService`, defined in [`proto/stratus/v1/stratus.proto`](proto/stratus/v1/stratus.proto).

| RPC              | Kind          | Purpose                                                         |
|------------------|---------------|-----------------------------------------------------------------|
| `Add`            | unary         | Append a batch of records.                                      |
| `ReadRange`      | unary         | Read the inclusive ID range `[start_id, end_id]`, up to `max_range_records` records. |
| `FindByTime`     | unary         | Read the records written in a time range, one page per call.    |
| `ReadOffset`     | server stream | Read up to `max_records` from `start_id`, tailing for new ones. |
| `Delete`         | unary         | Drop records before `end_id`; the record at `end_id` stays.     |
| `ReconcileCache` | unary         | Rebuild the in-memory cache from the WAL.                       |
| `GetStreamInfo`  | unary         | Report the current range, record counts and `ReadRange` limit.  |
| `ListTopics`     | unary         | List the names of all topics.                                   |
| `ReadGroup`      | server stream | Join a consumer group and receive its records.                  |
| `AckGroup`       | unary         | Mark records of a group as processed.                           |
| `NackGroup`      | unary         | Give records back to a group, to be delivered again.            |
| `ListGroups`     | unary         | Report the position, lag and members of a topic's groups.       |
| `SetGroupPosition` | unary       | Choose the next record a group gets.                            |
| `DeleteGroup`    | unary         | Delete a group.                                                 |

### Topics

A topic is a separate stream in the same server, with its own WAL, record IDs (from 1), dedup keys,
cache, tails and `Delete`. Every request has a `topic`; an empty one, as clients from before topics
send, is the default stream in `wal_dir`.

- **Creating:** the first `Add` to a topic creates it. An `Add` whose records are invalid creates
  nothing. If the topic's directory or WAL cannot be made, that `Add` fails with `INTERNAL`, leaves
  no directory behind, and the next `Add` tries again.
- **Unknown topic:** every other RPC returns `NOT_FOUND` and creates nothing.
- **Names** are at most 127 bytes; a longer one is `INVALID_ARGUMENT`.
- **Limit:** `max_topics` (default 64) caps the topics besides the default one. An `Add` that would
  create one more is `RESOURCE_EXHAUSTED`. `0` turns named topics off.
- **On disk** a topic is `wal_dir/topics/<hex of its name>`. All of them are opened at startup, which
  fails if a directory there is not the lower-case hex of a name, or if there are more than
  `max_topics`. Files there are ignored. To delete a topic, stop the server and remove its directory.
  A topic may be kept on [another disk](#topics-on-other-disks).
- **Failure:** a topic whose live feed or WAL fails shuts the whole server down, as the default
  stream does.
- **Cost:** each topic holds up to `cache_size` records in memory, its own open files and its own
  goroutines.

In the Go client pass `stratusv1.WithTopic("orders")` to any call but `ListTopics`; in the CLI, `--topic orders`; in
the TUI, press `t` and choose or type the name. `ListTopics` returns all names, sorted, with the
default stream as an empty one.

#### Topics on other disks

To keep a topic on another disk, make `wal_dir/topics/<hex of its name>` a symbolic link to a directory
there, while the server is stopped; it opens the topic through the link at startup. An `Add` always
creates a topic in `wal_dir/topics`, on `wal_dir`'s disk. To move a topic, stop the server, move its
directory to the other disk, link it and start again:

```sh
mv "$WAL_DIR/topics/6f7264657273" /mnt/fast/stratus/orders   # the topic "orders"
ln -s /mnt/fast/stratus/orders "$WAL_DIR/topics/6f7264657273"
```

- **One directory per topic:** startup fails with `topics: two topics in one directory` if a link
  leads to `wal_dir`, to another topic's directory, or to the same directory as another link. One WAL
  opened under two names would give out the same IDs twice and lose records at the next restart.
  Nothing stops two servers from opening one directory, so never share a topic's directory between them.
- **Link to a directory on the disk, not to its mount point.** If the disk is not mounted, the link's
  target is then missing; a disk mounted straight at `topics/<hex>` leaves an empty directory instead,
  and the topic would start empty on the wrong disk.
- **Remote disks:** only block storage mounted as a local file system, such as iSCSI or a cloud
  block volume. The WAL relies on fsync of files and directories and on atomic rename, which network
  file systems (NFS, SMB, FUSE mounts of object storage) do not all guarantee. The server does not
  check the file system, so on one of those a power loss can lose records it confirmed.
- **Missing at startup:** a link whose target is missing fails startup, naming the link. The server
  neither leaves the topic out nor makes it again empty. To start without the topic, remove the link;
  its records stay on the other disk.
- **Failing while running:** as for any topic, a WAL error that breaks it shuts the whole server down
  and the process exits non-zero. If the disk is still missing, the next start fails as above.
- **Slow:** each topic has its own WAL writer and fsync, so a slow disk slows the `Add`s, and the reads
  that miss the cache, of the topics on it only. Creating a topic touches only `wal_dir`'s disk, so
  lookups of other topics never wait for a slow one. At startup, opening a topic waits for its disk
  without a limit; then all topics load their caches at the same time. Each gets at least
  `start_timeout` (default 30 seconds), and one that takes longer than its limit fails startup.

### Add

Takes `repeated InputRecord records`, each with a non-zero `dedup_key` and non-empty `raw_data`.
Returns `added_records` (the IDs assigned to records that were written), `stream_records` (the
stream's range after the write), and `duplicate_records` (how many were dropped by the dedup
window). `Add` returns once its records are in the cache, so they can be read as soon as it
returns. If the caller's deadline expires or the server stops while `Add` waits for that, it still
returns the normal result: the records are already in the WAL.

An empty batch is `INVALID_ARGUMENT`. A batch where *every* record is a duplicate is
`ALREADY_EXISTS` — no partial result is returned. A batch that is partially duplicate succeeds,
and `added_records` covers only the records that made it in.

### ReadRange

Reads `[start_id, end_id]` inclusive. Both IDs must be non-zero: a `0` start or end, including an
empty request, is `INVALID_ARGUMENT`.

The range is clamped to the stream's window: a range that overlaps the window is trimmed to it,
while a range entirely outside it is `OUT_OF_RANGE`. A range that still holds more than
`max_range_records` (default 128) records once trimmed is `INVALID_ARGUMENT`, refused before any
record is read rather than cut short. Records are served from the cache, and from the first
miss the rest of the range is read from the WAL in one pass without caching it.

`timeout` bounds the read on the server side; when unset or non-positive, the read is bounded
only by the caller's context.

### FindByTime

Returns the records written from `start` to `end`, both included, in ID order, each with its `id`,
`written_at` and `raw_data`. `start` is required. With `end` unset or zero it returns every record
since `start`, up to the newest one readable at the first call; it does not wait for new records.
No records in the range is an empty response, not an error.

- **Pages:** a page holds at most `max_range_records` records and `max_read_bytes` encoded bytes, but
  always at least one record. While `next_token` is not empty, send it as `token` with the same
  `start`, `end` and `topic` to get the next page. The first call fixes the last record, so records
  added between pages are not returned.
- **Token:** opaque; it stays valid across a restart. One that cannot be decoded, or was made for
  another `start`, `end` or `topic`, is `INVALID_ARGUMENT`, as is one changed to lead to records
  outside the range, or an `end` before `start`.
- **Deleted between pages:** if the record the next page starts from was deleted, the call is
  `OUT_OF_RANGE`; search again from the start.
- **The time** is the server's, taken when it writes the record. All new records of one `Add` share
  it, and it never goes back within a topic: while the server's clock is behind, records keep the last
  time written. Records from before the server stored write times are never returned.
- **Cost:** the first call finds the range with a binary search, reading about 20 records for each end
  in a stream of a million. Records always come from the WAL, not the cache.

### ReadOffset

Streams `ReadResponse` messages starting at `start_id` until `max_records` have been sent or the
timeout expires. Unlike `ReadRange`, it does not end at the current tail: when it catches up it
blocks until `Add` produces more records, then keeps sending. Records already deleted from under
the reader (`start_id` below the stream's first ID) end the stream with `OUT_OF_RANGE`.

The stream stops once its next ID reaches `start_id + max_records - 1`, so every request sends at most `max_records - 1` records; a `max_records` of `1` sends nothing. If it catches up with the current tail before reaching that limit, it waits for new records until the timeout or limit. To receive exactly `n` while tailing, ask for `n + 1` and stop after `n`.

`max_records` must be non-zero (`INVALID_ARGUMENT` otherwise). `timeout` is clamped to a floor of
61ms and must not exceed 24h. Timeout expiry is a normal end of stream, not an error.

### Delete

Removes every record before `end_id` and evicts them from the cache. The record at `end_id` stays
and becomes the stream's first record, so `Delete` cannot empty a stream. Returns `deleted_records`
and the remaining `stream_records`. An `end_id` of `0`, or one outside the current stream range, is
`OUT_OF_RANGE`. An `end_id` equal to the current first ID removes nothing and reports
`deleted_records` as `0-0`.

For example, on a stream of `1-20`, an `end_id` of `3` returns `deleted_records` `1-2` and
`stream_records` `3-20`.

Deletion truncates the WAL to `end_id` and then cuts it at that offset, so removal is exact rather
than segment-granular: `deleted_records` is the range that is really gone.

### ReconcileCache

Clears the cache and reloads it from the WAL over the stream's current range, then returns that
range. The reload
reads only the newest `cache_size` records of the range (the whole range when `cache_size` is 0),
in one pass. The startup preload works the same way.

### GetStreamInfo

Returns the stream `range`, `cached_records` (records currently in the cache), `fs_records`
(records in the WAL) and `max_range_records` (the most records one `ReadRange` returns).

### Consumer groups

A consumer group is a name under which one or more consumers read a topic together. The server gives
each record to one of them and keeps on disk what they have acknowledged, so the group continues where
it was after a consumer or the server restarts. Groups are optional: every other RPC works as before,
and a topic can be read both ways at once.

For example, a shop adds its orders to the topic `orders`. The shipping service runs two consumers in
the group `shipping`, which share the orders. The billing service reads the same topic with its own
group, `billing`, so it gets every order too. When one shipping consumer crashes, the other gets the
orders it had not acknowledged:

<img src="assets/groups.svg" alt="Animation of the topic orders read by two groups, shipping with consumers A and B and billing with consumer C, each with max_unacked 3: orders 1 to 6 are added; A gets 1 to 3, B gets 4 to 6 and C gets 1 to 3; B acks 4 to 6, but the position of shipping stays at 0 because 1 to 3 are not acked; A crashes and 1 to 3 go back to the group; B gets them, possibly for a second processing, and acks them, and the position jumps to 6; C meanwhile gets and acks all six with a position of its own; a record added to the topic logs reaches no consumer of orders" width="720">

| You want to                                                  | Use                                   |
|--------------------------------------------------------------|---------------------------------------|
| show every record to every reader, or keep the position yourself | `ReadOffset`                      |
| read a known range or time                                   | `ReadRange`, `FindByTime`             |
| have the server remember what was processed                  | a group with one consumer             |
| share the work among several consumers                       | a group with several consumers        |
| have several services each process every record              | one group per service                 |

**Reading.** `ReadGroup` joins the group for as long as the call is open, and creates the group if
there is none. `start_id` is where a new group starts, `0` being the first record; it is ignored for an
existing group. `max_unacked` is the most records this consumer holds at once, and `ack_timeout` how
long it may hold one, counted from when the server hands it out, so it includes the wait behind records
received with it; both are required. After processing a record, send its ID with `AckGroup`, which
returns once that is stored. If the call is cancelled or times out, the record may or may not be
acknowledged. Acknowledging a record again changes nothing, so a failed call can be
repeated.

**How records are shared.** A record goes to whichever consumer has room, the lowest ID first. Records
are not assigned to consumers in advance, so a slow consumer does not hold up the others, and consumers
can join and leave at any time. All that a group's consumers hold counts towards `max_group_unacked`
(default 512): one consumer that asks for 512 can take all of it and leave nothing for the others, so
give each a share.

**Delivered again.** A record goes back to the group and to the next consumer with room when:

- the stream of the consumer that holds it ends;
- the consumer holds it longer than `ack_timeout`. Its stream then ends with `ABORTED`, and everything it
  holds goes back;
- the consumer sends `NackGroup`, with an optional `delay` of up to 24h. The delay is not stored: after a
  restart the record is delivered at once.

<img src="assets/group-record.svg" alt="States of one record in one group: waiting becomes held when it is delivered to a consumer; held becomes acked with AckGroup, waiting again when the consumer's stream ends, its ack_timeout passes, it sends NackGroup or the server restarts, and delayed with a NackGroup that has a delay; delayed becomes waiting when the delay is over or the server restarts; a late AckGroup of a waiting or delayed record still counts; Delete removes a waiting, held or delayed record; SetGroupPosition can make acked records waiting again" width="720">

**Duplicates.** Delivery is at least once. A consumer may process a record and fail before its
acknowledgement is stored, and the record then comes again, so processing one twice must do no harm.
There is no limit on how often a record is delivered: one that always fails comes back until it is
acknowledged. Copy it elsewhere and acknowledge it to get past it.

**Order.**

| Group                          | Order                                                                  |
|--------------------------------|------------------------------------------------------------------------|
| one consumer, `max_unacked` 1  | by ID, unless a record is given back with a delay                      |
| one consumer, `max_unacked` over 1 | by ID, but a record delivered again comes after later ones         |
| several consumers              | none: they process records at the same time                            |

To share the work and still keep the order of records with the same key, use several topics: choose the
topic by a hash of the key when adding, and read each with a group of one consumer.

**Records removed by `Delete`.** A group never holds back a `Delete`. If records it had not acknowledged
are removed, it continues with the first one left, the server logs a warning, and `ListGroups` counts them
in `removed_records`. While a `Delete` runs, a consumer whose records it is removing waits for it, up to
its `ack_timeout`.

**Managing groups.** `ListGroups` returns, for each group of a topic:

| Field             | Meaning                                                                             |
|-------------------|-------------------------------------------------------------------------------------|
| `position`        | the last ID the group is done with, all before it included                          |
| `lag`             | records after `position` not acknowledged, those held included                      |
| `held`, `delayed` | records with consumers, and records waiting out the delay of a nack                 |
| `acked_ahead`     | acknowledged records after `position`, which waits for an earlier one               |
| `members`         | consumers connected now                                                             |
| `removed_records` | records removed before the group acknowledged them                                  |

`SetGroupPosition` sets the next record the group gets, back to read records again or forward to skip
some; `DeleteGroup` deletes it. Both are refused with `FAILED_PRECONDITION` while the group has consumers.

**Limits and storage.**

- A group belongs to one topic; the same name on two topics is two groups. No group RPC creates a topic.
- A name is 1 to 127 bytes. `max_groups` (default 16) caps the groups of each topic; `0` turns groups off.
- At `max_group_unacked`, only the record right after `position` is still delivered, so a group whose
  oldest record is stuck waits for that one.
- Each group is one file, `groups/<hex of its name>` in the topic's directory, replaced and fsynced for
  every acknowledgement; those that arrive together share a write. Acknowledge several records in one
  call for speed.
- Startup fails, naming the file, if one of them is damaged, does not belong there, or is past the end of
  its topic, and if there are more than `max_groups`.
- When the server shuts down, `ReadGroup` ends with `UNAVAILABLE`. Acknowledgements in progress finish,
  new ones are refused, and what was not acknowledged is delivered again after the restart.

### Status codes

| Code                             | Cause                                                                        |
|----------------------------------|------------------------------------------------------------------------------|
| `NOT_FOUND`                      | a topic that does not exist, on any RPC but `Add`, or a group that does not exist |
| `INVALID_ARGUMENT`               | topic name over 127 bytes, empty batch, empty record or dedup key, a record over `wal_max_record_size`, `max_records` of 0, timeout over 24h, `ReadRange` with a `0` start or end ID or more than `max_range_records` records, `FindByTime` without a valid `start`, with an `end` before it, or with a token of another request, a group name that is empty or over 127 bytes, `ReadGroup` without `max_unacked` or `ack_timeout`, `AckGroup` or `NackGroup` without IDs, a `delay` below 0 or over 24h |
| `OUT_OF_RANGE`                   | requested range lies outside the stream window, or the next `FindByTime` page starts at a deleted record, or, on a group RPC, an ID to ack or nack is `0` or past the last record, or `next_id`, or the `start_id` of a new group, is outside the topic |
| `FAILED_PRECONDITION`            | `SetGroupPosition` or `DeleteGroup` on a group with members                  |
| `ABORTED`                        | a member of a group held a record longer than its `ack_timeout`              |
| `ALREADY_EXISTS`                 | every record in the batch was a duplicate                                    |
| `RESOURCE_EXHAUSTED`             | an `Add` that would create a topic past `max_topics`, a `ReadGroup` that would create a group past `max_groups`, an acknowledgement of records nobody holds that would take the group past `max_group_unacked`, a request over `grpc_max_recv_msg_size` (default 4 MiB), e.g. an `Add` of a 4 MiB record, or a response over the client's receive limit, e.g. a large `ReadRange` to a default client |
| `UNAVAILABLE`                    | the server is shutting down (open tails and group reads end with it), its live feed of new records failed, or its WAL is broken and refuses writes (`Add`, `Delete`) until the restart; retry later or on another server |
| `DEADLINE_EXCEEDED` / `CANCELED` | context expired or cancelled                                                 |
| `INTERNAL`                       | anything else (WAL failures, a panic); the message is always `internal error`, and the cause is in the server log |

### Panics

A panic in an RPC handler fails only that RPC, with `INTERNAL`: other RPCs and open tails keep
running. The server logs it at `ERROR` with the method, the panic value and the stack trace.

A panic outside a request (in the loop that caches new records, the WAL follower that feeds it, or
the dedup check on the WAL writer) is logged with its stack too. The server then shuts down as on
a signal, so tails end with `UNAVAILABLE` and the WAL is closed, and it exits with code 1 for a
supervisor to restart it. After a panic in the dedup check, nothing more is written until the
restart: the batch that hit it, and any batch already waiting behind it, is not written and its
`Add` fails with `INTERNAL`; an `Add` that arrives once the live feed has stopped gets
`UNAVAILABLE`. The restart rebuilds the dedup keys from the WAL, so those batches can be sent again.

### Failed gRPC port

If the gRPC port stops accepting connections, the server shuts down in the same way: tails end with
`UNAVAILABLE`, the WAL is closed, and it exits with code 1 for a supervisor to restart it.

### Broken WAL

When the WAL cannot roll back a failed append (for example, a new segment file it can neither keep
nor remove), it is broken: it refuses every append, truncate and cut until it is reopened. The
server logs it at `ERROR` and then shuts down as after a panic outside a request: tails end with
`UNAVAILABLE`, the WAL is closed, and it exits with code 1 for a supervisor to restart it. The
`Add` or `Delete` that hit it fails with `UNAVAILABLE`, and so does every `Add` and `Delete` until
the server stops. A failed append on a broken WAL may still have left its records in the log: the
restart's WAL recovery decides what the log holds and rebuilds the dedup keys from it, so a batch
retried after the restart is a duplicate if it did reach the log, and is written if it did not.

## Go client

`pkg/stratusv1` wraps the generated stubs with its own DTOs, so callers do not depend on the
protobuf package.

```go
tlsOpt, err := stratusv1.WithTLS("ca.pem") // "" verifies against system roots
if err != nil {
    return err
}

c, err := stratusv1.Dial("stratus.example:8000", tlsOpt, stratusv1.WithToken(os.Getenv("AUTH_TOKEN")))
if err != nil {
    return err
}
defer c.Close()

added, err := c.Add(ctx, []stratusv1.InputRecord{
    {DedupKey: 1, RawData: []byte("hello")},
})

// Bounded read.
records, err := c.ReadRange(ctx, added.AddedRecords.Start, added.AddedRecords.End, 0)

// Everything written in the last hour, page by page; a zero end means "since".
since := time.Now().Add(-time.Hour)
for token := ""; ; {
    page, err := c.FindByTime(ctx, since, time.Time{}, token)
    if err != nil {
        return err
    }
    for _, r := range page.Records {
        fmt.Println(r.ID, r.WrittenAt, string(r.RawData))
    }
    if token = page.NextToken; token == "" {
        break
    }
}

// Live tail: Records is closed when the read ends; Err is then nil after a
// normal end, the server's status (UNAVAILABLE on shutdown, OUT_OF_RANGE, ...)
// otherwise.
tail, err := c.ReadOffset(ctx, 1, 100, 30*time.Second)
if err != nil {
    return err
}
for r := range tail.Records() {
    fmt.Println(r.ID, string(r.RawData))
}
if err := tail.Err(); err != nil {
    return err
}
```

Reading through a [consumer group](#consumer-groups):

```go
ctx, cancel := context.WithCancel(ctx)
defer cancel() // leaves the group

// Join "workers" from the first record and hold up to 32 records. Each must be
// acked within 30s of being handed out, its wait behind the others included.
tail, err := c.ReadGroup(ctx, "workers", 0, 32, 30*time.Second, stratusv1.WithTopic("orders"))
if err != nil {
    return err
}
for r := range tail.Records() {
    ids := []uint64{r.ID}
    if process(r) == nil {
        err = c.AckGroup(ctx, "workers", ids, stratusv1.WithTopic("orders"))
    } else {
        // Again in a minute, perhaps for another consumer.
        err = c.NackGroup(ctx, "workers", ids, time.Minute, stratusv1.WithTopic("orders"))
    }
    if err != nil {
        return err
    }
}
return tail.Err() // ABORTED after an ack timeout, UNAVAILABLE on shutdown: join again
```

`Dial` gives the client ownership of the connection (`Close` shuts it down); `New` wraps a
connection you keep owning (`Close` is then a no-op). Against a loopback server without TLS, use
`stratusv1.WithInsecure()` instead of `WithTLS`.

`Dial` sets gRPC flow-control windows of 1 MiB per stream and 8 MiB per connection, so the server
sends tails fewer, larger writes. A reader that falls behind may buffer up to that much, and fixed
windows turn off gRPC's automatic window sizing. Pass `grpc.WithInitialWindowSize` or
`grpc.WithInitialConnWindowSize` to `Dial` to override them; `New` leaves the connection as you
built it.

The client accepts responses up to gRPC's default 4 MiB. Against a server with a raised
`grpc_max_recv_msg_size`, raise it to at least that size + 10 bytes (see [Limits](#limits)) with
`stratusv1.WithMaxRecvMsgSize(bytes)`, which returns a `Dial` option, or an error
(`ErrInvalidMaxRecvMsgSize`) for zero or less; otherwise a read fails with `RESOURCE_EXHAUSTED` on the
first record over the client's limit.

## Configuration

Settings come from flags or environment variables of the same name (uppercased).

| Name                      | Default     | Meaning                                                                                                                      |
|---------------------------|-------------|------------------------------------------------------------------------------------------------------------------------------|
| `host`                    | `127.0.0.1` | listen host                                                                                                                  |
| `port`                    | `8000`      | listen port                                                                                                                  |
| `wal_dir`                 | —           | WAL segment directory (required)                                                                                             |
| `log_level`               | `info`      | log level                                                                                                                    |
| `dedup_window`            | `1m`        | how long a dedup key is remembered, including across a restart                                                               |
| `shutdown_timeout`        | `30s`       | on SIGINT/SIGTERM, how long open RPCs may run before the server forces a stop; tails and group reads end at once with `UNAVAILABLE` |
| `start_timeout`           | `30s`       | how long startup waits for a topic to load its cache before it fails; raise it for a large `cache_size` or a slow disk       |
| `cache_size`              | `4096`      | how many of the newest records are kept in memory                                                                            |
| `subscriber_buffer`       | `1024`      | records the WAL follower can queue for the cache; keep it at or below `cache_size`                                           |
| `wal_batch_size`          | `16`        | WAL records per fsync batch                                                                                                  |
| `wal_max_segment_size`    | `64MB`      | segment size before rotation                                                                                                 |
| `wal_max_record_size`     | `8MB`       | largest single record the WAL accepts, `INVALID_ARGUMENT` above it; `grpc_max_recv_msg_size` applies first, so at its default `Add` rejects a 4 MiB record with `RESOURCE_EXHAUSTED` |
| `max_batch_read_size`     | `1024`      | most records in one `ReadOffset` or `ReadGroup` message                                                                                     |
| `max_topics`              | `64`        | most topics besides the default one; `0` turns named topics off, a negative value fails startup                              |
| `max_groups`              | `16`        | most consumer groups of each topic; `0` turns them off, a negative value fails startup                                       |
| `max_group_unacked`       | `512`       | most records of one group that are held, delayed or acknowledged ahead of its position, together; below `1` fails startup    |
| `max_range_records`       | `128`       | most records one `ReadRange` or one `FindByTime` page returns; a longer `ReadRange` is `INVALID_ARGUMENT`; `0` or below keeps the default                   |
| `max_read_bytes`          | `32000`     | most encoded bytes in one `ReadOffset` or `ReadGroup` message or `FindByTime` page; see [Tail message size](#tail-message-size)                                  |
| `max_concurrent_streams`  | `4096`      | most simultaneous gRPC streams per connection (e.g. `ReadOffset` tails); `0` or below keeps the default                      |
| `grpc_keepalive_time`     | `2m`        | idle time before the server pings a connection, so NATs and load balancers keep long-lived tails open; `0` keeps the default |
| `grpc_keepalive_timeout`  | `20s`       | how long the server waits for a keepalive ping ack before closing the connection; `0` or below keeps the default             |
| `grpc_keepalive_min_time` | `5s`        | shortest client keepalive ping interval the server accepts (enforcement policy); `0` or below keeps the default              |
| `grpc_max_recv_msg_size`  | `4194304`   | largest request in bytes the server accepts, a whole `Add` batch, `RESOURCE_EXHAUSTED` above it; `0` or below keeps the default; readers need a receive limit of at least this + 10 bytes, see [Limits](#limits) |
| `auth_token`              | —           | bearer token every RPC must carry; env `AUTH_TOKEN` only, no flag; optional                                                  |
| `tls_cert_file`           | —           | PEM certificate; enables TLS together with `tls_key_file`                                                                    |
| `tls_key_file`            | —           | PEM private key; enables TLS together with `tls_cert_file`                                                                   |
| `health_addr`             | —           | HTTP listen address of `/livez` and `/readyz`, e.g. `:8081`; empty disables them; no auth or TLS; see [Health checks](#health-checks) |
| `pprof_addr`              | —           | pprof HTTP listen address, e.g. `127.0.0.1:6060`; empty disables it; no auth or TLS; see [Profiling](#profiling)             |
| `pprof_block_rate`        | `0`         | `runtime.SetBlockProfileRate` value; `0` disables block profiling                                                            |
| `pprof_mutex_fraction`    | `0`         | `runtime.SetMutexProfileFraction` value; `0` disables mutex profiling                                                        |

### Security

Auth and TLS are both opt-in and off by default: a bare `stratus` runs unauthenticated and in
plaintext, on any host. Turn either on for a deployment reachable beyond a network you trust; skip
them when that trust boundary is already handled upstream, e.g. behind a gateway or service mesh
that terminates TLS and auth itself.

**Token auth** — set `AUTH_TOKEN` on the server to require `authorization: Bearer <AUTH_TOKEN>` on
every RPC, streaming ones included:

```sh
AUTH_TOKEN=$(openssl rand -hex 32) WAL_DIR=/var/lib/stratus stratus
```

Clients pass the same value: `stratusv1.WithToken(token)` in Go, or `--auth_token`/`AUTH_TOKEN` on
`stratuscli`. Leave `AUTH_TOKEN` unset and the server logs a warning and accepts every call.

**TLS** — set `tls_cert_file` and `tls_key_file` together to serve over TLS:

```sh
TLS_CERT_FILE=server.crt TLS_KEY_FILE=server.key WAL_DIR=/var/lib/stratus stratus
```

Clients connect with `stratusv1.WithTLS(caFile)` in Go, or `--tls`/`--tls_ca_file` on `stratuscli`.
Leave both unset and it serves plaintext, also with a warning; setting only one is a config error.

### Health checks

Set `health_addr` to serve two HTTP endpoints for Kubernetes probes on a port of their own:

| Endpoint  | `200`                                              | `503`                                               |
|-----------|----------------------------------------------------|-----------------------------------------------------|
| `/livez`  | whenever the process can answer                    | never                                               |
| `/readyz` | once every topic has loaded and the server is serving | while topics load, and from the start of a shutdown |

They skip `AUTH_TOKEN` and TLS, so keep the port inside the cluster: leave it out of any Service or
Ingress that is reachable from outside. The port opens before any WAL does, so a long load does not
fail the liveness probe, and closes last. If it cannot be opened, startup fails; if it stops working
later, the server shuts down and exits non-zero. A failed WAL or live feed needs no probe: the server
exits by itself. A disk that hangs without an error is not detected.

Probe `/readyz` rather than the gRPC port, which accepts TCP connections before the server is ready.

A pod spec with both probes. The WAL must be on a persistent volume: without one its records are lost
with the pod.

```yaml
spec:
  terminationGracePeriodSeconds: 60 # longer than preStop + shutdown_timeout + 10s
  securityContext:
    fsGroup: 65532 # the image's nonroot group, so the server can write to the volume
  volumes:
    - name: wal
      persistentVolumeClaim: { claimName: stratus-wal }
  containers:
    - name: stratus
      image: ghcr.io/barnowlsnest/stratus:<release>
      env:
        - { name: HOST, value: 0.0.0.0 }
        - { name: WAL_DIR, value: /usr/wal }
        - { name: HEALTH_ADDR, value: ":8081" }
      volumeMounts:
        - { name: wal, mountPath: /usr/wal }
      livenessProbe:
        httpGet: { path: /livez, port: 8081 }
      readinessProbe:
        httpGet: { path: /readyz, port: 8081 }
      lifecycle:
        preStop:
          sleep: { seconds: 5 } # lets load balancers drop the pod before tails end
```

### Profiling

pprof is off by default. Set `pprof_addr` to serve the standard `/debug/pprof/` handlers on a
separate plain HTTP listener. It skips `AUTH_TOKEN` and TLS, so bind it only where the network is
trusted. If it cannot listen or fails while running, the server logs the error and keeps streaming.
Block and mutex profiles stay empty until `pprof_block_rate` and `pprof_mutex_fraction` are set.

```sh
PPROF_ADDR=127.0.0.1:6060 PPROF_BLOCK_RATE=10000 PPROF_MUTEX_FRACTION=100 WAL_DIR=/var/lib/stratus stratus
go tool pprof http://127.0.0.1:6060/debug/pprof/profile?seconds=30   # CPU
go tool pprof http://127.0.0.1:6060/debug/pprof/heap                 # memory
go tool pprof http://127.0.0.1:6060/debug/pprof/mutex                # lock contention
```

## Building from source

Building from source needs Go (the version in [`go.mod`](go.mod) — currently 1.27.1),
[Task](https://taskfile.dev), `golangci-lint` v2.14.0 and, for `buf-*`, [buf](https://buf.build).
Only Docker is needed for the container tasks.

```sh
task go-build-app             # runs sanity (fmt, vet, lint, test), then builds ./dist/app/stratus
task go-build-cli             # same, for ./dist/cli/stratuscli
task go-build-cli-dist        # same, cross-built to ./dist/cli/stratuscli-{linux-amd64,linux-arm64,darwin-arm64}
task sanity                   # fmt, vet, lint, test
task load-compare             # load test this tree against origin/main; see "Comparing two builds"
task buf-gen                  # regenerate gRPC code from proto
task buf-build                # update proto deps and build the descriptor set
task docker-build             # build the server image (app.Dockerfile)
task docker-push              # build and push it to the registry
task docker-run               # build the image and start it via compose
task docker-build-cli         # build the CLI-only image from cli.Dockerfile
task docker-run-cli -- info   # run the CLI in a container; args after `--` go to stratuscli
task clear                    # remove ./dist
```

The image built by `app.Dockerfile` carries the server only; its builder stage installs `task` and
`golangci-lint` (versions pinned as build args), runs `task sanity`, then cross-compiles
`dist/app/stratus` for the target platform, so the image build goes through the same sanity gate as
a local build. `dist/` is in `.dockerignore`, so local build output never reaches the image. `compose.local.yaml` is for local/demo runs only —
it starts the image `task docker-build` produces, unauthenticated and without TLS, publishes `8000`
on the host's loopback only, and runs with `WAL_DIR=/usr/wal` on the `stratus_wal` volume, so the WAL
survives container restarts. `cli.Dockerfile` builds
a separate CLI-only image that runs in both modes — see [`cmd/cli/README.md`](cmd/cli/README.md).

## CI

[`.github/workflows/docker.yml`](.github/workflows/docker.yml) runs `task sanity` (fmt, vet, lint,
test) on every pull request and every push to `main`. Publishing a GitHub release then builds both
images and pushes them to GHCR under the release tag, as
`ghcr.io/barnowlsnest/stratus:<release>` and `ghcr.io/barnowlsnest/stratuscli:<release>`. It needs
no secrets — the job's `packages: write` scope on `GITHUB_TOKEN` is enough.

The same release event also runs `task go-build-cli-dist` and attaches the standalone
`stratuscli-{linux-amd64,linux-arm64,darwin-arm64}` binaries to the release.

Packages are created private on first publish; make them public under the package's settings on
GitHub, or `docker login ghcr.io` with a PAT that has `read:packages` before pulling.

## CLI

`stratuscli` (in [`cmd/cli`](cmd/cli)) speaks to a running server: one command per RPC, plus a
full-screen TUI console (`--tui`) with a live stream viewer, live stream info and an
append/delete/reconcile menu, a topic list and the topic's consumer groups. See [`cmd/cli/README.md`](cmd/cli/README.md).

```sh
stratuscli info
stratuscli add -k 1 -d hello
stratuscli offset -s 1 -m 100 --read-timeout 30s
stratuscli group read -g workers -m 32 --ack-timeout 30s --ack
stratuscli --tui
```

## Layout

| Path                 | What lives there                                                 |
|----------------------|------------------------------------------------------------------|
| `proto/`, `api/`     | service definition, and the buf-generated stubs (`task buf-gen`) |
| `cmd/app/`           | the server: config, gRPC handlers, wiring                        |
| `cmd/loadcmp/`       | load test that compares two server builds (`task load-compare`)  |
| `cmd/cli/`           | `stratuscli` — one command per RPC, plus the TUI                 |
| `internal/stream/`   | the cache of newest records over the WAL, and the live-tail fan-out |
| `internal/storage/`  | WAL access, range validation, dedup on write                     |
| `internal/groups/`   | consumer groups of a topic and their files                       |
| `internal/recovery/` | turns a recovered panic into an error, and returns its stack     |
| `pkg/stratusv1/`     | the public Go client and its DTOs                                |

## Contributing

Issues and pull requests are welcome. A few things that will save a round trip:

- Run `task sanity` (fmt, vet, lint, test) before pushing — CI runs the same gate on every PR, and
  so do the build and image tasks.
- Change `proto/stratus/v1/stratus.proto` and regenerate with `task buf-gen`; never hand-edit
  `api/grpc/`. A wire change usually needs a matching update to the DTOs in `pkg/stratusv1`.
- Tests are `testify/suite` suites with table-driven cases; add yours next to the code it covers.
- Commit subjects follow the `type(scope): summary` shape already in the history (`fix`, `feat`,
  `chore`, `infra`, `sec`).

## License

MIT — see [LICENSE](LICENSE).
by Denis Shlychkou
