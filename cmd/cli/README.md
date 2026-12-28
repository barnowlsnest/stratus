# Stratus CLI

`stratuscli` drives a running [stratus](../../README.md) server over gRPC. It has two faces: a
plain command mode that prints one structured log line per result, and a full-screen TUI console
(`--tui`) with a live stream viewer, live stream info and a command menu.

## Building

```sh
task go-build-cli        # runs sanity, then builds ./dist/cli/stratuscli
task go-build-cli-dist   # runs sanity, then builds ./dist/cli/stratuscli-{linux-amd64,linux-arm64,darwin-arm64}
go run ./cmd/cli/stratuscli.go --help
```

## In a container

`cli.Dockerfile` builds a CLI-only image; its builder stage runs `task sanity`, then cross-compiles
`dist/cli/stratuscli` for the target platform, so the image goes through the same sanity gate as a
local build.

```sh
task docker-build-cli                                        # -> barnowlsnest/stratuscli:latest
docker build -f cli.Dockerfile -t barnowlsnest/stratuscli .  # the same by hand
```

Both modes work in the container. Command mode needs nothing special; the TUI needs a terminal,
so pass `-it`. To reach the compose stack, join its network — compose prefixes it with the project
name, so `stratus_net` becomes `stratus_stratus_net` (confirm with `docker network ls`), and the
server answers to the service name `stratus`. `AUTH_TOKEN`/`--tls`/`--tls_ca_file` are only needed
if you opted the server into them (see the main [README](../../README.md#security)):

```sh
docker run --rm -e AUTH_TOKEN="$STRATUS_AUTH_TOKEN" --network stratus_stratus_net barnowlsnest/stratuscli --host stratus info
docker run --rm -it -e AUTH_TOKEN="$STRATUS_AUTH_TOKEN" --network stratus_stratus_net barnowlsnest/stratuscli --host stratus --tui
```

`task docker-run-cli` wraps that second form — it builds the image, runs it with `-it` on the host
network, forwards `STRATUS_AUTH_TOKEN` as `AUTH_TOKEN`, and passes everything after `--` to
`stratuscli`:

```sh
task docker-run-cli -- info
task docker-run-cli -- add -k 1 -d "hello world"
task docker-run-cli -- --tui
TAG=dev task docker-run-cli -- info
```

`--host` matters: the default `127.0.0.1` is the container itself. Point it at a service name on a
shared network, at `host.docker.internal` for a server on the host, or run with `--network host`.
The image sets `TERM=xterm-256color` for the TUI; override it with `-e TERM=...`. To read a file
with `addfile`, mount it: `-v "$PWD/records.json:/data/records.json" … addfile -f /data/records.json`.

## Global options

Every option is available as a flag or as an environment variable of the same name, uppercased.
They apply to both modes.

| Flag            | Env           | Default     | Meaning                                                |
|-----------------|---------------|-------------|--------------------------------------------------------|
| `--host`        | `HOST`        | `127.0.0.1` | stratus hostname                                       |
| `--port`        | `PORT`        | `8000`      | stratus port                                           |
| `--tui`         | `TUI`         | `false`     | start the full-screen TUI instead of running a command |
| —               | `AUTH_TOKEN`  | —           | bearer token sent with every call (env only)           |
| `--tls`         | `TLS`         | `false`     | connect over TLS, verifying against system roots       |
| `--tls_ca_file` | `TLS_CA_FILE` | —           | PEM CA to verify the server; implies `--tls`           |
| `--max_recv_msg_size` | `MAX_RECV_MSG_SIZE` | `4194304` | largest response in bytes the client accepts; set it to at least the server's `grpc_max_recv_msg_size` + 10 bytes; `0` or below is refused |

The client is built once, before the command runs. Without `--tls` or `--tls_ca_file` the
connection is plaintext. `SIGINT` and `SIGTERM` cancel the in-flight call and shut it down.

## Commands

| Command     | Aliases              | Purpose                                           |
|-------------|----------------------|---------------------------------------------------|
| `info`      | `i`                  | print the stream range and record counts          |
| `get`       | `g`, `read`, `range` | read an inclusive range of records                |
| `find`      | —                    | read the records written in a time range, by page |
| `offset`    | —                    | tail the stream from an id                        |
| `add`       | `a`, `append`        | append one record                                 |
| `addfile`   | `af`                 | append a batch read from a JSON, YAML or CSV file |
| `delete`    | `d`, `del`           | delete the records before an id                   |
| `reconcile` | `re`, `rec`          | rebuild the in-memory cache from the WAL          |
| `topics`    | —                    | list the topics                                   |
| `group`     | —                    | read through a consumer group and manage groups   |

Every command but `topics` takes `--topic` (`-t`), the topic to use; without it, the server's default stream. The
first `add` or `addfile` to a topic creates it, and the other commands fail with `NOT_FOUND` on one
that does not exist. The TUI starts on the default stream; `t` switches to
another topic.

```sh
stratuscli add --topic orders -k 1 -d "hello world"
```

Results are written to stdout as structured JSON log lines; a failed call exits non-zero with the
gRPC error. The examples below elide the `timestamp` field each line carries.

### info

```sh
stratuscli info
{"level":"INFO","message":"stream info","start":1,"end":5,"in_memory":5,"on_disk":5}
```

`in_memory` is the number of cached records, `on_disk` the WAL record count.

### get

Reads the inclusive range `[--start-id, --end-id]`; both are required.

| Flag             | Short | Default | Meaning                       |
|------------------|-------|---------|-------------------------------|
| `--start-id`     | `-s`  | —       | first record id (required)    |
| `--end-id`       | `-e`  | —       | last record id (required)     |
| `--read-timeout` |       | `5s`    | server-side bound on the read |

```sh
stratuscli get -s 1 -e 5
{"level":"INFO","message":"record","id":1,"data":"hello"}
```

### find

Reads one page of the records written from `--start-time` to `--end-time`, both included. If there are more, the
last line holds a `next_token` with the `start_time` and `end_time` it belongs to: run the command
again with those, the same `--topic`, and `--page-token`, for the next page.

Both times can be written as:

| Value                  | Meaning                                    |
|------------------------|--------------------------------------------|
| `1h`, `30m`            | that long ago                              |
| `09:00`                | today at 09:00                             |
| `2026-01-02`           | that day at 00:00                          |
| `2026-01-02 09:00`     | that day at 09:00                          |
| `2026-01-02T09:00:00Z` | RFC 3339, with its own time zone           |

All but the last are in your computer's time zone, which in the Docker image is UTC unless you set
`TZ`. `1h` and `09:00` mean another time later, so they are refused with `--page-token`.

| Flag           | Default | Meaning                                                                    |
|----------------|---------|----------------------------------------------------------------------------|
| `--start-time` | —       | earliest write time (required)                                             |
| `--end-time`   | —       | latest write time; without it, every record since `--start-time` |
| `--page-token` | —       | `next_token` of the previous page                                          |
| `--read-timeout` | `5s`  | longest wait for the page; `0` or less waits without a limit               |

```sh
stratuscli find --start-time 2026-01-02T09:00:00Z --end-time 2026-01-02T10:00:00Z
{"level":"INFO","message":"record","id":1,"written_at":"2026-01-02T09:00:00.000000005Z","data":"hello"}
{"level":"INFO","message":"more records","next_token":"eyJuZXh0X2lkIjoy...","start_time":"2026-01-02T09:00:00Z","end_time":"2026-01-02T10:00:00Z"}
```

### offset

Streams records from `--start-id`, blocking for new ones until `--max-records` have arrived or
`--read-timeout` expires. Timeout expiry is a normal end of stream, not an error.

| Flag             | Short | Default | Meaning                                                      |
|------------------|-------|---------|--------------------------------------------------------------|
| `--start-id`     | `-s`  | —       | first record id (required)                                   |
| `--max-records`  | `-m`  | —       | how many records to read before exiting (required, non-zero) |
| `--read-timeout` |       | `5s`    | how long to wait for new records (max 24h)                   |

```sh
stratuscli offset -s 1 -m 100 --read-timeout 30s
```

### add

Appends a single record. A dedup key seen again inside the server's dedup window is dropped, and
a batch that is entirely duplicate fails with `ALREADY_EXISTS`.

| Flag     | Short | Meaning                       |
|----------|-------|-------------------------------|
| `--key`  | `-k`  | non-zero dedup key (required) |
| `--data` | `-d`  | payload (required)            |

```sh
stratuscli add -k 1 -d hello
{"level":"INFO","message":"added record to the stream","id":1}
```

### addfile

Appends a batch in one call. The format is picked from the file extension: `.json`, `.yaml`/`.yml`
or `.csv`; anything else is rejected.

```sh
stratuscli addfile -f records.json
{"level":"INFO","message":"added records to the stream from the file /abs/records.json","duplicates":0,"start":4,"end":5}
```

**JSON / YAML** — a single `input` list of records. `raw_data` may be an inline object or a
string; an inline object is stored as its JSON encoding, so `"raw_data": "{}"` and
`"raw_data": {}` produce the same payload.

```json
{
  "input": [
    {"dedup_key": 2001, "raw_data": {"event": "login", "user": 7}},
    {"dedup_key": 2002, "raw_data": "plain text"}
  ]
}
```

```yaml
input:
  - dedup_key: 2001
    raw_data:
      event: login
      user: 7
  - dedup_key: 2002
    raw_data: plain text
```

**CSV** — headerless, two columns: dedup key and payload. Extra columns are ignored.

```csv
1001,alpha
1002,beta
```

### delete

Deletes every record before `--end-id` and reports the range removed. The record at `--end-id`
stays and becomes the first record.

```sh
stratuscli delete -e 2
{"level":"INFO","message":"deleted","start":1,"end":1}
```

### reconcile

Reloads the in-memory cache from the WAL over the stream's current range and reports that range.
Useful after a delete or a burst of cold reads.

```sh
stratuscli reconcile
{"level":"INFO","message":"im-memory cache reconciled","start":1,"end":5}
```

### topics

Prints one line per topic, sorted; the default stream has an empty name.

```sh
stratuscli topics
{"level":"INFO","message":"topic","name":""}
{"level":"INFO","message":"topic","name":"orders"}
```

### group

Works with the server's [consumer groups](../../README.md#consumer-groups). Every subcommand but `list`
needs `--group` (`-g`).

| Subcommand | Purpose                                                          |
|------------|------------------------------------------------------------------|
| `read`     | join the group and print the records it gets, until interrupted  |
| `ack`      | mark records as processed                                        |
| `nack`     | give records back, to be delivered again                         |
| `list`     | print the position, lag and members of the topic's groups        |
| `set`      | choose the next record the group gets; it must have no members   |
| `delete`   | delete the group; it must have no members                        |

| Flag            | Short | Subcommand    | Default | Meaning                                                       |
|-----------------|-------|---------------|---------|---------------------------------------------------------------|
| `--max-unacked` | `-m`  | `read`        | —       | most records to hold at once (required)                       |
| `--ack-timeout` |       | `read`        | —       | how long to hold a record before the read ends (required)     |
| `--start-id`    | `-s`  | `read`        | `0`     | first record a new group gets; `0` is the first in the topic  |
| `--ack`         |       | `read`        | `false` | acknowledge each record once it is printed                    |
| `--ids`         | `-i`  | `ack`, `nack` | —       | record ids, separated by commas (required)                    |
| `--delay`       |       | `nack`        | `0s`    | how long to wait before they are delivered again, at most 24h |
| `--next-id`     | `-n`  | `set`         | —       | id of the next record the group gets (required)               |

```sh
stratuscli group read -g workers -m 32 --ack-timeout 30s --ack
{"level":"INFO","message":"record","id":1,"data":"hello"}
```

Without `--ack`, acknowledge what was printed from another terminal before `--ack-timeout` passes:
`stratuscli group ack -g workers -i 1,2`. Otherwise the read ends with `ABORTED` and the records go back to
the group. `read` exits non-zero however it ends, `ctrl+c` included.

## TUI mode

```sh
stratuscli --tui --host 127.0.0.1 --port 8000
```

```
▛▚ S T R A T U S ▞▜──────────────────────────────◢ ONLINE ▏ 127.0.0.1:8000
┌───────────────────────────────────────────────┐┌────────────────────────┐
│▛ STREAM ▏ LIVE ▏ rx 5 ▏ 1.0 rec/s ────────────││▛ INFO ▏ LIVE ──────────│
│23:04:02.719 #00000001 ▸ hello                 ││RANGE   #1 → #5         │
│23:04:02.741 #00000002 ▸ alpha                 ││HELD    5               │
│                                               ││CACHE   5               │
│                                               ││DISK    5               │
│                                               ││SPLIT   ███████╌╌╌  50% │
│                                               ││FLUX    1.0 rec/s       │
│                                               │└────────────────────────┘
│                                               │┌────────────────────────┐
│                                               ││▛ COMMANDS ─────────────│
│                                               ││▶ APPEND             [a]│
│                                               ││  DELETE             [d]│
│                                               ││  RECONCILE          [r]│
│                                               ││  FIND               [/]│
│                                               ││  TOPIC              [t]│
│                                               ││  GROUPS             [g]│
└───────────────────────────────────────────────┘└────────────────────────┘
◆ appended #6 (0 duplicate)                          buf 7/5000 · 23:04:07
tab focus · ↑↓ select · enter run · / find · t topic · g groups · f follow · c clear · q quit
```

**Stream viewer** — seeds with the last 200 records, then tails live: new records appear as any
client appends them. The title tracks follow mode, how many records this session has received and
the current rate. The tail resubscribes on its own and rewinds when a `delete` truncates the
stream under it.

**Info panel** — refreshes every second, and immediately after any command: stream range, records
held, cache and WAL counts, the cache-vs-disk split, throughput and the last sync time. The header
shows link state; a lost connection is reported in the viewer and the indicator turns red.

**Find** — `/` asks for a start time and an end time, in the formats of [`find`](#find); an empty end reads every record
since the start. The records found take the viewer's place, with their write time in your
computer's time zone, while the
live stream keeps filling behind them. `n` loads the next page below; the panel keeps the newest 5,000
rows. `esc` returns to the live stream. If a page fails with `OUT_OF_RANGE` because its records were
deleted, search again.

**Topic** — `t` lists the topics in the viewer's place: choose one with `↑` `↓`, or type a name; an empty one
is the default stream. The viewer, info panel and
every command then act on that topic, and the titles show its name. The old topic's live tail stops
and the viewer starts afresh with the new one's history. A topic that does not exist is reported as such; `APPEND` creates it, so check the name
first. The result of a write still running at the switch is shown with its topic's name.

**Groups** — `g` lists the topic's [consumer groups](../../README.md#consumer-groups) in the viewer's place,
refreshed every second. `enter` reads the selected one and `n` starts a new one; both ask for the most
records to hold and the ack timeout. The records this console holds are then listed: `y` acknowledges the
selected one, `Y` all of them, and `u` gives the selected one back, after a delay if you enter one. A
record leaves the list when its call is sent and comes back if the call fails. `esc`, a search or another
topic leaves the group, and what was not acknowledged goes back to it. If the ack timeout passes, the read
ends and the panel says so.

**Commands** — `APPEND`, `DELETE` and `FIND` open a small form in the panel; `RECONCILE` runs straight
away. Outcomes and errors land in the status bar, with the gRPC boilerplate stripped. A successful
`DELETE` marks the truncation in the viewer and resumes follow, so a paused viewer snaps back to
what the stream still holds.

| Key                | Action                                                |
|--------------------|-------------------------------------------------------|
| `tab`              | move focus between the viewer and the menu            |
| `↑` `↓` `k` `j`    | select a command (menu focused), or a group or held record (groups open) |
| `enter`            | run the selected command                              |
| `a` `d` `r`        | append / delete / reconcile without touching the menu |
| `/`                | find records by write time                            |
| `t`                | switch to another topic                               |
| `g`                | list the consumer groups                              |
| `n`                | next page (results open), new group (groups open)     |
| `enter` `m` `x`    | read / move / delete the selected group (groups open) |
| `y` `Y` `u`        | ack / ack all / nack (reading a group)                |
| `f`                | toggle follow; scrolling or the wheel pauses it       |
| `G` `end`          | jump back to the newest record and resume following   |
| `c`                | clear the viewer scrollback                           |
| `q` `esc` `ctrl+c` | quit; with results or groups open, `esc` goes back    |

In a form: `tab` / `shift+tab` move between fields, `enter` submits, `esc` aborts. Numeric fields
are validated before the call is made.
