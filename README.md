# Live instrument clock calibration

A trusted loopback TCP collector accepts newline-delimited JSON. A capture request `{"op":"capture","device":"probe","tick":100}` advances a registered instrument. It returns integer canonical time and the calibration generation. Two reference anchors install an exact affine mapping through `{"op":"reload","device":"probe","expected":0,"anchors":[[100,100],[120,125]]}`. Rates span 1/2 through 2, and integer times truncate toward zero. A reload is refused if the next possible tick would cross the last confirmed time. Duplicate or non-advancing captures are refused. Devices share no calibration state, and each clock is kept in memory.

Python 3.11 standard library. The synthetic demo captures time 100, refuses a backward correction, and maps tick 108 to time 110 on the original connection.

```sh
python3 -B -m unittest -v
python3 -B demo.py
python3 -B clock.py probe reference --port 7700
```

## Dual-probe pair windows

Besides `capture` and `reload`, the line-JSON protocol supports one open
experiment window at a time:

```json
{"op":"pair_open","devices":["left","right"],"end":40,"tolerance":2}
```

`devices` lists the two registered, distinct probes in left/right order;
`end` and `tolerance` are integers in `[0, 2^50)`, and `end` must be greater
than both probes' latest confirmed unified times. Success replies
`{"window":1}`; window numbers are never reused inside a process. Invalid
requests or a second open while a window is active reply `{"error":...}` and
leave the current window intact.

After a successful open, every later successfully confirmed `capture` on
either windowed probe whose unified time is at most `end` is stored as
`[tick, time, generation]` (the generation at capture success, so later
`reload`s never rewrite old samples). Each side keeps at most 4096 such
samples; a further in-window capture on a full side is refused with `error`
without advancing that clock. Captures beyond `end` still advance the clock,
are not counted in the window, and mark that side as past the tail. Probes
not named in `devices` keep the original `capture`/`reload` behavior.

```json
{"op":"pair_finish","window":1}
```

Until both sides have confirmed a unified time greater than `end`, the reply
is `{"status":"pending"}` and the window and samples are retained. Once both
sides are past the tail, the server settles an optimal monotone pairing: it
first maximizes the number of pairs with `|left_time - right_time| <=
tolerance` (each sample used once, indices increasing on both sides), then
minimizes the sum of absolute time differences. The reply is
`{"pairs":[[left_sample,right_sample],...],"unmatched":[left_samples,right_samples]}`.
A concurrent settlement may briefly reply `{"status":"busy"}`; an unknown
window id replies `error`. A settled window is closed, but the same window id
can be re-queried for the identical result until the next successful
`pair_open`.

## Atomic binary burst upload (`burst_open`)

Besides the line-JSON `capture` path, the plain in-process startup
(`python3 -B clock.py [--port P] devices...`, no `--journal`/`--handoff`)
accepts one atomic batch of readings on an existing JSON connection.  The
recorder first sends a normal JSON line:

```json
{"op":"burst_open","device":"left","expected":0,"first":20,"count":3}
```

`device` and `first` obey the same registered-probe and integer-coordinate
(`0 <= first < 2^50`) rules as `capture`; `expected` is the current
calibration generation; `count` is an integer in `[1, 1048577]`.  The
server claims the process-wide single upload slot and replies
`{"status":"ready"}`.  A malformed header, an already-stale `expected`, or an
occupied upload slot replies `{"error":...}` and the connection stays on
line-JSON.

After `ready`, the recorder sends exactly `4*count` raw bytes on the same
connection: `count-1` big-endian unsigned 32-bit **positive** deltas, each
relative to the previous tick (the first tick is `first`), followed by one
big-endian u32 CRC-32 equal to Python `zlib.crc32` over the concatenated
delta bytes.  For `count == 1` there are no delta bytes and the CRC word is
`0`.  The server reads the block without touching clocks or windows, verifies
the CRC and reconstructs the ticks; a CRC mismatch, a zero delta, or a
reconstructed tick outside `[0, 2^50)` terminates the upload with
`{"error":"bad_block"}`.  If the peer disconnects before the full block is
read, nothing is confirmed and the slot is freed.  After the terminal JSON
line the connection is immediately back in line-JSON mode, so a JSON request
pipelined right after the CRC is processed normally.

Only once the whole block is valid does the server confirm the batch
atomically under the registry lock, in order and at one instant, applying
the exact `capture` mapping and progress rules to every reading, including
pair-window sample collection and cross-tail (`crossed`) advancement.  The
error precedence is `bad_block` > `stale_generation` (the generation may have
moved via a JSON `reload` on another connection while the block was
streaming) > `capture_conflict` (the first tick or any mapped unified time
does not advance the current progress) > `window_full` (the active window's
side cannot hold every in-window reading, capped at 4096).  Every failure
rolls the speculative application back completely: clock progress,
cross-window flags and window sample counts are unchanged.  Success replies

```json
{"count":3,"last_tick":23,"last_time":23,"generation":0,
 "sha256":"<hex SHA-256 of every unified time as a big-endian u64, concatenated in order>"}
```

The binary path streams and hashes the block in bounded buffers (the maximum
4 MiB block adds only a few MiB of resident memory) and holds the registry
lock for the tight confirmation loop, so ordinary JSON probes and the
experimenter's connections keep their latency while a maximum block is
uploaded.  The journal/archive and online-handoff modes keep their existing
protocols; `burst_open` is specific to the plain startup mode described here.

## Persistent journal and resumable archive handoff

Starting with `--journal DIR --retain N` enables durable collection for 1 to
8 registered probes; `N` is the per-probe quota of unacknowledged rows and
must be in `[1, 512]`:

```sh
python3 -B clock.py --port 7700 --journal /var/lib/clock-journal --retain 64 left right
```

Restart with the same directory and the same device list and `--retain`.
Every successful `capture` on a probe receives an independent, contiguous
`seq` starting at 1 and is stored as `[seq, tick, time, generation]`; later
`reload`s never rewrite old rows.  The row and the collection progress
(last tick/time and the exact affine mapping plus generation) are committed
atomically before the success reply (an fsynced append-only log record
under `DIR/journal.log`, folded into the `state.tmp` + fsync + rename
`DIR/state.json` snapshot on startup and whenever the log grows), and a
successful `reload` is persisted the same way and restored on restart.
Without `--journal` (and without `--retain`) the server keeps the original
in-process behavior, including `pair_open` / `pair_finish`.

Rows whose `seq` is beyond the probe's cumulative acknowledgement
watermark count against its `N` slots.  A legal capture at the quota is
refused with `{"error":"archive_full"}` and does not advance tick, time or
seq; duplicate/non-advancing ticks keep their existing refusal, and the
capture success receipt stays `{"time":...,"generation":...}`.

### Per-probe calibration publication

A legal journal-mode `reload` is published in two phases.  Its mapping and
generation are first durably *prepared* (an fsynced append-only record)
without becoming effective, then *published* after another durable record.
The preparation for one probe never blocks sampling on the others: while
it is in flight, and until it is published, that probe is pending, and every
well-formed `capture`, `frame_capture` or further `reload` that involves it
replies `{"error":"calibration_pending"}`.  This check precedes the tick,
window-sample, archive-quota and generation checks, so a refused request
leaves no sample, quota slot, frame number or calibration change behind; a
`frame_capture` naming a pending probe confirms none of its other members.
`capture` and `reload` on unrelated probes keep their own progress and quota
behavior, and a successful reload receipt (`{"generation":n}`) is still
verifiable after a restart.  After publication the next legal reading on the
probe uses the new generation and mapping while already-confirmed readings
keep their values.

A crash after preparation but before publication discards the preparation:
the prepared record is ignored on replay, so restart restores the previously
published mapping, generation and progress for that probe and clears the
pending state.  Ordinary startup (no `--journal`) keeps the original
in-process `reload` behavior.

### Whole-frame collection

One hardware trigger produces readings from several probes.  Journal mode
therefore accepts an atomic multi-probe capture:

```json
{"op":"frame_capture","samples":[["left",100],["right",100]],"_pause":"after_commit"}
```

`samples` is 2 to 8 `[device, tick]` pairs; every device must be registered,
distinct, and each tick is validated against that probe's current mapping,
progress and `--retain` quota exactly like a single `capture` (ticks inside
one frame are applied in request order per probe, so several samples of the
same probe would still chain — the protocol requires distinct probes).  If
*any* member is illegal (or any probe lacks a quota slot) nothing is
applied: no probe advances tick, time or `seq`.  A fully legal frame that
merely overflows a probe's quota replies `{"error":"archive_full"}`.  A
successful frame replies

```json
{"frame":1,"rows":[["left",7,100,100,0],["right",3,100,100,0]]}
```

with rows in request order, each `seq` drawn from the same per-probe
contiguous counter used by single `capture`s.  Frame numbers are positive,
increase inside the directory and are never reused.  The whole frame is
durably committed before the success reply, so a later `reload` never
rewrites its rows; each member's `[tick,time,generation]` is frozen at
capture time.

Frame-boundary rules for the archive:

- `export_open` only covers a probe's independent samples that precede the
  probe's earliest unarchived frame member; it may therefore report an empty
  ticket (`after == last`).  Already-open tickets keep their fixed range and
  remain readable, re-readable, acknowledgeable and closeable.
- `frame_next` returns `{"frame":F,"rows":[...]}` for the smallest frame
  whose every member has all earlier samples (for that probe) archived, or
  `{"frame":null}` when none is deliverable.  Rows are
  `[device,seq,tick,time,generation]` in the original request order.
- `frame_ack` — `{"op":"frame_ack","frame":1}` replies `{"acked":true}`
  once the frame is deliverable, advancing every member's acknowledgement
  watermark and freeing its quota immediately; independent samples that
  follow the frame become deliverable through the ordinary `export_*`
  interface afterwards.  Invalid requests, unknown or already acknowledged
  frames, and not-yet-deliverable frames reply `error` with the state
  unchanged.

Existing directories (v1 snapshots, open tickets) load unchanged and resume.
Ordinary sampling, calibration, pairing and the journal-free handoff keep
their existing behavior.

### Test fault injection

`--fault-fixture` enables per-request `_pause` hooks.  An `export_ack` (or
`frame_ack`) with `"_pause":"before_commit"` emits one `CLOCK_PAUSED` line on
stdout, flushes and blocks inside the durable commit before the
acknowledgement is published; a `capture` or `frame_capture` with
`"_pause":"after_commit"` does the same after the record and progress are
committed but before the reply.  A journal-mode `reload` with
`"_pause":"before_commit"` emits `CLOCK_PAUSED` once its calibration content
is durably prepared but not yet effective, and blocks only that calibration;
other probes keep confirming readings meanwhile.  A parent can then send
`SIGKILL` and restart with the same directory: the interrupted
acknowledgement is discarded while the committed capture (or whole frame) is
recovered, a killed `frame_ack` leaves the frame claimable intact, and
re-sending the same frame samples is refused so no new rows appear.  A killed
pending reload is likewise discarded: the probe's earlier mapping,
generation and progress survive, the pending state is cleared, a reading that
waited behind it can be retried, and another probe's already-confirmed ticks
are still refused when re-reported.

All archive operations carry `device`; every operation except
`export_open` also carries the ticket number `export`.

- `export_open` — `{"op":"export_open","device":"left"}` replies
  `{"export":1,"after":0,"last":64}`.  Ticket numbers are positive integers
  unique and never reused inside the directory.  Each probe has at most one
  unclosed ticket; the ticket fixes the view `(after, last]` at opening, so
  captures that land afterwards never enter it.  Empty history reports
  `{"after":0,"last":0}`.
- `export_read` — `{"op":"export_read","device":"left","export":1,
  "after":0,"limit":32}` reads the exclusive cursor `after` inside the
  ticket's `[after,last]`, returns `{"rows":[[seq,tick,time,generation],
  ...]}` in increasing `seq`, with `limit` in `[1,64]`.  The same page can be
  read repeatedly; the cursor is client-supplied.
- `export_ack` — `{"op":"export_ack","device":"left","export":1,
  "through":32}` acknowledges the archive prefix through `through`, which
  must lie in the ticket's `[after,last]`, and replies
  `{"through":48}` with the cumulative (monotone) confirmed sequence.
  Acknowledged prefixes immediately free quota, but rows inside an open
  ticket stay readable until `export_close`; repeated or lower valid
  acknowledgements never regress the watermark.
- `export_close` — replies `{"closed":true}`; the ticket id is immediately
  invalid and the unconfirmed rows are handed to the next ticket.  Open,
  ack and close effects are durable once their success reply is sent.

Rows are recycled from the snapshot once they are both acknowledged and not
pinned by an open ticket, so `DIR` stays bounded by the quota/ticket window
(a few kilobytes in the two-probe churn stress with `N=64`).

## Online generation handoff (`--handoff PATH`)

Without `--journal`, the server can run under a small supervisor that keeps
the entry process online while replacing the service subprocess that owns
the in-memory clocks and pair windows.  The probe TCP port and every existing
connection stay the same; probes never reconnect.

```sh
python3 -B clock.py --port 7700 --handoff /run/clock/handoff.sock left right
```

`PATH` is a local Unix stream socket with newline-delimited JSON control
messages.  The entry process is the only long-lived supervisor; the first
generation and every candidate are separate `clock.py --worker` subprocesses
that receive accepted TCP sockets (and, at switch time, migrated connection
fds plus any unconsumed line bytes) over `SCM_RIGHTS`.

Control protocol:

- `{"op":"worker"}` replies `{"pid":<current active worker PID>}`.
- `{"op":"handoff","pause":false}` starts one replacement.  The initiating
  control connection receives, in order,
  `{"status":"ready","pid":<candidate PID>}` and the terminal
  `{"status":"active","pid":<new worker PID>}`.  All live probe connections
  (including half-lines and pipelined complete requests) are migrated at
  per-connection line boundaries after a final state snapshot; the old
  worker exits within 3 seconds of the `active` report.
- `{"op":"handoff","pause":true}` starts a trial replacement.  After `ready`,
  the candidate speculatively samples the first legal trial capture against
  a snapshot of the current clocks/window and, at the point after its state
  advanced but before any result reaches the probe, emits
  `{"status":"trial","pid":<candidate PID>,"device":<probe>,"tick":<tick>,
  "result":<capture result>}` on the same control connection and waits to be
  killed.  Sending `SIGKILL` to the candidate makes the supervisor report
  `{"status":"retained","pid":<old worker PID>}`; the old worker then applies
  the deferred trial exactly once and answers the original probe connection
  within 3 seconds.  The speculative candidate state is discarded.
- Only one handoff runs at a time: a concurrent `handoff` on another control
  connection receives `{"error":"handoff already in progress"}` while the
  original attempt continues.

The ordinary line-JSON TCP protocol (`capture`, `reload`, `pair_open`,
`pair_finish`) is unchanged, including calibration generations, per-side
sample limits and the single open window.  Replies stay line-for-line and
in order on each connection across a switch; a partial line at the boundary
is carried with the connection and completed after the switch.  `--handoff`
is mutually exclusive with `--journal`/`--retain`; plain startup and the
persistent archive interface are unaffected.
