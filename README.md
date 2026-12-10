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
