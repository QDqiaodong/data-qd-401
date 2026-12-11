"""Live calibration of capture timestamps on existing TCP sessions.

The server keeps the original ``capture``/``reload`` line-JSON protocol
and the in-process ``pair_open``/``pair_finish`` dual-probe window.  Plain
startup additionally accepts an atomic binary ``burst_open`` upload: a JSON
header (device, expected generation, first tick, count) is followed by
count-1 big-endian u32 positive deltas and a u32 CRC-32, and the whole block
is confirmed in order as one atomic batch with a SHA-256 digest of its unified
times.  When started with ``--journal DIR --retain N`` it additionally
persists every successful capture as a per-probe contiguous ``seq`` row
``[seq, tick, time, generation]`` together with the calibration progress, and
exposes a resumable archive handoff (``export_open``/``export_read``/
``export_ack``/``export_close``) whose tickets, cursors and acknowledgement
watermarks survive restart.
"""

import argparse
import base64
import hashlib
import json
import os
import queue
import select
import signal
import socket
import socketserver
import struct
import subprocess
import sys
import time
import zlib
from dataclasses import dataclass, field
from fractions import Fraction
from pathlib import Path
from threading import Event, Lock, RLock, Thread

LIMIT = 1 << 50
MAX_WINDOW_SAMPLES = 4096
JOURNAL_VERSION = 2
MAX_JOURNAL_DEVICES = 8
MAX_RETAIN = 512
MAX_READ_LIMIT = 64
MAX_FRAME_MEMBERS = 8

# A burst block carries ``count`` readings: the header gives the first tick and
# the body holds ``count - 1`` positive u32 deltas followed by one u32 CRC-32,
# so the binary payload after the JSON header is exactly ``4 * count`` bytes.
MIN_BURST_COUNT = 1
MAX_BURST_COUNT = (1 << 20) + 1  # 1,048,577
# Number of u64 unified times packed into one reusable SHA-256 update buffer.
BURST_HASH_CHUNK = 8192

# The original TCP reader uses ``readline(2049)`` and rejects a line whose
# total length (including the trailing newline) exceeds 2048 bytes.  The handoff
# data plane uses the same framing limit so "maximum length requests allowed
# by the original protocol" keep the exact same boundary.
MAX_REQUEST_LINE = 2048
HANDOFF_READ_CHUNK = 65536
WORKER_READY_TIMEOUT = 15.0
MIGRATE_TIMEOUT = 20.0
OLD_WORKER_EXIT_TIMEOUT = 3.0

# Test-only fault injection switches.  They stay disabled unless the server
# is started with ``--fault-fixture``; the per-request ``_pause`` field then
# names the hook at which the handler blocks after announcing itself.
FAULT_ENABLED = False


def fault_hook(flag, point):
    """Block forever at a named crash-injection point.

    The parent test reads the ``CLOCK_PAUSED`` line from stdout and sends
    SIGKILL, so the wait never needs to return.  The canonical request value
    is the hook name (``before_commit`` / ``after_commit``); truthy markers
    and strings containing the point name are accepted as well.
    """
    if not FAULT_ENABLED or flag is None or flag is False:
        return
    hit = flag is True or flag == point or (type(flag) is str and point in flag)
    if not hit:
        return
    sys.stdout.write('CLOCK_PAUSED\n')
    sys.stdout.flush()
    while True:
        time.sleep(3600)


def coordinate(value):
    if type(value) is not int or not 0 <= value < LIMIT:
        raise ValueError('invalid clock coordinate')
    return value


class BurstSlot:
    """Global single-upload quota for ``burst_open`` sessions.

    A slot is claimed only after a header has passed validation and is held
    from the ``ready`` reply until the terminal batch result has been written
    (or the connection dies / the block is incomplete).  Check-and-set is
    atomic so two concurrent ``burst_open`` requests cannot both win.
    """

    def __init__(self):
        self._lock = Lock()
        self._busy = False

    def try_acquire(self):
        with self._lock:
            if self._busy:
                return False
            self._busy = True
            return True

    def release(self):
        with self._lock:
            self._busy = False


class _BurstConflict(Exception):
    """A reconstructed reading conflicts with current clock progress."""


class _BurstWindowFull(Exception):
    """The pairing window cannot hold every in-window reading of the batch."""


def burst_mapped_time(clock, tick):
    """Exact ``int(clock.rate * tick + clock.offset)`` (trunc toward zero).

    The burst hot path evaluates up to a million samples while holding the
    registry lock; the rational identity below avoids constructing and
    reducing a fresh :class:`Fraction` per sample while returning the very
    same integer the original ``capture`` mapping would produce.
    """
    rate = clock.rate
    offset = clock.offset
    numerator = (rate.numerator * offset.denominator * tick
                 + offset.numerator * rate.denominator)
    denominator = rate.denominator * offset.denominator
    if numerator >= 0:
        return numerator // denominator
    return -((-numerator) // denominator)


def validate_burst_block(block, count, first):
    """Validate the raw binary block before any state is touched.

    Returns the exact error code (``'bad_block'``) when the CRC does not
    match, any delta is zero, or a reconstructed tick leaves the coordinate
    range; otherwise ``None``.  The scan is streaming over a memoryview so
    the multi-megabyte payload is never copied into per-sample Python
    objects.
    """
    delta_count = count - 1
    delta_bytes = 4 * delta_count
    if len(block) != 4 * count or delta_bytes > len(block):
        return 'bad_block'
    view = memoryview(block)
    delta_view = view[:delta_bytes]
    (crc_received,) = struct.unpack('>I', view[delta_bytes:delta_bytes + 4])
    if (zlib.crc32(delta_view) & 0xffffffff) != crc_received:
        return 'bad_block'
    tick = first
    for (delta,) in struct.iter_unpack('>I', delta_view):
        if delta == 0:
            return 'bad_block'
        tick += delta
        if tick >= LIMIT:  # ``first`` is already >= 0 and deltas are positive
            return 'bad_block'
    return None


@dataclass
class Clock:
    rate: Fraction = Fraction(1)
    offset: Fraction = Fraction(0)
    generation: int = 0
    last_tick: int = -1
    last_time: int = -1

    def plan(self, tick):
        """Validate a capture against current state without mutating it."""
        tick = coordinate(tick)
        if tick <= self.last_tick:
            raise ValueError('device tick did not advance')
        time = int(self.rate * tick + self.offset)
        if not self.last_time < time < LIMIT:
            raise ValueError('canonical time did not advance or exceeds limit')
        return tick, time

    def commit(self, tick, time):
        self.last_tick, self.last_time = tick, time

    def capture(self, tick):
        tick, time = self.plan(tick)
        self.commit(tick, time)
        return {'time': time, 'generation': self.generation}

    def plan_reload(self, expected, anchors):
        """Validate a calibration against this clock without mutating it.

        Returns a fresh :class:`Clock` carrying the proposed mapping and
        generation.  Journal mode prepares that state durably before it is
        allowed to become effective.
        """
        if type(expected) is not int or expected != self.generation:
            raise ValueError('stale calibration generation')
        if not isinstance(anchors, list) or len(anchors) != 2 or any(
                not isinstance(row, list) or len(row) != 2 for row in anchors):
            raise ValueError('expected two [device_tick, canonical_time] anchors')
        (a, x), (b, y) = [tuple(map(coordinate, row)) for row in anchors]
        if b <= a or y <= x:
            raise ValueError('anchors must advance')
        rate = Fraction(y - x, b - a)
        if not Fraction(1, 2) <= rate <= 2:
            raise ValueError('clock rate outside supported bounds')
        offset = x - rate * a
        if not self.last_time < int(rate * (self.last_tick + 1) + offset) < LIMIT:
            raise ValueError('new calibration would cross the last confirmed timestamp')
        return Clock(rate=rate, offset=offset, generation=self.generation + 1,
                     last_tick=self.last_tick, last_time=self.last_time)

    def apply_state(self, planned):
        """Become the mapping/generation of ``planned``, keeping live progress."""
        self.rate = planned.rate
        self.offset = planned.offset
        self.generation = planned.generation

    def reload(self, expected, anchors):
        planned = self.plan_reload(expected, anchors)
        self.apply_state(planned)
        return {'generation': self.generation}

    def to_state(self):
        return {
            'r': [self.rate.numerator, self.rate.denominator],
            'o': [self.offset.numerator, self.offset.denominator],
            'g': self.generation,
            'lt': self.last_tick,
            'lm': self.last_time,
        }

    @classmethod
    def from_state(cls, data):
        clock = cls()
        rate = data.get('r', [1, 1])
        offset = data.get('o', [0, 1])
        clock.rate = Fraction(int(rate[0]), int(rate[1]))
        clock.offset = Fraction(int(offset[0]), int(offset[1]))
        clock.generation = int(data.get('g', 0))
        clock.last_tick = int(data.get('lt', -1))
        clock.last_time = int(data.get('lm', -1))
        return clock


@dataclass
class PairWindow:
    wid: int
    left: str
    right: str
    end: int
    tolerance: int
    samples: list = field(default_factory=lambda: [[], []])
    crossed: list = field(default_factory=lambda: [False, False])
    # state: 'open' collecting samples, 'computing' settling, 'settled' closed
    state: str = 'open'
    result: dict = None


def optimal_pair_indices(left_times, right_times, tolerance):
    """Return ordered ``(i, j)`` index pairs for the optimal monotone matching.

    Objective, lexicographically: maximize the number of pairs with
    ``|L[i] - R[j]| <= tolerance`` and then minimize the sum of absolute time
    differences.  Both time sequences are strictly increasing.

    A rolling scalar DP keeps only two rows; a packed 2-bit decision table
    (four choices per byte, at most ~4 MiB for 4096x4096) lets us reconstruct
    one optimal path in original sampling order.
    """
    n = len(left_times)
    m = len(right_times)
    if n == 0 or m == 0:
        return []

    pair_weight = min(n, m) * (LIMIT - 1) + 1
    dp = [0] * (m + 1)
    choices = bytearray((n * m + 3) // 4)

    for i in range(1, n + 1):
        cur = [0] * (m + 1)
        ai = left_times[i - 1]
        base = (i - 1) * m
        # Yield the GIL periodically so sessions on unrelated probes stay
        # responsive while this CPU-bound settlement runs.
        if (i & 63) == 0:
            time.sleep(0)
        for j in range(1, m + 1):
            best = dp[j]          # skip left sample i-1
            choice = 1
            skip_right = cur[j - 1]
            if skip_right < best:
                best = skip_right  # skip right sample j-1
                choice = 2
            bj = right_times[j - 1]
            diff = ai - bj
            if diff < 0:
                diff = -diff
            if diff <= tolerance:
                candidate = dp[j - 1] + diff - pair_weight
                if candidate < best:
                    best = candidate  # match (i-1, j-1)
                    choice = 3
            cur[j] = best
            idx = base + j - 1
            choices[idx >> 2] |= choice << ((idx & 3) << 1)
        dp = cur

    pairs = []
    i, j = n, m
    while i > 0 and j > 0:
        idx = (i - 1) * m + (j - 1)
        choice = (choices[idx >> 2] >> ((idx & 3) << 1)) & 3
        if choice == 3:
            pairs.append((i - 1, j - 1))
            i -= 1
            j -= 1
        elif choice == 1:
            i -= 1
        else:
            j -= 1
    pairs.reverse()
    return pairs


class PairManager:
    """Owns the single current pair window.

    All state transitions happen under ``Registry.lock``; the expensive
    matching run in :meth:`finish` executes without that lock so capture and
    reload on every probe (including the two windowed ones) keep progressing.
    """

    def __init__(self):
        self.current = None
        self.next_window = 0

    def open(self, message, registry):
        if not isinstance(message, dict):
            return {'error': 'expected request object'}
        devices = message.get('devices')
        if not isinstance(devices, list) or len(devices) != 2:
            return {'error': 'pair_open requires devices as [left, right]'}
        left, right = devices
        if type(left) is not str or type(right) is not str or left == right:
            return {'error': 'devices must be two distinct registered probes'}
        clocks = registry.clocks
        if left not in clocks or right not in clocks:
            return {'error': 'unknown device in pair_open'}
        end = message.get('end')
        tolerance = message.get('tolerance')
        if type(end) is not int or not 0 <= end < LIMIT:
            return {'error': 'end must be an integer in [0, 2^50)'}
        if type(tolerance) is not int or not 0 <= tolerance < LIMIT:
            return {'error': 'tolerance must be an integer in [0, 2^50)'}

        with registry.lock:
            current = self.current
            if current is not None and current.state != 'settled':
                return {'error': 'a pair window is already open'}
            if end <= clocks[left].last_time or end <= clocks[right].last_time:
                return {'error': 'end must be greater than both confirmed unified times'}
            self.next_window += 1
            window = PairWindow(self.next_window, left, right, end, tolerance)
            self.current = window
        return {'window': window.wid}

    def finish(self, message, registry):
        if not isinstance(message, dict):
            return {'error': 'expected request object'}
        wid = message.get('window')
        if type(wid) is not int or wid < 1:
            return {'error': 'unknown window'}

        with registry.lock:
            window = self.current
            if window is None or window.wid != wid:
                return {'error': 'unknown window'}
            if window.state == 'settled':
                return window.result
            if window.state == 'computing':
                return {'status': 'busy'}
            if not (window.crossed[0] and window.crossed[1]):
                return {'status': 'pending'}

            left_samples = list(window.samples[0])
            right_samples = list(window.samples[1])
            left_times = [sample[1] for sample in left_samples]
            right_times = [sample[1] for sample in right_samples]
            tolerance = window.tolerance
            window.state = 'computing'

        try:
            index_pairs = optimal_pair_indices(left_times, right_times, tolerance)
        except Exception as error:  # never leave a window stuck 'computing'
            with registry.lock:
                if window.state == 'computing' and self.current is window:
                    window.state = 'open'
            return {'error': f'pair settlement failed: {error}'}

        with registry.lock:
            # No new window can open while this one is 'computing', so the
            # record is still current; the snapshots above are exactly the
            # samples the solver matched.
            used_left = bytearray(len(left_samples))
            used_right = bytearray(len(right_samples))
            pairs = []
            for li, ri in index_pairs:
                used_left[li] = 1
                used_right[ri] = 1
                pairs.append([left_samples[li], right_samples[ri]])
            unmatched_left = [
                left_samples[i] for i in range(len(left_samples)) if not used_left[i]
            ]
            unmatched_right = [
                right_samples[i] for i in range(len(right_samples)) if not used_right[i]
            ]
            result = {
                'pairs': pairs,
                'unmatched': [unmatched_left, unmatched_right],
            }
            window.result = result
            window.state = 'settled'
        return result


@dataclass
class DeviceJournal:
    """Persistent per-probe collection state.

    ``rows`` holds exactly the records still needed for either quota
    accounting or an open export ticket: a row is retained while
    ``seq > ack`` (unconfirmed) or while the device's open ticket pins it
    inside ``(ticket.after, ticket.last]`` so archived pages stay re-readable
    even after their prefix was acknowledged.
    """

    name: str
    seq: int = 0
    ack: int = 0
    ticket: dict = None
    rows: list = field(default_factory=list)
    clock: Clock = field(default_factory=Clock)


class JournalConfigError(RuntimeError):
    pass


class Journal:
    """Directory-backed journal with an append-only durable log.

    Mutations are published by appending a two-line record (``{"n":N,"m":...}``
    followed by ``{"n":N,"c":1}``) to ``journal.log`` and fsyncing it.  A
    record without its commit line is ignored after a crash, which gives the
    fault hooks an exact "durable but not published" window without rewriting
    the whole state.  The log is folded into ``state.json`` (via ``state.tmp``
    + fsync + rename) on startup and whenever it grows past
    :attr:`COMPACT_BYTES`.  Old v1/v2 snapshots remain loadable.
    """

    STATE_FILE = 'state.json'
    TMP_FILE = 'state.tmp'
    LOG_FILE = 'journal.log'
    COMPACT_BYTES = 1 << 20

    def __init__(self, directory, devices, retain):
        self.dir = Path(directory)
        self.dir.mkdir(parents=True, exist_ok=True)
        self.state_path = self.dir / self.STATE_FILE
        self.tmp_path = self.dir / self.TMP_FILE
        self.log_path = self.dir / self.LOG_FILE
        # A process killed inside the rename commit can only leave this temp
        # file behind; the published state.json is always the last complete
        # snapshot.
        for stale in (self.tmp_path,):
            try:
                stale.unlink()
            except FileNotFoundError:
                pass

        self.retain = retain
        self.devices = list(devices)
        self.next_ticket = 1
        self.next_frame = 1
        self.frames = {}
        self.log_seq = 0
        self.devs = {name: DeviceJournal(name=name) for name in self.devices}
        # Probes whose calibration is durably prepared but not yet published.
        # Requests involving them are refused with ``calibration_pending``
        # without holding up unrelated probes.  The set is in-memory only: a
        # crash before publication discards the preparation (the ``p`` log
        # record is ignored on replay), so a restart resumes the last
        # published mapping and clears the pending state.
        self.pending = set()
        # Serializes append-only log numbering and snapshot compaction so a
        # calibration preparation on one probe never blocks another probe's
        # capture behind the registry lock.
        self._lock = RLock()

        if self.state_path.exists():
            self._load()
        else:
            # Publish the agreed configuration before serving any request.
            self.save()
        self._replay_log()
        # Fold replayed records (and any stale temp/partial log bytes) into a
        # fresh snapshot before serving.
        self.save()

    # ---- serialization -------------------------------------------------

    def _device_state(self, dev):
        return {
            'seq': dev.seq,
            'ack': dev.ack,
            'ticket': dev.ticket,
            'rows': dev.rows,
            'clock': dev.clock.to_state(),
        }

    def serialize(self):
        return {
            'version': JOURNAL_VERSION,
            'retain': self.retain,
            'devices': self.devices,
            'next_ticket': self.next_ticket,
            'next_frame': self.next_frame,
            'frames': {str(fid): [[d, s] for d, s in members]
                       for fid, members in self.frames.items()},
            'log_seq': self.log_seq,
            'devs': {name: self._device_state(dev) for name, dev in self.devs.items()},
        }

    def _load(self):
        try:
            with open(self.state_path, 'rb') as handle:
                data = json.loads(handle.read().decode('utf-8'))
        except (OSError, ValueError) as error:
            raise JournalConfigError(f'cannot read journal state {self.state_path}: {error}')

        if data.get('version') not in (1, 2):
            raise JournalConfigError('unsupported journal version')
        if data.get('retain') != self.retain or list(data.get('devices', [])) != self.devices:
            raise JournalConfigError(
                'journal directory was created with a different device list or --retain; '
                'restart with the same directory and configuration'
            )
        self.next_ticket = int(data.get('next_ticket', 1))
        self.next_frame = int(data.get('next_frame', 1))
        self.log_seq = int(data.get('log_seq', 0))
        raw_frames = data.get('frames', {})
        if not isinstance(raw_frames, dict):
            raise JournalConfigError('invalid persisted frames')
        for fid, members in raw_frames.items():
            if not isinstance(members, list):
                raise JournalConfigError('invalid persisted frame members')
            self.frames[int(fid)] = [[str(d), int(s)] for d, s in members]
        raw_devs = data.get('devs', {})
        for name in self.devices:
            raw = raw_devs.get(name)
            if not isinstance(raw, dict):
                raise JournalConfigError(f'journal state missing device {name!r}')
            dev = self.devs[name]
            dev.seq = int(raw.get('seq', 0))
            dev.ack = int(raw.get('ack', 0))
            ticket = raw.get('ticket')
            if ticket is not None:
                if (not isinstance(ticket, dict) or type(ticket.get('id')) is not int
                        or type(ticket.get('after')) is not int
                        or type(ticket.get('last')) is not int):
                    raise JournalConfigError(f'invalid persisted ticket for {name!r}')
                dev.ticket = {
                    'id': ticket['id'],
                    'after': ticket['after'],
                    'last': ticket['last'],
                }
            rows = raw.get('rows', [])
            if not isinstance(rows, list):
                raise JournalConfigError(f'invalid persisted rows for {name!r}')
            dev.rows = [[int(row[0]), int(row[1]), int(row[2]), int(row[3])]
                        for row in rows]
            dev.clock = Clock.from_state(raw.get('clock', {}))

    def _replay_log(self):
        try:
            raw = self.log_path.read_bytes()
        except FileNotFoundError:
            return
        except OSError as error:
            raise JournalConfigError(f'cannot read journal log {self.log_path}: {error}')
        pending = {}
        for line in raw.split(b'\n'):
            if not line:
                continue
            try:
                record = json.loads(line.decode('utf-8'))
            except (ValueError, UnicodeDecodeError):
                continue  # torn tail from a killed append
            if not isinstance(record, dict):
                continue
            if 'm' in record:
                pending[record.get('n')] = record['m']
            elif record.get('c') and record.get('n') in pending:
                number = record.get('n')
                mutation = pending.pop(number)
                if type(number) is int and number > self.log_seq:
                    try:
                        self._apply_mutation(mutation)
                    except (ValueError, KeyError, TypeError, IndexError) as error:
                        raise JournalConfigError(f'invalid journal log record: {error}')
                    self.log_seq = number

    def _apply_mutation(self, mutation):
        op = mutation[0]
        if op == 'c':
            _, name, seq, tick, time, generation = mutation
            dev = self.devs[name]
            dev.seq = seq
            dev.rows.append([seq, tick, time, generation])
            dev.clock.last_tick, dev.clock.last_time = tick, time
        elif op == 'r':
            _, name, state = mutation
            self.devs[name].clock = Clock.from_state(state)
        elif op == 'p':
            # A durable calibration *preparation* only.  It is intentionally
            # not applied on replay: a crash after the preparation but before
            # the publication (:meth:`publish_reload`) leaves the previously
            # confirmed mapping, generation and progress intact.
            pass
        elif op == 'o':
            _, name, ticket_id, after, last, next_ticket = mutation
            self.devs[name].ticket = {'id': ticket_id, 'after': after, 'last': last}
            self.next_ticket = next_ticket
        elif op == 'a':
            _, name, through = mutation
            dev = self.devs[name]
            dev.ack = max(dev.ack, through)
            self._compact(dev)
        elif op == 'x':
            _, name = mutation
            dev = self.devs[name]
            dev.ticket = None
            self._compact(dev)
        elif op == 'f':
            _, frame_id, rows, next_frame = mutation
            members = []
            for name, seq, tick, time, generation in rows:
                dev = self.devs[name]
                dev.seq = seq
                dev.rows.append([seq, tick, time, generation])
                dev.clock.last_tick, dev.clock.last_time = tick, time
                members.append([name, seq])
            self.frames[frame_id] = members
            self.next_frame = next_frame
        elif op == 'k':
            _, frame_id, acks = mutation
            for name, seq in acks.items():
                dev = self.devs[name]
                dev.ack = max(dev.ack, seq)
                self._compact(dev)
            self.frames.pop(frame_id, None)
        else:
            raise ValueError(f'unknown journal mutation {op!r}')

    def save(self, pre_replace=None):
        """Durably publish the current state as a snapshot.

        ``pre_replace`` runs after the temp snapshot is fully written and
        fsynced but before the atomic rename.  Once the rename is durable the
        append-only log (whose records are all included in this snapshot) is
        truncated.
        """
        with self._lock:
            payload = json.dumps(self.serialize(), separators=(',', ':')).encode('utf-8')
            fd = os.open(str(self.tmp_path), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o644)
            try:
                self._write_all(fd, payload)
                os.fsync(fd)
            finally:
                os.close(fd)
            if pre_replace is not None:
                pre_replace()
            os.replace(str(self.tmp_path), str(self.state_path))
            self._fsync_directory()
            self._truncate_log()

    @staticmethod
    def _write_all(fd, payload):
        view = memoryview(payload)
        while view:
            written = os.write(fd, view)
            view = view[written:]

    def _truncate_log(self):
        try:
            fd = os.open(str(self.log_path), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o644)
        except OSError:
            return
        try:
            os.fsync(fd)
        except OSError:
            pass
        finally:
            os.close(fd)
        self._fsync_directory()

    def _commit_mutation(self, mutation, pause_flag=None, pause_point=None,
                         after_commit_flag=None, compact=True):
        """Append a mutation and durably publish it.

        The pending line is written first; ``pause_point`` is the exact
        not-yet-published fault window.  Only after the commit line is fsynced
        does the mutation become effective.  ``after_commit_flag`` pauses
        after that durability point but before the caller sends its reply.

        The journal lock serializes log numbering across callers that do not
        share the registry lock (a calibration preparation on one probe runs
        without it so other probes keep sampling).  ``compact=False`` lets
        such a caller append without rewriting a snapshot that other live
        descriptors may be mutating; the next regular commit folds the log.
        """
        with self._lock:
            number = self.log_seq + 1
            pending = (json.dumps({'n': number, 'm': mutation}, separators=(',', ':'))
                       + '\n').encode('utf-8')
            commit = (json.dumps({'n': number, 'c': 1}, separators=(',', ':'))
                      + '\n').encode('utf-8')
            fd = os.open(str(self.log_path), os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o644)
            try:
                self._write_all(fd, pending)
                if pause_point is not None:
                    fault_hook(pause_flag, pause_point)
                self._write_all(fd, commit)
                os.fsync(fd)
            finally:
                os.close(fd)
            self.log_seq = number
            if after_commit_flag is not None:
                # Durable (fsynced) but the success reply is not out yet; a SIGKILL
                # here must leave the mutation recovered on restart.
                fault_hook(after_commit_flag, 'after_commit')
            if compact:
                self._maybe_compact()

    def _maybe_compact(self):
        try:
            size = self.log_path.stat().st_size
        except OSError:
            return
        if size > self.COMPACT_BYTES:
            self.save()

    def _fsync_directory(self):
        try:
            fd = os.open(str(self.dir), os.O_RDONLY)
        except OSError:
            return
        try:
            os.fsync(fd)
        except OSError:
            pass
        finally:
            os.close(fd)

    # ---- quota and capture ---------------------------------------------

    def check_capacity(self, device):
        dev = self.devs[device]
        if dev.seq - dev.ack >= self.retain:
            raise ValueError('archive_full')

    def record_capture(self, device, tick, time, generation, pause_flag):
        """Assign the next per-probe seq, store the row and commit durably."""
        with self._lock:
            dev = self.devs[device]
            dev.seq += 1
            row = [dev.seq, tick, time, generation]
            dev.rows.append(row)
            self._commit_mutation(
                ['c', device, dev.seq, tick, time, generation],
                after_commit_flag=pause_flag)
            return row

    def begin_reload(self, device, planned, pause_flag):
        """Durably prepare a calibration without making it effective.

        Appends and fsyncs a ``p`` record carrying the exact planned
        mapping/generation.  The probe keeps running its published mapping;
        after a crash the preparation is ignored on replay (see
        :meth:`_apply_mutation`) so the previous state is restored.  The
        optional fault hook fires only after the preparation is durable, with
        no journal or registry lock held, so a concurrent capture on an
        unrelated probe is never blocked by the crash-injection pause.
        """
        self._commit_mutation(['p', device, planned.to_state()], compact=False)
        if pause_flag is not None:
            fault_hook(pause_flag, 'before_commit')

    def publish_reload(self, device, planned):
        """Make a durably prepared calibration effective and clear pending."""
        # The prepared record is already durable; the published ``r`` record
        # makes the new mapping the recovered state on restart.
        self._commit_mutation(['r', device, planned.to_state()])

    def record_reload(self, device, clock):
        with self._lock:
            self._commit_mutation(['r', device, clock.to_state()])

    def persist(self):
        self.save()

    # ---- export handoff ------------------------------------------------

    def _ticket_for(self, device, export):
        dev = self.devs[device]
        if type(export) is not int:
            raise ValueError('invalid export ticket number')
        ticket = dev.ticket
        if ticket is None or ticket['id'] != export:
            raise ValueError('unknown or closed export ticket')
        return ticket

    @staticmethod
    def _compact(dev):
        ticket = dev.ticket
        kept = []
        for row in dev.rows:
            seq = row[0]
            if seq > dev.ack:
                kept.append(row)
            elif ticket is not None and ticket['after'] < seq <= ticket['last']:
                # The open ticket's fixed view stays re-readable even for
                # rows the archiver has already acknowledged.
                kept.append(row)
        dev.rows = kept

    def _first_unarchived_frame_seq(self, device):
        """Smallest stored (unacknowledged) frame-member seq for ``device``."""
        best = None
        for members in self.frames.values():
            for name, seq in members:
                if name == device and (best is None or seq < best):
                    best = seq
        return best

    def export_open(self, device):
        dev = self.devs[device]
        if dev.ticket is not None:
            raise ValueError('an export ticket is already open for this device')
        # The ticket only covers independent samples that precede the probe's
        # earliest unarchived whole-frame member, so a ticket can never
        # acknowledge past a frame that is still waiting for ``frame_ack``.
        last = dev.seq
        boundary = self._first_unarchived_frame_seq(device)
        if boundary is not None:
            last = min(last, boundary - 1)
        last = max(last, dev.ack)
        ticket_id = self.next_ticket
        self.next_ticket += 1
        dev.ticket = {'id': ticket_id, 'after': dev.ack, 'last': last}
        self._commit_mutation(
            ['o', device, ticket_id, dev.ack, last, self.next_ticket])
        return {'export': ticket_id, 'after': dev.ack, 'last': last}

    def export_read(self, device, message):
        ticket = self._ticket_for(device, message.get('export'))
        after = message.get('after')
        limit = message.get('limit')
        if type(after) is not int or after < 0:
            raise ValueError('invalid read cursor')
        if type(limit) is not int or not 1 <= limit <= MAX_READ_LIMIT:
            raise ValueError('limit must be an integer in [1, 64]')
        start = ticket['after']
        end = ticket['last']
        if not start <= after <= end:
            raise ValueError('read cursor is outside the export window')
        dev = self.devs[device]
        rows = []
        for row in dev.rows:
            seq = row[0]
            if seq > after and seq <= end:
                rows.append([seq, row[1], row[2], row[3]])
                if len(rows) == limit:
                    break
        return {'rows': rows}

    def export_ack(self, device, message):
        ticket = self._ticket_for(device, message.get('export'))
        through = message.get('through')
        if type(through) is not int:
            raise ValueError('invalid acknowledgement cursor')
        start = ticket['after']
        end = ticket['last']
        if not start <= through <= end:
            raise ValueError('acknowledgement is outside the export window')
        dev = self.devs[device]
        # Acknowledgements are monotone prefixes; a repeated or lower valid
        # cursor never regresses the cumulative watermark.
        new_ack = max(dev.ack, through)
        dev.ack = new_ack
        self._compact(dev)
        self._commit_mutation(
            ['a', device, new_ack],
            pause_flag=message.get('_pause'), pause_point='before_commit')
        return {'through': new_ack}

    def export_close(self, device, message):
        self._ticket_for(device, message.get('export'))
        dev = self.devs[device]
        dev.ticket = None  # the id is invalid immediately and never reused
        self._compact(dev)
        self._commit_mutation(['x', device])
        return {'closed': True}

    # ---- whole-frame collection ----------------------------------------

    def frame_plan(self, members):
        """Validate a whole-frame request without mutating any probe.

        ``members`` is the already-validated list of ``(device, tick)`` in
        request order.  Every member must be legal against its probe's current
        mapping/progress, and the request must fit every probe's quota.  A
        probe appearing more than once is checked against its own planned
        progress so the check matches the eventual commit.
        """
        planned = {}
        counts = {}
        for device, tick in members:
            dev = self.devs[device]
            counts[device] = counts.get(device, 0) + 1
            clock = planned.get(device)
            if clock is None:
                clock = Clock.from_state(dev.clock.to_state())
                planned[device] = clock
            tick, time = clock.plan(tick)
            clock.commit(tick, time)
        for device, count in counts.items():
            dev = self.devs[device]
            if dev.seq + count - dev.ack > self.retain:
                raise ValueError('archive_full')
        return planned

    def frame_capture(self, members, pause_flag=None):
        """Assign seqs and commit one whole frame atomically.

        Returns ``(frame_id, rows)`` where each row is
        ``[device, seq, tick, time, generation]``.  The caller guarantees that
        :meth:`frame_plan` succeeded; this method plans against throwaway clock
        copies first so no probe is touched if anything is refused.
        """
        planned = {}
        steps = []
        for device, tick in members:
            clock = planned.get(device)
            if clock is None:
                clock = Clock.from_state(self.devs[device].clock.to_state())
                planned[device] = clock
            tick, time = clock.plan(tick)
            clock.commit(tick, time)
            steps.append((device, tick, time, clock.generation))

        frame_id = self.next_frame
        next_frame = frame_id + 1
        records = []
        out = []
        for device, tick, time, generation in steps:
            dev = self.devs[device]
            dev.clock.commit(tick, time)
            dev.seq += 1
            dev.rows.append([dev.seq, tick, time, generation])
            records.append([device, dev.seq, tick, time, generation])
            out.append([device, dev.seq, tick, time, generation])
        self.frames[frame_id] = [[rec[0], rec[1]] for rec in records]
        self.next_frame = next_frame
        self._commit_mutation(
            ['f', frame_id, records, next_frame], after_commit_flag=pause_flag)
        return frame_id, out

    def _frame_deliverable(self, members):
        for device, seq in members:
            if self.devs[device].ack < seq - 1:
                return False
        return True

    def frame_next(self):
        for frame_id in sorted(self.frames):
            members = self.frames[frame_id]
            if not self._frame_deliverable(members):
                continue
            rows = []
            for device, seq in members:
                for row in self.devs[device].rows:
                    if row[0] == seq:
                        rows.append([device, seq, row[1], row[2], row[3]])
                        break
            return {'frame': frame_id, 'rows': rows}
        return {'frame': None}

    def frame_ack(self, message):
        frame_id = message.get('frame')
        if type(frame_id) is not int or frame_id < 1:
            raise ValueError('invalid frame number')
        members = self.frames.get(frame_id)
        if members is None:
            raise ValueError('unknown or already acknowledged frame')
        if not self._frame_deliverable(members):
            raise ValueError('frame is not yet deliverable')
        acks = {}
        for device, seq in members:
            dev = self.devs[device]
            dev.ack = max(dev.ack, seq)
            acks[device] = dev.ack
            self._compact(dev)
        self.frames.pop(frame_id, None)
        self._commit_mutation(
            ['k', frame_id, acks],
            pause_flag=message.get('_pause'), pause_point='before_commit')
        return {'acked': True}


class Registry:
    def __init__(self, devices, journal=None):
        self.journal = journal
        if journal is not None:
            # The persisted Clock objects are the live ones so the existing
            # capture/reload logic validates against restored progress.
            self.clocks = {name: journal.devs[name].clock for name in devices}
        else:
            self.clocks = {name: Clock() for name in devices}
        self.lock = Lock()
        self.pairs = PairManager()
        # Exactly one binary burst upload may be in flight process-wide.
        self.burst_slot = BurstSlot()
        # Optional pause hook used by the handoff candidate's trial run.  It is
        # invoked after a legal capture has mutated clock/window state and the
        # reply has been computed but before the reply reaches the probe.
        self.trial_gate = None

    def snapshot(self):
        """Return a JSON-serializable, lock-consistent copy of all live state.

        Used by the handoff supervisor to seed a fresh candidate subprocess
        with the exact clocks, calibration generations and open pair window
        of the current generation.
        """
        with self.lock:
            window = self.pairs.current
            pair_data = None
            if window is not None:
                pair_data = {
                    'wid': window.wid,
                    'left': window.left,
                    'right': window.right,
                    'end': window.end,
                    'tolerance': window.tolerance,
                    'samples': [list(window.samples[0]), list(window.samples[1])],
                    'crossed': list(window.crossed),
                    'state': window.state,
                    'result': window.result,
                }
            return {
                'devices': list(self.clocks.keys()),
                'clocks': {name: clock.to_state() for name, clock in self.clocks.items()},
                'next_window': self.pairs.next_window,
                'pair': pair_data,
            }

    def restore_snapshot(self, data):
        """Replace this registry's state with a :meth:`snapshot` payload."""
        with self.lock:
            self.clocks = {
                name: Clock.from_state(state)
                for name, state in data.get('clocks', {}).items()
            }
            manager = PairManager()
            manager.next_window = int(data.get('next_window', 0))
            raw_pair = data.get('pair')
            if isinstance(raw_pair, dict):
                raw_samples = raw_pair.get('samples', [[], []])
                window = PairWindow(
                    wid=int(raw_pair['wid']),
                    left=raw_pair['left'],
                    right=raw_pair['right'],
                    end=int(raw_pair['end']),
                    tolerance=int(raw_pair['tolerance']),
                    samples=[[list(row) for row in raw_samples[0]],
                             [list(row) for row in raw_samples[1]]],
                    crossed=[bool(raw_pair.get('crossed', [False, False])[i])
                             for i in range(2)],
                    state=raw_pair.get('state', 'open'),
                    result=raw_pair.get('result'),
                )
                manager.current = window
            self.pairs = manager

    def _frame_members(self, samples):
        """Validate the ``samples`` payload into ordered ``(device, tick)``."""
        if not isinstance(samples, list) or not 2 <= len(samples) <= MAX_FRAME_MEMBERS:
            raise ValueError('frame_capture requires samples as 2 to 8 [device, tick] pairs')
        members = []
        seen = set()
        for sample in samples:
            if (not isinstance(sample, (list, tuple)) or len(sample) != 2):
                raise ValueError('each frame sample must be [device, tick]')
            device, tick = sample
            if type(device) is not str or device not in self.clocks:
                raise ValueError('unknown device in frame_capture')
            if device in seen:
                raise ValueError('frame_capture devices must be distinct')
            seen.add(device)
            members.append((device, tick))
        return members

    # ---- binary burst upload -------------------------------------------

    def validate_burst_header(self, message):
        """Validate a ``burst_open`` JSON header.

        Returns ``(device, expected, first, count)``.  Raises ``ValueError``
        for a malformed header (unknown probe, wrong types, coordinates or
        count outside the agreed range).  A generation mismatch is reported
        by the caller as ``stale_generation`` before the slot is claimed.
        """
        if not isinstance(message, dict):
            raise ValueError('burst_open requires a JSON object')
        device = message.get('device')
        if type(device) is not str or device not in self.clocks:
            raise ValueError('unknown device in burst_open')
        expected = message.get('expected')
        if type(expected) is not int:
            raise ValueError('expected calibration generation must be an integer')
        first = coordinate(message.get('first'))
        count = message.get('count')
        if type(count) is not int or not MIN_BURST_COUNT <= count <= MAX_BURST_COUNT:
            raise ValueError(
                f'count must be an integer in [{MIN_BURST_COUNT}, {MAX_BURST_COUNT}]')
        return device, expected, first, count

    def confirm_burst(self, device, expected, first, count, block):
        """Atomically confirm a fully received, block-validated burst.

        The whole batch is applied in request order under the registry lock,
        exactly as if the recorder had sent ``count`` ordinary ``capture``
        requests at one instant: the current affine mapping and progress are
        used, in-window samples are appended to the active pair window and
        cross-tail state advances.  Any refusal rolls the speculative
        application back completely, so a failed batch leaves clock
        progress, cross-window flags and window sample counts untouched.

        The hot loop is inlined and works on local coefficients because a
        maximum block has over a million readings and the lock is shared with
        every concurrent JSON capture; the block-level scan already proved
        the CRC, positive deltas and coordinate range, so the loop only
        repeats the progress/time/window rules of a single ``capture``.
        """
        with self.lock:
            clock = self.clocks[device]
            # Priority after bad_block: a generation that moved while the
            # block was streaming invalidates the whole batch.
            if type(expected) is not int or expected != clock.generation:
                return {'error': 'stale_generation'}

            window = self.pairs.current
            side = -1
            if window is not None and window.state in ('open', 'computing'):
                if device == window.left:
                    side = 0
                elif device == window.right:
                    side = 1

            samples = window.samples[side] if side >= 0 else None
            saved_sample_len = len(samples) if samples is not None else 0
            saved_crossed = list(window.crossed) if window is not None else None
            saved_last_tick = clock.last_tick
            saved_last_time = clock.last_time

            rate = clock.rate
            offset = clock.offset
            num_rate = rate.numerator
            den_rate = rate.denominator
            num_off = offset.numerator
            den_off = offset.denominator
            rational_den = den_rate * den_off
            generation = clock.generation
            window_end = window.end if window is not None else 0
            max_samples = MAX_WINDOW_SAMPLES
            coordinate_limit = LIMIT

            hasher = hashlib.sha256()
            # Hash the u64 times in fixed-size chunks so the million-pack
            # path never allocates a fresh bytes object per reading and the
            # digest buffer stays bounded (64 KiB).
            hash_chunk = bytearray(8 * BURST_HASH_CHUNK)
            pack_into = struct.pack_into
            chunk_pos = 0

            view = memoryview(block)
            delta_view = view[:4 * (count - 1)]
            tick = first
            last_tick = clock.last_tick
            last_time = clock.last_time

            def rollback():
                clock.last_tick = saved_last_tick
                clock.last_time = saved_last_time
                if samples is not None and len(samples) > saved_sample_len:
                    del samples[saved_sample_len:]
                if window is not None and saved_crossed is not None:
                    window.crossed[:] = saved_crossed

            try:
                # First reading (the header tick); the remaining readings are
                # reconstructed from the streamed deltas below.
                if tick <= last_tick:
                    raise _BurstConflict
                numerator = (num_rate * den_off * tick
                             + num_off * den_rate)
                mapped = (numerator // rational_den if numerator >= 0
                          else -((-numerator) // rational_den))
                if not last_time < mapped < coordinate_limit:
                    raise _BurstConflict
                in_page = side >= 0 and mapped <= window_end
                if in_page and len(samples) >= max_samples:
                    raise _BurstWindowFull
                last_tick, last_time = tick, mapped
                pack_into('>Q', hash_chunk, 8 * chunk_pos, mapped)
                chunk_pos += 1
                if chunk_pos == BURST_HASH_CHUNK:
                    hasher.update(hash_chunk)
                    chunk_pos = 0
                if in_page:
                    samples.append([tick, mapped, generation])
                elif side >= 0 and mapped > window_end:
                    window.crossed[side] = True

                for (delta,) in struct.iter_unpack('>I', delta_view):
                    tick += delta
                    if tick <= last_tick:
                        raise _BurstConflict
                    numerator = (num_rate * den_off * tick
                                 + num_off * den_rate)
                    mapped = (numerator // rational_den if numerator >= 0
                              else -((-numerator) // rational_den))
                    if not last_time < mapped < coordinate_limit:
                        raise _BurstConflict
                    in_page = side >= 0 and mapped <= window_end
                    if in_page and len(samples) >= max_samples:
                        raise _BurstWindowFull
                    last_tick, last_time = tick, mapped
                    pack_into('>Q', hash_chunk, 8 * chunk_pos, mapped)
                    chunk_pos += 1
                    if chunk_pos == BURST_HASH_CHUNK:
                        hasher.update(hash_chunk)
                        chunk_pos = 0
                    if in_page:
                        samples.append([tick, mapped, generation])
                    elif side >= 0 and mapped > window_end:
                        window.crossed[side] = True
            except _BurstConflict:
                rollback()
                return {'error': 'capture_conflict'}
            except _BurstWindowFull:
                rollback()
                return {'error': 'window_full'}

            if chunk_pos:
                hasher.update(hash_chunk[:8 * chunk_pos])
            clock.last_tick = last_tick
            clock.last_time = last_time
            return {
                'count': count,
                'last_tick': last_tick,
                'last_time': last_time,
                'generation': generation,
                'sha256': hasher.hexdigest(),
            }

    def apply(self, message):
        if not isinstance(message, dict):
            raise ValueError('expected request object')
        op = message.get('op')
        if op == 'pair_open':
            return self.pairs.open(message, self)
        if op == 'pair_finish':
            return self.pairs.finish(message, self)

        if op in ('frame_capture', 'frame_next', 'frame_ack'):
            if self.journal is None:
                raise ValueError('frame operations require --journal')
            with self.lock:
                journal = self.journal
                if op == 'frame_next':
                    return journal.frame_next()
                if op == 'frame_ack':
                    return journal.frame_ack(message)
                members = self._frame_members(message.get('samples'))
                # A pending calibration on any member refuses the whole frame
                # before progress, quota or generation checks; no member is
                # confirmed on its own.
                pending = journal.pending
                if pending and any(name in pending for name, _tick in members):
                    return {'error': 'calibration_pending'}
                journal.frame_plan(members)  # non-mutating legality + quota check
                # Commit the whole frame durably before replying (may pause at
                # after_commit under the fault fixture).
                frame_id, rows = journal.frame_capture(
                    members, pause_flag=message.get('_pause'))
                return {'frame': frame_id, 'rows': rows}

        device = message.get('device')
        if not isinstance(device, str) or device not in self.clocks:
            raise ValueError('unknown device')

        if self.journal is not None and op in (
                'export_open', 'export_read', 'export_ack', 'export_close'):
            with self.lock:
                journal = self.journal
                if op == 'export_open':
                    return journal.export_open(device)
                if op == 'export_read':
                    return journal.export_read(device, message)
                if op == 'export_ack':
                    return journal.export_ack(device, message)
                return journal.export_close(device, message)

        if op == 'reload' and self.journal is not None:
            # Journal mode persists the calibration in two phases so the
            # durable write only blocks this probe, never unrelated captures.
            return self._journal_reload(device, message)

        with self.lock:
            clock = self.clocks[device]
            if op == 'capture':
                if self.journal is not None and device in self.journal.pending:
                    # A calibration for this probe is prepared but not yet
                    # published: refuse before progress/quota checks and leave
                    # no sample, quota slot or frame number behind.
                    return {'error': 'calibration_pending'}
                # plan() is non-mutating: duplicate/non-advancing ticks and
                # bad coordinates are refused before any state changes.
                tick, time = clock.plan(message.get('tick'))

                window = self.pairs.current
                side = -1
                if window is not None and window.state in ('open', 'computing'):
                    if device == window.left:
                        side = 0
                    elif device == window.right:
                        side = 1

                in_pair_page = side >= 0 and time <= window.end
                if in_pair_page and len(window.samples[side]) >= MAX_WINDOW_SAMPLES:
                    # Refuse before committing: original progress stays put.
                    raise ValueError('window sample limit reached')

                if self.journal is not None:
                    # Quota refusal happens before the clock/seq advance.
                    self.journal.check_capacity(device)

                clock.commit(tick, time)
                generation = clock.generation
                if self.journal is not None:
                    # Durable row + collection progress; may pause at
                    # after_commit under the fault fixture.
                    self.journal.record_capture(
                        device, tick, time, generation, message.get('_pause'))

                if in_pair_page:
                    # Preserve exactly the tick/time/generation of this success.
                    window.samples[side].append([tick, time, generation])
                elif side >= 0 and time > window.end:
                    window.crossed[side] = True
                reply = {'time': time, 'generation': generation}
                if self.trial_gate is not None:
                    # Candidate trial point: state is already advanced and the
                    # reply is computed; the gate emits the control trial line
                    # and blocks until the candidate is killed.
                    self.trial_gate(device, tick, reply)
                return reply

            if op == 'reload':
                result = clock.reload(message.get('expected'), message.get('anchors'))
                return result

            raise ValueError('unknown operation')

    def _journal_reload(self, device, message):
        """Two-phase durable calibration for one probe (journal mode).

        The legality check and the pending marker are taken under the
        registry lock, the durable preparation (fsynced append plus the
        optional ``before_commit`` fault pause) runs without it, and the
        publication takes it again.  Unrelated probes therefore keep their
        short critical section instead of waiting behind this calibration's
        disk write.  The pending marker makes every request touching this
        probe reply ``calibration_pending`` for the whole window.
        """
        journal = self.journal
        pending = journal.pending

        def refuse_if_pending():
            if device in pending:
                return {'error': 'calibration_pending'}
            return None

        with self.lock:
            refusal = refuse_if_pending()
            if refusal is not None:
                return refusal
            clock = self.clocks[device]
            # Validate against the currently published mapping.  A stale or
            # malformed request leaves no preparation behind.
            planned = clock.plan_reload(
                message.get('expected'), message.get('anchors'))
            # From here until publication this probe is pending.  The marker
            # is set under the lock before the durable write begins, so no
            # capture can be confirmed against the old mapping in the gap.
            pending.add(device)

        # Durable preparation only (this may pause under the fault fixture);
        # the registry lock is free so unrelated probes keep sampling.
        try:
            journal.begin_reload(device, planned, message.get('_pause'))
        except BaseException:
            # A failed preparation never became effective; clear the marker so
            # the probe is not wedged pending forever.
            with self.lock:
                pending.discard(device)
            raise

        with self.lock:
            # Another request cannot alter this probe while it is pending, so
            # the prepared plan is still exactly what we validated.
            clock = self.clocks[device]
            clock.apply_state(planned)
            journal.publish_reload(device, planned)
            pending.discard(device)
            return {'generation': clock.generation}


class Connection(socketserver.StreamRequestHandler):
    def handle(self):
        while line := self.rfile.readline(2049):
            if len(line) > 2048 or not line.endswith(b'\n'):
                self.reply({'error': 'invalid request size'})
                break
            try:
                message = json.loads(line)
                if isinstance(message, dict) and message.get('op') == 'burst_open':
                    # The burst handler owns the connection until its terminal
                    # JSON line; it returns False only when the TCP session is
                    # gone and the outer loop must stop.
                    if not self.handle_burst(message):
                        break
                    continue
                result = self.server.registry.apply(message)
            except (ValueError, RecursionError) as error:
                result = {'error': str(error)}
            try:
                self.reply(result)
            except OSError:
                break

    def handle_burst(self, message):
        """Run one ``burst_open`` -> ready -> binary block -> JSON result.

        The connection stays on the line-JSON protocol for every header
        rejection and every terminal block result, so a JSON request pipelined
        immediately after the CRC is read by the normal loop afterwards.
        Returns ``True`` when the JSON loop may continue and ``False`` when
        the connection must be closed.
        """
        registry = self.server.registry

        # Burst is defined for the in-process (journal-free) normal startup
        # mode; the persistent archive has its own atomic whole-frame path.
        if registry.journal is not None:
            self._reply_burst({'error': 'burst requires plain startup mode'})
            return True

        try:
            device, expected, first, count = registry.validate_burst_header(message)
        except ValueError as error:
            self._reply_burst({'error': str(error)})
            return True

        clock = registry.clocks[device]
        if expected != clock.generation:
            # The code was already stale before any binary byte arrived.
            self._reply_burst({'error': 'stale_generation'})
            return True

        slot = registry.burst_slot
        if not slot.try_acquire():
            self._reply_burst({'error': 'burst upload already in progress'})
            return True

        try:
            try:
                self._reply_burst({'status': 'ready'})
            except OSError:
                return False

            # Exactly 4*count bytes: count-1 u32 deltas plus the u32 CRC.
            try:
                block = self._read_exact(4 * count)
            except (OSError, EOFError):
                # Peer went away before the full block: confirm nothing and
                # let the finally block free the upload quota.
                return False

            error = validate_burst_block(block, count, first)
            if error is not None:
                self._reply_burst({'error': error})
                return True

            result = registry.confirm_burst(
                device, expected, first, count, block)
            self._reply_burst(result)
            return True
        except OSError:
            return False
        finally:
            slot.release()

    def _read_exact(self, size):
        """Read exactly ``size`` bytes from the buffered request stream.

        Fills a single bytearray via ``readinto`` so a maximum block (~4 MiB)
        never creates a list of chunks or a duplicated join buffer.  Raises
        ``EOFError`` on a clean short read and lets ``OSError`` propagate.
        """
        block = bytearray(size)
        view = memoryview(block)
        position = 0
        while position < size:
            read = self.rfile.readinto(view[position:])
            if not read:
                raise EOFError('short burst block')
            position += read
        return block

    def _reply_burst(self, result):
        # Keep write failures visible to the caller (handle_burst catches them
        # and tears the dead session down); reply() uses the unbuffered
        # socket writer, so the line is emitted atomically.
        self.wfile.write(json.dumps(result).encode() + b'\n')

    def reply(self, result):
        self.wfile.write(json.dumps(result).encode() + b'\n')


class Server(socketserver.ThreadingTCPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, port, devices, journal=None):
        self.registry = Registry(devices, journal)
        super().__init__(('127.0.0.1', port), Connection)


# ===========================================================================
# Online generation handoff (--handoff PATH, journal-free mode only)
#
# The launched entry process (Supervisor) owns the TCP listening socket and
# the line-JSON Unix control socket.  Every generation is a separate worker
# subprocess running the same Registry/protocol code.  Accepted probe TCP
# sockets are passed to the current worker with SCM_RIGHTS, so the probe data
# path stays kernel-to-worker and the entry process never buffers traffic.
#
# A successful handoff migrates every live probe connection (including bytes
# already read into the worker's small line buffer) to the candidate at a
# per-connection safe point.  A pause handoff mirrors the first legal trial
# capture to the candidate while the old worker keeps the authoritative
# request deferred; killing the candidate makes the old worker apply and
# answer that request exactly once.
# ===========================================================================

class FdChannel:
    """A SOCK_STREAM socket carrying length-framed JSON metadata + bytes and,
    for every frame, exactly one file descriptor via SCM_RIGHTS.

    Frames look like ``[u32 meta_len][meta utf-8][u32 data_len][data]`` and
    each ``send_frame`` attaches one fd.  The reader thread reassembles the
    byte stream and pairs received fds FIFO with completed frames (the kernel
    preserves send/ancillary ordering on a connected Unix stream socket).
    """

    def __init__(self, sock, on_frame=None):
        self.sock = sock
        self.on_frame = on_frame
        self._buf = b''
        self._fd_queue = []
        self._send_lock = Lock()
        self._thread = Thread(target=self._read_loop, name='fd-channel', daemon=True)

    def start(self):
        self._thread.start()

    def send_frame_full(self, meta, data=b'', fd=None):
        if isinstance(meta, dict):
            meta = dict(meta)
            if fd is not None:
                # Marks that this frame's stream position carries one SCM_RIGHTS
                # fd, so the reader can pair the FIFO fd queue with frames even
                # when several recvmsg calls batch data/ancillary messages.
                meta['_f'] = 1
            meta = json.dumps(meta, separators=(',', ':')).encode('utf-8')
        elif isinstance(meta, (list,)):
            meta = json.dumps(meta, separators=(',', ':')).encode('utf-8')
        elif isinstance(meta, str):
            meta = meta.encode('utf-8')
        if isinstance(data, str):
            data = data.encode('utf-8')
        frame = struct.pack('>I', len(meta)) + meta + struct.pack('>I', len(data)) + data
        anc = [(socket.SOL_SOCKET, socket.SCM_RIGHTS, struct.pack('i', fd))] if fd is not None else []
        with self._send_lock:
            self.sock.sendmsg([frame], anc)

    def _read_loop(self):
        while True:
            try:
                data, ancdata, _flags, _addr = self.sock.recvmsg(
                    HANDOFF_READ_CHUNK, socket.CMSG_SPACE(4 * 256))
            except OSError:
                return
            if not data:
                return
            for level, ctype, cdata in ancdata:
                if level == socket.SOL_SOCKET and ctype == socket.SCM_RIGHTS:
                    for offset in range(0, len(cdata), 4):
                        self._fd_queue.append(struct.unpack('i', cdata[offset:offset + 4])[0])
            self._buf += data
            while True:
                frame = self._pop_frame()
                if frame is None:
                    break
                meta_bytes, payload = frame
                try:
                    meta = json.loads(meta_bytes.decode('utf-8'))
                except (ValueError, UnicodeDecodeError):
                    continue
                carries_fd = isinstance(meta, dict) and meta.pop('_f', 0) == 1
                fd = self._fd_queue.pop(0) if carries_fd and self._fd_queue else -1
                if self.on_frame is not None:
                    try:
                        self.on_frame(meta, payload, fd)
                    except Exception:  # a bad frame must not kill the reader
                        pass

    def _pop_frame(self):
        buf = self._buf
        if len(buf) < 4:
            return None
        meta_len = struct.unpack('>I', buf[:4])[0]
        if meta_len > (1 << 20) or len(buf) < 4 + meta_len + 4:
            return None
        pos = 4 + meta_len
        data_len = struct.unpack('>I', buf[pos:pos + 4])[0]
        if data_len > (1 << 24) or len(buf) < pos + 4 + data_len:
            return None
        meta = bytes(buf[4:pos])
        data = bytes(buf[pos + 4:pos + 4 + data_len])
        self._buf = buf[pos + 4 + data_len:]
        return meta, data


class CtlChannel:
    """JSON-lines channel over a Unix stream socket (control messages only)."""

    def __init__(self, sock, on_message=None, on_eof=None):
        self.sock = sock
        self.on_message = on_message
        self.on_eof = on_eof
        self._buf = b''
        self._write_lock = Lock()
        self._thread = Thread(target=self._read_loop, name='ctl-channel', daemon=True)

    def start(self):
        self._thread.start()

    def send_json(self, message):
        payload = (json.dumps(message, separators=(',', ':')) + '\n').encode('utf-8')
        with self._write_lock:
            self.sock.sendall(payload)

    def _read_loop(self):
        while True:
            try:
                chunk = self.sock.recv(HANDOFF_READ_CHUNK)
            except OSError:
                return
            if not chunk:
                if self.on_eof is not None:
                    self.on_eof()
                return
            self._buf += chunk
            while b'\n' in self._buf:
                line, self._buf = self._buf.split(b'\n', 1)
                line = line.strip()
                if not line:
                    continue
                try:
                    message = json.loads(line.decode('utf-8'))
                except (ValueError, UnicodeDecodeError):
                    continue
                if self.on_message is not None:
                    try:
                        self.on_message(message)
                    except Exception:
                        pass


def encode_line(line):
    return base64.b64encode(line).decode('ascii')


def decode_line(text):
    return base64.b64decode(text.encode('ascii'))


class WorkerSession:
    """One probe TCP connection served inside a worker subprocess."""

    def __init__(self, runtime, conn_id, sock, prefix=b''):
        self.runtime = runtime
        self.conn_id = conn_id
        self.sock = sock
        self.buf = bytearray(prefix)
        self.migrate = Event()
        self.handoff_done = Event()
        self.thread = Thread(target=self.run, name=f'probe-conn-{conn_id}', daemon=True)

    def start(self):
        self.thread.start()

    def _send_reply(self, result):
        self.sock.sendall(json.dumps(result).encode('utf-8') + b'\n')

    def _read_line(self):
        """Return one framed request line (with newline), None on EOF, or
        the sentinel ``MIGRATE`` when migration was requested."""
        while b'\n' not in self.buf:
            if self.migrate.is_set():
                return MIGRATE
            readable, _, _ = select.select([self.sock], [], [], 0.02)
            if not readable:
                continue
            try:
                chunk = self.sock.recv(HANDOFF_READ_CHUNK)
            except OSError:
                return None
            if not chunk:
                return None
            self.buf.extend(chunk)
            if b'\n' not in self.buf and len(self.buf) > MAX_REQUEST_LINE:
                return TOO_LONG
        newline = self.buf.index(b'\n') + 1
        line = bytes(self.buf[:newline])
        del self.buf[:newline]
        return line

    def run(self):
        try:
            # Candidate connections are attached with their transferred line
            # prefixes but stay gated until the entry re-syncs the final state
            # snapshot and activates the generation.
            self.runtime.activated.wait()
            while True:
                if self.migrate.is_set():
                    self._handoff()
                    return
                line = self._read_line()
                if line is None:
                    return  # clean peer EOF
                if line is MIGRATE:
                    self._handoff()
                    return
                if line is TOO_LONG or len(line) > MAX_REQUEST_LINE or not line.endswith(b'\n'):
                    try:
                        self._send_reply({'error': 'invalid request size'})
                    except OSError:
                        pass
                    return
                try:
                    message = json.loads(line)
                    # Pause-handoff trial interception: the first legal-ish
                    # capture after arming is mirrored to the candidate and
                    # stays unapplied here until the candidate's fate is known.
                    pending = self.runtime.intercept_trial(self, line, message)
                    if pending is not None:
                        pending['event'].wait(10.0)
                        result = self.runtime.registry.apply(json.loads(line))
                        self._send_reply(result)
                        continue
                    result = self.runtime.registry.apply(message)
                except (ValueError, RecursionError) as error:
                    result = {'error': str(error)}
                try:
                    self._send_reply(result)
                except OSError:
                    return
        except OSError:
            return
        finally:
            self.runtime.remove_session(self.conn_id, self)
            try:
                self.sock.close()
            except OSError:
                pass

    def _handoff(self):
        """Pass the live TCP fd plus any unconsumed bytes to the entry
        process, which forwards both to the replacement worker."""
        try:
            self.runtime.fdchan.send_frame_full(
                {'op': 'migrate_out', 'id': self.conn_id},
                bytes(self.buf), self.sock.fileno())
        except OSError:
            pass
        finally:
            self.handoff_done.set()


MIGRATE = object()
TOO_LONG = object()


class WorkerRuntime:
    """Worker-side runtime: registry plus handed probe connections."""

    def __init__(self, devices, ctl_fd, fd_fd, generation=0, auto_activate=False):
        self.devices = list(devices)
        self.generation = generation
        self.registry = Registry(self.devices)
        self.ctl_sock = socket.socket(fileno=ctl_fd)
        self.fd_sock = socket.socket(fileno=fd_fd)
        self.ctl = CtlChannel(self.ctl_sock, on_message=self.dispatch,
                              on_eof=self._entry_gone)
        self.fdchan = FdChannel(self.fd_sock, on_frame=self.on_fd_frame)
        self.sessions = {}
        self.sessions_lock = Lock()
        self.migrating = False
        self.trial_armed = False
        self.trial_consumed = False
        self.trial_pending = None
        # The first generation serves immediately; replacement candidates are
        # released only after the final state re-sync (see Supervisor).
        self.activated = Event()
        if auto_activate:
            self.activated.set()
        self._stop = Event()

    def start(self):
        self.ctl.start()
        self.fdchan.start()
        self.ctl.send_json({'op': 'ready', 'pid': os.getpid(), 'gen': self.generation})

    def wait(self):
        try:
            while not self._stop.wait(3600):
                pass
        except KeyboardInterrupt:
            pass

    def _entry_gone(self):
        # The entry process (and therefore the supervisor) died; its socket
        # ends are closed.  Exit so no orphaned worker keeps probe fds.
        os._exit(0)

    def stop(self):
        self._stop.set()

    # ---- control messages from the entry ------------------------------

    def dispatch(self, message):
        op = message.get('op')
        if op == 'snapshot':
            self.ctl.send_json({'op': 'snapshot', 'req': message.get('req'),
                                'data': self.registry.snapshot()})
        elif op == 'load_snapshot':
            self.registry.restore_snapshot(message.get('data') or {})
            self.ctl.send_json({'op': 'snapshot_loaded'})
        elif op == 'arm_trial':
            self.trial_armed = True
            self.trial_consumed = False
            self.trial_pending = None
        elif op == 'trial_request':
            Thread(target=self.run_trial, args=(message.get('line_b64'),),
                   name='trial-run', daemon=True).start()
        elif op == 'trial_commit':
            pending = self.trial_pending
            if pending is not None:
                pending['event'].set()
            # The pause attempt is over (candidate retained or gone); later
            # captures on this generation are ordinary requests again.
            self.trial_armed = False
            self.trial_consumed = False
            self.trial_pending = None
        elif op == 'migrate_all':
            Thread(target=self.migrate_all, name='migrate-all', daemon=True).start()
        elif op == 'activate':
            self.activated.set()
            self.ctl.send_json({'op': 'activated'})
        elif op == 'exit':
            self.ctl.send_json({'op': 'exiting'})
            os._exit(0)

    def intercept_trial(self, session, line, message):
        if (self.trial_armed and not self.trial_consumed
                and isinstance(message, dict) and message.get('op') == 'capture'):
            event = Event()
            pending = {'conn_id': session.conn_id, 'line': line, 'event': event}
            self.trial_pending = pending
            self.trial_consumed = True
            self.ctl.send_json({'op': 'trial_forward', 'conn_id': session.conn_id,
                                'line_b64': encode_line(line)})
            return pending
        return None

    def run_trial(self, line_b64):
        """Candidate-side speculative trial against the snapshot state."""
        try:
            line = decode_line(line_b64)
            message = json.loads(line.decode('utf-8'))

            def trial_gate(device, tick, result):
                self.ctl.send_json({
                    'op': 'trial', 'pid': os.getpid(),
                    'device': device, 'tick': tick, 'result': result,
                })
                # Hold the sampled state and computed result until the entry
                # has the control line out and the operator kills this
                # candidate with SIGKILL.
                while True:
                    time.sleep(3600)

            self.registry.trial_gate = trial_gate
            result = self.registry.apply(message)
            # A legal capture always blocks in the gate; reaching here means
            # the request was refused.
            self.ctl.send_json({'op': 'trial_refused', 'result': result})
        except Exception as error:  # report and let the entry fall back
            try:
                self.ctl.send_json({'op': 'trial_error', 'error': str(error)})
            except OSError:
                pass

    def migrate_all(self):
        self.migrating = True
        sessions = []
        deadline = time.time() + MIGRATE_TIMEOUT
        while time.time() < deadline:
            with self.sessions_lock:
                sessions = list(self.sessions.values())
            for session in sessions:
                session.migrate.set()
            if sessions and all(session.handoff_done.is_set() for session in sessions):
                break
            if not sessions:
                break
            time.sleep(0.01)
        # Ordered barrier on the SAME fd channel that carried every
        # migrate_out frame: the entry's reader processes this marker only
        # after forwarding all of them to the candidate.
        self.fdchan.send_frame_full(
            {'op': 'migrate_all_done', 'count': len(sessions)})

    # ---- fd delivery from the entry -----------------------------------

    def on_fd_frame(self, meta, data, fd):
        op = meta.get('op')
        cid = meta.get('id')
        if op == 'attach':
            self.attach_session(cid, fd, data)
        elif op == 'migrate_out':
            # Defensive: a freshly attached connection raced migrate_all and
            # was flagged migrating; hand it straight back to the entry.
            try:
                self.fdchan.send_frame_full({'op': 'migrate_out', 'id': cid}, data, fd)
            except OSError:
                pass
            try:
                os.close(fd)
            except OSError:
                pass

    def attach_session(self, conn_id, fd, prefix):
        with self.sessions_lock:
            if self.migrating:
                # Race with migrate_all: relay this fd back out immediately.
                try:
                    self.fdchan.send_frame_full(
                        {'op': 'migrate_out', 'id': conn_id}, prefix, fd)
                except OSError:
                    pass
                try:
                    os.close(fd)
                except OSError:
                    pass
                return
            sock = socket.socket(fileno=fd)
            session = WorkerSession(self, conn_id, sock, prefix)
            self.sessions[conn_id] = session
        session.start()

    def remove_session(self, conn_id, session):
        with self.sessions_lock:
            if self.sessions.get(conn_id) is session:
                del self.sessions[conn_id]


def worker_main(args):
    runtime = WorkerRuntime(args.devices, args.ctl_fd, args.fd_fd,
                            generation=getattr(args, 'gen', 0) or 0,
                            auto_activate=bool(getattr(args, 'initial', False)))
    runtime.start()
    runtime.wait()


class WorkerHandle:
    def __init__(self, generation, proc, ctl_sock, fd_sock):
        self.generation = generation
        self.proc = proc
        self.pid = proc.pid
        self.ctl_sock = ctl_sock
        self.fd_sock = fd_sock
        self.ctl = CtlChannel(ctl_sock)
        self.fdchan = FdChannel(fd_sock)
        self.ready_event = Event()
        self.snapshot_event = Event()
        self.snapshot_data = None
        self.snapshot_loaded_event = Event()
        self.migrate_done_event = Event()
        self.activated_event = Event()
        self.exit_event = Event()
        self.exit_code = None
        self.ctl.on_message = self._on_message
        self._on_message_handler = None

    def wire(self, on_message, on_fd_frame):
        self._on_message_handler = on_message
        self.ctl.on_message = on_message
        self.fdchan.on_frame = on_fd_frame
        self.ctl.start()
        self.fdchan.start()

    def _on_message(self, message):  # replaced by Supervisor wiring
        pass

    def request_snapshot(self, timeout=WORKER_READY_TIMEOUT):
        req = f'snap-{time.time_ns()}'
        self.snapshot_event.clear()
        self.snapshot_data = None
        self.ctl.send_json({'op': 'snapshot', 'req': req})
        if not self.snapshot_event.wait(timeout):
            raise TimeoutError('worker snapshot timed out')
        return self.snapshot_data


class HandoffAttempt:
    def __init__(self, pause):
        self.pause = pause
        self.queue = queue.Queue()
        self.candidate = None
        self.done = Event()
        self.outcome = None


class Supervisor:
    """Entry process: control socket, TCP listener and worker supervision."""

    def __init__(self, args):
        self.args = args
        self.devices = list(args.devices)
        self.handoff_path = args.handoff
        self.port = args.port
        self.stop_event = Event()
        self.handoff_lock = Lock()
        self.current_handoff = None
        self.workers = {}
        self.active = None
        self.routing = None
        self._conn_counter = 0
        self._conn_lock = Lock()
        self._next_generation = 0
        self.tcp_sock = None
        self.ctl_listen = None
        self._threads = []

    # ---- lifecycle -----------------------------------------------------

    def start(self):
        self._listen_tcp()
        self._listen_control()
        first = self.spawn_worker()
        self.active = first
        self.routing = first
        if not first.ready_event.wait(WORKER_READY_TIMEOUT):
            print('clock: initial worker failed to become ready', file=sys.stderr)
            self.shutdown()
            raise SystemExit(1)
        Thread(target=self._tcp_accept_loop, name='tcp-accept', daemon=True).start()
        Thread(target=self._control_accept_loop, name='ctl-accept', daemon=True).start()
        try:
            signal.signal(signal.SIGTERM, lambda *_: self.shutdown())
            signal.signal(signal.SIGINT, lambda *_: self.shutdown())
        except ValueError:
            # Running inside a non-main thread (e.g. an in-process test);
            # the supervisor still exits when its stop event is set.
            pass

    def serve_forever(self):
        self.stop_event.wait()

    def shutdown(self, *_):
        if self.stop_event.is_set():
            return
        self.stop_event.set()
        for handle in list(self.workers.values()):
            try:
                handle.proc.terminate()
            except OSError:
                pass
        deadline = time.time() + OLD_WORKER_EXIT_TIMEOUT
        for handle in list(self.workers.values()):
            remaining = max(0.1, deadline - time.time())
            if not handle.exit_event.wait(remaining):
                try:
                    handle.proc.kill()
                except OSError:
                    pass
                handle.exit_event.wait(1.0)
        for sock in (self.tcp_sock, self.ctl_listen):
            if sock is not None:
                try:
                    sock.close()
                except OSError:
                    pass
        try:
            if self.handoff_path and os.path.exists(self.handoff_path):
                os.unlink(self.handoff_path)
        except OSError:
            pass

    def _listen_tcp(self):
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind(('127.0.0.1', self.port))
        sock.listen(128)
        self.tcp_sock = sock

    def _listen_control(self):
        path = Path(self.handoff_path)
        path.parent.mkdir(parents=True, exist_ok=True)
        try:
            os.unlink(str(path))
        except FileNotFoundError:
            pass
        except OSError:
            pass
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock.bind(str(path))
        sock.listen(32)
        self.ctl_listen = sock

    # ---- worker process management ------------------------------------

    def spawn_worker(self):
        generation = self._next_generation
        self._next_generation += 1
        ctl_entry, ctl_child = socket.socketpair()
        fd_entry, fd_child = socket.socketpair()
        clock_path = os.path.abspath(__file__)
        argv = [sys.executable, '-B', clock_path, '--worker',
                '--ctl-fd', str(ctl_child.fileno()),
                '--fd-fd', str(fd_child.fileno()),
                '--gen', str(generation)]
        if generation == 0:
            argv.append('--initial')
        argv += self.devices
        if os.environ.get('CLOCK_HANDOFF_DEBUG'):
            stdout = stderr = None
            debug_log = Path(self.handoff_path).with_name(
                f'{Path(self.handoff_path).name}.w{generation}.log')
            self._debug_logs = getattr(self, '_debug_logs', [])
            log_handle = open(debug_log, 'ab', buffering=0)
            self._debug_logs.append(log_handle)
            stdout = stderr = log_handle
        else:
            stdout = subprocess.DEVNULL
            stderr = subprocess.DEVNULL
        proc = subprocess.Popen(
            argv, stdin=subprocess.DEVNULL, stdout=stdout, stderr=stderr,
            pass_fds=(ctl_child.fileno(), fd_child.fileno()))
        ctl_child.close()
        fd_child.close()
        handle = WorkerHandle(generation, proc, ctl_entry, fd_entry)
        handle.wire(
            on_message=lambda message, h=handle: self._on_worker_message(h, message),
            on_fd_frame=lambda meta, data, fd, h=handle: self._on_worker_fd(h, meta, data, fd))
        self.workers[generation] = handle
        Thread(target=self._reap_worker, args=(handle,), name=f'reap-{generation}',
               daemon=True).start()
        return handle

    def _reap_worker(self, handle):
        code = handle.proc.wait()
        handle.exit_code = code
        handle.exit_event.set()
        attempt = self.current_handoff
        if attempt is not None and attempt.candidate is handle:
            attempt.queue.put(('cand_exit', code))

    def _next_conn_id(self):
        with self._conn_lock:
            self._conn_counter += 1
            return self._conn_counter

    # ---- TCP data plane (fd hand-off only; no traffic copying) --------

    def _tcp_accept_loop(self):
        while not self.stop_event.is_set():
            try:
                conn, _addr = self.tcp_sock.accept()
            except OSError:
                return
            conn_id = self._next_conn_id()
            worker = self.routing
            try:
                worker.fdchan.send_frame_full(
                    {'op': 'attach', 'id': conn_id}, b'', conn.fileno())
            except OSError:
                try:
                    conn.close()
                except OSError:
                    pass
                continue
            try:
                conn.close()  # entry's reference; the worker now owns a dup
            except OSError:
                pass

    # ---- Unix control plane -------------------------------------------

    def _control_accept_loop(self):
        while not self.stop_event.is_set():
            try:
                conn, _addr = self.ctl_listen.accept()
            except OSError:
                return
            Thread(target=self._handle_control_connection, args=(conn,),
                   name='ctl-client', daemon=True).start()

    def _ctrl_write(self, stream, message):
        stream.write(json.dumps(message, separators=(',', ':')).encode('utf-8') + b'\n')
        stream.flush()

    def _handle_control_connection(self, conn):
        stream = conn.makefile('rwb')
        try:
            while True:
                line = stream.readline()
                if not line:
                    return
                try:
                    message = json.loads(line.decode('utf-8'))
                except (ValueError, UnicodeDecodeError):
                    self._ctrl_write(stream, {'error': 'invalid JSON'})
                    continue
                if not isinstance(message, dict):
                    self._ctrl_write(stream, {'error': 'expected request object'})
                    continue
                op = message.get('op')
                if op == 'worker':
                    self._ctrl_write(stream, {'pid': self.active.pid})
                elif op == 'handoff':
                    pause = message.get('pause', False)
                    if type(pause) is not bool:
                        self._ctrl_write(stream, {'error': 'pause must be a boolean'})
                        continue
                    if not self.handoff_lock.acquire(blocking=False):
                        self._ctrl_write(stream, {'error': 'handoff already in progress'})
                        continue
                    try:
                        self._run_handoff(stream, pause)
                    except Exception as error:  # never leave the control conn dead
                        try:
                            self._ctrl_write(stream, {'error': f'handoff failed: {error}'})
                        except OSError:
                            pass
                    finally:
                        self.current_handoff = None
                        self.handoff_lock.release()
                else:
                    self._ctrl_write(stream, {'error': 'unknown control operation'})
        except (OSError, ValueError):
            return
        finally:
            try:
                stream.close()
                conn.close()
            except OSError:
                pass

    # ---- handoff state machine ----------------------------------------

    def _run_handoff(self, stream, pause):
        attempt = HandoffAttempt(pause)
        self.current_handoff = attempt
        old = self.active

        candidate = self.spawn_worker()
        attempt.candidate = candidate
        if not candidate.ready_event.wait(WORKER_READY_TIMEOUT):
            self._ctrl_write(stream, {'status': 'retained', 'pid': old.pid})
            return
        try:
            snapshot = old.request_snapshot()
        except TimeoutError:
            self._ctrl_write(stream, {'status': 'retained', 'pid': old.pid})
            return
        candidate.ctl.send_json({'op': 'load_snapshot', 'data': snapshot})
        if not candidate.snapshot_loaded_event.wait(WORKER_READY_TIMEOUT):
            self._ctrl_write(stream, {'status': 'retained', 'pid': old.pid})
            return

        if pause:
            old.ctl.send_json({'op': 'arm_trial'})
            self._ctrl_write(stream, {'status': 'ready', 'pid': candidate.pid})
            self._run_pause_handoff(stream, attempt, old, candidate)
        else:
            self._ctrl_write(stream, {'status': 'ready', 'pid': candidate.pid})
            self._run_active_handoff(stream, attempt, old, candidate)
        attempt.done.set()

    def _run_pause_handoff(self, stream, attempt, old, candidate):
        # Wait for the candidate's trial event (or its early death).
        trial = None
        deadline = time.time() + 60
        while trial is None and time.time() < deadline:
            try:
                kind, payload = attempt.queue.get(timeout=0.2)
            except queue.Empty:
                if candidate.exit_event.is_set():
                    break
                continue
            if kind == 'trial':
                trial = payload
                self._ctrl_write(stream, {
                    'status': 'trial', 'pid': candidate.pid,
                    'device': payload.get('device'),
                    'tick': payload.get('tick'),
                    'result': payload.get('result'),
                })
            elif kind in ('trial_refused', 'trial_error'):
                # Legal-flow only in the acceptance; fall back to committing the
                # deferred request in the old generation.
                old.ctl.send_json({'op': 'trial_commit'})
            elif kind == 'cand_exit':
                break

        # The operator externally SIGKILLs the paused candidate.
        candidate.exit_event.wait()
        self._ctrl_write(stream, {'status': 'retained', 'pid': old.pid})
        # Let the old worker apply the deferred trial exactly once and answer
        # the original probe connection.
        old.ctl.send_json({'op': 'trial_commit'})
        attempt.outcome = 'retained'

    def _run_active_handoff(self, stream, attempt, old, candidate):
        # New connections accepted from now on go straight to the candidate.
        self.routing = candidate
        old.migrate_done_event.clear()
        old.ctl.send_json({'op': 'migrate_all'})
        if not old.migrate_done_event.wait(MIGRATE_TIMEOUT + 5):
            # Migration did not complete; keep the old generation authoritative.
            self.routing = old
            self._ctrl_write(stream, {'status': 'retained', 'pid': old.pid})
            attempt.outcome = 'retained'
            return

        # The ordered fd-channel barrier guarantees every migrated fd and
        # line prefix has been forwarded to the candidate.  Take a FINAL
        # snapshot of the old generation at this quiescent boundary so state
        # processed after the early ready snapshot is not lost, then re-seed
        # and release the candidate's gated connection threads.
        try:
            final_snapshot = old.request_snapshot()
        except TimeoutError:
            self.routing = old
            self._ctrl_write(stream, {'status': 'retained', 'pid': old.pid})
            attempt.outcome = 'retained'
            return
        candidate.snapshot_loaded_event.clear()
        candidate.ctl.send_json({'op': 'load_snapshot', 'data': final_snapshot})
        if not candidate.snapshot_loaded_event.wait(WORKER_READY_TIMEOUT):
            self.routing = old
            self._ctrl_write(stream, {'status': 'retained', 'pid': old.pid})
            attempt.outcome = 'retained'
            return
        candidate.activated_event.clear()
        candidate.ctl.send_json({'op': 'activate'})
        if not candidate.activated_event.wait(WORKER_READY_TIMEOUT):
            self.routing = old
            self._ctrl_write(stream, {'status': 'retained', 'pid': old.pid})
            attempt.outcome = 'retained'
            return

        self.active = candidate
        self.routing = candidate
        self._ctrl_write(stream, {'status': 'active', 'pid': candidate.pid})
        attempt.outcome = 'active'

        old.ctl.send_json({'op': 'exit'})
        if not old.exit_event.wait(OLD_WORKER_EXIT_TIMEOUT):
            try:
                old.proc.kill()
            except OSError:
                pass
            old.exit_event.wait(2.0)
        # The old generation is gone; drop its entry-side channel ends.
        self._close_handle_channels(old)

    def _close_handle_channels(self, handle):
        for sock in (handle.ctl_sock, handle.fd_sock):
            try:
                sock.close()
            except OSError:
                pass

    # ---- worker message / fd routing ----------------------------------

    def _on_worker_message(self, handle, message):
        op = message.get('op')
        if op == 'ready':
            handle.ready_event.set()
        elif op == 'snapshot':
            handle.snapshot_data = message.get('data')
            handle.snapshot_event.set()
        elif op == 'snapshot_loaded':
            handle.snapshot_loaded_event.set()
        elif op == 'activated':
            handle.activated_event.set()
        elif op == 'migrate_all_done':
            # The migration barrier travels on the fd channel for ordering;
            # a ctl copy is ignored if it ever appears.
            pass
        elif op == 'trial_forward':
            attempt = self.current_handoff
            if attempt is not None and attempt.pause and attempt.candidate is not None:
                attempt.candidate.ctl.send_json({
                    'op': 'trial_request',
                    'line_b64': message.get('line_b64'),
                })
        elif op in ('trial', 'trial_refused', 'trial_error'):
            attempt = self.current_handoff
            if attempt is not None:
                attempt.queue.put((op, message))
        # 'exiting' and any unknown messages are ignored.

    def _on_worker_fd(self, handle, meta, data, fd):
        # Ordered barrier marker sent by the outgoing worker after every
        # migrate_out frame has been written to this same channel.
        if meta.get('op') == 'migrate_all_done':
            handle.migrate_done_event.set()
            return
        # Frames from a worker are connection-migration hand-offs (the worker
        # is the outgoing generation).  Forward the fd and its pending line
        # prefix to the incoming candidate.
        if meta.get('op') == 'migrate_out':
            attempt = self.current_handoff
            target = attempt.candidate if attempt is not None else None
            if target is not None and target is not handle:
                try:
                    target.fdchan.send_frame_full(
                        {'op': 'attach', 'id': meta.get('id')}, data, fd)
                except OSError:
                    pass
            try:
                os.close(fd)
            except OSError:
                pass


def run_handoff_supervisor(args):
    supervisor = Supervisor(args)
    supervisor.start()
    try:
        supervisor.serve_forever()
    finally:
        supervisor.shutdown()


def build_parser():
    parser = argparse.ArgumentParser(description='Persistent live clock collector')
    parser.add_argument('--port', type=int, default=7700)
    parser.add_argument('--journal', default=None,
                        help='directory for the persistent journal and export handoff')
    parser.add_argument('--retain', type=int, default=None,
                        help='per-probe quota of unacknowledged rows, 1..512')
    parser.add_argument('--fault-fixture', action='store_true',
                        help='test-only: enable _pause crash hooks')
    parser.add_argument('--handoff', default=None,
                        help='Unix stream socket PATH for online generation handoff '
                             '(journal-free mode only)')
    # Internal worker-process entry used by --handoff supervisors.
    parser.add_argument('--worker', action='store_true', help=argparse.SUPPRESS)
    parser.add_argument('--ctl-fd', type=int, default=None, help=argparse.SUPPRESS)
    parser.add_argument('--fd-fd', type=int, default=None, help=argparse.SUPPRESS)
    parser.add_argument('--gen', type=int, default=0, help=argparse.SUPPRESS)
    parser.add_argument('--initial', action='store_true', help=argparse.SUPPRESS)
    parser.add_argument('devices', nargs='+', help='registered probe names')
    return parser


def main(argv=None):
    global FAULT_ENABLED
    parser = build_parser()
    args = parser.parse_args(argv)
    FAULT_ENABLED = bool(args.fault_fixture)

    if args.worker:
        if args.ctl_fd is None or args.fd_fd is None:
            parser.error('--worker requires --ctl-fd and --fd-fd')
        worker_main(args)
        return

    if args.handoff is not None:
        if args.journal is not None or args.retain is not None:
            parser.error('--handoff is only supported in the in-process (no --journal) mode')
        run_handoff_supervisor(args)
        return

    journal = None
    if args.journal is not None or args.retain is not None:
        if not args.journal or args.retain is None:
            parser.error('--journal DIR and --retain N must be supplied together')
        if not 1 <= len(args.devices) <= MAX_JOURNAL_DEVICES:
            parser.error(f'journal mode supports 1 to {MAX_JOURNAL_DEVICES} probes')
        if not 1 <= args.retain <= MAX_RETAIN:
            parser.error(f'--retain must be an integer in [1, {MAX_RETAIN}]')
        try:
            journal = Journal(args.journal, args.devices, args.retain)
        except JournalConfigError as error:
            print(f'clock: {error}', file=sys.stderr)
            raise SystemExit(1)

    with Server(args.port, args.devices, journal=journal) as server:
        server.serve_forever()


if __name__ == '__main__':
    main()
