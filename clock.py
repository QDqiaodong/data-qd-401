"""Live calibration of capture timestamps on existing TCP sessions.

The server keeps the original ``capture``/``reload`` line-JSON protocol and
the in-process ``pair_open``/``pair_finish`` dual-probe window.  When started
with ``--journal DIR --retain N`` it additionally persists every successful
capture as a per-probe contiguous ``seq`` row ``[seq, tick, time,
generation]`` together with the calibration progress, and exposes a resumable
archive handoff (``export_open``/``export_read``/``export_ack``/
``export_close``) whose tickets, cursors and acknowledgement watermarks
survive restart.
"""

import argparse
import json
import os
import socketserver
import sys
import time
from dataclasses import dataclass, field
from fractions import Fraction
from pathlib import Path
from threading import Lock

LIMIT = 1 << 50
MAX_WINDOW_SAMPLES = 4096
JOURNAL_VERSION = 1
MAX_JOURNAL_DEVICES = 8
MAX_RETAIN = 512
MAX_READ_LIMIT = 64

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

    def reload(self, expected, anchors):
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
        self.rate, self.offset = rate, offset
        self.generation += 1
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
    """Directory-backed journal with atomic whole-state snapshots.

    Every mutation is published by writing ``state.tmp``, fsyncing it and
    atomically renaming it over ``state.json``; a kill at any point therefore
    leaves a complete previous or new snapshot, never a torn one.  The state
    is compacted on acknowledgement/close so the directory stays bounded
    (well under the two-megabyte handoff budget) regardless of total run
    length.
    """

    STATE_FILE = 'state.json'
    TMP_FILE = 'state.tmp'

    def __init__(self, directory, devices, retain):
        self.dir = Path(directory)
        self.dir.mkdir(parents=True, exist_ok=True)
        self.state_path = self.dir / self.STATE_FILE
        self.tmp_path = self.dir / self.TMP_FILE
        # A process killed inside the rename commit can only leave this temp
        # file behind; the published state.json is always the last complete
        # snapshot.
        try:
            self.tmp_path.unlink()
        except FileNotFoundError:
            pass

        self.retain = retain
        self.devices = list(devices)
        self.next_ticket = 1
        self.devs = {name: DeviceJournal(name=name) for name in self.devices}

        if self.state_path.exists():
            self._load()
        else:
            # Publish the agreed configuration before serving any request.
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
            'devs': {name: self._device_state(dev) for name, dev in self.devs.items()},
        }

    def _load(self):
        try:
            with open(self.state_path, 'rb') as handle:
                data = json.loads(handle.read().decode('utf-8'))
        except (OSError, ValueError) as error:
            raise JournalConfigError(f'cannot read journal state {self.state_path}: {error}')

        if data.get('version') != JOURNAL_VERSION:
            raise JournalConfigError('unsupported journal version')
        if data.get('retain') != self.retain or list(data.get('devices', [])) != self.devices:
            raise JournalConfigError(
                'journal directory was created with a different device list or --retain; '
                'restart with the same directory and configuration'
            )
        self.next_ticket = int(data.get('next_ticket', 1))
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

    def save(self, pre_replace=None):
        """Durably publish the current state.

        ``pre_replace`` runs after the temp snapshot is fully written and
        fsynced but before the atomic rename; the ack fault hook uses this
        window so a SIGKILL discards the in-flight confirmation.
        """
        payload = json.dumps(self.serialize(), separators=(',', ':')).encode('utf-8')
        fd = os.open(str(self.tmp_path), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o644)
        try:
            view = memoryview(payload)
            while view:
                written = os.write(fd, view)
                view = view[written:]
            os.fsync(fd)
        finally:
            os.close(fd)
        if pre_replace is not None:
            pre_replace()
        os.replace(str(self.tmp_path), str(self.state_path))
        self._fsync_directory()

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
        dev = self.devs[device]
        dev.seq += 1
        row = [dev.seq, tick, time, generation]
        dev.rows.append(row)
        self.save()
        # Recoverable (renamed + fsynced) but the success reply is not out
        # yet; a SIGKILL here must leave the sample and progress restored.
        fault_hook(pause_flag, 'after_commit')
        return row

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

    def export_open(self, device):
        dev = self.devs[device]
        if dev.ticket is not None:
            raise ValueError('an export ticket is already open for this device')
        ticket_id = self.next_ticket
        self.next_ticket += 1
        dev.ticket = {'id': ticket_id, 'after': dev.ack, 'last': dev.seq}
        self.save()
        return {'export': ticket_id, 'after': dev.ack, 'last': dev.seq}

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
        self.save(pre_replace=lambda: fault_hook(message.get('_pause'), 'before_commit'))
        return {'through': new_ack}

    def export_close(self, device, message):
        ticket = self._ticket_for(device, message.get('export'))
        dev = self.devs[device]
        dev.ticket = None  # the id is invalid immediately and never reused
        self._compact(dev)
        self.save()
        return {'closed': True}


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

    def apply(self, message):
        if not isinstance(message, dict):
            raise ValueError('expected request object')
        op = message.get('op')
        if op == 'pair_open':
            return self.pairs.open(message, self)
        if op == 'pair_finish':
            return self.pairs.finish(message, self)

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

        with self.lock:
            clock = self.clocks[device]
            if op == 'capture':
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
                return {'time': time, 'generation': generation}

            if op == 'reload':
                result = clock.reload(message.get('expected'), message.get('anchors'))
                if self.journal is not None:
                    # Persist the new affine mapping and generation code.
                    self.journal.persist()
                return result

            raise ValueError('unknown operation')


class Connection(socketserver.StreamRequestHandler):
    def handle(self):
        while line := self.rfile.readline(2049):
            if len(line) > 2048 or not line.endswith(b'\n'):
                self.reply({'error': 'invalid request size'})
                break
            try:
                result = self.server.registry.apply(json.loads(line))
            except (ValueError, RecursionError) as error:
                result = {'error': str(error)}
            self.reply(result)

    def reply(self, result):
        self.wfile.write(json.dumps(result).encode() + b'\n')


class Server(socketserver.ThreadingTCPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, port, devices, journal=None):
        self.registry = Registry(devices, journal)
        super().__init__(('127.0.0.1', port), Connection)


def build_parser():
    parser = argparse.ArgumentParser(description='Persistent live clock collector')
    parser.add_argument('--port', type=int, default=7700)
    parser.add_argument('--journal', default=None,
                        help='directory for the persistent journal and export handoff')
    parser.add_argument('--retain', type=int, default=None,
                        help='per-probe quota of unacknowledged rows, 1..512')
    parser.add_argument('--fault-fixture', action='store_true',
                        help='test-only: enable _pause crash hooks')
    parser.add_argument('devices', nargs='+', help='registered probe names')
    return parser


def main(argv=None):
    global FAULT_ENABLED
    parser = build_parser()
    args = parser.parse_args(argv)
    FAULT_ENABLED = bool(args.fault_fixture)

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
