"""Live calibration of capture timestamps on existing TCP sessions.

In addition to the original ``capture``/``reload`` line-JSON protocol, the
server supports a single open pair window (``pair_open`` / ``pair_finish``)
that collects reviewable dual-probe samples and settles an optimal monotone
pairing.
"""

import argparse
import json
import socketserver
import time
from dataclasses import dataclass, field
from fractions import Fraction
from threading import Lock

LIMIT = 1 << 50
MAX_WINDOW_SAMPLES = 4096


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


class Registry:
    def __init__(self, devices):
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
        with self.lock:
            clock = self.clocks[device]
            if op == 'capture':
                tick, time = clock.plan(message.get('tick'))

                window = self.pairs.current
                side = -1
                if window is not None and window.state in ('open', 'computing'):
                    if device == window.left:
                        side = 0
                    elif device == window.right:
                        side = 1

                if side >= 0 and time <= window.end:
                    if len(window.samples[side]) >= MAX_WINDOW_SAMPLES:
                        # Refuse before committing: original progress stays put.
                        raise ValueError('window sample limit reached')
                    clock.commit(tick, time)
                    # Preserve exactly the tick/time/generation of this success.
                    window.samples[side].append([tick, time, clock.generation])
                else:
                    clock.commit(tick, time)
                    if side >= 0 and time > window.end:
                        window.crossed[side] = True
                return {'time': time, 'generation': clock.generation}
            if op == 'reload':
                return clock.reload(message.get('expected'), message.get('anchors'))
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

    def __init__(self, port, devices):
        self.registry = Registry(devices)
        super().__init__(('127.0.0.1', port), Connection)


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--port', type=int, default=7700)
    parser.add_argument('devices', nargs='+')
    args = parser.parse_args()
    with Server(args.port, args.devices) as server:
        server.serve_forever()
