"""Tests for the one-shot binary ``burst_open`` upload protocol.

Run with:  python3 -B -m unittest -v test_burst.py
"""

import json
import os
import socket
import struct
import threading
import time
import unittest
import zlib
from contextlib import contextmanager

from clock import (
    MAX_BURST_COUNT,
    Server,
    burst_mapped_time,
    Clock,
)
from fractions import Fraction


def make_block(ticks, corrupt_crc=False, corrupt_delta=False,
               zero_delta=False, crc_override=None):
    """Build the binary body for the given reconstructed tick sequence."""
    delta_count = len(ticks) - 1
    delta_bytes = bytearray(4 * delta_count)
    for i in range(delta_count):
        delta = ticks[i + 1] - ticks[i]
        if zero_delta and i == 0:
            delta = 0
        struct.pack_into('>I', delta_bytes, 4 * i, delta)
    crc = zlib.crc32(bytes(delta_bytes)) & 0xffffffff
    if corrupt_crc:
        crc ^= 0xffffffff
    if crc_override is not None:
        crc = crc_override
    body = bytes(delta_bytes) + struct.pack('>I', crc)
    if corrupt_delta and body:
        body = b'\x00' + body[1:]
    return body


def expected_digest(times):
    import hashlib
    h = hashlib.sha256()
    for t in times:
        h.update(struct.pack('>Q', t))
    return h.hexdigest()


class BurstSocket:
    """A TCP connection with line-JSON and raw-binary helpers."""

    def __init__(self, sock):
        self.sock = sock
        self.stream = sock.makefile('rwb')

    @classmethod
    def connect(cls, address):
        sock = socket.create_connection(address, timeout=120)
        sock.settimeout(120)
        return cls(sock)

    def json_line(self, obj):
        self.stream.write(json.dumps(obj).encode() + b'\n')
        self.stream.flush()

    def read_json(self):
        line = self.stream.readline()
        if not line:
            raise EOFError('connection closed')
        return json.loads(line.decode())

    def send_raw(self, data):
        self.sock.sendall(data)

    def recv_some(self, n):
        return self.sock.recv(n)

    def close(self):
        try:
            self.stream.close()
        except OSError:
            pass
        self.sock.close()


@contextmanager
def burst_server(devices=('left', 'right'), port=0):
    with Server(port, list(devices)) as server:
        thread = threading.Thread(
            target=server.serve_forever, kwargs={'poll_interval': 0.01})
        thread.start()
        try:
            yield server, server.server_address
        finally:
            server.shutdown()
            thread.join()


def open_burst(conn, device='left', expected=0, first=20, count=3,
               raw_header=None):
    if raw_header is not None:
        conn.send_raw(raw_header if isinstance(raw_header, bytes)
                      else (json.dumps(raw_header) + '\n').encode())
    else:
        conn.json_line({'op': 'burst_open', 'device': device,
                        'expected': expected, 'first': first, 'count': count})
    return conn.read_json()


def full_burst(conn, ticks, device='left', expected=0,
               block_kwargs=None, header_extra=None):
    """Perform a complete burst and return the terminal JSON reply."""
    first = ticks[0]
    count = len(ticks)
    header = {'op': 'burst_open', 'device': device, 'expected': expected,
              'first': first, 'count': count}
    if header_extra:
        header.update(header_extra)
    conn.json_line(header)
    ready = conn.read_json()
    body = make_block(ticks, **(block_kwargs or {}))
    conn.send_raw(body)
    result = conn.read_json()
    return ready, result


class BurstProtocolTests(unittest.TestCase):
    def test_three_ticks_match_individual_captures_and_digest(self):
        with burst_server() as (server, addr):
            conn = BurstSocket.connect(addr)
            ready, result = full_burst(conn, [20, 21, 23])
            self.assertEqual(ready, {'status': 'ready'})
            self.assertEqual(result, {
                'count': 3, 'last_tick': 23, 'last_time': 23,
                'generation': 0,
                'sha256': expected_digest([20, 21, 23]),
            })
            # The clock really advanced through the exact mapping.
            conn.json_line({'op': 'capture', 'device': 'left', 'tick': 24})
            self.assertEqual(conn.read_json(), {'time': 24, 'generation': 0})
            conn.close()

    def test_count_one_empty_delta_crc_is_zero(self):
        with burst_server() as (server, addr):
            conn = BurstSocket.connect(addr)
            header = {'op': 'burst_open', 'device': 'left', 'expected': 0,
                      'first': 7, 'count': 1}
            conn.json_line(header)
            self.assertEqual(conn.read_json(), {'status': 'ready'})
            # Only the CRC word, covering zero delta bytes (crc32(b'') == 0).
            conn.send_raw(struct.pack('>I', 0))
            result = conn.read_json()
            self.assertEqual(result['count'], 1)
            self.assertEqual(result['last_tick'], 7)
            self.assertEqual(result['last_time'], 7)
            self.assertEqual(result['sha256'], expected_digest([7]))
            # A nonzero CRC word for the empty delta stream is bad_block.
            conn.json_line(header)
            self.assertEqual(conn.read_json(), {'status': 'ready'})
            conn.send_raw(struct.pack('>I', 1))
            self.assertEqual(conn.read_json(), {'error': 'bad_block'})
            conn.close()

    def test_bad_crc_leaves_no_readings_and_json_still_works(self):
        with burst_server() as (server, addr):
            conn = BurstSocket.connect(addr)
            ready, result = full_burst(
                conn, [100, 101, 103], block_kwargs={'corrupt_crc': True})
            self.assertEqual(ready, {'status': 'ready'})
            self.assertEqual(result, {'error': 'bad_block'})
            # No reading confirmed: the same first tick is still legal.
            conn.json_line({'op': 'capture', 'device': 'left', 'tick': 100})
            self.assertEqual(conn.read_json(), {'time': 100, 'generation': 0})
            # The burst connection itself is back on JSON and can reload.
            conn.json_line({'op': 'reload', 'device': 'left', 'expected': 0,
                            'anchors': [[100, 100], [120, 125]]})
            self.assertEqual(conn.read_json(), {'generation': 1})
            conn.close()

    def test_zero_delta_is_bad_block(self):
        with burst_server() as (server, addr):
            conn = BurstSocket.connect(addr)
            ready, result = full_burst(
                conn, [5, 6, 7], block_kwargs={'zero_delta': True})
            self.assertEqual(ready, {'status': 'ready'})
            self.assertEqual(result, {'error': 'bad_block'})
            conn.json_line({'op': 'capture', 'device': 'left', 'tick': 5})
            self.assertEqual(conn.read_json(), {'time': 5, 'generation': 0})
            conn.close()

    def test_reconstructed_out_of_range_tick_is_bad_block(self):
        with burst_server() as (server, addr):
            conn = BurstSocket.connect(addr)
            # first near the coordinate ceiling plus a large positive delta
            # reconstructs a tick >= 2^50.
            first = (1 << 50) - 2
            header = {'op': 'burst_open', 'device': 'left', 'expected': 0,
                      'first': first, 'count': 2}
            conn.json_line(header)
            self.assertEqual(conn.read_json(), {'status': 'ready'})
            delta = 5
            body = struct.pack('>I', delta) + struct.pack(
                '>I', zlib.crc32(struct.pack('>I', delta)) & 0xffffffff)
            conn.send_raw(body)
            self.assertEqual(conn.read_json(), {'error': 'bad_block'})
            conn.close()

    def test_invalid_headers_return_error_and_keep_json(self):
        with burst_server() as (server, addr):
            good = {'op': 'burst_open', 'device': 'left', 'expected': 0,
                    'first': 1, 'count': 1}
            bad_headers = [
                {'op': 'burst_open', 'device': 'nope', 'expected': 0,
                 'first': 1, 'count': 1},
                {'op': 'burst_open', 'device': 'left', 'expected': -1,
                 'first': 1, 'count': 1},
                {'op': 'burst_open', 'device': 'left', 'expected': True,
                 'first': 1, 'count': 1},
                {'op': 'burst_open', 'device': 'left', 'expected': 0,
                 'first': -1, 'count': 1},
                {'op': 'burst_open', 'device': 'left', 'expected': 0,
                 'first': 1 << 50, 'count': 1},
                {'op': 'burst_open', 'device': 'left', 'expected': 0,
                 'first': 1, 'count': 0},
                {'op': 'burst_open', 'device': 'left', 'expected': 0,
                 'first': 1, 'count': MAX_BURST_COUNT + 1},
                {'op': 'burst_open', 'device': 'left', 'expected': 0,
                 'first': 1, 'count': 1.0},
                {'op': 'burst_open', 'device': 'left', 'expected': 0,
                 'first': 1, 'count': True},
                {'op': 'burst_open'},
                ['not', 'an', 'object'],
            ]
            for index, bad in enumerate(bad_headers):
                conn = BurstSocket.connect(addr)
                conn.json_line(bad if isinstance(bad, dict) else bad)
                reply = conn.read_json()
                self.assertIn('error', reply, msg=f'header {bad!r}')
                # The connection remains a normal JSON connection.  Each case
                # uses a fresh advancing tick because the server clock is
                # shared across connections.
                conn.json_line({'op': 'capture', 'device': 'right',
                                'tick': index + 1})
                self.assertEqual(conn.read_json(),
                                 {'time': index + 1, 'generation': 0},
                                 msg=f'JSON after bad header {bad!r}')
                conn.close()

            # Boundary counts are accepted at the header stage (max block is
            # exercised separately; count=1 already covered).
            conn = BurstSocket.connect(addr)
            conn.json_line({**good, 'count': MAX_BURST_COUNT,
                            'first': 0})
            self.assertEqual(conn.read_json(), {'status': 'ready'})
            # Abandon this upload by closing; slot must free.
            conn.close()
            time.sleep(0.2)

            conn = BurstSocket.connect(addr)
            ready, result = full_burst(conn, [1, 2])
            self.assertEqual(ready, {'status': 'ready'})
            self.assertNotIn('error', result)
            conn.close()

    def test_open_with_stale_generation_rejected(self):
        with burst_server() as (server, addr):
            ctrl = BurstSocket.connect(addr)
            ctrl.json_line({'op': 'reload', 'device': 'left', 'expected': 0,
                            'anchors': [[0, 0], [10, 10]]})
            self.assertEqual(ctrl.read_json(), {'generation': 1})
            conn = BurstSocket.connect(addr)
            reply = open_burst(conn, expected=0, first=1, count=1)
            self.assertEqual(reply, {'error': 'stale_generation'})
            # JSON still works on that connection with the new code.
            conn.json_line({'op': 'capture', 'device': 'left', 'tick': 1})
            self.assertEqual(conn.read_json(), {'time': 1, 'generation': 1})
            conn.close()
            ctrl.close()

    def test_slot_is_global_and_released_on_disconnect(self):
        with burst_server() as (server, addr):
            a = BurstSocket.connect(addr)
            a.json_line({'op': 'burst_open', 'device': 'left', 'expected': 0,
                         'first': 0, 'count': 100})
            self.assertEqual(a.read_json(), {'status': 'ready'})
            # Send only part of the body and hold the upload open.
            a.send_raw(b'\x00\x00\x00\x01')

            b = BurstSocket.connect(addr)
            b.json_line({'op': 'burst_open', 'device': 'right', 'expected': 0,
                         'first': 0, 'count': 1})
            self.assertEqual(b.read_json(),
                             {'error': 'burst upload already in progress'})
            # Ordinary JSON on b still works.
            b.json_line({'op': 'capture', 'device': 'right', 'tick': 9})
            self.assertEqual(b.read_json(), {'time': 9, 'generation': 0})
            b.close()

            # Disconnect the partial upload -> slot freed.
            a.close()
            deadline = time.time() + 5
            confirmed = False
            while time.time() < deadline:
                c = BurstSocket.connect(addr)
                try:
                    reply = open_burst(c, first=0, count=2)
                    if reply == {'status': 'ready'}:
                        c.send_raw(make_block([0, 1]))
                        result = c.read_json()
                        self.assertNotIn('error', result)
                        confirmed = True
                    c.close()
                    if confirmed:
                        break
                except (OSError, EOFError, json.JSONDecodeError):
                    c.close()
                time.sleep(0.05)
            self.assertTrue(confirmed, 'burst slot was not released after disconnect')

    def test_reload_during_stream_yields_stale_generation(self):
        with burst_server() as (server, addr):
            upload = BurstSocket.connect(addr)
            control = BurstSocket.connect(addr)
            upload.json_line({'op': 'burst_open', 'device': 'left',
                              'expected': 0, 'first': 30, 'count': 2})
            self.assertEqual(upload.read_json(), {'status': 'ready'})
            # Send the single delta but withhold the CRC (tail).
            upload.send_raw(struct.pack('>I', 1))
            # The original JSON connection changes the calibration code.
            control.json_line({'op': 'reload', 'device': 'left',
                               'expected': 0,
                               'anchors': [[0, 0], [10, 10]]})
            self.assertEqual(control.read_json(), {'generation': 1})
            # Complete with the correct CRC: stale wins.
            delta_bytes = struct.pack('>I', 1)
            crc = zlib.crc32(delta_bytes) & 0xffffffff
            upload.send_raw(struct.pack('>I', crc))
            self.assertEqual(upload.read_json(),
                             {'error': 'stale_generation'})
            # Batch did not advance progress (still at the earlier 23-ish
            # baseline: here fresh server -> last tick -1, so tick 1 works).
            control.json_line({'op': 'capture', 'device': 'left', 'tick': 1})
            self.assertEqual(control.read_json(), {'time': 1, 'generation': 1})
            upload.close()
            control.close()

    def test_conflict_with_current_progress_is_atomic(self):
        with burst_server() as (server, addr):
            ctrl = BurstSocket.connect(addr)
            ctrl.json_line({'op': 'capture', 'device': 'left', 'tick': 50})
            self.assertEqual(ctrl.read_json(), {'time': 50, 'generation': 0})
            conn = BurstSocket.connect(addr)
            # first tick 40 is behind current last_tick 50 -> conflict.
            ready, result = full_burst(conn, [40, 41, 60])
            self.assertEqual(ready, {'status': 'ready'})
            self.assertEqual(result, {'error': 'capture_conflict'})
            # Nothing advanced: tick 51 is the next legal value.
            conn.json_line({'op': 'capture', 'device': 'left', 'tick': 51})
            self.assertEqual(conn.read_json(), {'time': 51, 'generation': 0})
            conn.close()
            ctrl.close()

    def test_priority_bad_block_over_stale_over_conflict(self):
        with burst_server() as (server, addr):
            ctrl = BurstSocket.connect(addr)
            ctrl.json_line({'op': 'capture', 'device': 'left', 'tick': 50})
            self.assertEqual(ctrl.read_json(), {'time': 50, 'generation': 0})

            # The batch ticks [40, 41] also regress against current progress
            # (last tick 50), and the code is invalidated while the block is
            # still streaming.
            upload = BurstSocket.connect(addr)
            upload.json_line({'op': 'burst_open', 'device': 'left',
                              'expected': 0, 'first': 40, 'count': 2})
            self.assertEqual(upload.read_json(), {'status': 'ready'})
            ctrl.json_line({'op': 'reload', 'device': 'left', 'expected': 0,
                            'anchors': [[50, 50], [70, 70]]})
            self.assertEqual(ctrl.read_json(), {'generation': 1})

            # Corrupt CRC + stale code + conflicting ticks: bad_block wins.
            upload.send_raw(make_block([40, 41], corrupt_crc=True))
            self.assertEqual(upload.read_json(), {'error': 'bad_block'})
            # The connection is back on JSON and progress is untouched.
            upload.json_line({'op': 'capture', 'device': 'left', 'tick': 51})
            self.assertEqual(upload.read_json(),
                             {'time': 51, 'generation': 1})
            upload.close()

            # Confirmation-time stale over conflict: open against gen 1,
            # then advance to gen 2 mid-stream; the good block also regresses
            # against last tick 51, but stale_generation has priority.
            upload = BurstSocket.connect(addr)
            upload.json_line({'op': 'burst_open', 'device': 'left',
                              'expected': 1, 'first': 52, 'count': 2})
            self.assertEqual(upload.read_json(), {'status': 'ready'})
            ctrl.json_line({'op': 'reload', 'device': 'left', 'expected': 1,
                            'anchors': [[51, 51], [80, 80]]})
            self.assertEqual(ctrl.read_json(), {'generation': 2})
            upload.send_raw(make_block([40, 41]))
            self.assertEqual(upload.read_json(),
                             {'error': 'stale_generation'})
            upload.close()
            ctrl.close()

    def test_json_pipelined_immediately_after_crc(self):
        with burst_server() as (server, addr):
            conn = BurstSocket.connect(addr)
            ticks = [20, 21, 23]
            body = make_block(ticks)
            header = json.dumps({'op': 'burst_open', 'device': 'left',
                                 'expected': 0, 'first': 20,
                                 'count': 3}) + '\n'
            # Send header, wait ready, then pipeline block + next JSON.
            conn.send_raw(header.encode())
            self.assertEqual(conn.read_json(), {'status': 'ready'})
            pipelined = body + json.dumps(
                {'op': 'capture', 'device': 'left', 'tick': 24}).encode() + b'\n'
            conn.send_raw(pipelined)
            result = conn.read_json()
            self.assertEqual(result['last_tick'], 23)
            self.assertEqual(conn.read_json(),
                             {'time': 24, 'generation': 0})
            conn.close()

    def test_non_identity_mapping_digest_matches_capture_replay(self):
        with burst_server() as (server, addr):
            ctrl = BurstSocket.connect(addr)
            # Establish progress at the first anchor under the identity map;
            # the reload legality rule requires the new map not to cross the
            # last confirmed time.
            ctrl.json_line({'op': 'capture', 'device': 'left', 'tick': 100})
            self.assertEqual(ctrl.read_json(), {'time': 100, 'generation': 0})
            ctrl.json_line({'op': 'reload', 'device': 'left', 'expected': 0,
                            'anchors': [[100, 100], [120, 125]]})
            self.assertEqual(ctrl.read_json(), {'generation': 1})
            ctrl.close()

            ticks = [108, 109, 111]  # times 110, 111 (trunc), 113
            conn = BurstSocket.connect(addr)
            ready, result = full_burst(conn, ticks, expected=1)
            self.assertEqual(ready, {'status': 'ready'})
            rate = Fraction(5, 4)
            offset = Fraction(-25)
            times = [int(rate * t + offset) for t in ticks]
            self.assertEqual(times, [110, 111, 113])
            self.assertEqual(result, {
                'count': 3, 'last_tick': 111, 'last_time': 113,
                'generation': 1,
                'sha256': expected_digest(times),
            })
            conn.close()


class BurstWindowTests(unittest.TestCase):
    def test_window_opened_before_tail_collects_burst_and_settles(self):
        with burst_server() as (server, addr):
            burst = BurstSocket.connect(addr)
            probe = BurstSocket.connect(addr)  # ordinary JSON probe conn

            # Open the burst and send the first delta, holding the tail.
            burst.json_line({'op': 'burst_open', 'device': 'left',
                             'expected': 0, 'first': 20, 'count': 3})
            self.assertEqual(burst.read_json(), {'status': 'ready'})
            burst.send_raw(struct.pack('>I', 1))  # tick 21

            # Experimenter opens the pair window before the tail arrives.
            probe.json_line({'op': 'pair_open',
                             'devices': ['left', 'right'],
                             'end': 25, 'tolerance': 2})
            self.assertEqual(probe.read_json(), {'window': 1})

            # Finish the left burst: ticks 20,21,23 all in [.., 25].
            tail = struct.pack('>I', 2)
            delta_bytes = struct.pack('>I', 1) + struct.pack('>I', 2)
            crc = zlib.crc32(delta_bytes) & 0xffffffff
            burst.send_raw(tail + struct.pack('>I', crc))
            result = burst.read_json()
            self.assertEqual(result['count'], 3)
            self.assertEqual(result['last_time'], 23)

            # Right's contemporaneous readings plus crossing samples.
            for tick in (20, 22, 24):
                probe.json_line({'op': 'capture', 'device': 'right',
                                 'tick': tick})
                reply = probe.read_json()
                self.assertNotIn('error', reply)
            # Cross the tail on both sides so settlement is possible.
            burst.json_line({'op': 'capture', 'device': 'left', 'tick': 26})
            self.assertEqual(burst.read_json(),
                             {'time': 26, 'generation': 0})
            probe.json_line({'op': 'capture', 'device': 'right', 'tick': 27})
            self.assertEqual(probe.read_json(),
                             {'time': 27, 'generation': 0})

            probe.json_line({'op': 'pair_finish', 'window': 1})
            settled = probe.read_json()
            self.assertIn('pairs', settled)
            left_times = [p[0][1] for p in settled['pairs']]
            right_times = [p[1][1] for p in settled['pairs']]
            self.assertEqual(left_times, sorted(left_times))
            self.assertEqual(right_times, sorted(right_times))
            # All three left burst samples participated (some may be unmatched
            # only if pairing cannot use them; with these sequences all pair).
            self.assertEqual(len(settled['pairs']), 3)
            burst.close()
            probe.close()

    def test_full_window_rejects_cross_tail_batch_atomically(self):
        with burst_server() as (server, addr):
            ctrl = BurstSocket.connect(addr)
            ctrl.json_line({'op': 'pair_open',
                             'devices': ['left', 'right'],
                             'end': 10_000_000, 'tolerance': 0})
            self.assertEqual(ctrl.read_json(), {'window': 1})
            # Fill left's 4096 in-window slots with sequential captures.
            for tick in range(1, 4097):
                ctrl.json_line({'op': 'capture', 'device': 'left',
                                'tick': tick})
                reply = ctrl.read_json()
                self.assertEqual(reply.get('time'), tick)
            window = server.registry.pairs.current
            self.assertEqual(len(window.samples[0]), 4096)

            # A cross-tail batch whose first reading is still in-window hits
            # the full side and must be rejected as a whole.
            conn = BurstSocket.connect(addr)
            ticks = [4097, 4098, 11_000_000]  # last crosses end
            ready, result = full_burst(conn, ticks, expected=0)
            self.assertEqual(ready, {'status': 'ready'})
            self.assertEqual(result, {'error': 'window_full'})

            # No progress, no new samples, no crossed flag from the batch.
            clock = server.registry.clocks['left']
            self.assertEqual(clock.last_tick, 4096)
            self.assertEqual(clock.last_time, 4096)
            self.assertEqual(len(window.samples[0]), 4096)
            self.assertFalse(window.crossed[0])

            # Subsequent legal sampling still drives settlement: left crosses
            # with a capture beyond end; right fills and crosses too.
            ctrl.json_line({'op': 'capture', 'device': 'left',
                            'tick': 11_000_001})
            self.assertEqual(ctrl.read_json()['time'], 11_000_001)
            for tick in range(1, 4097):
                ctrl.json_line({'op': 'capture', 'device': 'right',
                                'tick': tick})
                self.assertNotIn('error', ctrl.read_json())
            ctrl.json_line({'op': 'capture', 'device': 'right',
                            'tick': 11_000_001})
            self.assertEqual(ctrl.read_json()['time'], 11_000_001)
            ctrl.json_line({'op': 'pair_finish', 'window': 1})
            settled = ctrl.read_json()
            self.assertIn('pairs', settled)
            conn.close()
            ctrl.close()


class BurstMaxBlockTests(unittest.TestCase):
    def test_max_count_digest_and_state(self):
        with burst_server() as (server, addr):
            count = MAX_BURST_COUNT
            ticks = list(range(count))  # first 0, deltas all 1
            conn = BurstSocket.connect(addr)
            t0 = time.time()
            ready, result = full_burst(conn, ticks)
            elapsed = time.time() - t0
            self.assertEqual(ready, {'status': 'ready'})
            self.assertNotIn('error', result, msg=result)
            self.assertEqual(result['count'], count)
            self.assertEqual(result['last_tick'], count - 1)
            self.assertEqual(result['last_time'], count - 1)
            self.assertEqual(result['generation'], 0)
            self.assertEqual(result['sha256'], expected_digest(ticks))
            # Confirm the server clock state matches.
            clock = server.registry.clocks['left']
            self.assertEqual((clock.last_tick, clock.last_time),
                             (count - 1, count - 1))
            print(f'\nmax burst {count} samples confirmed in {elapsed:.2f}s')
            conn.close()


class FastMappingEquivalenceTests(unittest.TestCase):
    def test_fast_time_matches_fraction_mapping(self):
        import random
        rng = random.Random(20261211)
        for _ in range(500):
            # Build arbitrary (rate, offset) rationals spanning the supported
            # rate window and a wide offset range, then compare the fast
            # integer formula against the exact Fraction expression.
            rate = Fraction(rng.randint(1, 4), rng.randint(1, 8))  # 1/8..4
            if rate > 2 or rate < Fraction(1, 2):
                rate = Fraction(rng.randint(1, 4), 4)  # 1/4..1 constrained below
            rate = min(max(rate, Fraction(1, 2)), Fraction(2))
            offset = Fraction(rng.randint(-10_000, 10_000),
                              rng.randint(1, 97))
            clock = Clock()
            clock.rate = rate
            clock.offset = offset
            for tick in rng.sample(range(0, 20000), 200):
                expected = int(rate * tick + offset)
                self.assertEqual(burst_mapped_time(clock, tick), expected,
                                 (rate, offset, tick))


if __name__ == '__main__':
    unittest.main(verbosity=2)
