"""Per-probe calibration pending and crash-resumable publication.

Run with:  python3 -B -m unittest -v test_calibration_pending.py
"""

import json
import os
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest

from clock import Journal, Registry


def apply(registry, **message):
    try:
        return registry.apply(message)
    except ValueError as error:
        return {'error': str(error)}


class PendingUnitTests(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp()
        self.journal = Journal(self.dir, ['left', 'right'], 64)
        self.registry = Registry(['left', 'right'], self.journal)
        for device in ('left', 'right'):
            self.assertEqual(apply(self.registry, op='capture', device=device,
                                   tick=10),
                             {'time': 10, 'generation': 0})

    def reload(self, device, anchors, expected=0):
        return apply(self.registry, op='reload', device=device,
                     expected=expected, anchors=anchors)

    def test_pending_blocks_only_the_calibrating_probe(self):
        journal = self.journal
        original = journal.begin_reload

        # Simulate the durable preparation being slow: mark pending, then hold
        # the "disk write" open while another thread samples the other probe.
        release = threading.Event()

        def slow_begin(device, planned, pause_flag):
            journal.pending.add(device)
            release.wait(5)
            original(device, planned, pause_flag)

        journal.begin_reload = slow_begin
        result = {}

        def do_reload():
            result['reply'] = self.reload('left', [[10, 20], [12, 24]])

        thread = threading.Thread(target=do_reload)
        thread.start()
        deadline = time.time() + 5
        while 'left' not in journal.pending and time.time() < deadline:
            time.sleep(0.01)
        self.assertIn('left', journal.pending)

        # The other probe keeps confirming readings while left is pending.
        self.assertEqual(apply(self.registry, op='capture', device='right',
                               tick=11), {'time': 11, 'generation': 0})
        # Every request touching the pending probe is refused before any
        # progress/quota/generation work.
        self.assertEqual(apply(self.registry, op='capture', device='left',
                               tick=11), {'error': 'calibration_pending'})
        self.assertEqual(apply(self.registry, op='frame_capture',
                               samples=[['left', 11], ['right', 12]]),
                         {'error': 'calibration_pending'})
        self.assertEqual(self.reload('left', [[10, 20], [12, 24]]),
                         {'error': 'calibration_pending'})
        # The refused frame did not confirm right either.
        self.assertEqual(self.registry.clocks['right'].last_tick, 11)

        release.set()
        thread.join(5)
        self.assertEqual(result['reply'], {'generation': 1})
        self.assertNotIn('left', journal.pending)

        # A restart preserves the published mapping, clears pending, and the
        # new generation and mapping apply to the next reading.
        reloaded = Journal(self.dir, ['left', 'right'], 64)
        self.assertNotIn('left', reloaded.pending)
        self.assertEqual(reloaded.devs['left'].clock.generation, 1)
        registry = Registry(['left', 'right'], reloaded)
        self.assertEqual(apply(registry, op='capture', device='left', tick=12),
                         {'time': 24, 'generation': 1})
        # Right's confirmed tick 11 survives, so re-reporting it is refused.
        self.assertIn('error', apply(registry, op='capture', device='right',
                                     tick=11))
        self.assertEqual(apply(registry, op='capture', device='right', tick=12),
                         {'time': 12, 'generation': 0})

    def test_crash_before_publication_discards_calibration(self):
        # Durably prepare the calibration but never publish it, as a crash in
        # the fault window would.
        clock = self.journal.devs['left'].clock
        planned = clock.plan_reload(0, [[10, 20], [12, 24]])
        self.journal.begin_reload('left', planned, None)
        self.journal.pending.add('left')
        # Confirm a reading on the unrelated probe after preparation.
        self.assertEqual(apply(self.registry, op='capture', device='right',
                               tick=11), {'time': 11, 'generation': 0})

        restarted = Journal(self.dir, ['left', 'right'], 64)
        self.assertNotIn('left', restarted.pending)
        left = restarted.devs['left'].clock
        self.assertEqual(left.generation, 0)
        # The old mapping and progress are intact, and right's reading stands.
        self.assertEqual((left.last_tick, left.last_time), (10, 10))
        registry = Registry(['left', 'right'], restarted)
        self.assertEqual(apply(registry, op='capture', device='left', tick=11),
                         {'time': 11, 'generation': 0})
        self.assertIn('error', apply(registry, op='capture', device='right',
                                     tick=11))

    def test_unrelated_reload_proceeds_while_pending(self):
        journal = self.journal
        original = journal.begin_reload
        release = threading.Event()

        def slow_begin(device, planned, pause_flag):
            journal.pending.add(device)
            if device == 'left':
                release.wait(5)
            original(device, planned, pause_flag)

        journal.begin_reload = slow_begin
        thread = threading.Thread(
            target=lambda: self.reload('left', [[10, 20], [12, 24]]))
        thread.start()
        deadline = time.time() + 5
        while 'left' not in journal.pending and time.time() < deadline:
            time.sleep(0.01)

        # Right's own calibration is not blocked by left's preparation.
        self.assertEqual(self.reload('right', [[11, 11], [31, 31]]),
                         {'generation': 1})
        self.assertEqual(apply(self.registry, op='capture', device='right',
                               tick=12), {'time': 12, 'generation': 1})
        self.assertIn('left', journal.pending)

        release.set()
        thread.join(5)

    def test_success_receipt_survives_restart(self):
        self.assertEqual(self.reload('left', [[10, 20], [12, 24]]),
                         {'generation': 1})
        restarted = Journal(self.dir, ['left', 'right'], 64)
        self.assertEqual(restarted.devs['left'].clock.generation, 1)


def _free_port():
    with socket.socket() as sock:
        sock.bind(('127.0.0.1', 0))
        return sock.getsockname()[1]


class PendingProcessTests(unittest.TestCase):
    """End-to-end: pause a real process, keep the other probe fast, SIGKILL."""

    def setUp(self):
        self.dir = tempfile.mkdtemp()
        self.port = _free_port()
        self.proc = None

    def tearDown(self):
        self.stop()

    def stop(self):
        if self.proc is not None:
            if self.proc.poll() is None:
                self.proc.kill()
            self.proc.wait()
            if self.proc.stdout is not None:
                self.proc.stdout.close()
            self.proc = None

    def start(self):
        self.proc = subprocess.Popen(
            [sys.executable, '-B', 'clock.py', '--port', str(self.port),
             '--journal', self.dir, '--retain', '64', '--fault-fixture',
             'left', 'right'],
            stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
            cwd=os.path.dirname(os.path.abspath(__file__)))
        deadline = time.time() + 10
        while time.time() < deadline:
            try:
                with socket.create_connection(('127.0.0.1', self.port), timeout=0.2):
                    return
            except OSError:
                time.sleep(0.02)
        raise AssertionError('server did not start')

    def connect(self):
        sock = socket.create_connection(('127.0.0.1', self.port), timeout=5)
        sock.settimeout(5)
        return sock, sock.makefile('rwb')

    @staticmethod
    def send(stream, **message):
        stream.write(json.dumps(message).encode() + b'\n')
        stream.flush()
        return json.loads(stream.readline())

    def wait_paused(self):
        line = self.proc.stdout.readline()
        self.assertEqual(line, b'CLOCK_PAUSED\n')

    def test_paused_reload_does_not_block_other_probe_then_recovers(self):
        self.start()
        left, left_stream = self.connect()
        right, right_stream = self.connect()
        try:
            for device, stream in (('left', left_stream), ('right', right_stream)):
                self.assertEqual(self.send(stream, op='capture', device=device,
                                           tick=10),
                                 {'time': 10, 'generation': 0})

            # Pause left's legal calibration at before_commit.
            left_stream.write(json.dumps({
                'op': 'reload', 'device': 'left', 'expected': 0,
                'anchors': [[10, 20], [12, 24]],
                '_pause': 'before_commit'}).encode() + b'\n')
            left_stream.flush()
            self.wait_paused()

            # Right keeps confirming each reading within 750 ms, identity map,
            # generation 0, while left's calibration stays prepared.
            for tick in range(11, 43):
                started = time.time()
                reply = self.send(right_stream, op='capture', device='right',
                                  tick=tick)
                elapsed = time.time() - started
                self.assertLessEqual(elapsed, 0.75, msg=f'tick {tick} waited')
                self.assertEqual(reply, {'time': tick, 'generation': 0})

            # left is pending: its reading, a frame involving it and a repeat
            # calibration are all refused.  They arrive on another connection
            # because the left connection is still blocked in its paused
            # reload handler.
            self.assertEqual(self.send(right_stream, op='capture', device='left',
                                       tick=11),
                             {'error': 'calibration_pending'})
            self.assertEqual(self.send(right_stream, op='frame_capture',
                                       samples=[['left', 11], ['right', 43]]),
                             {'error': 'calibration_pending'})
            self.assertEqual(self.send(right_stream, op='reload', device='left',
                                       expected=0, anchors=[[10, 20], [12, 24]]),
                             {'error': 'calibration_pending'})

            # Kill the service while the calibration is still paused.
            self.stop()
            left.close()
            right.close()
        finally:
            try:
                left.close()
            except OSError:
                pass
            try:
                right.close()
            except OSError:
                pass

        # Restart on the same directory: right's progress survives so 42 is
        # refused and 43 succeeds; left's prepared calibration was discarded.
        self.start()
        left, left_stream = self.connect()
        right, right_stream = self.connect()
        try:
            self.assertIn('error', self.send(right_stream, op='capture',
                                             device='right', tick=42))
            self.assertEqual(self.send(right_stream, op='capture', device='right',
                                       tick=43),
                             {'time': 43, 'generation': 0})
            self.assertEqual(self.send(left_stream, op='capture', device='left',
                                       tick=11),
                             {'time': 11, 'generation': 0})
            # The same calibration now succeeds and becomes generation 1.
            self.assertEqual(self.send(left_stream, op='reload', device='left',
                                       expected=0, anchors=[[10, 20], [12, 24]]),
                             {'generation': 1})
            self.assertEqual(self.send(left_stream, op='capture', device='left',
                                       tick=12),
                             {'time': 24, 'generation': 1})
        finally:
            left.close()
            right.close()


if __name__ == '__main__':
    unittest.main(verbosity=2)
