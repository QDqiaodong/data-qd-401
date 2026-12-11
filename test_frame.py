import json
import tempfile
import unittest

from clock import Journal, Registry


class FrameTests(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp()
        self.journal = Journal(self.dir, ['left', 'right', 'other'], 4)
        self.registry = Registry(['left', 'right', 'other'], self.journal)

    def apply(self, **message):
        try:
            return self.registry.apply(message)
        except ValueError as error:
            return {'error': str(error)}

    def test_frame_atomic_on_quota_refusal(self):
        for tick in (1, 2, 3, 4):
            self.assertNotIn('error', self.apply(op='capture', device='right', tick=tick))
        reply = self.apply(op='frame_capture', samples=[['left', 5], ['right', 5]])
        self.assertEqual(reply, {'error': 'archive_full'})
        # left did not advance at all.
        self.assertEqual(self.apply(op='frame_next'), {'frame': None})
        self.assertEqual(self.apply(op='export_open', device='left'),
                         {'export': 1, 'after': 0, 'last': 0})

    def test_frame_rows_and_delivery(self):
        self.apply(op='capture', device='left', tick=1)
        self.apply(op='capture', device='right', tick=1)
        reply = self.apply(op='frame_capture', samples=[['right', 2], ['left', 2]])
        self.assertEqual(reply['frame'], 1)
        self.assertEqual([row[0] for row in reply['rows']], ['right', 'left'])
        self.assertEqual([row[1] for row in reply['rows']], [2, 2])
        # frame not deliverable until both probes' earlier independent samples
        # are acknowledged.
        self.assertEqual(self.apply(op='frame_next'), {'frame': None})
        for device in ('left', 'right'):
            ticket = self.apply(op='export_open', device=device)
            self.assertEqual(ticket['last'], 1)
            self.apply(op='export_ack', device=device, export=ticket['export'],
                       through=1)
            self.apply(op='export_close', device=device, export=ticket['export'])
        got = self.apply(op='frame_next')
        self.assertEqual(got['frame'], 1)
        self.assertEqual([row[0] for row in got['rows']], ['right', 'left'])
        self.assertEqual(self.apply(op='frame_ack', frame=1), {'acked': True})
        self.assertEqual(self.apply(op='frame_next'), {'frame': None})

    def test_restart_preserves_frames_and_tickets(self):
        self.apply(op='capture', device='left', tick=1)
        self.apply(op='frame_capture', samples=[['left', 2], ['right', 2]])
        ticket = self.apply(op='export_open', device='left')
        reloaded = Journal(self.dir, ['left', 'right', 'other'], 4)
        registry = Registry(['left', 'right', 'other'], reloaded)
        self.assertEqual(registry.apply({'op': 'frame_next'}), {'frame': None})
        self.assertEqual(reloaded.devs['left'].ticket, {
            'id': ticket['export'], 'after': 0, 'last': 1})
        self.assertEqual(registry.apply({'op': 'export_read', 'device': 'left',
                                         'export': ticket['export'], 'after': 0,
                                         'limit': 10}),
                         {'rows': [[1, 1, 1, 0]]})

    def test_frame_numbers_never_reused(self):
        self.apply(op='frame_capture', samples=[['left', 1], ['right', 1]])
        second = self.apply(op='frame_capture', samples=[['left', 2], ['right', 2]])
        self.assertEqual(second['frame'], 2)
        # frame 1 is ahead of frame 2 in FIFO order; acking 2 is refused.
        self.assertIn('error', self.apply(op='frame_ack', frame=2))
        self.assertEqual(self.apply(op='frame_next')['frame'], 1)
        reloaded = Journal(self.dir, ['left', 'right', 'other'], 4)
        self.assertEqual(reloaded.next_frame, 3)

    def test_validation(self):
        self.assertIn('error', self.apply(op='frame_capture',
                                          samples=[['left', 1], ['left', 2]]))
        self.assertIn('error', self.apply(op='frame_capture', samples=[['left', 1]]))
        self.assertIn('error', self.apply(op='frame_capture',
                                          samples=[['left', 1], ['nope', 1]]))
        self.assertIn('error', self.apply(op='frame_capture',
                                          samples=[['left', 1], ['right', -1]]))
        self.assertIn('error', self.apply(op='frame_ack', frame=99))


if __name__ == '__main__':
    unittest.main()
