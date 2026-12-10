import unittest

from demo import main, session


class ClockTests(unittest.TestCase):
    def test_live_reload(self):
        main()

    def test_stale_candidate_and_regressed_tick_leave_clock_unchanged(self):
        with session() as send:
            self.assertEqual(send('capture', tick=5)['time'], 5)
            self.assertIn('error', send('reload', expected=1, anchors=[[0, 0], [10, 10]]))
            self.assertIn('error', send('capture', tick=4))
            self.assertEqual(send('capture', tick=6), {'time': 6, 'generation': 0})

    def test_repeated_truncated_time_is_explicitly_refused(self):
        with session() as send:
            self.assertEqual(send('reload', expected=0, anchors=[[0, 10], [4, 12]])['generation'], 1)
            self.assertEqual(send('capture', tick=0)['time'], 10)
            self.assertIn('error', send('capture', tick=1))
            self.assertEqual(send('capture', tick=2)['time'], 11)
