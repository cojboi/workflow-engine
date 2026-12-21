import unittest
import tempfile
from pathlib import Path
from worker import Queue, webhook


class WorkerTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.now = 0
        self.q = Queue(Path(tmp.name)/"test.db",lambda:self.now)
        self.q.enqueue("one",{"name":"test"})

    def test_duplicate(self):
        self.assertFalse(self.q.enqueue("one",{"name":"test"}))
        with self.assertRaises(ValueError):
            self.q.enqueue("one",{})

    def test_lease_recovery(self):
        a = self.q.claim()
        self.assertIsNone(self.q.claim())
        self.now = 31
        b = self.q.claim()
        self.assertEqual(self.q.finish(a),"stale")
        self.assertEqual(self.q.finish(b),"done")

    def test_stops_retrying(self):
        def fail(*args):
            raise OSError()
        for clock in [0,2,6,14]:
            self.now = clock
            self.assertEqual(self.q.tick(fail),"failed" if clock==14 else "queued")
            self.assertIsNone(self.q.claim())
        self.now = 100
        self.assertIsNone(self.q.claim())

    def test_scheduled_job(self):
        self.q.enqueue("later",{},10)
        seen = []
        deliver = lambda event,data: seen.append(event)
        self.q.tick(deliver)
        self.assertEqual(self.q.tick(deliver),"idle")
        self.now = 10
        self.q.tick(deliver)
        self.assertEqual(seen,["one","later"])

    def test_requires_https(self):
        with self.assertRaises(ValueError):
            webhook("http://example.invalid")
