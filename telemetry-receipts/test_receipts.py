import sqlite3
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from itertools import product
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Barrier

from receipts import MAX_SEQUENCE, Receipt, Receiver, Rejected


class TestReceipts(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name) / "test.sqlite"
        self.rx = Receiver(self.path)
        # Observe actual SQL effects independently of the return value.
        with closing(sqlite3.connect(self.path)) as db:
            db.executescript("""
                CREATE TABLE effects (stream TEXT, seq INTEGER, value INTEGER);
                CREATE TRIGGER inserted AFTER INSERT ON latest BEGIN
                    INSERT INTO effects VALUES (new.stream, new.seq, new.milli_c);
                END;
                CREATE TRIGGER updated AFTER UPDATE ON latest BEGIN
                    INSERT INTO effects VALUES (new.stream, new.seq, new.milli_c);
                END;
            """)

    def effects(self):
        with closing(sqlite3.connect(self.path)) as db:
            return db.execute('SELECT * FROM effects ORDER BY rowid').fetchall()

    def test_lost_ack_restart(self):
        first = self.rx.accept('a', 1, 20000)
        self.assertEqual(Receiver(self.path).accept('a', 1, 20000), first)
        self.assertEqual(self.effects(), [('a', 1, 20000)])

    def test_sequence_rules(self):
        for seq, temp, reason in [(2, 22, 'gap'), (1, 22, None), (1, 24, 'conflict'),
                                  (3, 22, 'gap'), (2, 24, None), (1, 22, 'stale')]:
            if reason:
                with self.assertRaisesRegex(Rejected, reason):
                    self.rx.accept('a', seq, temp)
            else:
                self.assertEqual(self.rx.accept('a', seq, temp), Receipt('a', seq, temp))
        self.assertEqual(self.effects(), [('a', 1, 22), ('a', 2, 24)])

    def test_stream_independence(self):
        for stream, seq in [('a', 1), ('a', 2), ('b', 1), ('a', 2)]:
            self.rx.accept(stream, seq, 0)
        self.assertEqual(len(self.effects()), 3)
        self.assertEqual(self.rx.accept('b', 1, 0), Receipt('b', 1, 0))

    def test_validation(self):
        for stream in ['', 'a\n', 'A', 'a' * 49, 'é', False, None]:
            with self.assertRaises(ValueError):
                self.rx.accept(stream, 1, 0)
        for seq in [False, True, 1.0, 0, -1, MAX_SEQUENCE + 1, '1']:
            with self.assertRaises(ValueError):
                self.rx.accept('a', seq, 0)
        for temp in [True, 1.0, -273151, 1000001, float('nan'), '20']:
            with self.assertRaises(ValueError):
                self.rx.accept('a', 1, temp)
        self.assertEqual(self.effects(), [])
        self.rx.accept('a', 1, -273150)
        self.rx.accept('a', 2, 1000000)

    def test_storage_abort_is_not_acknowledged(self):
        self.rx.accept('a', 1, 10)
        with closing(sqlite3.connect(self.path)) as db:
            db.executescript("""
                CREATE TRIGGER abort_write AFTER UPDATE ON latest BEGIN
                    SELECT RAISE(ABORT, 'simulated storage error');
                END;
            """)
            with self.assertRaisesRegex(sqlite3.IntegrityError, 'simulated'):
                self.rx.accept('a', 2, 20)
            db.execute("DROP TRIGGER abort_write")
        self.assertEqual(self.rx.accept('a', 1, 10), Receipt('a', 1, 10))
        self.rx.accept('a', 2, 20)
        self.assertEqual(self.effects(), [('a', 1, 10), ('a', 2, 20)])

    def race(self, readings):
        barrier = Barrier(len(readings))
        def submit(temp):
            receiver = Receiver(self.path)
            barrier.wait(timeout=5)
            try:
                return receiver.accept('a', 1, temp)
            except Rejected as reason:
                return str(reason)
        with ThreadPoolExecutor(max_workers=len(readings)) as pool:
            return list(pool.map(submit, readings))

    def test_concurrent_retries(self):
        self.assertEqual(self.race([12] * 8), [Receipt('a', 1, 12)] * 8)
        self.assertEqual(self.effects(), [('a', 1, 12)])

    def test_concurrent_conflict(self):
        outcomes = self.race([21, 22])
        self.assertEqual(outcomes.count('conflict'), 1)
        winner, = self.effects()
        self.assertIn(Receipt(*winner), outcomes)

    def test_short_traces_against_history_model(self):
        # Independent oracle retains the whole accepted history, unlike the receiver.
        alphabet = [(1, 0), (1, 1), (2, 0), (3, 0)]
        expected = []
        for i, trace in enumerate(product(alphabet, repeat=4)):
            stream = 's' + str(i)
            history = []
            for seq, temp in trace:
                if seq == len(history) + 1:
                    history.append(temp)
                    expected.append((stream, seq, temp))
                    reason = None
                elif seq > len(history):
                    reason = 'gap'
                elif seq < len(history):
                    reason = 'stale'
                else:
                    reason = None if history[-1] == temp else 'conflict'
                if reason:
                    with self.assertRaisesRegex(Rejected, reason):
                        self.rx.accept(stream, seq, temp)
                else:
                    self.assertEqual(self.rx.accept(stream, seq, temp), Receipt(stream, seq, temp))
        self.assertEqual(self.effects(), expected)


if __name__ == '__main__':
    unittest.main()
