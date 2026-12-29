"""A stop-and-wait receiver for one latest reading per authenticated stream."""
from dataclasses import dataclass
from pathlib import Path
import re
import sqlite3

MAX_SEQUENCE = 2**63 - 1
STREAM = re.compile(r"[a-z0-9][a-z0-9_-]{0,47}")


@dataclass(frozen=True)
class Receipt:
    stream: str
    sequence: int
    milli_celsius: int


class Rejected(ValueError):
    """The sender must reconcile state before submitting a different reading."""


class Receiver:
    """Trusted calling code supplies an authorized stream. The payload cannot select it."""

    def __init__(self, path: Path):
        self.path = Path(path)
        if str(self.path) == ':memory:':
            raise ValueError('A persistent database is required')
        db = self._connect()
        try:
            db.execute("""
                CREATE TABLE IF NOT EXISTS latest (
                    stream TEXT PRIMARY KEY NOT NULL,
                    seq INTEGER NOT NULL CHECK(seq > 0),
                    milli_c INTEGER NOT NULL CHECK(milli_c BETWEEN -273150 AND 1000000)
                ) WITHOUT ROWID
            """)
        finally:
            db.close()

    def _connect(self):
        db = sqlite3.connect(self.path, isolation_level=None, timeout=5)
        db.execute("PRAGMA synchronous=FULL")
        return db

    def accept(self, authorized_stream: str, sequence: int, milli_celsius: int) -> Receipt:
        """Acknowledge only after commit. Propagate storage errors to the transport."""
        if type(authorized_stream) is not str or not STREAM.fullmatch(authorized_stream):
            raise ValueError('Invalid stream')
        if type(sequence) is not int or not 1 <= sequence <= MAX_SEQUENCE:
            raise ValueError('Invalid sequence')
        if type(milli_celsius) is not int or not -273150 <= milli_celsius <= 1000000:
            raise ValueError('Invalid temperature')
        receipt = Receipt(authorized_stream, sequence, milli_celsius)
        db = self._connect()
        try:
            # Reserve the write transaction before comparing against the latest sequence.
            db.execute("BEGIN IMMEDIATE")
            row = db.execute("SELECT seq, milli_c FROM latest WHERE stream = ?",
                             (authorized_stream,)).fetchone()
            last = row[0] if row else 0
            if sequence < last:
                raise Rejected('stale')
            if sequence > last + 1:
                raise Rejected('gap')
            if sequence == last:
                if milli_celsius != row[1]:
                    raise Rejected('conflict')
                # Identical retry. Deliberately perform no INSERT or UPDATE.
            else:
                db.execute("""
                    INSERT INTO latest(stream, seq, milli_c) VALUES (?, ?, ?)
                    ON CONFLICT(stream) DO UPDATE SET
                        seq = excluded.seq, milli_c = excluded.milli_c
                """, (authorized_stream, sequence, milli_celsius))
            db.execute("COMMIT")
            return receipt
        except BaseException:
            if db.in_transaction:
                db.execute("ROLLBACK")
            raise
        finally:
            db.close()
