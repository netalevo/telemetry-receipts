# Telemetry receipts under lost acknowledgments

A sensor sends reading 1. Its receiver commits the reading, but the reply disappears. The sensor retries after the receiver restarts. Can it recover the same acknowledgment without writing the reading twice?

This Python reference receiver uses one SQLite row per authorized stream. It models a **stop-and-wait** protocol with one outstanding reading at a time. The sender must retain that exact reading until it gets a matching receipt. All examples use synthetic data.

## Try it

Run from the extracted directory with Python 3.10+ and SQLite 3.24+ using only the standard library. The demo and tests use temporary directories.

~~~sh
python3 demo.py
python3 -m unittest -v
~~~

| Incoming sequence | Temperature in millidegrees Celsius | Outcome | Stored sequence |
|---|---|---|---|
| 1 | 20125 | Commit, reply lost | 1 |
| 1 | 20125 | Same receipt after restart | 1 |
| 1 | 30000 | Conflict | 1 |
| 3 | 21000 | Gap | 1 |
| 2 | 21000 | Commit | 2 |
| 1 | 20125 | Stale | 2 |

## Receiver contract

The caller authenticates a device and maps it to an authorized stream **before** calling Receiver.accept. Only the sequence and temperature should come from the sender. The demo calls the receiver directly. There is no network server, device enrollment service or cryptographic signature. A receipt is a matching tuple returned over a trusted channel.

- Stream IDs have 1–48 lowercase ASCII letters, digits, underscores or hyphens and begin with a letter or digit. The first sequence is 1. The last possible sequence is 2⁶³ − 1. Neither rollover nor counter reset is allowed.
- Readings use integers from −273150 through 1000000 inclusive. Python booleans and floating-point values are rejected. The bounds are a sample application policy.
- Acquire a write transaction with BEGIN IMMEDIATE before reading the current row. Accept the next consecutive number. For an identical repeat of the latest tuple, return the same receipt without a second write. Reject older numbers, conflicting values and gaps.
- Commit before acknowledging. If storage fails or the reply is missing, keep the same outstanding message and retry with backoff. On a conflict, gap or stale reply, reconcile state with the operator. Never skip forward automatically.

## Evidence and limits

The tests use SQL triggers to count actual writes. They include eight concurrent identical retries, two competing readings, restart after a dropped reply and a simulated storage abort. A separate history-based model checks all 256 length-four traces over a four-message alphabet. That covers 1,024 decisions, a bounded sample of possible histories.

This design preserves only the latest reading. It does not support pipelining, historical receipts, arbitrary reordering, or exactly-once delivery to external systems. Restoring an old database can lose deduplication state. SQLite serializes writers, including writers for different streams. The demo assumes a trusted local filesystem. It does not test physical power loss or a distributed database.

## Peer review

- Does an identical retry cause any extra INSERT or UPDATE, including under concurrency?
- Which state must the sender persist if it can reboot just after a send?
- What changes would a bounded window of outstanding messages require?

See [SECURITY.md](SECURITY.md) for private reporting guidance. Relevant SQLite documentation covers [transactions](https://sqlite.org/lang_transaction.html) and [UPSERT](https://sqlite.org/lang_upsert.html).
