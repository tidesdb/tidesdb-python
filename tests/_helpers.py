"""Helpers shared by the TidesDB Python binding tests."""

import time


def put_all(db, cf, pairs):
    """Commit every key-value pair in one transaction."""
    with db.begin_txn() as txn:
        for key, value in pairs:
            txn.put(cf, key, value)
        txn.commit()


def flush_and_wait(db, timeout=30.0):
    """Flush the shared memtable and wait until no flush is pending."""
    db.flush_memtable()
    deadline = time.monotonic() + timeout
    while db.is_flushing() and time.monotonic() < deadline:
        time.sleep(0.02)
