"""
Tests for the TidesDB 10 transaction API.

Isolation levels, snapshots and point-in-time reads, latest reads with a write
base, range and prefix deletes, timeouts, cross-thread aborts and two-phase
commit.
"""

import threading
import time

import pytest

import tidesdb

from ._helpers import flush_and_wait, put_all

ISO = tidesdb.IsolationLevel


class TestIsolationLevels:
    """Tests for the five isolation levels."""

    def test_every_level_begins_and_commits(self, db, cf):
        """Test that a transaction can begin and commit at every level."""
        for level in ISO:
            with db.begin_txn_with_isolation(level) as txn:
                txn.put(cf, f"k{int(level)}".encode(), b"v")
                txn.commit()
                assert txn.state() == tidesdb.TxnState.COMMITTED
        with db.begin_txn() as txn:
            for level in ISO:
                assert txn.get(cf, f"k{int(level)}".encode()) == b"v"

    def test_read_uncommitted_ceiling(self, db, cf):
        """Test that read uncommitted reads below no ceiling."""
        with db.begin_txn_with_isolation(ISO.READ_UNCOMMITTED) as txn:
            assert txn.read_snapshot() == 2**64 - 1

    def test_read_committed_sees_new_commits(self, db, cf):
        """Test that read committed re-reads its ceiling on every operation."""
        put_all(db, cf, [(b"k", b"1")])
        with db.begin_txn_with_isolation(ISO.READ_COMMITTED) as reader:
            assert reader.get(cf, b"k") == b"1"
            put_all(db, cf, [(b"k", b"2")])
            assert reader.get(cf, b"k") == b"2"

    def test_repeatable_read_is_frozen(self, db, cf):
        """Test that repeatable read keeps the version it began with."""
        put_all(db, cf, [(b"k", b"1")])
        with db.begin_txn_with_isolation(ISO.REPEATABLE_READ) as reader:
            frozen = reader.read_snapshot()
            assert reader.get(cf, b"k") == b"1"
            put_all(db, cf, [(b"k", b"2")])
            assert reader.get(cf, b"k") == b"1"
            assert reader.read_snapshot() == frozen

    def test_repeatable_read_validates_reads(self, db, cf):
        """Test that a key read and then changed refuses the commit."""
        put_all(db, cf, [(b"k", b"1")])
        txn = db.begin_txn_with_isolation(ISO.REPEATABLE_READ)
        txn.get(cf, b"k")
        put_all(db, cf, [(b"k", b"2")])
        txn.put(cf, b"other", b"x")
        with pytest.raises(tidesdb.TidesDBError) as exc_info:
            txn.commit()
        assert exc_info.value.is_conflict()
        txn.close()

    def test_snapshot_first_committer_wins(self, db, cf):
        """Test that two snapshot writers of one key cannot both commit."""
        put_all(db, cf, [(b"k", b"0")])
        a = db.begin_txn_with_isolation(ISO.SNAPSHOT)
        b = db.begin_txn_with_isolation(ISO.SNAPSHOT)
        a.put(cf, b"k", b"a")
        b.put(cf, b"k", b"b")
        a.commit()
        with pytest.raises(tidesdb.TidesDBError) as exc_info:
            b.commit()
        assert exc_info.value.code == tidesdb.TDB_ERR_CONFLICT
        a.close()
        b.close()
        with db.begin_txn() as txn:
            assert txn.get(cf, b"k") == b"a"

    def test_serializable_read_conflict(self, db, cf):
        """Test that serializable validates what it read."""
        put_all(db, cf, [(b"x", b"0"), (b"y", b"0")])
        txn = db.begin_txn_with_isolation(ISO.SERIALIZABLE)
        txn.get(cf, b"x")
        put_all(db, cf, [(b"x", b"1")])
        txn.put(cf, b"y", b"1")
        with pytest.raises(tidesdb.TidesDBError) as exc_info:
            txn.commit()
        assert exc_info.value.is_conflict()
        txn.close()

    def test_conflicts_are_counted(self, db, cf):
        """Test that refused commits show up in txn_conflicts."""
        before = db.get_db_stats().txn_conflicts
        a = db.begin_txn_with_isolation(ISO.SNAPSHOT)
        b = db.begin_txn_with_isolation(ISO.SNAPSHOT)
        a.put(cf, b"k", b"a")
        b.put(cf, b"k", b"b")
        a.commit()
        with pytest.raises(tidesdb.TidesDBError):
            b.commit()
        a.close()
        b.close()
        assert db.get_db_stats().txn_conflicts == before + 1

    def test_scan_records_range_for_conflicts(self, db, cf):
        """Test that a key appearing inside a scanned range refuses a repeatable read commit."""
        put_all(db, cf, [(b"a", b"1"), (b"c", b"3")])
        txn = db.begin_txn_with_isolation(ISO.REPEATABLE_READ)
        with txn.new_iterator(cf) as it:
            it.seek_to_first()
            assert len(list(it)) == 2
        put_all(db, cf, [(b"b", b"2")])
        txn.put(cf, b"z", b"1")
        with pytest.raises(tidesdb.TidesDBError) as exc_info:
            txn.commit()
        assert exc_info.value.is_conflict()
        txn.close()

    def test_begin_txn_cf_uses_family_default(self, db):
        """Test that begin_txn_cf takes the family's default isolation level."""
        config = tidesdb.ColumnFamilyConfig(default_isolation_level=ISO.REPEATABLE_READ)
        db.create_column_family("rr", config)
        rr = db.get_column_family("rr")
        put_all(db, rr, [(b"k", b"1")])

        with db.begin_txn_cf(rr) as txn:
            assert txn.get(rr, b"k") == b"1"
            put_all(db, rr, [(b"k", b"2")])
            # frozen at begin, as repeatable read is
            assert txn.get(rr, b"k") == b"1"

        with db.begin_txn() as txn:
            put_all(db, rr, [(b"k", b"3")])
            # the database default, read committed, sees new commits
            assert txn.get(rr, b"k") == b"3"


class TestNonTrackingReads:
    """Tests for get_notrack() and contains()."""

    def test_get_notrack_returns_value(self, db, cf):
        """Test that get_notrack reads like get."""
        put_all(db, cf, [(b"k", b"v")])
        with db.begin_txn() as txn:
            assert txn.get_notrack(cf, b"k") == b"v"
            with pytest.raises(tidesdb.TidesDBError) as exc_info:
                txn.get_notrack(cf, b"absent")
            assert exc_info.value.is_not_found()

    def test_contains(self, db, cf):
        """Test the existence check."""
        put_all(db, cf, [(b"k", b"v")])
        with db.begin_txn() as txn:
            assert txn.contains(cf, b"k") is True
            assert txn.contains(cf, b"absent") is False

    def test_notrack_reads_do_not_conflict(self, db, cf):
        """Test that untracked reads stay out of the conflict footprint."""
        put_all(db, cf, [(b"k", b"1")])
        txn = db.begin_txn_with_isolation(ISO.SERIALIZABLE)
        assert txn.get_notrack(cf, b"k") == b"1"
        assert txn.contains(cf, b"k")
        put_all(db, cf, [(b"k", b"2")])
        txn.put(cf, b"other", b"x")
        txn.commit()
        txn.close()

    def test_tracked_read_does_conflict(self, db, cf):
        """Test the same shape with a tracked read, as a control."""
        put_all(db, cf, [(b"k", b"1")])
        txn = db.begin_txn_with_isolation(ISO.SERIALIZABLE)
        assert txn.get(cf, b"k") == b"1"
        put_all(db, cf, [(b"k", b"2")])
        txn.put(cf, b"other", b"x")
        with pytest.raises(tidesdb.TidesDBError) as exc_info:
            txn.commit()
        assert exc_info.value.is_conflict()
        txn.close()


class TestLatestReadAndWriteBase:
    """Tests for get_latest() and set_write_base()."""

    def test_get_latest_reads_past_the_snapshot(self, db, cf):
        """Test that get_latest returns the newest committed version, not the snapshot's."""
        put_all(db, cf, [(b"k", b"1")])
        with db.begin_txn_with_isolation(ISO.SNAPSHOT) as txn:
            snap = txn.read_snapshot()
            put_all(db, cf, [(b"k", b"2")])
            assert txn.get(cf, b"k") == b"1"
            value, seq = txn.get_latest(cf, b"k")
            assert value == b"2"
            assert seq > snap

    def test_get_latest_absent_key(self, db, cf):
        """Test that an absent key reads as None with a sequence still reported."""
        put_all(db, cf, [(b"other", b"x")])
        with db.begin_txn_with_isolation(ISO.SNAPSHOT) as txn:
            value, seq = txn.get_latest(cf, b"absent")
            assert value is None
            assert seq >= 0

    def test_get_latest_own_write(self, db, cf):
        """Test that the transaction's own write is returned."""
        with db.begin_txn_with_isolation(ISO.SNAPSHOT) as txn:
            txn.put(cf, b"k", b"mine")
            value, _ = txn.get_latest(cf, b"k")
            assert value == b"mine"

    def test_get_latest_below_snapshot_isolation(self, db, cf):
        """Test that below snapshot isolation get_latest is get with a sequence of 0."""
        put_all(db, cf, [(b"k", b"v")])
        with db.begin_txn_with_isolation(ISO.READ_COMMITTED) as txn:
            assert txn.get_latest(cf, b"k") == (b"v", 0)

    def test_get_latest_empty_key_rejected(self, db, cf):
        """Test that an empty key is refused."""
        with db.begin_txn_with_isolation(ISO.SNAPSHOT) as txn:
            with pytest.raises(tidesdb.TidesDBError) as exc_info:
                txn.get_latest(cf, b"")
            assert exc_info.value.code == tidesdb.TDB_ERR_INVALID_ARGS

    def test_snapshot_commit_conflicts_without_write_base(self, db, cf):
        """Test the control case: a snapshot write over a newer commit conflicts."""
        put_all(db, cf, [(b"row", b"1")])
        txn = db.begin_txn_with_isolation(ISO.SNAPSHOT)
        put_all(db, cf, [(b"row", b"2")])

        value, _ = txn.get_latest(cf, b"row")
        assert value == b"2"
        txn.put(cf, b"row", b"3")
        with pytest.raises(tidesdb.TidesDBError) as exc_info:
            txn.commit()
        assert exc_info.value.code == tidesdb.TDB_ERR_CONFLICT
        txn.close()

    def test_write_base_lets_snapshot_commit(self, db, cf):
        """Test that set_write_base lets a snapshot commit succeed where it would conflict."""
        put_all(db, cf, [(b"row", b"1")])
        txn = db.begin_txn_with_isolation(ISO.SNAPSHOT)
        # committed after the snapshot, so a plain snapshot write of row conflicts
        put_all(db, cf, [(b"row", b"2")])

        value, seq = txn.get_latest(cf, b"row")
        assert value == b"2"
        txn.put(cf, b"row", b"3")
        txn.set_write_base(cf, b"row", seq)
        txn.commit()
        txn.close()

        with db.begin_txn() as check:
            assert check.get(cf, b"row") == b"3"

    def test_write_base_still_conflicts_after_later_commit(self, db, cf):
        """Test that a commit later than the base still refuses the write."""
        put_all(db, cf, [(b"row", b"1")])
        txn = db.begin_txn_with_isolation(ISO.SNAPSHOT)
        put_all(db, cf, [(b"row", b"2")])

        value, seq = txn.get_latest(cf, b"row")
        assert value == b"2"
        # a writer the base never saw
        put_all(db, cf, [(b"row", b"4")])

        txn.put(cf, b"row", b"3")
        txn.set_write_base(cf, b"row", seq)
        with pytest.raises(tidesdb.TidesDBError) as exc_info:
            txn.commit()
        assert exc_info.value.code == tidesdb.TDB_ERR_CONFLICT
        txn.close()

        with db.begin_txn() as check:
            assert check.get(cf, b"row") == b"4"

    def test_write_base_above_committed_rejected(self, db, cf):
        """Test that a base above what has committed is refused with invalid args."""
        put_all(db, cf, [(b"row", b"1")])
        with db.begin_txn_with_isolation(ISO.SNAPSHOT) as txn:
            txn.put(cf, b"row", b"2")
            future = db.get_db_stats().global_seq + 1000
            with pytest.raises(tidesdb.TidesDBError) as exc_info:
                txn.set_write_base(cf, b"row", future)
            assert exc_info.value.code == tidesdb.TDB_ERR_INVALID_ARGS

    def test_write_base_covers_companion_key(self, db, cf):
        """Test a base set for a key committed together with the locked one."""
        put_all(db, cf, [(b"row", b"1"), (b"idx", b"1")])
        txn = db.begin_txn_with_isolation(ISO.SNAPSHOT)
        put_all(db, cf, [(b"row", b"2"), (b"idx", b"2")])

        _, seq = txn.get_latest(cf, b"row")
        txn.put(cf, b"row", b"3")
        txn.put(cf, b"idx", b"3")
        txn.set_write_base(cf, b"row", seq)
        txn.set_write_base(cf, b"idx", seq)
        txn.commit()
        txn.close()


class TestRangeDeletes:
    """Tests for delete_range() and delete_prefix()."""

    def _keys(self, db, cf):
        with db.begin_txn() as txn:
            with txn.new_iterator(cf) as it:
                it.seek_to_first()
                return [k for k, _ in it]

    def test_delete_range(self, db, cf):
        """Test deleting [lo, hi)."""
        put_all(db, cf, [(k, b"v") for k in (b"a", b"b", b"c", b"d", b"e")])
        with db.begin_txn() as txn:
            txn.delete_range(cf, b"b", b"d")
            txn.commit()
        assert self._keys(db, cf) == [b"a", b"d", b"e"]

    def test_delete_range_to_end(self, db, cf):
        """Test deleting from lo to the end of the family."""
        put_all(db, cf, [(k, b"v") for k in (b"a", b"b", b"c")])
        with db.begin_txn() as txn:
            txn.delete_range(cf, b"b")
            txn.commit()
        assert self._keys(db, cf) == [b"a"]

    def test_delete_range_covers_flushed_keys(self, db, cf):
        """Test that a range delete covers keys already in sstables."""
        put_all(db, cf, [(f"k{i:02d}".encode(), b"v") for i in range(20)])
        flush_and_wait(db)
        with db.begin_txn() as txn:
            txn.delete_range(cf, b"k05", b"k15")
            txn.commit()
        keys = self._keys(db, cf)
        assert keys == [f"k{i:02d}".encode() for i in list(range(5)) + list(range(15, 20))]

    def test_newer_write_survives_range_delete(self, db, cf):
        """Test that a write buffered after the range delete survives it."""
        put_all(db, cf, [(b"b", b"old")])
        with db.begin_txn() as txn:
            txn.delete_range(cf, b"a", b"z")
            txn.put(cf, b"c", b"new")
            txn.commit()
        with db.begin_txn() as txn:
            assert not txn.contains(cf, b"b")
            assert txn.get(cf, b"c") == b"new"

    def test_delete_prefix(self, db, cf):
        """Test deleting every key under a prefix."""
        put_all(
            db,
            cf,
            [(b"user:1", b"a"), (b"user:2", b"b"), (b"users", b"c"), (b"other", b"d")],
        )
        with db.begin_txn() as txn:
            txn.delete_prefix(cf, b"user:")
            txn.commit()
        assert self._keys(db, cf) == [b"other", b"users"]

    def test_empty_bounds_rejected(self, db, cf):
        """Test that empty bounds and prefixes are refused."""
        with db.begin_txn() as txn:
            for call in (
                lambda: txn.delete_range(cf, b"", b"z"),
                lambda: txn.delete_range(cf, b"a", b""),
                lambda: txn.delete_prefix(cf, b""),
            ):
                with pytest.raises(tidesdb.TidesDBError) as exc_info:
                    call()
                assert exc_info.value.code == tidesdb.TDB_ERR_INVALID_ARGS

    def test_bound_too_long_rejected(self, db, cf):
        """Test that a bound past TDB_MAX_RANGE_BOUND_SIZE is refused."""
        long_bound = b"x" * (tidesdb.TDB_MAX_RANGE_BOUND_SIZE + 1)
        with db.begin_txn() as txn:
            with pytest.raises(tidesdb.TidesDBError) as exc_info:
                txn.delete_range(cf, long_bound)
            assert exc_info.value.code == tidesdb.TDB_ERR_INVALID_ARGS
            with pytest.raises(tidesdb.TidesDBError) as exc_info:
                txn.delete_prefix(cf, long_bound)
            assert exc_info.value.code == tidesdb.TDB_ERR_INVALID_ARGS
            txn.delete_prefix(cf, b"x" * tidesdb.TDB_MAX_RANGE_BOUND_SIZE)


class TestSnapshots:
    """Tests for snapshots and point-in-time reads."""

    def test_snapshot_reads_old_version(self, db, cf):
        """Test that a transaction at a snapshot reads as the snapshot saw."""
        put_all(db, cf, [(b"k", b"old")])
        with db.snapshot() as snap:
            assert snap.seq > 0
            put_all(db, cf, [(b"k", b"new"), (b"added", b"x")])
            with db.begin_txn_at_snapshot(snap) as txn:
                assert txn.get(cf, b"k") == b"old"
                assert not txn.contains(cf, b"added")
            with db.begin_txn() as txn:
                assert txn.get(cf, b"k") == b"new"

    def test_snapshot_survives_flush_and_compaction(self, db, cf):
        """Test that a snapshot keeps its versions through flush and compaction."""
        put_all(db, cf, [(b"k", b"old")])
        snap = db.snapshot()
        for i in range(3):
            put_all(db, cf, [(b"k", f"new{i}".encode())])
            flush_and_wait(db)
        try:
            cf.compact()
        except tidesdb.TidesDBError as exc:
            assert exc.is_locked()
        with db.begin_txn_at_snapshot(snap) as txn:
            assert txn.get(cf, b"k") == b"old"
        snap.release()

    def test_release_with_open_transaction_refused(self, db, cf):
        """Test that a snapshot cannot be released under an open transaction."""
        snap = db.snapshot()
        txn = db.begin_txn_at_snapshot(snap)
        with pytest.raises(tidesdb.TidesDBError) as exc_info:
            snap.release()
        assert exc_info.value.code == tidesdb.TDB_ERR_INVALID_ARGS
        txn.close()
        snap.release()
        snap.release()

    def test_released_snapshot_rejected(self, db, cf):
        """Test that a released snapshot cannot start a transaction."""
        snap = db.snapshot()
        snap.release()
        with pytest.raises(tidesdb.TidesDBError):
            db.begin_txn_at_snapshot(snap)

    def test_snapshot_holds_min_snapshot_seq(self, db, cf):
        """Test that a live snapshot shows in the reclamation floor figures."""
        put_all(db, cf, [(b"k", b"v")])
        with db.snapshot() as snap:
            put_all(db, cf, [(b"k", b"v2")])
            assert db.get_db_stats().min_snapshot_seq <= snap.seq

    def test_begin_at_seq(self, db, cf):
        """Test reading at a sequence held by an open transaction."""
        put_all(db, cf, [(b"k", b"1")])
        holder = db.begin_txn_with_isolation(ISO.REPEATABLE_READ)
        seq = holder.read_snapshot()
        put_all(db, cf, [(b"k", b"2")])

        assert db.oldest_readable_seq() <= seq
        with db.begin_txn_at_seq(seq) as txn:
            assert txn.get(cf, b"k") == b"1"
        holder.close()

    def test_begin_at_seq_too_old(self, db, cf):
        """Test that a sequence a collection ran past is refused with TDB_ERR_TOO_OLD."""
        for i in range(200):
            put_all(db, cf, [(f"k{i % 5}".encode(), b"v" * 10)])
        flush_and_wait(db)
        try:
            cf.compact()
        except tidesdb.TidesDBError as exc:
            assert exc.is_locked()

        floor = db.oldest_readable_seq()
        if floor <= 1:
            pytest.skip("no collection has raised the reclamation floor yet")
        with pytest.raises(tidesdb.TidesDBError) as exc_info:
            db.begin_txn_at_seq(1)
        assert exc_info.value.code == tidesdb.TDB_ERR_TOO_OLD

    def test_oldest_readable_seq_starts_low(self, db):
        """Test that a fresh database accepts every sequence."""
        assert db.oldest_readable_seq() == 0


class TestTimeouts:
    """Tests for transaction timeouts."""

    def _expire(self, txn, cf):
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            try:
                txn.put(cf, b"k", b"v")
            except tidesdb.TidesDBError as exc:
                return exc
            time.sleep(0.1)
        return None

    def test_set_timeout_expires(self, db, cf):
        """Test that the next operation after the deadline expires the transaction."""
        txn = db.begin_txn()
        txn.set_timeout(1)
        err = self._expire(txn, cf)
        assert err is not None
        assert err.code == tidesdb.TDB_ERR_TXN_EXPIRED
        assert txn.state() == tidesdb.TxnState.ABORTED
        txn.close()

    def test_config_timeout_expires(self, temp_db_path):
        """Test the database-wide txn_timeout_seconds."""
        with tidesdb.TidesDB.open(temp_db_path, txn_timeout_seconds=1) as db:
            db.create_column_family("cf")
            cf = db.get_column_family("cf")
            txn = db.begin_txn()
            err = self._expire(txn, cf)
            assert err is not None
            assert err.code == tidesdb.TDB_ERR_TXN_EXPIRED
            txn.close()

    def test_clear_timeout(self, temp_db_path):
        """Test that a non-positive timeout clears the database default."""
        with tidesdb.TidesDB.open(temp_db_path, txn_timeout_seconds=1) as db:
            db.create_column_family("cf")
            cf = db.get_column_family("cf")
            txn = db.begin_txn()
            txn.set_timeout(0)
            time.sleep(2.5)
            txn.put(cf, b"k", b"v")
            txn.commit()
            txn.close()


class TestRequestAbort:
    """Tests for request_abort()."""

    def test_abort_from_another_thread(self, db, cf):
        """Test that an abort requested elsewhere fails the owner's next operation."""
        txn = db.begin_txn()
        txn.put(cf, b"k", b"v")
        worker = threading.Thread(target=txn.request_abort)
        worker.start()
        worker.join()

        with pytest.raises(tidesdb.TidesDBError) as exc_info:
            txn.commit()
        assert exc_info.value.code == tidesdb.TDB_ERR_TXN_ABORTED
        assert txn.state() == tidesdb.TxnState.ABORTED
        txn.close()

        with db.begin_txn() as check:
            assert not check.contains(cf, b"k")

    def test_abort_after_commit_is_harmless(self, db, cf):
        """Test that aborting a resolved transaction does nothing."""
        txn = db.begin_txn()
        txn.put(cf, b"k", b"v")
        txn.commit()
        txn.request_abort()
        assert txn.state() == tidesdb.TxnState.COMMITTED
        txn.close()
        txn.request_abort()

    def test_prepared_transaction_ignores_abort(self, db, cf):
        """Test that a prepared transaction is left for the coordinator."""
        txn = db.begin_txn()
        txn.put(cf, b"k", b"v")
        txn.prepare(b"xid-abort")
        txn.request_abort()
        txn.commit_prepared()
        txn.close()
        with db.begin_txn() as check:
            assert check.get(cf, b"k") == b"v"


class TestTwoPhaseCommit:
    """Tests for prepare, commit_prepared, rollback_prepared and recovery."""

    def test_prepare_then_commit(self, db, cf):
        """Test that prepared writes stay invisible until phase two commits them."""
        txn = db.begin_txn()
        txn.put(cf, b"k", b"v")
        assert txn.state() == tidesdb.TxnState.ACTIVE
        txn.prepare(b"xid-1")
        assert txn.state() == tidesdb.TxnState.PREPARED
        with db.begin_txn() as check:
            assert not check.contains(cf, b"k")

        txn.commit_prepared()
        assert txn.state() == tidesdb.TxnState.COMMITTED
        txn.close()
        with db.begin_txn() as check:
            assert check.get(cf, b"k") == b"v"

    def test_prepare_then_rollback(self, db, cf):
        """Test that rollback_prepared discards the batch."""
        txn = db.begin_txn()
        txn.put(cf, b"k", b"v")
        txn.prepare(b"xid-2")
        txn.rollback_prepared()
        assert txn.state() == tidesdb.TxnState.ABORTED
        txn.close()
        with db.begin_txn() as check:
            assert not check.contains(cf, b"k")

    def test_commit_prepared_requires_prepare(self, db, cf):
        """Test that phase two on an unprepared transaction is refused."""
        with db.begin_txn() as txn:
            txn.put(cf, b"k", b"v")
            with pytest.raises(tidesdb.TidesDBError) as exc_info:
                txn.commit_prepared()
            assert exc_info.value.code == tidesdb.TDB_ERR_INVALID_ARGS
            with pytest.raises(tidesdb.TidesDBError) as exc_info:
                txn.rollback_prepared()
            assert exc_info.value.code == tidesdb.TDB_ERR_INVALID_ARGS

    def test_empty_xid_rejected(self, db, cf):
        """Test that the xid must not be empty."""
        with db.begin_txn() as txn:
            txn.put(cf, b"k", b"v")
            with pytest.raises(tidesdb.TidesDBError) as exc_info:
                txn.prepare(b"")
            assert exc_info.value.code == tidesdb.TDB_ERR_INVALID_ARGS

    def test_recover_prepared_after_reopen(self, temp_db_path):
        """Test that in-doubt transactions are listed after a reopen and can be resolved."""
        with tidesdb.TidesDB.open(temp_db_path) as db:
            db.create_column_family("cf")
            cf = db.get_column_family("cf")
            for xid, key in ((b"commit-me", b"a"), (b"roll-me-back", b"b")):
                txn = db.begin_txn()
                txn.put(cf, key, b"v")
                txn.prepare(xid)
                txn.close()
            assert db.recover_prepared() == []

        with tidesdb.TidesDB.open(temp_db_path) as db:
            cf = db.get_column_family("cf")
            recovered = {p.xid: p.txn for p in db.recover_prepared()}
            assert set(recovered) == {b"commit-me", b"roll-me-back"}
            for txn in recovered.values():
                assert txn.state() == tidesdb.TxnState.PREPARED

            recovered[b"commit-me"].commit_prepared()
            recovered[b"roll-me-back"].rollback_prepared()
            for txn in recovered.values():
                txn.close()

            with db.begin_txn() as check:
                assert check.get(cf, b"a") == b"v"
                assert not check.contains(cf, b"b")

        with tidesdb.TidesDB.open(temp_db_path) as db:
            assert db.recover_prepared() == []

    def test_prepare_conflict(self, db, cf):
        """Test that prepare runs the commit's conflict checks."""
        a = db.begin_txn_with_isolation(ISO.SNAPSHOT)
        b = db.begin_txn_with_isolation(ISO.SNAPSHOT)
        a.put(cf, b"k", b"a")
        b.put(cf, b"k", b"b")
        a.commit()
        with pytest.raises(tidesdb.TidesDBError) as exc_info:
            b.prepare(b"xid-conflict")
        assert exc_info.value.is_conflict()
        a.close()
        b.close()

    def test_commit_hook_fires_on_commit_prepared(self, db, cf):
        """Test that phase two delivers the batch to the commit hook."""
        captured = []
        cf.set_commit_hook(lambda ops, seq: captured.extend(ops))
        txn = db.begin_txn()
        txn.put(cf, b"k", b"v")
        txn.prepare(b"xid-hook")
        assert captured == []
        txn.commit_prepared()
        txn.close()
        cf.clear_commit_hook()
        assert [op.key for op in captured] == [b"k"]
