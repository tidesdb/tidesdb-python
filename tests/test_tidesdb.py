"""
Tests for TidesDB Python bindings.

These tests require the TidesDB shared library to be installed.
"""

import os
import shutil
import time

import pytest

import tidesdb

from ._helpers import flush_and_wait, put_all


class TestOpenClose:
    """Tests for database open/close operations."""

    def test_open_close(self, temp_db_path):
        """Test basic open and close."""
        db = tidesdb.TidesDB.open(temp_db_path)
        assert db is not None
        db.close()

    def test_open_with_config(self, temp_db_path):
        """Test open with custom configuration."""
        config = tidesdb.Config(
            db_path=temp_db_path,
            num_flush_threads=4,
            num_compaction_threads=4,
            log_level=tidesdb.LogLevel.LOG_WARN,
            block_cache_size=32 * 1024 * 1024,
            max_open_sstables=128,
            memtable_write_buffer_size=8 * 1024 * 1024,
            memtable_sync_mode=tidesdb.SyncMode.SYNC_INTERVAL,
            memtable_sync_interval_us=100_000,
        )
        db = tidesdb.TidesDB(config)
        assert db is not None
        db.close()

    def test_context_manager(self, temp_db_path):
        """Test database as context manager."""
        with tidesdb.TidesDB.open(temp_db_path) as db:
            assert db is not None

    def test_close_is_idempotent(self, temp_db_path):
        """Test closing twice is harmless."""
        db = tidesdb.TidesDB.open(temp_db_path)
        db.close()
        db.close()

    def test_second_open_is_locked(self, db, temp_db_path):
        """Test that a directory can be open in only one handle at a time."""
        with pytest.raises(tidesdb.TidesDBError) as exc_info:
            tidesdb.TidesDB.open(temp_db_path)
        assert exc_info.value.code == tidesdb.TDB_ERR_LOCKED
        assert exc_info.value.is_locked()

    def test_calls_after_close_raise(self, temp_db_path):
        """Test that a closed database refuses further calls."""
        db = tidesdb.TidesDB.open(temp_db_path)
        db.close()
        with pytest.raises(tidesdb.TidesDBError) as exc_info:
            db.begin_txn()
        assert exc_info.value.code == tidesdb.TDB_ERR_INVALID_DB

    def test_close_closes_open_handles(self, temp_db_path):
        """Test that close() frees transactions, iterators and snapshots left open."""
        db = tidesdb.TidesDB.open(temp_db_path)
        db.create_column_family("cf")
        cf = db.get_column_family("cf")
        put_all(db, cf, [(b"k", b"v")])

        snap = db.snapshot()
        txn = db.begin_txn_at_snapshot(snap)
        it = txn.new_iterator(cf)
        it.seek_to_first()
        db.close()

        assert not it.valid()
        with pytest.raises(tidesdb.TidesDBError):
            txn.get(cf, b"k")
        with pytest.raises(tidesdb.TidesDBError):
            _ = snap.seq

    def test_reopen_keeps_data(self, temp_db_path):
        """Test that committed data survives a close and reopen."""
        with tidesdb.TidesDB.open(temp_db_path) as db:
            db.create_column_family("cf")
            put_all(db, db.get_column_family("cf"), [(b"k", b"v")])

        with tidesdb.TidesDB.open(temp_db_path) as db:
            cf = db.get_column_family("cf")
            with db.begin_txn() as txn:
                assert txn.get(cf, b"k") == b"v"


@pytest.mark.skipif(
    not hasattr(os, "geteuid") or os.geteuid() != 0, reason="only meaningful when run as root"
)
class TestRootExecution:
    """Tests for the refusal to open as root."""

    def test_open_as_root_refused(self, temp_db_path):
        """Test that opening as root raises TDB_ERR_ROOT_EXECUTION."""
        with pytest.raises(tidesdb.TidesDBError) as exc_info:
            tidesdb.TidesDB.open(temp_db_path)
        assert exc_info.value.code == tidesdb.TDB_ERR_ROOT_EXECUTION


class TestColumnFamilies:
    """Tests for column family operations."""

    def test_create_drop_column_family(self, db):
        """Test creating and dropping a column family."""
        db.create_column_family("test_cf")
        cf = db.get_column_family("test_cf")
        assert cf is not None
        assert cf.name == "test_cf"
        db.drop_column_family("test_cf")
        with pytest.raises(tidesdb.TidesDBError):
            db.get_column_family("test_cf")

    def test_create_with_config(self, db):
        """Test creating column family with custom config."""
        config = tidesdb.default_column_family_config()
        config.enable_bloom_filter = True
        config.bloom_fpr = 0.02
        config.level_size_ratio = 8
        config.l1_file_count_trigger = 6

        db.create_column_family("custom_cf", config)
        cf = db.get_column_family("custom_cf")

        stats = cf.get_stats()
        assert stats.config.enable_bloom_filter is True
        assert stats.config.bloom_fpr == pytest.approx(0.02)
        assert stats.config.level_size_ratio == 8
        assert stats.config.l1_file_count_trigger == 6

        db.drop_column_family("custom_cf")

    def test_config_roundtrip(self, db):
        """Test that every field read back through stats equals what was created."""
        config = tidesdb.ColumnFamilyConfig(
            level_size_ratio=12,
            min_levels=2,
            dividing_level_offset=2,
            keep_values_inline=True,
            btree_klog_block_size=8192,
            enable_bloom_filter=False,
            bloom_fpr=0.05,
            default_isolation_level=tidesdb.IsolationLevel.SNAPSHOT,
            l1_file_count_trigger=7,
            tombstone_density_trigger=0.25,
            tombstone_density_min_entries=128,
        )
        db.create_column_family("roundtrip", config)
        stats = db.get_column_family("roundtrip").get_stats()
        assert stats.config == config
        assert stats.name == "roundtrip"

    def test_create_with_compression(self, db):
        """Test creating a column family with a compression pipeline."""
        algo = tidesdb.CompressionAlgorithm.LZ4_COMPRESSION
        if not tidesdb.compression_available(algo):
            algo = tidesdb.CompressionAlgorithm.NO_COMPRESSION
        config = tidesdb.default_column_family_config()
        config.compression_algorithm = algo
        db.create_column_family("compressed", config)

        stats = db.get_column_family("compressed").get_stats()
        assert stats.config.compression_algorithm == algo

    def test_compression_algorithm_property(self):
        """Test the one-stage shorthand over encoding_pipeline."""
        config = tidesdb.ColumnFamilyConfig()
        config.compression_algorithm = tidesdb.CompressionAlgorithm.ZSTD_COMPRESSION
        assert config.encoding_pipeline == [tidesdb.CompressionAlgorithm.ZSTD_COMPRESSION]
        config.compression_algorithm = tidesdb.CompressionAlgorithm.NO_COMPRESSION
        assert config.encoding_pipeline == []
        assert config.compression_algorithm == tidesdb.CompressionAlgorithm.NO_COMPRESSION

    def test_pipeline_too_long_rejected(self, db):
        """Test that a pipeline past TDB_ENCODING_PIPELINE_MAX is refused."""
        config = tidesdb.ColumnFamilyConfig(
            encoding_pipeline=[tidesdb.CompressionAlgorithm.LZ4_COMPRESSION]
            * (tidesdb.TDB_ENCODING_PIPELINE_MAX + 1)
        )
        with pytest.raises(tidesdb.TidesDBError) as exc_info:
            db.create_column_family("too_long", config)
        assert exc_info.value.code == tidesdb.TDB_ERR_INVALID_ARGS

    def test_invalid_config_rejected(self, db):
        """Test that a config failing validation is refused."""
        config = tidesdb.ColumnFamilyConfig(level_size_ratio=1)
        with pytest.raises(tidesdb.TidesDBError) as exc_info:
            db.create_column_family("bad", config)
        assert exc_info.value.code == tidesdb.TDB_ERR_INVALID_ARGS

    def test_create_existing_raises(self, db, cf):
        """Test that a taken name is refused with TDB_ERR_EXISTS."""
        with pytest.raises(tidesdb.TidesDBError) as exc_info:
            db.create_column_family("test_cf")
        assert exc_info.value.code == tidesdb.TDB_ERR_EXISTS

    def test_list_column_families(self, db):
        """Test listing column families."""
        assert db.list_column_families() == []
        db.create_column_family("cf1")
        db.create_column_family("cf2")

        names = db.list_column_families()
        assert "cf1" in names
        assert "cf2" in names

        db.drop_column_family("cf1")
        db.drop_column_family("cf2")

    def test_get_nonexistent_column_family(self, db):
        """Test getting a non-existent column family."""
        with pytest.raises(tidesdb.TidesDBError) as exc_info:
            db.get_column_family("nonexistent")
        assert exc_info.value.is_not_found()

    def test_drop_nonexistent_raises(self, db):
        """Test dropping a non-existent column family."""
        with pytest.raises(tidesdb.TidesDBError) as exc_info:
            db.drop_column_family("nonexistent")
        assert exc_info.value.code == tidesdb.TDB_ERR_NOT_FOUND

    def test_rename_column_family(self, db, cf):
        """Test renaming keeps the data and existing handles."""
        put_all(db, cf, [(b"k", b"v")])
        db.rename_column_family("test_cf", "renamed_cf")

        names = db.list_column_families()
        assert "renamed_cf" in names
        assert "test_cf" not in names

        renamed = db.get_column_family("renamed_cf")
        with db.begin_txn() as txn:
            assert txn.get(renamed, b"k") == b"v"
            assert txn.get(cf, b"k") == b"v"
        assert cf.get_stats().name == "renamed_cf"
        db.drop_column_family("renamed_cf")

    def test_rename_to_existing_raises(self, db, cf):
        """Test renaming onto a taken name."""
        db.create_column_family("other")
        with pytest.raises(tidesdb.TidesDBError) as exc_info:
            db.rename_column_family("test_cf", "other")
        assert exc_info.value.code == tidesdb.TDB_ERR_EXISTS

    def test_column_family_of_other_database_rejected(self, db, cf, tmp_path_factory):
        """Test that a handle from one database cannot be used with another's transaction."""
        other_path = tmp_path_factory.mktemp("other_db")
        with tidesdb.TidesDB.open(str(other_path)) as other:
            with other.begin_txn() as txn:
                with pytest.raises(tidesdb.TidesDBError) as exc_info:
                    txn.put(cf, b"k", b"v")
                assert exc_info.value.code == tidesdb.TDB_ERR_INVALID_ARGS


class TestTransactions:
    """Tests for transaction operations."""

    def test_put_get(self, db, cf):
        """Test basic put and get."""
        with db.begin_txn() as txn:
            txn.put(cf, b"key1", b"value1")
            txn.commit()

        with db.begin_txn() as txn:
            value = txn.get(cf, b"key1")
            assert value == b"value1"

    def test_empty_value(self, db, cf):
        """Test that an empty value is stored and distinct from absence."""
        put_all(db, cf, [(b"empty", b"")])
        with db.begin_txn() as txn:
            assert txn.get(cf, b"empty") == b""
            assert txn.contains(cf, b"empty")

    def test_empty_key_rejected(self, db, cf):
        """Test that an empty key is refused."""
        with db.begin_txn() as txn:
            with pytest.raises(tidesdb.TidesDBError) as exc_info:
                txn.put(cf, b"", b"v")
            assert exc_info.value.code == tidesdb.TDB_ERR_INVALID_ARGS

    def test_binary_keys_and_bytes_like(self, db, cf):
        """Test binary data with NUL bytes and bytes-like arguments."""
        key = b"\x00\x01\x00\xff"
        value = bytes(range(256))
        with db.begin_txn() as txn:
            txn.put(cf, bytearray(key), memoryview(value))
            txn.commit()
        with db.begin_txn() as txn:
            assert txn.get(cf, key) == value

    def test_large_value(self, db, cf):
        """Test a value large enough to be separated into the value log."""
        value = os.urandom(256 * 1024)
        put_all(db, cf, [(b"big", value)])
        flush_and_wait(db)
        with db.begin_txn() as txn:
            assert txn.get(cf, b"big") == value

    def test_read_own_writes(self, db, cf):
        """Test that a transaction reads its own uncommitted writes and deletes."""
        put_all(db, cf, [(b"gone", b"v")])
        with db.begin_txn() as txn:
            txn.put(cf, b"mine", b"1")
            txn.delete(cf, b"gone")
            assert txn.get(cf, b"mine") == b"1"
            assert not txn.contains(cf, b"gone")

    def test_delete(self, db, cf):
        """Test delete operation."""
        with db.begin_txn() as txn:
            txn.put(cf, b"key1", b"value1")
            txn.commit()

        with db.begin_txn() as txn:
            txn.delete(cf, b"key1")
            txn.commit()

        with db.begin_txn() as txn:
            with pytest.raises(tidesdb.TidesDBError) as exc_info:
                txn.get(cf, b"key1")
            assert exc_info.value.code == tidesdb.TDB_ERR_NOT_FOUND

    def test_rollback(self, db, cf):
        """Test transaction rollback."""
        with db.begin_txn() as txn:
            txn.put(cf, b"key1", b"value1")
            txn.rollback()

        with db.begin_txn() as txn:
            with pytest.raises(tidesdb.TidesDBError):
                txn.get(cf, b"key1")

    def test_close_without_commit_rolls_back(self, db, cf):
        """Test that closing an uncommitted transaction discards its writes."""
        txn = db.begin_txn()
        txn.put(cf, b"uncommitted", b"v")
        txn.close()
        with db.begin_txn() as check:
            assert not check.contains(cf, b"uncommitted")

    def test_multiple_operations(self, db, cf):
        """Test multiple operations in one transaction."""
        with db.begin_txn() as txn:
            txn.put(cf, b"key1", b"value1")
            txn.put(cf, b"key2", b"value2")
            txn.put(cf, b"key3", b"value3")
            txn.delete(cf, b"key2")
            txn.commit()

        with db.begin_txn() as txn:
            assert txn.get(cf, b"key1") == b"value1"
            assert txn.get(cf, b"key3") == b"value3"
            with pytest.raises(tidesdb.TidesDBError):
                txn.get(cf, b"key2")

    def test_multi_column_family_commit(self, db):
        """Test that one transaction commits to several column families atomically."""
        db.create_column_family("users")
        db.create_column_family("orders")
        users = db.get_column_family("users")
        orders = db.get_column_family("orders")
        with db.begin_txn() as txn:
            txn.put(users, b"u1", b"alice")
            txn.put(orders, b"o1", b"u1")
            txn.commit()
        with db.begin_txn() as txn:
            assert txn.get(users, b"u1") == b"alice"
            assert txn.get(orders, b"o1") == b"u1"
            assert not txn.contains(users, b"o1")

    def test_isolation_level(self, db, cf):
        """Test transaction with specific isolation level."""
        txn = db.begin_txn_with_isolation(tidesdb.IsolationLevel.SERIALIZABLE)
        txn.put(cf, b"key1", b"value1")
        txn.commit()
        txn.close()

    def test_single_delete(self, db, cf):
        """Test single_delete behaves like delete for read semantics."""
        with db.begin_txn() as txn:
            txn.put(cf, b"sd_key", b"sd_value")
            txn.commit()

        with db.begin_txn() as txn:
            txn.single_delete(cf, b"sd_key")
            txn.commit()

        with db.begin_txn() as txn:
            with pytest.raises(tidesdb.TidesDBError):
                txn.get(cf, b"sd_key")

    def test_single_delete_combined_with_put(self, db, cf):
        """Test single_delete combined with other ops in the same transaction."""
        with db.begin_txn() as txn:
            txn.put(cf, b"sd_a", b"value_a")
            txn.put(cf, b"sd_b", b"value_b")
            txn.commit()

        with db.begin_txn() as txn:
            txn.put(cf, b"sd_c", b"value_c")
            txn.single_delete(cf, b"sd_a")
            txn.commit()

        with db.begin_txn() as txn:
            assert txn.get(cf, b"sd_b") == b"value_b"
            assert txn.get(cf, b"sd_c") == b"value_c"
            with pytest.raises(tidesdb.TidesDBError):
                txn.get(cf, b"sd_a")

    def test_single_delete_after_commit_raises(self, db, cf):
        """Test that single_delete on a committed transaction raises."""
        txn = db.begin_txn()
        txn.put(cf, b"sd_x", b"value_x")
        txn.commit()
        with pytest.raises(tidesdb.TidesDBError) as exc_info:
            txn.single_delete(cf, b"sd_x")
        assert exc_info.value.code == tidesdb.TDB_ERR_INVALID_ARGS
        txn.close()

    def test_calls_on_closed_transaction_raise(self, db, cf):
        """Test that a closed transaction refuses further calls."""
        txn = db.begin_txn()
        txn.close()
        with pytest.raises(tidesdb.TidesDBError):
            txn.put(cf, b"k", b"v")
        txn.close()


class TestSavepoints:
    """Tests for savepoint operations."""

    def test_savepoint_rollback(self, db, cf):
        """Test savepoint and rollback to savepoint."""
        with db.begin_txn() as txn:
            txn.put(cf, b"key1", b"value1")
            txn.savepoint("sp1")
            txn.put(cf, b"key2", b"value2")
            txn.rollback_to_savepoint("sp1")
            txn.commit()

        with db.begin_txn() as txn:
            assert txn.get(cf, b"key1") == b"value1"
            with pytest.raises(tidesdb.TidesDBError):
                txn.get(cf, b"key2")

    def test_release_savepoint(self, db, cf):
        """Test releasing a savepoint."""
        with db.begin_txn() as txn:
            txn.put(cf, b"key1", b"value1")
            txn.savepoint("sp1")
            txn.put(cf, b"key2", b"value2")
            txn.release_savepoint("sp1")
            txn.commit()

        with db.begin_txn() as txn:
            assert txn.get(cf, b"key1") == b"value1"
            assert txn.get(cf, b"key2") == b"value2"

    def test_unknown_savepoint_raises(self, db, cf):
        """Test that an unknown savepoint name is reported as not found."""
        with db.begin_txn() as txn:
            with pytest.raises(tidesdb.TidesDBError) as exc_info:
                txn.rollback_to_savepoint("missing")
            assert exc_info.value.code == tidesdb.TDB_ERR_NOT_FOUND
            with pytest.raises(tidesdb.TidesDBError) as exc_info:
                txn.release_savepoint("missing")
            assert exc_info.value.code == tidesdb.TDB_ERR_NOT_FOUND


class TestIterators:
    """Tests for iterator operations."""

    def test_forward_iteration(self, db, cf):
        """Test forward iteration."""
        put_all(db, cf, [(b"a", b"1"), (b"b", b"2"), (b"c", b"3")])

        with db.begin_txn() as txn:
            with txn.new_iterator(cf) as it:
                it.seek_to_first()
                items = list(it)
                assert items == [(b"a", b"1"), (b"b", b"2"), (b"c", b"3")]

    def test_backward_iteration(self, db, cf):
        """Test backward iteration."""
        put_all(db, cf, [(b"a", b"1"), (b"b", b"2"), (b"c", b"3")])

        with db.begin_txn() as txn:
            with txn.new_iterator(cf) as it:
                it.seek_to_last()
                items = []
                while it.valid():
                    items.append((it.key(), it.value()))
                    it.prev()
                assert items == [(b"c", b"3"), (b"b", b"2"), (b"a", b"1")]

    def test_seek(self, db, cf):
        """Test seek operations."""
        put_all(db, cf, [(b"a", b"1"), (b"c", b"3"), (b"e", b"5")])

        with db.begin_txn() as txn:
            with txn.new_iterator(cf) as it:
                it.seek(b"b")
                assert it.valid()
                assert it.key() == b"c"

                it.seek_for_prev(b"d")
                assert it.valid()
                assert it.key() == b"c"

    def test_seek_past_end_leaves_invalid(self, db, cf):
        """Test that positioning off either end leaves the iterator invalid without raising."""
        put_all(db, cf, [(b"b", b"1")])
        with db.begin_txn() as txn:
            with txn.new_iterator(cf) as it:
                it.seek(b"z")
                assert not it.valid()
                it.seek_for_prev(b"a")
                assert not it.valid()
                it.seek_to_first()
                it.next()
                assert not it.valid()
                with pytest.raises(tidesdb.TidesDBError) as exc_info:
                    it.key()
                assert exc_info.value.code == tidesdb.TDB_ERR_NOT_FOUND

    def test_empty_column_family(self, db, cf):
        """Test iterating an empty column family."""
        with db.begin_txn() as txn:
            with txn.new_iterator(cf) as it:
                it.seek_to_first()
                assert not it.valid()
                assert list(it) == []

    def test_iteration_skips_deleted(self, db, cf):
        """Test that deleted keys are not returned by a scan."""
        put_all(db, cf, [(b"a", b"1"), (b"b", b"2"), (b"c", b"3")])
        with db.begin_txn() as txn:
            txn.delete(cf, b"b")
            txn.commit()
        with db.begin_txn() as txn:
            with txn.new_iterator(cf) as it:
                it.seek_to_first()
                assert [k for k, _ in it] == [b"a", b"c"]

    def test_iteration_across_flush(self, db, cf):
        """Test a scan merging flushed sstables with the memtable."""
        put_all(db, cf, [(f"k{i:03d}".encode(), b"old") for i in range(0, 100, 2)])
        flush_and_wait(db)
        put_all(db, cf, [(f"k{i:03d}".encode(), b"new") for i in range(1, 100, 2)])
        with db.begin_txn() as txn:
            with txn.new_iterator(cf) as it:
                it.seek_to_first()
                keys = [k for k, _ in it]
        assert keys == [f"k{i:03d}".encode() for i in range(100)]

    def test_iterator_outlives_transaction(self, db, cf):
        """Test that closing the transaction detaches its iterators."""
        put_all(db, cf, [(b"a", b"1")])
        txn = db.begin_txn()
        it = txn.new_iterator(cf)
        it.seek_to_first()
        assert it.valid()
        txn.close()
        assert not it.valid()
        it.close()


class TestIteratorKeyValue:
    """Tests for iterator key_value() method."""

    def test_key_value_basic(self, db, cf):
        """Test key_value returns correct pair."""
        put_all(db, cf, [(b"k1", b"v1")])

        with db.begin_txn() as txn:
            with txn.new_iterator(cf) as it:
                it.seek_to_first()
                assert it.valid()
                assert it.key_value() == (b"k1", b"v1")

    def test_key_value_iteration(self, db, cf):
        """Test key_value across multiple entries matches key()+value()."""
        put_all(db, cf, [(b"a", b"1"), (b"b", b"2"), (b"c", b"3")])

        with db.begin_txn() as txn:
            with txn.new_iterator(cf) as it:
                it.seek_to_first()
                while it.valid():
                    k, v = it.key_value()
                    assert k == it.key()
                    assert v == it.value()
                    it.next()

    def test_key_value_via_iter_protocol(self, db, cf):
        """Test that __next__ uses key_value internally."""
        put_all(db, cf, [(b"x", b"10"), (b"y", b"20")])

        with db.begin_txn() as txn:
            with txn.new_iterator(cf) as it:
                it.seek_to_first()
                assert dict(it) == {b"x": b"10", b"y": b"20"}


class TestTTL:
    """Tests for TTL functionality."""

    def test_ttl_expiration(self, db, cf):
        """Test that a key with a short TTL is eventually not returned."""
        with db.begin_txn() as txn:
            txn.put(cf, b"expiring_key", b"value", ttl=1)
            txn.commit()

        with db.begin_txn() as txn:
            assert txn.get(cf, b"expiring_key") == b"value"

        # the engine checks deadlines against a one-second clock, so expiry can
        # land a little after the nominal deadline
        deadline = time.monotonic() + 10
        gone = False
        while time.monotonic() < deadline:
            with db.begin_txn() as txn:
                if not txn.contains(cf, b"expiring_key"):
                    gone = True
                    break
            time.sleep(0.25)
        assert gone

    def test_no_ttl(self, db, cf):
        """Test that keys without TTL persist."""
        with db.begin_txn() as txn:
            txn.put(cf, b"permanent_key", b"value")
            txn.put(cf, b"negative_ttl_key", b"value", ttl=-1)
            txn.commit()

        with db.begin_txn() as txn:
            assert txn.get(cf, b"permanent_key") == b"value"
            assert txn.get_ttl(cf, b"permanent_key") is None
            assert txn.get_ttl(cf, b"negative_ttl_key") is None

    def test_get_ttl_is_absolute(self, db, cf):
        """Test that a relative TTL reads back as an absolute deadline."""
        before = int(time.time())
        with db.begin_txn() as txn:
            txn.put(cf, b"ttl_key", b"v", ttl=3600)
            txn.commit()
        after = int(time.time())

        with db.begin_txn() as txn:
            expiry = txn.get_ttl(cf, b"ttl_key")
        assert before + 3600 <= expiry <= after + 3600 + 1

    def test_get_ttl_missing_key(self, db, cf):
        """Test get_ttl on an absent key."""
        with db.begin_txn() as txn:
            with pytest.raises(tidesdb.TidesDBError) as exc_info:
                txn.get_ttl(cf, b"absent")
            assert exc_info.value.code == tidesdb.TDB_ERR_NOT_FOUND

    def test_iterator_ttl(self, db, cf):
        """Test reading each entry's expiry from an iterator."""
        with db.begin_txn() as txn:
            txn.put(cf, b"a", b"1", ttl=3600)
            txn.put(cf, b"b", b"2")
            txn.commit()

        with db.begin_txn() as txn:
            with txn.new_iterator(cf) as it:
                it.seek_to_first()
                assert it.key() == b"a"
                assert it.ttl() > int(time.time())
                it.next()
                assert it.key() == b"b"
                assert it.ttl() is None


class TestCloneColumnFamily:
    """Tests for column family clone operations."""

    def test_clone_column_family(self, db, cf):
        """Test cloning a column family with data."""
        put_all(db, cf, [(b"key1", b"value1"), (b"key2", b"value2")])

        db.clone_column_family("test_cf", "cloned_cf")

        cloned = db.get_column_family("cloned_cf")
        assert cloned.name == "cloned_cf"

        with db.begin_txn() as txn:
            assert txn.get(cloned, b"key1") == b"value1"
            assert txn.get(cloned, b"key2") == b"value2"

        db.drop_column_family("cloned_cf")

    def test_clone_independence(self, db, cf):
        """Test that clone is independent from source."""
        put_all(db, cf, [(b"key1", b"original")])

        db.clone_column_family("test_cf", "cloned_cf")
        cloned = db.get_column_family("cloned_cf")

        put_all(db, cf, [(b"key1", b"modified")])

        with db.begin_txn() as txn:
            assert txn.get(cloned, b"key1") == b"original"
            assert txn.get(cf, b"key1") == b"modified"

        db.drop_column_family("cloned_cf")

    def test_clone_nonexistent_source(self, db):
        """Test cloning a non-existent column family raises error."""
        with pytest.raises(tidesdb.TidesDBError) as exc_info:
            db.clone_column_family("nonexistent", "cloned_cf")
        assert exc_info.value.code == tidesdb.TDB_ERR_NOT_FOUND

    def test_clone_to_existing_name(self, db, cf):
        """Test cloning to an already existing name raises error."""
        db.create_column_family("existing_cf")
        with pytest.raises(tidesdb.TidesDBError) as exc_info:
            db.clone_column_family("test_cf", "existing_cf")
        assert exc_info.value.code == tidesdb.TDB_ERR_EXISTS
        db.drop_column_family("existing_cf")

    def test_clone_listed(self, db, cf):
        """Test that cloned column family appears in list."""
        db.clone_column_family("test_cf", "cloned_cf")

        names = db.list_column_families()
        assert "test_cf" in names
        assert "cloned_cf" in names

        db.drop_column_family("cloned_cf")


class TestTransactionReset:
    """Tests for transaction reset operations."""

    def test_reset_after_commit(self, db, cf):
        """Test resetting a transaction after commit."""
        txn = db.begin_txn()
        txn.put(cf, b"key1", b"value1")
        txn.commit()

        txn.reset(tidesdb.IsolationLevel.READ_COMMITTED)

        txn.put(cf, b"key2", b"value2")
        txn.commit()
        txn.close()

        with db.begin_txn() as txn:
            assert txn.get(cf, b"key1") == b"value1"
            assert txn.get(cf, b"key2") == b"value2"

    def test_reset_after_rollback(self, db, cf):
        """Test resetting a transaction after rollback."""
        txn = db.begin_txn()
        txn.put(cf, b"key1", b"value1")
        txn.rollback()

        txn.reset(tidesdb.IsolationLevel.READ_COMMITTED)

        txn.put(cf, b"key2", b"value2")
        txn.commit()
        txn.close()

        with db.begin_txn() as txn:
            with pytest.raises(tidesdb.TidesDBError):
                txn.get(cf, b"key1")
            assert txn.get(cf, b"key2") == b"value2"

    def test_isolation_outside_the_enum_is_invalid(self, db, cf):
        """A level outside IsolationLevel is refused as an invalid argument."""
        for level in (99, -1):
            with pytest.raises(tidesdb.TidesDBError) as exc_info:
                db.begin_txn_with_isolation(level)
            assert exc_info.value.code == tidesdb.TDB_ERR_INVALID_ARGS

        txn = db.begin_txn()
        txn.put(cf, b"kept", b"v")
        with pytest.raises(tidesdb.TidesDBError) as exc_info:
            txn.reset(99)
        assert exc_info.value.code == tidesdb.TDB_ERR_INVALID_ARGS
        assert txn.state() == tidesdb.TxnState.ACTIVE
        txn.commit()
        txn.close()

        with db.begin_txn() as txn:
            assert txn.get(cf, b"kept") == b"v"

    def test_reset_with_different_isolation(self, db, cf):
        """Test resetting with a different isolation level."""
        txn = db.begin_txn()
        txn.put(cf, b"key1", b"value1")
        txn.commit()

        txn.reset(tidesdb.IsolationLevel.SERIALIZABLE)
        assert txn.state() == tidesdb.TxnState.ACTIVE

        txn.put(cf, b"key2", b"value2")
        txn.commit()
        txn.close()

        with db.begin_txn() as txn:
            assert txn.get(cf, b"key1") == b"value1"
            assert txn.get(cf, b"key2") == b"value2"

    def test_reset_discards_uncommitted(self, db, cf):
        """Test that reset discards an uncommitted transaction's writes."""
        txn = db.begin_txn()
        txn.put(cf, b"discarded", b"v")
        txn.reset(tidesdb.IsolationLevel.READ_COMMITTED)
        txn.commit()
        txn.close()
        with db.begin_txn() as check:
            assert not check.contains(cf, b"discarded")

    def test_reset_reuse_loop(self, db, cf):
        """Test resetting in a loop for batch processing."""
        txn = db.begin_txn()

        for i in range(5):
            txn.put(cf, f"batch_key_{i}".encode(), f"batch_value_{i}".encode())
            txn.commit()
            if i < 4:
                txn.reset(tidesdb.IsolationLevel.READ_COMMITTED)

        txn.close()

        with db.begin_txn() as txn:
            for i in range(5):
                value = txn.get(cf, f"batch_key_{i}".encode())
                assert value == f"batch_value_{i}".encode()

    def test_reset_closed_transaction_raises(self, db, cf):
        """Test that resetting a closed transaction raises error."""
        txn = db.begin_txn()
        txn.put(cf, b"key1", b"value1")
        txn.commit()
        txn.close()

        with pytest.raises(tidesdb.TidesDBError):
            txn.reset(tidesdb.IsolationLevel.READ_COMMITTED)


class TestStats:
    """Tests for statistics operations."""

    def test_column_family_stats(self, db, cf):
        """Test getting column family statistics."""
        put_all(db, cf, [(b"key1", b"value1")])

        stats = cf.get_stats()
        assert stats.num_levels >= 0
        assert stats.name == "test_cf"
        assert stats.unflushed_key_count >= 1
        assert len(stats.level_sizes) == stats.num_levels
        assert len(stats.level_num_sstables) == stats.num_levels
        assert len(stats.level_key_counts) == stats.num_levels
        assert len(stats.level_tombstone_counts) == stats.num_levels

    def test_column_family_stats_after_flush(self, db, cf):
        """Test that flushed keys show up in the level figures."""
        put_all(db, cf, [(f"k{i:04d}".encode(), b"v" * 32) for i in range(200)])
        flush_and_wait(db)

        stats = cf.get_stats()
        assert stats.num_levels >= 1
        assert sum(stats.level_num_sstables) >= 1
        assert stats.total_keys >= 200
        assert stats.total_data_size > 0
        assert stats.avg_key_size > 0
        assert stats.btree_total_nodes >= 1
        assert stats.btree_max_height >= 1

    def test_column_family_stats_btree_fields(self, db, cf):
        """Test that btree stats fields are present."""
        put_all(db, cf, [(b"key1", b"value1")])

        stats = cf.get_stats()
        assert isinstance(stats.btree_total_nodes, int)
        assert isinstance(stats.btree_max_height, int)
        assert isinstance(stats.btree_avg_height, float)
        assert stats.btree_total_nodes >= 0
        assert stats.btree_max_height >= 0
        assert stats.btree_avg_height >= 0.0

    def test_cache_stats(self, db):
        """Test getting cache statistics."""
        stats = db.get_cache_stats()
        assert isinstance(stats.enabled, bool)
        assert stats.hits >= 0
        assert stats.misses >= 0
        assert stats.num_partitions >= 0


class TestMaintenance:
    """Tests for maintenance operations."""

    def test_flush_memtable(self, db, cf):
        """Test manual memtable flush."""
        put_all(db, cf, [(b"key1", b"value1")])
        flush_and_wait(db)
        assert not db.is_flushing()
        assert cf.get_stats().total_keys >= 1
        with db.begin_txn() as txn:
            assert txn.get(cf, b"key1") == b"value1"

    def test_compact(self, db, cf):
        """Test manual compaction."""
        for batch in range(3):
            put_all(db, cf, [(f"key{i}".encode(), f"value{batch}".encode()) for i in range(100)])
            flush_and_wait(db)

        try:
            cf.compact()
        except tidesdb.TidesDBError as exc:
            # a background compaction already holding the family is reported as locked
            assert exc.is_locked()
        assert isinstance(cf.is_compacting(), bool)

        with db.begin_txn() as txn:
            assert txn.get(cf, b"key0") == b"value2"

    def test_is_flushing_is_bool(self, db):
        """Test is_flushing reports a bool."""
        assert isinstance(db.is_flushing(), bool)


class TestCheckpoint:
    """Tests for the checkpoint durability barrier."""

    def test_checkpoint_flushes_memtable(self, db, cf):
        """Test that checkpoint moves the memtable into sstables."""
        put_all(db, cf, [(b"key1", b"value1"), (b"key2", b"value2")])
        db.checkpoint()

        stats = cf.get_stats()
        assert stats.total_keys >= 2
        assert stats.unflushed_key_count == 0
        with db.begin_txn() as txn:
            assert txn.get(cf, b"key1") == b"value1"

    def test_checkpoint_survives_reopen(self, temp_db_path):
        """Test that data behind a checkpoint is there after reopen."""
        with tidesdb.TidesDB.open(temp_db_path) as db:
            db.create_column_family("cf")
            put_all(db, db.get_column_family("cf"), [(b"k", b"v")])
            db.checkpoint()

        with tidesdb.TidesDB.open(temp_db_path) as db:
            with db.begin_txn() as txn:
                assert txn.get(db.get_column_family("cf"), b"k") == b"v"


class TestBackup:
    """Tests for backup operations."""

    def test_backup_creates_openable_copy(self, db, cf, temp_db_path):
        """Test that backup creates a usable database."""
        put_all(db, cf, [(b"key1", b"value1"), (b"key2", b"value2")])

        backup_dir = temp_db_path + "_backup"
        try:
            db.backup(backup_dir)
            assert os.path.isdir(backup_dir)

            with tidesdb.TidesDB.open(backup_dir) as backup_db:
                bk_cf = backup_db.get_column_family("test_cf")
                with backup_db.begin_txn() as txn:
                    assert txn.get(bk_cf, b"key1") == b"value1"
                    assert txn.get(bk_cf, b"key2") == b"value2"
        finally:
            shutil.rmtree(backup_dir, ignore_errors=True)

    def test_backup_non_empty_dir_raises(self, db, cf, temp_db_path):
        """Test that backup to a non-empty directory raises error."""
        put_all(db, cf, [(b"key1", b"value1")])

        backup_dir = temp_db_path + "_backup"
        try:
            db.backup(backup_dir)
            with pytest.raises(tidesdb.TidesDBError):
                db.backup(backup_dir)
        finally:
            shutil.rmtree(backup_dir, ignore_errors=True)

    def test_backup_independence(self, db, cf, temp_db_path):
        """Test that the backup is independent from the live database."""
        put_all(db, cf, [(b"key1", b"original")])

        backup_dir = temp_db_path + "_backup"
        try:
            db.backup(backup_dir)
            put_all(db, cf, [(b"key1", b"modified")])

            with tidesdb.TidesDB.open(backup_dir) as backup_db:
                bk_cf = backup_db.get_column_family("test_cf")
                with backup_db.begin_txn() as txn:
                    assert txn.get(bk_cf, b"key1") == b"original"
        finally:
            shutil.rmtree(backup_dir, ignore_errors=True)


class TestCommitHook:
    """Tests for commit hook (change data capture) API."""

    def test_hook_fires_on_commit(self, db, cf):
        """Test that the commit hook fires when a transaction commits."""
        captured = []

        def hook(ops, commit_seq):
            captured.append({"ops": ops, "seq": commit_seq})
            return 0

        cf.set_commit_hook(hook)

        put_all(db, cf, [(b"key1", b"value1")])

        assert len(captured) == 1
        assert len(captured[0]["ops"]) == 1
        op = captured[0]["ops"][0]
        assert op.key == b"key1"
        assert op.value == b"value1"
        assert op.is_delete is False
        assert op.ttl is None
        assert op.range_end is None
        assert captured[0]["seq"] > 0

        cf.clear_commit_hook()

    def test_hook_captures_deletes(self, db, cf):
        """Test that the hook correctly reports delete operations."""
        captured = []
        put_all(db, cf, [(b"del_key", b"del_val")])

        def hook(ops, commit_seq):
            captured.append(ops)
            return 0

        cf.set_commit_hook(hook)

        with db.begin_txn() as txn:
            txn.delete(cf, b"del_key")
            txn.commit()

        assert len(captured) == 1
        delete_ops = [op for op in captured[0] if op.is_delete]
        assert len(delete_ops) == 1
        assert delete_ops[0].key == b"del_key"
        assert delete_ops[0].value is None
        assert delete_ops[0].range_end is None

        cf.clear_commit_hook()

    def test_hook_captures_range_and_prefix_deletes(self, db, cf):
        """Test that range and prefix deletes carry their upper bound."""
        captured = []
        cf.set_commit_hook(lambda ops, seq: captured.extend(ops))

        with db.begin_txn() as txn:
            txn.delete_range(cf, b"b", b"d")
            txn.delete_prefix(cf, b"user:")
            txn.delete_range(cf, b"x")
            txn.commit()

        cf.clear_commit_hook()
        by_key = {op.key: op for op in captured}
        assert by_key[b"b"].is_delete and by_key[b"b"].range_end == b"d"
        assert by_key[b"user:"].is_delete and by_key[b"user:"].range_end == b"user;"
        assert by_key[b"x"].is_delete and by_key[b"x"].range_end is None

    def test_hook_multi_op_batch(self, db, cf):
        """Test that the hook receives all operations in a batch."""
        captured = []

        def hook(ops, commit_seq):
            captured.append(ops)
            return 0

        cf.set_commit_hook(hook)

        put_all(db, cf, [(b"batch1", b"v1"), (b"batch2", b"v2"), (b"batch3", b"v3")])

        assert len(captured) == 1
        assert len(captured[0]) == 3
        keys = {op.key for op in captured[0]}
        assert keys == {b"batch1", b"batch2", b"batch3"}

        cf.clear_commit_hook()

    def test_hook_only_sees_its_column_family(self, db, cf):
        """Test that a hook receives only its own family's part of a batch."""
        db.create_column_family("other")
        other = db.get_column_family("other")
        captured = []
        cf.set_commit_hook(lambda ops, seq: captured.extend(ops))

        with db.begin_txn() as txn:
            txn.put(cf, b"mine", b"1")
            txn.put(other, b"theirs", b"2")
            txn.commit()

        cf.clear_commit_hook()
        assert [op.key for op in captured] == [b"mine"]

    def test_hook_commit_seq_increases(self, db, cf):
        """Test that commit_seq is monotonically increasing."""
        seqs = []

        def hook(ops, commit_seq):
            seqs.append(commit_seq)
            return 0

        cf.set_commit_hook(hook)

        for i in range(3):
            put_all(db, cf, [(f"seq_key_{i}".encode(), f"seq_val_{i}".encode())])

        assert len(seqs) == 3
        assert seqs[0] < seqs[1] < seqs[2]

        cf.clear_commit_hook()

    def test_clear_hook_stops_firing(self, db, cf):
        """Test that clearing the hook stops callbacks."""
        captured = []

        def hook(ops, commit_seq):
            captured.append(ops)
            return 0

        cf.set_commit_hook(hook)
        put_all(db, cf, [(b"before_clear", b"v")])
        assert len(captured) == 1

        cf.clear_commit_hook()
        put_all(db, cf, [(b"after_clear", b"v")])

        # No new captures after clearing
        assert len(captured) == 1

    def test_replacing_hook(self, db, cf):
        """Test that set_commit_hook replaces an installed hook."""
        first, second = [], []
        cf.set_commit_hook(lambda ops, seq: first.extend(ops))
        cf.set_commit_hook(lambda ops, seq: second.extend(ops))
        put_all(db, cf, [(b"k", b"v")])
        cf.clear_commit_hook()
        assert first == []
        assert len(second) == 1

    def test_hook_failure_does_not_rollback(self, db, cf):
        """Test that a hook returning non-zero does not affect the commit."""

        def failing_hook(ops, commit_seq):
            return -1  # Simulate failure

        cf.set_commit_hook(failing_hook)
        put_all(db, cf, [(b"survive", b"value")])
        cf.clear_commit_hook()

        # Data should still be committed despite hook failure
        with db.begin_txn() as txn:
            assert txn.get(cf, b"survive") == b"value"

    def test_hook_with_ttl(self, db, cf):
        """Test that the hook reports the absolute expiry the engine stored."""
        captured = []

        def hook(ops, commit_seq):
            captured.append(ops)
            return 0

        cf.set_commit_hook(hook)

        before = int(time.time())
        with db.begin_txn() as txn:
            txn.put(cf, b"ttl_key", b"ttl_val", ttl=3600)
            txn.commit()
        after = int(time.time())

        assert len(captured) == 1
        assert before + 3600 <= captured[0][0].ttl <= after + 3600 + 1

        cf.clear_commit_hook()

    def test_hook_exception_handled(self, db, cf):
        """Test that Python exceptions in the hook don't crash the process."""

        def crashing_hook(ops, commit_seq):
            raise RuntimeError("hook crashed!")

        cf.set_commit_hook(crashing_hook)

        # Should not raise - exception is caught internally
        put_all(db, cf, [(b"crash_key", b"crash_val")])

        cf.clear_commit_hook()

        # Data should still be committed
        with db.begin_txn() as txn:
            assert txn.get(cf, b"crash_key") == b"crash_val"


class TestSyncWal:
    """Tests for sync_wal()."""

    def test_sync_wal_basic(self, db, cf):
        """Test sync_wal after writes."""
        put_all(db, cf, [(b"k", b"v")])
        db.sync_wal()
        with db.begin_txn() as txn:
            assert txn.get(cf, b"k") == b"v"

    def test_sync_wal_empty(self, db):
        """Test sync_wal with nothing written."""
        db.sync_wal()

    def test_sync_wal_after_batch(self, db, cf):
        """Test sync_wal after a larger batch."""
        put_all(db, cf, [(f"key{i}".encode(), f"value{i}".encode()) for i in range(100)])
        db.sync_wal()
        with db.begin_txn() as txn:
            for i in range(100):
                assert txn.get(cf, f"key{i}".encode()) == f"value{i}".encode()


class TestDbStats:
    """Tests for get_db_stats()."""

    def test_db_stats_basic(self, db):
        """Test db stats on an empty database."""
        stats = db.get_db_stats()
        assert stats.num_column_families == 0
        assert stats.total_sstable_count >= 0
        assert isinstance(stats.is_flushing, bool)

    def test_db_stats_with_cf(self, db, cf):
        """Test that db stats count column families."""
        assert db.get_db_stats().num_column_families == 1

    def test_db_stats_after_writes(self, db, cf):
        """Test that db stats reflect commits."""
        before = db.get_db_stats()
        put_all(db, cf, [(f"key{i}".encode(), b"v") for i in range(10)])
        after = db.get_db_stats()
        assert after.global_seq > before.global_seq
        assert after.txn_commits == before.txn_commits + 1
        assert after.memtable_bytes > 0
        assert after.user_bytes_written > before.user_bytes_written
        assert after.wal_bytes_written > before.wal_bytes_written

    def test_db_stats_repeated_calls(self, db, cf):
        """Test that repeated stats calls are stable."""
        put_all(db, cf, [(b"k", b"v")])
        for _ in range(50):
            stats = db.get_db_stats()
            assert stats.num_column_families == 1

    def test_db_stats_all_fields_present(self, db):
        """Test that every C field is exposed."""
        stats = db.get_db_stats()
        for name in (
            "immutable_memtable_count",
            "compaction_pending_count",
            "total_data_size_bytes",
            "num_open_sstables",
            "min_snapshot_seq",
            "active_txn_count",
            "txn_memory_bytes",
            "txn_conflicts",
            "next_cf_index",
            "wal_generation",
            "flush_count",
            "compaction_count",
            "flush_bytes_written",
            "compaction_bytes_written",
            "compaction_bytes_read",
            "vlog_file_size",
            "vlog_value_count",
            "vlog_used_bytes",
            "vlog_stored_bytes",
            "vlog_live_bytes",
            "vlog_segment_count",
            "vlog_bytes_written",
            "vlog_dead_bytes",
            "vlog_reclaim_calls",
            "vlog_reclaim_passes",
            "vlog_segments_retired",
            "vlog_segments_drainable",
            "writes_throttled",
            "writes_blocked",
            "write_stall_us",
            "write_stall_ceiling_hits",
        ):
            assert isinstance(getattr(stats, name), int), name

    def test_db_stats_counts_active_transactions(self, db, cf):
        """Test that open transactions are counted."""
        txn = db.begin_txn()
        try:
            assert db.get_db_stats().active_txn_count >= 1
        finally:
            txn.close()

    def test_db_stats_after_flush(self, db, cf):
        """Test that a flush shows up in the db-wide counters."""
        put_all(db, cf, [(f"k{i}".encode(), b"v" * 64) for i in range(100)])
        flush_and_wait(db)
        stats = db.get_db_stats()
        assert stats.flush_count >= 1
        assert stats.flush_bytes_written > 0
        assert stats.total_sstable_count >= 1


class TestWriteAmplificationStats:
    """Tests for write-amplification counters."""

    def test_cf_stats_have_wa_fields(self, db, cf):
        """Test the per-family write counters after writes and a flush."""
        put_all(db, cf, [(f"key{i}".encode(), b"value" * 10) for i in range(100)])
        flush_and_wait(db)
        stats = cf.get_stats()
        assert stats.user_bytes_written > 0
        assert stats.wal_bytes_written > 0
        assert stats.flush_bytes_written > 0
        assert stats.compaction_bytes_written >= 0
        assert stats.compaction_bytes_read >= 0
        assert stats.compaction_count >= 0

    def test_db_stats_have_wa_fields(self, db, cf):
        """Test the db-wide write counters after writes."""
        put_all(db, cf, [(f"key{i}".encode(), b"value" * 10) for i in range(100)])
        stats = db.get_db_stats()
        assert stats.user_bytes_written > 0
        assert stats.wal_bytes_written > 0


class TestTombstoneConfig:
    """Tests for tombstone density settings."""

    def test_defaults_are_sensible(self):
        """Test the library defaults."""
        config = tidesdb.default_column_family_config()
        assert 0.0 <= config.tombstone_density_trigger <= 1.0
        assert config.tombstone_density_min_entries >= 0

    def test_roundtrip_through_get_stats(self, db):
        """Test that custom values read back."""
        config = tidesdb.default_column_family_config()
        config.tombstone_density_trigger = 0.3
        config.tombstone_density_min_entries = 64
        db.create_column_family("tomb_cf", config)
        stats = db.get_column_family("tomb_cf").get_stats()
        assert stats.config.tombstone_density_trigger == pytest.approx(0.3)
        assert stats.config.tombstone_density_min_entries == 64


class TestTombstoneStats:
    """Tests for tombstone statistics."""

    def test_tombstone_stats_populated(self, db, cf):
        """Test that flushed tombstones are counted."""
        put_all(db, cf, [(f"key{i:03d}".encode(), b"v") for i in range(100)])
        with db.begin_txn() as txn:
            for i in range(50):
                txn.delete(cf, f"key{i:03d}".encode())
            txn.commit()
        flush_and_wait(db)

        stats = cf.get_stats()
        assert stats.total_tombstones >= 50
        assert stats.tombstone_ratio > 0.0
        assert sum(stats.level_tombstone_counts) >= 50
        assert stats.max_sst_density > 0.0
        assert stats.max_sst_density_level >= 1

    def test_tombstone_stats_defaults_on_empty_cf(self, db, cf):
        """Test tombstone figures on an empty family."""
        stats = cf.get_stats()
        assert stats.total_tombstones == 0
        assert stats.tombstone_ratio == 0.0
        assert stats.max_sst_density == 0.0
        assert stats.max_sst_density_level == 0


class TestCompactRange:
    """Tests for compact_range()."""

    def _populate(self, db, cf):
        for batch in range(2):
            put_all(db, cf, [(f"key{i:03d}".encode(), f"v{batch}".encode()) for i in range(100)])
            flush_and_wait(db)

    def test_compact_range_narrow(self, db, cf):
        """Test compacting a narrow range."""
        self._populate(db, cf)
        try:
            cf.compact_range(b"key010", b"key050")
        except tidesdb.TidesDBError as exc:
            assert exc.is_locked()
        with db.begin_txn() as txn:
            assert txn.get(cf, b"key020") == b"v1"

    def test_compact_range_unbounded_start(self, db, cf):
        """Test compacting from the start of the family."""
        self._populate(db, cf)
        try:
            cf.compact_range(None, b"key050")
        except tidesdb.TidesDBError as exc:
            assert exc.is_locked()

    def test_compact_range_unbounded_end(self, db, cf):
        """Test compacting to the end of the family."""
        self._populate(db, cf)
        try:
            cf.compact_range(b"key050", None)
        except tidesdb.TidesDBError as exc:
            assert exc.is_locked()

    def test_compact_range_both_unbounded_rejected(self, db, cf):
        """Test that two unbounded endpoints are refused."""
        with pytest.raises(tidesdb.TidesDBError) as exc_info:
            cf.compact_range(None, None)
        assert exc_info.value.code == tidesdb.TDB_ERR_INVALID_ARGS

    def test_compact_range_both_empty_rejected(self, db, cf):
        """Test that two empty endpoints are refused."""
        with pytest.raises(tidesdb.TidesDBError) as exc_info:
            cf.compact_range(b"", b"")
        assert exc_info.value.code == tidesdb.TDB_ERR_INVALID_ARGS


class TestRuntimeConfig:
    """Tests for update_runtime_config()."""

    def test_update_and_read_back(self, db, cf):
        """Test that an update is applied and visible in stats."""
        config = cf.get_stats().config
        config.l1_file_count_trigger = 9
        config.bloom_fpr = 0.005
        cf.update_runtime_config(config, persist_to_disk=False)

        stats = cf.get_stats()
        assert stats.config.l1_file_count_trigger == 9
        assert stats.config.bloom_fpr == pytest.approx(0.005)
        assert stats.name == "test_cf"

    def test_persisted_update_survives_reopen(self, temp_db_path):
        """Test that a persisted update is in the manifest after reopen."""
        with tidesdb.TidesDB.open(temp_db_path) as db:
            db.create_column_family("cf")
            cf = db.get_column_family("cf")
            config = cf.get_stats().config
            config.l1_file_count_trigger = 11
            cf.update_runtime_config(config, persist_to_disk=True)

        with tidesdb.TidesDB.open(temp_db_path) as db:
            stats = db.get_column_family("cf").get_stats()
            assert stats.config.l1_file_count_trigger == 11

    def test_invalid_update_rejected(self, db, cf):
        """Test that an update failing validation is refused."""
        config = cf.get_stats().config
        config.level_size_ratio = 1
        with pytest.raises(tidesdb.TidesDBError) as exc_info:
            cf.update_runtime_config(config)
        assert exc_info.value.code == tidesdb.TDB_ERR_INVALID_ARGS


class TestCompressionAvailable:
    """Tests for compression_available()."""

    def test_none_always_available(self):
        """Test that no compression is always available."""
        assert tidesdb.compression_available(tidesdb.CompressionAlgorithm.NO_COMPRESSION)

    def test_returns_bool_for_each_algorithm(self):
        """Test every algorithm reports a bool."""
        for algo in tidesdb.CompressionAlgorithm:
            assert isinstance(tidesdb.compression_available(algo), bool)


class TestRaiseOpenFileLimit:
    """Tests for raise_open_file_limit()."""

    def test_report_current_ceiling(self):
        """Test that a non-positive request only reports the ceiling."""
        assert tidesdb.raise_open_file_limit(0) > 0

    def test_raise_is_non_fatal(self):
        """Test that asking for the current ceiling never fails."""
        current = tidesdb.raise_open_file_limit(0)
        assert tidesdb.raise_open_file_limit(current) >= 1


class TestErrorCodes:
    """Tests for error codes and messages."""

    def test_error_code_values(self):
        """Test that every code matches db.h."""
        expected = {
            "TDB_SUCCESS": 0,
            "TDB_ERR_MEMORY": -1,
            "TDB_ERR_INVALID_ARGS": -2,
            "TDB_ERR_NOT_FOUND": -3,
            "TDB_ERR_IO": -4,
            "TDB_ERR_CORRUPTION": -5,
            "TDB_ERR_EXISTS": -6,
            "TDB_ERR_CONFLICT": -7,
            "TDB_ERR_TOO_LARGE": -8,
            "TDB_ERR_MEMORY_LIMIT": -9,
            "TDB_ERR_INVALID_DB": -10,
            "TDB_ERR_UNKNOWN": -11,
            "TDB_ERR_LOCKED": -12,
            "TDB_ERR_READONLY": -13,
            "TDB_ERR_TXN_EXPIRED": -14,
            "TDB_ERR_NO_SPACE": -15,
            "TDB_ERR_TXN_ABORTED": -16,
            "TDB_ERR_TOO_OLD": -17,
            "TDB_ERR_ROOT_EXECUTION": -18,
        }
        for name, value in expected.items():
            assert getattr(tidesdb, name) == value, name

    def test_removed_codes_are_gone(self):
        """Test that the v9-only codes are no longer exported."""
        assert not hasattr(tidesdb, "TDB_ERR_BUSY")
        assert not hasattr(tidesdb, "TDB_ERR_PRECONDITION")

    def test_strerror(self):
        """Test the library's descriptions."""
        assert tidesdb.strerror(tidesdb.TDB_ERR_NOT_FOUND)
        assert tidesdb.strerror(tidesdb.TDB_ERR_ROOT_EXECUTION)
        assert tidesdb.strerror(-1000)
        for code in range(0, tidesdb.TDB_ERR_ROOT_EXECUTION - 1, -1):
            assert isinstance(tidesdb.strerror(code), str)

    def test_error_message_uses_strerror(self):
        """Test that from_code builds the message from the library's text."""
        err = tidesdb.TidesDBError.from_code(tidesdb.TDB_ERR_CONFLICT, "commit")
        assert err.code == tidesdb.TDB_ERR_CONFLICT
        assert str(err).startswith("commit: ")
        assert tidesdb.strerror(tidesdb.TDB_ERR_CONFLICT) in str(err)
        assert err.is_conflict()
        assert not err.is_locked()
        assert not err.is_not_found()

    def test_locked_helper(self):
        """Test the transient-contention helper."""
        assert tidesdb.TidesDBError.from_code(tidesdb.TDB_ERR_LOCKED).is_locked()


class TestDefaults:
    """Tests for configuration defaults read from the library."""

    def test_default_config_matches_library(self):
        """Test that the Config defaults come from tidesdb_default_config."""
        config = tidesdb.default_config()
        assert config.db_path == ""
        assert config.num_flush_threads >= 1
        assert config.num_compaction_threads >= 1
        assert config.block_cache_size > 0
        assert config.memtable_write_buffer_size > 0
        assert config.value_separation_threshold > 0
        assert config.vlog_segment_size > 0
        assert config.txn_timeout_seconds == 0
        assert isinstance(config.memtable_sync_mode, tidesdb.SyncMode)
        assert isinstance(config.log_level, tidesdb.LogLevel)
        assert tidesdb.Config(db_path="x") == tidesdb.Config(db_path="x")

    def test_default_cf_config_matches_dataclass(self):
        """Test that the dataclass defaults equal the library defaults."""
        assert tidesdb.default_column_family_config() == tidesdb.ColumnFamilyConfig()

    def test_removed_config_fields_are_gone(self):
        """Test that v9-only fields are not accepted."""
        with pytest.raises(TypeError):
            tidesdb.ColumnFamilyConfig(write_buffer_size=1)
        with pytest.raises(TypeError):
            tidesdb.Config(db_path="x", unified_memtable=True)


class TestRangeIterator:
    """Tests for new_range_iterator()."""

    def test_range_iterator_scans_inside_range(self, db, cf):
        """Test a scan seeking inside the promised range."""
        put_all(db, cf, [(f"k{i:03d}".encode(), str(i).encode()) for i in range(50)])
        flush_and_wait(db)
        put_all(db, cf, [(f"k{i:03d}".encode(), str(i).encode()) for i in range(50, 100)])

        with db.begin_txn() as txn:
            with txn.new_range_iterator(cf, b"k010", b"k019") as it:
                it.seek(b"k010")
                keys = []
                while it.valid():
                    key = it.key()
                    if key > b"k019":
                        break
                    keys.append(key)
                    it.next()
        assert keys == [f"k{i:03d}".encode() for i in range(10, 20)]

    def test_range_iterator_sees_memtable(self, db, cf):
        """Test that unflushed keys inside the range are returned."""
        put_all(db, cf, [(b"a", b"1"), (b"m", b"2"), (b"z", b"3")])
        with db.begin_txn() as txn:
            with txn.new_range_iterator(cf, b"l", b"n") as it:
                it.seek(b"l")
                assert it.valid()
                assert it.key_value() == (b"m", b"2")
