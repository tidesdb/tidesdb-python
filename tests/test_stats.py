"""
Tests for the TidesDB 10 statistics calls.

Stall, I/O, encoding and range statistics and the cardinality estimate.
"""

import pytest

import tidesdb

from ._helpers import flush_and_wait, put_all


class TestStallStats:
    """Tests for get_stall_stats()."""

    def test_stall_stats_shape(self, db):
        """Test that every reason is reported with the library's name."""
        stats = db.get_stall_stats()
        names = [name for name, _ in stats.items()]
        assert names == [tidesdb.stall_reason_name(r) for r in tidesdb.StallReason]
        assert len(set(names)) == len(names)
        for _, stat in stats.items():
            assert stat.count >= 0
            assert stat.total_us >= 0
            assert stat.max_us >= 0

    def test_wal_append_counted(self, db, cf):
        """Test that commits register waits on the write-ahead log."""
        put_all(db, cf, [(b"k", b"v")])
        stats = db.get_stall_stats()
        assert stats.wal_append.count >= 1
        assert stats.wal_append.max_us <= stats.wal_append.total_us

    def test_reason_names(self):
        """Test the stable short names and the unknown fallback."""
        assert tidesdb.stall_reason_name(tidesdb.StallReason.WAL_APPEND)
        assert tidesdb.stall_reason_name(99) == "unknown"


class TestIoStats:
    """Tests for get_io_stats()."""

    def test_io_stats_shape(self, db):
        """Test that every class is reported with the library's name."""
        stats = db.get_io_stats()
        names = [name for name, _ in stats.items()]
        assert names == [tidesdb.io_class_name(c) for c in tidesdb.IoClass]

    def test_wal_and_sstable_writes_counted(self, db, cf):
        """Test that commits and a flush show up as device writes."""
        put_all(db, cf, [(f"k{i}".encode(), b"v" * 100) for i in range(100)])
        flush_and_wait(db)
        stats = db.get_io_stats()
        assert stats.wal.ops >= 1
        assert stats.wal.bytes > 0
        assert stats.sstable.ops >= 1
        assert stats.sstable.bytes > 0

    def test_class_names(self):
        """Test the stable short names and the unknown fallback."""
        assert tidesdb.io_class_name(tidesdb.IoClass.WAL)
        assert tidesdb.io_class_name(99) == "unknown"


class TestEncodingStats:
    """Tests for get_klog_encoding_stats() and get_vlog_encoding_stats()."""

    def test_empty_database(self, db):
        """Test that nothing is reported before anything is written."""
        assert db.get_klog_encoding_stats() == []
        assert db.get_vlog_encoding_stats() == []

    def test_klog_and_vlog_chains(self, db):
        """Test that a compressed family's chain is reported for both logs."""
        algo = tidesdb.CompressionAlgorithm.LZ4_COMPRESSION
        if not tidesdb.compression_available(algo):
            pytest.skip("this build has no LZ4")
        config = tidesdb.default_column_family_config()
        config.compression_algorithm = algo
        db.create_column_family("lz", config)
        lz = db.get_column_family("lz")

        threshold = tidesdb.default_config().value_separation_threshold
        put_all(db, lz, [(f"key{i:05d}".encode(), b"x" * (threshold * 2)) for i in range(200)])
        flush_and_wait(db)

        klog = db.get_klog_encoding_stats()
        assert any(e.ids == [algo] for e in klog)
        vlog = db.get_vlog_encoding_stats()
        chain = [e for e in vlog if e.ids == [algo]]
        assert chain
        assert chain[0].item_count >= 200
        assert chain[0].logical_bytes > chain[0].stored_bytes
        assert chain[0].ratio() > 1.0

    def test_ratio_of_nothing(self):
        """Test the ratio when nothing is stored."""
        assert tidesdb.EncodingStats([], 0, 0, 0).ratio() == 0.0


class TestCardinality:
    """Tests for estimate_cardinality()."""

    def test_empty_family(self, db, cf):
        """Test the estimate on an empty family."""
        assert cf.estimate_cardinality() == 0

    def test_estimate_after_flush(self, db, cf):
        """Test that the estimate tracks the number of distinct keys."""
        put_all(db, cf, [(f"k{i:05d}".encode(), b"v") for i in range(1000)])
        flush_and_wait(db)
        estimate = cf.estimate_cardinality()
        assert 500 <= estimate <= 2000


class TestRangeStats:
    """Tests for range_stats()."""

    def test_unflushed_range_counted_exactly(self, db, cf):
        """Test that a memtable-only range reports a real count."""
        put_all(db, cf, [(f"k{i:03d}".encode(), b"v") for i in range(100)])
        stats = cf.range_stats(b"k010", b"k020")
        assert stats.estimated_keys == 10
        assert stats.keys_exact is True
        assert stats.sstables_overlapping == 0

    def test_flushed_range(self, db, cf):
        """Test a range over flushed sstables."""
        put_all(db, cf, [(f"k{i:03d}".encode(), b"v") for i in range(100)])
        flush_and_wait(db)
        stats = cf.range_stats(b"k000", b"k100")
        assert stats.sstables_overlapping >= 1
        assert stats.estimated_keys > 0
        assert isinstance(stats.keys_exact, bool)

    def test_empty_range(self, db, cf):
        """Test a range holding nothing."""
        put_all(db, cf, [(b"a", b"v")])
        stats = cf.range_stats(b"m", b"n")
        assert stats.estimated_keys == 0
