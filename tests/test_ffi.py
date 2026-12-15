"""
Tests for the ctypes layer.

The struct sizes and offsets below were taken from a C program compiled
against db.h of the TidesDB release this binding targets. A mismatch means the
header changed and the declarations in _ffi.py must be brought back in step.
"""

import ctypes
import sys

import pytest

import tidesdb
from tidesdb import _ffi

# every public function declared in db.h
HEADER_FUNCTIONS = {
    "tidesdb_backup",
    "tidesdb_cf_estimate_cardinality",
    "tidesdb_cf_set_commit_hook",
    "tidesdb_cf_update_runtime_config",
    "tidesdb_checkpoint",
    "tidesdb_clone_column_family",
    "tidesdb_close",
    "tidesdb_compact",
    "tidesdb_compact_range",
    "tidesdb_compression_available",
    "tidesdb_create_column_family",
    "tidesdb_default_column_family_config",
    "tidesdb_default_config",
    "tidesdb_drop_column_family",
    "tidesdb_flush_memtable",
    "tidesdb_free",
    "tidesdb_get_cache_stats",
    "tidesdb_get_cf_stats",
    "tidesdb_get_column_family",
    "tidesdb_get_db_stats",
    "tidesdb_get_io_stats",
    "tidesdb_get_klog_encoding_stats",
    "tidesdb_get_stall_stats",
    "tidesdb_get_vlog_encoding_stats",
    "tidesdb_io_class_name",
    "tidesdb_is_compacting",
    "tidesdb_is_flushing",
    "tidesdb_iter_free",
    "tidesdb_iter_key",
    "tidesdb_iter_key_value",
    "tidesdb_iter_new",
    "tidesdb_iter_new_range",
    "tidesdb_iter_next",
    "tidesdb_iter_prev",
    "tidesdb_iter_seek",
    "tidesdb_iter_seek_for_prev",
    "tidesdb_iter_seek_to_first",
    "tidesdb_iter_seek_to_last",
    "tidesdb_iter_ttl",
    "tidesdb_iter_valid",
    "tidesdb_iter_value",
    "tidesdb_list_column_families",
    "tidesdb_oldest_readable_seq",
    "tidesdb_open",
    "tidesdb_raise_open_file_limit",
    "tidesdb_range_stats",
    "tidesdb_recover_prepared",
    "tidesdb_rename_column_family",
    "tidesdb_snapshot_create",
    "tidesdb_snapshot_release",
    "tidesdb_snapshot_seq",
    "tidesdb_stall_reason_name",
    "tidesdb_strerror",
    "tidesdb_sync_wal",
    "tidesdb_txn_begin",
    "tidesdb_txn_begin_at_seq",
    "tidesdb_txn_begin_at_snapshot",
    "tidesdb_txn_begin_cf",
    "tidesdb_txn_begin_with_isolation",
    "tidesdb_txn_commit",
    "tidesdb_txn_commit_prepared",
    "tidesdb_txn_contains",
    "tidesdb_txn_delete",
    "tidesdb_txn_delete_prefix",
    "tidesdb_txn_delete_range",
    "tidesdb_txn_free",
    "tidesdb_txn_get",
    "tidesdb_txn_get_latest",
    "tidesdb_txn_get_notrack",
    "tidesdb_txn_get_ttl",
    "tidesdb_txn_prepare",
    "tidesdb_txn_put",
    "tidesdb_txn_read_snapshot",
    "tidesdb_txn_release_savepoint",
    "tidesdb_txn_request_abort",
    "tidesdb_txn_reset",
    "tidesdb_txn_rollback",
    "tidesdb_txn_rollback_prepared",
    "tidesdb_txn_rollback_to_savepoint",
    "tidesdb_txn_savepoint",
    "tidesdb_txn_set_timeout",
    "tidesdb_txn_set_write_base",
    "tidesdb_txn_single_delete",
    "tidesdb_txn_state",
}


def test_every_header_function_is_bound():
    """Test that the prototype table covers db.h exactly."""
    assert set(_ffi.PROTOTYPES) == HEADER_FUNCTIONS
    for name in HEADER_FUNCTIONS:
        assert getattr(_ffi.lib, name).argtypes is not None, name


def test_binding_version():
    """Test the release this binding targets."""
    assert tidesdb.TIDESDB_VERSION == "10.3.0"


@pytest.mark.skipif(
    sys.platform == "win32" or ctypes.sizeof(ctypes.c_void_p) != 8,
    reason="sizes recorded for LP64 targets",
)
def test_struct_layouts_match_c():
    """Test struct sizes and tail offsets against the C compiler's."""
    assert ctypes.sizeof(_ffi.CColumnFamilyConfig) == 224
    assert _ffi.CColumnFamilyConfig.encoding_count.offset == 168
    assert _ffi.CColumnFamilyConfig.tombstone_density_min_entries.offset == 200
    assert _ffi.CColumnFamilyConfig.commit_hook_ctx.offset == 216
    assert ctypes.sizeof(_ffi.CConfig) == 120
    assert _ffi.CConfig.memtable_sync_interval_us.offset == 80
    assert _ffi.CConfig.txn_timeout_seconds.offset == 112
    assert ctypes.sizeof(_ffi.CCommitOp) == 48
    assert _ffi.CCommitOp.is_delete.offset == 40
    assert ctypes.sizeof(_ffi.CCfStats) == 616
    assert _ffi.CCfStats.level_sizes.offset == 232
    assert _ffi.CCfStats.btree_max_height.offset == 504
    assert _ffi.CCfStats.filter_resident_bytes.offset == 608
    assert ctypes.sizeof(_ffi.CCacheStats) == 56
    assert ctypes.sizeof(_ffi.CEncodingStats) == 40
    assert ctypes.sizeof(_ffi.CDbStats) == 288
    assert _ffi.CDbStats.next_cf_index.offset == 92
    assert _ffi.CDbStats.write_stall_ceiling_hits.offset == 280
    assert ctypes.sizeof(_ffi.CStallStats) == 120
    assert ctypes.sizeof(_ffi.CIoStats) == 96
    assert ctypes.sizeof(_ffi.CRangeStats) == 24
    assert ctypes.sizeof(_ffi.CPreparedTxn) == 24
    assert ctypes.sizeof(_ffi.c_time_t) == 8


def test_enum_counts_match_c():
    """Test that the Python enums cover the C enums."""
    assert len(tidesdb.StallReason) == _ffi.TDB_STALL_COUNT
    assert len(tidesdb.IoClass) == _ffi.TDB_IO_COUNT
    assert [int(x) for x in tidesdb.TxnState] == [0, 1, 2, 3]
    assert [int(x) for x in tidesdb.LogLevel] == [0, 1, 2, 3, 4]
    assert [int(x) for x in tidesdb.IsolationLevel] == [0, 1, 2, 3, 4]
    assert [int(x) for x in tidesdb.SyncMode] == [0, 1, 2]
    assert [int(x) for x in tidesdb.CompressionAlgorithm] == [0, 1, 2, 3, 4]


def test_config_roundtrips_through_c():
    """Test that every Config field survives conversion to the C struct."""
    config = tidesdb.Config(
        db_path="ignored",
        num_flush_threads=3,
        num_compaction_threads=5,
        log_level=tidesdb.LogLevel.LOG_ERROR,
        block_cache_size=1 << 20,
        max_open_sstables=77,
        log_to_file=True,
        log_truncation_at=1 << 16,
        memtable_write_buffer_size=1 << 22,
        memtable_skip_list_max_level=9,
        memtable_skip_list_probability=0.5,
        memtable_sync_mode=tidesdb.SyncMode.SYNC_FULL,
        memtable_sync_interval_us=12345,
        value_separation_threshold=2048,
        vlog_segment_size=1 << 24,
        memtable_l0_queue_stall_threshold=4,
        memtable_idle_flush_seconds=7,
        txn_timeout_seconds=13,
    )
    path = b"/x"
    c = config._to_c_struct(path)
    assert c.db_path == path
    for name, _ in c._fields_:
        if name == "db_path":
            continue
        expected = getattr(config, name)
        if isinstance(expected, bool):
            expected = int(expected)
        assert getattr(c, name) == pytest.approx(expected), name
