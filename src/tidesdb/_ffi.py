"""
TidesDB C library declarations.

Copyright (C) TidesDB
Original Author: Alex Gaetano Padula

Licensed under the Mozilla Public License, v. 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    https://www.mozilla.org/en-US/MPL/2.0/

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.

This module mirrors the public header include/tidesdb/db.h of the TidesDB
release named by TIDESDB_VERSION. Every struct here is laid out field for field
like its C counterpart, and every public function is given its prototype, so a
change to the header has to be brought into step here. The test suite checks
the struct sizes and the list of bound functions against the header.
"""

from __future__ import annotations

import ctypes
import os
import sys
from ctypes import (
    CFUNCTYPE,
    POINTER,
    Structure,
    c_char,
    c_char_p,
    c_double,
    c_float,
    c_int,
    c_int64,
    c_long,
    c_size_t,
    c_uint8,
    c_uint32,
    c_uint64,
    c_void_p,
)
from typing import Any

# The TidesDB release these declarations were written against.
TIDESDB_VERSION = "10.3.0"

# Environment variable naming an explicit path to the shared library.
LIBRARY_ENV = "TIDESDB_LIBRARY"

TDB_MAX_CF_NAME_LEN = 128
TDB_ENCODING_PIPELINE_MAX = 8
TDB_MAX_RANGE_BOUND_SIZE = 256
TDB_MAX_LEVELS = 8
TDB_MAX_ENCODING_CHAINS = 16
TDB_STALL_COUNT = 5
TDB_IO_COUNT = 3

TDB_SUCCESS = 0
TDB_ERR_MEMORY = -1
TDB_ERR_INVALID_ARGS = -2
TDB_ERR_NOT_FOUND = -3
TDB_ERR_IO = -4
TDB_ERR_CORRUPTION = -5
TDB_ERR_EXISTS = -6
TDB_ERR_CONFLICT = -7
TDB_ERR_TOO_LARGE = -8
TDB_ERR_MEMORY_LIMIT = -9
TDB_ERR_INVALID_DB = -10
TDB_ERR_UNKNOWN = -11
TDB_ERR_LOCKED = -12
TDB_ERR_READONLY = -13
TDB_ERR_TXN_EXPIRED = -14
TDB_ERR_NO_SPACE = -15
TDB_ERR_TXN_ABORTED = -16
TDB_ERR_TOO_OLD = -17
TDB_ERR_ROOT_EXECUTION = -18


def _time_t() -> type:
    """Pick the ctypes type matching the C time_t of the platform."""
    native = getattr(ctypes, "c_time_t", None)
    if native is not None:
        return native  # type: ignore[no-any-return]
    # ctypes only names time_t from Python 3.12 on. Every 64-bit target and
    # Windows use a 64-bit time_t; older 32-bit Unix targets use a long.
    if sys.platform == "win32" or ctypes.sizeof(c_void_p) == 8:
        return c_int64
    return c_long


c_time_t = _time_t()


class CColumnFamilyConfig(Structure):
    """tidesdb_column_family_config_t."""

    _fields_ = [
        ("name", c_char * TDB_MAX_CF_NAME_LEN),
        ("level_size_ratio", c_size_t),
        ("min_levels", c_int),
        ("dividing_level_offset", c_int),
        ("keep_values_inline", c_int),
        ("btree_klog_block_size", c_size_t),
        ("encoding_pipeline", c_uint8 * TDB_ENCODING_PIPELINE_MAX),
        ("encoding_count", c_uint8),
        ("enable_bloom_filter", c_int),
        ("bloom_fpr", c_double),
        ("default_isolation_level", c_int),
        ("l1_file_count_trigger", c_int),
        ("tombstone_density_trigger", c_double),
        ("tombstone_density_min_entries", c_uint64),
        ("commit_hook_fn", c_void_p),
        ("commit_hook_ctx", c_void_p),
    ]


class CConfig(Structure):
    """tidesdb_config_t."""

    _fields_ = [
        ("db_path", c_char_p),
        ("num_flush_threads", c_int),
        ("num_compaction_threads", c_int),
        ("log_level", c_int),
        ("block_cache_size", c_size_t),
        ("max_open_sstables", c_size_t),
        ("log_to_file", c_int),
        ("log_truncation_at", c_size_t),
        ("memtable_write_buffer_size", c_size_t),
        ("memtable_skip_list_max_level", c_int),
        ("memtable_skip_list_probability", c_float),
        ("memtable_sync_mode", c_int),
        ("memtable_sync_interval_us", c_uint64),
        ("value_separation_threshold", c_size_t),
        ("vlog_segment_size", c_size_t),
        ("memtable_l0_queue_stall_threshold", c_int),
        ("memtable_idle_flush_seconds", c_int),
        ("txn_timeout_seconds", c_int64),
    ]


class CCommitOp(Structure):
    """tidesdb_commit_op_t."""

    _fields_ = [
        ("key", POINTER(c_uint8)),
        ("key_size", c_size_t),
        ("value", POINTER(c_uint8)),
        ("value_size", c_size_t),
        ("ttl", c_time_t),
        ("is_delete", c_int),
    ]


class CCfStats(Structure):
    """tidesdb_cf_stats_t."""

    _fields_ = [
        ("num_levels", c_int),
        ("config", CColumnFamilyConfig),
        ("level_sizes", c_size_t * TDB_MAX_LEVELS),
        ("level_num_sstables", c_int * TDB_MAX_LEVELS),
        ("level_key_counts", c_uint64 * TDB_MAX_LEVELS),
        ("level_tombstone_counts", c_uint64 * TDB_MAX_LEVELS),
        ("total_keys", c_uint64),
        ("total_data_size", c_uint64),
        ("avg_key_size", c_double),
        ("avg_value_size", c_double),
        ("read_amp", c_double),
        ("btree_total_nodes", c_uint64),
        ("btree_max_height", c_uint32),
        ("btree_avg_height", c_double),
        ("total_tombstones", c_uint64),
        ("tombstone_ratio", c_double),
        ("max_sst_density", c_double),
        ("max_sst_density_level", c_int),
        ("wal_bytes_written", c_uint64),
        ("flush_bytes_written", c_uint64),
        ("compaction_bytes_written", c_uint64),
        ("compaction_bytes_read", c_uint64),
        ("user_bytes_written", c_uint64),
        ("compaction_count", c_uint64),
        ("unflushed_key_count", c_uint64),
        ("filter_resident_bytes", c_uint64),
    ]


class CCacheStats(Structure):
    """tidesdb_cache_stats_t."""

    _fields_ = [
        ("enabled", c_int),
        ("total_entries", c_size_t),
        ("total_bytes", c_size_t),
        ("hits", c_uint64),
        ("misses", c_uint64),
        ("hit_rate", c_double),
        ("num_partitions", c_size_t),
    ]


class CEncodingStats(Structure):
    """tidesdb_encoding_stats_t."""

    _fields_ = [
        ("ids", c_uint8 * TDB_ENCODING_PIPELINE_MAX),
        ("id_count", c_int),
        ("logical_bytes", c_uint64),
        ("stored_bytes", c_uint64),
        ("item_count", c_uint64),
    ]


class CDbStats(Structure):
    """tidesdb_db_stats_t."""

    _fields_ = [
        ("num_column_families", c_int),
        ("immutable_memtable_count", c_int),
        ("compaction_pending_count", c_int),
        ("total_sstable_count", c_int),
        ("total_data_size_bytes", c_uint64),
        ("num_open_sstables", c_int),
        ("global_seq", c_uint64),
        ("min_snapshot_seq", c_uint64),
        ("active_txn_count", c_int),
        ("txn_memory_bytes", c_int64),
        ("txn_commits", c_uint64),
        ("txn_conflicts", c_uint64),
        ("memtable_bytes", c_size_t),
        ("is_flushing", c_int),
        ("next_cf_index", c_uint32),
        ("wal_generation", c_uint64),
        ("flush_count", c_uint64),
        ("compaction_count", c_uint64),
        ("flush_bytes_written", c_uint64),
        ("compaction_bytes_written", c_uint64),
        ("compaction_bytes_read", c_uint64),
        ("wal_bytes_written", c_uint64),
        ("user_bytes_written", c_uint64),
        ("vlog_file_size", c_uint64),
        ("vlog_value_count", c_uint64),
        ("vlog_used_bytes", c_uint64),
        ("vlog_stored_bytes", c_uint64),
        ("vlog_live_bytes", c_uint64),
        ("vlog_segment_count", c_uint64),
        ("vlog_bytes_written", c_uint64),
        ("vlog_dead_bytes", c_uint64),
        ("vlog_reclaim_calls", c_uint64),
        ("vlog_reclaim_passes", c_uint64),
        ("vlog_segments_retired", c_uint64),
        ("vlog_segments_drainable", c_uint64),
        ("writes_throttled", c_uint64),
        ("writes_blocked", c_uint64),
        ("write_stall_us", c_uint64),
        ("write_stall_ceiling_hits", c_uint64),
    ]


class CStallStat(Structure):
    """tidesdb_stall_stat_t."""

    _fields_ = [
        ("count", c_uint64),
        ("total_us", c_uint64),
        ("max_us", c_uint64),
    ]


class CStallStats(Structure):
    """tidesdb_stall_stats_t."""

    _fields_ = [("reasons", CStallStat * TDB_STALL_COUNT)]


class CIoStat(Structure):
    """tidesdb_io_stat_t."""

    _fields_ = [
        ("ops", c_uint64),
        ("bytes", c_uint64),
        ("total_us", c_uint64),
        ("max_us", c_uint64),
    ]


class CIoStats(Structure):
    """tidesdb_io_stats_t."""

    _fields_ = [("classes", CIoStat * TDB_IO_COUNT)]


class CRangeStats(Structure):
    """tidesdb_range_stats_t."""

    _fields_ = [
        ("sstables_overlapping", c_uint64),
        ("estimated_keys", c_uint64),
        ("keys_exact", c_int),
    ]


class CPreparedTxn(Structure):
    """tidesdb_prepared_txn_t."""

    _fields_ = [
        ("txn", c_void_p),
        ("xid", POINTER(c_uint8)),
        ("xid_size", c_size_t),
    ]


# int (*)(const tidesdb_commit_op_t *ops, int num_ops, uint64_t commit_seq, void *ctx)
COMMIT_HOOK_FUNC = CFUNCTYPE(c_int, POINTER(CCommitOp), c_int, c_uint64, c_void_p)

# Byte buffers are passed as c_char_p together with an explicit size, so a
# bytes object goes to C without a copy and embedded NUL bytes are kept.
_buf = c_char_p
_out_buf = POINTER(POINTER(c_uint8))
_handle_out = POINTER(c_void_p)

# name -> (restype, argtypes), one entry per public function in db.h
PROTOTYPES: dict[str, tuple[Any, list[Any]]] = {
    "tidesdb_compression_available": (c_int, [c_int]),
    "tidesdb_strerror": (c_char_p, [c_int]),
    "tidesdb_default_column_family_config": (CColumnFamilyConfig, []),
    "tidesdb_default_config": (CConfig, []),
    "tidesdb_raise_open_file_limit": (c_long, [c_long]),
    "tidesdb_open": (c_int, [POINTER(CConfig), _handle_out]),
    "tidesdb_close": (c_int, [c_void_p]),
    "tidesdb_create_column_family": (c_int, [c_void_p, c_char_p, POINTER(CColumnFamilyConfig)]),
    "tidesdb_drop_column_family": (c_int, [c_void_p, c_char_p]),
    "tidesdb_rename_column_family": (c_int, [c_void_p, c_char_p, c_char_p]),
    "tidesdb_clone_column_family": (c_int, [c_void_p, c_char_p, c_char_p]),
    "tidesdb_get_column_family": (c_void_p, [c_void_p, c_char_p]),
    "tidesdb_list_column_families": (c_int, [c_void_p, POINTER(POINTER(c_void_p)), POINTER(c_int)]),
    "tidesdb_cf_update_runtime_config": (
        c_int,
        [c_void_p, c_void_p, POINTER(CColumnFamilyConfig), c_int],
    ),
    "tidesdb_cf_set_commit_hook": (c_int, [c_void_p, c_void_p, COMMIT_HOOK_FUNC, c_void_p]),
    "tidesdb_txn_begin": (c_int, [c_void_p, _handle_out]),
    "tidesdb_txn_begin_with_isolation": (c_int, [c_void_p, c_int, _handle_out]),
    "tidesdb_snapshot_create": (c_int, [c_void_p, _handle_out]),
    "tidesdb_snapshot_release": (None, [c_void_p]),
    "tidesdb_snapshot_seq": (c_uint64, [c_void_p]),
    "tidesdb_txn_begin_at_snapshot": (c_int, [c_void_p, c_void_p, _handle_out]),
    "tidesdb_txn_begin_at_seq": (c_int, [c_void_p, c_uint64, _handle_out]),
    "tidesdb_oldest_readable_seq": (c_uint64, [c_void_p]),
    "tidesdb_txn_begin_cf": (c_int, [c_void_p, c_void_p, _handle_out]),
    "tidesdb_txn_put": (
        c_int,
        [c_void_p, c_void_p, _buf, c_size_t, _buf, c_size_t, c_time_t],
    ),
    "tidesdb_txn_get": (
        c_int,
        [c_void_p, c_void_p, _buf, c_size_t, _out_buf, POINTER(c_size_t)],
    ),
    "tidesdb_txn_get_ttl": (c_int, [c_void_p, c_void_p, _buf, c_size_t, POINTER(c_time_t)]),
    "tidesdb_txn_get_latest": (
        c_int,
        [c_void_p, c_void_p, _buf, c_size_t, _out_buf, POINTER(c_size_t), POINTER(c_uint64)],
    ),
    "tidesdb_txn_set_write_base": (c_int, [c_void_p, c_void_p, _buf, c_size_t, c_uint64]),
    "tidesdb_txn_get_notrack": (
        c_int,
        [c_void_p, c_void_p, _buf, c_size_t, _out_buf, POINTER(c_size_t)],
    ),
    "tidesdb_txn_read_snapshot": (c_uint64, [c_void_p]),
    "tidesdb_txn_contains": (c_int, [c_void_p, c_void_p, _buf, c_size_t]),
    "tidesdb_txn_delete_range": (
        c_int,
        [c_void_p, c_void_p, _buf, c_size_t, _buf, c_size_t],
    ),
    "tidesdb_txn_delete_prefix": (c_int, [c_void_p, c_void_p, _buf, c_size_t]),
    "tidesdb_txn_delete": (c_int, [c_void_p, c_void_p, _buf, c_size_t]),
    "tidesdb_txn_single_delete": (c_int, [c_void_p, c_void_p, _buf, c_size_t]),
    "tidesdb_txn_commit": (c_int, [c_void_p]),
    "tidesdb_txn_rollback": (c_int, [c_void_p]),
    "tidesdb_txn_set_timeout": (c_int, [c_void_p, c_int64]),
    "tidesdb_txn_request_abort": (None, [c_void_p]),
    "tidesdb_txn_prepare": (c_int, [c_void_p, _buf, c_size_t]),
    "tidesdb_txn_commit_prepared": (c_int, [c_void_p]),
    "tidesdb_txn_rollback_prepared": (c_int, [c_void_p]),
    "tidesdb_recover_prepared": (c_int, [c_void_p, POINTER(CPreparedTxn), c_int, POINTER(c_int)]),
    "tidesdb_txn_state": (c_int, [c_void_p, POINTER(c_int)]),
    "tidesdb_txn_reset": (c_int, [c_void_p, c_int]),
    "tidesdb_txn_free": (None, [c_void_p]),
    "tidesdb_txn_savepoint": (c_int, [c_void_p, c_char_p]),
    "tidesdb_txn_rollback_to_savepoint": (c_int, [c_void_p, c_char_p]),
    "tidesdb_txn_release_savepoint": (c_int, [c_void_p, c_char_p]),
    "tidesdb_iter_new": (c_int, [c_void_p, c_void_p, _handle_out]),
    "tidesdb_iter_new_range": (
        c_int,
        [c_void_p, c_void_p, _buf, c_size_t, _buf, c_size_t, _handle_out],
    ),
    "tidesdb_iter_seek": (c_int, [c_void_p, _buf, c_size_t]),
    "tidesdb_iter_seek_for_prev": (c_int, [c_void_p, _buf, c_size_t]),
    "tidesdb_iter_seek_to_first": (c_int, [c_void_p]),
    "tidesdb_iter_seek_to_last": (c_int, [c_void_p]),
    "tidesdb_iter_next": (c_int, [c_void_p]),
    "tidesdb_iter_prev": (c_int, [c_void_p]),
    "tidesdb_iter_valid": (c_int, [c_void_p]),
    "tidesdb_iter_key": (c_int, [c_void_p, _out_buf, POINTER(c_size_t)]),
    "tidesdb_iter_value": (c_int, [c_void_p, _out_buf, POINTER(c_size_t)]),
    "tidesdb_iter_ttl": (c_int, [c_void_p, POINTER(c_time_t)]),
    "tidesdb_iter_key_value": (
        c_int,
        [c_void_p, _out_buf, POINTER(c_size_t), _out_buf, POINTER(c_size_t)],
    ),
    "tidesdb_iter_free": (None, [c_void_p]),
    "tidesdb_compact": (c_int, [c_void_p, c_void_p]),
    "tidesdb_compact_range": (
        c_int,
        [c_void_p, c_void_p, _buf, c_size_t, _buf, c_size_t],
    ),
    "tidesdb_flush_memtable": (c_int, [c_void_p]),
    "tidesdb_is_flushing": (c_int, [c_void_p]),
    "tidesdb_is_compacting": (c_int, [c_void_p]),
    "tidesdb_sync_wal": (c_int, [c_void_p]),
    "tidesdb_backup": (c_int, [c_void_p, c_char_p]),
    "tidesdb_checkpoint": (c_int, [c_void_p]),
    "tidesdb_get_cf_stats": (c_int, [c_void_p, POINTER(CCfStats)]),
    "tidesdb_cf_estimate_cardinality": (c_int, [c_void_p, POINTER(c_uint64)]),
    "tidesdb_get_db_stats": (c_int, [c_void_p, POINTER(CDbStats)]),
    "tidesdb_get_klog_encoding_stats": (
        c_int,
        [c_void_p, POINTER(CEncodingStats), c_size_t, POINTER(c_size_t)],
    ),
    "tidesdb_get_vlog_encoding_stats": (
        c_int,
        [c_void_p, POINTER(CEncodingStats), c_size_t, POINTER(c_size_t)],
    ),
    "tidesdb_get_cache_stats": (c_int, [c_void_p, POINTER(CCacheStats)]),
    "tidesdb_stall_reason_name": (c_char_p, [c_int]),
    "tidesdb_get_stall_stats": (c_int, [c_void_p, POINTER(CStallStats)]),
    "tidesdb_io_class_name": (c_char_p, [c_int]),
    "tidesdb_get_io_stats": (c_int, [c_void_p, POINTER(CIoStats)]),
    "tidesdb_range_stats": (
        c_int,
        [c_void_p, c_void_p, _buf, c_size_t, _buf, c_size_t, POINTER(CRangeStats)],
    ),
    "tidesdb_free": (None, [c_void_p]),
}


def _library_candidates() -> list[str]:
    """List the library paths to try, most specific first."""
    if sys.platform == "win32":
        names = ["libtidesdb.dll", "tidesdb.dll"]
    elif sys.platform == "darwin":
        names = ["libtidesdb.10.dylib", "libtidesdb.dylib"]
    else:
        names = ["libtidesdb.so.10", "libtidesdb.so"]

    search_paths = [
        "",
        "/usr/local/lib/",
        "/usr/lib/",
        "/opt/homebrew/lib/",
        "/mingw64/bin/",
        "/mingw64/lib/",
    ]
    return [path + name for path in search_paths for name in names]


def _load_library() -> ctypes.CDLL:
    """Load the TidesDB shared library and bind every public function."""
    explicit = os.environ.get(LIBRARY_ENV)
    lib: ctypes.CDLL | None = None
    if explicit:
        try:
            lib = ctypes.CDLL(explicit)
        except OSError as exc:
            raise RuntimeError(
                f"Could not load the TidesDB library named by {LIBRARY_ENV}={explicit}: {exc}"
            ) from exc
    else:
        for candidate in _library_candidates():
            try:
                lib = ctypes.CDLL(candidate)
                break
            except OSError:
                continue

    if lib is None:
        raise RuntimeError(
            f"Could not load the TidesDB {TIDESDB_VERSION} library. "
            "Install libtidesdb and make sure the loader can find it, or set "
            f"{LIBRARY_ENV} to its full path. "
            "On Linux: /usr/local/lib or set LD_LIBRARY_PATH. "
            "On macOS: /usr/local/lib or /opt/homebrew/lib or set DYLD_LIBRARY_PATH. "
            "On Windows: ensure libtidesdb.dll is in PATH or the current directory."
        )

    for name, (restype, argtypes) in PROTOTYPES.items():
        try:
            fn = getattr(lib, name)
        except AttributeError as exc:
            raise RuntimeError(
                f"The TidesDB library at {lib._name} does not export {name}. "
                f"This binding needs TidesDB {TIDESDB_VERSION} or a later 10.x release."
            ) from exc
        fn.restype = restype
        fn.argtypes = argtypes

    return lib


lib = _load_library()
