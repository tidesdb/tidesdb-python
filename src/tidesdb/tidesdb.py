"""
TidesDB Python Bindings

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
"""

from __future__ import annotations

import ctypes
import os
import threading
import weakref
from collections.abc import Callable
from collections.abc import Iterator as TypingIterator
from ctypes import POINTER, c_int, c_size_t, c_uint8, c_uint64, c_void_p
from dataclasses import dataclass, field
from enum import IntEnum
from typing import Any

from . import _ffi
from ._ffi import (
    TDB_ENCODING_PIPELINE_MAX,
    TDB_ERR_CONFLICT,
    TDB_ERR_INVALID_ARGS,
    TDB_ERR_INVALID_DB,
    TDB_ERR_LOCKED,
    TDB_ERR_NOT_FOUND,
    TDB_ERR_UNKNOWN,
    TDB_MAX_CF_NAME_LEN,
    TDB_MAX_ENCODING_CHAINS,
    TDB_MAX_LEVELS,
    TDB_SUCCESS,
    c_time_t,
)

_lib = _ffi.lib


class CompressionAlgorithm(IntEnum):
    """Compression algorithms, usable as stages of an encoding pipeline."""

    NO_COMPRESSION = 0
    SNAPPY_COMPRESSION = 1
    LZ4_COMPRESSION = 2
    ZSTD_COMPRESSION = 3
    LZ4_FAST_COMPRESSION = 4


class SyncMode(IntEnum):
    """Durability modes for the write-ahead log."""

    SYNC_NONE = 0
    SYNC_FULL = 1
    SYNC_INTERVAL = 2


class LogLevel(IntEnum):
    """Logging levels, from no logging up to errors only."""

    LOG_NONE = 0
    LOG_TRACE = 1
    LOG_INFO = 2
    LOG_WARN = 3
    LOG_ERROR = 4


class IsolationLevel(IntEnum):
    """Transaction isolation levels."""

    READ_UNCOMMITTED = 0
    READ_COMMITTED = 1
    REPEATABLE_READ = 2
    SNAPSHOT = 3
    SERIALIZABLE = 4


class TxnState(IntEnum):
    """Transaction lifecycle state, as reported by Transaction.state()."""

    ACTIVE = 0
    PREPARED = 1
    COMMITTED = 2
    ABORTED = 3


class StallReason(IntEnum):
    """Places a writer's own thread can be made to wait inside a write."""

    WAL_APPEND = 0
    ROTATE_LOCK = 1
    ROTATE_WORK = 2
    ADMISSION = 3
    MANIFEST_COMMIT = 4


class IoClass(IntEnum):
    """Kinds of file the engine writes."""

    SSTABLE = 0
    WAL = 1
    VLOG = 2


def strerror(code: int) -> str:
    """
    Describe a TidesDB result code.

    Args:
        code: TDB_SUCCESS or any TDB_ERR_* value

    Returns:
        The library's short description; an unrecognised code describes itself
        as unknown.
    """
    return _decode(_lib.tidesdb_strerror(code))


def _decode(raw: bytes | None) -> str:
    if raw is None:
        return ""
    return raw.decode("utf-8", errors="replace")


class TidesDBError(Exception):
    """Base exception for TidesDB errors."""

    def __init__(self, message: str, code: int = TDB_ERR_UNKNOWN):
        super().__init__(message)
        self.code = code

    @classmethod
    def from_code(cls, code: int, context: str = "") -> TidesDBError:
        """Create exception from error code."""
        msg = strerror(code)
        if context:
            msg = f"{context}: {msg} (code: {code})"
        else:
            msg = f"{msg} (code: {code})"
        return cls(msg, code)

    def is_not_found(self) -> bool:
        """True when the key or resource does not exist."""
        return self.code == TDB_ERR_NOT_FOUND

    def is_conflict(self) -> bool:
        """True when another transaction committed a conflicting write first."""
        return self.code == TDB_ERR_CONFLICT

    def is_locked(self) -> bool:
        """
        True for transient contention that should be retried.

        TDB_ERR_LOCKED never means absence or data loss. A commit or prepare
        that reports it has ended its transaction, so the whole transaction is
        what is retried.
        """
        return self.code == TDB_ERR_LOCKED


def _check(result: int, context: str) -> None:
    if result != TDB_SUCCESS:
        raise TidesDBError.from_code(result, context)


def _check_isolation(isolation: int, context: str) -> int:
    """Refuse a level outside IsolationLevel as an invalid argument.

    The library reports such a level as out of memory, so it is refused here
    before it gets there.
    """
    if isinstance(isolation, bool) or not isinstance(isolation, int):
        raise TidesDBError.from_code(TDB_ERR_INVALID_ARGS, context)
    if isolation not in IsolationLevel._value2member_map_:
        raise TidesDBError.from_code(TDB_ERR_INVALID_ARGS, context)
    return int(isolation)


def _as_bytes(data: bytes | bytearray | memoryview) -> bytes:
    """Accept any bytes-like object and return bytes."""
    if isinstance(data, bytes):
        return data
    return bytes(data)


def _take_buffer(ptr: Any, size: int) -> bytes:
    """Copy a buffer the library allocated for the caller, then free it."""
    if not ptr:
        return b""
    data = ctypes.string_at(ptr, size)
    _lib.tidesdb_free(ctypes.cast(ptr, c_void_p))
    return data


def _ttl_from_c(ttl: int) -> int | None:
    """Convert a C absolute expiry, where -1 means never, to an optional int."""
    return None if ttl < 0 else int(ttl)


def _encoding_id(value: int) -> int:
    """Map an encoding id to CompressionAlgorithm when it names one."""
    try:
        return CompressionAlgorithm(value)
    except ValueError:
        return int(value)


_C_DEFAULT_CONFIG = _lib.tidesdb_default_config()
_C_DEFAULT_CF_CONFIG = _lib.tidesdb_default_column_family_config()


@dataclass
class Config:
    """
    Database configuration.

    The memtable, write-ahead log, value log, block cache and worker pool are
    shared by every column family, so their settings live here. Defaults are
    read from the C library. A numeric field left at 0 is resolved to the
    library default at open for the thread counts, block_cache_size,
    max_open_sstables, value_separation_threshold, vlog_segment_size,
    memtable_write_buffer_size and the memtable skip list settings.
    """

    db_path: str
    num_flush_threads: int = _C_DEFAULT_CONFIG.num_flush_threads
    num_compaction_threads: int = _C_DEFAULT_CONFIG.num_compaction_threads
    log_level: LogLevel = LogLevel(_C_DEFAULT_CONFIG.log_level)
    block_cache_size: int = _C_DEFAULT_CONFIG.block_cache_size
    max_open_sstables: int = _C_DEFAULT_CONFIG.max_open_sstables
    log_to_file: bool = bool(_C_DEFAULT_CONFIG.log_to_file)
    log_truncation_at: int = _C_DEFAULT_CONFIG.log_truncation_at
    memtable_write_buffer_size: int = _C_DEFAULT_CONFIG.memtable_write_buffer_size
    memtable_skip_list_max_level: int = _C_DEFAULT_CONFIG.memtable_skip_list_max_level
    memtable_skip_list_probability: float = _C_DEFAULT_CONFIG.memtable_skip_list_probability
    memtable_sync_mode: SyncMode = SyncMode(_C_DEFAULT_CONFIG.memtable_sync_mode)
    memtable_sync_interval_us: int = _C_DEFAULT_CONFIG.memtable_sync_interval_us
    value_separation_threshold: int = _C_DEFAULT_CONFIG.value_separation_threshold
    vlog_segment_size: int = _C_DEFAULT_CONFIG.vlog_segment_size
    memtable_l0_queue_stall_threshold: int = _C_DEFAULT_CONFIG.memtable_l0_queue_stall_threshold
    memtable_idle_flush_seconds: int = _C_DEFAULT_CONFIG.memtable_idle_flush_seconds
    txn_timeout_seconds: int = _C_DEFAULT_CONFIG.txn_timeout_seconds

    def _to_c_struct(self, path_bytes: bytes) -> _ffi.CConfig:
        """Convert to C structure; path_bytes must outlive the struct's use."""
        return _ffi.CConfig(
            db_path=path_bytes,
            num_flush_threads=self.num_flush_threads,
            num_compaction_threads=self.num_compaction_threads,
            log_level=int(self.log_level),
            block_cache_size=self.block_cache_size,
            max_open_sstables=self.max_open_sstables,
            log_to_file=1 if self.log_to_file else 0,
            log_truncation_at=self.log_truncation_at,
            memtable_write_buffer_size=self.memtable_write_buffer_size,
            memtable_skip_list_max_level=self.memtable_skip_list_max_level,
            memtable_skip_list_probability=self.memtable_skip_list_probability,
            memtable_sync_mode=int(self.memtable_sync_mode),
            memtable_sync_interval_us=self.memtable_sync_interval_us,
            value_separation_threshold=self.value_separation_threshold,
            vlog_segment_size=self.vlog_segment_size,
            memtable_l0_queue_stall_threshold=self.memtable_l0_queue_stall_threshold,
            memtable_idle_flush_seconds=self.memtable_idle_flush_seconds,
            txn_timeout_seconds=self.txn_timeout_seconds,
        )


def _default_pipeline() -> list[int]:
    count = _C_DEFAULT_CF_CONFIG.encoding_count
    return [_encoding_id(i) for i in _C_DEFAULT_CF_CONFIG.encoding_pipeline[:count]]


@dataclass
class ColumnFamilyConfig:
    """
    Column family configuration.

    Defaults are read from the C library. Every field can be changed at runtime
    with ColumnFamily.update_runtime_config, since keys are always ordered
    byte-wise and sstables stay mergeable. Compression is an encoding pipeline
    of up to TDB_ENCODING_PIPELINE_MAX stages, applied in order to key-log
    nodes and separated values; an empty pipeline stores data verbatim.
    """

    level_size_ratio: int = _C_DEFAULT_CF_CONFIG.level_size_ratio
    min_levels: int = _C_DEFAULT_CF_CONFIG.min_levels
    dividing_level_offset: int = _C_DEFAULT_CF_CONFIG.dividing_level_offset
    keep_values_inline: bool = bool(_C_DEFAULT_CF_CONFIG.keep_values_inline)
    btree_klog_block_size: int = _C_DEFAULT_CF_CONFIG.btree_klog_block_size
    encoding_pipeline: list[int] = field(default_factory=_default_pipeline)
    enable_bloom_filter: bool = bool(_C_DEFAULT_CF_CONFIG.enable_bloom_filter)
    bloom_fpr: float = _C_DEFAULT_CF_CONFIG.bloom_fpr
    default_isolation_level: IsolationLevel = IsolationLevel(
        _C_DEFAULT_CF_CONFIG.default_isolation_level
    )
    l1_file_count_trigger: int = _C_DEFAULT_CF_CONFIG.l1_file_count_trigger
    tombstone_density_trigger: float = _C_DEFAULT_CF_CONFIG.tombstone_density_trigger
    tombstone_density_min_entries: int = _C_DEFAULT_CF_CONFIG.tombstone_density_min_entries

    @property
    def compression_algorithm(self) -> CompressionAlgorithm:
        """The first compression stage of the pipeline, NO_COMPRESSION if none."""
        for stage in self.encoding_pipeline:
            if stage in CompressionAlgorithm._value2member_map_ and stage != 0:
                return CompressionAlgorithm(stage)
        return CompressionAlgorithm.NO_COMPRESSION

    @compression_algorithm.setter
    def compression_algorithm(self, algorithm: CompressionAlgorithm) -> None:
        """Replace the pipeline with one stage; NO_COMPRESSION clears it."""
        if algorithm == CompressionAlgorithm.NO_COMPRESSION:
            self.encoding_pipeline = []
        else:
            self.encoding_pipeline = [CompressionAlgorithm(algorithm)]

    def _to_c_struct(self, name: str = "") -> _ffi.CColumnFamilyConfig:
        """Convert to C structure."""
        stages = [int(s) for s in self.encoding_pipeline if int(s) != 0]
        if len(stages) > TDB_ENCODING_PIPELINE_MAX:
            raise TidesDBError(
                f"encoding pipeline has {len(stages)} stages, "
                f"at most {TDB_ENCODING_PIPELINE_MAX} are allowed",
                TDB_ERR_INVALID_ARGS,
            )

        c_config = _ffi.CColumnFamilyConfig()
        c_config.name = name.encode("utf-8")[: TDB_MAX_CF_NAME_LEN - 1]
        c_config.level_size_ratio = self.level_size_ratio
        c_config.min_levels = self.min_levels
        c_config.dividing_level_offset = self.dividing_level_offset
        c_config.keep_values_inline = 1 if self.keep_values_inline else 0
        c_config.btree_klog_block_size = self.btree_klog_block_size
        for i, stage in enumerate(stages):
            c_config.encoding_pipeline[i] = stage
        c_config.encoding_count = len(stages)
        c_config.enable_bloom_filter = 1 if self.enable_bloom_filter else 0
        c_config.bloom_fpr = self.bloom_fpr
        c_config.default_isolation_level = int(self.default_isolation_level)
        c_config.l1_file_count_trigger = self.l1_file_count_trigger
        c_config.tombstone_density_trigger = self.tombstone_density_trigger
        c_config.tombstone_density_min_entries = self.tombstone_density_min_entries
        # the commit hook is runtime-only and installed with set_commit_hook
        c_config.commit_hook_fn = None
        c_config.commit_hook_ctx = None
        return c_config

    @classmethod
    def _from_c_struct(cls, c_config: _ffi.CColumnFamilyConfig) -> ColumnFamilyConfig:
        """Convert from C structure."""
        count = min(int(c_config.encoding_count), TDB_ENCODING_PIPELINE_MAX)
        return cls(
            level_size_ratio=c_config.level_size_ratio,
            min_levels=c_config.min_levels,
            dividing_level_offset=c_config.dividing_level_offset,
            keep_values_inline=bool(c_config.keep_values_inline),
            btree_klog_block_size=c_config.btree_klog_block_size,
            encoding_pipeline=[_encoding_id(i) for i in c_config.encoding_pipeline[:count]],
            enable_bloom_filter=bool(c_config.enable_bloom_filter),
            bloom_fpr=c_config.bloom_fpr,
            default_isolation_level=IsolationLevel(c_config.default_isolation_level),
            l1_file_count_trigger=c_config.l1_file_count_trigger,
            tombstone_density_trigger=c_config.tombstone_density_trigger,
            tombstone_density_min_entries=c_config.tombstone_density_min_entries,
        )


def default_config() -> Config:
    """Get the default database configuration from the C library, with an empty path."""
    return Config(db_path="")


def default_column_family_config() -> ColumnFamilyConfig:
    """Get the default column family configuration from the C library."""
    return ColumnFamilyConfig._from_c_struct(_lib.tidesdb_default_column_family_config())


def raise_open_file_limit(desired: int) -> int:
    """
    Raise this process's open-file ceiling toward ``desired`` descriptors so a
    database can keep more SSTables open.

    TidesDB reads the ceiling at open and lowers ``max_open_sstables`` to fit
    it, so call this BEFORE opening a database. This is an explicit, opt-in
    operator action; TidesDB never raises the limit itself. A failed or partial
    raise is non-fatal.

    Args:
        desired: Target descriptor count; <= 0 just reports the current ceiling.

    Returns:
        The open-file ceiling in effect after the attempt.
    """
    return int(_lib.tidesdb_raise_open_file_limit(desired))


def compression_available(algorithm: CompressionAlgorithm) -> bool:
    """
    Report whether a compression backend is compiled into this build of the
    TidesDB library.

    ``CompressionAlgorithm.NO_COMPRESSION`` is always available; the others
    depend on the build flags. Ask before choosing one for a column family's
    encoding pipeline, since a pipeline naming a missing codec is rejected.

    Args:
        algorithm: The compression algorithm to query.

    Returns:
        True if the algorithm can be used in this build, False otherwise.
    """
    return bool(_lib.tidesdb_compression_available(int(algorithm)))


def stall_reason_name(reason: StallReason) -> str:
    """Get the library's stable short name for a stall reason."""
    return _decode(_lib.tidesdb_stall_reason_name(int(reason)))


def io_class_name(io_class: IoClass) -> str:
    """Get the library's stable short name for an I/O class."""
    return _decode(_lib.tidesdb_io_class_name(int(io_class)))


@dataclass
class CfStats:
    """
    Statistics about a column family.

    The level lists hold num_levels entries, index 0 being L1. Memtable figures
    are database-level and live in DbStats.
    """

    name: str
    num_levels: int
    config: ColumnFamilyConfig
    level_sizes: list[int]
    level_num_sstables: list[int]
    level_key_counts: list[int]
    level_tombstone_counts: list[int]
    total_keys: int
    total_data_size: int
    avg_key_size: float
    avg_value_size: float
    read_amp: float
    btree_total_nodes: int
    btree_max_height: int
    btree_avg_height: float
    total_tombstones: int
    tombstone_ratio: float
    max_sst_density: float
    max_sst_density_level: int
    wal_bytes_written: int
    flush_bytes_written: int
    compaction_bytes_written: int
    compaction_bytes_read: int
    user_bytes_written: int
    compaction_count: int
    unflushed_key_count: int
    filter_resident_bytes: int

    @classmethod
    def _from_c_struct(cls, c: _ffi.CCfStats) -> CfStats:
        levels = max(0, min(int(c.num_levels), TDB_MAX_LEVELS))
        return cls(
            name=c.config.name.decode("utf-8", errors="replace"),
            num_levels=c.num_levels,
            config=ColumnFamilyConfig._from_c_struct(c.config),
            level_sizes=list(c.level_sizes[:levels]),
            level_num_sstables=list(c.level_num_sstables[:levels]),
            level_key_counts=list(c.level_key_counts[:levels]),
            level_tombstone_counts=list(c.level_tombstone_counts[:levels]),
            total_keys=c.total_keys,
            total_data_size=c.total_data_size,
            avg_key_size=c.avg_key_size,
            avg_value_size=c.avg_value_size,
            read_amp=c.read_amp,
            btree_total_nodes=c.btree_total_nodes,
            btree_max_height=c.btree_max_height,
            btree_avg_height=c.btree_avg_height,
            total_tombstones=c.total_tombstones,
            tombstone_ratio=c.tombstone_ratio,
            max_sst_density=c.max_sst_density,
            max_sst_density_level=c.max_sst_density_level,
            wal_bytes_written=c.wal_bytes_written,
            flush_bytes_written=c.flush_bytes_written,
            compaction_bytes_written=c.compaction_bytes_written,
            compaction_bytes_read=c.compaction_bytes_read,
            user_bytes_written=c.user_bytes_written,
            compaction_count=c.compaction_count,
            unflushed_key_count=c.unflushed_key_count,
            filter_resident_bytes=c.filter_resident_bytes,
        )


@dataclass
class CacheStats:
    """Statistics about the block cache."""

    enabled: bool
    total_entries: int
    total_bytes: int
    hits: int
    misses: int
    hit_rate: float
    num_partitions: int


@dataclass
class DbStats:
    """
    Database-level statistics.

    The memtable, the value log and the MVCC clock are shared by every column
    family, so their figures live here.
    """

    num_column_families: int
    immutable_memtable_count: int
    compaction_pending_count: int
    total_sstable_count: int
    total_data_size_bytes: int
    num_open_sstables: int
    global_seq: int
    min_snapshot_seq: int
    active_txn_count: int
    txn_memory_bytes: int
    txn_commits: int
    txn_conflicts: int
    memtable_bytes: int
    is_flushing: bool
    next_cf_index: int
    wal_generation: int
    flush_count: int
    compaction_count: int
    flush_bytes_written: int
    compaction_bytes_written: int
    compaction_bytes_read: int
    wal_bytes_written: int
    user_bytes_written: int
    vlog_file_size: int
    vlog_value_count: int
    vlog_used_bytes: int
    vlog_stored_bytes: int
    vlog_live_bytes: int
    vlog_segment_count: int
    vlog_bytes_written: int
    vlog_dead_bytes: int
    vlog_reclaim_calls: int
    vlog_reclaim_passes: int
    vlog_segments_retired: int
    vlog_segments_drainable: int
    writes_throttled: int
    writes_blocked: int
    write_stall_us: int
    write_stall_ceiling_hits: int

    @classmethod
    def _from_c_struct(cls, c: _ffi.CDbStats) -> DbStats:
        values = {f[0]: getattr(c, f[0]) for f in c._fields_}
        values["is_flushing"] = bool(values["is_flushing"])
        return cls(**values)


@dataclass
class StallStat:
    """How much waiting one stall reason accounted for since the database opened."""

    count: int
    total_us: int
    max_us: int


@dataclass
class StallStats:
    """Where writers have been made to wait, one StallStat per reason."""

    wal_append: StallStat
    rotate_lock: StallStat
    rotate_work: StallStat
    admission: StallStat
    manifest_commit: StallStat

    def items(self) -> list[tuple[str, StallStat]]:
        """Every reason with the library's stable short name."""
        return [
            (stall_reason_name(StallReason.WAL_APPEND), self.wal_append),
            (stall_reason_name(StallReason.ROTATE_LOCK), self.rotate_lock),
            (stall_reason_name(StallReason.ROTATE_WORK), self.rotate_work),
            (stall_reason_name(StallReason.ADMISSION), self.admission),
            (stall_reason_name(StallReason.MANIFEST_COMMIT), self.manifest_commit),
        ]


@dataclass
class IoStat:
    """What one class of file asked of the device since the database opened."""

    ops: int
    bytes: int
    total_us: int
    max_us: int


@dataclass
class IoStats:
    """Device writes attributed per class of file."""

    sstable: IoStat
    wal: IoStat
    vlog: IoStat

    def items(self) -> list[tuple[str, IoStat]]:
        """Every class with the library's stable short name."""
        return [
            (io_class_name(IoClass.SSTABLE), self.sstable),
            (io_class_name(IoClass.WAL), self.wal),
            (io_class_name(IoClass.VLOG), self.vlog),
        ]


@dataclass
class EncodingStats:
    """What one encoding chain achieved on the data it wrote."""

    ids: list[int]
    logical_bytes: int
    stored_bytes: int
    item_count: int

    def ratio(self) -> float:
        """logical_bytes over stored_bytes, or 0.0 when nothing is stored."""
        if self.stored_bytes == 0:
            return 0.0
        return self.logical_bytes / self.stored_bytes


@dataclass
class RangeStats:
    """What a query planner needs to know about a key range."""

    sstables_overlapping: int
    estimated_keys: int
    keys_exact: bool


@dataclass
class CommitOp:
    """
    A single operation from a committed transaction batch.

    key is the key, or the inclusive lower bound of a range or prefix delete.
    value is None for every kind of delete. range_end is the exclusive upper
    bound of a range or prefix delete, None otherwise. ttl is the absolute
    expiry in Unix seconds as the engine stored it, None when it never expires.
    """

    key: bytes
    value: bytes | None
    ttl: int | None
    is_delete: bool
    range_end: bytes | None = None


def _closed_error(what: str) -> TidesDBError:
    return TidesDBError(f"{what} is closed", TDB_ERR_INVALID_ARGS)


class Snapshot:
    """
    A named point in time that transactions can read at.

    A snapshot holds the reclamation floor at its own sequence for as long as
    it lives, which keeps the versions it resolves to from being compacted
    away. That is also its cost, the same as a long-running transaction's, so
    release it as soon as the point in time is no longer wanted. Every
    transaction begun at it must be closed before it is released.
    """

    def __init__(self, db: TidesDB, snapshot_ptr: c_void_p) -> None:
        self._db = db
        self._snapshot = snapshot_ptr
        self._closed = False
        self._transactions: weakref.WeakSet[Transaction] = weakref.WeakSet()
        db._register(self)

    @property
    def seq(self) -> int:
        """The sequence this snapshot reads at."""
        if self._closed:
            raise _closed_error("Snapshot")
        return int(_lib.tidesdb_snapshot_seq(self._snapshot))

    def release(self) -> None:
        """
        Release the snapshot and the reclamation floor it holds.

        Raises:
            TidesDBError: TDB_ERR_INVALID_ARGS if a transaction begun at this
                snapshot is still open.
        """
        if self._closed:
            return
        if any(not txn._closed for txn in list(self._transactions)):
            raise TidesDBError(
                "snapshot still has open transactions; close them first",
                TDB_ERR_INVALID_ARGS,
            )
        self._release()

    def _release(self) -> None:
        if not self._closed:
            self._closed = True
            _lib.tidesdb_snapshot_release(self._snapshot)

    def __enter__(self) -> Snapshot:
        return self

    def __exit__(self, exc_type: type | None, exc_val: Exception | None, exc_tb: object) -> None:
        self.release()

    def __del__(self) -> None:
        if _lib is None:
            return
        if not getattr(self, "_closed", True):
            self._release()


class Iterator:
    """
    Bidirectional cursor over a column family at its transaction's snapshot.

    Positioning calls leave the iterator invalid when they run off either end
    rather than raising; check valid(). Any call may raise TDB_ERR_LOCKED when
    a source it needed was busy. That is transient, the position did not move,
    and the call should be retried. At REPEATABLE_READ and SERIALIZABLE the
    range an iterator covered is recorded for conflict detection when it is
    closed, so close it before committing its transaction.
    """

    def __init__(self, txn: Transaction, iter_ptr: c_void_p) -> None:
        self._txn = txn
        self._iter = iter_ptr
        self._closed = False
        txn._db._register(self)

    def _handle(self) -> c_void_p:
        if self._closed:
            raise _closed_error("Iterator")
        return self._iter

    @staticmethod
    def _position(result: int, context: str) -> None:
        # NOT_FOUND only says nothing is there; the iterator is left invalid
        if result not in (TDB_SUCCESS, TDB_ERR_NOT_FOUND):
            raise TidesDBError.from_code(result, context)

    def seek_to_first(self) -> None:
        """Position iterator at the first key."""
        self._position(_lib.tidesdb_iter_seek_to_first(self._handle()), "failed to seek to first")

    def seek_to_last(self) -> None:
        """Position iterator at the last key."""
        self._position(_lib.tidesdb_iter_seek_to_last(self._handle()), "failed to seek to last")

    def seek(self, key: bytes) -> None:
        """Position iterator at the first key >= target key."""
        key = _as_bytes(key)
        self._position(_lib.tidesdb_iter_seek(self._handle(), key, len(key)), "failed to seek")

    def seek_for_prev(self, key: bytes) -> None:
        """Position iterator at the last key <= target key."""
        key = _as_bytes(key)
        self._position(
            _lib.tidesdb_iter_seek_for_prev(self._handle(), key, len(key)),
            "failed to seek for prev",
        )

    def valid(self) -> bool:
        """Check if iterator is positioned at a valid entry."""
        if self._closed:
            return False
        return bool(_lib.tidesdb_iter_valid(self._iter))

    def next(self) -> None:
        """Move iterator to the next entry."""
        self._position(_lib.tidesdb_iter_next(self._handle()), "failed to step forward")

    def prev(self) -> None:
        """Move iterator to the previous entry."""
        self._position(_lib.tidesdb_iter_prev(self._handle()), "failed to step backward")

    def key(self) -> bytes:
        """Get the current key."""
        key_ptr = POINTER(c_uint8)()
        key_size = c_size_t()
        result = _lib.tidesdb_iter_key(
            self._handle(), ctypes.byref(key_ptr), ctypes.byref(key_size)
        )
        _check(result, "failed to get key")
        return _take_buffer(key_ptr, key_size.value)

    def value(self) -> bytes:
        """Get the current value."""
        value_ptr = POINTER(c_uint8)()
        value_size = c_size_t()
        result = _lib.tidesdb_iter_value(
            self._handle(), ctypes.byref(value_ptr), ctypes.byref(value_size)
        )
        _check(result, "failed to get value")
        return _take_buffer(value_ptr, value_size.value)

    def key_value(self) -> tuple[bytes, bytes]:
        """Get the current key and value in a single call."""
        key_ptr = POINTER(c_uint8)()
        key_size = c_size_t()
        value_ptr = POINTER(c_uint8)()
        value_size = c_size_t()
        result = _lib.tidesdb_iter_key_value(
            self._handle(),
            ctypes.byref(key_ptr),
            ctypes.byref(key_size),
            ctypes.byref(value_ptr),
            ctypes.byref(value_size),
        )
        _check(result, "failed to get key-value")
        return (
            _take_buffer(key_ptr, key_size.value),
            _take_buffer(value_ptr, value_size.value),
        )

    def ttl(self) -> int | None:
        """
        Get the current entry's absolute expiry.

        Returns:
            Unix seconds at which the entry expires, or None if it never does.
        """
        ttl = c_time_t(-1)
        _check(_lib.tidesdb_iter_ttl(self._handle(), ctypes.byref(ttl)), "failed to get ttl")
        return _ttl_from_c(ttl.value)

    def close(self) -> None:
        """Free iterator resources."""
        if not self._closed and self._iter:
            self._closed = True
            _lib.tidesdb_iter_free(self._iter)

    def __enter__(self) -> Iterator:
        return self

    def __exit__(self, exc_type: type | None, exc_val: Exception | None, exc_tb: object) -> None:
        self.close()

    def __iter__(self) -> TypingIterator[tuple[bytes, bytes]]:
        return self

    def __next__(self) -> tuple[bytes, bytes]:
        if not self.valid():
            raise StopIteration
        kv = self.key_value()
        self.next()
        return kv

    def __del__(self) -> None:
        if _lib is None:
            return
        if not getattr(self, "_closed", True):
            self.close()


CommitHook = Callable[[list[CommitOp], int], Any]


class ColumnFamily:
    """Column family handle."""

    def __init__(self, db: TidesDB, cf_ptr: c_void_p, name: str) -> None:
        self._db = db
        self._cf = cf_ptr
        self.name = name

    def _handle(self) -> c_void_p:
        self._db._handle()
        return self._cf

    def compact(self) -> None:
        """
        Synchronously run one forced compaction pass, merging even when no
        trigger is due.

        Raises:
            TidesDBError: TDB_ERR_LOCKED without waiting if a compaction, a
                runtime config update or a rename already holds the family.
        """
        result = _lib.tidesdb_compact(self._db._handle(), self._handle())
        _check(result, "failed to compact column family")

    def compact_range(self, start_key: bytes | None, end_key: bytes | None) -> None:
        """
        Synchronously compact every SSTable whose key range overlaps
        [start_key, end_key).

        Output is merged toward the largest level affected. Pass None for an
        unbounded endpoint. Both endpoints None/empty is rejected with
        TDB_ERR_INVALID_ARGS - use compact() for full-CF compaction.

        Args:
            start_key: Inclusive lower bound, or None for unbounded.
            end_key: Exclusive upper bound, or None for unbounded.

        Raises:
            TidesDBError: TDB_ERR_INVALID_ARGS if both endpoints are unbounded,
                TDB_ERR_LOCKED if another compaction is running or the layout
                moved while planning, or other I/O errors from the merge.
        """
        start = _as_bytes(start_key) if start_key else None
        end = _as_bytes(end_key) if end_key else None
        result = _lib.tidesdb_compact_range(
            self._db._handle(),
            self._handle(),
            start,
            len(start) if start else 0,
            end,
            len(end) if end else 0,
        )
        _check(result, "failed to compact range")

    def is_compacting(self) -> bool:
        """
        Check if this column family is claimed by a compaction.

        The same claim is held during a runtime config update or a rename.
        """
        return bool(_lib.tidesdb_is_compacting(self._handle()))

    def update_runtime_config(
        self, config: ColumnFamilyConfig, persist_to_disk: bool = True
    ) -> None:
        """
        Apply a new configuration to this column family at runtime.

        Every field may change, since byte-wise key ordering keeps all sstables
        mergeable. The family's name is preserved. Start from
        get_stats().config to change one field and keep the rest.

        Args:
            config: New configuration settings
            persist_to_disk: If True, persist the configuration in the
                manifest; if False it lasts until the database is reopened

        Raises:
            TidesDBError: TDB_ERR_INVALID_ARGS if the config fails validation,
                TDB_ERR_LOCKED without waiting if the family is compacting or
                under another reconfiguration or rename.
        """
        c_config = config._to_c_struct(self.name)
        result = _lib.tidesdb_cf_update_runtime_config(
            self._db._handle(), self._handle(), ctypes.byref(c_config), 1 if persist_to_disk else 0
        )
        _check(result, "failed to update runtime config")

    def set_commit_hook(self, callback: CommitHook) -> None:
        """
        Set a commit hook (change data capture) callback for this column family.

        The callback fires synchronously on the committing thread after every
        commit, and every commit_prepared, that touches this column family. It
        receives the family's whole batch once the commit is logged, applied and
        visible. It is not a durability signal under SYNC_NONE or
        SYNC_INTERVAL.

        The callback signature is:
            callback(ops: list[CommitOp], commit_seq: int) -> int

        Return 0 (or None) from the callback on success. A non-zero return or
        an exception is logged by the engine as a failure but does not roll
        back the commit. Commits on different threads may run the hook
        concurrently. The hook belongs to the column family, not this handle,
        and stays installed until it is replaced, cleared or the database
        closes.

        Args:
            callback: Python callable with the signature above
        """

        def c_hook(ops_ptr: Any, num_ops: int, commit_seq: int, ctx_ptr: Any) -> int:
            try:
                ops = []
                for i in range(num_ops if ops_ptr else 0):
                    c_op = ops_ptr[i]
                    key = ctypes.string_at(c_op.key, c_op.key_size) if c_op.key else b""
                    raw = (
                        ctypes.string_at(c_op.value, c_op.value_size)
                        if c_op.value and c_op.value_size > 0
                        else b""
                    )
                    is_delete = bool(c_op.is_delete)
                    # a range or prefix delete carries its upper bound in the value
                    if is_delete:
                        value, range_end = None, (raw or None)
                    else:
                        value, range_end = raw, None
                    ops.append(
                        CommitOp(
                            key=key,
                            value=value,
                            ttl=_ttl_from_c(c_op.ttl),
                            is_delete=is_delete,
                            range_end=range_end,
                        )
                    )
                rc = callback(ops, commit_seq)
                return 0 if rc is None else int(rc)
            except Exception:
                return -1

        c_func = _ffi.COMMIT_HOOK_FUNC(c_hook)
        result = _lib.tidesdb_cf_set_commit_hook(self._db._handle(), self._handle(), c_func, None)
        _check(result, "failed to set commit hook")
        # a commit already inside the previous hook may still be running it, so
        # every installed callback is kept alive until the database closes
        self._db._keep_hook(c_func)

    def clear_commit_hook(self) -> None:
        """Disable the commit hook for this column family."""
        null_hook = _ffi.COMMIT_HOOK_FUNC()
        result = _lib.tidesdb_cf_set_commit_hook(
            self._db._handle(), self._handle(), null_hook, None
        )
        _check(result, "failed to clear commit hook")

    def get_stats(self) -> CfStats:
        """
        Get statistics for this column family.

        Raises:
            TidesDBError: TDB_ERR_LOCKED when descriptor pressure kept a level
                from being read; retry.
        """
        c_stats = _ffi.CCfStats()
        _check(
            _lib.tidesdb_get_cf_stats(self._handle(), ctypes.byref(c_stats)),
            "failed to get column family stats",
        )
        return CfStats._from_c_struct(c_stats)

    def estimate_cardinality(self) -> int:
        """Estimate the number of distinct keys in this column family."""
        estimate = c_uint64()
        _check(
            _lib.tidesdb_cf_estimate_cardinality(self._handle(), ctypes.byref(estimate)),
            "failed to estimate cardinality",
        )
        return int(estimate.value)

    def range_stats(self, key_a: bytes, key_b: bytes) -> RangeStats:
        """
        Describe the key range [key_a, key_b) for a query planner.

        Reports the sorted runs a scan of the range would merge and the live
        keys it holds. A range small enough to walk is counted exactly and
        reports keys_exact; a wider one is estimated from sstable metadata.

        Args:
            key_a: Inclusive range start
            key_b: Exclusive range end

        Raises:
            TidesDBError: TDB_ERR_LOCKED if the layout moved while it was read,
                which is worth retrying.
        """
        key_a = _as_bytes(key_a)
        key_b = _as_bytes(key_b)
        out = _ffi.CRangeStats()
        result = _lib.tidesdb_range_stats(
            self._db._handle(),
            self._handle(),
            key_a,
            len(key_a),
            key_b,
            len(key_b),
            ctypes.byref(out),
        )
        _check(result, "failed to get range stats")
        return RangeStats(
            sstables_overlapping=out.sstables_overlapping,
            estimated_keys=out.estimated_keys,
            keys_exact=bool(out.keys_exact),
        )


class Transaction:
    """
    Transaction for atomic operations.

    All reads and writes go through a transaction. Writes are buffered until
    commit(); closing an uncommitted transaction rolls it back. A transaction
    is used by one thread at a time; request_abort() is the one call another
    thread may make on it.

    Any read may raise TDB_ERR_LOCKED, which is transient contention and never
    absence; retry the call. A commit or prepare that raises TDB_ERR_LOCKED,
    held behind a backup, has already aborted the transaction, so the whole
    transaction is what is retried.
    """

    def __init__(self, db: TidesDB, txn_ptr: c_void_p, snapshot: Snapshot | None = None) -> None:
        self._db = db
        self._txn = txn_ptr
        self._snapshot = snapshot
        self._closed = False
        self._lock = threading.Lock()
        db._register(self)
        if snapshot is not None:
            snapshot._transactions.add(self)

    def _handle(self) -> c_void_p:
        if self._closed:
            raise _closed_error("Transaction")
        return self._txn

    def _cf(self, cf: ColumnFamily) -> c_void_p:
        if cf._db is not self._db:
            raise TidesDBError(
                "column family belongs to a different database", TDB_ERR_INVALID_ARGS
            )
        return cf._handle()

    def put(self, cf: ColumnFamily, key: bytes, value: bytes, ttl: int = 0) -> None:
        """
        Put a key-value pair in the transaction.

        Args:
            cf: Column family handle
            key: Key as bytes, must not be empty
            value: Value as bytes; may be empty, which stores the key present
                with an empty value
            ttl: Lifetime in seconds from now; 0 or negative never expires. The
                engine converts it to an absolute deadline when the write is
                buffered.
        """
        key = _as_bytes(key)
        value = _as_bytes(value)
        result = _lib.tidesdb_txn_put(
            self._handle(), self._cf(cf), key, len(key), value, len(value), ttl
        )
        _check(result, "failed to put key-value pair")

    def _get_with(self, fn: Any, cf: ColumnFamily, key: bytes, context: str) -> bytes:
        key = _as_bytes(key)
        value_ptr = POINTER(c_uint8)()
        value_size = c_size_t()
        result = fn(
            self._handle(),
            self._cf(cf),
            key,
            len(key),
            ctypes.byref(value_ptr),
            ctypes.byref(value_size),
        )
        _check(result, context)
        return _take_buffer(value_ptr, value_size.value)

    def get(self, cf: ColumnFamily, key: bytes) -> bytes:
        """
        Get a value, recording the read for conflict detection.

        Args:
            cf: Column family handle
            key: Key as bytes

        Returns:
            Value as bytes

        Raises:
            TidesDBError: TDB_ERR_NOT_FOUND if the key is absent, deleted or
                expired; TDB_ERR_LOCKED on transient contention (retry).
        """
        return self._get_with(_lib.tidesdb_txn_get, cf, key, "failed to get value")

    def get_notrack(self, cf: ColumnFamily, key: bytes) -> bytes:
        """
        Get a value without recording the read for conflict detection.

        Meant for existence probes such as uniqueness checks that should not
        add to the transaction's read set.

        Raises:
            TidesDBError: TDB_ERR_NOT_FOUND if the key is absent.
        """
        return self._get_with(_lib.tidesdb_txn_get_notrack, cf, key, "failed to get value")

    def contains(self, cf: ColumnFamily, key: bytes) -> bool:
        """Check whether a key exists, without recording the read."""
        key = _as_bytes(key)
        result = _lib.tidesdb_txn_contains(self._handle(), self._cf(cf), key, len(key))
        if result == TDB_SUCCESS:
            return True
        if result == TDB_ERR_NOT_FOUND:
            return False
        raise TidesDBError.from_code(result, "failed to check key")

    def get_ttl(self, cf: ColumnFamily, key: bytes) -> int | None:
        """
        Get the visible key's absolute expiry, recording the read.

        Returns:
            Unix seconds at which the key expires, or None if it never does.

        Raises:
            TidesDBError: TDB_ERR_NOT_FOUND if the key is absent, deleted or
                expired.
        """
        key = _as_bytes(key)
        ttl = c_time_t(-1)
        result = _lib.tidesdb_txn_get_ttl(
            self._handle(), self._cf(cf), key, len(key), ctypes.byref(ttl)
        )
        _check(result, "failed to get ttl")
        return _ttl_from_c(ttl.value)

    def get_latest(self, cf: ColumnFamily, key: bytes) -> tuple[bytes | None, int]:
        """
        Read the newest committed version of a key instead of the snapshot's.

        For a caller that holds its own lock on the key, such as a SQL layer
        doing a locking read. The transaction's own write is returned as in
        get(). Below SNAPSHOT isolation this is get() with a sequence of 0.

        Args:
            cf: Column family handle
            key: Key as bytes, must not be empty

        Returns:
            (value, seq) where value is None when the key is absent, and seq is
            the sequence to pass to set_write_base().
        """
        key = _as_bytes(key)
        value_ptr = POINTER(c_uint8)()
        value_size = c_size_t()
        seq = c_uint64(0)
        result = _lib.tidesdb_txn_get_latest(
            self._handle(),
            self._cf(cf),
            key,
            len(key),
            ctypes.byref(value_ptr),
            ctypes.byref(value_size),
            ctypes.byref(seq),
        )
        if result == TDB_SUCCESS:
            return _take_buffer(value_ptr, value_size.value), int(seq.value)
        if result == TDB_ERR_NOT_FOUND:
            return None, int(seq.value)
        raise TidesDBError.from_code(result, "failed to get latest value")

    def set_write_base(self, cf: ColumnFamily, key: bytes, base: int) -> None:
        """
        Check the write of a key at commit against versions committed after
        base instead of after the snapshot.

        Use it after writing a key read with get_latest(). It is also valid for
        a key every writer commits together with such a key, such as a row's
        index entries. The lowest base for a key is kept, it is capped at the
        first get_latest() of the key, and a rollback to a savepoint drops the
        bases noted after it. Below SNAPSHOT isolation this does nothing.

        Args:
            cf: Column family handle
            key: Key as bytes, must not be empty
            base: The sequence returned by get_latest()

        Raises:
            TidesDBError: TDB_ERR_INVALID_ARGS for a base above what has
                committed. TDB_ERR_MEMORY aborts the transaction.
        """
        key = _as_bytes(key)
        result = _lib.tidesdb_txn_set_write_base(self._handle(), self._cf(cf), key, len(key), base)
        _check(result, "failed to set write base")

    def delete(self, cf: ColumnFamily, key: bytes) -> None:
        """
        Delete a key-value pair in the transaction.

        Args:
            cf: Column family handle
            key: Key as bytes
        """
        key = _as_bytes(key)
        result = _lib.tidesdb_txn_delete(self._handle(), self._cf(cf), key, len(key))
        _check(result, "failed to delete key")

    def single_delete(self, cf: ColumnFamily, key: bytes) -> None:
        """
        Write a tombstone carrying a caller-provided promise that the key has been
        put at most once since its previous single-delete (or since the start of
        history). This lets compaction drop the put and the tombstone together.
        Read semantics match delete().

        The engine does not verify the promise at runtime; violating it can leave
        older puts visible and is a bug in the caller. Use only for insert-once-
        then-delete patterns. When in doubt, prefer delete().

        Args:
            cf: Column family handle
            key: Key as bytes
        """
        key = _as_bytes(key)
        result = _lib.tidesdb_txn_single_delete(self._handle(), self._cf(cf), key, len(key))
        _check(result, "failed to single-delete key")

    def delete_range(self, cf: ColumnFamily, lo: bytes, hi: bytes | None = None) -> None:
        """
        Delete every key in [lo, hi), or from lo to the end when hi is None.

        It costs one entry however many keys it covers, and it covers keys
        written before it, not merely the keys present when it is called. A
        newer write inside the range survives it. Each bound is at most
        TDB_MAX_RANGE_BOUND_SIZE bytes.

        Args:
            cf: Column family handle
            lo: Inclusive lower bound, must not be empty
            hi: Exclusive upper bound, or None for no upper bound

        Raises:
            TidesDBError: TDB_ERR_INVALID_ARGS on an empty bound or one past
                TDB_MAX_RANGE_BOUND_SIZE.
        """
        lo = _as_bytes(lo)
        if hi is not None and len(hi) == 0:
            # the C library reads an empty upper bound as no upper bound, which
            # would turn an empty interval into a delete of everything from lo on
            raise TidesDBError(
                "range delete upper bound must not be empty; use None for no upper bound",
                TDB_ERR_INVALID_ARGS,
            )
        hi_bytes = _as_bytes(hi) if hi is not None else None
        result = _lib.tidesdb_txn_delete_range(
            self._handle(),
            self._cf(cf),
            lo,
            len(lo),
            hi_bytes,
            len(hi_bytes) if hi_bytes is not None else 0,
        )
        _check(result, "failed to delete range")

    def delete_prefix(self, cf: ColumnFamily, prefix: bytes) -> None:
        """
        Delete every key that begins with prefix.

        Like delete_range(), this is one entry however many keys it covers. The
        prefix must not be empty and is at most TDB_MAX_RANGE_BOUND_SIZE bytes.
        """
        prefix = _as_bytes(prefix)
        result = _lib.tidesdb_txn_delete_prefix(self._handle(), self._cf(cf), prefix, len(prefix))
        _check(result, "failed to delete prefix")

    def commit(self) -> None:
        """
        Commit the transaction.

        Raises:
            TidesDBError: TDB_ERR_CONFLICT when another transaction committed a
                conflicting write first; TDB_ERR_LOCKED when a backup held the
                commit past its wait bound. Both have aborted the transaction,
                so retry the whole transaction. TDB_ERR_TXN_EXPIRED after a
                timeout, TDB_ERR_TXN_ABORTED after request_abort().
        """
        _check(_lib.tidesdb_txn_commit(self._handle()), "failed to commit transaction")

    def rollback(self) -> None:
        """Discard the transaction's buffered writes without committing."""
        _check(_lib.tidesdb_txn_rollback(self._handle()), "failed to rollback transaction")

    def reset(self, isolation: IsolationLevel = IsolationLevel.READ_COMMITTED) -> None:
        """
        Reset the transaction for reuse at a new isolation level.

        Discards the transaction's buffered state, committed or not, begins it
        again at a fresh snapshot and detaches every iterator still open under
        it.

        Args:
            isolation: New isolation level for the reset transaction
        """
        level = _check_isolation(isolation, "failed to reset transaction")
        result = _lib.tidesdb_txn_reset(self._handle(), level)
        _check(result, "failed to reset transaction")

    def set_timeout(self, seconds: int) -> None:
        """
        Bound how long this transaction may stay active.

        Overrides Config.txn_timeout_seconds for this transaction. The deadline
        is measured from this call, so calling it again extends it. The
        transaction is not aborted in the background: its next operation
        notices, aborts it and raises TDB_ERR_TXN_EXPIRED.

        Args:
            seconds: Seconds from now at which it expires, or <= 0 to clear
                any timeout
        """
        result = _lib.tidesdb_txn_set_timeout(self._handle(), seconds)
        _check(result, "failed to set transaction timeout")

    def request_abort(self) -> None:
        """
        Abort this transaction from another thread.

        Only sets a flag. The owning thread's next operation on the transaction,
        its commit included, aborts it and raises TDB_ERR_TXN_ABORTED. A
        transaction that has already prepared is not affected, and aborting a
        resolved transaction does nothing. This is the one call that may be
        made from a thread other than the transaction's owner.
        """
        with self._lock:
            if not self._closed:
                _lib.tidesdb_txn_request_abort(self._txn)

    def read_snapshot(self) -> int:
        """
        Get the sequence ceiling this transaction's reads filter at.

        That is 2**64 - 1 for READ_UNCOMMITTED, the current sequence for
        READ_COMMITTED, and the sequence frozen at begin for REPEATABLE_READ and
        stronger.
        """
        return int(_lib.tidesdb_txn_read_snapshot(self._handle()))

    def state(self) -> TxnState:
        """Get the transaction's lifecycle state."""
        out = c_int(0)
        _check(_lib.tidesdb_txn_state(self._handle(), ctypes.byref(out)), "failed to get state")
        return TxnState(out.value)

    def prepare(self, xid: bytes) -> None:
        """
        Two-phase commit phase one.

        Runs the commit's conflict checks and durably logs the write batch
        under xid, leaving the writes invisible until commit_prepared() or
        rollback_prepared().

        Args:
            xid: Transaction id to record durably, must not be empty

        Raises:
            TidesDBError: TDB_ERR_CONFLICT, or TDB_ERR_LOCKED when a backup held
                the prepare past its wait bound; both have aborted the
                transaction.
        """
        xid = _as_bytes(xid)
        _check(
            _lib.tidesdb_txn_prepare(self._handle(), xid, len(xid)),
            "failed to prepare transaction",
        )

    def commit_prepared(self) -> None:
        """
        Two-phase commit phase two, deciding to commit.

        Raises:
            TidesDBError: TDB_ERR_INVALID_ARGS if the transaction is not
                prepared. TDB_ERR_LOCKED or a transient I/O failure leave it
                prepared, so the call can be retried.
        """
        _check(
            _lib.tidesdb_txn_commit_prepared(self._handle()),
            "failed to commit prepared transaction",
        )

    def rollback_prepared(self) -> None:
        """
        Two-phase commit phase two, deciding to roll back.

        Raises:
            TidesDBError: TDB_ERR_INVALID_ARGS if the transaction is not
                prepared. A transient I/O failure leaves it prepared.
        """
        _check(
            _lib.tidesdb_txn_rollback_prepared(self._handle()),
            "failed to rollback prepared transaction",
        )

    def savepoint(self, name: str) -> None:
        """Create a savepoint within the transaction."""
        result = _lib.tidesdb_txn_savepoint(self._handle(), name.encode("utf-8"))
        _check(result, "failed to create savepoint")

    def rollback_to_savepoint(self, name: str) -> None:
        """Rollback the transaction to a savepoint, keeping the savepoint itself."""
        result = _lib.tidesdb_txn_rollback_to_savepoint(self._handle(), name.encode("utf-8"))
        _check(result, "failed to rollback to savepoint")

    def release_savepoint(self, name: str) -> None:
        """Release a savepoint without rolling back."""
        result = _lib.tidesdb_txn_release_savepoint(self._handle(), name.encode("utf-8"))
        _check(result, "failed to release savepoint")

    def new_iterator(self, cf: ColumnFamily) -> Iterator:
        """
        Create a new iterator for the column family within this transaction.

        Args:
            cf: Column family handle

        Returns:
            Iterator instance
        """
        iter_ptr = c_void_p()
        result = _lib.tidesdb_iter_new(self._handle(), self._cf(cf), ctypes.byref(iter_ptr))
        _check(result, "failed to create iterator")
        return Iterator(self, iter_ptr)

    def new_range_iterator(self, cf: ColumnFamily, lower: bytes, upper: bytes) -> Iterator:
        """
        Create an iterator that only opens the sstables overlapping [lower, upper].

        Much cheaper than new_iterator() for a narrow scan of a large family.
        The range is a promise, not a fence: results are only defined inside
        it, and seeking or stepping outside it may report a key that exists as
        absent. Seek inside the range and stop at the bound yourself.

        Args:
            cf: Column family handle
            lower: Inclusive range start
            upper: Range end, inclusive for choosing sstables

        Returns:
            Iterator instance
        """
        lower = _as_bytes(lower)
        upper = _as_bytes(upper)
        iter_ptr = c_void_p()
        result = _lib.tidesdb_iter_new_range(
            self._handle(),
            self._cf(cf),
            lower,
            len(lower),
            upper,
            len(upper),
            ctypes.byref(iter_ptr),
        )
        _check(result, "failed to create range iterator")
        return Iterator(self, iter_ptr)

    def close(self) -> None:
        """
        Free transaction resources.

        An open transaction is rolled back. A prepared one is left in doubt on
        disk, to be resolved through TidesDB.recover_prepared() after the next
        open. Iterators still open under it are detached.
        """
        with self._lock:
            if not self._closed and self._txn:
                self._closed = True
                _lib.tidesdb_txn_free(self._txn)

    def __enter__(self) -> Transaction:
        return self

    def __exit__(self, exc_type: type | None, exc_val: Exception | None, exc_tb: object) -> None:
        self.close()

    def __del__(self) -> None:
        if _lib is None:
            return
        if not getattr(self, "_closed", True):
            self.close()


@dataclass
class PreparedTransaction:
    """A transaction durably prepared before the last shutdown and never resolved."""

    xid: bytes
    txn: Transaction


class TidesDB:
    """
    TidesDB database instance.

    A database directory can be open in only one handle at a time; a second
    open, from this process or another, raises TDB_ERR_LOCKED. TidesDB refuses
    to open as root on POSIX systems (TDB_ERR_ROOT_EXECUTION). Closing the
    database first closes every iterator, transaction and snapshot still open
    on it.
    """

    def __init__(self, config: Config) -> None:
        """
        Open a TidesDB database.

        Args:
            config: Database configuration

        Raises:
            TidesDBError: TDB_ERR_LOCKED if another handle holds the directory,
                TDB_ERR_ROOT_EXECUTION when running as root, TDB_ERR_IO or
                TDB_ERR_CORRUPTION if the database could not be opened.
        """
        self._db: c_void_p | None = None
        self._closed = True
        self._lock = threading.Lock()
        self._iterators: weakref.WeakSet[Iterator] = weakref.WeakSet()
        self._transactions: weakref.WeakSet[Transaction] = weakref.WeakSet()
        self._snapshots: weakref.WeakSet[Snapshot] = weakref.WeakSet()
        self._hooks: list[Any] = []

        os.makedirs(config.db_path, exist_ok=True)
        abs_path = os.path.abspath(config.db_path)
        self._path_bytes = abs_path.encode("utf-8")

        c_config = config._to_c_struct(self._path_bytes)
        db_ptr = c_void_p()
        result = _lib.tidesdb_open(ctypes.byref(c_config), ctypes.byref(db_ptr))
        _check(result, "failed to open database")

        self._db = db_ptr
        self._closed = False

    @classmethod
    def open(cls, path: str, **options: Any) -> TidesDB:
        """
        Convenience method to open a database with individual parameters.

        Args:
            path: Path to the database directory
            **options: Any Config field, such as num_flush_threads, log_level,
                memtable_sync_mode or txn_timeout_seconds; the rest take the
                library defaults

        Returns:
            TidesDB instance
        """
        return cls(Config(db_path=path, **options))

    def _handle(self) -> c_void_p:
        if self._closed or self._db is None:
            raise TidesDBError("Database is closed", TDB_ERR_INVALID_DB)
        return self._db

    def _register(self, child: Iterator | Transaction | Snapshot) -> None:
        with self._lock:
            if isinstance(child, Iterator):
                self._iterators.add(child)
            elif isinstance(child, Transaction):
                self._transactions.add(child)
            else:
                self._snapshots.add(child)

    def _keep_hook(self, hook: Any) -> None:
        with self._lock:
            self._hooks.append(hook)

    def close(self) -> None:
        """
        Close the database.

        Flushes the memtable and stops the workers. Every iterator, transaction
        and snapshot still open on this database is closed first, in that
        order; a prepared transaction closed this way stays in doubt on disk.
        """
        if _lib is None:
            return
        if self._closed or not self._db:
            return
        with self._lock:
            iterators = list(self._iterators)
            transactions = list(self._transactions)
            snapshots = list(self._snapshots)
        for it in iterators:
            it.close()
        for txn in transactions:
            txn.close()
        for snap in snapshots:
            snap._release()

        db_ptr = self._db
        self._db = None
        self._closed = True
        result = _lib.tidesdb_close(db_ptr)
        self._hooks.clear()
        _check(result, "failed to close database")

    def create_column_family(self, name: str, config: ColumnFamilyConfig | None = None) -> None:
        """
        Create a new column family.

        Args:
            name: Name of the column family, shorter than TDB_MAX_CF_NAME_LEN bytes
            config: Configuration for the column family, or None for defaults

        Raises:
            TidesDBError: TDB_ERR_EXISTS if the name is taken,
                TDB_ERR_INVALID_ARGS if the config fails validation.
        """
        if config is None:
            config = default_column_family_config()
        c_config = config._to_c_struct(name)
        result = _lib.tidesdb_create_column_family(
            self._handle(), name.encode("utf-8"), ctypes.byref(c_config)
        )
        _check(result, "failed to create column family")

    def drop_column_family(self, name: str) -> None:
        """
        Drop a column family and all its data.

        This cannot be undone, and every ColumnFamily handle for the family is
        invalid afterwards.

        Args:
            name: Name of the column family
        """
        result = _lib.tidesdb_drop_column_family(self._handle(), name.encode("utf-8"))
        _check(result, "failed to drop column family")

    def rename_column_family(self, old_name: str, new_name: str) -> None:
        """
        Atomically rename a column family.

        Existing handles keep referring to the family; their name attribute
        keeps the name they were looked up by.

        Raises:
            TidesDBError: TDB_ERR_NOT_FOUND, TDB_ERR_EXISTS, or TDB_ERR_LOCKED if
                the family stayed under compaction for the whole quiesce window.
        """
        result = _lib.tidesdb_rename_column_family(
            self._handle(), old_name.encode("utf-8"), new_name.encode("utf-8")
        )
        _check(result, "failed to rename column family")

    def clone_column_family(self, source_name: str, dest_name: str) -> None:
        """
        Create a point-in-time copy of a column family under a new name.

        The memtable is flushed first, so the copy carries everything written
        before the call. Later writes to the source do not appear in it, and a
        commit hook on the source is not copied.

        Raises:
            TidesDBError: TDB_ERR_NOT_FOUND, TDB_ERR_EXISTS, or TDB_ERR_LOCKED if
                the source stayed under compaction for the whole quiesce window.
        """
        result = _lib.tidesdb_clone_column_family(
            self._handle(), source_name.encode("utf-8"), dest_name.encode("utf-8")
        )
        _check(result, "failed to clone column family")

    def get_column_family(self, name: str) -> ColumnFamily:
        """
        Get a column family handle.

        Raises:
            TidesDBError: TDB_ERR_NOT_FOUND if no family has that name.
        """
        cf_ptr = _lib.tidesdb_get_column_family(self._handle(), name.encode("utf-8"))
        if not cf_ptr:
            raise TidesDBError(f"Column family not found: {name}", TDB_ERR_NOT_FOUND)
        return ColumnFamily(self, c_void_p(cf_ptr), name)

    def list_column_families(self) -> list[str]:
        """List the names of every column family."""
        names_ptr = POINTER(c_void_p)()
        count = c_int()
        result = _lib.tidesdb_list_column_families(
            self._handle(), ctypes.byref(names_ptr), ctypes.byref(count)
        )
        _check(result, "failed to list column families")

        names = []
        if names_ptr:
            # the array and each name are allocated by the library and released
            # through tidesdb_free
            for i in range(count.value):
                str_ptr = names_ptr[i]
                if str_ptr:
                    names.append(_decode(ctypes.string_at(str_ptr)))
                    _lib.tidesdb_free(str_ptr)
            _lib.tidesdb_free(ctypes.cast(names_ptr, c_void_p))
        return names

    def begin_txn(self) -> Transaction:
        """Begin a new transaction at the default isolation level, READ_COMMITTED."""
        txn_ptr = c_void_p()
        _check(
            _lib.tidesdb_txn_begin(self._handle(), ctypes.byref(txn_ptr)),
            "failed to begin transaction",
        )
        return Transaction(self, txn_ptr)

    def begin_txn_with_isolation(self, isolation: IsolationLevel) -> Transaction:
        """Begin a new transaction at the specified isolation level."""
        level = _check_isolation(isolation, "failed to begin transaction with isolation")
        txn_ptr = c_void_p()
        result = _lib.tidesdb_txn_begin_with_isolation(self._handle(), level, ctypes.byref(txn_ptr))
        _check(result, "failed to begin transaction with isolation")
        return Transaction(self, txn_ptr)

    def begin_txn_cf(self, cf: ColumnFamily) -> Transaction:
        """Begin a new transaction at the column family's default_isolation_level."""
        if cf._db is not self:
            raise TidesDBError(
                "column family belongs to a different database", TDB_ERR_INVALID_ARGS
            )
        txn_ptr = c_void_p()
        result = _lib.tidesdb_txn_begin_cf(self._handle(), cf._handle(), ctypes.byref(txn_ptr))
        _check(result, "failed to begin transaction")
        return Transaction(self, txn_ptr)

    def snapshot(self) -> Snapshot:
        """
        Name the database as it stands now so it can be read again later.

        Returns:
            Snapshot to pass to begin_txn_at_snapshot()
        """
        snap_ptr = c_void_p()
        _check(
            _lib.tidesdb_snapshot_create(self._handle(), ctypes.byref(snap_ptr)),
            "failed to create snapshot",
        )
        return Snapshot(self, snap_ptr)

    def begin_txn_at_snapshot(self, snapshot: Snapshot) -> Transaction:
        """
        Begin a transaction whose reads resolve as of a snapshot.

        The transaction keeps the snapshot alive; the snapshot cannot be
        released while the transaction is open.
        """
        if snapshot._db is not self or snapshot._closed:
            raise TidesDBError("snapshot is released or foreign", TDB_ERR_INVALID_ARGS)
        txn_ptr = c_void_p()
        result = _lib.tidesdb_txn_begin_at_snapshot(
            self._handle(), snapshot._snapshot, ctypes.byref(txn_ptr)
        )
        _check(result, "failed to begin transaction at snapshot")
        return Transaction(self, txn_ptr, snapshot)

    def begin_txn_at_seq(self, seq: int) -> Transaction:
        """
        Begin a transaction reading as of an explicit sequence.

        A sequence stays readable only while an open transaction or a Snapshot
        holds the reclamation floor under it.

        Raises:
            TidesDBError: TDB_ERR_TOO_OLD once a collection has run below seq.
        """
        txn_ptr = c_void_p()
        result = _lib.tidesdb_txn_begin_at_seq(self._handle(), seq, ctypes.byref(txn_ptr))
        _check(result, "failed to begin transaction at sequence")
        return Transaction(self, txn_ptr)

    def oldest_readable_seq(self) -> int:
        """The oldest sequence begin_txn_at_seq() still accepts; it only rises."""
        return int(_lib.tidesdb_oldest_readable_seq(self._handle()))

    def recover_prepared(self) -> list[PreparedTransaction]:
        """
        List the transactions prepared before the last shutdown and never resolved.

        Each entry's transaction is in the PREPARED state; resolve it with
        commit_prepared() or rollback_prepared(). The set is fixed when the
        database opens, so calling this again before a reopen lists the same
        transactions, including ones already resolved. Resolve each entry once.
        """
        db = self._handle()
        count = c_int(0)
        _check(
            _lib.tidesdb_recover_prepared(db, None, 0, ctypes.byref(count)),
            "failed to count prepared transactions",
        )
        if count.value == 0:
            return []

        entries = (_ffi.CPreparedTxn * count.value)()
        _check(
            _lib.tidesdb_recover_prepared(db, entries, count.value, ctypes.byref(count)),
            "failed to recover prepared transactions",
        )
        recovered = []
        for entry in entries[: count.value]:
            xid = ctypes.string_at(entry.xid, entry.xid_size) if entry.xid else b""
            recovered.append(
                PreparedTransaction(xid=xid, txn=Transaction(self, c_void_p(entry.txn)))
            )
        return recovered

    def flush_memtable(self) -> None:
        """
        Rotate and flush the shared memtable to sstables.

        Raises:
            TidesDBError: TDB_ERR_LOCKED if the flush queue had not drained when
                the bounded wait expired; the flush itself carries on.
        """
        _check(_lib.tidesdb_flush_memtable(self._handle()), "failed to flush memtable")

    def is_flushing(self) -> bool:
        """Check whether an immutable memtable is queued or flushing."""
        return bool(_lib.tidesdb_is_flushing(self._handle()))

    def sync_wal(self) -> None:
        """
        Force an fsync of the write-ahead log.

        For explicit durability control under SYNC_NONE or SYNC_INTERVAL.
        """
        _check(_lib.tidesdb_sync_wal(self._handle()), "failed to sync WAL")

    def checkpoint(self) -> None:
        """
        Establish a durability barrier in the live database.

        Flushes the memtable to L1, then forces the value log, the write-ahead
        log and the manifest to disk regardless of the configured sync mode. It
        writes no copy anywhere; use backup() for that.

        Raises:
            TidesDBError: TDB_ERR_LOCKED if the flush could not drain the queue.
        """
        _check(_lib.tidesdb_checkpoint(self._handle()), "failed to checkpoint")

    def backup(self, backup_dir: str) -> None:
        """
        Write a consistent, directly openable copy of the database.

        The backup cuts between complete transactions, so it briefly holds
        commits. A commit or prepare held past the wait bound raises
        TDB_ERR_LOCKED and has aborted its transaction; a commit_prepared held
        the same way stays prepared.

        Args:
            backup_dir: Destination directory, must be absent or empty

        Raises:
            TidesDBError: TDB_ERR_LOCKED when a wait expired, TDB_ERR_IO on a
                non-empty directory or a copy error.
        """
        result = _lib.tidesdb_backup(self._handle(), backup_dir.encode("utf-8"))
        _check(result, "failed to create backup")

    def get_db_stats(self) -> DbStats:
        """Get database-level statistics."""
        c_stats = _ffi.CDbStats()
        _check(
            _lib.tidesdb_get_db_stats(self._handle(), ctypes.byref(c_stats)),
            "failed to get database stats",
        )
        return DbStats._from_c_struct(c_stats)

    def get_cache_stats(self) -> CacheStats:
        """Get block cache statistics."""
        c_stats = _ffi.CCacheStats()
        _check(
            _lib.tidesdb_get_cache_stats(self._handle(), ctypes.byref(c_stats)),
            "failed to get cache stats",
        )
        return CacheStats(
            enabled=bool(c_stats.enabled),
            total_entries=c_stats.total_entries,
            total_bytes=c_stats.total_bytes,
            hits=c_stats.hits,
            misses=c_stats.misses,
            hit_rate=c_stats.hit_rate,
            num_partitions=c_stats.num_partitions,
        )

    def get_stall_stats(self) -> StallStats:
        """Get where writers have been made to wait since the database opened."""
        c_stats = _ffi.CStallStats()
        _check(
            _lib.tidesdb_get_stall_stats(self._handle(), ctypes.byref(c_stats)),
            "failed to get stall stats",
        )
        r = [StallStat(s.count, s.total_us, s.max_us) for s in c_stats.reasons]
        return StallStats(
            wal_append=r[StallReason.WAL_APPEND],
            rotate_lock=r[StallReason.ROTATE_LOCK],
            rotate_work=r[StallReason.ROTATE_WORK],
            admission=r[StallReason.ADMISSION],
            manifest_commit=r[StallReason.MANIFEST_COMMIT],
        )

    def get_io_stats(self) -> IoStats:
        """Get what each class of file asked of the device since the database opened."""
        c_stats = _ffi.CIoStats()
        _check(
            _lib.tidesdb_get_io_stats(self._handle(), ctypes.byref(c_stats)),
            "failed to get io stats",
        )
        c = [IoStat(s.ops, s.bytes, s.total_us, s.max_us) for s in c_stats.classes]
        return IoStats(sstable=c[IoClass.SSTABLE], wal=c[IoClass.WAL], vlog=c[IoClass.VLOG])

    def _encoding_stats(self, fn: Any, context: str) -> list[EncodingStats]:
        out = (_ffi.CEncodingStats * TDB_MAX_ENCODING_CHAINS)()
        count = c_size_t(0)
        _check(fn(self._handle(), out, TDB_MAX_ENCODING_CHAINS, ctypes.byref(count)), context)
        return [
            EncodingStats(
                ids=[
                    _encoding_id(i)
                    for i in e.ids[: max(0, min(e.id_count, TDB_ENCODING_PIPELINE_MAX))]
                ],
                logical_bytes=e.logical_bytes,
                stored_bytes=e.stored_bytes,
                item_count=e.item_count,
            )
            for e in out[: count.value]
        ]

    def get_klog_encoding_stats(self) -> list[EncodingStats]:
        """What each encoding chain achieved on the key logs, one entry per chain."""
        return self._encoding_stats(
            _lib.tidesdb_get_klog_encoding_stats, "failed to get klog encoding stats"
        )

    def get_vlog_encoding_stats(self) -> list[EncodingStats]:
        """What each encoding chain achieved on the separated values."""
        return self._encoding_stats(
            _lib.tidesdb_get_vlog_encoding_stats, "failed to get vlog encoding stats"
        )

    def __enter__(self) -> TidesDB:
        return self

    def __exit__(self, exc_type: type | None, exc_val: Exception | None, exc_tb: object) -> None:
        self.close()

    def __del__(self) -> None:
        if _lib is None:
            return
        if not getattr(self, "_closed", True):
            try:
                self.close()
            except (TidesDBError, OSError):
                pass
