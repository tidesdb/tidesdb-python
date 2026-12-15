"""
Shared fixtures for the TidesDB Python binding tests.

These tests require the TidesDB 10 shared library. Point TIDESDB_LIBRARY at it,
or make it findable through the loader path. Test databases are created under
the directory named by TMPDIR.
"""

import shutil
import tempfile

import pytest

import tidesdb


@pytest.fixture
def temp_db_path():
    """Create a temporary directory for test database."""
    path = tempfile.mkdtemp(prefix="tidesdb_test_")
    yield path
    shutil.rmtree(path, ignore_errors=True)


@pytest.fixture
def db(temp_db_path):
    """Create a test database."""
    database = tidesdb.TidesDB.open(temp_db_path, log_level=tidesdb.LogLevel.LOG_WARN)
    yield database
    database.close()


@pytest.fixture
def cf(db):
    """Create a test column family."""
    db.create_column_family("test_cf")
    cf = db.get_column_family("test_cf")
    yield cf
    try:
        db.drop_column_family("test_cf")
    except tidesdb.TidesDBError:
        pass
