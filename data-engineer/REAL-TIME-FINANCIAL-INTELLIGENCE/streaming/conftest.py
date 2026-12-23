#!/usr/bin/env python3
"""
Shared pytest configuration for streaming tests.

Provides isolated PySpark mocking with proper setup/teardown to prevent
cross-test contamination. The mock is installed only during the import
of production modules and is restored afterward.
"""

import sys
import os
from contextlib import contextmanager
from unittest.mock import MagicMock
import pytest


class MockColumn:
    """Mock PySpark Column that supports chaining operations."""

    def __init__(self, name):
        self.name = name

    def isNull(self):
        return MockColumn(f"{self.name}.isNull()")

    def __or__(self, other):
        return MockColumn(f"({self.name}) | ({getattr(other, 'name', other)})")

    def __eq__(self, other):
        return MockColumn(f"({self.name}) == ({getattr(other, 'name', other)})")

    def __ne__(self, other):
        return MockColumn(f"({self.name}) != ({getattr(other, 'name', other)})")

    def __lt__(self, other):
        return MockColumn(f"({self.name}) < ({getattr(other, 'name', other)})")

    def __gt__(self, other):
        return MockColumn(f"({self.name}) > ({getattr(other, 'name', other)})")

    def __le__(self, other):
        return MockColumn(f"({self.name}) <= ({getattr(other, 'name', other)})")

    def __ge__(self, other):
        return MockColumn(f"({self.name}) >= ({getattr(other, 'name', other)})")

    def __invert__(self):
        return MockColumn(f"~({self.name})")

    def isin(self, *values):
        return MockColumn(f"{self.name}.isin({values})")

    def cast(self, *args, **kwargs):
        return self

    def alias(self, *args, **kwargs):
        return self

    def __str__(self):
        return self.name

    def __repr__(self):
        return f"MockColumn({self.name})"


class MockFunctions:
    """Mock PySpark functions module."""

    @staticmethod
    def col(name):
        return MockColumn(name)

    @staticmethod
    def from_json(col, schema):
        return MockColumn(f"from_json({col}, {schema})")

    @staticmethod
    def to_timestamp(col):
        return MockColumn(f"to_timestamp({col})")

    @staticmethod
    def when(condition, value):
        return MockColumn(f"when({condition}, {value})")

    @staticmethod
    def concat_ws(*args):
        return MockColumn(f"concat_ws({args})")

    @staticmethod
    def lit(value):
        return MockColumn(f"lit({value})")

    @staticmethod
    def length(col):
        return MockColumn(f"length({col})")

    @staticmethod
    def current_timestamp():
        return MockColumn("current_timestamp()")


class MockTypes:
    """Mock PySpark types module."""
    StructType = MagicMock()
    StructField = MagicMock()
    StringType = MagicMock()
    DoubleType = MagicMock()
    TimestampType = MagicMock()


class MockSparkSession:
    """Mock SparkSession for testing."""

    def __init__(self):
        self.sparkContext = MagicMock()
        self.sparkContext._jvm = MagicMock()
        self.sparkContext._jsc = MagicMock()
        self.sparkContext._gateway = MagicMock()
        self._read_parquet_counts = {}
        self._read = MagicMock()
        self._read.parquet = MagicMock(side_effect=self._mock_read_parquet)

    @property
    def read(self):
        """Mock read property."""
        return self._read

    def _mock_read_parquet(self, path):
        """Mock read.parquet() returning a mock with count()."""
        mock_df = MagicMock()
        count = 0
        for pattern, cnt in self._read_parquet_counts.items():
            if self._path_matches(path, pattern):
                count = cnt
                break
        mock_df.count.return_value = count
        return mock_df

    def _path_matches(self, path, pattern):
        """Simple pattern matching for paths with wildcards."""
        import fnmatch
        return fnmatch.fnmatch(path, pattern)

    def set_parquet_count(self, path, count):
        """Set expected count for a parquet path."""
        self._read_parquet_counts[path] = count

    def createDataFrame(self, data, schema=None):
        """Mock createDataFrame."""
        return MockDataFrame(data)


class MockDataFrame:
    """Mock Spark DataFrame for testing."""

    def __init__(self, data=None, columns=None):
        self._data = data or []
        self._columns = columns or ["raw_value", "topic", "partition", "offset", "kafka_timestamp"]
        self._count = len(self._data)
        self._filter_condition = None
        self._selected_columns = None
        self._with_columns = {}

    @property
    def columns(self):
        """Mock columns property."""
        return self._columns

    @property
    def write(self):
        """Mock write property - returns a writer mock (PySpark uses property)."""
        return MockDataFrameWriter(self)

    def withColumn(self, col_name, expr):
        """Mock withColumn - returns self for chaining."""
        mock = MockDataFrame(self._data, self._columns)
        mock._with_columns = self._with_columns.copy()
        mock._with_columns[col_name] = expr
        if col_name not in mock._columns:
            mock._columns.append(col_name)
        # Special handling for error_reason column - simulate validation
        if col_name == "error_reason":
            new_data = []
            for d in self._data:
                new_d = d.copy()
                import json
                try:
                    raw = json.loads(d["raw_value"])
                    amount = raw.get("amount", 0)
                    errors = []
                    if amount > 50000:
                        errors.append("amount above maximum")
                    if amount < 100:
                        errors.append("amount below minimum")
                    new_d["error_reason"] = "; ".join(errors)
                except Exception as e:
                    new_d["error_reason"] = f"parse error: {e}"
                new_data.append(new_d)
            mock._data = new_data
            mock._count = len(new_data)
        return mock

    def filter(self, condition):
        """Mock filter - returns new mock with filtered data."""
        mock = MockDataFrame(self._data, self._columns)
        mock._filter_condition = condition
        mock._with_columns = self._with_columns.copy()
        cond_str = str(condition)
        if "error_reason" in cond_str and "!=" in cond_str:
            mock._data = [d for d in self._data if d.get("error_reason", "") != ""]
            mock._count = len(mock._data)
        elif "error_reason" in cond_str and ("==" in cond_str or "=" in cond_str):
            mock._data = [d for d in self._data if d.get("error_reason", "") == ""]
            mock._count = len(mock._data)
        else:
            mock._count = self._count
        return mock

    def select(self, *cols):
        """Mock select - returns new mock with selected columns."""
        new_data = []
        for d in self._data:
            new_d = {col: d.get(col) for col in cols}
            new_data.append(new_d)
        mock = MockDataFrame(new_data, list(cols))
        mock._selected_columns = list(cols)
        mock._with_columns = self._with_columns.copy()
        return mock

    def count(self):
        """Mock count."""
        return self._count

    def collect(self):
        """Mock collect."""
        return self._data

    def limit(self, n):
        """Mock limit."""
        mock = MockDataFrame(self._data[:n], self._columns)
        mock._with_columns = self._with_columns.copy()
        return mock


class MockDataFrameWriter:
    """Mock DataFrame writer."""

    def __init__(self, df):
        self._df = df
        self._mode = None
        self._format = None

    def mode(self, mode):
        self._mode = mode
        return self

    def parquet(self, path):
        """Mock parquet write - records the path written."""
        self._path = path
        pass


# ----------------------------------------------------------------------
# Controlled import isolation
# ----------------------------------------------------------------------

PYSPARK_KEYS = [
    'pyspark',
    'pyspark.sql',
    'pyspark.sql.functions',
    'pyspark.sql.types',
    'pyspark.sql.streaming',
]

TARGET_MODULES = [
    'streaming.transaction_stream_hardened',
    'streaming.run_hardened_stream',
]

TRANSITIVE_PROJECT_DEPS = [
    'output_safety',
]

# Sentinel for "attribute was absent"
_MISSING = object()


def _expected_parent_attrs(pkg_name: str):
    """Return attribute names that our imports might add to each parent package."""
    if pkg_name == 'pyspark':
        return ['sql']
    elif pkg_name == 'pyspark.sql':
        return ['functions', 'types', 'streaming']
    elif pkg_name == 'streaming':
        return ['transaction_stream_hardened', 'run_hardened_stream']
    return []


def _track_parent_attr_changes(pkg_name: str, pkg_obj, expected_attrs: list):
    """
    Track current state of parent package attributes for ownership-safe restoration.

    Returns:
        dict: attr_name -> {
            'original_value': value_or_MISSING,
            'context_installed': installed_object_or_None
        }
    """
    tracking = {}
    for attr in expected_attrs:
        original_value = getattr(pkg_obj, attr, _MISSING)
        tracking[attr] = {
            'original_value': original_value,
            'context_installed': None  # Will be set during setup if we install
        }
    return tracking


@contextmanager
def _isolated_import_context():
    """
    Context manager for isolated import of production modules under PySpark mocks.

    Snapshots and restores:
    - PySpark sys.modules keys (5 keys)
    - Parent package objects and attributes for pyspark, pyspark.sql, streaming
    - Target module cache entries
    - Wrapper module cache entries
    - Transitive project dependency cache entries
    - sys.path insertions made by the isolated import
    """
    # --- 1. Snapshot exact pre-context state ---

    # PySpark modules (5 keys): snapshot module objects and track absent keys
    pyspark_snapshot = {}
    pyspark_absent = set()
    pyspark_context_owned = {}  # key -> context-owned module object (for originally absent keys)
    for key in PYSPARK_KEYS:
        if key in sys.modules:
            pyspark_snapshot[key] = sys.modules[key]
        else:
            pyspark_absent.add(key)

    # Parent packages: track original package OBJECTS and their relevant attributes
    # We track the exact package objects to restore attributes on the same identities
    # parent_packages_original: pkg_name -> original package object (or _MISSING if absent)
    # parent_created: pkg_name -> bool (True if we created the package during setup)
    # parent_attrs_tracking: pkg_name -> {attr_name: {'original_value': value_or_MISSING, 'context_installed': installed_obj_or_None}}
    parent_packages_original = {}
    parent_created = {}
    parent_attrs_tracking = {}
    for pkg_name in ('pyspark', 'pyspark.sql', 'streaming'):
        if pkg_name in sys.modules:
            pkg = sys.modules[pkg_name]
            parent_packages_original[pkg_name] = pkg
            parent_created[pkg_name] = False
            parent_attrs_tracking[pkg_name] = _track_parent_attr_changes(
                pkg_name, pkg, _expected_parent_attrs(pkg_name)
            )
        else:
            parent_packages_original[pkg_name] = _MISSING
            parent_created[pkg_name] = False
            # Even if package was absent, we still need to track attributes we'll install
            # Create tracking entries for expected attributes with original_value=_MISSING
            temp_pkg = type(sys)(pkg_name)
            parent_attrs_tracking[pkg_name] = _track_parent_attr_changes(
                pkg_name, temp_pkg, _expected_parent_attrs(pkg_name)
            )

    # Target/transitive modules
    target_snapshots = {}
    target_absent = set()
    target_context_owned = {}  # mod_name -> context-owned module object (for originally absent keys)
    all_target_names = TARGET_MODULES + TRANSITIVE_PROJECT_DEPS
    for mod_name in all_target_names:
        if mod_name in sys.modules:
            target_snapshots[mod_name] = sys.modules[mod_name]
        else:
            target_absent.add(mod_name)

    # --- 2. Begin protected region: all mutations inside try/finally ---
    cleanup_errors = []
    original_exception = None
    created_packages = {}  # pkg_name -> created package object (if we created one)

    try:
        # --- 2a. Evict cached target/wrapper/transitive modules ---
        for mod_name in all_target_names:
            if mod_name in sys.modules:
                del sys.modules[mod_name]

        # --- 2b. Ensure parent packages exist and track which were created ---
        # We need to know if we created a parent package so we can remove it on exit
        for pkg_name in ('pyspark', 'pyspark.sql', 'streaming'):
            if parent_packages_original[pkg_name] is _MISSING:
                # Package was absent; create minimal package
                new_pkg = type(sys)(pkg_name)
                sys.modules[pkg_name] = new_pkg
                created_packages[pkg_name] = new_pkg
                parent_created[pkg_name] = True
            else:
                parent_created[pkg_name] = False

        # --- 2c. Install PySpark mocks on the parent packages (now guaranteed to exist) ---
        mock_spark = MagicMock()
        mock_spark.sql = MagicMock()
        mock_spark.sql.functions = MockFunctions()
        mock_spark.sql.types = MockTypes()
        mock_spark.sql.streaming = MagicMock()
        # Add SparkSession class to pyspark.sql module (needed by transaction_stream_hardened)
        mock_spark.sql.SparkSession = MockSparkSession

        sys.modules['pyspark'] = mock_spark
        sys.modules['pyspark.sql'] = mock_spark.sql
        sys.modules['pyspark.sql.functions'] = mock_spark.sql.functions
        sys.modules['pyspark.sql.types'] = mock_spark.sql.types
        sys.modules['pyspark.sql.streaming'] = mock_spark.sql.streaming

        # --- 2d. Install mock attributes on parent packages (for imports to find) ---
        # Track what we installed for ownership-safe cleanup
        pyspark_pkg = sys.modules['pyspark']
        pyspark_sql_pkg = sys.modules['pyspark.sql']
        streaming_pkg = sys.modules['streaming']

        # Track installed objects for ownership
        parent_attrs_tracking['pyspark']['sql']['context_installed'] = mock_spark.sql
        parent_attrs_tracking['pyspark.sql']['functions']['context_installed'] = mock_spark.sql.functions
        parent_attrs_tracking['pyspark.sql']['types']['context_installed'] = mock_spark.sql.types
        parent_attrs_tracking['pyspark.sql']['streaming']['context_installed'] = mock_spark.sql.streaming

        pyspark_pkg.sql = mock_spark.sql
        pyspark_sql_pkg.functions = mock_spark.sql.functions
        pyspark_sql_pkg.types = mock_spark.sql.types
        pyspark_sql_pkg.streaming = mock_spark.sql.streaming

        # Track context-owned modules for originally absent PySpark keys (for ownership-safe cleanup)
        for key in PYSPARK_KEYS:
            if key in pyspark_absent and key in sys.modules:
                pyspark_context_owned[key] = sys.modules[key]

        # For streaming package attributes: these are set by Python's import machinery
        # when we import streaming.transaction_stream_hardened etc.
        # We track them via the target_context_owned registration.
        # The fixture registers modules after import, so we can check at cleanup time.

        # Provide ownership registration for modules imported during the context
        # This allows the fixture to register modules it imports so they are tracked for ownership-safe cleanup
        def _register_owned_module(mod_name: str, module_obj):
            """Register a module imported during the context as owned by this context.

            Call this immediately after importing a target module, whether or not
            it was cached before context entry. Registration records the exact
            fresh object introduced by THIS import so that:
            - for originally absent modules, teardown removes the sys.modules
              entry only if it still holds this exact object;
            - for originally cached modules, teardown restores the snapshot and
              the parent-package attribute cleanup can identify (and remove or
              restore) the fresh object's attribute correctly.

            The module is only treated as context-owned at teardown if the
            sys.modules entry (or parent attribute) still holds this exact object.

            Additionally, each target registration claims ownership of any other
            target/transitive entry that is present in sys.modules at
            registration time but was not already claimed. The production
            modules import their transitive project dependencies (e.g.
            output_safety) as a side effect of the target import itself, and
            the context evicts every all_target_names entry during setup, so
            an entry that exists by the time a target import completes was
            re-introduced by this context's import chain — regardless of
            whether that entry was cached or absent at context entry. Claiming
            the fresh object matters in both cases:
            - absent at entry: teardown removes the sys.modules entry if it
              still holds this exact object;
            - cached at entry: teardown restores the snapshot in sys.modules,
              and the parent-package attribute cleanup needs the fresh object's
              identity to restore (not preserve) the attribute, keeping
              sys.modules and the parent attribute consistent.

            Documented ambiguity (same class as identical-string sys.path
            insertions): if test code independently imported the dependency
            during the context BEFORE registering a target, the context
            cannot distinguish that import from its own transitive import
            (sys.modules does not record the importing actor) and will claim
            ownership. Registration of targets therefore should happen
            immediately after the import, as the fixtures do.
            """
            if mod_name in all_target_names:
                target_context_owned[mod_name] = module_obj
                # Claim transitively (re-)introduced target/dependency modules:
                # setup evicted them; presence now = introduced by this import chain.
                for dep_name in all_target_names:
                    if dep_name not in target_context_owned:
                        if dep_name in sys.modules:
                            target_context_owned[dep_name] = sys.modules[dep_name]

        # NOTE: sys.path is NOT wrapped or tracked. The production modules
        # (transaction_stream_hardened.py, run_hardened_stream.py) perform
        # sys.path.insert() calls that are REDUNDANT because pytest already
        # puts the project root in sys.path, making analytics/consolidated
        # importable directly. The fixture does not insert any paths of its own.
        # Any sys.path mutations during the context (including redundant production
        # inserts) are treated as ambiguous/independent and preserved — they are
        # never removed at teardown. This eliminates the ownership attribution
        # problem entirely: no entries are deleted based on timing, caller frame,
        # or any heuristic. The contract is explicit: only insertions made
        # through an explicit fixture-owned API (which does not exist in this
        # design) would be removed; all other mutations survive teardown.

        try:
            # Yield the registration function alongside the context
            yield _register_owned_module
        finally:
            # No sys.path restoration needed — we never modified sys.path
            pass

    except Exception as e:
        original_exception = e
        raise
    finally:
        # --- 3. Restore exact pre-context state ---
        # Attempt every independent cleanup operation; collect failures

        # 3a. Restore target/transitive modules FIRST
        # Target modules: ownership-safe - only remove if current object is the one we imported/created
        for mod_name in all_target_names:
            try:
                if mod_name in target_absent:
                    # Ownership-safe: only delete if current object is the one we registered
                    if mod_name in sys.modules:
                        current = sys.modules[mod_name]
                        if current is target_context_owned.get(mod_name):
                            del sys.modules[mod_name]
                elif mod_name in target_snapshots:
                    sys.modules[mod_name] = target_snapshots[mod_name]
            except Exception as e:
                cleanup_errors.append(f"Failed to restore target module {mod_name}: {e}")

        # 3b. Restore PySpark leaf modules BEFORE parent attrs
        # (so parent attribute restoration operates on original packages, not mocks)
        # PySpark modules: ownership-safe - only remove if current object is the mock we created
        for key in PYSPARK_KEYS:
            try:
                if key in pyspark_absent:
                    # Ownership-safe: only delete if current object is the one we created
                    if key in sys.modules:
                        current = sys.modules[key]
                        if current is pyspark_context_owned.get(key):
                            del sys.modules[key]
                elif key in pyspark_snapshot:
                    sys.modules[key] = pyspark_snapshot[key]
            except Exception as e:
                cleanup_errors.append(f"Failed to restore PySpark module {key}: {e}")

        # 3c. Restore parent package attributes SELECTIVELY on EXACT ORIGINAL package objects
        # with ownership checks - only restore/remove if we still own the current value
        for pkg_name in ('pyspark', 'pyspark.sql', 'streaming'):
            try:
                # Case 1: Package was originally absent and we created it
                if parent_created.get(pkg_name):
                    created_pkg = created_packages.get(pkg_name)
                    if created_pkg is not None and pkg_name in sys.modules:
                        current = sys.modules.get(pkg_name)
                        if current is created_pkg:
                            del sys.modules[pkg_name]
                    # Do NOT restore attributes on a package we created and removed
                    continue

                # Case 2: Package existed before context; restore on EXACT original object
                original_pkg = parent_packages_original.get(pkg_name)
                if original_pkg is _MISSING:
                    # Should not happen (parent_created would be True), but guard anyway
                    continue

                # ALWAYS use the saved original_pkg object for attribute restoration
                # Even if test code displaced its sys.modules entry
                pkg = original_pkg

                # Restore sys.modules entry to the exact original package object
                sys.modules[pkg_name] = original_pkg

                attrs_tracking = parent_attrs_tracking.get(pkg_name, {})
                for attr_name, tracking in attrs_tracking.items():
                    original_value = tracking['original_value']
                    context_installed = tracking['context_installed']

                    try:
                        current_value = getattr(pkg, attr_name, _MISSING)

                        if original_value is _MISSING:
                            # Attribute was originally absent
                            # For streaming package attributes set by import machinery:
                            # Check if current value is a module we own (in target_context_owned)
                            if pkg_name == 'streaming' and attr_name in ('transaction_stream_hardened', 'run_hardened_stream'):
                                # These are set by import; check if we own the module
                                if current_value is not _MISSING and current_value is target_context_owned.get(f'streaming.{attr_name}'):
                                    delattr(pkg, attr_name)
                            # For PySpark attributes we installed directly:
                            elif current_value is not _MISSING and current_value is context_installed:
                                delattr(pkg, attr_name)
                            # If current_value is something else (independent replacement), preserve it
                        else:
                            # Attribute was originally present
                            # For streaming package attributes:
                            if pkg_name == 'streaming' and attr_name in ('transaction_stream_hardened', 'run_hardened_stream'):
                                if current_value is target_context_owned.get(f'streaming.{attr_name}'):
                                    setattr(pkg, attr_name, original_value)
                            # For PySpark attributes we installed directly:
                            elif current_value is context_installed:
                                setattr(pkg, attr_name, original_value)
                            # If current_value is something else (independent replacement), preserve it
                    except Exception as e:
                        cleanup_errors.append(f"Failed to restore attr {pkg_name}.{attr_name}: {e}")
            except Exception as e:
                cleanup_errors.append(f"Failed to restore parent package {pkg_name}: {e}")

        # 3d. sys.path: no restoration needed. We never wrap or track sys.path.
        # The fixture does not insert paths; any mutations during context
        # (including redundant production inserts) are preserved per the
        # conservative ownership contract — ambiguous entries are never deleted.

        # 3e. Report cleanup errors if any
        if cleanup_errors:
            error_msg = "Cleanup errors during isolation context teardown:\n" + "\n".join(cleanup_errors)
            if original_exception:
                # Attach cleanup failures as notes to the original exception
                # (Python 3.11+ add_note; fallback to __notes__ on older versions)
                try:
                    original_exception.add_note(error_msg)
                except AttributeError:
                    # Pre-3.11: try __notes__ attribute if available
                    if not hasattr(original_exception, '__notes__'):
                        original_exception.__notes__ = []
                    original_exception.__notes__.append(error_msg)
                # Re-raise the ORIGINAL exception — it remains primary
                raise original_exception
            else:
                # No original exception: raise a clear cleanup exception
                raise RuntimeError(error_msg)


def _import_under_mocks(module_name: str):
    """Import a module under the mock isolation context."""
    with _isolated_import_context() as register_owned:
        module = __import__(module_name, fromlist=['*'])
        register_owned(module_name, module)
        return module


# ----------------------------------------------------------------------
# Function-scoped fixtures for test modules
# ----------------------------------------------------------------------


@pytest.fixture
def _isolated_modules():
    """
    Internal fixture: imports both target and wrapper in a single isolation context.
    Yields (tsh_module, ths_module) where ths_module.tsh is tsh_module naturally.
    """
    with _isolated_import_context() as register_owned:
        tsh_module = __import__('streaming.transaction_stream_hardened', fromlist=['*'])
        register_owned('streaming.transaction_stream_hardened', tsh_module)
        ths_module = __import__('streaming.run_hardened_stream', fromlist=['*'])
        register_owned('streaming.run_hardened_stream', ths_module)
        # The wrapper's module-level import of streaming.transaction_stream_hardened
        # resolved to the module we just imported in this same context.
        # Verify identity as a sanity check.
        assert ths_module.tsh is tsh_module, "Wrapper tsh must be the same object as tsh_module"
        yield tsh_module, ths_module


@pytest.fixture
def tsh_module(_isolated_modules):
    """
    Fresh import of streaming.transaction_stream_hardened under PySpark mocks.
    Each test gets a new module object with fresh mock bindings.
    """
    return _isolated_modules[0]


@pytest.fixture
def ths_module(_isolated_modules):
    """
    Fresh import of streaming.run_hardened_stream under PySpark mocks.
    Its internal `tsh` reference is the exact tsh_module from this context.
    """
    return _isolated_modules[1]


@pytest.fixture
def mock_spark_session():
    """Provide a fresh MockSparkSession for tests that need it."""
    return MockSparkSession()


@pytest.fixture
def mock_dataframe():
    """Provide a fresh MockDataFrame for tests that need it."""
    return MockDataFrame()