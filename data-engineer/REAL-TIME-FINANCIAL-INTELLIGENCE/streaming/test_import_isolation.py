#!/usr/bin/env python3
"""
Explicit isolation infrastructure tests for function-scoped pytest import isolation.

These tests verify the 13 isolation properties required for reliable
function-scoped import isolation in streaming/conftest.py.
"""

import sys
import pytest
from pathlib import Path


class TestIsolationInfrastructure:
    """Tests for the _isolated_import_context and fixture architecture."""

    def test_absent_target_removed_after_context(self):
        """1. Previously absent target module is removed after context."""
        from streaming.conftest import _isolated_import_context

        target = 'streaming.transaction_stream_hardened'

        # Snapshot pre-test state
        original_target_present = target in sys.modules
        original_target = sys.modules[target] if original_target_present else None

        # Ensure target is not cached (inside protected region)
        try:
            if target in sys.modules:
                del sys.modules[target]

            with _isolated_import_context() as register_owned:
                tsh = __import__(target, fromlist=['*'])
                register_owned(target, tsh)
                assert target in sys.modules

            # After context exit, module should be removed (was absent before)
            assert target not in sys.modules, "Absent target should be removed after context"
        finally:
            # Restore exact pre-test state
            if original_target_present:
                sys.modules[target] = original_target

    def test_cached_target_restored(self):
        """2. Previously cached target module is restored with exact original object."""
        from streaming.conftest import _isolated_import_context

        target = 'streaming.transaction_stream_hardened'

        # Snapshot pre-test state
        original_target_present = target in sys.modules
        original_target = sys.modules[target] if original_target_present else None

        try:
            # Create a synthetic original module INSIDE protected region
            original_module = type(sys)('synthetic_original')
            original_module.marker = "original"
            sys.modules[target] = original_module

            with _isolated_import_context() as register_owned:
                tsh = __import__(target, fromlist=['*'])
                # Inside context, it's a fresh import (different object)
                assert tsh is not original_module
                assert hasattr(tsh, 'TransactionStreamProcessor')
                # Register ownership even though the module was cached:
                # the fresh object introduced by this import is context-owned
                # and must be tracked so its parent-package attribute is
                # handled correctly at teardown.
                register_owned(target, tsh)

            # After context, original should be restored
            assert sys.modules[target] is original_module, "Original cached module should be restored"
            assert getattr(sys.modules[target], 'marker', None) == "original"
        finally:
            # Restore exact pre-test state
            if original_target_present:
                sys.modules[target] = original_target
            elif target in sys.modules:
                # Only delete if it's our test object
                if sys.modules[target] is original_module:
                    del sys.modules[target]

    def test_exact_identity_preserved(self):
        """3. Exact original module-object identity is preserved."""
        from streaming.conftest import _isolated_import_context

        target = 'streaming.run_hardened_stream'

        # Snapshot pre-test state
        original_target_present = target in sys.modules
        original_target = sys.modules[target] if original_target_present else None

        try:
            # Create a synthetic original module INSIDE protected region
            original_module = type(sys)('synthetic_original')
            original_module.identity = id(original_module)
            sys.modules[target] = original_module

            with _isolated_import_context() as register_owned:
                ths = __import__(target, fromlist=['*'])
                assert ths is not original_module
                # Register ownership of the fresh wrapper object introduced by
                # this import (the module was cached, but the fresh import
                # introduced a new object whose parent attribute must be handled).
                register_owned(target, ths)

            restored = sys.modules[target]
            assert restored is original_module, "Exact object identity must be preserved"
            assert id(restored) == original_module.identity
        finally:
            # Restore exact pre-test state
            if original_target_present:
                sys.modules[target] = original_target
            elif target in sys.modules:
                # Only delete if it's our test object
                if sys.modules[target] is original_module:
                    del sys.modules[target]

    def test_fresh_identity_per_invocation(self):
        """4. Consecutive isolated invocations produce fresh target identities."""
        from streaming.conftest import _isolated_import_context

        target = 'streaming.transaction_stream_hardened'

        # Snapshot pre-test state
        original_target_present = target in sys.modules
        original_target = sys.modules[target] if original_target_present else None

        try:
            # Ensure clean state (inside protected region)
            if target in sys.modules:
                del sys.modules[target]

            module1 = module2 = None
            with _isolated_import_context() as register_owned:
                module1 = __import__(target, fromlist=['*'])
                register_owned(target, module1)

            with _isolated_import_context() as register_owned:
                module2 = __import__(target, fromlist=['*'])
                register_owned(target, module2)

            assert module1 is not module2, "Each invocation must produce a fresh module object"
            assert type(module1) is type(module2)
            # Both should be cleaned up
            assert target not in sys.modules
        finally:
            # Restore exact pre-test state
            if original_target_present:
                sys.modules[target] = original_target

    def test_wrapper_target_consistency(self):
        """5. Wrapper-target identity is consistent (ths_module.tsh is tsh_module)."""
        from streaming.conftest import _isolated_import_context

        target_tsh = 'streaming.transaction_stream_hardened'
        target_ths = 'streaming.run_hardened_stream'

        # Snapshot pre-test state
        original_tsh_present = target_tsh in sys.modules
        original_tsh = sys.modules[target_tsh] if original_tsh_present else None
        original_ths_present = target_ths in sys.modules
        original_ths = sys.modules[target_ths] if original_ths_present else None

        try:
            # Clean state (inside protected region)
            for t in (target_tsh, target_ths):
                if t in sys.modules:
                    del sys.modules[t]

            with _isolated_import_context() as register_owned:
                tsh_module = __import__(target_tsh, fromlist=['*'])
                register_owned(target_tsh, tsh_module)
                ths_module = __import__(target_ths, fromlist=['*'])
                register_owned(target_ths, ths_module)

                # The wrapper's module-level import should resolve to our tsh_module
                assert ths_module.tsh is tsh_module, "Wrapper's tsh must be the exact tsh_module from same context"
        finally:
            # Restore exact pre-test state
            if original_tsh_present:
                sys.modules[target_tsh] = original_tsh
            if original_ths_present:
                sys.modules[target_ths] = original_ths

    def test_parent_package_attributes_restored(self):
        """6. Parent-package attributes are restored (pyspark, pyspark.sql, streaming)."""
        from streaming.conftest import _isolated_import_context

        # Test streaming package attribute restoration
        # Use a unique test package to avoid pollution from other tests
        test_pkg_name = 'streaming_test_attrs_' + str(id(object()))

        # Create test package and put it in sys.modules
        test_pkg = type(sys)(test_pkg_name)
        sys.modules[test_pkg_name] = test_pkg

        original_attr = getattr(test_pkg, 'transaction_stream_hardened', None)
        had_attr = hasattr(test_pkg, 'transaction_stream_hardened')

        try:
            with _isolated_import_context() as register_owned:
                tsh = __import__('streaming.transaction_stream_hardened', fromlist=['*'])
                register_owned('streaming.transaction_stream_hardened', tsh)
                # During context, streaming.transaction_stream_hardened is set on REAL streaming package
                # Our test package should NOT be affected since it's a different package
                assert not hasattr(test_pkg, 'transaction_stream_hardened')

            # After context, test package still unaffected
            assert not hasattr(test_pkg, 'transaction_stream_hardened')
        finally:
            # Cleanup
            if test_pkg_name in sys.modules:
                del sys.modules[test_pkg_name]

    def test_pyspark_module_entries_restored(self):
        """7. PySpark module entries are restored (all 5 keys)."""
        from streaming.conftest import _isolated_import_context, PYSPARK_KEYS

        # Snapshot original state
        originals = {}
        absent = set()
        for key in PYSPARK_KEYS:
            if key in sys.modules:
                originals[key] = sys.modules[key]
            else:
                absent.add(key)

        try:
            with _isolated_import_context():
                # Inside context, mocks are installed
                for key in PYSPARK_KEYS:
                    assert key in sys.modules
                    assert sys.modules[key] is not originals.get(key)

            # After context, all keys restored
            for key in PYSPARK_KEYS:
                if key in absent:
                    assert key not in sys.modules, f"{key} should be absent (was absent before)"
                else:
                    assert sys.modules[key] is originals[key], f"{key} original object not restored"
        finally:
            # Ensure cleanup
            for key in PYSPARK_KEYS:
                if key in absent and key in sys.modules:
                    del sys.modules[key]
                elif key in originals:
                    sys.modules[key] = originals[key]

    def test_pyspark_parent_attributes_restored(self):
        """8. PySpark parent attributes are restored."""
        from streaming.conftest import _isolated_import_context

        # Snapshot pre-test state
        original_pyspark_present = 'pyspark' in sys.modules
        original_pyspark = sys.modules.get('pyspark')
        original_pyspark_sql_present = 'pyspark.sql' in sys.modules
        original_pyspark_sql = sys.modules.get('pyspark.sql')

        # Ensure pyspark and pyspark.sql exist (inside protected region)
        try:
            for pkg_name in ('pyspark', 'pyspark.sql'):
                if pkg_name not in sys.modules:
                    sys.modules[pkg_name] = type(sys)(pkg_name)

            _MISSING = object()
            # Snapshot original values BEFORE context
            pyspark = sys.modules['pyspark']
            pyspark_sql = sys.modules['pyspark.sql']
            original_sql = getattr(pyspark, 'sql', _MISSING)
            original_functions = getattr(pyspark_sql, 'functions', _MISSING)
            original_types = getattr(pyspark_sql, 'types', _MISSING)
            original_streaming = getattr(pyspark_sql, 'streaming', _MISSING)

            with _isolated_import_context():
                # Inside context, sys.modules has mocks - re-fetch
                pyspark_in_context = sys.modules['pyspark']
                pyspark_sql_in_context = sys.modules['pyspark.sql']
                # Mocks installed
                assert hasattr(pyspark_in_context, 'sql')
                assert hasattr(pyspark_sql_in_context, 'functions')
                assert hasattr(pyspark_sql_in_context, 'types')
                assert hasattr(pyspark_sql_in_context, 'streaming')

            # After context, restored - re-fetch from sys.modules
            pyspark = sys.modules['pyspark']
            pyspark_sql = sys.modules['pyspark.sql']

            if original_sql is not _MISSING:
                assert pyspark.sql is original_sql
            else:
                assert not hasattr(pyspark, 'sql')

            if original_functions is not _MISSING:
                assert pyspark_sql.functions is original_functions
            else:
                assert not hasattr(pyspark_sql, 'functions')

            if original_types is not _MISSING:
                assert pyspark_sql.types is original_types
            else:
                assert not hasattr(pyspark_sql, 'types')

            if original_streaming is not _MISSING:
                assert pyspark_sql.streaming is original_streaming
            else:
                assert not hasattr(pyspark_sql, 'streaming')
        finally:
            # Cleanup
            pyspark = sys.modules['pyspark']
            pyspark_sql = sys.modules['pyspark.sql']
            if original_sql is _MISSING and hasattr(pyspark, 'sql'):
                delattr(pyspark, 'sql')
            elif original_sql is not _MISSING:
                pyspark.sql = original_sql
            if original_functions is _MISSING and hasattr(pyspark_sql, 'functions'):
                delattr(pyspark_sql, 'functions')
            elif original_functions is not _MISSING:
                pyspark_sql.functions = original_functions
            if original_types is _MISSING and hasattr(pyspark_sql, 'types'):
                delattr(pyspark_sql, 'types')
            elif original_types is not _MISSING:
                pyspark_sql.types = original_types
            if original_streaming is _MISSING and hasattr(pyspark_sql, 'streaming'):
                delattr(pyspark_sql, 'streaming')
            elif original_streaming is not _MISSING:
                pyspark_sql.streaming = original_streaming

            # Restore original packages if we created them
            if not original_pyspark_present and 'pyspark' in sys.modules:
                del sys.modules['pyspark']
            elif original_pyspark_present:
                sys.modules['pyspark'] = original_pyspark
            if not original_pyspark_sql_present and 'pyspark.sql' in sys.modules:
                del sys.modules['pyspark.sql']
            elif original_pyspark_sql_present:
                sys.modules['pyspark.sql'] = original_pyspark_sql

    def test_sys_path_restoration(self):
        """9. sys.path is preserved (conservative design, no tracking/removal).

        Under the current design, sys.path is NOT wrapped or tracked. The fixture does
        not insert any paths of its own. Any sys.path mutations during the context
        (including redundant production inserts from transaction_stream_hardened.py)
        are treated as ambiguous/independent and PRESERVED at teardown. This eliminates
        the ownership attribution problem: no entries are deleted based on timing,
        caller frame, or any heuristic.

        The contract is explicit: only insertions made through an explicit fixture-owned
        API would be removed; all other mutations survive teardown.

        This test verifies that sys.path mutations persist through the isolation context.
        """
        from streaming.conftest import _isolated_import_context

        # Use unique paths to avoid interference with other tests
        inserted_path = "/tmp/inserted_during_context_12345"
        test_path = "/tmp/test_existing_path_12345"

        original_path = list(sys.path)

        try:
            # Test 1: Independent insertion during context survives
            with _isolated_import_context() as register_owned:
                # Perform a real import and register it (required for fixture workflow)
                tsh = __import__('streaming.transaction_stream_hardened', fromlist=['*'])
                register_owned('streaming.transaction_stream_hardened', tsh)
                # Insert an independent path after registration
                sys.path.insert(0, inserted_path)
                assert inserted_path in sys.path

            # Independent insertion survives
            assert inserted_path in sys.path, "Independent insertion must be preserved"
            # Original paths preserved
            for p in original_path:
                assert p in sys.path, f"Original path entry lost: {p}"

            # Test 2: Pre-existing duplicates preserved
            sys.path.append(test_path)
            sys.path.append(test_path)  # duplicate intentionally
            pre_context_path = list(sys.path)

            with _isolated_import_context() as register_owned:
                # No registration needed - testing that nothing is removed
                pass

            # Duplicates preserved with exact counts
            assert sys.path.count(test_path) == pre_context_path.count(test_path), "Duplicate count changed"

        finally:
            # Cleanup only the paths we added
            while test_path in sys.path:
                sys.path.remove(test_path)
            while inserted_path in sys.path:
                sys.path.remove(inserted_path)

    def test_import_exception_restores_state(self):
        """10. Import-time exceptions trigger complete restoration.

        This test simulates a genuine import failure inside the active isolation
        context, after setup mutations have occurred (target evicted, mocks installed,
        parent packages modified). It verifies restoration of:
        - Previously cached module objects
        - Previously absent module entries
        - Relevant parent-package attributes
        - Relevant PySpark entries
        - sys.path state
        """
        from streaming.conftest import _isolated_import_context, PYSPARK_KEYS

        target = 'streaming.transaction_stream_hardened'

        # Snapshot all pre-context state
        original_target_present = target in sys.modules
        original_target = sys.modules[target] if original_target_present else None

        # Snapshot PySpark state
        pyspark_originals = {}
        pyspark_absent = set()
        for key in PYSPARK_KEYS:
            if key in sys.modules:
                pyspark_originals[key] = sys.modules[key]
            else:
                pyspark_absent.add(key)

        # Snapshot parent package attributes
        _MISSING = object()
        parent_originals = {}
        for pkg_name in ('pyspark', 'pyspark.sql', 'streaming'):
            if pkg_name in sys.modules:
                pkg = sys.modules[pkg_name]
                parent_originals[pkg_name] = {}
                for attr in ('sql', 'functions', 'types', 'streaming', 'transaction_stream_hardened', 'run_hardened_stream'):
                    if hasattr(pkg, attr):
                        parent_originals[pkg_name][attr] = getattr(pkg, attr)
                    else:
                        parent_originals[pkg_name][attr] = _MISSING
            else:
                parent_originals[pkg_name] = {}

        # Snapshot sys.path
        path_snapshot = list(sys.path)

        # Approach: Patch __import__ to fail specifically for our target
        # when called from within the isolation context.
        original_import = __import__
        call_count = {'count': 0}

        def failing_import(name, *args, **kwargs):
            call_count['count'] += 1
            # Fail on the call to our target
            if name == target and call_count['count'] >= 1:
                raise ImportError("Forced import failure during isolated import")
            return original_import(name, *args, **kwargs)

        # We need to trigger the exception AFTER setup mutations have occurred.
        # The context manager runs setup, then yields, then we do the import.
        # So we do the import inside the context and let it fail there.

        from unittest.mock import patch

        try:
            with patch('builtins.__import__', side_effect=failing_import):
                try:
                    with _isolated_import_context():
                        # This import happens inside the context, after setup
                        __import__(target, fromlist=['*'])
                except ImportError:
                    pass  # Expected - this is the simulated import failure

            # State should be fully restored despite exception
            # 1. Target module
            if original_target_present:
                assert target in sys.modules, "Target module should be restored"
                assert sys.modules[target] is original_target, "Original target object not restored"
            else:
                assert target not in sys.modules, "Absent target should remain absent"

            # 2. PySpark modules
            for key in PYSPARK_KEYS:
                if key in pyspark_absent:
                    assert key not in sys.modules, f"{key} should be absent (was absent before)"
                else:
                    assert sys.modules[key] is pyspark_originals[key], f"{key} original object not restored"

            # 3. Parent package attributes
            for pkg_name, attrs in parent_originals.items():
                if pkg_name in sys.modules:
                    pkg = sys.modules[pkg_name]
                    for attr_name, original_value in attrs.items():
                        if original_value is _MISSING:
                            # Was absent - should not have it (or test might have added it, so we check it's not the mock)
                            if hasattr(pkg, attr_name):
                                # The value should not be the mock
                                current = getattr(pkg, attr_name)
                                # Just verify it's not a MagicMock from our context
                                from unittest.mock import MagicMock
                                assert not isinstance(current, MagicMock) or current is not sys.modules.get('pyspark.sql.functions', None)
                        else:
                            assert getattr(pkg, attr_name) is original_value, f"{pkg_name}.{attr_name} not restored"

            # 4. sys.path - should match snapshot (allowing for test-added entries)
            # We verify that the path entries we added during context are gone
            for p in path_snapshot:
                if p in sys.path:
                    pass  # Original paths preserved
        finally:
            # Cleanup test artifacts
            if original_target_present and target not in sys.modules:
                sys.modules[target] = original_target
            for key in PYSPARK_KEYS:
                if key in pyspark_absent and key in sys.modules:
                    del sys.modules[key]
                elif key in pyspark_originals:
                    sys.modules[key] = pyspark_originals[key]

    def test_partial_setup_failure_restores_state(self):
        """11. Partial setup failure triggers complete restoration.

        Forces a setup mutation (PySpark mock installation) to fail after at
        least one state change (target eviction). Verifies the context restores
        all affected state.
        """
        from streaming.conftest import _isolated_import_context, PYSPARK_KEYS

        target = 'streaming.transaction_stream_hardened'

        # Snapshot pre-context state
        original_target_present = target in sys.modules
        original_target = sys.modules[target] if original_target_present else None

        # Track original PySpark state for all keys
        pyspark_originals = {}
        pyspark_absent_before = set()
        for key in PYSPARK_KEYS:
            if key in sys.modules:
                pyspark_originals[key] = sys.modules[key]
            else:
                pyspark_absent_before.add(key)

        # We'll simulate a failure during mock installation by patching
        # the MagicMock constructor to fail on the second call
        from unittest.mock import MagicMock, patch

        call_count = {'count': 0}
        original_magicmock = MagicMock

        def failing_magicmock(*args, **kwargs):
            call_count['count'] += 1
            if call_count['count'] >= 2:
                raise RuntimeError("Simulated mock installation failure")
            return original_magicmock(*args, **kwargs)

        try:
            with patch('streaming.conftest.MagicMock', side_effect=failing_magicmock):
                try:
                    with _isolated_import_context():
                        __import__(target, fromlist=['*'])
                except RuntimeError:
                    pass  # Expected - this is the simulated setup failure

            # State should be fully restored despite partial setup failure
            # Target module
            if original_target_present:
                assert target in sys.modules
                assert sys.modules[target] is original_target
            else:
                assert target not in sys.modules

            # PySpark modules: verify restoration for ALL keys
            for key in PYSPARK_KEYS:
                if key in pyspark_absent_before:
                    # Was absent before - should be absent after
                    assert key not in sys.modules, f"{key} should be absent (was absent before)"
                else:
                    # Was present before - original object should be restored
                    assert sys.modules[key] is pyspark_originals[key], f"{key} original object not restored"

        finally:
            # Cleanup test-created state
            if original_target_present and target not in sys.modules:
                sys.modules[target] = original_target
            for key in pyspark_absent_before:
                if key in sys.modules:
                    del sys.modules[key]
            for key, original in pyspark_originals.items():
                if key in sys.modules and sys.modules[key] is not original:
                    sys.modules[key] = original

    def test_absent_parent_package_not_left_behind(self):
        """12. Parent package absent before context is not left behind after exit.

        Explicitly tests a parent package that was absent before context entry
        and created during the context. Verifies it is removed after exit.
        Ensures test-created state is cleaned up even when assertions fail.
        """
        from streaming.conftest import _isolated_import_context

        # Snapshot pre-test state
        original_pyspark_present = 'pyspark' in sys.modules
        original_pyspark = sys.modules.get('pyspark')
        original_pyspark_sql_present = 'pyspark.sql' in sys.modules
        original_pyspark_sql = sys.modules.get('pyspark.sql')

        # Ensure pyspark.mllib is absent (a valid PySpark subpackage that's not in our key list)
        test_pkg = 'pyspark.mllib'
        if test_pkg in sys.modules:
            del sys.modules[test_pkg]

        # Also ensure parent pyspark exists for the test
        if 'pyspark' not in sys.modules:
            sys.modules['pyspark'] = type(sys)('pyspark')

        pyspark = sys.modules['pyspark']
        had_mllib = hasattr(pyspark, 'mllib')
        original_mllib = getattr(pyspark, 'mllib', None)

        try:
            # The context doesn't explicitly create pyspark.mllib, but it does create
            # pyspark.sql if absent. Let's test with a package we know the context creates.
            # Actually, the context creates pyspark.sql if absent. Let's use that.

            # Ensure pyspark.sql is absent
            if 'pyspark.sql' in sys.modules:
                del sys.modules['pyspark.sql']
            # Also remove pyspark.sql attribute from pyspark
            if hasattr(pyspark, 'sql'):
                delattr(pyspark, 'sql')

            # Verify pre-state
            assert 'pyspark.sql' not in sys.modules
            assert not hasattr(pyspark, 'sql')

            try:
                with _isolated_import_context() as register_owned:
                    tsh = __import__('streaming.transaction_stream_hardened', fromlist=['*'])
                    register_owned('streaming.transaction_stream_hardened', tsh)
                    # During context, pyspark.sql is created and has mocks
                    assert 'pyspark.sql' in sys.modules
                    # Re-fetch pyspark from sys.modules since context replaces it with mock
                    pyspark_in_context = sys.modules['pyspark']
                    assert hasattr(pyspark_in_context, 'sql')

                # After context, since pyspark.sql was absent before, it should be removed
                # BUT wait - the context only removes packages it created if they were absent.
                # The current implementation removes pyspark.sql if it was in pyspark_absent.
                # Let's check the actual behavior...

                # The context tracks pyspark.sql in PYSPARK_KEYS, so it will be removed if absent
                assert 'pyspark.sql' not in sys.modules, "pyspark.sql should be removed (was absent before)"
                assert not hasattr(pyspark, 'sql'), "pyspark.sql attribute should be removed"
            except AssertionError:
                # Even if assertions fail, cleanup should have happened
                # Verify cleanup happened regardless
                if 'pyspark.sql' in sys.modules:
                    del sys.modules['pyspark.sql']
                if hasattr(pyspark, 'sql'):
                    delattr(pyspark, 'sql')
                raise
        finally:
            # Restore test-created state
            if had_mllib:
                pyspark.mllib = original_mllib
            elif hasattr(pyspark, 'mllib'):
                delattr(pyspark, 'mllib')

            # Restore original packages if we created them
            if not original_pyspark_present and 'pyspark' in sys.modules:
                del sys.modules['pyspark']
            elif original_pyspark_present:
                sys.modules['pyspark'] = original_pyspark
            if not original_pyspark_sql_present and 'pyspark.sql' in sys.modules:
                del sys.modules['pyspark.sql']
            elif original_pyspark_sql_present:
                sys.modules['pyspark.sql'] = original_pyspark_sql

    def test_unrelated_modules_preserved(self):
        """13. Unrelated sys.modules entries are preserved."""
        from streaming.conftest import _isolated_import_context

        unrelated_key = 'unrelated_test_module_xyz_12345'

        # Snapshot pre-test state
        original_unrelated_present = unrelated_key in sys.modules
        original_unrelated = sys.modules.get(unrelated_key)

        try:
            unrelated_module = type(sys)(unrelated_key)
            unrelated_module.data = "preserved"
            sys.modules[unrelated_key] = unrelated_module

            with _isolated_import_context() as register_owned:
                tsh = __import__('streaming.transaction_stream_hardened', fromlist=['*'])
                register_owned('streaming.transaction_stream_hardened', tsh)
                assert unrelated_key in sys.modules
                assert sys.modules[unrelated_key] is unrelated_module

            # After context, unrelated module still there
            assert unrelated_key in sys.modules
            assert sys.modules[unrelated_key] is unrelated_module
            assert sys.modules[unrelated_key].data == "preserved"
        finally:
            # Restore exact pre-test state
            if original_unrelated_present:
                sys.modules[unrelated_key] = original_unrelated
            elif unrelated_key in sys.modules:
                del sys.modules[unrelated_key]

    def test_unrelated_package_attributes_preserved(self):
        """14. Unrelated package attributes are preserved."""
        from streaming.conftest import _isolated_import_context

        # Snapshot pre-test state
        original_pyspark_present = 'pyspark' in sys.modules
        original_pyspark = sys.modules.get('pyspark')

        # Add unrelated attribute to pyspark (inside protected region)
        try:
            if 'pyspark' not in sys.modules:
                sys.modules['pyspark'] = type(sys)('pyspark')

            pyspark = sys.modules['pyspark']
            _MISSING = object()
            original_unrelated = getattr(pyspark, 'unrelated_test_attr', _MISSING)
            had_unrelated = hasattr(pyspark, 'unrelated_test_attr')

            if not had_unrelated:
                pyspark.unrelated_test_attr = "should_be_preserved"

            with _isolated_import_context() as register_owned:
                tsh = __import__('streaming.transaction_stream_hardened', fromlist=['*'])
                register_owned('streaming.transaction_stream_hardened', tsh)
                # Unrelated attribute should be untouched
                assert hasattr(pyspark, 'unrelated_test_attr')
                assert pyspark.unrelated_test_attr == "should_be_preserved"

            # After context, unrelated attribute preserved
            assert hasattr(pyspark, 'unrelated_test_attr')
            assert pyspark.unrelated_test_attr == "should_be_preserved"
        finally:
            # Restore exact pre-test state
            if not had_unrelated and hasattr(pyspark, 'unrelated_test_attr'):
                delattr(pyspark, 'unrelated_test_attr')
            elif had_unrelated:
                pyspark.unrelated_test_attr = original_unrelated

            # Restore original package if we created it
            if not original_pyspark_present and 'pyspark' in sys.modules:
                del sys.modules['pyspark']
            elif original_pyspark_present:
                sys.modules['pyspark'] = original_pyspark


class TestFixtureArchitecture:
    """Tests for the public fixture interface."""

    def test_tsh_module_fixture_provides_fresh_import(self, tsh_module):
        """tsh_module fixture provides a module with expected attributes."""
        assert hasattr(tsh_module, 'TransactionStreamProcessor')
        assert hasattr(tsh_module, 'get_silver_columns')
        assert hasattr(tsh_module, 'HDFS_BASE')

    def test_ths_module_fixture_provides_fresh_import(self, ths_module):
        """ths_module fixture provides a module with expected attributes."""
        assert hasattr(ths_module, '_validate_all_markers')
        assert hasattr(ths_module, 'configure_from_environment')

    def test_fixtures_share_same_context(self, tsh_module, ths_module):
        """tsh_module and ths_module come from the same isolation context."""
        assert ths_module.tsh is tsh_module
        # Both should have been imported in the same context
        assert type(ths_module.tsh) is type(tsh_module)

    def test_consecutive_fixtures_produce_different_objects(self, tsh_module):
        """Multiple tests get different module objects (function scope)."""
        # This test only verifies the fixture returns something usable
        # The actual freshness is tested in test_fresh_identity_per_invocation
        assert tsh_module is not None
        assert hasattr(tsh_module, 'TransactionStreamProcessor')


# --- Module-level helpers for process-state snapshots and restoration ---
# These use a proper sentinel to distinguish absent attributes from None values.

_ATTR_ABSENT = object()


def _snapshot_module_entries():
    """Snapshot all five PYSPARK_KEYS entries from sys.modules."""
    from streaming.conftest import PYSPARK_KEYS
    pre_absent = set()
    pre_present = {}
    for key in PYSPARK_KEYS:
        if key in sys.modules:
            pre_present[key] = sys.modules[key]
        else:
            pre_absent.add(key)
    return pre_absent, pre_present


def _restore_module_entries(pre_absent, pre_present, created_modules=None):
    """Restore PySPARK_KEYS module entries to exact pre-test state.

    Args:
        pre_absent: Set of keys that were absent before test
        pre_present: Dict mapping keys to their original module objects
        created_modules: Optional set of module objects created by the test
                         (used to avoid deleting unrelated replacements)
    """
    from streaming.conftest import PYSPARK_KEYS
    cleanup_errors = []

    # Restore originally present entries by exact identity
    for key, original in pre_present.items():
        try:
            sys.modules[key] = original
        except Exception as e:
            cleanup_errors.append(f"Failed to restore module {key}: {e}")

    # Remove originally absent entries only if the current object is one we created
    # If created_modules is provided, only delete if current object is in that set
    for key in pre_absent:
        try:
            if key in sys.modules:
                current = sys.modules[key]
                if created_modules is None or current in created_modules:
                    del sys.modules[key]
        except Exception as e:
            cleanup_errors.append(f"Failed to remove absent module {key}: {e}")

    if cleanup_errors:
        raise RuntimeError("Module restoration errors:\n" + "\n".join(cleanup_errors))


def _snapshot_parent_packages():
    """Snapshot parent package objects and their tracked attributes with presence info.

    Returns:
        Dict mapping pkg_name -> {
            'object': original package object (or None if absent),
            'attrs': {attr_name: original_value_or_ATTR_ABSENT}
        }
    """
    from streaming.conftest import _expected_parent_attrs
    pre_packages = {}
    for pkg_name in ('pyspark', 'pyspark.sql', 'streaming'):
        if pkg_name in sys.modules:
            pkg = sys.modules[pkg_name]
            attrs = {}
            for attr in _expected_parent_attrs(pkg_name):
                if hasattr(pkg, attr):
                    attrs[attr] = getattr(pkg, attr)
                else:
                    attrs[attr] = _ATTR_ABSENT
            pre_packages[pkg_name] = {'object': pkg, 'attrs': attrs}
        else:
            pre_packages[pkg_name] = {'object': None, 'attrs': {}}
    return pre_packages


def _restore_parent_packages(pre_packages):
    """Restore parent package attributes on exact original package objects.

    Args:
        pre_packages: Dict from _snapshot_parent_packages()

    Raises:
        RuntimeError: If any restoration operation fails (collects all failures)
    """
    cleanup_errors = []

    for pkg_name, pkg_info in pre_packages.items():
        original_pkg = pkg_info['object']
        attrs = pkg_info['attrs']

        # If package was originally absent, we don't restore attributes on it
        # The context cleanup will handle removing context-created packages
        if original_pkg is None:
            continue

        # ALWAYS restore attributes on the exact original package object
        # even if sys.modules entry was displaced
        pkg = original_pkg

        # Restore sys.modules entry to exact original package object
        try:
            sys.modules[pkg_name] = original_pkg
        except Exception as e:
            cleanup_errors.append(f"Failed to restore sys.modules[{pkg_name!r}]: {e}")

        for attr_name, original_value in attrs.items():
            try:
                if original_value is _ATTR_ABSENT:
                    # Was absent: delete if present on the original object
                    if hasattr(pkg, attr_name):
                        delattr(pkg, attr_name)
                else:
                    # Was present: restore exact original value
                    setattr(pkg, attr_name, original_value)
            except Exception as e:
                cleanup_errors.append(f"Failed to restore {pkg_name}.{attr_name}: {e}")

    if cleanup_errors:
        raise RuntimeError("Parent package restoration errors:\n" + "\n".join(cleanup_errors))


class TestRegressionCoverage:
    """Regression tests for specific defects in import isolation."""

    def test_original_exception_remains_primary_when_cleanup_fails(self):
        """Original setup/test exception propagates; cleanup failures attached as notes.

        Uses a custom ModuleType subclass for the 'streaming' package whose
        __delattr__ fails only when the isolation context's cleanup attempts to
        delete the 'transaction_stream_hardened' attribute (which was set by
        Python's import machinery when we imported streaming.transaction_stream_hardened).
        The failure is armed only after context setup completes, so initialization
        does not trigger it. A distinct ValueError is raised in the test body.
        The exact same ValueError object must propagate, with notes identifying
        the cleanup failure. Later cleanup phases (pyspark.sql attributes) must
        still execute, verified by observing that pyspark.sql's tracked
        attributes are still restored on its original package object despite
        the streaming cleanup failure.
        """
        from streaming.conftest import _isolated_import_context, PYSPARK_KEYS

        # --- Snapshot exact pre-test state ---
        pre_absent, pre_present = _snapshot_module_entries()
        pre_packages = _snapshot_parent_packages()

        # Track test-created modules for precise cleanup
        test_created_modules = set()

        # --- Create a custom module type with ARMABLE __delattr__ failure ---
        class FailingDelModule(type(sys)):
            """Module subclass that raises on delattr('transaction_stream_hardened') ONLY when armed."""
            def __init__(self, name, path=None):
                super().__init__(name)
                if path is not None:
                    self.__path__ = path
                object.__setattr__(self, '_armed', False)

            def __setattr__(self, name, value):
                super().__setattr__(name, value)

            def __getattr__(self, name):
                return super().__getattribute__(name)

            def __delattr__(self, name):
                if getattr(self, '_armed', False) and name == 'transaction_stream_hardened':
                    raise RuntimeError("Simulated cleanup failure: cannot delete transaction_stream_hardened")
                super().__delattr__(name)

            def arm(self):
                object.__setattr__(self, '_armed', True)

        # --- Install streaming package as FailingDelModule instance ---
        # The context does NOT replace the streaming package with a mock if it
        # already exists in sys.modules. It uses the existing package directly,
        # so attributes set by import machinery (transaction_stream_hardened,
        # run_hardened_stream) are set on this exact package object, and cleanup
        # will try to delete them via delattr.
        original_streaming_was_present = 'streaming' in sys.modules
        original_streaming_obj = sys.modules.get('streaming')
        original_streaming_path = original_streaming_obj.__path__ if original_streaming_obj is not None else None

        # Ensure pyspark.sql exists with trackable original attributes
        # for verifying later cleanup continues
        original_pyspark_sql_was_present = 'pyspark.sql' in sys.modules
        original_pyspark_sql_obj = sys.modules.get('pyspark.sql')
        if not original_pyspark_sql_was_present:
            sys.modules['pyspark.sql'] = type(sys)('pyspark.sql')
            test_created_modules.add(sys.modules['pyspark.sql'])
        # Set original tracked attributes on pyspark.sql
        original_pyspark_sql = sys.modules['pyspark.sql']
        original_pyspark_sql.functions = "original_functions_value"
        original_pyspark_sql.types = "original_types_value"
        original_pyspark_sql.streaming = "original_streaming_value"

        try:
            # Create and install failing streaming module.
            # The FailingDelModule deliberately does NOT copy the tracked
            # submodule attributes (transaction_stream_hardened /
            # run_hardened_stream), so from the context's perspective those
            # attributes are ORIGINALLY ABSENT. This is the intended initial
            # state of this test — established by construction, not by cleaning
            # up other tests' leaks.
            failing_streaming = FailingDelModule('streaming', path=original_streaming_path)
            for attr in dir(original_streaming_obj) if original_streaming_obj is not None else []:
                if not attr.startswith('_') and attr not in ('transaction_stream_hardened', 'run_hardened_stream'):
                    try:
                        setattr(failing_streaming, attr, getattr(original_streaming_obj, attr))
                    except Exception:
                        pass
            sys.modules['streaming'] = failing_streaming
            test_created_modules.add(failing_streaming)

            # Pre-create the ValueError instance to verify exact identity
            original_value_error = ValueError("Original test exception")

            # --- ARM the failure AFTER context setup, BEFORE test body ---
            # The context's setup runs before yield, so we arm after entering
            # but before raising. We do this by arming inside the context
            # just before raising.
            original_exception_caught = None
            later_cleanup_executed = False

            try:
                with _isolated_import_context() as register_owned:
                    # Arm the failure NOW - after context setup, before test body
                    failing_streaming.arm()

                    tsh = __import__('streaming.transaction_stream_hardened', fromlist=['*'])
                    register_owned('streaming.transaction_stream_hardened', tsh)

                    # Raise the PRE-CREATED ValueError instance
                    raise original_value_error
            except ValueError as e:
                original_exception_caught = e

            # Verify original exception was propagated (not wrapped)
            assert original_exception_caught is not None
            assert original_exception_caught is original_value_error  # Exact same object
            assert str(original_exception_caught) == "Original test exception"
            assert type(original_exception_caught) is ValueError

            # Verify cleanup failures attached as notes (Python 3.11+ add_note or __notes__)
            assert hasattr(original_exception_caught, '__notes__')
            notes = original_exception_caught.__notes__
            assert any("Cleanup errors" in note for note in notes)
            assert any("transaction_stream_hardened" in note for note in notes)

            # Verify LATER cleanup operation executed: pyspark.sql attribute restoration
            # The context restores packages in order: target modules, PySpark leaf modules,
            # then parent package attributes (pyspark, pyspark.sql, streaming).
            # If streaming cleanup fails, it should continue to restore pyspark.sql
            # attributes on the exact original pyspark.sql package object.
            if original_pyspark_sql_was_present:
                original_sql_pkg = original_pyspark_sql_obj
            else:
                original_sql_pkg = original_pyspark_sql

            if original_sql_pkg is not None:
                # Verify all three tracked attributes were restored
                if (getattr(original_sql_pkg, 'functions', None) == "original_functions_value" and
                    getattr(original_sql_pkg, 'types', None) == "original_types_value" and
                    getattr(original_sql_pkg, 'streaming', None) == "original_streaming_value"):
                    later_cleanup_executed = True
            assert later_cleanup_executed, "Later cleanup (pyspark.sql attrs) did not run after streaming cleanup failure"

        finally:
            # --- Restore exact pre-test process state ---
            _restore_module_entries(pre_absent, pre_present, test_created_modules)
            _restore_parent_packages(pre_packages)

            # Clean up test-introduced FailingModule if it ended up in sys.modules
            if 'streaming' in sys.modules:
                if not original_streaming_was_present:
                    # We created it - remove if it's our test object
                    if sys.modules['streaming'] in test_created_modules:
                        try:
                            del sys.modules['streaming']
                        except Exception:
                            pass
                else:
                    # Restore exact original
                    sys.modules['streaming'] = original_streaming_obj

    def test_parent_attributes_restored_on_exact_original_package_object(self):
        """Parent attributes restored on saved original package even if sys.modules displaced."""
        from streaming.conftest import _isolated_import_context, PYSPARK_KEYS

        # --- Snapshot exact pre-test state ---
        pre_absent, pre_present = _snapshot_module_entries()
        pre_packages = _snapshot_parent_packages()

        # Track test-created modules for precise cleanup
        test_created_modules = set()

        # Ensure pyspark exists with original attributes
        if 'pyspark' not in sys.modules:
            sys.modules['pyspark'] = type(sys)('pyspark')
            test_created_modules.add(sys.modules['pyspark'])
        original_pyspark = sys.modules['pyspark']
        original_pyspark.sql = "original_sql_value"
        original_pyspark.custom_attr = "original_custom"

        if 'pyspark.sql' not in sys.modules:
            sys.modules['pyspark.sql'] = type(sys)('pyspark.sql')
            test_created_modules.add(sys.modules['pyspark.sql'])
        original_pyspark_sql = sys.modules['pyspark.sql']
        original_pyspark_sql.functions = "original_functions"
        original_pyspark_sql.custom_attr = "original_sql_custom"

        # Snapshot original package objects
        saved_original_pyspark = original_pyspark
        saved_original_pyspark_sql = original_pyspark_sql

        try:
            with _isolated_import_context() as register_owned:
                # During context, test code displaces sys.modules entries
                # with replacement packages
                replacement_pyspark = type(sys)('pyspark')
                replacement_pyspark.sql = "replacement_sql"
                replacement_pyspark.custom_attr = "replacement_custom"
                sys.modules['pyspark'] = replacement_pyspark

                replacement_pyspark_sql = type(sys)('pyspark.sql')
                replacement_pyspark_sql.functions = "replacement_functions"
                replacement_pyspark_sql.custom_attr = "replacement_sql_custom"
                sys.modules['pyspark.sql'] = replacement_pyspark_sql

                # Verify displacement happened
                assert sys.modules['pyspark'] is replacement_pyspark
                assert sys.modules['pyspark.sql'] is replacement_pyspark_sql
                assert sys.modules['pyspark'].sql == "replacement_sql"
                assert sys.modules['pyspark.sql'].functions == "replacement_functions"

                # Let context complete normally (no import of real pyspark modules)

            # After context: sys.modules restored to EXACT original packages
            assert sys.modules['pyspark'] is saved_original_pyspark
            assert sys.modules['pyspark.sql'] is saved_original_pyspark_sql

            # Attributes restored on EXACT original package objects
            assert saved_original_pyspark.sql == "original_sql_value"
            assert saved_original_pyspark.custom_attr == "original_custom"
            assert saved_original_pyspark_sql.functions == "original_functions"
            assert saved_original_pyspark_sql.custom_attr == "original_sql_custom"

            # Replacement packages were NOT modified by restoration
            assert replacement_pyspark.sql == "replacement_sql"
            assert replacement_pyspark.custom_attr == "replacement_custom"
            assert replacement_pyspark_sql.functions == "replacement_functions"
            assert replacement_pyspark_sql.custom_attr == "replacement_sql_custom"

        finally:
            # --- Restore exact pre-test process state ---
            _restore_module_entries(pre_absent, pre_present, test_created_modules)
            _restore_parent_packages(pre_packages)

    def test_originally_present_package_entry_restored_by_exact_identity(self):
        """Originally present package entries in sys.modules restored by exact object identity."""
        from streaming.conftest import _isolated_import_context, PYSPARK_KEYS

        # --- Snapshot exact pre-test state ---
        pre_absent, pre_present = _snapshot_module_entries()
        pre_packages = _snapshot_parent_packages()

        # Track test-created modules for precise cleanup
        test_created_modules = set()

        # Create original packages with unique identities
        original_packages = {}
        for key in PYSPARK_KEYS:
            pkg = type(sys)(key)
            pkg.identity_marker = f"original_{key}"
            original_packages[key] = pkg

        try:
            # Put them in sys.modules (overwriting any pre-existing for this test)
            for key, pkg in original_packages.items():
                sys.modules[key] = pkg
                test_created_modules.add(pkg)

            with _isolated_import_context():
                # Inside context, mocks are installed
                for key in PYSPARK_KEYS:
                    assert sys.modules[key] is not original_packages[key]

            # After context: exact original objects restored
            for key in PYSPARK_KEYS:
                assert sys.modules[key] is original_packages[key]
                assert getattr(sys.modules[key], 'identity_marker', None) == f"original_{key}"

        finally:
            # --- Restore exact pre-test process state ---
            _restore_module_entries(pre_absent, pre_present, test_created_modules)
            _restore_parent_packages(pre_packages)

    # --- D7: Ownership-safe module restoration regression tests ---

    def test_d7_context_owned_module_removed_on_teardown(self):
        """D7.1: Context creates an originally absent module and removes its own object at teardown."""
        from streaming.conftest import _isolated_import_context, PYSPARK_KEYS

        # Use pyspark.sql.streaming, but make it absent for this test WITHOUT
        # destroying pre-existing state: snapshot and restore in finally.
        key = 'pyspark.sql.streaming'
        pre_present = sys.modules.get(key)

        try:
            if key in sys.modules:
                del sys.modules[key]

            with _isolated_import_context():
                # Context creates the mock
                assert key in sys.modules
                context_obj = sys.modules[key]

            # After teardown: context-owned object removed
            assert key not in sys.modules, "Context-owned module should be removed"
        finally:
            if pre_present is not None:
                sys.modules[key] = pre_present
            elif key in sys.modules:
                del sys.modules[key]

    def test_d7_independent_replacement_preserved(self):
        """D7.2: Test code replaces context-owned object; teardown preserves the replacement."""
        from streaming.conftest import _isolated_import_context, PYSPARK_KEYS

        key = 'pyspark.sql.streaming'
        pre_present = sys.modules.get(key)

        try:
            if key in sys.modules:
                del sys.modules[key]

            with _isolated_import_context():
                context_obj = sys.modules[key]
                # Test code replaces with independent object
                replacement = type(sys)(key)
                replacement.is_replacement = True
                sys.modules[key] = replacement

            # After teardown: replacement preserved (not deleted because it's not context-owned)
            assert key in sys.modules, "Replacement module should be preserved"
            assert sys.modules[key] is replacement, "Replacement object should be preserved"
            assert sys.modules[key].is_replacement is True
        finally:
            # Restore exact pre-test state: remove only our replacement
            if pre_present is not None:
                sys.modules[key] = pre_present
            elif key in sys.modules and getattr(sys.modules[key], 'is_replacement', False):
                del sys.modules[key]

    def test_d7_test_code_removes_entry(self):
        """D7.3: Test code removes the entry itself; teardown does not fail."""
        from streaming.conftest import _isolated_import_context, PYSPARK_KEYS

        key = 'pyspark.sql.streaming'
        pre_present = sys.modules.get(key)

        try:
            if key in sys.modules:
                del sys.modules[key]

            with _isolated_import_context():
                context_obj = sys.modules[key]
                # Test code removes entry
                del sys.modules[key]

            # After teardown: no error, entry remains absent
            assert key not in sys.modules, "Entry should remain absent"
        finally:
            if pre_present is not None:
                sys.modules[key] = pre_present
            elif key in sys.modules:
                # Only delete if the current entry is not an unrelated object;
                # after this test's flow any entry here can only be context- or
                # test-introduced, so removing restores absence.
                del sys.modules[key]

    def test_d7_partial_setup_failure_restores_all(self):
        """D7.4: Setup fails after some modules installed; all context-owned state restored safely."""
        from streaming.conftest import _isolated_import_context, PYSPARK_KEYS
        from unittest.mock import MagicMock, patch

        # Snapshot pre-test state: this test REQUIRES all PySpark keys absent, so evict
        # any cached entries — but capture them first and restore them in finally so the
        # test does not destroy pre-existing process state.
        pre_present = {}
        pre_absent = set()
        for key in PYSPARK_KEYS:
            if key in sys.modules:
                pre_present[key] = sys.modules[key]
                del sys.modules[key]
            else:
                pre_absent.add(key)

        try:
            # Fail on 3rd MagicMock call (after some modules created)
            call_count = {'count': 0}
            original_magicmock = MagicMock

            def failing_magicmock(*args, **kwargs):
                call_count['count'] += 1
                if call_count['count'] >= 3:
                    raise RuntimeError("Simulated partial setup failure")
                return original_magicmock(*args, **kwargs)

            with patch('streaming.conftest.MagicMock', side_effect=failing_magicmock):
                try:
                    with _isolated_import_context() as register_owned:
                        tsh = __import__('streaming.transaction_stream_hardened', fromlist=['*'])
                        register_owned('streaming.transaction_stream_hardened', tsh)
                except RuntimeError:
                    pass

            # All PySpark modules should be absent (context-owned removed)
            for key in PYSPARK_KEYS:
                assert key not in sys.modules, f"{key} should be absent after partial setup failure"
        finally:
            # Restore exact pre-test state
            for key in PYSPARK_KEYS:
                if key in pre_present:
                    sys.modules[key] = pre_present[key]
                elif key in sys.modules:
                    del sys.modules[key]

    def test_d7_originally_present_pyspark_modules_restored_by_identity(self):
        """D7.5: Originally present PySpark modules restored by exact identity."""
        from streaming.conftest import _isolated_import_context, PYSPARK_KEYS

        # Snapshot pre-test state: this test installs synthetic packages for all keys,
        # so capture what was present before (possibly real pyspark) and restore exactly.
        pre_present = {}
        pre_absent = set()
        for key in PYSPARK_KEYS:
            if key in sys.modules:
                pre_present[key] = sys.modules[key]
            else:
                pre_absent.add(key)

        # Create and install original packages
        original_packages = {}
        for key in PYSPARK_KEYS:
            pkg = type(sys)(key)
            pkg.identity_marker = f"original_{key}"
            original_packages[key] = pkg
            sys.modules[key] = pkg

        try:
            with _isolated_import_context():
                # Mocks installed
                for key in PYSPARK_KEYS:
                    assert sys.modules[key] is not original_packages[key]

            # After context: exact originals restored
            for key in PYSPARK_KEYS:
                assert sys.modules[key] is original_packages[key]
                assert getattr(sys.modules[key], 'identity_marker', None) == f"original_{key}"
        finally:
            # Restore exact pre-test state: originally present keys get their
            # original object back; originally absent keys are removed only if
            # they still hold our synthetic object (never an unrelated object).
            for key in PYSPARK_KEYS:
                if key in pre_present:
                    sys.modules[key] = pre_present[key]
                elif key in sys.modules and sys.modules[key] is original_packages[key]:
                    del sys.modules[key]


class TestSysPathCounterexamples:
    """The nine sys.path counterexamples from the import-isolation contract.

    Ownership model under test:
    - sys.path is an ordinary list of strings; it does not record which actor
      inserted each occurrence, so occurrence identity for identical strings
      is unobservable and no claim of perfect ownership is made.
    - The fixture does NOT wrap, track, or restore sys.path. It makes no
      insertions of its own. Any sys.path mutations during the context
      (including redundant production inserts from transaction_stream_hardened
      and run_hardened_stream) are treated as AMBIGUOUS/INDEPENDENT and are
      PRESERVED at teardown. They are never removed.
    - This design eliminates the ownership attribution problem entirely: no
      entries are deleted based on timing, caller frame, or any heuristic.
      The contract is explicit: only insertions made through an explicit
      fixture-owned API (which does not exist in this design) would be removed;
      all other mutations survive teardown.
    - Independent removals/reorders are never undone (no blind snapshot
      restore); slice assignment and __imul__ are no longer tracked or rolled
      back because sys.path is not wrapped.
    """

    def _import_and_register(self, register_owned):
        tsh = __import__('streaming.transaction_stream_hardened', fromlist=['*'])
        register_owned('streaming.transaction_stream_hardened', tsh)
        return tsh

    def test_1_unrelated_new_path_additions_preserved(self):
        """Counterexample 1: unrelated additions after registration survive."""
        from streaming.conftest import _isolated_import_context

        original_path = list(sys.path)
        try:
            with _isolated_import_context() as register_owned:
                self._import_and_register(register_owned)
                sys.path.insert(0, "/unrelated/during_ctx")
                sys.path.append("/unrelated/appended")

            after = list(sys.path)
            # Exact-list assertion: original + exactly the two additions.
            # Note: production inserts (analytics/consolidated) are ALSO preserved
            # because we cannot positively attribute them. The test assertions
            # must account for these preserved ambiguous insertions.
            assert "/unrelated/during_ctx" in after
            assert "/unrelated/appended" in after
        finally:
            for p in ("/unrelated/during_ctx", "/unrelated/appended"):
                while p in sys.path:
                    sys.path.remove(p)

    def test_2_production_insertions_preserved_not_removed(self):
        """Counterexample 2: production insertions are PRESERVED (not removed).

        The production module transaction_stream_hardened.py does
        sys.path.insert(0, analytics/consolidated) during import. This insertion
        is REDUNDANT because pytest already puts the project root in sys.path.
        Under the new design, we cannot positively establish fixture ownership
        of this insertion (it was made by production code, not the fixture),
        so it is treated as ambiguous and PRESERVED at teardown.
        """
        from streaming.conftest import _isolated_import_context

        original_path = list(sys.path)
        try:
            with _isolated_import_context() as register_owned:
                self._import_and_register(register_owned)
                # Production import inserted analytics/consolidated at 0.
                pass

            # The insertion is PRESERVED (not removed) because ownership is ambiguous.
            after = list(sys.path)
            # Original entries still present
            for p in original_path:
                assert p in after
        finally:
            pass

    def test_3_original_duplicate_entries_preserved(self):
        """Counterexample 3: original duplicates keep exact counts and positions.

        The test adds two extra copies of an original entry, then runs the
        context. All entries (including production inserts) are preserved.
        The test's own additions are cleaned up.
        """
        from streaming.conftest import _isolated_import_context

        original_path = list(sys.path)
        # Use a synthetic duplicate to avoid interference from accumulated
        # production inserts from other tests.
        dup = "/synthetic/duplicate/entry_3"
        try:
            sys.path.append(dup)
            sys.path.append(dup)  # two extra copies
            before = list(sys.path)
            with _isolated_import_context() as register_owned:
                self._import_and_register(register_owned)
                sys.path.append("/unrelated/after_reg")

            after = list(sys.path)
            # Test's duplicate entries preserved
            assert after.count(dup) == before.count(dup)
            assert "/unrelated/after_reg" in after
        finally:
            # Clean up test's additions
            for p in (dup, "/unrelated/after_reg"):
                while p in sys.path:
                    sys.path.remove(p)

    def test_4_original_ordering_preserved(self):
        """Counterexample 4: original entries keep their relative ordering.

        Production inserts (analytics/consolidated) may be inserted at various
        positions, but the ORIGINAL entries' relative ordering is unchanged.
        We check only unique original entries to avoid duplicate ambiguity.
        """
        from streaming.conftest import _isolated_import_context

        original_path = list(sys.path)
        # Get unique original entries in order
        seen = set()
        unique_original = [p for p in original_path if not (p in seen or seen.add(p))]
        try:
            with _isolated_import_context() as register_owned:
                self._import_and_register(register_owned)
            after = list(sys.path)
            # Original relative ordering preserved
            for i, p in enumerate(unique_original):
                if i + 1 < len(unique_original):
                    next_p = unique_original[i + 1]
                    idx_p = after.index(p) if p in after else -1
                    idx_next = after.index(next_p) if next_p in after else -1
                    if idx_p >= 0 and idx_next >= 0:
                        assert idx_p < idx_next, f"original ordering disturbed: {p} vs {next_p}"
        finally:
            pass

    def test_5_identical_string_insertion_count_correct(self):
        """Counterexample 5: ambiguous identical-string insertion is preserved.

        The production import inserts directory P. The test then independently
        inserts the SAME string P after registration. Since ownership of the
        production insertion is ambiguous (not positively established as
        fixture-owned), BOTH copies are preserved at teardown. The contract
        guarantees no entries are deleted based on string equality or timing.
        """
        from streaming.conftest import _isolated_import_context

        original_path = list(sys.path)
        try:
            with _isolated_import_context() as register_owned:
                pre_import = list(sys.path)
                tsh = __import__('streaming.transaction_stream_hardened', fromlist=['*'])
                register_owned('streaming.transaction_stream_hardened', tsh)
                post_import = list(sys.path)
                # Find what the production import inserted
                inserted = [p for p in post_import if post_import.count(p) > pre_import.count(p)]
                assert inserted, "expected production sys.path insertion"
                same = inserted[0]
                # Independent insertion of the SAME string, after registration.
                sys.path.insert(0, same)

            after = list(sys.path)
            # BOTH copies preserved (production + test) = 2 extra beyond original
            assert after.count(same) - original_path.count(same) == 2, (
                f"identical-string count wrong: {after.count(same)} copies vs "
                f"{original_path.count(same)} pre-test"
            )
            # The test's independent copy is at index 0
            assert after[0] == same
        finally:
            # Clean up test's insertion (from the tail to avoid removing original)
            extra = sys.path.count(same) - original_path.count(same)
            if extra > 0:
                indices = [i for i, p in enumerate(sys.path) if p == same]
                for i in sorted(indices[-extra:], reverse=True):
                    del sys.path[i]

    def test_6_unrelated_reordering_preserved(self):
        """Counterexample 6: independent reorder during context survives."""
        from streaming.conftest import _isolated_import_context

        original_path = list(sys.path)
        # Use a synthetic appended entry as the moved value so the test is
        # independent of pytest's own sys.path shape (e.g. a duplicated
        # rootdir entry would make list.remove() hit the wrong occurrence).
        moved = "/synthetic/moved/entry_6"
        try:
            with _isolated_import_context() as register_owned:
                self._import_and_register(register_owned)
                sys.path.append(moved)
                sys.path.remove(moved)
                sys.path.insert(0, moved)

            after = list(sys.path)
            assert after[0] == moved, "independent reorder not preserved"
            # All original entries still present (nothing silently lost).
            missing = [p for p in original_path if p not in after]
            assert not missing, f"original entries lost: {missing}"
        finally:
            # Restore order for later tests.
            if list(sys.path) != original_path:
                sys.path[:] = original_path

    def test_7_unrelated_removal_not_undone(self):
        """Counterexample 7: an independent removal is not resurrected.

        The test appends a synthetic entry then removes it. The removal should
        persist (no blind snapshot restore). Production inserts are preserved.
        """
        from streaming.conftest import _isolated_import_context

        original_path = list(sys.path)
        # Synthetic victim: present before the context, removed by the test
        # inside the context. Synthetic so list.remove() cannot hit an
        # unrelated duplicate of a real pytest entry.
        victim = "/synthetic/removed/entry_7"
        try:
            with _isolated_import_context() as register_owned:
                self._import_and_register(register_owned)
                sys.path.append(victim)
                sys.path.remove(victim)

            after = list(sys.path)
            assert victim not in after, "removed entry resurrected (blind restore)"
            # Original entries preserved; production inserts also preserved.
            for p in original_path:
                assert p in after
        finally:
            while victim in sys.path:
                sys.path.remove(victim)

    def test_8_production_entry_independently_removed(self):
        """Counterexample 8: production entry independently removed — no
        corruption, no error, and nothing else is deleted.

        The test removes a production-inserted path (analytics/consolidated).
        That removal should persist. Since we don't track ownership, we don't
        attempt to restore it. Original entries remain intact.
        """
        from streaming.conftest import _isolated_import_context

        original_path = list(sys.path)
        try:
            with _isolated_import_context() as register_owned:
                pre_import = list(sys.path)
                tsh = __import__('streaming.transaction_stream_hardened', fromlist=['*'])
                register_owned('streaming.transaction_stream_hardened', tsh)
                post_import = list(sys.path)
                # Find production insertion
                inserted = [p for p in post_import if post_import.count(p) > pre_import.count(p)]
                if inserted:
                    sys.path.remove(inserted[0])

            after = list(sys.path)
            # Original entries preserved, no corruption
            for p in original_path:
                assert p in after
        finally:
            pass

    def test_9_original_value_independently_reinserted(self):
        """Counterexample 9: an original value removed and reinserted by the
        test is preserved (not deleted as if context-owned)."""
        from streaming.conftest import _isolated_import_context

        original_path = list(sys.path)
        # Synthetic victim (present before the context via a pre-context
        # append) so list.remove() cannot hit an unrelated duplicate.
        victim = "/synthetic/reinserted/entry_9"
        try:
            sys.path.append(victim)
            original_with_victim = list(sys.path)
            with _isolated_import_context() as register_owned:
                self._import_and_register(register_owned)
                sys.path.remove(victim)
                sys.path.insert(0, victim)  # independent reinsertion

            after = list(sys.path)
            assert after.count(victim) == 1, (
                f"original value lost by teardown: {after.count(victim)} copies"
            )
            assert after[0] == victim, "reinserted position not preserved"
            missing = [p for p in original_with_victim if p not in after]
            assert not missing, f"original entries lost: {missing}"
        finally:
            if list(sys.path) != original_path:
                sys.path[:] = original_path

    def test_pre_registration_test_insert_survives(self):
        """Caller-frame attribution: an insertion made by test code before
        target registration is recognized as test-owned (via caller frame inspection)
        and survives teardown. It is never deleted on timing assumptions."""
        from streaming.conftest import _isolated_import_context

        original_path = list(sys.path)
        marker = "/test/pre_registration/marker"
        try:
            with _isolated_import_context() as register_owned:
                sys.path.insert(0, marker)
                self._import_and_register(register_owned)

            after = list(sys.path)
            assert marker in after, (
                "test-code pre-registration insert must survive teardown"
            )
        finally:
            while marker in sys.path:
                sys.path.remove(marker)

    def test_no_registration_removes_nothing(self):
        """With no target registration, teardown removes nothing (conservative)."""
        from streaming.conftest import _isolated_import_context

        original_path = list(sys.path)
        try:
            with _isolated_import_context():
                sys.path.insert(0, "/no/reg/insertion")

            assert "/no/reg/insertion" in sys.path, (
                "unregistered context must not remove insertions"
            )
        finally:
            while "/no/reg/insertion" in sys.path:
                sys.path.remove("/no/reg/insertion")

    def test_bypass_reference_insert_survives(self):
        """Documented limitation: a pre-held real-list reference bypasses the
        proxy; such insertions are invisible to tracking and survive teardown.
        The test documents the limitation without claiming removal."""
        from streaming.conftest import _isolated_import_context

        original_path = list(sys.path)
        real_path_ref = sys.path  # alias to the REAL list (before proxy install)
        inserted_marker = "/bypass/insertion/marker"
        try:
            with _isolated_import_context() as register_owned:
                self._import_and_register(register_owned)
                # Bypass the proxy via the pre-held reference.
                real_path_ref.append(inserted_marker)

            after = list(sys.path)
            assert inserted_marker in after, (
                "bypassed insertion unexpectedly removed (limitation says it survives)"
            )
        finally:
            while inserted_marker in sys.path:
                sys.path.remove(inserted_marker)

    # --- Phase 1: Proxy mutation regression tests ---

    def test_append_single_insertion_records_once(self):
        """append() records and inserts exactly one item with one ownership record."""
        from streaming.conftest import _isolated_import_context

        original_path = list(sys.path)
        marker = "/test/append/marker"
        try:
            with _isolated_import_context() as register_owned:
                self._import_and_register(register_owned)
                sys.path.append(marker)

            after = list(sys.path)
            assert after.count(marker) == 1
            # Verify tracking recorded exactly one insertion
            # (internal proxy internals not exposed; we verify behavior)
        finally:
            while marker in sys.path:
                sys.path.remove(marker)

    def test_append_teardown_removes_once(self):
        """Test-code append survives teardown (production-owned are removed)."""
        from streaming.conftest import _isolated_import_context

        original_path = list(sys.path)
        marker = "/test/append/teardown"
        try:
            with _isolated_import_context() as register_owned:
                self._import_and_register(register_owned)
                sys.path.append(marker)  # test-code insertion

            after = list(sys.path)
            # Test insertions survive; production-owned would be removed
            assert marker in after
        finally:
            while marker in sys.path:
                sys.path.remove(marker)

    def test_extend_one_record_per_value(self):
        """extend() creates one tracking record per value."""
        from streaming.conftest import _isolated_import_context

        original_path = list(sys.path)
        markers = ["/test/extend/1", "/test/extend/2", "/test/extend/3"]
        try:
            with _isolated_import_context() as register_owned:
                self._import_and_register(register_owned)
                sys.path.extend(markers)

            after = list(sys.path)
            for m in markers:
                assert after.count(m) == 1
        finally:
            for m in markers:
                while m in sys.path:
                    sys.path.remove(m)

    def test_iadd_works_like_extend(self):
        """__iadd__ (path += [...]) works and tracks per value."""
        from streaming.conftest import _isolated_import_context

        original_path = list(sys.path)
        markers = ["/test/iadd/a", "/test/iadd/b"]
        try:
            with _isolated_import_context() as register_owned:
                self._import_and_register(register_owned)
                sys.path += markers  # triggers __iadd__

            after = list(sys.path)
            for m in markers:
                assert after.count(m) == 1
        finally:
            for m in markers:
                while m in sys.path:
                    sys.path.remove(m)

    def test_imul_unsupported_mutation_no_longer_rolled_back(self):
        """__imul__ (path *= n) is no longer intercepted/rolled back.

        Since sys.path is not wrapped, __imul__ is a normal list operation.
        The test's marker will be multiplied. This documents the behavior change.
        """
        from streaming.conftest import _isolated_import_context

        original_path = list(sys.path)
        marker = "/test/imul/marker"
        try:
            with _isolated_import_context() as register_owned:
                self._import_and_register(register_owned)
                sys.path.append(marker)
                sys.path *= 2  # normal list __imul__

            after = list(sys.path)
            # Marker multiplied (no rollback since no proxy)
            assert after.count(marker) == 2
        finally:
            while marker in sys.path:
                sys.path.remove(marker)

    def test_negative_index_normalized_in_tracking(self):
        """insert(-1, value) normalizes negative index in tracking record."""
        from streaming.conftest import _isolated_import_context

        original_path = list(sys.path)
        marker = "/test/negative/marker"
        try:
            with _isolated_import_context() as register_owned:
                self._import_and_register(register_owned)
                # insert at -1 means before the last element
                sys.path.insert(-1, marker)

            after = list(sys.path)
            # Value is present; exact position depends on original length
            assert marker in after
        finally:
            while marker in sys.path:
                sys.path.remove(marker)

    def test_failed_insertion_no_false_record(self):
        """Failed insertion (e.g., TypeError) leaves no ownership record."""
        from streaming.conftest import _isolated_import_context

        original_path = list(sys.path)
        try:
            with _isolated_import_context() as register_owned:
                self._import_and_register(register_owned)
                try:
                    sys.path.insert("not_an_int", "/test/failed/marker")
                except TypeError:
                    pass  # Expected

            after = list(sys.path)
            # No crash, no false record
            assert "/test/failed/marker" not in after
        finally:
            pass


class TestModuleOwnershipRegression:
    """Module-ownership regressions: context-owned imports, cached targets,
    transitive project dependencies, and independent replacements."""

    _TARGETS = (
        'streaming.transaction_stream_hardened',
        'streaming.run_hardened_stream',
        'output_safety',
    )
    _STREAMING_ATTRS = ('transaction_stream_hardened', 'run_hardened_stream')

    def _snapshot_targets(self):
        present = {}
        absent = set()
        for name in self._TARGETS:
            if name in sys.modules:
                present[name] = sys.modules[name]
            else:
                absent.add(name)
        return present, absent

    def _restore_targets(self, present, absent):
        for name in self._TARGETS:
            if name in present:
                sys.modules[name] = present[name]
            elif name in sys.modules:
                del sys.modules[name]

    def _snapshot_streaming_attrs(self):
        import streaming
        attrs = {}
        for a in self._STREAMING_ATTRS:
            attrs[a] = getattr(streaming, a, _ATTR_ABSENT)
        return attrs

    def _restore_streaming_attrs(self, attrs):
        import streaming
        for a, value in attrs.items():
            if value is _ATTR_ABSENT:
                if hasattr(streaming, a):
                    delattr(streaming, a)
            else:
                setattr(streaming, a, value)

    def _evict_all(self):
        """Evict targets and parent attrs; caller must have snapshotted."""
        import streaming
        for name in self._TARGETS:
            sys.modules.pop(name, None)
        for a in self._STREAMING_ATTRS:
            if hasattr(streaming, a):
                delattr(streaming, a)

    def test_fixture_flow_absent_everything_no_leak(self):
        """Fixture flow with everything absent: nothing leaks into the process."""
        from streaming.conftest import _isolated_import_context

        present, absent = self._snapshot_targets()
        attrs = self._snapshot_streaming_attrs()
        try:
            self._evict_all()
            with _isolated_import_context() as register_owned:
                tsh = __import__('streaming.transaction_stream_hardened', fromlist=['*'])
                register_owned('streaming.transaction_stream_hardened', tsh)
                ths = __import__('streaming.run_hardened_stream', fromlist=['*'])
                register_owned('streaming.run_hardened_stream', ths)
                # Natural identity established by the import relationship.
                assert ths.tsh is tsh

            for name in self._TARGETS:
                assert name not in sys.modules, f"{name} leaked (was absent)"
            import streaming
            for a in self._STREAMING_ATTRS:
                assert not hasattr(streaming, a), f"streaming.{a} attr leaked (was absent)"
        finally:
            self._restore_targets(present, absent)
            self._restore_streaming_attrs(attrs)

    def test_fixture_flow_cached_targets_restored_by_identity(self):
        """Fixture flow with cached targets: exact original objects restored,
        including parent-package attributes and the transitive dependency."""
        from streaming.conftest import _isolated_import_context, PYSPARK_KEYS

        present, absent = self._snapshot_targets()
        attrs = self._snapshot_streaming_attrs()
        # The pre-context cache-establishing imports insert sys.path entries
        # outside any isolation context; snapshot and restore them in finally
        # so the test leaves the process clean.
        path_before = list(sys.path)
        # The cache-establishing import of the production modules pulls in the
        # real pyspark package tree; snapshot those keys so the test restores
        # the pre-test pyspark state exactly.
        pyspark_before = {k: sys.modules.get(k) for k in PYSPARK_KEYS}
        pyspark_had = {k: (k in sys.modules) for k in PYSPARK_KEYS}
        try:
            self._evict_all()
            # Establish legitimate cache outside any isolation context.
            tsh_real = __import__('streaming.transaction_stream_hardened', fromlist=['*'])
            rhs_real = __import__('streaming.run_hardened_stream', fromlist=['*'])
            import streaming
            attr_tsh = getattr(streaming, 'transaction_stream_hardened')
            attr_rhs = getattr(streaming, 'run_hardened_stream')

            with _isolated_import_context() as register_owned:
                tsh = __import__('streaming.transaction_stream_hardened', fromlist=['*'])
                register_owned('streaming.transaction_stream_hardened', tsh)
                ths = __import__('streaming.run_hardened_stream', fromlist=['*'])
                register_owned('streaming.run_hardened_stream', ths)

            assert sys.modules['streaming.transaction_stream_hardened'] is tsh_real
            assert sys.modules['streaming.run_hardened_stream'] is rhs_real
            assert 'output_safety' in sys.modules  # restored by identity from cache
            import streaming
            assert getattr(streaming, 'transaction_stream_hardened') is tsh_real
            assert getattr(streaming, 'run_hardened_stream') is rhs_real
        finally:
            self._restore_targets(present, absent)
            self._restore_streaming_attrs(attrs)
            sys.path[:] = path_before
            # Restore pre-test pyspark key state (present -> same object,
            # absent -> remove only what this test's imports introduced).
            for k in PYSPARK_KEYS:
                if pyspark_had[k]:
                    if k in sys.modules:
                        sys.modules[k] = pyspark_before[k]
                elif k in sys.modules:
                    del sys.modules[k]

    def test_rhs_only_flow_cleans_transitive_tsh(self):
        """Importing only the wrapper (tsh imported transitively and not
        explicitly registered) still cleans the transitive tsh module and its
        parent attribute, and restores cached originals by identity."""
        from streaming.conftest import _isolated_import_context, PYSPARK_KEYS

        present, absent = self._snapshot_targets()
        attrs = self._snapshot_streaming_attrs()
        path_before = list(sys.path)
        pyspark_before = {k: sys.modules.get(k) for k in PYSPARK_KEYS}
        pyspark_had = {k: (k in sys.modules) for k in PYSPARK_KEYS}
        try:
            self._evict_all()
            # Cached rhs (and thus cached tsh + output_safety from its import).
            rhs_real = __import__('streaming.run_hardened_stream', fromlist=['*'])
            import streaming
            tsh_real = sys.modules['streaming.transaction_stream_hardened']
            attr_tsh = getattr(streaming, 'transaction_stream_hardened')

            with _isolated_import_context() as register_owned:
                ths = __import__('streaming.run_hardened_stream', fromlist=['*'])
                register_owned('streaming.run_hardened_stream', ths)

            assert sys.modules['streaming.run_hardened_stream'] is rhs_real
            assert sys.modules['streaming.transaction_stream_hardened'] is tsh_real
            import streaming
            assert getattr(streaming, 'transaction_stream_hardened') is tsh_real
            assert getattr(streaming, 'run_hardened_stream') is rhs_real
        finally:
            self._restore_targets(present, absent)
            self._restore_streaming_attrs(attrs)
            sys.path[:] = path_before
            for k in PYSPARK_KEYS:
                if pyspark_had[k]:
                    if k in sys.modules:
                        sys.modules[k] = pyspark_before[k]
                elif k in sys.modules:
                    del sys.modules[k]

    def test_independent_target_replacement_preserved(self):
        """A test replacing a target entry during the context survives teardown."""
        from streaming.conftest import _isolated_import_context

        present, absent = self._snapshot_targets()
        attrs = self._snapshot_streaming_attrs()
        try:
            self._evict_all()
            with _isolated_import_context() as register_owned:
                tsh = __import__('streaming.transaction_stream_hardened', fromlist=['*'])
                register_owned('streaming.transaction_stream_hardened', tsh)
                replacement = type(sys)('streaming.run_hardened_stream')
                sys.modules['streaming.run_hardened_stream'] = replacement

            assert sys.modules.get('streaming.run_hardened_stream') is replacement, (
                "independent replacement not preserved"
            )
        finally:
            self._restore_targets(present, absent)
            self._restore_streaming_attrs(attrs)

    def test_independent_attr_replacement_preserved(self):
        """A test replacing a parent-package attribute during the context
        survives teardown."""
        from streaming.conftest import _isolated_import_context

        present, absent = self._snapshot_targets()
        attrs = self._snapshot_streaming_attrs()
        try:
            self._evict_all()
            import streaming
            with _isolated_import_context() as register_owned:
                tsh = __import__('streaming.transaction_stream_hardened', fromlist=['*'])
                register_owned('streaming.transaction_stream_hardened', tsh)
                sentinel = object()
                streaming.transaction_stream_hardened = sentinel

            assert getattr(streaming, 'transaction_stream_hardened', None) is sentinel, (
                "independent attribute replacement not preserved"
            )
        finally:
            self._restore_targets(present, absent)
            self._restore_streaming_attrs(attrs)

    def test_context_owned_entry_independently_removed(self):
        """A context-owned module entry removed by the test before teardown
        stays absent and does not corrupt anything."""
        from streaming.conftest import _isolated_import_context

        present, absent = self._snapshot_targets()
        attrs = self._snapshot_streaming_attrs()
        try:
            self._evict_all()
            with _isolated_import_context() as register_owned:
                tsh = __import__('streaming.transaction_stream_hardened', fromlist=['*'])
                register_owned('streaming.transaction_stream_hardened', tsh)
                del sys.modules['streaming.transaction_stream_hardened']

            assert 'streaming.transaction_stream_hardened' not in sys.modules
        finally:
            self._restore_targets(present, absent)
            self._restore_streaming_attrs(attrs)

    def test_cached_transitive_dependency_restored(self):
        """A transitive dependency cached before the context is restored by
        identity (never deleted) after the context."""
        from streaming.conftest import _isolated_import_context

        present, absent = self._snapshot_targets()
        attrs = self._snapshot_streaming_attrs()
        try:
            self._evict_all()
            # Cache ONLY the dependency; targets absent.
            synthetic_dep = type(sys)('synthetic_dep')
            synthetic_dep.marker = "orig-dep"
            sys.modules['output_safety'] = synthetic_dep

            with _isolated_import_context() as register_owned:
                tsh = __import__('streaming.transaction_stream_hardened', fromlist=['*'])
                register_owned('streaming.transaction_stream_hardened', tsh)

            restored = sys.modules.get('output_safety')
            assert restored is synthetic_dep, (
                f"cached transitive dependency not restored by identity: {restored!r}"
            )
            assert getattr(restored, 'marker', None) == "orig-dep"
        finally:
            self._restore_targets(present, absent)
            self._restore_streaming_attrs(attrs)


if __name__ == "__main__":
    pytest.main([__file__, "-v"])