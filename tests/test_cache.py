import duckdb
import pandas as pd
import pytest

from ontario_data.cache import CacheManager, InvalidQueryError


@pytest.fixture
def cache(tmp_path):
    db_path = str(tmp_path / "test.duckdb")
    mgr = CacheManager(db_path)
    mgr.initialize()
    return mgr


class TestExtensionLoading:
    """T2: start-up must not try to download what is already available."""

    def test_builtin_extension_loads_without_install(self, tmp_path, monkeypatch):
        attempts = []
        monkeypatch.setattr(
            CacheManager, "_install_extension",
            staticmethod(lambda conn, name: attempts.append(name)),
        )
        conn = duckdb.connect(str(tmp_path / "ext.duckdb"))
        try:
            assert CacheManager._load_extension(conn, "json") is True
        finally:
            conn.close()
        assert attempts == []

    def test_missing_extension_is_installed_once_then_reported(self, tmp_path, monkeypatch):
        attempts = []

        def failing_install(conn, name):
            attempts.append(name)
            raise duckdb.IOException("offline")

        monkeypatch.setattr(CacheManager, "_install_extension", staticmethod(failing_install))
        conn = duckdb.connect(str(tmp_path / "ext.duckdb"))
        try:
            assert CacheManager._load_extension(conn, "no_such_extension_xyz") is False
        finally:
            conn.close()
        assert attempts == ["no_such_extension_xyz"]

    def test_initialize_records_loaded_extensions(self, cache):
        assert "json" in cache._extensions
        assert cache.has_spatial_extension == ("spatial" in cache._extensions)


class TestInitialization:
    def test_creates_metadata_tables(self, cache):
        tables = cache.execute_sql(
            "SELECT table_name FROM information_schema.tables WHERE table_schema='main'"
        )
        table_names = [t[0] for t in tables]
        assert "_cache_metadata" in table_names
        assert "_dataset_metadata" in table_names

    def test_idempotent_init(self, cache):
        cache.initialize()  # Should not raise
        tables = cache.execute_sql(
            "SELECT count(*) FROM information_schema.tables WHERE table_name='_cache_metadata'"
        )
        assert tables[0][0] == 1


class TestStoreDataFrame:
    def test_store_and_retrieve(self, cache):
        df = pd.DataFrame({"name": ["Alice", "Bob"], "age": [30, 25]})
        cache.store_resource("r1", "ds1", "test_table", df, "http://example.com/data.csv")

        result = cache.query("SELECT * FROM test_table ORDER BY name")
        assert len(result) == 2
        assert [r["name"] for r in result] == ["Alice", "Bob"]

    def test_metadata_recorded(self, cache):
        df = pd.DataFrame({"x": [1, 2, 3]})
        cache.store_resource("r1", "ds1", "tbl", df, "http://example.com")

        meta = cache.get_resource_meta("r1")
        assert meta is not None
        assert meta["row_count"] == 3

    def test_force_refresh_replaces(self, cache):
        df1 = pd.DataFrame({"x": [1]})
        df2 = pd.DataFrame({"x": [1, 2, 3]})
        cache.store_resource("r1", "ds1", "tbl", df1, "http://example.com")
        cache.store_resource("r1", "ds1", "tbl", df2, "http://example.com")

        result = cache.execute_sql("SELECT count(*) FROM tbl")
        assert result[0][0] == 3

    def test_strips_whitespace_from_column_names(self, cache):
        """Columns with leading/trailing spaces are normalized at storage time."""
        df = pd.DataFrame([{"  Count  ": 1, " Name ": "Alice"}])
        cache.store_resource("res_ws1", "ds1", "test_ws", df, "http://example.com")
        rows = cache.query("SELECT * FROM test_ws")
        assert rows[0] == {"Count": 1, "Name": "Alice"}

    def test_strips_whitespace_does_not_alter_internal_content(self, cache):
        """Whitespace inside column values is left unchanged."""
        df = pd.DataFrame([{"Name": "  Alice  "}])
        cache.store_resource("res_ws2", "ds1", "test_ws2", df, "http://example.com")
        rows = cache.query("SELECT Name FROM test_ws2")
        assert rows[0]["Name"] == "  Alice  "

    def test_detects_scientific_notation_numerics(self, cache):
        """Columns with scientific notation strings are cast to DOUBLE."""
        df = pd.DataFrame([
            {"measurement": "1.23e-5", "label": "trace"},
            {"measurement": "4.56E+10", "label": "large"},
            {"measurement": "7.89e0", "label": "unit"},
        ])
        cache.store_resource("res_sci", "ds1", "test_sci", df, "http://example.com")
        rows = cache.query('SELECT measurement FROM test_sci WHERE measurement < 0.001')
        assert len(rows) == 1
        assert abs(rows[0]["measurement"] - 1.23e-5) < 1e-10


class TestAwkwardColumnNames:
    """B5: headers are not always tidy strings."""

    def test_integer_headers(self, cache):
        # e.g. a spreadsheet with year columns; str.strip raised TypeError on these.
        df = pd.DataFrame({"region": ["a", "b"], 2020: [1, 2], 2021: [3, 4]})
        cache.store_resource("r_int", "ds1", "t_int", df, "http://example.com")
        rows = cache.query('SELECT region, "2020", "2021" FROM t_int ORDER BY region')
        assert rows == [{"region": "a", "2020": 1, "2021": 3}, {"region": "b", "2020": 2, "2021": 4}]

    def test_mixed_header_types_are_stripped(self, cache):
        df = pd.DataFrame({" name ": ["a"], 1.5: [1], None: [2]})
        cache.store_resource("r_mix", "ds1", "t_mix", df, "http://example.com")
        assert [c[0] for c in cache.execute_sql("DESCRIBE t_mix")] == ["name", "1.5", "None"]

    def test_caller_dataframe_is_not_mutated(self, cache):
        df = pd.DataFrame({2020: [1], " x ": [2]})
        cache.store_resource("r_mut", "ds1", "t_mut", df, "http://example.com")
        assert list(df.columns) == [2020, " x "]

    def test_double_quote_in_column_name(self, cache):
        # Broke _detect_numeric_varchars: the name was interpolated unescaped.
        df = pd.DataFrame({'height (5\'10")': ["1", "2"], 'say "hi"': ["x", "y"]})
        notes = cache.store_resource("r_q", "ds1", "t_q", df, "http://example.com")
        types = {c[0]: str(c[1]) for c in cache.execute_sql("DESCRIBE t_q")}
        assert types == {'height (5\'10")': "DOUBLE", 'say "hi"': "VARCHAR"}
        assert [n["column"] for n in notes] == ['height (5\'10")']
        assert cache.query('SELECT "say ""hi""" AS v FROM t_q ORDER BY 1') == [{"v": "x"}, {"v": "y"}]

    def test_double_quote_in_table_name(self, cache):
        df = pd.DataFrame({"a": [1]})
        cache.store_resource("r_tq", "ds1", 'ds_we"ird', df, "http://example.com")
        assert cache.query('SELECT a FROM "ds_we""ird"') == [{"a": 1}]
        cache.store_resource("r_tq", "ds1", 'ds_we"ird', pd.DataFrame({"a": [2]}), "http://example.com")
        assert cache.query('SELECT a FROM "ds_we""ird"') == [{"a": 2}]
        cache.remove_resource("r_tq")
        assert cache.execute_sql("SELECT count(*) FROM duckdb_tables() WHERE table_name LIKE 'ds_we%'")[0][0] == 0


def _col_types(cache, table):
    return {c[0]: str(c[1]) for c in cache.execute_sql(f'DESCRIBE "{table}"')}


class TestLosslessAutoCast:
    """B4: a text column is cast to DOUBLE only if nothing is lost by it."""

    def test_suppression_markers_are_not_nulled(self, cache):
        # 9 of 10 numeric (> the old 80% threshold): "<5" used to become NULL.
        values = [str(n) for n in range(10, 100, 10)] + ["<5"]
        df = pd.DataFrame({"cases": values, "region": list("abcdefghij")})
        notes = cache.store_resource("r_sup", "ds1", "t_sup", df, "http://example.com")

        assert "VARCHAR" in _col_types(cache, "t_sup")["cases"]
        stored = [r[0] for r in cache.execute_sql("SELECT cases FROM t_sup")]
        assert sorted(stored) == sorted(values)
        note = next(n for n in notes if n["column"] == "cases")
        assert note["action"] == "kept_as_text"
        assert "1 of 10" in note["reason"]
        assert "'<5'" in note["reason"]

    @pytest.mark.parametrize("marker", ["n/a", "*", "-", "..", "x"])
    def test_other_markers_keep_column_as_text(self, cache, marker):
        values = ["1", "2", "3", "4", "5", "6", "7", "8", "9", marker]
        cache.store_resource("r_m", "ds1", "t_m", pd.DataFrame({"v": values}), "http://example.com")
        assert "VARCHAR" in _col_types(cache, "t_m")["v"]
        assert cache.execute_sql("SELECT count(*) FROM t_m WHERE v = ?", [marker])[0][0] == 1

    def test_non_numeric_value_beyond_first_100_rows_is_seen(self, cache):
        # The old detector looked at 100 distinct values only.
        values = [str(n) for n in range(5000)] + ["n/a"]
        cache.store_resource("r_big", "ds1", "t_big", pd.DataFrame({"v": values}), "http://example.com")
        assert "VARCHAR" in _col_types(cache, "t_big")["v"]
        assert cache.execute_sql("SELECT count(*) FROM t_big WHERE v = 'n/a'")[0][0] == 1

    def test_leading_zeros_are_preserved(self, cache):
        df = pd.DataFrame({"postal_prefix": ["00123", "04567", "10001"], "n": ["1", "2", "3"]})
        notes = cache.store_resource("r_lz", "ds1", "t_lz", df, "http://example.com")

        types = _col_types(cache, "t_lz")
        assert "VARCHAR" in types["postal_prefix"]
        assert types["n"] == "DOUBLE"
        stored = [r[0] for r in cache.execute_sql("SELECT postal_prefix FROM t_lz ORDER BY 1")]
        assert stored == ["00123", "04567", "10001"]
        note = next(n for n in notes if n["column"] == "postal_prefix")
        assert note["action"] == "kept_as_text"
        assert "leading zeros" in note["reason"]

    def test_long_ids_are_not_rounded(self, cache):
        """Validator finding: 20-digit IDs were cast to DOUBLE and lost their low digits."""
        ids = [str(12345678901234567000 + i) for i in range(5000)]
        notes = cache.store_resource("r_id", "ds1", "t_id", pd.DataFrame({"id": ids}), "http://example.com")

        assert "VARCHAR" in _col_types(cache, "t_id")["id"]
        assert cache.execute_sql("SELECT count(DISTINCT id) FROM t_id")[0][0] == 5000
        assert cache.execute_sql("SELECT id FROM t_id WHERE id = '12345678901234567890'") == [("12345678901234567890",)]
        assert notes[0]["action"] == "kept_as_text"
        assert "more than 15 digits" in notes[0]["reason"]

    @pytest.mark.parametrize("values, cast", [
        (["123456789012345", "1"], True),            # 15 digits: exact in a DOUBLE
        (["1234567890123456", "1"], False),          # 16 digits
        (["9007199254740993", "2"], False),          # 2**53 + 1
        (["-12345678901234567890"], False),
        (["1,234,567,890,123,456,789"], False),      # long even with separators
        (["1234567890123456.5"], False),
        (["0.30000000000000004", "1.1"], True),      # long fraction is float noise
        (["1e400", "1"], False),                     # would become infinity
    ])
    def test_digit_limit(self, cache, values, cast):
        cache.store_resource("r_dl", "ds1", "t_dl", pd.DataFrame({"v": values}), "http://example.com")
        assert (_col_types(cache, "t_dl")["v"] == "DOUBLE") is cast
        if not cast:
            assert sorted(r[0] for r in cache.execute_sql("SELECT v FROM t_dl")) == sorted(values)

    def test_zero_leading_comma_group_is_not_a_thousands_number(self, cache):
        """Validator finding: "0,123" matched the thousands pattern and became 123.0."""
        values = ["0,123", "0,456", "1,234"] * 1000
        notes = cache.store_resource("r_zc", "ds1", "t_zc", pd.DataFrame({"v": values}), "http://example.com")

        assert "VARCHAR" in _col_types(cache, "t_zc")["v"]
        assert cache.execute_sql("SELECT count(*) FROM t_zc WHERE v = '0,123'")[0][0] == 1000
        assert notes[0]["action"] == "kept_as_text"
        assert "start with a zero" in notes[0]["reason"]
        assert "decimal comma" in notes[0]["reason"]

    @pytest.mark.parametrize("values", [["0,123"], ["0,5", "1,5"], ["00,123"], ["1,23"], ["12,34,567"]])
    def test_invalid_comma_formats_stay_text(self, cache, values):
        cache.store_resource("r_ic", "ds1", "t_ic", pd.DataFrame({"v": values}), "http://example.com")
        assert "VARCHAR" in _col_types(cache, "t_ic")["v"]
        assert sorted(r[0] for r in cache.execute_sql("SELECT v FROM t_ic")) == sorted(values)

    def test_zero_point_values_are_not_leading_zeros(self, cache):
        df = pd.DataFrame({"rate": ["0.5", "0", "-0.25", "10.0"]})
        cache.store_resource("r_z", "ds1", "t_z", df, "http://example.com")
        assert _col_types(cache, "t_z")["rate"] == "DOUBLE"
        assert [r[0] for r in cache.execute_sql("SELECT rate FROM t_z ORDER BY 1")] == [-0.25, 0.0, 0.5, 10.0]

    def test_clean_column_is_cast_and_recorded(self, cache):
        df = pd.DataFrame({"amount": ["1,234", "2,000,000.5", "7"], "name": ["a", "b", "c"]})
        notes = cache.store_resource("r_ok", "ds1", "t_ok", df, "http://example.com")

        assert _col_types(cache, "t_ok")["amount"] == "DOUBLE"
        assert [r[0] for r in cache.execute_sql("SELECT amount FROM t_ok ORDER BY 1")] == [7.0, 1234.0, 2000000.5]
        assert notes == [{
            "column": "amount",
            "action": "cast_to_double",
            "reason": "all 3 non-blank values are numeric (thousands separators removed)",
        }]

    def test_blank_and_null_values_do_not_block_the_cast(self, cache):
        df = pd.DataFrame({"v": ["1", "", "  ", None, " 2 "]})
        cache.store_resource("r_bl", "ds1", "t_bl", df, "http://example.com")
        assert _col_types(cache, "t_bl")["v"] == "DOUBLE"
        assert cache.execute_sql("SELECT sum(v), count(v), count(*) FROM t_bl")[0] == (3.0, 2, 5)

    def test_plain_text_columns_are_not_reported(self, cache):
        df = pd.DataFrame({"name": ["Alice", "Bob"], "code": ["A1", "B2"]})
        assert cache.store_resource("r_txt", "ds1", "t_txt", df, "http://example.com") == []
        assert cache.get_resource_meta("r_txt")["type_warnings"] is None

    def test_decisions_are_stored_in_type_warnings(self, cache):
        df = pd.DataFrame({"cases": ["1", "2", "3", "4", "5", "6", "7", "8", "9", "<5"], "year": ["2020"] * 10})
        notes = cache.store_resource("r_tw", "ds1", "t_tw", df, "http://example.com")
        assert cache.get_resource_meta("r_tw")["type_warnings"] == notes
        assert {n["column"]: n["action"] for n in notes} == {
            "cases": "kept_as_text", "year": "cast_to_double",
        }


class TestCacheQueries:
    def test_list_cached(self, cache):
        df = pd.DataFrame({"x": [1]})
        cache.store_resource("r1", "ds1", "tbl1", df, "http://example.com/1")
        cache.store_resource("r2", "ds2", "tbl2", df, "http://example.com/2")

        cached = cache.list_cached()
        assert len(cached) == 2

    def test_is_cached(self, cache):
        assert not cache.is_cached("r1")
        df = pd.DataFrame({"x": [1]})
        cache.store_resource("r1", "ds1", "tbl", df, "http://example.com")
        assert cache.is_cached("r1")

    def test_get_table_name(self, cache):
        df = pd.DataFrame({"x": [1]})
        cache.store_resource("r1", "ds1", "my_table", df, "http://example.com")
        assert cache.get_table_name("r1") == "my_table"

    def test_remove_resource(self, cache):
        df = pd.DataFrame({"x": [1]})
        cache.store_resource("r1", "ds1", "tbl", df, "http://example.com")
        cache.remove_resource("r1")
        assert not cache.is_cached("r1")

    def test_cache_stats(self, cache):
        df = pd.DataFrame({"x": range(100)})
        cache.store_resource("r1", "ds1", "tbl", df, "http://example.com")
        stats = cache.get_stats()
        assert stats["table_count"] == 1
        assert stats["total_rows"] == 100


class TestSQLQuery:
    def test_run_sql(self, cache):
        df = pd.DataFrame({"name": ["Alice", "Bob"], "score": [90, 85]})
        cache.store_resource("r1", "ds1", "scores", df, "http://example.com")

        result = cache.query("SELECT name, score FROM scores WHERE score > 87")
        assert len(result) == 1
        assert result[0]["name"] == "Alice"


class TestSemicolonIntegration:
    """Integration tests for semicolon handling through cache.query().
    Pure unit tests for _has_semicolons_outside_strings live in test_sql_safety.py.
    """

    def test_query_cached_allows_semicolons_in_strings(self, cache):
        df = pd.DataFrame({"name": ["Phosphorus; total", "Nitrogen"], "value": [1.0, 2.0]})
        cache.store_resource("r1", "ds1", "params", df, "http://example.com")
        result = cache.query("SELECT * FROM params WHERE name = 'Phosphorus; total'")
        assert len(result) == 1
        assert result[0]["name"] == "Phosphorus; total"

    def test_query_cached_rejects_bare_semicolons(self, cache):
        df = pd.DataFrame({"x": [1]})
        cache.store_resource("r1", "ds1", "tbl", df, "http://example.com")
        with pytest.raises(InvalidQueryError):
            cache.query("SELECT * FROM tbl; DROP TABLE tbl")


class TestEmptyDataFrame:
    def test_store_zero_row_dataframe(self, cache):
        """0-row DataFrames are cached without error; metadata records row_count=0."""
        df = pd.DataFrame({"name": pd.Series([], dtype=str), "value": pd.Series([], dtype=float)})
        cache.store_resource("r_empty", "ds1", "empty_tbl", df, "http://example.com/empty.csv")

        assert cache.is_cached("r_empty")
        meta = cache.get_resource_meta("r_empty")
        assert meta["row_count"] == 0

        rows = cache.query("SELECT * FROM empty_tbl")
        assert rows == []

    def test_store_no_columns_raises(self, cache):
        """DataFrames with no columns are rejected — they produce unusable tables."""
        df = pd.DataFrame()
        with pytest.raises(ValueError, match="no columns"):
            cache.store_resource("r_nocols", "ds1", "nocols_tbl", df, "http://example.com")

    def test_orphaned_table_is_replaced(self, cache):
        """B6: a table without a metadata row must not block the download forever.

        (This used to be test_transaction_rolls_back_on_duplicate_table, which
        asserted that store_resource raises here — the bug itself.)
        """
        cache.execute_sql("CREATE TABLE orphan_tbl (x INTEGER, stale VARCHAR)")
        cache.execute_sql("INSERT INTO orphan_tbl VALUES (99, 'old')")

        cache.store_resource("r_dup", "ds1", "orphan_tbl", pd.DataFrame({"x": [1, 2]}), "http://example.com")

        assert cache.is_cached("r_dup")
        assert cache.query("SELECT * FROM orphan_tbl ORDER BY x") == [{"x": 1}, {"x": 2}]
        # ...and it can be stored again and removed like any other resource.
        cache.store_resource("r_dup", "ds1", "orphan_tbl", pd.DataFrame({"x": [3]}), "http://example.com")
        assert cache.query("SELECT * FROM orphan_tbl") == [{"x": 3}]
        cache.remove_resource("r_dup")
        assert cache.execute_sql("SELECT count(*) FROM duckdb_tables() WHERE table_name = 'orphan_tbl'")[0][0] == 0

    def test_table_owned_by_another_resource_is_not_replaced(self, cache):
        cache.store_resource("r_first", "ds1", "shared_tbl", pd.DataFrame({"x": [1]}), "http://example.com")
        with pytest.raises(ValueError, match="already holds resource 'r_first'"):
            cache.store_resource("r_second", "ds1", "shared_tbl", pd.DataFrame({"x": [2]}), "http://example.com")
        assert cache.query("SELECT * FROM shared_tbl") == [{"x": 1}]
        assert cache.is_cached("r_first")
        assert not cache.is_cached("r_second")

    def test_transaction_rolls_back_on_failure(self, cache, monkeypatch):
        """If storing fails part-way, neither the table nor a metadata row is left."""
        def boom(conn, table_name):
            raise RuntimeError("boom")

        monkeypatch.setattr(CacheManager, "_detect_numeric_varchars", staticmethod(boom))
        with pytest.raises(RuntimeError, match="boom"):
            cache.store_resource("r_fail", "ds1", "fail_tbl", pd.DataFrame({"x": [1]}), "http://example.com")

        assert not cache.is_cached("r_fail")
        assert cache.execute_sql("SELECT count(*) FROM duckdb_tables() WHERE table_name = 'fail_tbl'")[0][0] == 0

    def test_failed_refresh_keeps_previous_data(self, cache, monkeypatch):
        cache.store_resource("r_keep", "ds1", "keep_tbl", pd.DataFrame({"x": [1]}), "http://example.com")

        def boom(conn, table_name):
            raise RuntimeError("boom")

        monkeypatch.setattr(CacheManager, "_detect_numeric_varchars", staticmethod(boom))
        with pytest.raises(RuntimeError):
            cache.store_resource("r_keep", "ds1", "keep_tbl", pd.DataFrame({"x": [2]}), "http://example.com")
        assert cache.is_cached("r_keep")
        assert cache.query("SELECT * FROM keep_tbl") == [{"x": 1}]


class TestDatasetMetadata:
    def test_store_and_get_metadata(self, cache):
        meta = {"id": "ds1", "title": "Test", "organization": {"name": "health"}}
        cache.store_dataset_metadata("ds1", meta, portal="ontario")
        result = cache.get_dataset_metadata("ds1", portal="ontario")
        assert result["title"] == "Test"


class TestConcurrentConnections:
    """Connections to one file share a DuckDB instance within a process, and the
    sandbox settings (external access, memory limit, locked configuration) are
    instance-wide. Since I1 moved cache work to threads, connections must not
    overlap."""

    @pytest.fixture
    def big(self, cache):
        cache.store_resource("r1", "ds1", "ds_numbers", pd.DataFrame({"n": range(1000)}), "http://x/r1")
        return cache

    def test_parallel_sandboxed_queries(self, big):
        import threading

        barrier = threading.Barrier(4)
        results, errors = [], []

        def worker():
            try:
                barrier.wait(timeout=5)
                for _ in range(5):
                    rows, _fields = big.query_with_meta('SELECT SUM(n) AS s FROM "ds_numbers"')
                    results.append(rows[0]["s"])
            except Exception as exc:  # noqa: BLE001 - collected and asserted below
                errors.append(exc)

        threads = [threading.Thread(target=worker) for _ in range(4)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=30)

        assert errors == []
        assert results == [499500] * 20

    def test_store_while_sandboxed_queries_run(self, big):
        """Three queries hold sandboxed connections while another thread stores a resource."""
        import threading

        errors, sums = [], []
        stop = threading.Event()
        inside_sandbox = threading.Event()
        real_sandbox = big._connect_sandboxed

        def signalling_sandbox():
            ctx = real_sandbox()
            conn = ctx.__enter__()
            inside_sandbox.set()

            class _Wrapped:
                def __enter__(self):
                    return conn

                def __exit__(self, *exc):
                    return ctx.__exit__(*exc)

            return _Wrapped()

        big._connect_sandboxed = signalling_sandbox

        def reader():
            try:
                while not stop.is_set():
                    rows, _fields = big.query_with_meta('SELECT SUM(n) AS s FROM "ds_numbers"')
                    sums.append(rows[0]["s"])
            except Exception as exc:  # noqa: BLE001 - collected and asserted below
                errors.append(exc)

        readers = [threading.Thread(target=reader) for _ in range(3)]
        for t in readers:
            t.start()
        try:
            assert inside_sandbox.wait(timeout=10)
            for i in range(5):
                big.store_resource(f"w{i}", "ds2", f"ds_written_{i}", pd.DataFrame({"v": [i, i + 1]}), "http://x/w")
        finally:
            stop.set()
            for t in readers:
                t.join(timeout=30)

        assert errors == []
        assert sums and set(sums) == {499500}
        for i in range(5):
            assert big.query(f'SELECT v FROM "ds_written_{i}" ORDER BY v') == [{"v": i}, {"v": i + 1}]

    def test_trusted_connection_after_sandbox_is_unrestricted(self, big):
        """The sandbox must not leak into the next trusted connection."""
        big.query('SELECT 1 AS one')
        with big._connect() as conn:
            assert conn.execute("SELECT current_setting('enable_external_access')").fetchone()[0] is True
            assert conn.execute("SELECT current_setting('lock_configuration')").fetchone()[0] is False

    def test_lock_is_released_after_errors_and_timeouts(self, big, monkeypatch):
        with pytest.raises(duckdb.Error):
            big.query("SELECT * FROM no_such_table_here")
        monkeypatch.setattr(CacheManager, "QUERY_TIMEOUT", 0.3)
        with pytest.raises(InvalidQueryError, match="timeout"):
            big.query("SELECT COUNT(*) FROM range(1000000) a, range(1000000) b")

        import threading

        got = []
        t = threading.Thread(target=lambda: got.append(big.query('SELECT COUNT(*) AS c FROM "ds_numbers"')))
        t.start()
        t.join(timeout=10)
        assert got == [[{"c": 1000}]]

    def test_same_thread_nesting_does_not_deadlock(self, big):
        with big._connect() as outer, big._connect() as inner:
            assert outer.execute("SELECT 1").fetchone() == inner.execute("SELECT 1").fetchone()
