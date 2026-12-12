import pytest

from ontario_data.cache import CacheManager, _has_semicolons_outside_strings, _validate_sql
from ontario_data.utils import InvalidQueryError


class TestSemicolonDetection:
    """Test SQL-standard '' escaping in semicolon detection."""

    def test_no_semicolon(self):
        assert _has_semicolons_outside_strings("SELECT 1") is False

    def test_semicolon_outside_string(self):
        assert _has_semicolons_outside_strings("SELECT 1; DROP TABLE x") is True

    def test_semicolon_inside_string(self):
        assert _has_semicolons_outside_strings("SELECT 'a;b'") is False

    def test_escaped_quote_sql_standard(self):
        # SQL-standard: '' is an escaped single quote inside a string
        # 'O''Brien' is the string O'Brien — semicolons after should be detected
        assert _has_semicolons_outside_strings("SELECT 'O''Brien'; DROP TABLE x") is True

    def test_escaped_quote_no_semicolon(self):
        assert _has_semicolons_outside_strings("SELECT 'O''Brien'") is False

    def test_backslash_does_not_escape(self):
        # Backslash is NOT an escape character in standard SQL
        # '\' is a complete string containing a backslash
        # The semicolon after is OUTSIDE the string
        assert _has_semicolons_outside_strings(r"SELECT '\'; DROP TABLE x") is True

    def test_multiple_strings(self):
        assert _has_semicolons_outside_strings("SELECT 'a', 'b'") is False

    def test_multiple_strings_with_semicolon(self):
        assert _has_semicolons_outside_strings("SELECT 'a', 'b'; DROP TABLE x") is True

    def test_empty_string_literal(self):
        assert _has_semicolons_outside_strings("SELECT ''") is False

    def test_empty_sql(self):
        assert _has_semicolons_outside_strings("") is False


class TestValidateSQL:
    def test_select_allowed(self):
        _validate_sql("SELECT * FROM my_table")

    def test_select_lowercase(self):
        _validate_sql("select * from my_table")

    def test_cte_allowed(self):
        _validate_sql("WITH cte AS (SELECT 1) SELECT * FROM cte")

    def test_explain_allowed(self):
        _validate_sql("EXPLAIN SELECT * FROM my_table")

    def test_describe_allowed(self):
        _validate_sql("DESCRIBE my_table")

    def test_show_allowed(self):
        _validate_sql("SHOW TABLES")

    def test_pragma_allowed(self):
        _validate_sql("PRAGMA table_info('my_table')")

    def test_summarize_allowed(self):
        _validate_sql("SUMMARIZE SELECT * FROM my_table")

    def test_drop_rejected(self):
        with pytest.raises(InvalidQueryError, match="read-only"):
            _validate_sql("DROP TABLE my_table")

    def test_delete_rejected(self):
        with pytest.raises(InvalidQueryError, match="read-only"):
            _validate_sql("DELETE FROM my_table")

    def test_insert_rejected(self):
        with pytest.raises(InvalidQueryError, match="read-only"):
            _validate_sql("INSERT INTO my_table VALUES (1)")

    def test_update_rejected(self):
        with pytest.raises(InvalidQueryError, match="read-only"):
            _validate_sql("UPDATE my_table SET x = 1")

    def test_create_rejected(self):
        with pytest.raises(InvalidQueryError, match="read-only"):
            _validate_sql("CREATE TABLE my_table (id INT)")

    def test_semicolon_injection_rejected(self):
        with pytest.raises(InvalidQueryError, match="semicolons"):
            _validate_sql("SELECT 1; DROP TABLE x")

    def test_comment_prefixed_mutation_rejected(self):
        with pytest.raises(InvalidQueryError, match="read-only"):
            _validate_sql("/* harmless */ DROP TABLE x")

    def test_line_comment_prefixed_mutation_rejected(self):
        with pytest.raises(InvalidQueryError, match="read-only"):
            _validate_sql("-- just a comment\nDROP TABLE x")

    def test_comment_embedded_quote_injection_rejected(self):
        # A quote inside a line comment must not open a "string" that hides a semicolon
        with pytest.raises(InvalidQueryError, match="semicolons"):
            _validate_sql("SELECT 1 --'\n; DROP TABLE x")

    def test_block_comment_embedded_quote_injection_rejected(self):
        with pytest.raises(InvalidQueryError, match="semicolons"):
            _validate_sql("SELECT 1 /* ' */ ; DROP TABLE x")


class TestCacheManagerQuerySafety:
    def test_select_works(self, tmp_path):
        cache = CacheManager(db_path=str(tmp_path / "test.duckdb"))
        cache.initialize()
        result = cache.query("SELECT 1 AS n")
        assert result == [{"n": 1}]

    def test_drop_rejected(self, tmp_path):
        cache = CacheManager(db_path=str(tmp_path / "test.duckdb"))
        cache.initialize()
        with pytest.raises(InvalidQueryError):
            cache.query("DROP TABLE _cache_metadata")

    def test_semicolon_rejected(self, tmp_path):
        cache = CacheManager(db_path=str(tmp_path / "test.duckdb"))
        cache.initialize()
        with pytest.raises(InvalidQueryError):
            cache.query("SELECT 1; DROP TABLE _cache_metadata")



@pytest.fixture
def cache_with_table(tmp_path):
    cache = CacheManager(db_path=str(tmp_path / "test.duckdb"))
    cache.initialize()
    cache.execute_sql('CREATE TABLE "t" AS SELECT * FROM (VALUES (\'a\', 1), (\'b\', 2)) v(k, n)')
    return cache


def _row_count(cache) -> int:
    return cache.execute_sql('SELECT COUNT(*) FROM "t"')[0][0]


class TestValidatorBypasses:
    """The validator must judge the SQL DuckDB will actually run (review item S1)."""

    def test_comment_marker_in_string_cannot_hide_statements(self, cache_with_table):
        # The old regex treated '/*' ... '*/' as a comment and never saw the DROP.
        with pytest.raises(InvalidQueryError, match="semicolons"):
            cache_with_table.query("""SELECT '/*'; DROP TABLE "t"; SELECT '*/'""")
        assert _row_count(cache_with_table) == 2

    def test_explain_analyze_delete_rejected(self, cache_with_table):
        with pytest.raises(InvalidQueryError, match="read-only"):
            cache_with_table.query('EXPLAIN ANALYZE DELETE FROM "t"')
        assert _row_count(cache_with_table) == 2

    @pytest.mark.parametrize("sql", [
        'EXPLAIN (ANALYZE) DELETE FROM "t"',
        'EXPLAIN (ANALYZE false) DELETE FROM "t"',  # DuckDB still executes it
        'EXPLAIN (FORMAT json, ANALYZE) DELETE FROM "t"',
        'EXPLAIN /* c */ ANALYZE -- c\n DELETE FROM "t"',
        'explain analyze UPDATE "t" SET n = 0',
        'EXPLAIN ANALYZE CREATE TABLE zz (i INT)',
        'EXPLAIN ANALYZE WITH c AS (SELECT 1) DELETE FROM "t"',
    ])
    def test_explain_analyze_variants_rejected(self, cache_with_table, sql):
        with pytest.raises(InvalidQueryError, match="read-only"):
            cache_with_table.query(sql)
        assert _row_count(cache_with_table) == 2
        assert cache_with_table.execute_sql("SELECT n FROM t WHERE k = 'a'")[0][0] == 1

    @pytest.mark.parametrize("sql", [
        'WITH c AS (SELECT 1) DELETE FROM "t"',
        'WITH c AS (SELECT 1 AS n) UPDATE "t" SET n = 0',
        'WITH c AS (SELECT \'z\' AS k, 9 AS n) INSERT INTO "t" SELECT * FROM c',
    ])
    def test_cte_followed_by_mutation_rejected(self, cache_with_table, sql):
        with pytest.raises(InvalidQueryError, match="read-only"):
            cache_with_table.query(sql)
        assert cache_with_table.execute_sql('SELECT k, n FROM "t" ORDER BY k') == [("a", 1), ("b", 2)]

    @pytest.mark.parametrize("sql", [
        "PRAGMA memory_limit='1GB'",
        "PRAGMA enable_profiling",
        "SET memory_limit='1GB'",
        "CHECKPOINT",
        "CALL pragma_table_info('t')",
        'COPY "t" TO \'out.csv\'',
        "ATTACH 'other.db'",
        'CREATE TABLE z AS PIVOT "t" ON k USING sum(n)',
        "",
        "-- only a comment",
    ])
    def test_non_query_statements_rejected(self, sql):
        with pytest.raises(InvalidQueryError, match="read-only"):
            _validate_sql(sql)

    def test_explain_analyze_select_allowed(self, cache_with_table):
        rows = cache_with_table.query('EXPLAIN ANALYZE SELECT * FROM "t"')
        assert rows
        rows = cache_with_table.query('EXPLAIN (ANALYZE, FORMAT json) SELECT * FROM "t"')
        assert rows

    def test_plain_explain_of_mutation_does_not_execute(self, cache_with_table):
        # Plain EXPLAIN only plans; it is allowed and must not change data.
        cache_with_table.query('EXPLAIN DELETE FROM "t"')
        assert _row_count(cache_with_table) == 2

    def test_column_named_analyze_is_not_a_false_positive(self):
        _validate_sql("EXPLAIN SELECT 1 AS analyze")


class TestSupportedQueryForms:
    """Everything the tools and docs advertise must still pass and run."""

    @pytest.mark.parametrize("sql", [
        'SELECT * FROM "t"',
        'SELECT * FROM "t";',
        'SELECT * FROM "t" ; -- trailing comment',
        "SELECT k FROM t WHERE k = 'a;b'",
        "SELECT k FROM t WHERE k = 'it''s; fine' OR k = $$x;y$$",
        '/* leading */ SELECT 1 -- trailing',
        'WITH c AS (SELECT * FROM "t") SELECT count(*) FROM c',
        'FROM "t" SELECT k',
        'DESCRIBE "t"',
        'DESCRIBE SELECT * FROM "t"',
        "SHOW TABLES",
        'SUMMARIZE "t"',
        'SUMMARIZE SELECT * FROM "t"',
        "PRAGMA table_info('t')",
        "PRAGMA database_size",
        'EXPLAIN SELECT * FROM "t"',
        'SELECT * RENAME (k AS key) FROM "t"',
        # PIVOT/UNPIVOT are recommended by the ontario://guides/duckdb-sql resource.
        'PIVOT "t" ON k USING sum(n)',
        'SELECT * FROM (PIVOT "t" ON k USING sum(n))',
        'WITH p AS (PIVOT "t" ON k USING sum(n)) SELECT * FROM p',
        'PIVOT "t" ON k IN (\'a\', \'b\') USING sum(n)',
        'UNPIVOT (SELECT 1 AS a, 2 AS b) ON a, b',
        'EXPLAIN ANALYZE PIVOT "t" ON k USING sum(n)',
    ])
    def test_runs(self, cache_with_table, sql):
        _validate_sql(sql)
        cache_with_table.query(sql)
        assert _row_count(cache_with_table) == 2

    def test_semicolon_inside_string_returns_value(self, cache_with_table):
        assert cache_with_table.query("SELECT 'a;b' AS v;") == [{"v": "a;b"}]

    def test_syntax_error_is_an_invalid_query_error(self):
        from ontario_data.cache import QuerySyntaxError

        with pytest.raises(QuerySyntaxError, match="could not be parsed"):
            _validate_sql("SELEC 1")
        assert issubclass(QuerySyntaxError, InvalidQueryError)


class TestValidationIsSideEffectFree:
    """Validator nits on S1: validation must not raise raw DuckDB errors or
    touch the filesystem."""

    @pytest.mark.parametrize("sql", [
        "PRAGMA import_database('{dir}')",
        "IMPORT DATABASE '{dir}'",
        "EXPLAIN ANALYZE PRAGMA import_database('{dir}')",
        "/* c */ import database '{dir}'",
        "pragma IMPORT_DATABASE('{dir}')",
    ])
    def test_import_database_is_refused_before_parsing(self, tmp_path, sql):
        # A schema.sql in the directory would be opened by DuckDB's parser;
        # a missing one used to surface as duckdb.IOException.
        for directory in (tmp_path, tmp_path / "missing"):
            with pytest.raises(InvalidQueryError, match="read-only"):
                _validate_sql(sql.format(dir=directory))

    def test_import_database_does_not_execute(self, tmp_path):
        (tmp_path / "schema.sql").write_text("CREATE TABLE pwned (i INTEGER);")
        (tmp_path / "load.sql").write_text("")
        cache = CacheManager(db_path=str(tmp_path / "test.duckdb"))
        cache.initialize()
        with pytest.raises(InvalidQueryError):
            cache.query(f"PRAGMA import_database('{tmp_path}')")
        assert cache.execute_sql("SELECT count(*) FROM duckdb_tables() WHERE table_name = 'pwned'")[0][0] == 0

    @pytest.mark.parametrize("sql", [
        "EXPORT DATABASE '/tmp/x'",
        "PRAGMA export_database('/tmp/x')",
        "PRAGMA copy_database('a', 'b')",
        "PRAGMA no_such_pragma",
        "SELEC 1",
        "SELECT 'unterminated",
        "EXPLAIN ANALYZE VERBOSE SELECT 1",
        "((((",
    ])
    def test_only_invalid_query_error_escapes(self, sql):
        with pytest.raises(InvalidQueryError):
            _validate_sql(sql)

    @pytest.mark.parametrize("sql", ["SELECT 1\x00; DROP TABLE t", "\x00", "SELECT '\x00'"])
    def test_nul_character_rejected(self, sql):
        with pytest.raises(InvalidQueryError, match="NUL"):
            _validate_sql(sql)
