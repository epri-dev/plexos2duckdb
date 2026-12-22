"""Tests for the ``PLEXOS2DuckDB.report`` dot-accessor.

These tests convert a PLEXOS fixture with the Rust CLI, then read the new
database with Python. This also checks storage-format compatibility.
Run ``mise run plexos2duckdb:test`` to download fixtures and select the built CLI.
"""

from __future__ import annotations

import os
import pathlib
import subprocess
import sys

import duckdb
import pytest

import plexos2duckdb
from plexos2duckdb import api as api_module


FIXTURE_ZIP = (
    pathlib.Path(__file__).resolve().parents[2]
    / "tests"
    / "data"
    / "plexos-solution-files"
    / "Model_Base_LT_Solution.zip"
)


@pytest.fixture(scope="module")
def converted_database(tmp_path_factory: pytest.TempPathFactory) -> pathlib.Path:
    if not FIXTURE_ZIP.exists():
        pytest.skip(f"missing fixture: {FIXTURE_ZIP}")
    output_path = tmp_path_factory.mktemp("report") / "Model_Base_LT_Solution.duckdb"
    converter = plexos2duckdb.PLEXOS2DuckDB(
        FIXTURE_ZIP,
        output_path=output_path,
        executable=os.environ.get("PLEXOS2DUCKDB_TEST_EXECUTABLE"),
    )
    return converter.convert()


@pytest.fixture
def client(converted_database: pathlib.Path) -> plexos2duckdb.PLEXOS2DuckDB:
    return plexos2duckdb.PLEXOS2DuckDB(
        output_path=converted_database,
        executable=os.environ.get("PLEXOS2DUCKDB_TEST_EXECUTABLE"),
    )


@pytest.fixture
def open_client(
    client: plexos2duckdb.PLEXOS2DuckDB,
) -> plexos2duckdb.PLEXOS2DuckDB:
    with client as db:
        yield db


def _visible_attrs(accessor: plexos2duckdb.ReportAccessor) -> list[str]:
    return sorted(name for name in dir(accessor) if not name.startswith("_"))


def test_cli_inspect_with_open_read_only_connection(
    client: plexos2duckdb.PLEXOS2DuckDB,
) -> None:
    # Use an independent connection so inspect must run the CLI in another process.
    with client.connect() as connection:
        result = client.inspect(format="json")
        assert connection.execute(
            "SELECT value FROM main.plexos2duckdb WHERE key = 'model_name'"
        ).fetchone() == (result["metadata"]["model_name"],)


def test_report_returns_accessor(
    open_client: plexos2duckdb.PLEXOS2DuckDB,
) -> None:
    assert isinstance(open_client.report, plexos2duckdb.ReportAccessor)


def test_report_top_level_matches_catalog(
    open_client: plexos2duckdb.PLEXOS2DuckDB,
) -> None:
    expected_phases = [
        row[0]
        for row in open_client.connection.execute(
            "SELECT DISTINCT phase FROM processed.result_tables ORDER BY phase"
        ).fetchall()
    ]
    assert _visible_attrs(open_client.report) == expected_phases


def test_report_intermediate_navigation(
    open_client: plexos2duckdb.PLEXOS2DuckDB,
) -> None:
    lt = open_client.report.LT
    assert isinstance(lt, plexos2duckdb.ReportAccessor)
    assert _visible_attrs(lt) == ["Day", "Interval", "Year"]

    interval = lt.Interval
    assert isinstance(interval, plexos2duckdb.ReportAccessor)
    assert "System" in _visible_attrs(interval)

    system = interval.System
    assert isinstance(system, plexos2duckdb.ReportAccessor)
    assert "Generators" in _visible_attrs(system)

    generators = system.Generators
    assert isinstance(generators, plexos2duckdb.ReportAccessor)
    assert "Generation" in _visible_attrs(generators)


def test_report_leaf_returns_duckdb_relation(
    open_client: plexos2duckdb.PLEXOS2DuckDB,
) -> None:
    relation = open_client.report.LT.Interval.System.Generators.Generation
    assert isinstance(relation, duckdb.DuckDBPyRelation)


def test_report_leaf_relation_has_expected_columns(
    open_client: plexos2duckdb.PLEXOS2DuckDB,
) -> None:
    relation = open_client.report.LT.Interval.System.Generators.Generation
    columns = list(relation.columns)
    # Columns are defined by ``create_report_views`` in ``src/database/views.rs``.
    for expected in (
        "band",
        "sample_name",
        "parent_name",
        "child_name",
        "category",
        "value",
        "property",
        "unit",
    ):
        assert expected in columns, columns


def test_report_leaf_matches_direct_sql(
    open_client: plexos2duckdb.PLEXOS2DuckDB,
) -> None:
    via_accessor = (
        open_client.report.LT.Interval.System.Generators.Generation.fetchall()
    )
    via_sql = open_client.connection.execute(
        'SELECT * FROM report."LT__Interval__System__Generators__Generation"'
    ).fetchall()
    assert via_accessor == via_sql
    assert via_accessor  # sanity: fixture is not empty


def test_external_parquet_report_matches_native(
    tmp_path: pathlib.Path, open_client: plexos2duckdb.PLEXOS2DuckDB
) -> None:
    external = plexos2duckdb.PLEXOS2DuckDB(
        FIXTURE_ZIP,
        output_path=tmp_path / "external.duckdb",
        executable=os.environ.get("PLEXOS2DUCKDB_TEST_EXECUTABLE"),
    )
    # DuckDB can treat even unrelated parent directories as partition columns.
    parts = pathlib.Path(
        "parts/key_id=99/sample_id=99/band_id=99/membership_id=99/block_id=99/value=123"
    )
    external.convert(
        external_data_parquet_dir=parts,
        table_name_pattern="^LT__Interval__System__Generators__Generation$",
    )
    assert len(list((tmp_path / parts).rglob("*.parquet"))) == 1
    with external as db:
        sql = "SELECT * FROM data.LT__Interval__System__Generators__Generation ORDER BY ALL"
        assert db.query(sql) == open_client.query(sql)
        assert (
            db.report.LT.Interval.System.Generators.Generation.fetchall()
            == open_client.report.LT.Interval.System.Generators.Generation.fetchall()
        )


def test_report_dir_supports_tab_completion(
    open_client: plexos2duckdb.PLEXOS2DuckDB,
) -> None:
    entries = dir(open_client.report.LT.Interval.System)
    # Segments are surfaced so IPython/Jupyter can offer them for completion.
    assert "Generators" in entries
    assert "Batteries" in entries
    # Public helper on the class still visible (sanity check on ``dir``).
    assert "__class__" in entries


def test_report_missing_attribute_raises(
    open_client: plexos2duckdb.PLEXOS2DuckDB,
) -> None:
    with pytest.raises(AttributeError) as excinfo:
        open_client.report.LT.Interval.System.Generators.DoesNotExist  # noqa: B018
    message = str(excinfo.value)
    assert "report.LT.Interval.System.Generators" in message
    assert "'DoesNotExist'" in message
    assert "Generation" in message  # lists available siblings


def test_report_dunder_attribute_does_not_hit_tree(
    open_client: plexos2duckdb.PLEXOS2DuckDB,
) -> None:
    # Guards ``__getstate__``, ``__wrapped__``, IPython autoreload probes, etc.
    with pytest.raises(AttributeError):
        open_client.report.__wrapped__  # noqa: B018


def test_report_requires_open_connection(
    client: plexos2duckdb.PLEXOS2DuckDB,
) -> None:
    with pytest.raises(plexos2duckdb.PLEXOS2DuckDBError):
        client.report  # noqa: B018


def test_report_repr_shows_path_and_keys(
    open_client: plexos2duckdb.PLEXOS2DuckDB,
) -> None:
    text = repr(open_client.report.LT.Interval.System)
    assert text.startswith("ReportAccessor(")
    assert "report.LT.Interval.System" in text
    assert "Generators" in text


def test_build_report_tree_uses_catalog_paths_not_table_names() -> None:
    tree = api_module._build_report_tree(
        [
            ("custom_view", ["LT", "Interval", "System", "Generators", "Generation"]),
            (
                "ST__Year__Emission__Generators__Generation",
                ["ST", "Year", "Emission", "Generators", "Generation"],
            ),
        ]
    )
    assert tree == {
        "LT": {"Interval": {"System": {"Generators": {"Generation": "custom_view"}}}},
        "ST": {
            "Year": {
                "Emission": {
                    "Generators": {
                        "Generation": "ST__Year__Emission__Generators__Generation"
                    }
                }
            }
        },
    }


def test_build_report_tree_empty_input() -> None:
    assert api_module._build_report_tree([]) == {}


def test_convert_stream_large_stderr(tmp_path: pathlib.Path) -> None:
    converter = plexos2duckdb.PLEXOS2DuckDB(executable=sys.executable)
    acknowledged = tmp_path / "ack"
    # Bound the test even if the child blocks writing stderr or waiting for the callback.
    script = """
import os, pathlib, sys, threading, time
threading.Timer(10, os._exit, args=(99,)).start()
sys.stderr.write('x' * (2 * 1024 * 1024))
print('{"event":"started"}', flush=True)
while not pathlib.Path(sys.argv[1]).exists():
    time.sleep(0.01)
print('conversion failed', file=sys.stderr, flush=True)
os._exit(1)
"""
    events = []

    def on_event(event):
        events.append(event)
        acknowledged.touch()

    with pytest.raises(plexos2duckdb.PLEXOS2DuckDBError) as exc:
        converter._run_convert_stream(["-c", script, str(acknowledged)], on_event)
    assert events == [{"event": "started"}]
    assert str(exc.value) == "x" * (2 * 1024 * 1024) + "conversion failed"


def test_convert_stream_callback_exception_reaps_child(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    converter = plexos2duckdb.PLEXOS2DuckDB(executable=sys.executable)
    script = """
import time
print('{"event":"started"}', flush=True)
time.sleep(10)
"""
    popen = subprocess.Popen
    children = []

    def capture_child(*args, **kwargs):
        child = popen(*args, **kwargs)
        children.append(child)
        return child

    monkeypatch.setattr(api_module.subprocess, "Popen", capture_child)
    error = ValueError("callback failed")

    def on_event(event):
        raise error

    try:
        with pytest.raises(ValueError) as exc:
            converter._run_convert_stream(["-c", script], on_event)
        assert exc.value is error
        (child,) = children
        assert child.returncode is not None and child.returncode != 0
        assert child.stdout.closed
    finally:
        for child in children:
            child.kill()
            child.wait()


def _write_metadata_database(path: pathlib.Path, model_name: str) -> pathlib.Path:
    with duckdb.connect(str(path)) as connection:
        connection.execute(
            "CREATE TABLE main.plexos2duckdb (key VARCHAR, value VARCHAR)"
        )
        connection.execute(
            "INSERT INTO main.plexos2duckdb VALUES "
            "('plexos2duckdb_version', 'test'), ('plexos_file', ?), ('model_name', ?)",
            [f"{model_name}.zip", model_name],
        )
        connection.execute(f'CREATE TABLE main."only_{model_name}" AS SELECT 42 AS x')
    return path


@pytest.mark.parametrize("read_only", [True, False])
def test_managed_inspection_follows_open_database(
    tmp_path: pathlib.Path, read_only: bool
) -> None:
    a = _write_metadata_database(tmp_path / "a.duckdb", "A")
    b = _write_metadata_database(tmp_path / "b.duckdb", "B")
    client = plexos2duckdb.PLEXOS2DuckDB(
        output_path=a, executable=os.environ.get("PLEXOS2DUCKDB_TEST_EXECUTABLE")
    )
    sql = "SELECT value FROM main.plexos2duckdb WHERE key = 'model_name'"
    connection = client.open(b, read_only=read_only)
    try:
        assert client.database == b.resolve()
        assert client.output_path == a
        assert client.open() is connection
        assert client.query(sql) == [("B",)]
        assert client._load_metadata()["model_name"] == "B"
        assert {row["table"] for row in client._load_inventory()} == {
            "plexos2duckdb",
            "only_B",
        }
        for target in (None, b):
            report = client.inspect(target, format="json")
            assert report["metadata"]["model_name"] == "B"
            assert report["inventory"] == client._load_inventory()
        assert client.query(sql, database=a) == [("A",)]
        assert client.inspect(a, format="json")["metadata"]["model_name"] == "A"
        assert connection.execute(sql).fetchall() == [("B",)]
    finally:
        client.close()

    assert client.database == a
    assert client.query(sql) == [("A",)]
    assert client.inspect(format="json")["metadata"]["model_name"] == "A"
