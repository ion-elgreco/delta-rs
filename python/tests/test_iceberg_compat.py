"""Tables with icebergCompatV2 enabled."""

import json
import pathlib

import pytest
from arro3.core import Array, DataType, Table
from arro3.core import Field as ArrowField

from deltalake import DeltaTable, write_deltalake
from deltalake.exceptions import DeltaError
from deltalake.query import QueryBuilder

ENABLE = {"delta.enableIcebergCompatV2": "true"}
TAGGED = {"ICEBERG_COMPAT_VERSION": "2"}


def _data(ids: list[int]) -> Table:
    return Table(
        {
            "id": Array(ids, ArrowField("id", type=DataType.int64(), nullable=True)),
            "part": Array(
                ["a"] * len(ids),
                ArrowField("part", type=DataType.string(), nullable=True),
            ),
        }
    )


def _add_tags(table_uri: str, version: int) -> list[dict | None]:
    """The tags of the add actions of one commit, as they are in the log."""
    log = pathlib.Path(table_uri) / "_delta_log" / f"{version:020}.json"
    actions = [json.loads(line) for line in log.read_text().splitlines()]
    return [action["add"].get("tags") for action in actions if "add" in action]


def _ids(table_uri: str) -> list[int]:
    result = (
        QueryBuilder()
        .register("tbl", DeltaTable(table_uri))
        .execute("select id from tbl where part = 'a' order by id")
        .read_all()
    )
    return [row["id"] for row in result.to_struct_array().to_pylist()]


def test_iceberg_compat_v2_create_and_write(tmp_path: pathlib.Path):
    """A table created with the property gets column mapping and both features, and the files
    written to it are tagged."""
    table_uri = str(tmp_path / "created")
    write_deltalake(
        table_uri, _data([1, 2]), partition_by=["part"], configuration=ENABLE
    )
    write_deltalake(table_uri, _data([3]), mode="append")

    table = DeltaTable(table_uri)
    assert table.metadata().configuration["delta.columnMapping.mode"] == "name"
    writer_features = table.protocol().writer_features
    assert writer_features is not None
    assert {"icebergCompatV2", "columnMapping"} <= set(writer_features)
    assert _add_tags(table_uri, 0) == [TAGGED]
    assert _add_tags(table_uri, 1) == [TAGGED]
    assert _ids(table_uri) == [1, 2, 3]


def test_iceberg_compat_v2_enable_on_existing_table(tmp_path: pathlib.Path):
    """Setting the property on a column mapped table leaves its files as they are, the files
    written afterwards are tagged."""
    table_uri = str(tmp_path / "enabled")
    write_deltalake(
        table_uri,
        _data([1]),
        partition_by=["part"],
        configuration={"delta.columnMapping.mode": "name"},
    )
    assert _add_tags(table_uri, 0) == [None]

    DeltaTable(table_uri).alter.set_table_properties(ENABLE)
    write_deltalake(table_uri, _data([2]), mode="append")

    writer_features = DeltaTable(table_uri).protocol().writer_features
    assert writer_features is not None
    assert "icebergCompatV2" in writer_features
    assert _add_tags(table_uri, 2) == [TAGGED]
    assert _ids(table_uri) == [1, 2]


def test_iceberg_compat_v2_needs_column_mapping(tmp_path: pathlib.Path):
    table_uri = str(tmp_path / "plain")
    write_deltalake(table_uri, _data([1]))

    with pytest.raises(DeltaError, match="column mapping must be enabled"):
        DeltaTable(table_uri).alter.set_table_properties(ENABLE)
