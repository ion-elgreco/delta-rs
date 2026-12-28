//! Tables with icebergCompatV2 enabled
#![cfg(feature = "datafusion")]

use std::path::Path;
use std::sync::Arc;

use arrow_array::builder::{Int32Builder, ListBuilder, MapBuilder, StringBuilder};
use arrow_array::{ArrayRef, Int32Array, RecordBatch, StringArray};
use deltalake_core::kernel::{
    ArrayType, ColumnMetadataKey, DataType, MapType, MetadataValue, StructField, StructType,
};
use deltalake_core::operations::optimize::OptimizeType;
use deltalake_core::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use deltalake_core::parquet::schema::types::Type;
use deltalake_core::protocol::SaveMode;
use deltalake_core::{DeltaTable, DeltaTableBuilder, DeltaTableError};
use serde_json::Value;
use url::Url;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const ENABLE: (&str, Option<&str>) = ("delta.enableIcebergCompatV2", Some("true"));

fn columns() -> Vec<StructField> {
    vec![
        StructField::nullable("id", DataType::INTEGER),
        StructField::nullable("part", DataType::STRING),
        StructField::nullable("tags", ArrayType::new(DataType::STRING, true)),
        StructField::nullable(
            "attrs",
            MapType::new(DataType::STRING, DataType::INTEGER, true),
        ),
    ]
}

/// A table partitioned by `part`, on disk so that its data files can be opened.
async fn create_table(
    path: &Path,
    properties: impl IntoIterator<Item = (&'static str, Option<&'static str>)>,
) -> Result<DeltaTable, DeltaTableError> {
    DeltaTableBuilder::from_url(Url::from_directory_path(path).unwrap())?
        .build()?
        .create()
        .with_columns(columns())
        .with_partition_columns(["part"])
        .with_configuration(properties)
        .await
}

fn batch(ids: &[i32]) -> RecordBatch {
    let mut tags = ListBuilder::new(StringBuilder::new());
    let mut attrs = MapBuilder::new(None, StringBuilder::new(), Int32Builder::new());
    for id in ids {
        tags.values().append_value(format!("tag-{id}"));
        tags.append(true);
        attrs.keys().append_value("key");
        attrs.values().append_value(*id);
        attrs.append(true).unwrap();
    }
    RecordBatch::try_from_iter([
        ("id", Arc::new(Int32Array::from(ids.to_vec())) as ArrayRef),
        ("part", Arc::new(StringArray::from(vec!["a"; ids.len()]))),
        ("tags", Arc::new(tags.finish())),
        ("attrs", Arc::new(attrs.finish())),
    ])
    .unwrap()
}

fn physical_name(field: &StructField) -> String {
    match field
        .metadata()
        .get(ColumnMetadataKey::ColumnMappingPhysicalName.as_ref())
    {
        Some(MetadataValue::String(name)) => name.clone(),
        other => panic!("'{}' has no physical name: {other:?}", field.name()),
    }
}

/// The id that `delta.columnMapping.nested.ids` of `field` holds for `slot`, such as `element`.
fn nested_id(field: &StructField, slot: &str) -> Option<i64> {
    match field
        .metadata()
        .get(ColumnMetadataKey::ColumnMappingNestedIds.as_ref())
    {
        Some(MetadataValue::Other(Value::Object(ids))) => ids
            .get(&format!("{}.{slot}", physical_name(field)))
            .and_then(Value::as_i64),
        _ => None,
    }
}

fn field<'a>(schema: &'a StructType, name: &str) -> &'a StructField {
    schema
        .field(name)
        .unwrap_or_else(|| panic!("no field '{name}'"))
}

fn max_column_id(table: &DeltaTable) -> TestResult<String> {
    Ok(table.snapshot()?.metadata().configuration()["delta.columnMapping.maxColumnId"].clone())
}

/// The add actions of one commit, as they are in the log.
fn adds(table_path: &Path, version: u64) -> TestResult<Vec<Value>> {
    let commit =
        std::fs::read_to_string(table_path.join(format!("_delta_log/{version:020}.json")))?;
    let mut adds = Vec::new();
    for line in commit.lines() {
        let mut action: Value = serde_json::from_str(line)?;
        if let Some(add) = action.get_mut("add") {
            adds.push(add.take());
        }
    }
    Ok(adds)
}

fn parquet_child<'a>(group: &'a Type, name: &str) -> &'a Type {
    group
        .get_fields()
        .iter()
        .find(|child| child.name() == name)
        .unwrap_or_else(|| panic!("no '{name}' in {group:?}"))
}

fn parquet_id(node: &Type) -> Option<i64> {
    let info = node.get_basic_info();
    info.has_id().then(|| info.id() as i64)
}

/// A file written to a table with icebergCompatV2 holds the partition column and the ids of the
/// array element and the map key and value, and its add action carries the version tag and
/// no statistics of the partition column.
fn assert_v2_file(table: &DeltaTable, table_path: &Path, add: &Value) -> TestResult {
    let schema = table.snapshot()?.schema();
    let (id, part) = (field(&schema, "id"), field(&schema, "part"));
    let (tags, attrs) = (field(&schema, "tags"), field(&schema, "attrs"));

    assert_eq!(add["tags"]["ICEBERG_COMPAT_VERSION"], "2", "add: {add}");
    let stats: Value = serde_json::from_str(add["stats"].as_str().unwrap())?;
    assert!(stats["numRecords"].is_i64(), "stats: {stats}");
    assert!(
        stats["minValues"].get(physical_name(id)).is_some(),
        "stats: {stats}"
    );
    assert!(
        stats["minValues"].get(physical_name(part)).is_none(),
        "stats: {stats}"
    );

    let file = std::fs::File::open(table_path.join(add["path"].as_str().unwrap()))?;
    let reader = ParquetRecordBatchReaderBuilder::try_new(file)?;
    let root = reader
        .metadata()
        .file_metadata()
        .schema_descr()
        .root_schema();

    assert_eq!(
        parquet_id(parquet_child(root, &physical_name(part))),
        part.column_mapping_id()
    );

    let element = parquet_child(parquet_child(root, &physical_name(tags)), "list")
        .get_fields()
        .first()
        .unwrap();
    assert!(nested_id(tags, "element").is_some());
    assert_eq!(parquet_id(element), nested_id(tags, "element"));

    let key_value = parquet_child(root, &physical_name(attrs))
        .get_fields()
        .first()
        .unwrap();
    assert!(nested_id(attrs, "key").is_some() && nested_id(attrs, "value").is_some());
    assert_eq!(
        parquet_id(&key_value.get_fields()[0]),
        nested_id(attrs, "key")
    );
    assert_eq!(
        parquet_id(&key_value.get_fields()[1]),
        nested_id(attrs, "value")
    );

    Ok(())
}

async fn row_count(table: &DeltaTable) -> TestResult<usize> {
    let ctx = datafusion::prelude::SessionContext::new();
    ctx.register_table("t", table.table_provider().await?)?;
    let batches = ctx
        .sql("SELECT id, part, tags, attrs FROM t WHERE part = 'a'")
        .await?
        .collect()
        .await?;
    Ok(batches.iter().map(RecordBatch::num_rows).sum())
}

/// Creating a table with the property turns on column mapping, lists both features and gives
/// the array element and the map key and value an id.
#[tokio::test]
async fn iceberg_compat_v2_create() -> TestResult {
    let dir = tempfile::tempdir()?;
    let table = create_table(&dir.path().join("t"), [ENABLE]).await?;

    let snapshot = table.snapshot()?;
    assert_eq!(
        snapshot.metadata().configuration()["delta.columnMapping.mode"],
        "name"
    );
    let features: Vec<String> = snapshot
        .protocol()
        .writer_features()
        .unwrap_or_default()
        .iter()
        .map(|feature| feature.to_string())
        .collect();
    for feature in ["icebergCompatV2", "columnMapping"] {
        assert!(
            features.iter().any(|f| f == feature),
            "features: {features:?}"
        );
    }

    // Four columns, then the element of tags and the key and value of attrs
    let schema = snapshot.schema();
    assert_eq!(nested_id(field(&schema, "tags"), "element"), Some(5));
    assert_eq!(nested_id(field(&schema, "attrs"), "key"), Some(6));
    assert_eq!(nested_id(field(&schema, "attrs"), "value"), Some(7));
    assert_eq!(max_column_id(&table)?, "7");

    Ok(())
}

#[tokio::test]
async fn iceberg_compat_v2_create_rejects_what_the_feature_forbids() -> TestResult {
    let dir = tempfile::tempdir()?;

    for (name, property) in [
        (
            "deletion_vectors",
            ("delta.enableDeletionVectors", Some("true")),
        ),
        (
            "no_column_mapping",
            ("delta.columnMapping.mode", Some("none")),
        ),
    ] {
        let err = create_table(&dir.path().join(name), [ENABLE, property])
            .await
            .expect_err(name);
        assert!(err.to_string().contains("icebergCompatV2"), "{name}: {err}");
    }

    // Kernel does not take this type on a table with icebergCompatV2. Nothing is committed,
    // a table like that could not be loaded again.
    let path = dir.path().join("variant");
    let err = DeltaTableBuilder::from_url(Url::from_directory_path(&path).unwrap())?
        .build()?
        .create()
        .with_columns([StructField::nullable("v", DataType::unshredded_variant())])
        .with_configuration([ENABLE])
        .await
        .expect_err("variant");
    assert!(err.to_string().contains("does not support type"), "{err}");
    assert!(!path.join("_delta_log/00000000000000000000.json").exists());

    Ok(())
}

/// Appends and optimize write the layout that icebergCompatV2 asks for, and the rows read back.
#[tokio::test]
async fn iceberg_compat_v2_write_and_optimize() -> TestResult {
    for optimize_type in [
        OptimizeType::Compact,
        OptimizeType::ZOrder(vec!["id".to_string()]),
    ] {
        let dir = tempfile::tempdir()?;
        let table_path = dir.path().join("t");
        let table = create_table(&table_path, [ENABLE]).await?;

        let table = table.write(vec![batch(&[1, 2])]).await?;
        let table = table.write(vec![batch(&[3])]).await?;
        for version in [1, 2] {
            let adds = adds(&table_path, version)?;
            assert_eq!(adds.len(), 1);
            assert_v2_file(&table, &table_path, &adds[0])?;
        }

        let (table, metrics) = table.optimize().with_type(optimize_type).await?;
        assert_eq!(metrics.num_files_removed, 2);
        let adds = adds(&table_path, 3)?;
        assert_eq!(adds.len(), 1);
        assert_v2_file(&table, &table_path, &adds[0])?;

        assert_eq!(row_count(&table).await?, 3);
    }

    Ok(())
}

/// A table that gets a new column keeps the nested ids it has, the new column gets its own.
#[tokio::test]
async fn iceberg_compat_v2_schema_evolution() -> TestResult {
    use deltalake_core::operations::write::SchemaMode;

    let dir = tempfile::tempdir()?;
    let table_path = dir.path().join("t");
    let table = create_table(&table_path, [ENABLE]).await?;
    let table = table.write(vec![batch(&[1])]).await?;

    let mut more = ListBuilder::new(Int32Builder::new());
    more.values().append_value(7);
    more.append(true);
    let mut columns: Vec<(String, ArrayRef)> = Vec::new();
    let first = batch(&[2]);
    for (field, column) in first.schema().fields().iter().zip(first.columns()) {
        columns.push((field.name().clone(), column.clone()));
    }
    columns.push(("more".to_string(), Arc::new(more.finish())));
    let table = table
        .write(vec![RecordBatch::try_from_iter(columns)?])
        .with_save_mode(SaveMode::Append)
        .with_schema_mode(SchemaMode::Merge)
        .await?;

    let schema = table.snapshot()?.schema();
    assert_eq!(nested_id(field(&schema, "tags"), "element"), Some(5));
    assert_eq!(nested_id(field(&schema, "attrs"), "key"), Some(6));
    assert_eq!(nested_id(field(&schema, "attrs"), "value"), Some(7));
    assert_eq!(field(&schema, "more").column_mapping_id(), Some(8));
    assert_eq!(nested_id(field(&schema, "more"), "element"), Some(9));
    assert_eq!(max_column_id(&table)?, "9");

    let adds = adds(&table_path, 2)?;
    assert_eq!(adds.len(), 1);
    assert_v2_file(&table, &table_path, &adds[0])?;
    assert_eq!(row_count(&table).await?, 2);

    Ok(())
}

/// The property can be set on a column mapped table. That only changes the metadata: the
/// feature is listed and the schema gets its nested ids, and the files written from then on
/// follow the layout.
#[tokio::test]
async fn iceberg_compat_v2_enable_on_existing_table() -> TestResult {
    let enable = || {
        [(
            "delta.enableIcebergCompatV2".to_string(),
            "true".to_string(),
        )]
        .into()
    };

    let dir = tempfile::tempdir()?;
    let table_path = dir.path().join("t");
    let table = create_table(&table_path, [("delta.columnMapping.mode", Some("name"))]).await?;
    let table = table.write(vec![batch(&[1])]).await?;
    let schema = table.snapshot()?.schema();
    assert_eq!(nested_id(field(&schema, "tags"), "element"), None);
    assert!(adds(&table_path, 1)?[0]["tags"].is_null());

    let table = table.set_tbl_properties().with_properties(enable()).await?;

    let schema = table.snapshot()?.schema();
    assert_eq!(nested_id(field(&schema, "tags"), "element"), Some(5));
    assert_eq!(max_column_id(&table)?, "7");
    assert!(adds(&table_path, 2)?.is_empty());

    let table = table.write(vec![batch(&[2])]).await?;
    let adds = adds(&table_path, 3)?;
    assert_v2_file(&table, &table_path, &adds[0])?;
    assert_eq!(row_count(&table).await?, 2);

    // Without column mapping the property is refused
    let plain = create_table(&dir.path().join("plain"), []).await?;
    let err = plain
        .set_tbl_properties()
        .with_properties(enable())
        .await
        .expect_err("no column mapping");
    assert!(
        err.to_string().contains("column mapping must be enabled"),
        "{err}"
    );

    Ok(())
}
