//! Iceberg metadata of Delta tables that delta-rs wrote

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

use arrow_array::builder::{Int32Builder, ListBuilder, MapBuilder, StringBuilder};
use arrow_array::{ArrayRef, Int32Array, RecordBatch, StringArray};
use deltalake_core::kernel::{ArrayType, DataType, MapType, StructField};
use deltalake_core::{DeltaTable, DeltaTableBuilder, DeltaTableError};
use deltalake_iceberg::{Error, write_metadata};
use iceberg_spec::spec::{
    Datum, FormatVersion, Literal, Manifest, ManifestFile, ManifestList, Struct,
};
use serde_json::{Value, json};
use url::Url;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

const ENABLE: (&str, Option<&str>) = ("delta.enableIcebergCompatV2", Some("true"));

/// A table partitioned by `part`.
async fn create_table(
    path: &Path,
    properties: impl IntoIterator<Item = (&'static str, Option<&'static str>)>,
) -> Result<DeltaTable, DeltaTableError> {
    DeltaTableBuilder::from_url(Url::from_directory_path(path).unwrap())?
        .build()?
        .create()
        .with_columns([
            StructField::nullable("id", DataType::INTEGER),
            StructField::nullable("part", DataType::STRING),
            StructField::nullable("tags", ArrayType::new(DataType::STRING, true)),
            StructField::nullable(
                "attrs",
                MapType::new(DataType::STRING, DataType::INTEGER, true),
            ),
        ])
        .with_partition_columns(["part"])
        .with_configuration(properties)
        .await
}

fn batch(ids: &[Option<i32>], part: &str) -> RecordBatch {
    let mut tags = ListBuilder::new(StringBuilder::new());
    let mut attrs = MapBuilder::new(None, StringBuilder::new(), Int32Builder::new());
    for id in ids {
        tags.values().append_value(format!("tag-{id:?}"));
        tags.append(true);
        attrs.keys().append_value("key");
        attrs.values().append_option(*id);
        attrs.append(true).unwrap();
    }
    RecordBatch::try_from_iter([
        ("id", Arc::new(Int32Array::from(ids.to_vec())) as ArrayRef),
        ("part", Arc::new(StringArray::from(vec![part; ids.len()]))),
        ("tags", Arc::new(tags.finish())),
        ("attrs", Arc::new(attrs.finish())),
    ])
    .unwrap()
}

/// The path on disk of a location in the metadata of a local table.
fn local(location: &str) -> &Path {
    Path::new(location.strip_prefix("file://").expect(location))
}

fn read_json(location: &str) -> TestResult<Value> {
    Ok(serde_json::from_slice(&std::fs::read(local(location))?)?)
}

/// The manifests that the manifest list at a location holds.
fn read_manifest_list(location: &str) -> TestResult<Vec<ManifestFile>> {
    let bytes = std::fs::read(local(location))?;
    let list = ManifestList::parse_with_version(&bytes, FormatVersion::V2)?;
    Ok(list.entries().to_vec())
}

/// The Iceberg metadata leads to every file of the Delta version, under the column ids that
/// the data files carry.
#[tokio::test]
async fn write_metadata_of_a_table_version() -> TestResult {
    let dir = tempfile::tempdir()?;
    let table_path = dir.path().join("my table");
    let table = create_table(&table_path, [ENABLE]).await?;
    let table = table
        .write(vec![batch(&[Some(1), None, Some(3)], "a")])
        .await?;
    let table = table.write(vec![batch(&[Some(7)], "b")]).await?;
    let root = format!("file://{}", table_path.display());

    let location = write_metadata(&table).await?;

    assert_eq!(location, format!("{root}/metadata/v3.metadata.json"));
    assert_eq!(
        std::fs::read_to_string(table_path.join("metadata/version-hint.text"))?,
        "3"
    );
    let metadata = read_json(&location)?;
    assert_eq!(metadata["format-version"], 2);
    assert_eq!(metadata["location"], root);
    assert_eq!(
        metadata["table-uuid"],
        table.snapshot()?.metadata().id().to_string()
    );
    assert_eq!(metadata["last-column-id"], 7);
    assert_eq!(metadata["properties"]["delta-version"], "2");

    // The ids of the Delta schema, with the nested ids on the array element and the map entries
    let fields: HashMap<&str, &Value> = metadata["schemas"][0]["fields"]
        .as_array()
        .unwrap()
        .iter()
        .map(|field| (field["name"].as_str().unwrap(), field))
        .collect();
    let schema = table.snapshot()?.schema();
    for (name, field) in &fields {
        assert_eq!(
            field["id"].as_i64(),
            schema.field(name).unwrap().column_mapping_id(),
            "{name}"
        );
    }
    assert_eq!(fields["id"]["type"], "int");
    assert_eq!(
        fields["tags"]["type"],
        json!({"type": "list", "element-id": 5, "element-required": false, "element": "string"})
    );
    assert_eq!(
        fields["attrs"]["type"],
        json!({
            "type": "map", "key-id": 6, "key": "string",
            "value-id": 7, "value-required": false, "value": "int",
        })
    );
    assert_eq!(
        metadata["partition-specs"][0]["fields"],
        json!([{
            "name": "part", "transform": "identity",
            "source-id": fields["part"]["id"], "field-id": 1000,
        }])
    );
    assert_eq!(metadata["last-partition-id"], 1000);

    let snapshot = &metadata["snapshots"][0];
    assert_eq!(metadata["current-snapshot-id"], snapshot["snapshot-id"]);
    assert_eq!(snapshot["sequence-number"], 3);
    assert_eq!(snapshot["summary"]["total-records"], "4");
    assert_eq!(snapshot["summary"]["total-data-files"], "2");

    let manifests = read_manifest_list(snapshot["manifest-list"].as_str().unwrap())?;
    let [manifest] = &manifests[..] else {
        panic!("{manifests:?}");
    };
    assert_eq!(manifest.sequence_number, 3);
    assert_eq!(manifest.added_files_count, Some(2));
    assert_eq!(manifest.added_rows_count, Some(4));
    let part = &manifest.partitions.as_ref().unwrap()[0];
    assert_eq!(part.lower_bound.as_deref(), Some(&b"a".to_vec()));
    assert_eq!(part.upper_bound.as_deref(), Some(&b"b".to_vec()));
    let manifest_bytes = std::fs::read(local(&manifest.manifest_path))?;
    assert_eq!(manifest.manifest_length, manifest_bytes.len() as i64);

    let manifest = Manifest::parse_avro(&manifest_bytes)?;
    let mut entries = manifest.entries().to_vec();
    entries.sort_by_key(|entry| entry.data_file().record_count());
    let [second, first] = &entries[..] else {
        panic!("{entries:?}");
    };
    let id = fields["id"]["id"].as_i64().unwrap() as i32;
    for (entry, part, rows, nulls, min, max) in
        [(first, "a", 3, 1, 1_i32, 3_i32), (second, "b", 1, 0, 7, 7)]
    {
        assert_eq!(entry.snapshot_id(), snapshot["snapshot-id"].as_i64());
        assert_eq!(entry.sequence_number(), Some(3));
        let file = entry.data_file();
        let path = local(file.file_path());
        assert_eq!(file.file_size_in_bytes(), std::fs::metadata(path)?.len());
        assert_eq!(
            file.partition(),
            &Struct::from_iter([Some(Literal::string(part))])
        );
        assert_eq!(file.record_count(), rows);
        assert_eq!(file.null_value_counts().get(&id), Some(&nulls));
        assert_eq!(file.lower_bounds().get(&id), Some(&Datum::int(min)));
        assert_eq!(file.upper_bounds().get(&id), Some(&Datum::int(max)));
    }

    // The metadata of a version is written once
    let written = std::fs::metadata(local(&location))?.modified()?;
    assert_eq!(write_metadata(&table).await?, location);
    assert_eq!(std::fs::metadata(local(&location))?.modified()?, written);

    // A later version gets its own metadata file, which lists the files of that version
    let table = table.write(vec![batch(&[Some(9)], "b")]).await?;
    let location = write_metadata(&table).await?;
    assert_eq!(location, format!("{root}/metadata/v4.metadata.json"));
    assert_eq!(
        std::fs::read_to_string(table_path.join("metadata/version-hint.text"))?,
        "4"
    );
    let metadata = read_json(&location)?;
    assert_eq!(metadata["snapshots"][0]["summary"]["total-data-files"], "3");
    assert_eq!(metadata["snapshots"].as_array().map(Vec::len), Some(1));

    Ok(())
}

/// A table without files has a snapshot without manifests.
#[tokio::test]
async fn write_metadata_of_an_empty_table() -> TestResult {
    let dir = tempfile::tempdir()?;
    let table = create_table(&dir.path().join("t"), [ENABLE]).await?;

    let metadata = read_json(&write_metadata(&table).await?)?;

    let snapshot = &metadata["snapshots"][0];
    assert_eq!(snapshot["summary"]["total-records"], "0");
    assert!(read_manifest_list(snapshot["manifest-list"].as_str().unwrap())?.is_empty());
    Ok(())
}

/// Only a table whose files all follow icebergCompatV2 gets Iceberg metadata.
#[tokio::test]
async fn write_metadata_needs_iceberg_compat_v2() -> TestResult {
    let unsupported = |result: Result<String, Error>| match result {
        Err(Error::Unsupported(message)) => message,
        other => panic!("{other:?}"),
    };

    let dir = tempfile::tempdir()?;
    let table_path = dir.path().join("t");
    let table = create_table(&table_path, [("delta.columnMapping.mode", Some("name"))]).await?;
    let table = table.write(vec![batch(&[Some(1)], "a")]).await?;
    assert_eq!(
        unsupported(write_metadata(&table).await),
        "delta.enableIcebergCompatV2 is not enabled"
    );

    // The file from before the property lacks the nested ids that the schema has since then
    let table = table
        .set_tbl_properties()
        .with_properties(HashMap::from([(ENABLE.0.to_string(), "true".to_string())]))
        .await?;
    let message = unsupported(write_metadata(&table).await);
    assert!(
        message.ends_with("was not written for icebergCompatV2"),
        "{message}"
    );
    assert!(!table_path.join("metadata").exists());
    Ok(())
}
