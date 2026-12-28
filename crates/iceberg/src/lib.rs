//! Iceberg metadata for Delta tables
//!
//! A Delta table with `icebergCompatV2` has data files that Iceberg readers can read. This crate
//! writes the Iceberg metadata that leads a reader to them: the table metadata, a manifest list
//! and the manifests, next to the Delta log in the `metadata` directory of the table. No data
//! file is rewritten.

use std::collections::HashMap;
use std::sync::Arc;

use bytes::Bytes;
use deltalake_core::kernel::{DataType, LogicalFileView, PrimitiveType, StructType};
use deltalake_core::{DeltaTable, DeltaTableError};
use futures::TryStreamExt;
use iceberg_spec::spec::{
    DataContentType, DataFile, DataFileBuilder, DataFileFormat, Datum, ManifestEncoderBuilder,
    ManifestListEncoder, PartitionSpec, SchemaRef, Struct, TableMetadata, Transform,
};
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutMode, PutOptions, PutPayload};
use percent_encoding::percent_decode_str;
use serde_json::{Value, json};
use url::{Position, Url};
use uuid::Uuid;

use crate::value::{Bound, partition_value, stat_value};

mod schema;
mod value;

const METADATA_DIR: &str = "metadata";
const VERSION_HINT: &str = "version-hint.text";
const ENABLE_ICEBERG_COMPAT_V2: &str = "delta.enableIcebergCompatV2";
const MAX_COLUMN_ID: &str = "delta.columnMapping.maxColumnId";
const ICEBERG_COMPAT_VERSION_TAG: &str = "ICEBERG_COMPAT_VERSION";
/// The last partition field id of a table without partition fields. Iceberg gives the first
/// partition field the next id.
const UNPARTITIONED_LAST_PARTITION_ID: i32 = 999;
/// A manifest lists at most this many data files.
const MANIFEST_FILES: usize = 20_000;

/// Why the Iceberg metadata of a Delta table could not be written.
#[derive(thiserror::Error, Debug)]
#[non_exhaustive]
pub enum Error {
    /// The table has something that Iceberg format version 2 can not describe.
    #[error("The table can not be read as an Iceberg table: {0}")]
    Unsupported(String),

    #[error(transparent)]
    Delta(#[from] DeltaTableError),

    #[error(transparent)]
    ObjectStore(#[from] object_store::Error),

    #[error(transparent)]
    Iceberg(#[from] iceberg_spec::Error),
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Writes Iceberg metadata for the loaded version of a Delta table that has `icebergCompatV2`,
/// and returns the location of the table metadata file.
///
/// The metadata describes the table as one Iceberg snapshot with every file of that version.
/// Version `n` of the Delta table becomes `metadata/v<n + 1>.metadata.json`, and
/// `metadata/version-hint.text` points readers at the newest one. A version that already has
/// its metadata file is left as it is.
pub async fn write_metadata(table: &DeltaTable) -> Result<String> {
    let snapshot = table.snapshot()?;
    let log_store = table.log_store();
    let store = log_store.object_store();
    let metadata = snapshot.metadata();
    let configuration = metadata.configuration();

    if configuration
        .get(ENABLE_ICEBERG_COMPAT_V2)
        .map(String::as_str)
        != Some("true")
    {
        return Err(Error::Unsupported(format!(
            "{ENABLE_ICEBERG_COMPAT_V2} is not enabled"
        )));
    }

    // The sequence number is past zero, which Iceberg keeps for files without one, and a later
    // Delta version gets a higher one.
    let sequence_number = i64::try_from(snapshot.version())
        .ok()
        .and_then(|version| version.checked_add(1))
        .ok_or_else(|| Error::Unsupported("the table version is out of range".into()))?;
    let location = location(log_store.root_url());
    let metadata_file = format!("v{sequence_number}.metadata.json");
    let metadata_location = format!("{location}/{METADATA_DIR}/{metadata_file}");
    let metadata_file = metadata_path(&metadata_file);
    if store.head(&metadata_file).await.is_ok() {
        return Ok(metadata_location);
    }

    let delta_schema = snapshot.schema();
    let schema = Arc::new(schema::schema(&delta_schema)?);
    let (partition_spec, partition_columns) =
        partition_spec(&delta_schema, &schema, metadata.partition_columns())?;
    let last_column_id = configuration
        .get(MAX_COLUMN_ID)
        .and_then(|id| id.parse::<i32>().ok())
        .ok_or_else(|| Error::Unsupported(format!("the table has no {MAX_COLUMN_ID}")))?;
    let table_uuid = Uuid::parse_str(metadata.id())
        .unwrap_or_else(|_| Uuid::new_v5(&Uuid::NAMESPACE_OID, metadata.id().as_bytes()));
    let snapshot_id = sequence_number;

    let mut manifests = Vec::new();
    let mut pending = Vec::new();
    let mut files = snapshot.snapshot().file_views(&*log_store, None);
    loop {
        let file = files.try_next().await?;
        if let Some(file) = &file {
            pending.push(data_file(
                file,
                &location,
                &delta_schema,
                &partition_columns,
            )?);
        }
        if pending.len() == MANIFEST_FILES || (file.is_none() && !pending.is_empty()) {
            let name = format!("{table_uuid}-{sequence_number}-m{}.avro", manifests.len());
            let mut manifest = ManifestEncoderBuilder::new(
                Some(snapshot_id),
                schema.clone(),
                partition_spec.clone(),
            )
            .build_v2_data();
            for file in pending.drain(..) {
                manifest.add_file(file, sequence_number)?;
            }
            let (bytes, manifest) = manifest.encode(format!("{location}/{METADATA_DIR}/{name}"))?;
            store.put(&metadata_path(&name), bytes.into()).await?;
            manifests.push(manifest);
        }
        if file.is_none() {
            break;
        }
    }

    let total_files: u64 = manifests
        .iter()
        .filter_map(|manifest| manifest.added_files_count)
        .map(u64::from)
        .sum();
    let total_rows: u64 = manifests
        .iter()
        .filter_map(|manifest| manifest.added_rows_count)
        .sum();
    let manifest_list_file = format!("snap-{snapshot_id}-1-{table_uuid}.avro");
    let mut manifest_list = ManifestListEncoder::v2(snapshot_id, None, sequence_number);
    manifest_list.add_manifests(manifests.into_iter())?;
    store
        .put(
            &metadata_path(&manifest_list_file),
            manifest_list.finish()?.into(),
        )
        .await?;

    let timestamp = snapshot
        .version_timestamp(snapshot.version())
        .unwrap_or_else(|| chrono::Utc::now().timestamp_millis());
    let last_partition_id = partition_spec
        .highest_field_id()
        .unwrap_or(UNPARTITIONED_LAST_PARTITION_ID);
    // The builder of the table metadata gives the fields of a new table fresh ids, and the data
    // files carry the ids of the Delta schema. So the document is put together here, and parsed
    // to have it checked.
    let table_metadata = json!({
        "format-version": 2,
        "table-uuid": table_uuid.to_string(),
        "location": location,
        "last-sequence-number": sequence_number,
        "last-updated-ms": timestamp,
        "last-column-id": last_column_id,
        "current-schema-id": 0,
        "schemas": [schema],
        "default-spec-id": 0,
        "partition-specs": [partition_spec],
        "last-partition-id": last_partition_id,
        "default-sort-order-id": 0,
        "sort-orders": [{"order-id": 0, "fields": []}],
        "properties": {
            "delta-version": snapshot.version().to_string(),
            "delta-timestamp": timestamp.to_string(),
        },
        "current-snapshot-id": snapshot_id,
        "snapshots": [{
            "snapshot-id": snapshot_id,
            "sequence-number": sequence_number,
            "timestamp-ms": timestamp,
            "manifest-list": format!("{location}/{METADATA_DIR}/{manifest_list_file}"),
            "summary": {
                "operation": "append",
                "added-data-files": total_files.to_string(),
                "added-records": total_rows.to_string(),
                "total-data-files": total_files.to_string(),
                "total-records": total_rows.to_string(),
                "total-delete-files": "0",
                "total-position-deletes": "0",
                "total-equality-deletes": "0",
            },
            "schema-id": 0,
        }],
        "snapshot-log": [{"timestamp-ms": timestamp, "snapshot-id": snapshot_id}],
        "metadata-log": [],
        "refs": {"main": {"snapshot-id": snapshot_id, "type": "branch"}},
    });

    let table_metadata =
        TableMetadata::from_file_bytes(table_metadata.to_string().as_bytes(), None)?;
    let bytes = table_metadata.to_file_bytes()?;
    put_new(&*store, &metadata_file, bytes.into()).await?;
    advance_version_hint(&*store, sequence_number).await?;
    Ok(metadata_location)
}

fn metadata_path(name: &str) -> Path {
    Path::from_iter([METADATA_DIR, name])
}

/// The location of the table as Iceberg metadata names it: with its scheme, and without the
/// percent-encoding of a URL.
fn location(root: &Url) -> String {
    let path = percent_decode_str(root.path()).decode_utf8_lossy();
    let prefix = &root[..Position::BeforePath];
    format!("{prefix}{}", path.trim_end_matches('/'))
}

/// Writes a file that must not replace one that another writer got in first. Whoever wins,
/// the file describes the same version of the table.
async fn put_new(store: &dyn ObjectStore, path: &Path, bytes: Bytes) -> Result<()> {
    let options = PutOptions {
        mode: PutMode::Create,
        ..Default::default()
    };
    let payload = PutPayload::from(bytes);
    match store.put_opts(path, payload.clone(), options).await {
        Ok(_) | Err(object_store::Error::AlreadyExists { .. }) => Ok(()),
        Err(object_store::Error::NotImplemented { .. }) => {
            store.put(path, payload).await?;
            Ok(())
        }
        Err(error) => Err(error.into()),
    }
}

/// Points the version hint at a metadata file, unless it already points at a later one.
async fn advance_version_hint(store: &dyn ObjectStore, version: i64) -> Result<()> {
    let path = metadata_path(VERSION_HINT);
    let current = match store.get(&path).await {
        Ok(hint) => String::from_utf8_lossy(&hint.bytes().await?)
            .trim()
            .parse::<i64>()
            .ok(),
        Err(object_store::Error::NotFound { .. }) => None,
        Err(error) => return Err(error.into()),
    };
    if current.is_none_or(|current| current < version) {
        store.put(&path, version.to_string().into()).await?;
    }
    Ok(())
}

/// The identity partition spec for the partition columns of the Delta table, and for each of
/// its fields the key and the type that its values have in the Delta log.
fn partition_spec(
    delta_schema: &StructType,
    schema: &SchemaRef,
    columns: &[String],
) -> Result<(PartitionSpec, Vec<(String, PrimitiveType)>)> {
    let mut spec = PartitionSpec::builder(schema.clone()).with_spec_id(0);
    let mut values = Vec::with_capacity(columns.len());
    for column in columns {
        let field = delta_schema.field(column);
        let Some((field, DataType::Primitive(primitive))) = field.map(|f| (f, f.data_type()))
        else {
            return Err(Error::Unsupported(format!(
                "partition column '{column}' is not a primitive column of the table"
            )));
        };
        spec = spec.add_partition_field(column, column, Transform::Identity)?;
        values.push((schema::physical_name(field).to_string(), primitive.clone()));
    }
    Ok((spec.build()?, values))
}

/// The absolute location of a data file, whose path in the Delta log is relative to the table
/// unless it has a scheme.
fn file_location(table_location: &str, path: &str) -> String {
    if path.contains("://") {
        path.to_string()
    } else {
        format!("{table_location}/{}", path.trim_start_matches('/'))
    }
}

fn data_file(
    file: &LogicalFileView,
    table_location: &str,
    schema: &StructType,
    partition_columns: &[(String, PrimitiveType)],
) -> Result<DataFile> {
    let path = file.path();
    let unsupported = |reason: &str| Error::Unsupported(format!("file '{path}' {reason}"));
    if file.deletion_vector_descriptor().is_some() {
        return Err(unsupported("has a deletion vector"));
    }
    // A file from before the feature was enabled may lack what the feature asks of a file.
    let compat_version = file
        .tags()
        .and_then(|mut tags| tags.remove(ICEBERG_COMPAT_VERSION_TAG).flatten());
    if compat_version.as_deref() != Some("2") {
        return Err(unsupported("was not written for icebergCompatV2"));
    }
    let stats: Value = file
        .stats()
        .and_then(|stats| serde_json::from_str(&stats).ok())
        .unwrap_or_default();
    let record_count = stats["numRecords"]
        .as_u64()
        .ok_or_else(|| unsupported("has no numRecords in its statistics"))?;
    let size = u64::try_from(file.size()).map_err(|_| unsupported("has a negative size"))?;

    let partition_values = file.partition_values_map();
    let partition = partition_columns.iter().map(|(name, primitive)| {
        let raw = partition_values.get(name);
        partition_value(primitive, raw.and_then(|raw| raw.as_deref()))
    });
    let stats = ["nullCount", "minValues", "maxValues"].map(|kind| &stats[kind]);
    let mut column_stats = ColumnStats::default();
    column_stats.collect(schema, stats);

    DataFileBuilder::default()
        .content(DataContentType::Data)
        .file_path(file_location(table_location, &path))
        .file_format(DataFileFormat::Parquet)
        .partition(partition.collect::<Result<Struct>>()?)
        .record_count(record_count)
        .file_size_in_bytes(size)
        .null_value_counts(column_stats.null_counts)
        .lower_bounds(column_stats.lower_bounds)
        .upper_bounds(column_stats.upper_bounds)
        .build()
        .map_err(|error| unsupported(&error.to_string()))
}

/// The statistics of the primitive columns of a file, by field id.
#[derive(Debug, Default)]
struct ColumnStats {
    null_counts: HashMap<i32, u64>,
    lower_bounds: HashMap<i32, Datum>,
    upper_bounds: HashMap<i32, Datum>,
}

impl ColumnStats {
    /// Collects the statistics of the columns of `schema`, which the Delta log nests like the
    /// schema and keys by physical name.
    fn collect(&mut self, schema: &StructType, stats: [&Value; 3]) {
        let [null_counts, min_values, max_values] = stats;
        for field in schema.fields() {
            let name = schema::physical_name(field);
            match (field.data_type(), schema::field_id(field)) {
                (DataType::Primitive(primitive), Ok(id)) => {
                    let count = null_counts[name].as_u64().map(|count| (id, count));
                    self.null_counts.extend(count);
                    let bound = |values: &Value, bound| {
                        Some((id, stat_value(primitive, &values[name], bound)?))
                    };
                    self.lower_bounds.extend(bound(min_values, Bound::Lower));
                    self.upper_bounds.extend(bound(max_values, Bound::Upper));
                }
                (DataType::Struct(fields), _) => {
                    self.collect(fields, stats.map(|stats| &stats[name]))
                }
                _ => {}
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::test_utils::{field, schema, struct_type};

    #[test]
    fn test_locations() -> std::result::Result<(), url::ParseError> {
        for (url, expected) in [
            ("file:///tmp/my%20table/", "file:///tmp/my table"),
            ("s3://bucket/a/b", "s3://bucket/a/b"),
            (
                "abfss://container@account.dfs.core.windows.net/table/",
                "abfss://container@account.dfs.core.windows.net/table",
            ),
        ] {
            assert_eq!(location(&Url::parse(url)?), expected);
        }
        assert_eq!(
            file_location("s3://bucket/table", "part=a%20b/file.parquet"),
            "s3://bucket/table/part=a%20b/file.parquet"
        );
        assert_eq!(
            file_location("s3://bucket/table", "s3://other/file.parquet"),
            "s3://other/file.parquet"
        );
        Ok(())
    }

    #[test]
    fn test_column_stats() {
        let tags = json!({"type": "array", "elementType": "long", "containsNull": true});
        let schema = schema(json!([
            field("id", json!("long"), 1, json!({})),
            field(
                "inner",
                struct_type(json!([field("name", json!("string"), 3, json!({}))])),
                2,
                json!({}),
            ),
            field("tags", tags, 4, json!({"col-4.element": 5})),
        ]));
        let null_counts = json!({"col-1": 0, "col-2": {"col-3": 2}, "col-4": 1});
        let min_values = json!({"col-1": 1, "col-2": {"col-3": "a"}});
        let max_values = json!({"col-1": 9});

        let mut stats = ColumnStats::default();
        stats.collect(&schema, [&null_counts, &min_values, &max_values]);

        assert_eq!(stats.null_counts, HashMap::from([(1, 0), (3, 2)]));
        assert_eq!(
            stats.lower_bounds,
            HashMap::from([(1, Datum::long(1)), (3, Datum::string("a"))])
        );
        assert_eq!(stats.upper_bounds, HashMap::from([(1, Datum::long(9))]));
    }
}
