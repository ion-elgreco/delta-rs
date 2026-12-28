//! Manifests and the manifest list of a snapshot, in Iceberg format version 2

use std::cmp::Ordering;
use std::collections::HashMap;

use apache_avro::types::Value as AvroValue;
use apache_avro::types::Value::{Array, Boolean, Bytes, Int, Long, Null, Record, Union};
use apache_avro::{Schema, Writer};
use delta_kernel::expressions::Scalar;
use deltalake_core::kernel::PrimitiveType;
use serde_json::{Value, json};

use crate::value::{avro_type, avro_value, bound_bytes};
use crate::{Error, Result};

const FORMAT_VERSION: &str = "2";
/// Entry status of a file that the snapshot of the manifest adds
const STATUS_ADDED: i32 = 1;
/// Content of a data file and of a manifest that lists data files
const CONTENT_DATA: i32 = 0;

/// An identity partition field of the table.
#[derive(Debug)]
pub(crate) struct PartitionField {
    /// The logical name of the partition column
    pub(crate) name: String,
    /// The key of the column in the partition values of the Delta log
    pub(crate) physical_name: String,
    /// The field id of the partition column in the schema
    pub(crate) source_id: i32,
    /// The id of the field in the partition tuple
    pub(crate) field_id: i32,
    pub(crate) primitive: PrimitiveType,
}

/// The partition fields as they are in the table metadata and in the header of a manifest.
pub(crate) fn partition_spec_json(fields: &[PartitionField]) -> Value {
    let field = |field: &PartitionField| {
        json!({
            "name": field.name,
            "transform": "identity",
            "source-id": field.source_id,
            "field-id": field.field_id,
        })
    };
    fields.iter().map(field).collect()
}

/// A data file of the Delta table, as an Iceberg manifest describes it.
#[derive(Debug, Default)]
pub(crate) struct DataFile {
    /// The location of the file with its scheme
    pub(crate) path: String,
    /// One value per partition field, in the order of the partition spec
    pub(crate) partition: Vec<Option<Scalar>>,
    pub(crate) record_count: i64,
    pub(crate) size: i64,
    /// Null counts, by field id
    pub(crate) null_counts: Vec<(i32, i64)>,
    /// Serialized lower bounds, by field id
    pub(crate) lower_bounds: Vec<(i32, Vec<u8>)>,
    /// Serialized upper bounds, by field id
    pub(crate) upper_bounds: Vec<(i32, Vec<u8>)>,
}

/// What the manifest list holds about one manifest.
#[derive(Debug)]
pub(crate) struct ManifestFile {
    path: String,
    length: usize,
    pub(crate) files: i64,
    pub(crate) rows: i64,
    /// The value range of each partition field over the files of the manifest
    partitions: Vec<PartitionSummary>,
}

#[derive(Debug, Default)]
struct PartitionSummary {
    contains_null: bool,
    lower: Option<Scalar>,
    upper: Option<Scalar>,
}

impl PartitionSummary {
    fn update(&mut self, value: Option<&Scalar>) {
        let Some(value) = value else {
            self.contains_null = true;
            return;
        };
        let beyond = |bound: &Option<Scalar>, ordering| {
            let cmp = |bound| value.logical_partial_cmp(bound) == Some(ordering);
            bound.as_ref().is_none_or(cmp)
        };
        if beyond(&self.lower, Ordering::Less) {
            self.lower = Some(value.clone());
        }
        if beyond(&self.upper, Ordering::Greater) {
            self.upper = Some(value.clone());
        }
    }
}

fn record<const N: usize>(fields: [(&str, AvroValue); N]) -> AvroValue {
    Record(fields.map(|(name, value)| (name.into(), value)).into())
}

fn optional(value: Option<AvroValue>) -> AvroValue {
    match value {
        Some(value) => Union(1, Box::new(value)),
        None => Union(0, Box::new(Null)),
    }
}

/// A map with integer keys, which Iceberg stores as an array of key and value records.
fn int_map<T>(entries: &[(i32, T)], value: impl Fn(&T) -> AvroValue) -> AvroValue {
    let entry = |(key, entry): &(i32, T)| record([("key", Int(*key)), ("value", value(entry))]);
    optional((!entries.is_empty()).then(|| Array(entries.iter().map(entry).collect())))
}

fn field(name: &str, id: i32, avro_type: Value) -> Value {
    json!({"name": name, "type": avro_type, "field-id": id})
}

fn optional_field(name: &str, id: i32, avro_type: Value) -> Value {
    json!({"name": name, "type": ["null", avro_type], "default": null, "field-id": id})
}

fn int_map_type(key_id: i32, value_id: i32, value_type: &str) -> Value {
    let fields = [
        field("key", key_id, json!("int")),
        field("value", value_id, json!(value_type)),
    ];
    let entry =
        json!({"type": "record", "name": format!("k{key_id}_v{value_id}"), "fields": fields});
    json!({"type": "array", "logicalType": "map", "items": entry})
}

fn list_type(element_id: i32, element_type: &str) -> Value {
    json!({"type": "array", "items": element_type, "element-id": element_id})
}

/// The name of an Iceberg field as an Avro name, which holds only letters, digits and underscores.
fn avro_name(name: &str) -> String {
    let mut avro = String::with_capacity(name.len());
    for (index, character) in name.chars().enumerate() {
        match character {
            '_' | 'a'..='z' | 'A'..='Z' => avro.push(character),
            '0'..='9' if index > 0 => avro.push(character),
            '0'..='9' => avro.extend(['_', character]),
            _ => {
                let mut units = [0; 2];
                for unit in character.encode_utf16(&mut units) {
                    avro.push_str(&format!("_x{unit:X}"));
                }
            }
        }
    }
    avro
}

fn manifest_entry_schema(partition_fields: &[PartitionField]) -> Result<Schema> {
    let mut named = Vec::new();
    let mut partition = Vec::new();
    for field in partition_fields {
        let unsupported = || {
            let (name, primitive) = (&field.name, &field.primitive);
            Error::Unsupported(format!("partition column '{name}' has type {primitive}"))
        };
        let mut avro_type = avro_type(&field.primitive).ok_or_else(unsupported)?;
        // A file defines a named type once. PyIceberg does not follow a reference to the
        // first definition, so a later column of the same type gets a name of its own.
        if let Some(name) = avro_type.get("name").cloned() {
            if named.contains(&name) {
                avro_type["name"] = json!(format!(
                    "{}_{}",
                    name.as_str().unwrap_or(""),
                    field.field_id
                ));
            }
            named.push(name);
        }
        partition.push(optional_field(
            &avro_name(&field.name),
            field.field_id,
            avro_type,
        ));
    }
    let data_file = json!({"type": "record", "name": "r2", "fields": [
        field("content", 134, json!("int")),
        field("file_path", 100, json!("string")),
        field("file_format", 101, json!("string")),
        field("partition", 102, json!({"type": "record", "name": "r102", "fields": partition})),
        field("record_count", 103, json!("long")),
        field("file_size_in_bytes", 104, json!("long")),
        optional_field("column_sizes", 108, int_map_type(117, 118, "long")),
        optional_field("value_counts", 109, int_map_type(119, 120, "long")),
        optional_field("null_value_counts", 110, int_map_type(121, 122, "long")),
        optional_field("nan_value_counts", 137, int_map_type(138, 139, "long")),
        optional_field("lower_bounds", 125, int_map_type(126, 127, "bytes")),
        optional_field("upper_bounds", 128, int_map_type(129, 130, "bytes")),
        optional_field("key_metadata", 131, json!("bytes")),
        optional_field("split_offsets", 132, list_type(133, "long")),
        optional_field("equality_ids", 135, list_type(136, "int")),
        optional_field("sort_order_id", 140, json!("int")),
    ]});
    Ok(Schema::parse(json!({
        "type": "record", "name": "manifest_entry", "fields": [
            field("status", 0, json!("int")),
            optional_field("snapshot_id", 1, json!("long")),
            optional_field("sequence_number", 3, json!("long")),
            optional_field("file_sequence_number", 4, json!("long")),
            field("data_file", 2, data_file),
        ],
    }))?)
}

fn manifest_list_schema() -> Result<Schema> {
    let partition_summary = json!({"type": "record", "name": "r508", "fields": [
        field("contains_null", 509, json!("boolean")),
        optional_field("contains_nan", 518, json!("boolean")),
        optional_field("lower_bound", 510, json!("bytes")),
        optional_field("upper_bound", 511, json!("bytes")),
    ]});
    let partitions = json!({"type": "array", "items": partition_summary, "element-id": 508});
    Ok(Schema::parse(json!({
        "type": "record", "name": "manifest_file", "fields": [
            field("manifest_path", 500, json!("string")),
            field("manifest_length", 501, json!("long")),
            field("partition_spec_id", 502, json!("int")),
            field("content", 517, json!("int")),
            field("sequence_number", 515, json!("long")),
            field("min_sequence_number", 516, json!("long")),
            field("added_snapshot_id", 503, json!("long")),
            field("added_files_count", 504, json!("int")),
            field("existing_files_count", 505, json!("int")),
            field("deleted_files_count", 506, json!("int")),
            field("added_rows_count", 512, json!("long")),
            field("existing_rows_count", 513, json!("long")),
            field("deleted_rows_count", 514, json!("long")),
            optional_field("partitions", 507, partitions),
            optional_field("key_metadata", 519, json!("bytes")),
        ],
    }))?)
}

/// An Avro file with the records and the Iceberg properties in its header.
fn avro_file(
    schema: &Schema,
    properties: &[(&str, String)],
    records: impl IntoIterator<Item = Result<AvroValue>>,
) -> Result<Vec<u8>> {
    // PyIceberg reads a file whose header names no codec as compressed.
    let codec = HashMap::from([("avro.codec".into(), Bytes(b"null".to_vec()))]);
    let mut writer = Writer::builder()
        .schema(schema)
        .writer(Vec::new())
        .user_metadata(codec)
        .build()?;
    for (key, value) in properties {
        writer.add_user_metadata((*key).into(), value)?;
    }
    for record in records {
        writer.append_value(record?)?;
    }
    Ok(writer.into_inner()?)
}

/// Writes the manifests of one snapshot, which adds every file it lists.
pub(crate) struct ManifestWriter<'a> {
    schema: Schema,
    properties: [(&'static str, String); 6],
    partition_fields: &'a [PartitionField],
    snapshot_id: i64,
}

impl<'a> ManifestWriter<'a> {
    pub(crate) fn try_new(
        table_schema: &Value,
        partition_fields: &'a [PartitionField],
        snapshot_id: i64,
    ) -> Result<Self> {
        let partition_spec = partition_spec_json(partition_fields);
        Ok(Self {
            schema: manifest_entry_schema(partition_fields)?,
            properties: [
                ("schema", table_schema.to_string()),
                ("schema-id", "0".into()),
                ("partition-spec", partition_spec.to_string()),
                ("partition-spec-id", "0".into()),
                ("format-version", FORMAT_VERSION.into()),
                ("content", "data".into()),
            ],
            partition_fields,
            snapshot_id,
        })
    }

    /// The bytes of the manifest at `path` with these files, and its entry in the manifest list.
    pub(crate) fn manifest(
        &self,
        files: &[DataFile],
        path: String,
    ) -> Result<(Vec<u8>, ManifestFile)> {
        let mut partitions = Vec::new();
        partitions.resize_with(self.partition_fields.len(), PartitionSummary::default);
        let names = self.partition_fields.iter().map(|field| &field.name);
        let records = files.iter().map(|file| {
            let mut partition = Vec::with_capacity(partitions.len());
            for ((name, value), summary) in names.clone().zip(&file.partition).zip(&mut partitions)
            {
                summary.update(value.as_ref());
                let value = value.as_ref().map(avro_value).transpose()?;
                partition.push((avro_name(name), optional(value)));
            }
            let data_file = record([
                ("content", Int(CONTENT_DATA)),
                ("file_path", AvroValue::String(file.path.clone())),
                ("file_format", AvroValue::String("PARQUET".into())),
                ("partition", Record(partition)),
                ("record_count", Long(file.record_count)),
                ("file_size_in_bytes", Long(file.size)),
                ("column_sizes", optional(None)),
                ("value_counts", optional(None)),
                (
                    "null_value_counts",
                    int_map(&file.null_counts, |count| Long(*count)),
                ),
                ("nan_value_counts", optional(None)),
                (
                    "lower_bounds",
                    int_map(&file.lower_bounds, |bound| Bytes(bound.clone())),
                ),
                (
                    "upper_bounds",
                    int_map(&file.upper_bounds, |bound| Bytes(bound.clone())),
                ),
                ("key_metadata", optional(None)),
                ("split_offsets", optional(None)),
                ("equality_ids", optional(None)),
                ("sort_order_id", optional(None)),
            ]);
            // Without sequence numbers, the entry takes the one of the snapshot that adds it.
            Ok(record([
                ("status", Int(STATUS_ADDED)),
                ("snapshot_id", optional(Some(Long(self.snapshot_id)))),
                ("sequence_number", optional(None)),
                ("file_sequence_number", optional(None)),
                ("data_file", data_file),
            ]))
        });
        let bytes = avro_file(&self.schema, &self.properties, records)?;
        let manifest = ManifestFile {
            path,
            length: bytes.len(),
            files: files.len() as i64,
            rows: files.iter().map(|file| file.record_count).sum(),
            partitions,
        };
        Ok((bytes, manifest))
    }
}

/// The bytes of the manifest list of a snapshot that adds every file of these manifests.
pub(crate) fn manifest_list(
    manifests: &[ManifestFile],
    snapshot_id: i64,
    sequence_number: i64,
) -> Result<Vec<u8>> {
    let bound = |bound: &Option<Scalar>| optional(bound.as_ref().and_then(bound_bytes).map(Bytes));
    let partition = |summary: &PartitionSummary| {
        record([
            ("contains_null", Boolean(summary.contains_null)),
            ("contains_nan", optional(None)),
            ("lower_bound", bound(&summary.lower)),
            ("upper_bound", bound(&summary.upper)),
        ])
    };
    let records = manifests.iter().map(|manifest| {
        let partitions = Array(manifest.partitions.iter().map(partition).collect());
        Ok(record([
            ("manifest_path", AvroValue::String(manifest.path.clone())),
            ("manifest_length", Long(manifest.length as i64)),
            ("partition_spec_id", Int(0)),
            ("content", Int(CONTENT_DATA)),
            ("sequence_number", Long(sequence_number)),
            ("min_sequence_number", Long(sequence_number)),
            ("added_snapshot_id", Long(snapshot_id)),
            ("added_files_count", Int(manifest.files as i32)),
            ("existing_files_count", Int(0)),
            ("deleted_files_count", Int(0)),
            ("added_rows_count", Long(manifest.rows)),
            ("existing_rows_count", Long(0)),
            ("deleted_rows_count", Long(0)),
            ("partitions", optional(Some(partitions))),
            ("key_metadata", optional(None)),
        ]))
    });
    let properties = [
        ("snapshot-id", snapshot_id.to_string()),
        ("sequence-number", sequence_number.to_string()),
        ("format-version", FORMAT_VERSION.into()),
    ];
    avro_file(&manifest_list_schema()?, &properties, records)
}

#[cfg(test)]
mod tests {
    use apache_avro::Reader;
    use deltalake_core::kernel::DecimalType;

    use super::*;

    type TestResult<T = ()> = std::result::Result<T, Box<dyn std::error::Error>>;

    fn partition_field(name: &str, field_id: i32, primitive: PrimitiveType) -> PartitionField {
        PartitionField {
            name: name.into(),
            physical_name: format!("col-{field_id}"),
            source_id: field_id - 999,
            field_id,
            primitive,
        }
    }

    fn data_file(partition: Vec<Option<Scalar>>, record_count: i64) -> DataFile {
        DataFile {
            path: format!("file:///table/{record_count}.parquet"),
            partition,
            record_count,
            size: 100,
            null_counts: vec![(1, 0), (2, 1)],
            lower_bounds: vec![(1, vec![1, 0, 0, 0])],
            upper_bounds: vec![(1, vec![9, 0, 0, 0])],
        }
    }

    /// The JSON form of the records of an Avro file, and its schema and the properties in its
    /// header.
    fn read(bytes: &[u8]) -> TestResult<(Vec<Value>, HashMap<String, String>)> {
        let reader = Reader::new(bytes)?;
        let mut properties: HashMap<String, String> = reader
            .user_metadata()
            .iter()
            .map(|(key, value)| (key.clone(), String::from_utf8_lossy(value).into_owned()))
            .collect();
        let schema = serde_json::to_string(reader.writer_schema())?;
        properties.insert("avro.schema".into(), schema);
        let records = reader
            .map(|record| Ok(Value::try_from(record?)?))
            .collect::<TestResult<_>>()?;
        Ok((records, properties))
    }

    #[test]
    fn test_manifest() -> TestResult {
        let decimal = PrimitiveType::Decimal(DecimalType::try_new(9, 2)?);
        let fields = [
            partition_field("day", 1000, PrimitiveType::Date),
            partition_field("my col", 1001, PrimitiveType::String),
            partition_field("price", 1002, decimal.clone()),
            partition_field("cost", 1003, decimal),
        ];
        let table_schema = json!({"type": "struct", "fields": []});
        let writer = ManifestWriter::try_new(&table_schema, &fields, 7)?;
        let price = || Some(Scalar::decimal(150, 9, 2).unwrap());
        let files = [
            data_file(
                vec![Some(Scalar::Date(3)), Some("b".into()), price(), None],
                5,
            ),
            data_file(vec![Some(Scalar::Date(1)), None, price(), None], 2),
        ];
        let (bytes, manifest) = writer.manifest(&files, "file:///table/m0.avro".into())?;

        assert_eq!((manifest.files, manifest.rows), (2, 7));
        assert_eq!(manifest.length, bytes.len());
        let (records, properties) = read(&bytes)?;
        // The header names the codec: its key, then the four bytes of its value.
        let codec = b"avro.codec\x08null";
        assert!(bytes.windows(codec.len()).any(|window| window == codec));
        assert_eq!(properties["format-version"], "2");
        assert_eq!(properties["content"], "data");
        assert_eq!(properties["schema"], table_schema.to_string());
        let spec: Value = serde_json::from_str(&properties["partition-spec"])?;
        assert_eq!(
            spec[1],
            json!({"name": "my col", "transform": "identity", "source-id": 2, "field-id": 1001})
        );
        // Readers find the fields of a manifest by these ids.
        let schema: Value = serde_json::from_str(&properties["avro.schema"])?;
        let data_file = &schema["fields"][4];
        assert_eq!(data_file["field-id"], 2);
        let null_counts = &data_file["type"]["fields"][8];
        assert_eq!(null_counts["name"], "null_value_counts");
        assert_eq!(null_counts["field-id"], 110);
        assert_eq!(null_counts["type"][1]["logicalType"], "map");
        assert_eq!(
            null_counts["type"][1]["items"]["fields"][0]["field-id"],
            121
        );
        assert_eq!(
            data_file["type"]["fields"][13]["type"][1]["element-id"],
            133
        );
        let partition = &data_file["type"]["fields"][3]["type"]["fields"];
        assert_eq!(partition[1]["name"], "my_x20col");
        assert_eq!(partition[1]["field-id"], 1001);
        assert_eq!(partition[2]["type"][1]["name"], "decimal_9_2");
        assert_eq!(partition[3]["type"][1]["name"], "decimal_9_2_1003");
        assert_eq!(partition[3]["type"][1]["logicalType"], "decimal");

        assert_eq!(records.len(), 2);
        assert_eq!(records[0]["status"], 1);
        assert_eq!(records[0]["snapshot_id"], 7);
        assert_eq!(records[0]["sequence_number"], Value::Null);
        let file = &records[0]["data_file"];
        assert_eq!(file["file_path"], "file:///table/5.parquet");
        assert_eq!(file["file_format"], "PARQUET");
        assert_eq!(file["record_count"], 5);
        assert_eq!(file["partition"]["day"], 3);
        assert_eq!(file["partition"]["my_x20col"], "b");
        assert_eq!(file["partition"]["cost"], Value::Null);
        assert_eq!(
            file["null_value_counts"],
            json!([{"key": 1, "value": 0}, {"key": 2, "value": 1}])
        );
        assert_eq!(file["upper_bounds"][0]["value"], json!([9, 0, 0, 0]));
        assert_eq!(file["value_counts"], Value::Null);

        // The manifest list holds the value range of every partition field.
        let (records, properties) = read(&manifest_list(&[manifest], 7, 3)?)?;
        assert_eq!(properties["snapshot-id"], "7");
        assert_eq!(properties["sequence-number"], "3");
        assert_eq!(properties["format-version"], "2");
        let [record] = &records[..] else {
            panic!("{records:?}");
        };
        assert_eq!(record["manifest_path"], "file:///table/m0.avro");
        assert_eq!(record["manifest_length"], bytes.len());
        assert_eq!(record["sequence_number"], 3);
        assert_eq!(record["added_snapshot_id"], 7);
        assert_eq!(record["added_files_count"], 2);
        assert_eq!(record["added_rows_count"], 7);
        let summary = |contains_null: bool, lower: Value, upper: Value| {
            json!({
                "contains_null": contains_null, "contains_nan": null,
                "lower_bound": lower, "upper_bound": upper,
            })
        };
        assert_eq!(
            record["partitions"],
            json!([
                summary(false, json!([1, 0, 0, 0]), json!([3, 0, 0, 0])),
                summary(true, json!([98]), json!([98])),
                summary(false, json!([0, 150]), json!([0, 150])),
                summary(true, Value::Null, Value::Null),
            ])
        );

        assert!(read(&manifest_list(&[], 1, 1)?)?.0.is_empty());
        Ok(())
    }
}
