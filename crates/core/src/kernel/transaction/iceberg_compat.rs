//! Writer requirements of the Iceberg compatibility table features.
//!
//! <https://github.com/delta-io/delta/blob/master/PROTOCOL.md#iceberg-compatibility-v2>

use std::collections::HashMap;

use delta_kernel::table_configuration::TableConfiguration;
use delta_kernel::table_features::TableFeature;
use url::Url;

use super::{TableReference, TransactionError};
use crate::kernel::{Action, Add, ProtocolExt as _};

/// The tag on the files written while a version from 2 on is enabled. It is not part of the
/// protocol: delta-spark writes it and rewrites the files without it when a table is upgraded.
const ICEBERG_COMPAT_VERSION_TAG: &str = "ICEBERG_COMPAT_VERSION";

/// The table properties of all versions. A table has at most one of them enabled.
const ENABLE_PROPERTIES: [&str; 3] = [
    "delta.enableIcebergCompatV1",
    "delta.enableIcebergCompatV2",
    "delta.enableIcebergCompatV3",
];
const ENABLE_DELETION_VECTORS: &str = "delta.enableDeletionVectors";
const COLUMN_MAPPING_MODE: &str = "delta.columnMapping.mode";

/// A version of the Iceberg compatibility requirements that delta-rs writes.
///
/// From version 2 on the versions ask the same of the data files: they keep the partition
/// columns, their array elements and map keys and values carry a field id, and their add actions
/// carry the [`ICEBERG_COMPAT_VERSION_TAG`]. What a commit is checked for differs per version.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum IcebergCompatVersion {
    V2,
}

impl IcebergCompatVersion {
    const ALL: [Self; 1] = [Self::V2];

    fn property(self) -> &'static str {
        match self {
            Self::V2 => "delta.enableIcebergCompatV2",
        }
    }

    fn feature(self) -> TableFeature {
        match self {
            Self::V2 => TableFeature::IcebergCompatV2,
        }
    }

    /// The tags of an add action for a file written while this version is enabled.
    pub(crate) fn file_tags(self) -> HashMap<String, Option<String>> {
        let version = match self {
            Self::V2 => "2",
        };
        HashMap::from([(
            ICEBERG_COMPAT_VERSION_TAG.to_string(),
            Some(version.to_string()),
        )])
    }

    /// Version 2 has no place for deletion vectors, Iceberg tables of version 3 do.
    fn allows_deletion_vectors(self) -> bool {
        match self {
            Self::V2 => false,
        }
    }

    fn violation(self, message: impl Into<String>) -> TransactionError {
        TransactionError::IcebergCompat {
            feature: self.feature(),
            message: message.into(),
        }
    }
}

fn is_true(configuration: &HashMap<String, String>, key: &str) -> bool {
    configuration
        .get(key)
        .is_some_and(|value| value.eq_ignore_ascii_case("true"))
}

/// The version that the table properties in `configuration` enable, if any.
pub(crate) fn enabled(configuration: &HashMap<String, String>) -> Option<IcebergCompatVersion> {
    IcebergCompatVersion::ALL
        .into_iter()
        .find(|version| is_true(configuration, version.property()))
}

fn check_add(version: IcebergCompatVersion, add: &Add) -> Result<(), TransactionError> {
    if add.deletion_vector.is_some() && !version.allows_deletion_vectors() {
        return Err(version.violation(format!("the file '{}' has a deletion vector", add.path)));
    }
    let has_num_records = add
        .stats
        .as_deref()
        .and_then(|stats| serde_json::from_str::<serde_json::Value>(stats).ok())
        .is_some_and(|stats| stats.get("numRecords").is_some_and(|value| value.is_i64()));
    if !has_num_records {
        return Err(version.violation(format!(
            "the file '{}' has no numRecords statistic",
            add.path
        )));
    }
    Ok(())
}

/// Checks the table that a commit of `actions` on top of `snapshot` produces. A table without
/// Iceberg compatibility enabled passes.
pub(crate) fn check_commit(
    snapshot: Option<&dyn TableReference>,
    actions: &[Action],
) -> Result<(), TransactionError> {
    let mut new_metadata = None;
    let mut new_protocol = None;
    let mut adds = Vec::new();
    for action in actions {
        match action {
            Action::Metadata(metadata) => new_metadata = Some(metadata),
            Action::Protocol(protocol) => new_protocol = Some(protocol),
            Action::Add(add) => adds.push(add),
            _ => {}
        }
    }

    let Some(metadata) = new_metadata.or(snapshot.map(|snapshot| snapshot.metadata())) else {
        return Ok(());
    };
    let configuration = metadata.configuration();
    let Some(version) = enabled(configuration) else {
        return Ok(());
    };

    let protocol = new_protocol.or(snapshot.map(|snapshot| snapshot.protocol()));
    let has_feature = protocol.is_some_and(|protocol| {
        protocol
            .writer_features_set()
            .is_some_and(|features| features.contains(&version.feature()))
    });
    if !has_feature {
        return Err(version.violation("the protocol does not list it as a writer feature"));
    }
    if !matches!(
        configuration.get(COLUMN_MAPPING_MODE).map(String::as_str),
        Some("name" | "id")
    ) {
        return Err(version.violation("column mapping must be enabled"));
    }
    if is_true(configuration, ENABLE_DELETION_VECTORS) && !version.allows_deletion_vectors() {
        return Err(version.violation("deletion vectors must not be enabled"));
    }
    if let Some(other) = ENABLE_PROPERTIES
        .into_iter()
        .find(|property| *property != version.property() && is_true(configuration, property))
    {
        return Err(version.violation(format!("{other} must not be set as well")));
    }

    // Kernel checks the column types of the table when it builds the table configuration.
    // Doing that here keeps a table that can no longer be loaded from being committed.
    if let (Some(protocol), true) = (protocol, new_metadata.is_some() || new_protocol.is_some()) {
        let (table_root, table_version) = match snapshot {
            Some(snapshot) => {
                let current = snapshot.eager_snapshot().table_configuration();
                (current.table_root().clone(), current.version())
            }
            // A new table. The table root plays no part in the checks.
            None => (
                Url::parse("memory:///").map_err(|err| version.violation(err.to_string()))?,
                0,
            ),
        };
        TableConfiguration::try_new(
            metadata.clone(),
            protocol.clone(),
            table_root,
            table_version,
        )
        .map_err(|err| version.violation(err.to_string()))?;
    }

    if let (Some(snapshot), Some(_)) = (snapshot, new_metadata) {
        let current = snapshot.metadata().partition_columns();
        if !current.is_empty() && current != metadata.partition_columns() {
            return Err(version.violation(format!(
                "the partition columns cannot change from {current:?} to {:?}",
                metadata.partition_columns()
            )));
        }
    }

    adds.into_iter().try_for_each(|add| check_add(version, add))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kernel::{DataType, DeletionVectorDescriptor, StorageType, StructField};
    use crate::{DeltaResult, DeltaTable};

    fn add(stats: Option<&str>) -> Add {
        Add {
            path: "part-0.parquet".to_string(),
            stats: stats.map(str::to_string),
            ..Default::default()
        }
    }

    async fn table(properties: &[(&str, &str)]) -> DeltaResult<DeltaTable> {
        DeltaTable::new_in_memory()
            .create()
            .with_columns([
                StructField::nullable("id", DataType::INTEGER),
                StructField::nullable("part", DataType::STRING),
            ])
            .with_partition_columns(["part"])
            .with_configuration(
                properties
                    .iter()
                    .map(|(key, value)| (key.to_string(), Some(value.to_string()))),
            )
            .await
    }

    const ENABLE_ICEBERG_COMPAT_V2: &str = "delta.enableIcebergCompatV2";

    fn rejected(result: Result<(), TransactionError>, expected: &str) {
        match result {
            Err(TransactionError::IcebergCompat { feature, message }) => {
                assert_eq!(feature, TableFeature::IcebergCompatV2);
                assert!(message.contains(expected), "{message}")
            }
            other => panic!("expected an icebergCompatV2 error with '{expected}', got {other:?}"),
        }
    }

    #[tokio::test]
    async fn test_check_commit_files() -> DeltaResult<()> {
        let table = table(&[(ENABLE_ICEBERG_COMPAT_V2, "true")]).await?;
        let snapshot = table.snapshot()?.snapshot();
        let check = |add: Add| check_commit(Some(snapshot), &[Action::Add(add)]);

        assert!(check(add(Some(r#"{"numRecords":1}"#))).is_ok());
        rejected(check(add(None)), "numRecords");
        rejected(check(add(Some(r#"{"minValues":{}}"#))), "numRecords");

        let mut with_deletion_vector = add(Some(r#"{"numRecords":1}"#));
        with_deletion_vector.deletion_vector = Some(DeletionVectorDescriptor {
            storage_type: StorageType::UuidRelativePath,
            path_or_inline_dv: "ab^-aqEH.-t@S}K{vb[*k^".to_string(),
            offset: Some(1),
            size_in_bytes: 36,
            cardinality: 1,
        });
        rejected(check(with_deletion_vector), "deletion vector");

        // A table without icebergCompatV2 takes all of them
        let plain = self::table(&[]).await?;
        assert!(
            check_commit(
                Some(plain.snapshot()?.snapshot()),
                &[Action::Add(add(None))]
            )
            .is_ok()
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_check_commit_metadata() -> DeltaResult<()> {
        use crate::kernel::MetadataExt as _;

        let table = table(&[(ENABLE_ICEBERG_COMPAT_V2, "true")]).await?;
        let snapshot = table.snapshot()?.snapshot();
        let metadata = snapshot.metadata().clone();
        let check = |metadata| check_commit(Some(snapshot), &[Action::Metadata(metadata)]);

        assert!(check(metadata.clone()).is_ok());
        rejected(
            check(
                metadata
                    .clone()
                    .add_config_key(ENABLE_DELETION_VECTORS.to_string(), "true".to_string())?,
            ),
            "deletion vectors",
        );
        rejected(
            check(
                metadata
                    .clone()
                    .add_config_key(COLUMN_MAPPING_MODE.to_string(), "none".to_string())?,
            ),
            "column mapping",
        );
        rejected(
            check(metadata.clone().add_config_key(
                "delta.enableIcebergCompatV1".to_string(),
                "true".to_string(),
            )?),
            "delta.enableIcebergCompatV1",
        );
        let mut unpartitioned = serde_json::to_value(&metadata)?;
        unpartitioned["partitionColumns"] = serde_json::json!([]);
        rejected(
            check(serde_json::from_value(unpartitioned)?),
            "partition columns",
        );

        Ok(())
    }
}
