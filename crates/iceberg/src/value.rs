//! Partition values and column statistics of Delta files as Iceberg values

use chrono::{DateTime, NaiveDateTime};
use delta_kernel::expressions::Scalar;
use deltalake_core::kernel::PrimitiveType;
use iceberg_spec::spec::{Datum, Literal};
use serde_json::Value;

use crate::{Error, Result};

/// Delta writers keep the timestamps in file statistics to the millisecond.
const MICROS_PER_MILLI: i64 = 1000;
/// A JSON number holds this many decimal digits without loss.
const EXACT_JSON_DIGITS: u8 = 15;

/// Which end of the value range of a column a statistic is.
#[derive(Clone, Copy, PartialEq)]
pub(crate) enum Bound {
    Lower,
    Upper,
}

/// The value of a partition column, from its string in the Delta log. Null and the empty string
/// are both the null value.
pub(crate) fn partition_value(
    primitive: &PrimitiveType,
    raw: Option<&str>,
) -> Result<Option<Literal>> {
    let Some(raw) = raw else {
        return Ok(None);
    };
    let scalar = primitive
        .parse_scalar(raw)
        .map_err(|e| Error::Unsupported(format!("partition value '{raw}': {e}")))?;
    Ok(Some(match scalar {
        Scalar::Null(_) => return Ok(None),
        Scalar::Boolean(value) => Literal::bool(value),
        Scalar::Byte(value) => Literal::int(value),
        Scalar::Short(value) => Literal::int(value),
        Scalar::Integer(value) => Literal::int(value),
        Scalar::Long(value) => Literal::long(value),
        Scalar::Float(value) => Literal::float(value),
        Scalar::Double(value) => Literal::double(value),
        Scalar::String(value) => Literal::string(value),
        Scalar::Binary(value) => Literal::binary(value),
        Scalar::Date(value) => Literal::date(value),
        Scalar::Timestamp(value) => Literal::timestamptz(value),
        Scalar::TimestampNtz(value) => Literal::timestamp(value),
        Scalar::Decimal(value) => Literal::decimal(value.bits()),
        other => {
            return Err(Error::Unsupported(format!(
                "partition value {other:?} has no Iceberg type"
            )));
        }
    }))
}

/// The value that the file statistics give as the bound of a column. `None` when the statistic
/// can not be turned into an exact bound.
pub(crate) fn stat_value(primitive: &PrimitiveType, stat: &Value, bound: Bound) -> Option<Datum> {
    Some(match (primitive, stat) {
        (PrimitiveType::Byte | PrimitiveType::Short | PrimitiveType::Integer, _) => {
            Datum::int(i32::try_from(stat.as_i64()?).ok()?)
        }
        (PrimitiveType::Long, _) => Datum::long(stat.as_i64()?),
        (PrimitiveType::Float, _) => Datum::float(stat.as_f64()? as f32),
        (PrimitiveType::Double, _) => Datum::double(stat.as_f64()?),
        (PrimitiveType::Boolean, _) => Datum::bool(stat.as_bool()?),
        (PrimitiveType::String, Value::String(value)) => Datum::string(value),
        (PrimitiveType::Date, Value::String(value)) => Datum::date_from_str(value).ok()?,
        (PrimitiveType::Timestamp, Value::String(value)) => {
            Datum::timestamptz_micros(timestamp_micros(value, bound)?)
        }
        (PrimitiveType::TimestampNtz, Value::String(value)) => {
            Datum::timestamp_micros(timestamp_micros(value, bound)?)
        }
        (PrimitiveType::Decimal(decimal), Value::Number(value))
            if decimal.precision() <= EXACT_JSON_DIGITS =>
        {
            let bits = unscaled(&value.to_string(), decimal.scale())?;
            Datum::decimal_from_mantissa(bits, decimal.precision().into(), decimal.scale().into())
                .ok()?
        }
        _ => return None,
    })
}

/// The unscaled value of a decimal number in plain notation, when the scale holds all its digits.
fn unscaled(number: &str, scale: u8) -> Option<i128> {
    let (whole, fraction) = number.split_once('.').unwrap_or((number, ""));
    let scale = usize::from(scale);
    if fraction.len() > scale || !fraction.bytes().all(|digit| digit.is_ascii_digit()) {
        return None;
    }
    format!("{whole}{fraction:0<scale$}").parse().ok()
}

/// Microseconds since the epoch for a timestamp in file statistics. An upper bound that is whole
/// milliseconds is moved to the end of its millisecond, as the writer may have cut it down.
fn timestamp_micros(value: &str, bound: Bound) -> Option<i64> {
    let micros = DateTime::parse_from_rfc3339(value)
        .map(|timestamp| timestamp.timestamp_micros())
        .or_else(|_| {
            NaiveDateTime::parse_from_str(value, "%Y-%m-%dT%H:%M:%S%.f")
                .or_else(|_| NaiveDateTime::parse_from_str(value, "%Y-%m-%d %H:%M:%S%.f"))
                .map(|timestamp| timestamp.and_utc().timestamp_micros())
        })
        .ok()?;
    if bound == Bound::Upper && micros % MICROS_PER_MILLI == 0 {
        micros.checked_add(MICROS_PER_MILLI - 1)
    } else {
        Some(micros)
    }
}

#[cfg(test)]
mod tests {
    use deltalake_core::kernel::DecimalType;
    use serde_json::json;

    use super::*;

    fn decimal(precision: u8, scale: u8) -> PrimitiveType {
        PrimitiveType::Decimal(DecimalType::try_new(precision, scale).unwrap())
    }

    #[test]
    fn test_partition_values() -> Result<()> {
        let value = |primitive, raw| partition_value(&primitive, Some(raw));
        assert_eq!(partition_value(&PrimitiveType::String, None)?, None);
        assert_eq!(value(PrimitiveType::String, "")?, None);
        assert_eq!(value(PrimitiveType::Short, "7")?, Some(Literal::int(7)));
        assert_eq!(
            value(PrimitiveType::Date, "1970-01-11")?,
            Some(Literal::date(10))
        );
        assert_eq!(
            value(PrimitiveType::Timestamp, "1970-01-01 00:00:01.5")?,
            Some(Literal::timestamptz(1_500_000))
        );
        assert_eq!(value(decimal(9, 2), "-1.50")?, Some(Literal::decimal(-150)));
        assert!(value(PrimitiveType::Integer, "seven").is_err());
        Ok(())
    }

    #[test]
    fn test_stat_values() {
        let stat = |primitive, value, bound| stat_value(&primitive, &value, bound);
        assert_eq!(
            stat(PrimitiveType::Byte, json!(3), Bound::Lower),
            Some(Datum::int(3))
        );
        assert_eq!(
            stat(PrimitiveType::Integer, json!(1_i64 << 40), Bound::Lower),
            None
        );
        assert_eq!(
            stat(PrimitiveType::Date, json!("1970-01-02"), Bound::Upper),
            Some(Datum::date(1))
        );
        // The upper bound covers the microseconds that the writer dropped.
        for (bound, micros) in [(Bound::Lower, 1_000_000), (Bound::Upper, 1_000_999)] {
            assert_eq!(
                stat(
                    PrimitiveType::Timestamp,
                    json!("1970-01-01T00:00:01.000Z"),
                    bound
                ),
                Some(Datum::timestamptz_micros(micros))
            );
        }
        assert_eq!(
            stat(
                PrimitiveType::TimestampNtz,
                json!("1970-01-01T00:00:00.000123"),
                Bound::Upper
            ),
            Some(Datum::timestamp_micros(123))
        );
        // A decimal bound is stored as the unscaled value in as few bytes as hold it.
        for (value, bits, bytes) in [
            (json!(-1.5), -150, vec![0xff, 0x6a]),
            (json!(12), 1200, vec![0x04, 0xb0]),
        ] {
            let bound = stat(decimal(5, 2), value, Bound::Lower).unwrap();
            assert_eq!(bound, Datum::decimal_from_mantissa(bits, 5, 2).unwrap());
            assert_eq!(bound.to_bytes().unwrap().into_vec(), bytes);
        }
        assert_eq!(stat(decimal(5, 2), json!(1.555), Bound::Lower), None);
        assert_eq!(stat(decimal(5, 2), json!(1e-7), Bound::Lower), None);
        assert_eq!(stat(decimal(20, 2), json!(1.5), Bound::Lower), None);
        assert_eq!(stat(PrimitiveType::Long, json!("1"), Bound::Lower), None);
    }
}
