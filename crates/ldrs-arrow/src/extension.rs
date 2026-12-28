use arrow_schema::{ArrowError, DataType, extension::ExtensionType};
use serde::{Deserialize, Serialize};

/// An integer column whose values are a decimal scaled by 10^scale.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScaledInt {
    pub precision: u8,
    pub scale: i8,
}

impl ExtensionType for ScaledInt {
    const NAME: &'static str = "ldrs.scaled_int";
    type Metadata = Self;

    fn metadata(&self) -> &Self::Metadata {
        self
    }

    fn serialize_metadata(&self) -> Option<String> {
        Some(serde_json::to_string(self).expect("metadata serialization"))
    }

    fn deserialize_metadata(metadata: Option<&str>) -> Result<Self::Metadata, ArrowError> {
        deserialize(Self::NAME, metadata)
    }

    fn supports_data_type(&self, data_type: &DataType) -> Result<(), ArrowError> {
        match data_type {
            DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64 => Ok(()),
            data_type => Err(ArrowError::InvalidArgumentError(format!(
                "{} expects an integer type, found {data_type}",
                Self::NAME
            ))),
        }
    }

    fn try_new(data_type: &DataType, metadata: Self::Metadata) -> Result<Self, ArrowError> {
        match metadata {
            ScaledInt { precision, scale }
                if (1..=38).contains(&precision) && (0..=precision as i8).contains(&scale) =>
            {
                metadata.supports_data_type(data_type).map(|()| metadata)
            }
            ScaledInt { precision, scale } => Err(ArrowError::InvalidArgumentError(format!(
                "{} precision must be 1..=38 and scale 0..=precision, found ({precision}, {scale})",
                Self::NAME
            ))),
        }
    }
}

/// A string column with a declared maximum length.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Varchar {
    pub length: i32,
}

impl ExtensionType for Varchar {
    const NAME: &'static str = "ldrs.varchar";
    type Metadata = Self;

    fn metadata(&self) -> &Self::Metadata {
        self
    }

    fn serialize_metadata(&self) -> Option<String> {
        Some(serde_json::to_string(self).expect("metadata serialization"))
    }

    fn deserialize_metadata(metadata: Option<&str>) -> Result<Self::Metadata, ArrowError> {
        deserialize(Self::NAME, metadata)
    }

    fn supports_data_type(&self, data_type: &DataType) -> Result<(), ArrowError> {
        match data_type {
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => Ok(()),
            data_type => Err(ArrowError::InvalidArgumentError(format!(
                "{} expects a string type, found {data_type}",
                Self::NAME
            ))),
        }
    }

    fn try_new(data_type: &DataType, metadata: Self::Metadata) -> Result<Self, ArrowError> {
        match metadata {
            Varchar { length } if length > 0 => {
                metadata.supports_data_type(data_type).map(|()| metadata)
            }
            Varchar { length } => Err(ArrowError::InvalidArgumentError(format!(
                "{} length must be positive, found {length}",
                Self::NAME
            ))),
        }
    }
}

/// A timestamp with no time zone whose values are UTC instants, not wall-clock readings.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UtcTimestamp;

impl ExtensionType for UtcTimestamp {
    const NAME: &'static str = "ldrs.utc_timestamp";
    type Metadata = ();

    fn metadata(&self) -> &Self::Metadata {
        &()
    }

    fn serialize_metadata(&self) -> Option<String> {
        None
    }

    fn deserialize_metadata(metadata: Option<&str>) -> Result<Self::Metadata, ArrowError> {
        match metadata {
            None | Some("") => Ok(()),
            Some(metadata) => Err(ArrowError::InvalidArgumentError(format!(
                "{} expects no metadata, found '{metadata}'",
                Self::NAME
            ))),
        }
    }

    fn supports_data_type(&self, data_type: &DataType) -> Result<(), ArrowError> {
        match data_type {
            DataType::Timestamp(_, None) => Ok(()),
            data_type => Err(ArrowError::InvalidArgumentError(format!(
                "{} expects a timestamp with no time zone, found {data_type}",
                Self::NAME
            ))),
        }
    }

    fn try_new(data_type: &DataType, _metadata: Self::Metadata) -> Result<Self, ArrowError> {
        UtcTimestamp
            .supports_data_type(data_type)
            .map(|()| UtcTimestamp)
    }
}

fn deserialize<T: for<'de> Deserialize<'de>>(
    name: &str,
    metadata: Option<&str>,
) -> Result<T, ArrowError> {
    let metadata = metadata
        .ok_or_else(|| ArrowError::InvalidArgumentError(format!("{name} requires metadata")))?;
    serde_json::from_str(metadata).map_err(|e| {
        ArrowError::InvalidArgumentError(format!("{name} metadata '{metadata}' is invalid: {e}"))
    })
}

#[cfg(test)]
mod tests {
    use arrow_schema::Field;

    use super::*;

    #[test]
    fn scaled_int_accepts_only_integer_storage() {
        let ext = ScaledInt {
            precision: 12,
            scale: 5,
        };
        for dt in [
            DataType::Int8,
            DataType::Int16,
            DataType::Int32,
            DataType::Int64,
        ] {
            assert!(ext.supports_data_type(&dt).is_ok(), "{dt}");
        }
        for dt in [
            DataType::UInt64,
            DataType::Utf8,
            DataType::Decimal128(12, 5),
        ] {
            assert!(ext.supports_data_type(&dt).is_err(), "{dt}");
        }
    }

    #[test]
    fn scaled_int_rejects_out_of_range_precision_and_scale() {
        for (precision, scale) in [(0, 0), (39, 0), (12, 13), (12, -1)] {
            assert!(
                ScaledInt::try_new(&DataType::Int64, ScaledInt { precision, scale }).is_err(),
                "({precision}, {scale})"
            );
        }
        assert!(
            ScaledInt::try_new(
                &DataType::Int64,
                ScaledInt {
                    precision: 38,
                    scale: 0
                }
            )
            .is_ok()
        );
    }

    #[test]
    fn scaled_int_round_trips_through_field() {
        let ext = ScaledInt {
            precision: 12,
            scale: 5,
        };
        let field = Field::new("a", DataType::Int64, true).with_extension_type(ext);
        assert_eq!(field.extension_type_name(), Some(ScaledInt::NAME));
        assert_eq!(field.try_extension_type::<ScaledInt>().unwrap(), ext);
    }

    #[test]
    fn varchar_accepts_only_string_storage() {
        let ext = Varchar { length: 10 };
        for dt in [DataType::Utf8, DataType::LargeUtf8, DataType::Utf8View] {
            assert!(ext.supports_data_type(&dt).is_ok(), "{dt}");
        }
        for dt in [DataType::Binary, DataType::Int32] {
            assert!(ext.supports_data_type(&dt).is_err(), "{dt}");
        }
    }

    #[test]
    fn varchar_rejects_non_positive_length() {
        for length in [0, -1] {
            assert!(
                Varchar::try_new(&DataType::Utf8, Varchar { length }).is_err(),
                "{length}"
            );
        }
    }

    #[test]
    fn varchar_round_trips_through_field() {
        let ext = Varchar { length: 10 };
        let field = Field::new("a", DataType::Utf8, true).with_extension_type(ext);
        assert_eq!(field.try_extension_type::<Varchar>().unwrap(), ext);
    }

    #[test]
    fn metadata_is_json() {
        let ext = ScaledInt {
            precision: 12,
            scale: 5,
        };
        assert_eq!(
            ext.serialize_metadata().as_deref(),
            Some(r#"{"precision":12,"scale":5}"#)
        );
    }

    #[test]
    fn missing_or_invalid_metadata_is_rejected() {
        assert!(ScaledInt::deserialize_metadata(None).is_err());
        assert!(ScaledInt::deserialize_metadata(Some("12,5")).is_err());
        assert!(Varchar::deserialize_metadata(Some(r#"{"len":10}"#)).is_err());
    }

    #[test]
    fn utc_timestamp_accepts_only_unzoned_timestamps() {
        let ms = arrow_schema::TimeUnit::Millisecond;
        assert!(
            UtcTimestamp
                .supports_data_type(&DataType::Timestamp(ms, None))
                .is_ok()
        );
        for dt in [DataType::Timestamp(ms, Some("UTC".into())), DataType::Int64] {
            assert!(UtcTimestamp.supports_data_type(&dt).is_err(), "{dt}");
        }
    }

    #[test]
    fn utc_timestamp_round_trips_through_field() {
        let field = Field::new(
            "a",
            DataType::Timestamp(arrow_schema::TimeUnit::Millisecond, None),
            true,
        )
        .with_extension_type(UtcTimestamp);
        assert_eq!(field.extension_type_name(), Some(UtcTimestamp::NAME));
        assert!(field.try_extension_type::<UtcTimestamp>().is_ok());
    }

    #[test]
    fn storage_mismatch_fails_on_read() {
        let mut field =
            Field::new("a", DataType::Utf8, true).with_extension_type(Varchar { length: 10 });
        field.set_data_type(DataType::Int64);
        assert!(field.try_extension_type::<Varchar>().is_err());
    }
}
