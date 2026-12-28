use arrow_schema::{
    DECIMAL128_MAX_PRECISION, DataType, Field, TimeUnit,
    extension::{EXTENSION_TYPE_METADATA_KEY, EXTENSION_TYPE_NAME_KEY, ExtensionType, Json, Uuid},
};
use ldrs_arrow::Varchar;

/// The SQL type a column loads as.
#[derive(Debug, PartialEq, Eq, Clone)]
pub enum ColumnType {
    Varchar(i32),
    Text,
    TimestampTz(TimeUnit),
    Timestamp(TimeUnit),
    Uuid,
    Jsonb,
    Numeric(i32, i32),
    Real,
    Double,
    SmallInt,
    Integer,
    BigInt,
    Boolean,
    Date,
    FixedSizeBinary(i32),
    Bytea,
}

/// The longest `varchar` postgres accepts; anything longer loads as `text`.
const PG_MAX_VARCHAR: i32 = 10_485_760;

/// Postgres has no 1-byte integer, stores instants for zoned timestamps, loads decimals up to
/// `Decimal128`, and caps `varchar` length.
pub fn pg_target(target: Field) -> Result<Field, anyhow::Error> {
    let target = pg_varchar(target);
    let data_type = match target.data_type() {
        DataType::Int8 => DataType::Int16,
        DataType::Timestamp(unit, Some(_)) => DataType::Timestamp(*unit, Some("UTC".into())),
        DataType::Decimal256(precision, scale) if *precision <= DECIMAL128_MAX_PRECISION => {
            DataType::Decimal128(*precision, *scale)
        }
        DataType::Decimal256(..) => anyhow::bail!(
            "column '{}' is '{}' and the postgres load supports decimals up to precision {DECIMAL128_MAX_PRECISION}",
            target.name(),
            target.data_type()
        ),
        _ => return column_type(&target).map(|_| target),
    };
    let target = target.with_data_type(data_type);
    column_type(&target).map(|_| target)
}

fn pg_varchar(target: Field) -> Field {
    match target.try_extension_type::<Varchar>() {
        Ok(Varchar { length }) if length > PG_MAX_VARCHAR => {
            let mut metadata = target.metadata().clone();
            metadata.remove(EXTENSION_TYPE_NAME_KEY);
            metadata.remove(EXTENSION_TYPE_METADATA_KEY);
            target.with_metadata(metadata)
        }
        _ => target,
    }
}

/// The SQL type a target field loads as.
pub fn column_type(field: &Field) -> Result<ColumnType, anyhow::Error> {
    match field.extension_type_name() {
        Some(Varchar::NAME) => Ok(ColumnType::Varchar(
            field.try_extension_type::<Varchar>()?.length,
        )),
        Some(Uuid::NAME) => Ok(ColumnType::Uuid),
        Some(Json::NAME) => Ok(ColumnType::Jsonb),
        _ => storage_type(field.data_type()).ok_or_else(|| {
            anyhow::anyhow!(
                "column '{}' has type '{}', which postgres cannot load",
                field.name(),
                field.data_type()
            )
        }),
    }
}

fn storage_type(data_type: &DataType) -> Option<ColumnType> {
    match data_type {
        DataType::Utf8 => Some(ColumnType::Text),
        DataType::Boolean => Some(ColumnType::Boolean),
        DataType::Int16 => Some(ColumnType::SmallInt),
        DataType::Int32 => Some(ColumnType::Integer),
        DataType::Int64 => Some(ColumnType::BigInt),
        DataType::Float32 => Some(ColumnType::Real),
        DataType::Float64 => Some(ColumnType::Double),
        DataType::Date32 => Some(ColumnType::Date),
        DataType::Binary => Some(ColumnType::Bytea),
        DataType::FixedSizeBinary(size) => Some(ColumnType::FixedSizeBinary(*size)),
        DataType::Timestamp(unit, None) => Some(ColumnType::Timestamp(*unit)),
        DataType::Timestamp(unit, Some(_)) => Some(ColumnType::TimestampTz(*unit)),
        DataType::Decimal32(precision, scale)
        | DataType::Decimal64(precision, scale)
        | DataType::Decimal128(precision, scale) => {
            Some(ColumnType::Numeric((*precision).into(), (*scale).into()))
        }
        _ => None,
    }
}

/// The wire type a column is copied as.
pub fn pg_type(column_type: &ColumnType) -> postgres_types::Type {
    match column_type {
        ColumnType::SmallInt => postgres_types::Type::INT2,
        ColumnType::BigInt => postgres_types::Type::INT8,
        ColumnType::Boolean => postgres_types::Type::BOOL,
        ColumnType::Double => postgres_types::Type::FLOAT8,
        ColumnType::Integer => postgres_types::Type::INT4,
        ColumnType::Jsonb => postgres_types::Type::JSONB,
        ColumnType::Numeric(..) => postgres_types::Type::NUMERIC,
        ColumnType::Timestamp(_) => postgres_types::Type::TIMESTAMP,
        ColumnType::TimestampTz(_) => postgres_types::Type::TIMESTAMPTZ,
        ColumnType::Date => postgres_types::Type::DATE,
        ColumnType::Real => postgres_types::Type::FLOAT4,
        ColumnType::Text => postgres_types::Type::TEXT,
        ColumnType::Uuid => postgres_types::Type::UUID,
        ColumnType::Varchar(_) => postgres_types::Type::VARCHAR,
        ColumnType::FixedSizeBinary(_) | ColumnType::Bytea => postgres_types::Type::BYTEA,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn field(data_type: DataType) -> Field {
        Field::new("a", data_type, true)
    }

    fn ts(unit: arrow_schema::TimeUnit, tz: Option<&str>) -> DataType {
        DataType::Timestamp(unit, tz.map(Into::into))
    }

    #[test]
    fn pg_widens_int8() {
        let target = pg_target(field(DataType::Int8)).unwrap();
        assert_eq!(target.data_type(), &DataType::Int16);
    }

    #[test]
    fn pg_labels_zones_utc_and_keeps_seconds() {
        let source = field(ts(arrow_schema::TimeUnit::Second, Some("America/Chicago")));
        let target = pg_target(source).unwrap();
        assert_eq!(
            target.data_type(),
            &ts(arrow_schema::TimeUnit::Second, Some("UTC"))
        );
    }

    #[test]
    fn pg_narrows_a_decimal256_that_fits() {
        let target = pg_target(field(DataType::Decimal256(38, 2))).unwrap();
        assert_eq!(target.data_type(), &DataType::Decimal128(38, 2));
    }

    #[test]
    fn pg_refuses_a_wider_decimal256() {
        let err = pg_target(field(DataType::Decimal256(50, 2)))
            .unwrap_err()
            .to_string();
        assert!(err.contains("'a'"), "{err}");
    }

    #[test]
    fn pg_refuses_a_type_it_cannot_load() {
        let err = pg_target(field(DataType::LargeUtf8))
            .unwrap_err()
            .to_string();
        assert_eq!(
            err,
            "column 'a' has type 'LargeUtf8', which postgres cannot load"
        );
    }

    #[test]
    fn pg_loads_an_over_long_varchar_as_text() {
        let source = field(DataType::Utf8).with_extension_type(Varchar {
            length: PG_MAX_VARCHAR + 1,
        });
        let target = pg_target(source).unwrap();
        assert_eq!(column_type(&target).unwrap(), ColumnType::Text);
    }

    #[test]
    fn extensions_name_their_column_type() {
        let varchar = field(DataType::Utf8).with_extension_type(Varchar { length: 50 });
        assert_eq!(column_type(&varchar).unwrap(), ColumnType::Varchar(50));
        let uuid = field(DataType::FixedSizeBinary(16)).with_extension_type(Uuid);
        assert_eq!(column_type(&uuid).unwrap(), ColumnType::Uuid);
        let json = field(DataType::Utf8).with_extension_type(Json::default());
        assert_eq!(column_type(&json).unwrap(), ColumnType::Jsonb);
    }

    #[test]
    fn storage_types_map_to_column_types() {
        let cases = [
            (DataType::Utf8, ColumnType::Text),
            (DataType::Int16, ColumnType::SmallInt),
            (DataType::Int64, ColumnType::BigInt),
            (DataType::Decimal32(5, 0), ColumnType::Numeric(5, 0)),
            (DataType::Decimal128(38, 2), ColumnType::Numeric(38, 2)),
            (
                ts(arrow_schema::TimeUnit::Second, None),
                ColumnType::Timestamp(arrow_schema::TimeUnit::Second),
            ),
            (
                ts(arrow_schema::TimeUnit::Microsecond, Some("UTC")),
                ColumnType::TimestampTz(arrow_schema::TimeUnit::Microsecond),
            ),
            (
                DataType::FixedSizeBinary(16),
                ColumnType::FixedSizeBinary(16),
            ),
        ];
        for (data_type, expected) in cases {
            assert_eq!(column_type(&field(data_type)).unwrap(), expected);
        }
    }
}
