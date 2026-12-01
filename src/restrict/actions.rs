//! The nine column projection actions of the Iceberg REST specification, as Arrow kernels.
//!
//! Each kernel returns an array of the same type and length as its input. Definitions are the
//! specification's (`MaskAlphanum`, `ShowFirst4`, …): code points rather than bytes, NULL handling
//! per action, truncation in UTC, and the byte encodings for the two SHA-256 actions.

use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray, BinaryArray, Date32Array, Int32Array, Int64Array, LargeBinaryArray,
    StringArray, StructArray, TimestampMicrosecondArray, TimestampMillisecondArray,
    TimestampNanosecondArray, TimestampSecondArray, new_null_array,
};
use arrow::compute::cast;
use arrow::datatypes::{DataType, TimeUnit};
use datafusion::scalar::ScalarValue;
use iceberg::spec::{PrimitiveType, Type};
use jiff::Timestamp;
use jiff::civil::Date;
use jiff::tz::TimeZone;
use sha2::{Digest, Sha256};

/// A projection action.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Action {
    /// `replace-with-null`
    ReplaceWithNull,
    /// `mask-to-fixed-value`
    MaskToFixedValue,
    /// `show-first-4`
    ShowFirst4,
    /// `show-last-4`
    ShowLast4,
    /// `truncate-to-year`
    TruncateToYear,
    /// `truncate-to-month`
    TruncateToMonth,
    /// `sha-256-global`
    Sha256Global,
    /// `sha-256-query-local`
    Sha256QueryLocal,
    /// `mask-alphanum`
    MaskAlphanum,
}

const ALL: [Action; 9] = [
    Action::ReplaceWithNull,
    Action::MaskToFixedValue,
    Action::ShowFirst4,
    Action::ShowLast4,
    Action::TruncateToYear,
    Action::TruncateToMonth,
    Action::Sha256Global,
    Action::Sha256QueryLocal,
    Action::MaskAlphanum,
];

impl Action {
    /// Parse the wire name.
    pub fn parse(s: &str) -> Option<Self> {
        ALL.into_iter().find(|a| a.as_str() == s)
    }

    /// The wire name.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ReplaceWithNull => "replace-with-null",
            Self::MaskToFixedValue => "mask-to-fixed-value",
            Self::ShowFirst4 => "show-first-4",
            Self::ShowLast4 => "show-last-4",
            Self::TruncateToYear => "truncate-to-year",
            Self::TruncateToMonth => "truncate-to-month",
            Self::Sha256Global => "sha-256-global",
            Self::Sha256QueryLocal => "sha-256-query-local",
            Self::MaskAlphanum => "mask-alphanum",
        }
    }

    /// The specification's "Applicable to" set, restricted to what berglens implements
    /// (`mask-to-fixed-value` on `variant` is in the specification but not implemented, so it is
    /// refused here and the query fails rather than leak).
    pub fn applies_to(self, t: &Type) -> bool {
        use PrimitiveType as P;
        let prim = |p: &dyn Fn(&P) -> bool| matches!(t, Type::Primitive(x) if p(x));
        match self {
            Self::ReplaceWithNull => !matches!(t, Type::Variant(_)),
            Self::MaskToFixedValue => !matches!(t, Type::Variant(_)),
            Self::ShowFirst4 | Self::ShowLast4 | Self::MaskAlphanum => {
                prim(&|p| matches!(p, P::String))
            }
            Self::TruncateToYear | Self::TruncateToMonth => prim(&|p| {
                matches!(
                    p,
                    P::Date | P::Timestamp | P::Timestamptz | P::TimestampNs | P::TimestamptzNs
                )
            }),
            Self::Sha256Global | Self::Sha256QueryLocal => {
                prim(&|p| matches!(p, P::String | P::Int | P::Long | P::Binary))
            }
        }
    }

    /// Apply to an array. `salt` is used by `sha-256-query-local` only.
    pub fn apply(self, array: &ArrayRef, salt: &[u8]) -> Result<ArrayRef, String> {
        let array = plain(array)?;
        let dt = array.data_type().clone();
        let out: ArrayRef = match self {
            Self::ReplaceWithNull => new_null_array(&dt, array.len()),
            Self::MaskToFixedValue => fixed_array(&dt, array.len())?,
            Self::MaskAlphanum => map_strings(&array, mask_alphanum)?,
            Self::ShowFirst4 => map_strings(&array, show_first_4)?,
            Self::ShowLast4 => map_strings(&array, show_last_4)?,
            Self::TruncateToYear => truncate(&array, false)?,
            Self::TruncateToMonth => truncate(&array, true)?,
            Self::Sha256Global => sha256(&array, &[])?,
            Self::Sha256QueryLocal => {
                if salt.len() < 16 {
                    return Err("sha-256-query-local needs a salt of at least 16 bytes".into());
                }
                sha256(&array, salt)?
            }
        };
        if out.data_type() != &dt {
            return cast(&out, &dt).map_err(|e| e.to_string());
        }
        Ok(out)
    }

    /// Apply at a path inside nested structs (`path` excludes the top-level column).
    pub fn apply_at(
        self,
        array: &ArrayRef,
        path: &[String],
        salt: &[u8],
    ) -> Result<ArrayRef, String> {
        let Some((head, rest)) = path.split_first() else {
            return self.apply(array, salt);
        };
        let s = array
            .as_struct_opt()
            .ok_or_else(|| format!("expected a struct above {head}"))?;
        let (fields, mut columns, nulls) = s.clone().into_parts();
        let i = fields
            .iter()
            .position(|f| f.name() == head)
            .ok_or_else(|| format!("struct has no field {head}"))?;
        columns[i] = self.apply_at(&columns[i], rest, salt)?;
        Ok(Arc::new(
            StructArray::try_new(fields, columns, nulls).map_err(|e| e.to_string())?,
        ))
    }
}

/// A fresh salt for `sha-256-query-local`, from the operating system's CSPRNG.
pub fn new_salt() -> [u8; 32] {
    let mut s = [0u8; 32];
    getrandom::fill(&mut s).expect("operating system RNG");
    s
}

/// Decode dictionary and view encodings to the plain type the kernels handle.
fn plain(a: &ArrayRef) -> Result<ArrayRef, String> {
    let target = match a.data_type() {
        DataType::Dictionary(_, v) => Some(v.as_ref().clone()),
        DataType::RunEndEncoded(_, v) => Some(v.data_type().clone()),
        DataType::Utf8View => Some(DataType::Utf8),
        DataType::BinaryView => Some(DataType::Binary),
        _ => None,
    };
    match target {
        Some(t) => cast(a, &t).map_err(|e| format!("cannot decode {}: {e}", a.data_type())),
        None => Ok(a.clone()),
    }
}

/// The specification's fixed value for each type, at `len` rows, NULLs replaced too.
fn fixed_array(dt: &DataType, len: usize) -> Result<ArrayRef, String> {
    Ok(match dt {
        DataType::Utf8 => Arc::new(StringArray::from(vec!["XXXXXXXX"; len])),
        DataType::LargeUtf8 => cast(
            &(Arc::new(StringArray::from(vec!["XXXXXXXX"; len])) as ArrayRef),
            dt,
        )
        .map_err(|e| e.to_string())?,
        DataType::Struct(fields) => {
            let cols = fields
                .iter()
                .map(|f| fixed_array(f.data_type(), len))
                .collect::<Result<Vec<_>, _>>()?;
            Arc::new(StructArray::try_new(fields.clone(), cols, None).map_err(|e| e.to_string())?)
        }
        other => ScalarValue::new_default(other)
            .and_then(|s| s.to_array_of_size(len))
            .map_err(|e| format!("mask-to-fixed-value on {other}: {e}"))?,
    })
}

fn map_strings(a: &ArrayRef, f: impl Fn(&str) -> String) -> Result<ArrayRef, String> {
    let utf8 = cast(a, &DataType::Utf8).map_err(|e| e.to_string())?;
    let s = utf8.as_string::<i32>();
    Ok(Arc::new(
        s.iter().map(|v| v.map(&f)).collect::<StringArray>(),
    ))
}

fn mask_char(c: char) -> char {
    match c {
        '0'..='9' => 'n',
        '(' | ')' | ',' | '.' | '-' | '@' => c,
        _ => 'x',
    }
}

/// `mask-alphanum`.
pub fn mask_alphanum(s: &str) -> String {
    s.chars().map(mask_char).collect()
}

/// `show-first-4`.
pub fn show_first_4(s: &str) -> String {
    s.chars()
        .enumerate()
        .map(|(i, c)| if i < 4 { c } else { mask_char(c) })
        .collect()
}

/// `show-last-4`.
pub fn show_last_4(s: &str) -> String {
    let n = s.chars().count();
    s.chars()
        .enumerate()
        .map(|(i, c)| if i + 4 >= n { c } else { mask_char(c) })
        .collect()
}

fn truncate(a: &ArrayRef, keep_month: bool) -> Result<ArrayRef, String> {
    const DAY: i64 = 86_400;
    let range = |e: jiff::Error| format!("date out of range: {e}");
    // The UTC calendar day of an instant, truncated to the year or month, as seconds since the epoch.
    let trunc_secs = |secs: i64| -> Result<i64, String> {
        let d = Timestamp::from_second(secs)
            .map_err(range)?
            .to_zoned_datetime(TimeZone::UTC)
            .date();
        let t = Date::new(d.year(), if keep_month { d.month() } else { 1 }, 1).map_err(range)?;
        Ok(t.to_zoned_datetime(TimeZone::UTC)
            .map_err(range)?
            .timestamp()
            .as_second())
    };
    match a.data_type() {
        DataType::Date32 => {
            let arr = a.as_primitive::<arrow::datatypes::Date32Type>();
            let out = arr
                .iter()
                .map(|v| {
                    v.map(|days| trunc_secs(days as i64 * DAY).map(|s| (s / DAY) as i32))
                        .transpose()
                })
                .collect::<Result<Date32Array, String>>()?;
            Ok(Arc::new(out))
        }
        DataType::Timestamp(unit, tz) => {
            let per_sec: i64 = match unit {
                TimeUnit::Second => 1,
                TimeUnit::Millisecond => 1_000,
                TimeUnit::Microsecond => 1_000_000,
                TimeUnit::Nanosecond => 1_000_000_000,
            };
            let f = |v: i64| -> Result<i64, String> {
                trunc_secs(v.div_euclid(per_sec))?
                    .checked_mul(per_sec)
                    .ok_or_else(|| "timestamp out of range".to_string())
            };
            macro_rules! ts {
                ($t:ty, $arr:ty) => {{
                    let arr = a.as_primitive::<$t>();
                    let vals = arr
                        .iter()
                        .map(|v| v.map(f).transpose())
                        .collect::<Result<Vec<_>, _>>()?;
                    Arc::new(<$arr>::from(vals).with_timezone_opt(tz.clone())) as ArrayRef
                }};
            }
            use arrow::datatypes as t;
            Ok(match unit {
                TimeUnit::Second => ts!(t::TimestampSecondType, TimestampSecondArray),
                TimeUnit::Millisecond => {
                    ts!(t::TimestampMillisecondType, TimestampMillisecondArray)
                }
                TimeUnit::Microsecond => {
                    ts!(t::TimestampMicrosecondType, TimestampMicrosecondArray)
                }
                TimeUnit::Nanosecond => ts!(t::TimestampNanosecondType, TimestampNanosecondArray),
            })
        }
        other => Err(format!("cannot truncate values of type {other}")),
    }
}

fn digest(salt: &[u8], bytes: &[u8]) -> [u8; 32] {
    let mut h = Sha256::new();
    h.update(salt);
    h.update(bytes);
    h.finalize().into()
}

fn sha256(a: &ArrayRef, salt: &[u8]) -> Result<ArrayRef, String> {
    Ok(match a.data_type() {
        DataType::Utf8 | DataType::LargeUtf8 => {
            let utf8 = cast(a, &DataType::Utf8).map_err(|e| e.to_string())?;
            Arc::new(
                utf8.as_string::<i32>()
                    .iter()
                    .map(|v| v.map(|s| hex::encode(digest(salt, s.as_bytes()))))
                    .collect::<StringArray>(),
            )
        }
        DataType::Int32 => Arc::new(
            a.as_primitive::<arrow::datatypes::Int32Type>()
                .iter()
                .map(|v| {
                    v.map(|x| {
                        i32::from_le_bytes(digest(salt, &x.to_le_bytes())[..4].try_into().unwrap())
                    })
                })
                .collect::<Int32Array>(),
        ),
        DataType::Int64 => Arc::new(
            a.as_primitive::<arrow::datatypes::Int64Type>()
                .iter()
                .map(|v| {
                    v.map(|x| {
                        i64::from_le_bytes(digest(salt, &x.to_le_bytes())[..8].try_into().unwrap())
                    })
                })
                .collect::<Int64Array>(),
        ),
        DataType::Binary => Arc::new(
            a.as_binary::<i32>()
                .iter()
                .map(|v| v.map(|b| digest(salt, b).to_vec()))
                .collect::<BinaryArray>(),
        ),
        DataType::LargeBinary => Arc::new(
            a.as_binary::<i64>()
                .iter()
                .map(|v| v.map(|b| digest(salt, b).to_vec()))
                .collect::<LargeBinaryArray>(),
        ),
        other => return Err(format!("cannot hash values of type {other}")),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn s(v: &[Option<&str>]) -> ArrayRef {
        Arc::new(StringArray::from(v.to_vec()))
    }

    fn strings(a: &ArrayRef) -> Vec<Option<String>> {
        a.as_string::<i32>()
            .iter()
            .map(|v| v.map(str::to_string))
            .collect()
    }

    #[test]
    fn specification_examples() {
        let salt = new_salt();
        let x = s(&[Some("iceberg16112018@apache.org"), None]);
        assert_eq!(
            strings(&Action::MaskAlphanum.apply(&x, &salt).unwrap())[0].as_deref(),
            Some("xxxxxxxnnnnnnnn@xxxxxx.xxx")
        );
        assert_eq!(
            strings(&Action::ShowFirst4.apply(&x, &salt).unwrap())[0].as_deref(),
            Some("icebxxxnnnnnnnn@xxxxxx.xxx")
        );
        let card = s(&[Some("4111-1111-1111-4444"), Some("abc")]);
        let out = strings(&Action::ShowLast4.apply(&card, &salt).unwrap());
        assert_eq!(out[0].as_deref(), Some("nnnn-nnnn-nnnn-4444"));
        assert_eq!(out[1].as_deref(), Some("abc"));
        // NULL preserved by the string actions.
        assert_eq!(
            strings(&Action::MaskAlphanum.apply(&x, &salt).unwrap())[1],
            None
        );
    }

    #[test]
    fn code_points_not_bytes() {
        assert_eq!(mask_alphanum("é1 "), "xnx");
        assert_eq!(show_last_4("ü1234"), "x1234");
    }

    #[test]
    fn truncation_in_utc() {
        let d: ArrayRef = Arc::new(Date32Array::from(vec![Some(19919), None])); // 2024-07-15
        let y = Action::TruncateToYear.apply(&d, &[]).unwrap();
        let m = Action::TruncateToMonth.apply(&d, &[]).unwrap();
        let days = |a: &ArrayRef| a.as_primitive::<arrow::datatypes::Date32Type>().value(0);
        assert_eq!(days(&y), 19723); // 2024-01-01
        assert_eq!(days(&m), 19905); // 2024-07-01
        assert!(y.is_null(1));
        let ts: ArrayRef = Arc::new(
            TimestampMicrosecondArray::from(vec![Some(1_721_052_000_000_000)])
                .with_timezone("+02:00"),
        ); // 2024-07-15T14:00Z
        let t = Action::TruncateToMonth.apply(&ts, &[]).unwrap();
        assert_eq!(
            t.as_primitive::<arrow::datatypes::TimestampMicrosecondType>()
                .value(0),
            1_719_792_000_000_000
        );
        assert_eq!(t.data_type(), ts.data_type());
    }

    #[test]
    fn sha256_encodings() {
        let x = s(&[Some("abc")]);
        assert_eq!(
            strings(&Action::Sha256Global.apply(&x, &[]).unwrap())[0].as_deref(),
            Some("ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad")
        );
        let i: ArrayRef = Arc::new(Int32Array::from(vec![Some(1), None]));
        let h = Action::Sha256Global.apply(&i, &[]).unwrap();
        let want = i32::from_le_bytes(Sha256::digest(1i32.to_le_bytes())[..4].try_into().unwrap());
        assert_eq!(
            h.as_primitive::<arrow::datatypes::Int32Type>().value(0),
            want
        );
        assert!(h.is_null(1));
    }

    #[test]
    fn query_local_salt_changes_output_and_is_required() {
        let x = s(&[Some("a"), Some("a")]);
        let a = strings(&Action::Sha256QueryLocal.apply(&x, &new_salt()).unwrap());
        let b = strings(&Action::Sha256QueryLocal.apply(&x, &new_salt()).unwrap());
        assert_eq!(a[0], a[1]);
        assert_ne!(a[0], b[0]);
        assert!(Action::Sha256QueryLocal.apply(&x, &[0u8; 8]).is_err());
    }

    #[test]
    fn fixed_values_replace_nulls_too() {
        let x = s(&[Some("secret"), None]);
        assert_eq!(
            strings(&Action::MaskToFixedValue.apply(&x, &[]).unwrap()),
            vec![Some("XXXXXXXX".into()); 2]
        );
        let i: ArrayRef = Arc::new(Int64Array::from(vec![Some(7), None]));
        let z = Action::MaskToFixedValue.apply(&i, &[]).unwrap();
        assert_eq!(
            z.as_primitive::<arrow::datatypes::Int64Type>()
                .values()
                .to_vec(),
            vec![0, 0]
        );
        assert_eq!(z.null_count(), 0);
    }
}
