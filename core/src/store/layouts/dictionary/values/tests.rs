use std::collections::BTreeMap;

use vortex_array::arrays::chunked::ChunkedArrayExt as _;
use vortex_array::arrays::struct_::{StructArray, StructArrayExt as _};
use vortex_array::arrays::{Chunked, Constant};
use vortex_array::dtype::{DType, DecimalDType, Nullability, PType, StructFields};
use vortex_array::scalar::Scalar;
use vortex_array::{ArrayRef, VortexSessionExecute as _};
use vortex_fsst::FSSTArray;

use super::*;
use crate::error::Result;
use crate::session::VORTEX_SESSION;
use crate::store::layouts::dictionary::TermDictionary;
use crate::store::layouts::dictionary::order::testing::{
    dates, datetimes, generated_terms, in_order, mixed_terms,
};
use crate::store::layouts::dictionary::order::{TermKey, TypeSectionMap};
use crate::store::layouts::dictionary::storage::COL_DICT_TERM;
use crate::store::layouts::dictionary::windows::tests::built;
use crate::store::layouts::dictionary::windows::{ResidentWindows, WindowSink};

const XSD: &str = "http://www.w3.org/2001/XMLSchema#";

fn typed(lexical: &str, local: &str) -> String {
    format!("\"{lexical}\"^^<{XSD}{local}>")
}

/// A sink recording each window's number of terms and its values.
#[derive(Default)]
struct Recorded(Vec<(usize, ColumnValues)>);

impl WindowSink for Recorded {
    fn put(&mut self, window: FSSTArray, values: ColumnValues) -> Result<()> {
        self.0.push((window.len(), values));
        Ok(())
    }
}

/// The values the keys of `terms` give, by column.
pub(crate) fn values_of(terms: &[String]) -> ColumnValues {
    let mut values = ColumnValues::default();
    for term in terms {
        for cell in TermKey::of(term).cells() {
            values.push(cell);
        }
    }
    values
}

/// The builder hands each window over with the values of its valued terms,
/// by column, in code order: a term of a tail, a string and an IRI give
/// none.
#[test]
fn each_window_comes_with_the_values_of_its_valued_terms() {
    let terms = in_order(vec![
        "\"x\"".into(),
        typed("true", "boolean"),
        typed("1.5", "decimal"),
        typed("2.5", "double"),
        typed("3.5", "float"),
        typed("2", "int"),
        typed("1", "integer"),
        typed("one", "integer"),
        "\"7\"^^<http://example.org/USD>".into(),
        "<http://example.org/a>".into(),
    ]);
    let (recorded, _) = built(&terms, 4, Recorded::default());
    let [(4, first), (4, second), (2, third)] = recorded.0.as_slice() else {
        panic!(
            "windows of {:?} terms",
            recorded.0.iter().map(|w| w.0).collect::<Vec<_>>()
        );
    };

    assert_eq!(first.boolean(), [true]);
    assert_eq!(first.decimal(), [1_500_000_000_000_000_000]);
    assert_eq!(first.double(), [2.5]);
    assert!(first.int().is_empty() && first.float().is_empty() && first.number().is_empty());

    assert_eq!(second.float(), [3.5]);
    assert_eq!(second.int(), [2, 1]);
    assert_eq!(second.len(ValueColumn::Int), 2);
    assert!(second.boolean().is_empty() && second.decimal().is_empty());

    assert_eq!(third.number(), [7.0]);
    assert_eq!(third.len(ValueColumn::Number), 1);
    assert_eq!(third.len(ValueColumn::Int), 0);
}

/// Whatever the terms, a window's values are those the keys of its terms
/// give.
#[test]
fn a_windows_values_are_those_its_terms_keys_give() {
    for terms in [mixed_terms(), generated_terms(3_000, 11)] {
        let terms = in_order(terms);
        for window in [1, 7, 64, terms.len()] {
            let (recorded, _) = built(&terms, window, Recorded::default());
            assert_eq!(recorded.0.len(), terms.len().div_ceil(window));
            for ((len, values), slice) in recorded.0.iter().zip(terms.chunks(window)) {
                assert_eq!(*len, slice.len());
                assert_eq!(values, &values_of(slice), "windows of {window} terms");
            }
        }
    }
}

/// Windows kept in memory keep their values too, every window's end to end.
#[test]
fn resident_windows_keep_every_windows_values() {
    let terms = in_order(generated_terms(3_000, 5));
    let (windows, _) = built(&terms, 64, ResidentWindows::new());
    let (arrays, values) = windows.into_parts();
    assert_eq!(arrays.len(), terms.len().div_ceil(64));
    assert_eq!(values, values_of(&terms));
    assert!(values.len(ValueColumn::Int) > 100 && values.len(ValueColumn::Number) > 100);
}

/// The decimal column takes the smallest precision and scale that hold the
/// dictionary's decimal values: the scale of the longest fraction, trailing
/// zeros apart, and the digits of the greatest magnitude at that scale, the
/// scale's own at least. No decimal value, no shape.
#[test]
fn the_decimal_column_takes_the_smallest_precision_and_scale() {
    let shape = |lexicals: &[&str]| {
        let mut terms: Vec<String> = lexicals.iter().map(|l| typed(l, "decimal")).collect();
        terms.extend([typed("12345.678", "double"), typed("123456789", "integer")]);
        built(&in_order(terms), 2, ResidentWindows::new()).1.decimal
    };
    let of = |precision, scale| Some(DecimalShape { precision, scale });
    assert_eq!(shape(&[]), None);
    assert_eq!(shape(&["abc"]), None, "a tail's term has no value");
    assert_eq!(shape(&["0"]), of(1, 0));
    assert_eq!(shape(&["0.0", "-0"]), of(1, 0));
    assert_eq!(shape(&["0.05"]), of(2, 2));
    assert_eq!(shape(&["999.5", "0.25"]), of(5, 2));
    assert_eq!(shape(&["1.50", "100"]), of(4, 1));
    assert_eq!(shape(&["-7"]), of(1, 0));
    assert_eq!(shape(&["99999999999999999999"]), of(20, 0));
    assert_eq!(
        shape(&["-12345678901234567890.123456789012345678", "1"]),
        of(38, 18)
    );
    assert_eq!(shape(&["0.000000000000000001"]), of(18, 18));
}

/// A column's rows over a run of codes are pieces cut where a valued part
/// of the column starts and where it ends: the rows between two valued
/// parts are one null piece, whatever sections they are of, and two valued
/// parts with no row between them are a piece each.
#[test]
fn a_columns_pieces_are_cut_where_a_valued_part_starts_and_ends() {
    use Piece::{Null, Values};
    use ValueColumn::{Boolean, Decimal, Int, Number};

    // By code: a string, a boolean, a decimal, a double, a float, an
    // xsd:int, an xsd:integer and one without a value, a number, an IRI.
    let terms = in_order(vec![
        "\"x\"".into(),
        typed("true", "boolean"),
        typed("1.5", "decimal"),
        typed("2.5", "double"),
        typed("3.5", "float"),
        typed("2", "int"),
        typed("1", "integer"),
        typed("one", "integer"),
        "\"7\"^^<http://example.org/USD>".into(),
        "<http://example.org/a>".into(),
    ]);
    for base in [0, 1 << 33] {
        let sections = TypeSectionMap::of_terms(terms.iter().map(String::as_str), base).unwrap();
        let over = |column, codes: std::ops::Range<u64>| {
            pieces(&sections, column, base + codes.start..base + codes.end)
        };
        assert_eq!(over(Int, 0..10), [Null(5), Values(1), Values(1), Null(3)]);
        assert_eq!(over(Int, 4..8), [Null(1), Values(1), Values(1), Null(1)]);
        assert_eq!(over(Int, 0..4), [Null(4)]);
        assert_eq!(over(Int, 6..7), [Values(1)]);
        assert_eq!(over(Int, 7..10), [Null(3)]);
        assert_eq!(over(Number, 8..10), [Values(1), Null(1)]);
        assert_eq!(over(Boolean, 0..4), [Null(1), Values(1), Null(2)]);
        assert_eq!(over(Decimal, 2..3), [Values(1)]);
        assert_eq!(over(Int, 3..3), []);
    }

    // A valued part longer than the runs asked for is cut where they are.
    let mut terms: Vec<String> = (1..=10).map(|i| typed(&i.to_string(), "integer")).collect();
    terms.extend(["\"a\"".into(), typed("x", "integer"), "<b>".into()]);
    let terms = in_order(terms);
    let sections = TypeSectionMap::of_terms(terms.iter().map(String::as_str), 0).unwrap();
    assert_eq!(pieces(&sections, Int, 0..4), [Null(1), Values(3)]);
    assert_eq!(pieces(&sections, Int, 4..8), [Values(4)]);
    assert_eq!(pieces(&sections, Int, 8..13), [Values(3), Null(2)]);
    assert_eq!(pieces(&sections, Number, 0..13), [Null(13)]);
}

/// A term of every column, a tail and two terms of no column: by code, a
/// string, a boolean, a decimal, a double, a float, an `xsd:int`, an
/// `xsd:integer` and one without a value, a date and a dateTime with a
/// timezone, a number and an IRI.
fn a_term_of_every_column() -> Vec<String> {
    in_order(vec![
        "\"x\"".into(),
        typed("true", "boolean"),
        typed("1.5", "decimal"),
        typed("2.5", "double"),
        typed("3.5", "float"),
        typed("2", "int"),
        typed("1", "integer"),
        typed("one", "integer"),
        typed("2008-06-20+14:00", "date"),
        typed("2008-06-20T02:00:00+02:00", "dateTime"),
        "\"7\"^^<http://example.org/USD>".into(),
        "<http://example.org/a>".into(),
    ])
}

/// The dictionary of `terms`, which are in the dictionary's order, built in
/// windows of `window` terms.
pub(crate) fn dictionary_of(terms: &[String], window: usize) -> TermDictionary {
    let (windows, built) = built(terms, window, ResidentWindows::new());
    TermDictionary::from_windows(windows, built).unwrap()
}

/// The columns a term of `terms` has a value in, in their fields' order.
fn columns_of(terms: &[String]) -> Vec<ValueColumn> {
    let values = values_of(terms);
    ValueColumn::ALL
        .into_iter()
        .filter(|&column| values.len(column) > 0)
        .collect()
}

/// The value a row of `column`'s field holds, read as `scalar`: `None` for
/// a null.
pub(crate) fn value_of(column: ValueColumn, scalar: &Scalar) -> Option<TermValue> {
    if scalar.is_null() {
        return None;
    }
    Some(match column {
        ValueColumn::Boolean => TermValue::Boolean(scalar.as_bool().value().unwrap()),
        ValueColumn::Int => TermValue::Int(scalar.as_primitive().typed_value().unwrap()),
        ValueColumn::Decimal => {
            let DType::Decimal(dtype, _) = scalar.dtype() else {
                panic!("a decimal column of {}", scalar.dtype());
            };
            let unscaled: i128 = scalar
                .as_decimal()
                .decimal_value()
                .and_then(|value| value.cast())
                .unwrap();
            let unit = 10i128.pow(u32::from(TermValue::DECIMAL_SCALE) - dtype.scale() as u32);
            TermValue::Decimal(unscaled * unit)
        }
        ValueColumn::Float => TermValue::Float(scalar.as_primitive().typed_value().unwrap()),
        ValueColumn::Double => TermValue::Double(scalar.as_primitive().typed_value().unwrap()),
        ValueColumn::Number => TermValue::Number(scalar.as_primitive().typed_value().unwrap()),
        ValueColumn::Datetime => TermValue::Datetime(scalar.as_primitive().typed_value().unwrap()),
        ValueColumn::Date => TermValue::Date(scalar.as_primitive().typed_value().unwrap()),
        ValueColumn::TzOffset => TermValue::TzOffset(scalar.as_primitive().typed_value().unwrap()),
    })
}

/// A dictionary's child has, beside its term column, a nullable field per
/// column its terms fill, in the columns' order, each under the rule its
/// values follow, the decimals of the smallest precision and scale that hold
/// them. A column no term has a value in is not written: a dictionary of no
/// valued term writes its term column alone.
#[test]
fn a_dictionary_writes_a_field_per_column_its_terms_fill() {
    let nullable = Nullability::Nullable;
    let child = |fields: Vec<(&str, DType)>| {
        let (names, dtypes): (Vec<&str>, Vec<DType>) = fields.into_iter().unzip();
        DType::Struct(
            StructFields::new(names.into(), dtypes),
            Nullability::NonNullable,
        )
    };
    let term = (COL_DICT_TERM, DType::Utf8(Nullability::NonNullable));
    let rules = |rules: &[(&str, &str)]| -> BTreeMap<String, String> {
        rules
            .iter()
            .map(|&(field, rule)| (field.to_owned(), rule.to_owned()))
            .collect()
    };

    let every = dictionary_of(&a_term_of_every_column(), 4)
        .to_write()
        .unwrap();

    let want = child(vec![
        term.clone(),
        ("boolean", DType::Bool(nullable)),
        ("int", DType::Primitive(PType::I64, nullable)),
        ("decimal", DType::Decimal(DecimalDType::new(2, 1), nullable)),
        ("float", DType::Primitive(PType::F32, nullable)),
        ("double", DType::Primitive(PType::F64, nullable)),
        ("number", DType::Primitive(PType::F64, nullable)),
        ("datetime", DType::Primitive(PType::I64, nullable)),
        ("date", DType::Primitive(PType::I32, nullable)),
        ("tz_offset", DType::Primitive(PType::I16, nullable)),
    ]);
    assert_eq!(every.descriptor.dtype, want);
    assert_eq!(every.source.dtype(), &want);
    assert_eq!(
        every.descriptor.rules,
        rules(&[
            ("boolean", "xsd-boolean"),
            ("int", "xsd-integer"),
            ("decimal", "xsd-decimal"),
            ("float", "xsd-float"),
            ("double", "xsd-double"),
            ("number", "spelled-number"),
            ("datetime", "xsd-datetime-micros"),
            ("date", "xsd-date"),
            ("tz_offset", "xsd-timezone"),
        ])
    );

    // An integer and a number among strings and IRIs, and an `xsd:double`
    // with no value: the two columns alone.
    let two = in_order(vec![
        "\"x\"".into(),
        typed("12", "long"),
        typed("NaN", "double"),
        "\"7.5\"^^<http://example.org/USD>".into(),
        "<http://example.org/a>".into(),
    ]);
    let two = dictionary_of(&two, 4).to_write().unwrap();
    let want = child(vec![
        term.clone(),
        ("int", DType::Primitive(PType::I64, nullable)),
        ("number", DType::Primitive(PType::F64, nullable)),
    ]);
    assert_eq!(two.descriptor.dtype, want);
    assert_eq!(
        two.descriptor.rules,
        rules(&[("int", "xsd-integer"), ("number", "spelled-number")])
    );

    let none = in_order(vec![
        "\"x\"".into(),
        typed("one", "integer"),
        "<http://example.org/a>".into(),
    ]);
    for dict in [dictionary_of(&none, 4), TermDictionary::empty()] {
        let none = dict.to_write().unwrap();
        assert_eq!(none.descriptor.dtype, child(vec![term.clone()]));
        assert_eq!(none.descriptor.rules, BTreeMap::new());
    }
}

/// Terms that have a value and none a timezone fill the `datetime` column
/// alone: no field is written for the offsets.
#[test]
fn a_dictionary_of_unzoned_datetimes_has_no_offset_field() {
    let dict = dictionary_of(&datetimes()[..5], 2).to_write().unwrap();
    let fields = dict.descriptor.dtype.as_struct_fields_opt().unwrap();
    let names: Vec<&str> = fields.names().iter().map(|name| name.as_ref()).collect();
    assert_eq!(names, [COL_DICT_TERM, "datetime"]);
}

/// The sections of a dictionary name a value and an offset for each valued
/// date or dateTime with a timezone, so a child that holds no `tz_offset`
/// column is refused, whatever else it holds.
#[test]
fn columns_missing_an_offset_are_refused() {
    let field = |column: ValueColumn, ptype| {
        (
            column.name(),
            column.rule(),
            DType::Primitive(ptype, Nullability::Nullable),
        )
    };
    let declared = |terms: &[String], columns: &[(&str, &str, DType)]| {
        let sections = TypeSectionMap::of_terms(terms.iter().map(String::as_str), 0).unwrap();
        let mut names = vec![COL_DICT_TERM];
        let mut dtypes = vec![DType::Utf8(Nullability::NonNullable)];
        for (name, _, dtype) in columns {
            names.push(name);
            dtypes.push(dtype.clone());
        }
        let child = DType::Struct(
            StructFields::new(names.into(), dtypes),
            Nullability::NonNullable,
        );
        let rules = columns
            .iter()
            .map(|&(name, rule, _)| (name.to_owned(), rule.to_owned()))
            .collect();
        ValueFields::declared(&child, &rules, &sections)
    };
    let tz_offset = field(ValueColumn::TzOffset, PType::I16);
    for (terms, values) in [
        (datetimes(), field(ValueColumn::Datetime, PType::I64)),
        (dates(), field(ValueColumn::Date, PType::I32)),
    ] {
        declared(&terms, &[values.clone(), tz_offset.clone()]).unwrap();
        let error = declared(&terms, &[values]).unwrap_err();
        assert!(
            matches!(error, VortexRdfError::Deserialization(_)),
            "{error}"
        );
        assert!(error.to_string().contains("tz_offset"), "{error}");
    }
}

/// A dictionary hands its child over a chunk a window: the window's terms,
/// and in each column the value of each of its valued terms at the term's
/// row, null at every other row.
#[test]
fn a_chunk_holds_each_valued_terms_value_at_its_row() {
    let cases = [
        (a_term_of_every_column(), 4),
        (in_order(mixed_terms()), 7),
        (in_order(generated_terms(3_000, 5)), 64),
        (in_order(generated_terms(3_000, 5)), 3_000),
    ];
    let mut ctx = VORTEX_SESSION.create_execution_ctx();
    for (terms, window) in cases {
        let columns = columns_of(&terms);
        let mut names = vec![COL_DICT_TERM];
        names.extend(columns.iter().map(|column| column.name()));

        let chunks = dictionary_of(&terms, window).child_chunks().unwrap();

        assert_eq!(chunks.len(), terms.len().div_ceil(window));
        let mut first = 0;
        for chunk in chunks {
            let chunk = chunk.execute::<StructArray>(&mut ctx).unwrap();
            let held: Vec<&str> = chunk.names().iter().map(|name| name.as_ref()).collect();
            assert_eq!(held, names);
            for &column in &columns {
                let field = chunk.unmasked_field_by_name(column.name()).unwrap();
                for row in 0..chunk.len() {
                    let term = &terms[first + row];
                    let want = TermKey::of(term)
                        .cells()
                        .find(|cell| cell.column() == column);
                    let got = value_of(column, &field.execute_scalar(row, &mut ctx).unwrap());
                    // As spelled: a negative zero is not a zero.
                    assert_eq!(
                        format!("{got:?}"),
                        format!("{want:?}"),
                        "{term} in {column:?}"
                    );
                }
            }
            first += chunk.len();
        }
        assert_eq!(first, terms.len());
    }
}

/// Each column of a chunk is handed over as the pieces its window is cut
/// in: a piece of nulls one constant, a piece of values holding no null.
#[test]
fn a_chunks_columns_are_handed_over_in_pieces() {
    let mut ctx = VORTEX_SESSION.create_execution_ctx();
    for (terms, window) in [
        (a_term_of_every_column(), 4),
        (in_order(generated_terms(3_000, 5)), 64),
    ] {
        let dict = dictionary_of(&terms, window);
        let columns = columns_of(&terms);

        let chunks = dict.child_chunks().unwrap();

        let mut first = 0;
        for chunk in chunks {
            let chunk = chunk.execute::<StructArray>(&mut ctx).unwrap();
            let codes = dict.code_at(first)..dict.code_at(first + chunk.len());
            for &column in &columns {
                let field = chunk.unmasked_field_by_name(column.name()).unwrap();
                let handed: Vec<Piece> = field
                    .as_::<Chunked>()
                    .iter_chunks()
                    .map(|piece: &ArrayRef| {
                        if piece.is::<Constant>() {
                            assert!(piece.all_invalid(&mut ctx).unwrap());
                            Piece::Null(piece.len())
                        } else {
                            assert!(piece.all_valid(&mut ctx).unwrap());
                            Piece::Values(piece.len())
                        }
                    })
                    .collect();
                assert_eq!(
                    handed,
                    pieces(dict.sections(), column, codes.clone()),
                    "{column:?} over {codes:?}"
                );
            }
            first += chunk.len();
        }
    }
}

/// The leaves of the dictionary child's field `column` in `native`, in row
/// order, each read whole: the piece it holds, all null or all values, and
/// its rows' values.
async fn leaves_of(
    native: &crate::store::persist::native_file::NativeStoreFile,
    column: ValueColumn,
) -> (Vec<Piece>, Vec<Option<TermValue>>) {
    use vortex_rdf_encoded_search::{fetch_flat, flat_leaves};

    let field = crate::tests::dict_column(native, column.name()).expect("the column's field");
    let mut ctx = VORTEX_SESSION.create_execution_ctx();
    let (mut pieces, mut values) = (Vec::new(), Vec::new());
    for leaf in flat_leaves(&field).expect("flat leaves") {
        assert!(leaf.dict_values.is_none());
        let rows = fetch_flat(&leaf.layout, &native.segment_source(), &VORTEX_SESSION)
            .await
            .unwrap();
        pieces.push(if rows.all_invalid(&mut ctx).unwrap() {
            Piece::Null(rows.len())
        } else {
            assert!(rows.all_valid(&mut ctx).unwrap(), "a leaf of both");
            Piece::Values(rows.len())
        });
        for row in 0..rows.len() {
            values.push(value_of(
                column,
                &rows.execute_scalar(row, &mut ctx).unwrap(),
            ));
        }
    }
    (pieces, values)
}

/// In a written file every leaf of a value column is all null or all
/// values: a leaf of values is one valued part's rows of one term window,
/// in value order, and the null rows between two of them are one leaf,
/// whatever sections and windows they span. The term column's leaves stay
/// its windows. Every row reads back as the value its term has in the
/// column, or as null.
#[tokio::test]
async fn a_written_value_columns_leaves_are_all_null_or_all_values() {
    use crate::tests::{dict_term_column, open_native_bytes, write_dict_only_store};
    use Piece::{Null, Values};
    use ValueColumn::{Boolean, Date, Datetime, Decimal, Double, Float, Int, Number, TzOffset};

    // A term of every column, in three windows of 4: the integers' two
    // valued parts are in the second, the offsets' two in the third.
    let mut cases = vec![a_term_of_every_column()];
    // Ten integers after a string, then a tail and an IRI, in windows of 4:
    // the valued part spans three.
    let mut spanning: Vec<String> = (1..=10).map(|i| typed(&i.to_string(), "integer")).collect();
    spanning.extend(["\"a\"".into(), typed("x", "integer"), "<b>".into()]);
    cases.push(in_order(spanning));
    let want: [Vec<(ValueColumn, Vec<Piece>)>; 2] = [
        vec![
            (Boolean, vec![Null(1), Values(1), Null(10)]),
            (Int, vec![Null(5), Values(1), Values(1), Null(5)]),
            (Decimal, vec![Null(2), Values(1), Null(9)]),
            (Float, vec![Null(4), Values(1), Null(7)]),
            (Double, vec![Null(3), Values(1), Null(8)]),
            (Number, vec![Null(10), Values(1), Null(1)]),
            (Datetime, vec![Null(9), Values(1), Null(2)]),
            (Date, vec![Null(8), Values(1), Null(3)]),
            (TzOffset, vec![Null(8), Values(1), Values(1), Null(2)]),
        ],
        vec![(Int, vec![Null(1), Values(3), Values(4), Values(3), Null(2)])],
    ];
    assert_eq!(cases[0].len(), 12);
    for (terms, want) in cases.into_iter().zip(want) {
        let dict = dictionary_of(&terms, 4);

        let native = open_native_bytes(write_dict_only_store(&dict).await);

        let windows: Vec<u64> = vortex_rdf_encoded_search::flat_leaves(&dict_term_column(&native))
            .unwrap()
            .iter()
            .map(|leaf| leaf.layout.row_count())
            .collect();
        let cut: Vec<u64> = terms.chunks(4).map(|window| window.len() as u64).collect();
        assert_eq!(windows, cut);
        assert_eq!(columns_of(&terms).len(), want.len());
        for (column, want) in want {
            let (pieces, values) = leaves_of(&native, column).await;
            assert_eq!(pieces, want, "{column:?}");
            let held: Vec<Option<TermValue>> = terms
                .iter()
                .map(|term| {
                    TermKey::of(term)
                        .cells()
                        .find(|cell| cell.column() == column)
                })
                .collect();
            assert_eq!(format!("{values:?}"), format!("{held:?}"), "{column:?}");
        }
    }
}

/// `dict`'s child as it writes it: its descriptor, and its chunks as
/// serialized.
async fn written(
    dict: &TermDictionary,
) -> (crate::io::container::StoreComponentDescriptor, Vec<Vec<u8>>) {
    use futures::TryStreamExt as _;

    let write = dict.to_write().unwrap();
    let chunks: Vec<ArrayRef> = write.source.open().unwrap().try_collect().await.unwrap();
    let chunks = chunks
        .iter()
        .map(crate::store::array::serialized_bytes)
        .collect();
    (write.descriptor.clone(), chunks)
}

/// The dictionary read whole from the dictionary child of `native`.
async fn reopened(native: &crate::store::persist::native_file::NativeStoreFile) -> TermDictionary {
    let reader = native
        .component_reader(crate::io::container::DICT_COMPONENT_NAME)
        .unwrap()
        .expect("a dictionary child");
    TermDictionary::from_child_reader(
        reader,
        native.dict_sections().clone(),
        native.dict_bracketed_iris(),
    )
    .await
    .unwrap()
}

/// A dictionary read back from its written child holds the values it was
/// built with, each column's in code order, and the decimal column's
/// precision and scale; its windows are the written ones, whatever the
/// pieces the value columns beside them are cut in, so it writes the child
/// it was read from.
#[tokio::test]
async fn a_reopened_dictionary_holds_the_values_it_was_written_with() {
    use crate::tests::{open_native_bytes, write_dict_only_store};

    for (terms, window) in [
        (a_term_of_every_column(), 4),
        (in_order(mixed_terms()), 7),
        (in_order(generated_terms(5_000, 7)), 64),
        (in_order(generated_terms(5_000, 7)), 5_000),
    ] {
        let dict = dictionary_of(&terms, window);
        assert!(dict.values.values.len(ValueColumn::Int) > 0, "valued terms");

        let back = reopened(&open_native_bytes(write_dict_only_store(&dict).await)).await;

        assert_eq!(
            format!("{:?}", back.values.values),
            format!("{:?}", dict.values.values),
            "windows of {window} terms"
        );
        assert_eq!(back.values.decimal, dict.values.decimal);
        assert_eq!(back.term_chunks().len(), terms.len().div_ceil(window));
        assert!(
            written(&back).await == written(&dict).await,
            "another child"
        );
    }
}

/// A resident dictionary gives a code's value with no search: the value its
/// term's key gives for a valued term, and none for a term of a tail, for a
/// term of a section with no column and for a code no term has; whatever
/// the dictionary's first code.
#[test]
fn a_dictionary_gives_each_valued_codes_value() {
    use crate::store::schema::TermCode;
    use crate::store::test_hooks::CodeBase;

    for base in [0, 1 << 33] {
        let _base = (base > 0).then(|| CodeBase::set(base));
        for (terms, window) in [
            (a_term_of_every_column(), 4),
            (in_order(mixed_terms()), 7),
            (in_order(generated_terms(3_000, 5)), 64),
        ] {
            let dict = dictionary_of(&terms, window);
            assert_eq!(dict.sections().code_start(), base);
            let mut valued = 0;
            for (rank, term) in terms.iter().enumerate() {
                let want = TermKey::of(term).value();
                valued += usize::from(want.is_some());
                let held = dict.value_at(base + rank as TermCode);
                assert_eq!(format!("{held:?}"), format!("{want:?}"), "{term}");
            }
            assert!(valued > 5 && valued < terms.len());
            assert_eq!(dict.value_at(base + terms.len() as TermCode), None);
            assert_eq!(dict.value_at(base.wrapping_sub(1)), None);
        }
    }
}

/// Zoned dates are searched by the first moments their two columns give:
/// the first that a test does not hold for, and the run of one moment,
/// wherever the run of dates starts in each column.
#[test]
fn a_run_of_zoned_dates_is_searched_by_first_moments() {
    let mut values = values_of(&dates());
    values.push(TermValue::TzOffset(7)); // a dateTime's, of no date
    // The dates without a timezone are the first two of `date`.
    let run = values.zoned_dates(2..6, 0..4);
    let date = |day, tz_offset| TermValue::ZonedDate { day, tz_offset };
    let held = [
        date(14_049, -600),
        date(14_050, 840),
        date(14_049, -720),
        date(14_050, 0),
    ];
    for (at, value) in held.into_iter().enumerate() {
        assert_eq!(run.get(at), Some(value));
    }
    assert_eq!(run.get(4), None);
    let below = |needle: TermValue| run.first_not(|value| value.order_bits() < needle.order_bits());
    // One moment, of the first two dates, spelled a third way.
    assert_eq!(below(date(14_049, -600)), 0);
    assert_eq!(run.equal_run(date(14_049, -600)), 0..2);
    assert_eq!(run.equal_run(date(14_050, 840)), 0..2);
    assert_eq!(run.equal_run(date(14_049, -720)), 2..3);
    assert_eq!(run.equal_run(date(14_050, 0)), 3..4);
    // Before the first, between two and after the last.
    assert_eq!(run.equal_run(date(14_049, 0)), 0..0);
    assert_eq!(run.equal_run(date(14_050, 800)), 2..2);
    assert_eq!(run.equal_run(date(14_051, 0)), 4..4);
}

/// A window's values come back from the bytes a spill file holds them in,
/// column by column; bytes of another length are none.
#[test]
fn a_windows_values_come_back_from_their_bytes() {
    let values = values_of(&in_order(mixed_terms()));
    for column in ValueColumn::ALL {
        assert!(values.len(column) > 0, "{column:?}");
    }
    let mut bytes = Vec::new();
    values.encode_into(&mut bytes);
    assert_eq!(bytes.len(), ColumnValues::encoded_len(values.counts()));
    let back = ColumnValues::decode(values.counts(), &bytes).unwrap();
    assert_eq!(format!("{back:?}"), format!("{values:?}"));
    assert_eq!(ColumnValues::decode(values.counts(), &bytes[1..]), None);
}
