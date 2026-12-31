//! The dictionary's value columns (#351): every build writes each valued
//! term's value in the column of its type, and a reader takes a column by
//! what the file declares of it.

use vortex_array::arrays::ConstantArray;
use vortex_array::arrays::struct_::{StructArray, StructArrayExt as _};
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::scalar::Scalar;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, IntoArray as _, VortexSessionExecute as _};

use super::term_order::{dict_child, every_build, raw_stream, terms_of, typed_quads};
use super::*;
use crate::io::container::{NativeComponentWrite, StoreComponentDescriptor};
use crate::session::VORTEX_SESSION;

const LAYOUT: LayoutStrategy = LayoutStrategy::Dictionary;

/// A struct chunk's fields, each under its name.
type Fields = Vec<(String, ArrayRef)>;

/// A change to a dictionary child: to its descriptor and to the fields of
/// each of its chunks.
type Change = Box<dyn Fn(&mut StoreComponentDescriptor, &mut Fields)>;

/// The fields of the struct `chunk`.
fn fields_of(chunk: &ArrayRef) -> Fields {
    let mut ctx = VORTEX_SESSION.create_execution_ctx();
    let rows = chunk.clone().execute::<StructArray>(&mut ctx).unwrap();
    rows.names()
        .iter()
        .zip(rows.iter_unmasked_fields())
        .map(|(name, field)| (name.to_string(), field.clone()))
        .collect()
}

/// The struct chunk of `fields`.
fn chunk_of(fields: Fields) -> ArrayRef {
    let rows = fields[0].1.len();
    let (names, fields): (Vec<String>, Vec<ArrayRef>) = fields.into_iter().unzip();
    let names: Vec<&str> = names.iter().map(String::as_str).collect();
    StructArray::try_new(names.into(), fields, rows, Validity::NonNullable)
        .unwrap()
        .into_array()
}

/// `write` after `change`: its descriptor, and its chunks' fields, laid out
/// by its own strategy.
async fn changed(write: &NativeComponentWrite, change: &Change) -> NativeComponentWrite {
    let chunks: Vec<ArrayRef> = write.source.open().unwrap().try_collect().await.unwrap();
    let mut descriptor = write.descriptor.clone();
    let chunks: Vec<ArrayRef> = chunks
        .iter()
        .map(|chunk| {
            let mut fields = fields_of(chunk);
            change(&mut descriptor, &mut fields);
            chunk_of(fields)
        })
        .collect();
    descriptor.dtype = chunks[0].dtype().clone();
    component_write(descriptor, chunks, write.strategy.clone())
}

/// `rows` nulls of `dtype`.
fn nulls(dtype: DType, rows: usize) -> ArrayRef {
    ConstantArray::new(Scalar::null(dtype), rows).into_array()
}

/// A reader takes a dictionary's columns by what the file declares of them,
/// and refuses at open, whichever way it opens, what it cannot read: a
/// column following a rule it does not know or declaring none, a column of
/// another type than its own, a column it does not know, and valued terms
/// of a column the child does not hold.
#[tokio::test]
async fn a_dictionary_of_columns_this_version_cannot_read_is_refused_at_open() {
    let nullable = |ptype| DType::Primitive(ptype, Nullability::Nullable);
    let built = build_array::<SortedInMemoryBuilder>(raw_stream(typed_quads()), LAYOUT, vec![])
        .await
        .unwrap();
    let write = built
        .dict
        .as_ref()
        .expect("a dictionary")
        .to_write()
        .unwrap();
    for column in ["boolean", "int", "double"] {
        assert!(write.descriptor.rules.contains_key(column), "{column}");
    }
    let cases: Vec<(&str, Change, &str)> = vec![
        (
            "a rule this version does not know",
            Box::new(|descriptor, _| {
                descriptor
                    .rules
                    .insert("int".into(), "xsd-integer-v2".into());
            }),
            "xsd-integer-v2",
        ),
        (
            "a column of no rule",
            Box::new(|descriptor, _| {
                descriptor.rules.remove("double");
            }),
            "double column declares no rule",
        ),
        (
            "a column of another type",
            Box::new(move |_, fields| {
                let int = fields.iter_mut().find(|(name, _)| name == "int").unwrap();
                int.1 = nulls(nullable(PType::F64), int.1.len());
            }),
            "int column is of a type",
        ),
        (
            "a column this version does not know",
            Box::new(move |descriptor, fields| {
                let rows = fields[0].1.len();
                fields.push(("duration".into(), nulls(nullable(PType::I64), rows)));
                descriptor
                    .rules
                    .insert("duration".into(), "xsd-duration".into());
            }),
            "does not know: duration",
        ),
        (
            "valued terms of a column that is not there",
            Box::new(|descriptor, fields| {
                fields.retain(|(name, _)| name != "boolean");
                descriptor.rules.remove("boolean");
            }),
            "boolean column",
        ),
    ];
    for (case, change, message) in cases {
        let write = changed(&write, &change).await;
        let bytes = unstamped_store_bytes(vec![built.array.clone()], vec![write]).await;
        let (_dir, path) = temp_store_file(&bytes);
        for (how, opened) in [
            ("from bytes", VortexRdfStore::from_bytes(&bytes).await),
            ("from a file", VortexRdfStore::from_file(&path).await),
            (
                "from a file into memory",
                VortexRdfStore::from_file_in_memory(&path).await,
            ),
        ] {
            let error = opened
                .err()
                .unwrap_or_else(|| panic!("{case} opened {how}"));
            assert!(
                matches!(error, VortexRdfError::Deserialization(_)),
                "{case} {how}: {error}"
            );
            assert!(error.to_string().contains(message), "{case} {how}: {error}");
        }
    }

    // As it is written, it opens.
    let unchanged: Change = Box::new(|_, _| {});
    let write = changed(&write, &unchanged).await;
    let bytes = unstamped_store_bytes(vec![built.array.clone()], vec![write]).await;
    let (_dir, path) = temp_store_file(&bytes);
    VortexRdfStore::from_bytes(&bytes).await.unwrap();
    VortexRdfStore::from_file(&path).await.unwrap();
}

/// A file whose dates have no column, every one counted in its section's
/// tail or not, is refused at open, whichever way it opens: its type
/// section map names no column where a reader looks for `date`.
#[tokio::test]
async fn a_file_whose_dates_have_no_column_is_refused_at_open() {
    use crate::store::layouts::dictionary::TermDictionary;
    use crate::store::layouts::dictionary::order::testing::dates;
    use vortex_array::arrays::VarBinViewArray;

    // The dates without a timezone: one section, of two valued terms.
    let terms = &dates()[..4];
    let dict = TermDictionary::from_sorted_column(VarBinViewArray::from_iter_str(
        terms.iter().map(String::as_str),
    ))
    .unwrap();
    let write = dict.to_write().unwrap();
    for tail in [2, 4] {
        let columnless: Change = Box::new(move |descriptor, fields| {
            fields.retain(|(name, _)| name != "date");
            descriptor.rules.remove("date");
            let sections = descriptor.sections.as_ref().expect("a type section map");
            let mut json = serde_json::to_value(sections).unwrap();
            let run = json["runs"][0].as_object_mut().unwrap();
            run.remove("column");
            json["tails"][0] = tail.into();
            descriptor.sections = Some(serde_json::from_value(json).unwrap());
        });
        let bytes = unstamped_store_bytes(
            vec![bare_code_quad_array(&[0])],
            vec![changed(&write, &columnless).await],
        )
        .await;
        let (_dir, path) = temp_store_file(&bytes);
        for (how, opened) in [
            ("from bytes", VortexRdfStore::from_bytes(&bytes).await),
            ("from a file", VortexRdfStore::from_file(&path).await),
            (
                "from a file into memory",
                VortexRdfStore::from_file_in_memory(&path).await,
            ),
        ] {
            let error = opened.err().unwrap_or_else(|| panic!("opened {how}"));
            assert!(
                matches!(error, VortexRdfError::Deserialization(_)),
                "{how}: {error}"
            );
            assert!(
                error.to_string().contains("terms' values in date"),
                "{how}: {error}"
            );
        }
    }
}

/// A value column is read by its rows, whatever the chunks it was written
/// in: a child whose every value column is one array a window, nulls and
/// values together, written as the term column is, opens to the dictionary
/// the build made, value for value.
#[tokio::test]
async fn a_column_written_in_chunks_of_nulls_and_values_is_read_alike() {
    use crate::io::container;
    use vortex_array::Canonical;

    let built = build_array::<SortedInMemoryBuilder>(raw_stream(typed_quads()), LAYOUT, vec![])
        .await
        .unwrap();
    let write = built
        .dict
        .as_ref()
        .expect("a dictionary")
        .to_write()
        .unwrap();
    let whole: Change = Box::new(|_, fields| {
        let mut ctx = VORTEX_SESSION.create_execution_ctx();
        for (_, field) in fields.iter_mut().skip(1) {
            *field = field
                .clone()
                .execute::<Canonical>(&mut ctx)
                .unwrap()
                .into_array();
        }
    });
    let mut mixed = changed(&write, &whole).await;
    // No column cut in pieces: each chunk's rows, one leaf.
    mixed.strategy = container::dict_child_strategy(std::iter::empty());
    let bytes = unstamped_store_bytes(vec![built.array.clone()], vec![mixed]).await;
    let native = open_native_bytes(bytes.clone());
    let int = vortex_rdf_encoded_search::flat_leaves(&dict_column(&native, "int").unwrap())
        .unwrap()
        .len();
    let terms = vortex_rdf_encoded_search::flat_leaves(&dict_term_column(&native))
        .unwrap()
        .len();
    assert_eq!(int, terms, "a leaf a window");

    let (_dir, path) = temp_store_file(&bytes);
    for (how, opened) in [
        ("from bytes", VortexRdfStore::from_bytes(&bytes).await),
        (
            "from a file into memory",
            VortexRdfStore::from_file_in_memory(&path).await,
        ),
        ("from a file", VortexRdfStore::from_file(&path).await),
    ] {
        let parts = opened.unwrap().to_serializable_parts().await.unwrap();
        assert!(
            dict_child(&parts).await == dict_child(&built).await,
            "{how}: another dictionary"
        );
    }

    // Left in its file, the dictionary reads a leaf's values at the rows
    // its type sections name, among the leaf's nulls: every comparison and
    // every lookup answers as on the terms' spellings.
    let store = VortexRdfStore::from_file(&path).await.unwrap();
    let reader = store.dict_reader().unwrap();
    assert!(reader.is_file_backed());
    let terms = terms_of(&typed_quads());
    let codes: Vec<TermCode> = (0..terms.len() as TermCode).collect();
    assert_eq!(
        reader.decode_many(&codes).await.unwrap(),
        terms.iter().cloned().map(Some).collect::<Vec<_>>()
    );
    for predicate in crate::store::layouts::dictionary::predicates::testing::predicates() {
        let (passed, undecided) = reader.filter_codes(&predicate, &codes).await.unwrap();
        let verdict_of = |code: &TermCode| predicate.eval(&terms[*code as usize]);
        let want = |verdict| {
            let of = codes.iter().filter(|code| verdict_of(code) == verdict);
            of.copied().collect::<Vec<_>>()
        };
        assert_eq!(passed.as_slice(), want(Verdict::True), "{predicate}");
        assert_eq!(undecided.as_slice(), want(Verdict::Unknown), "{predicate}");
    }
    for (code, term) in terms.iter().enumerate() {
        let found = reader.encode(term).await.unwrap();
        assert_eq!(found, Some(code as TermCode), "{term}");
    }
}

/// A column's values are its valued terms': a child holding a value at the
/// row of a term with none, or none at the row of a valued term, is refused
/// when the column is read, though it holds as many values as the sections
/// name valued terms.
#[tokio::test]
async fn values_at_other_rows_than_the_valued_terms_are_refused() {
    use crate::store::layouts::dictionary::TermDictionary;
    use crate::store::layouts::dictionary::order::testing::in_order;
    use vortex_array::arrays::{PrimitiveArray, VarBinViewArray};

    const XSD: &str = "http://www.w3.org/2001/XMLSchema#";
    // By code: a string, two integers by value and one of no value, an IRI.
    let terms = in_order(vec![
        "\"x\"".into(),
        format!("\"1\"^^<{XSD}integer>"),
        format!("\"2\"^^<{XSD}integer>"),
        format!("\"two\"^^<{XSD}integer>"),
        "<http://example.org/a>".into(),
    ]);
    let dict = TermDictionary::from_sorted_column(VarBinViewArray::from_iter_str(
        terms.iter().map(String::as_str),
    ))
    .unwrap();
    let write = dict.to_write().unwrap();
    let held = [None, Some(1i64), Some(2), None, None];
    let cases: [(&str, [Option<i64>; 5], bool); 5] = [
        ("as written", held, true),
        ("a row late", [None, None, Some(1), Some(2), None], false),
        ("a row early", [Some(1), Some(2), None, None, None], false),
        ("apart", [None, Some(1), None, None, Some(2)], false),
        ("one more", [None, Some(1), Some(2), Some(3), None], false),
    ];
    for (case, rows, reads) in cases {
        let moved: Change = Box::new(move |_, fields| {
            let int = fields.iter_mut().find(|(name, _)| name == "int").unwrap();
            int.1 = PrimitiveArray::from_option_iter(rows).into_array();
        });
        let bytes = unstamped_store_bytes(
            vec![bare_code_quad_array(&[0])],
            vec![changed(&write, &moved).await],
        )
        .await;
        let (_dir, path) = temp_store_file(&bytes);
        for (how, opened) in [
            ("from bytes", VortexRdfStore::from_bytes(&bytes).await),
            (
                "from a file into memory",
                VortexRdfStore::from_file_in_memory(&path).await,
            ),
        ] {
            if reads {
                opened.unwrap_or_else(|error| panic!("{case} {how}: {error}"));
                continue;
            }
            let error = opened
                .err()
                .unwrap_or_else(|| panic!("{case} opened {how}"));
            assert!(
                matches!(error, VortexRdfError::Deserialization(_)),
                "{case} {how}: {error}"
            );
            assert!(
                error.to_string().contains("int column"),
                "{case} {how}: {error}"
            );
        }

        // Left in its file, the dictionary opens with no column read, and
        // refuses the column where a comparison or a lookup reads it.
        let store = VortexRdfStore::from_file(&path).await.unwrap();
        let reader = store.dict_reader().unwrap();
        assert!(reader.is_file_backed());
        let below_two = TermPredicate::parse("num_lt", "2").unwrap();
        let one = format!("\"1\"^^<{XSD}integer>");
        let compared = reader.filter_codes(&below_two, &[0, 1, 2, 3, 4]).await;
        let found = reader.encode(&one).await;
        if reads {
            assert_eq!(compared.unwrap().0.as_slice(), [1], "{case}");
            assert_eq!(found.unwrap(), Some(1), "{case}");
            continue;
        }
        for error in [compared.err(), found.err()] {
            let error = error.unwrap_or_else(|| panic!("{case} read from a file"));
            assert!(
                matches!(error, VortexRdfError::Deserialization(_)),
                "{case} from a file: {error}"
            );
            assert!(
                error.to_string().contains("int column"),
                "{case} from a file: {error}"
            );
        }
    }
}

/// Every build writes each valued term's value in the column of its type.
/// In the dictionary child each writes, read whole as any reader of the
/// file reads it, the row of a valued term holds the value its spelling
/// gives, in the column its section names, and its offset in `tz_offset`
/// where it has a timezone, and null in every other; the row of any other
/// term is null in all. Inside a section's valued part the terms' values do
/// not descend with the code: a date with a timezone stands by its first
/// moment, which its day and its offset give together.
#[tokio::test]
async fn every_build_writes_each_valued_terms_value_in_its_column() {
    use std::collections::BTreeSet;

    use crate::io::container::DICT_COMPONENT_NAME;
    use crate::io::read::scan_all_reader;
    use crate::store::layouts::dictionary::order::{TermKey, ValueColumn};
    use crate::store::layouts::dictionary::values::tests::value_of;

    let quads = typed_quads();
    let want = terms_of(&quads);
    let filled: BTreeSet<&str> = want
        .iter()
        .flat_map(|term| TermKey::of(term).cells().collect::<Vec<_>>())
        .map(|cell| cell.column().name())
        .collect();
    assert_eq!(
        filled.len(),
        ValueColumn::ALL.len(),
        "a term of every column"
    );
    for (name, built) in every_build(&quads).await {
        // As the build's own dictionary writes it, a spilled one from its
        // spill file.
        let write = built
            .dict
            .as_ref()
            .expect("a dictionary")
            .to_write()
            .unwrap();
        let bytes = unstamped_store_bytes(vec![built.array.clone()], vec![write]).await;
        let native = open_native_bytes(bytes);
        let reader = native.component_reader(DICT_COMPONENT_NAME).unwrap();
        let child = scan_all_reader(reader.expect("a dictionary child"))
            .await
            .unwrap();
        let fields = fields_of(&child);
        let mut ctx = VORTEX_SESSION.create_execution_ctx();
        let (term_column, columns) = fields.split_first().unwrap();
        assert_eq!(term_column.0, "_dict_term");
        assert_eq!(term_column.1.len(), want.len(), "{name}");
        let named: Vec<&str> = columns.iter().map(|(column, _)| column.as_str()).collect();
        let all: Vec<&str> = ValueColumn::ALL.map(ValueColumn::name).into();
        assert_eq!(
            named, all,
            "{name}: a field a column, in the columns' order"
        );

        for (column, (_, rows)) in ValueColumn::ALL.into_iter().zip(columns) {
            let held: Vec<Option<_>> = (0..want.len())
                .map(|row| value_of(column, &rows.execute_scalar(row, &mut ctx).unwrap()))
                .collect();
            let given: Vec<Option<_>> = want
                .iter()
                .map(|term| {
                    TermKey::of(term)
                        .cells()
                        .find(|cell| cell.column() == column)
                })
                .collect();
            assert!(
                format!("{held:?}") == format!("{given:?}"),
                "{name}: other values in the {} column",
                column.name()
            );
            // By value inside each valued part of the column. The offsets
            // stand beside the values their part is sorted by.
            let mut parts = 0;
            for section in native.dict_sections().iter() {
                if !section.holds(column) || section.valued().is_empty() {
                    continue;
                }
                parts += 1;
                if section.column() != Some(column) {
                    continue;
                }
                let valued = section.valued();
                let ranks: Vec<u128> = want[valued.start as usize..valued.end as usize]
                    .iter()
                    .map(|term| TermKey::of(term).value().expect("a value").order_bits())
                    .collect();
                assert!(
                    ranks.windows(2).all(|pair| pair[0] <= pair[1]),
                    "{name}: {} values descend in a valued part",
                    column.name()
                );
            }
            assert!(parts > 0, "{name}: no valued part of {}", column.name());
        }
    }
}

/// Every build's dictionary gives its values back by code, through the
/// public handles on its store file, resident and file-backed: each code of
/// a term with a value in the column reads as the value its spelling gives,
/// and every other code as null, asked for as a range and as a list.
#[tokio::test]
async fn every_build_reads_its_values_back_by_code() {
    use crate::store::layouts::dictionary::order::{TermKey, ValueColumn};
    use crate::store::layouts::dictionary::values::by_code::tests::rows_of;

    let quads = typed_quads();
    let terms = terms_of(&quads);
    let len = terms.len() as TermCode;
    let codes: Vec<TermCode> = (0..len).rev().collect();
    for (name, built) in every_build(&quads).await {
        let write = built
            .dict
            .as_ref()
            .expect("a dictionary")
            .to_write()
            .unwrap();
        let bytes = unstamped_store_bytes(vec![built.array.clone()], vec![write]).await;
        let (_dir, path) = temp_store_file(&bytes);
        let file = VortexRdfStore::from_file(&path).await.unwrap();
        let file = file.dict_reader().unwrap();
        let memory = VortexRdfStore::from_file_in_memory(&path).await.unwrap();
        let memory = memory.dict_reader().unwrap();
        assert!(file.is_file_backed() && !memory.is_file_backed());
        let snapshot = memory.snapshot().unwrap();
        for column in ValueColumn::ALL {
            let of = |term: &String| TermKey::of(term).cells().find(|c| c.column() == column);
            let mut want: Vec<_> = terms.iter().map(of).collect();
            assert!(want.iter().any(Option::is_some), "{name}: {column:?}");
            let range = snapshot.values_of_range(column, 0..len).unwrap();
            let list = snapshot.values_of_codes(column, &codes).unwrap();
            let file_range = file.values_of_range(column, 0..len).await.unwrap();
            let file_list = file.values_of_codes(column, &codes).await.unwrap();
            assert_eq!(file_range, range, "{name}: {column:?}");
            assert_eq!(file_list, list, "{name}: {column:?}");
            assert_eq!(
                memory.values_of_range(column, 0..len).await.unwrap(),
                range,
                "{name}: {column:?}"
            );
            assert_eq!(
                memory.values_of_codes(column, &codes).await.unwrap(),
                list,
                "{name}: {column:?}"
            );
            // Bit for bit: `-0.0` is not `0.0`.
            for read in [&range, &file_range] {
                let rows = format!("{:?}", rows_of(read));
                assert_eq!(rows, format!("{want:?}"), "{name}: {column:?}");
            }
            want.reverse();
            for read in [&list, &file_list] {
                let rows = format!("{:?}", rows_of(read));
                assert_eq!(rows, format!("{want:?}"), "{name}: {column:?}");
            }
        }
    }
}
