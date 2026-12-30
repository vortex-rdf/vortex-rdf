//! The native store container: the `vortex-rdf.store.v2` grammar, a custom
//! Vortex layout root. Child 0 is the *transparent* `quad-source`, the quad
//! table the root delegates its dtype, row count and scan to; every further
//! child is an *auxiliary* component (the term dictionary, the secondary
//! indexes' sorted tables) with its own rows and schema, written through the
//! same segment sink and addressed by name. A session with this layout
//! registered scans the file like a plain quad table; the components never
//! appear in its columns.
//!
//! [`wire`] is the persisted metadata codec (component descriptors and their
//! JSON stamp), [`layout`] the root layout vtable and its read-side
//! inspection, [`sources`] the component producers builders construct and
//! the column strategies, [`write`](mod@write) the container's write
//! strategy, which `crate::io::write` drives, and [`gate`] the bound on the
//! quad chunks a build's write lets out ahead of the quad table.

pub(crate) mod gate;
pub(crate) mod layout;
pub(crate) mod pieces;
pub(crate) mod sources;
pub(crate) mod wire;
pub(crate) mod write;

/// Stable identity of the store root layout. Changing the container grammar
/// (`wire`, `layout`) means a new versioned id, not a silent
/// reinterpretation.
///
/// Readers of `v2` rely on two guarantees its writers give and nothing checks
/// at open: each quad is stored once, and a reference index's children are in
/// `(val, rid)` order.
pub(crate) const STORE_LAYOUT_ID: &str = "vortex-rdf.store.v2";
/// What every store root layout id starts with, this version's and any other's.
pub(crate) const STORE_LAYOUT_FAMILY: &str = "vortex-rdf.store.";
/// The transparent quad table is always child 0.
pub(crate) const QUAD_SOURCE_CHILD: usize = 0;
pub(crate) const QUAD_SOURCE_NAME: &str = "quad-source";
/// Component name of the term dictionary child.
pub(crate) const DICT_COMPONENT_NAME: &str = "dictionary";
/// Implementation slug of the dictionary child: the sorted term column,
/// FSST-compressed as held.
pub(crate) const DICT_IMPLEMENTATION: &str = "sorted-terms-fsst-v1";
/// Version of the dictionary child: the one this crate writes and the only
/// one it reads. Its terms are sorted by type and then by value, and its
/// descriptor holds the type section map (`sections`), by which a reader
/// finds a term's codes. A child of any other version is refused at open
/// (`classify_component`): an earlier one sorts its terms by spelling, so
/// every search of it would miss, and a newer writer may lay it out in a
/// way this reader would misread without noticing.
pub(crate) const DICT_VERSION: u32 = 3;
/// Component name of the dictionary's window bounds: the first and last
/// term of each window of the dictionary child's term column, one row per
/// window ([`bounds`](crate::store::layouts::dictionary::bounds)). Optional,
/// so a reader that does not know it skips it and reads each window's two
/// terms from the window.
pub(crate) const DICT_BOUNDS_NAME: &str = "dictionary:windows";
/// Implementation slug of the dictionary's window bounds.
pub(crate) const DICT_BOUNDS_IMPLEMENTATION: &str = "window-bounds";
/// Version of the dictionary's window bounds: the one this crate writes and
/// the newest it reads. A component of a newer version is skipped, not
/// refused: a store without bounds opens as one with them does, reading
/// what they would spare.
pub(crate) const DICT_BOUNDS_VERSION: u32 = 1;
/// Version of an index child: the one this crate writes and the newest it
/// reads. A child of a newer version is refused at open
/// (`classify_component`), like a newer dictionary child.
pub(crate) const INDEX_VERSION: u32 = 1;
/// Component name of the per-predicate counts child: each predicate's rows,
/// distinct subjects and distinct objects, one row per predicate
/// ([`PredicateStats::to_array`](crate::store::predicate_counts::PredicateStats::to_array)).
/// Optional, so a reader that does not know it skips it, as 0.16 and earlier
/// do.
pub(crate) const PREDICATE_COUNTS_NAME: &str = "stats:predicates";
/// Implementation slug of the per-predicate counts child.
pub(crate) const PREDICATE_COUNTS_IMPLEMENTATION: &str = "predicate-counts";
/// Version of the per-predicate counts child: the one this crate writes and
/// the newest it reads. A child of a newer version is skipped, not refused
/// like a newer dictionary or index child: a store without counts reads and
/// counts every view as one with them does, reading what they would spare.
pub(crate) const PREDICATE_COUNTS_VERSION: u32 = 1;

#[cfg(feature = "file-io")]
pub(crate) use layout::newer_root_id_at;
pub(crate) use layout::quad_source;
#[cfg(test)]
pub(crate) use layout::store_metadata_of_bytes;
#[cfg(feature = "file-io")]
pub(crate) use layout::struct_field;
#[cfg(test)]
pub(crate) use layout::subtree_bytes;
pub(crate) use layout::{
    RdfStoreLayoutVTable, component_child, component_reader, is_native_file, newer_root_id,
    register,
};
#[cfg(test)]
pub(crate) use sources::default_child_strategy;
pub(crate) use sources::{
    BufferedComponentSource, NativeComponentSource, NativeComponentWrite, child_strategy,
    dict_bounds_strategy, dict_child_strategy,
};
#[cfg(test)]
pub(crate) use sources::{ONE_MEG, child_strategy_with, id_fields};
pub(crate) use wire::{StoreComponentDescriptor, StoreComponentRole};
pub(crate) use write::write_store;

#[cfg(test)]
mod tests {
    use super::wire::{decode_store_metadata, encode_store_metadata};
    use super::*;
    use crate::session::VORTEX_SESSION;
    use crate::store::layouts::dictionary::TypeSectionMap;
    use crate::store::layouts::dictionary::storage::COL_DICT_TERM;
    use vortex_array::IntoArray;
    use vortex_array::arrays::{StructArray, VarBinViewArray};
    use vortex_array::dtype::{DType, Nullability};
    use vortex_buffer::Buffer;
    use vortex_layout::VTable;

    fn quad_chunk(base: u32, rows: u32) -> vortex_array::ArrayRef {
        let s: Buffer<u32> = (0..rows).map(|i| base + i).collect();
        let p: Buffer<u32> = (0..rows).map(|i| (base + i) % 3).collect();
        let o: Buffer<u32> = (0..rows).map(|i| (base + i) % 5).collect();
        let g: Buffer<u32> = (0..rows).map(|_| 0u32).collect();
        StructArray::from_fields(&[
            ("s", s.into_array()),
            ("p", p.into_array()),
            ("o", o.into_array()),
            ("g", g.into_array()),
        ])
        .unwrap()
        .into_array()
    }

    fn dict_chunk(terms: &[&str]) -> vortex_array::ArrayRef {
        StructArray::from_fields(&[(
            COL_DICT_TERM,
            VarBinViewArray::from_iter_str(terms.iter().copied()).into_array(),
        )])
        .unwrap()
        .into_array()
    }

    fn dict_descriptor(dtype: DType) -> StoreComponentDescriptor {
        StoreComponentDescriptor {
            name: DICT_COMPONENT_NAME.into(),
            role: StoreComponentRole::Dictionary,
            implementation: DICT_IMPLEMENTATION.into(),
            version: DICT_VERSION,
            required: true,
            sorted: true,
            bracketed_iris: false,
            sections: None,
            dtype,
            rules: Default::default(),
        }
    }

    #[test]
    fn registration_uses_stable_layout_id() {
        use vortex_layout::session::LayoutSessionExt;
        let id = <RdfStoreLayoutVTable as VTable>::id(&RdfStoreLayoutVTable);
        assert_eq!(id.as_ref(), STORE_LAYOUT_ID);
        // Pinned to the spelling, so the constant cannot move unnoticed: a
        // new id is a new grammar.
        assert_eq!(STORE_LAYOUT_ID, "vortex-rdf.store.v2");
        assert!(VORTEX_SESSION.layouts().registry().get(&id).is_some());
    }

    #[test]
    fn metadata_round_trips_and_rejects_duplicates() {
        let dict = dict_descriptor(dict_chunk(&["a"]).dtype().clone());
        let index = StoreComponentDescriptor {
            name: "index:posg".into(),
            role: StoreComponentRole::Index,
            implementation: "secondary-by-copy/posg".into(),
            version: INDEX_VERSION,
            required: false,
            sorted: true,
            bracketed_iris: false,
            sections: None,
            dtype: quad_chunk(0, 1).dtype().clone(),
            rules: Default::default(),
        };
        let bytes = encode_store_metadata(true, &[dict.clone(), index.clone()]).unwrap();
        let decoded = decode_store_metadata(&bytes).unwrap();
        assert_eq!(decoded, (true, vec![dict.clone(), index]));

        let dup = encode_store_metadata(false, &[dict.clone(), dict]).unwrap();
        assert!(decode_store_metadata(&dup).is_err());
    }

    /// The exact root metadata bytes of a store with a dictionary and a copy
    /// index child, and of a bare store: every reader depends on them. A
    /// component without `sorted`, under a root without `quads_sorted`,
    /// decodes both as `false`. A dictionary's `bracketed_iris` is written
    /// only when set, and decodes as `false` when absent; its type sections
    /// are written when the descriptor holds them.
    #[test]
    fn metadata_json_is_pinned() {
        use crate::store::indexes::COL_RID;
        use crate::store::schema::{CODE_PTYPE, PRIMARY_COLUMNS, ROW_ID_PTYPE};
        use vortex_array::dtype::StructFields;

        let dict = dict_descriptor(dict_chunk(&["a"]).dtype().clone());
        let code = DType::Primitive(CODE_PTYPE, Nullability::NonNullable);
        let row_id = DType::Primitive(ROW_ID_PTYPE, Nullability::NonNullable);
        let index = StoreComponentDescriptor {
            name: "index:posg".into(),
            role: StoreComponentRole::Index,
            implementation: "secondary-by-copy/posg".into(),
            version: INDEX_VERSION,
            required: false,
            sorted: true,
            bracketed_iris: false,
            sections: None,
            dtype: DType::Struct(
                StructFields::new(
                    PRIMARY_COLUMNS
                        .iter()
                        .copied()
                        .chain([COL_RID])
                        .collect::<Vec<_>>()
                        .into(),
                    vec![code.clone(), code.clone(), code.clone(), code, row_id],
                ),
                Nullability::NonNullable,
            ),
            rules: Default::default(),
        };
        let bytes = encode_store_metadata(true, &[dict.clone(), index]).unwrap();
        assert_eq!(
            std::str::from_utf8(&bytes).unwrap(),
            concat!(
                r#"{"version":1,"quads_sorted":true,"components":["#,
                r#"{"name":"dictionary","role":"dictionary","implementation":"sorted-terms-fsst-v1","#,
                r#""version":3,"required":true,"sorted":true,"#,
                r#""fields":[{"name":"_dict_term","kind":"utf8"}]},"#,
                r#"{"name":"index:posg","role":"index","implementation":"secondary-by-copy/posg","#,
                r#""version":1,"required":false,"sorted":true,"#,
                r#""fields":[{"name":"s","kind":"u64"},{"name":"p","kind":"u64"},"#,
                r#"{"name":"o","kind":"u64"},{"name":"g","kind":"u64"},"#,
                r#"{"name":"rid","kind":"u64"}]}]}"#,
            )
        );
        assert_eq!(
            std::str::from_utf8(&encode_store_metadata(false, &[]).unwrap()).unwrap(),
            r#"{"version":1,"quads_sorted":false,"components":[]}"#
        );
        let bracketed = StoreComponentDescriptor {
            bracketed_iris: true,
            ..dict.clone()
        };
        let bytes = encode_store_metadata(true, std::slice::from_ref(&bracketed)).unwrap();
        assert_eq!(
            std::str::from_utf8(&bytes).unwrap(),
            concat!(
                r#"{"version":1,"quads_sorted":true,"components":["#,
                r#"{"name":"dictionary","role":"dictionary","implementation":"sorted-terms-fsst-v1","#,
                r#""version":3,"required":true,"sorted":true,"bracketed_iris":true,"#,
                r#""fields":[{"name":"_dict_term","kind":"utf8"}]}]}"#,
            )
        );
        assert_eq!(
            decode_store_metadata(&bytes).unwrap(),
            (true, vec![bracketed])
        );

        // A dictionary's type sections follow its provenance.
        let terms = ["\"a\"", "\"b\"@en", "<x>", "<y>"];
        let sectioned = StoreComponentDescriptor {
            sections: Some(TypeSectionMap::of_terms(terms, 0).unwrap().to_wire()),
            ..dict.clone()
        };
        let bytes = encode_store_metadata(true, std::slice::from_ref(&sectioned)).unwrap();
        assert_eq!(
            std::str::from_utf8(&bytes).unwrap(),
            concat!(
                r#"{"version":1,"quads_sorted":true,"components":["#,
                r#"{"name":"dictionary","role":"dictionary","implementation":"sorted-terms-fsst-v1","#,
                r#""version":3,"required":true,"sorted":true,"#,
                r#""sections":{"runs":[{"class":"string","count":1},"#,
                r#"{"class":"lang-string","count":1},{"class":"iri","count":1}],"#,
                r#""labels":["","en",""],"sizes":[1,1,2],"tails":[0,0,0]},"#,
                r#""fields":[{"name":"_dict_term","kind":"utf8"}]}]}"#,
            )
        );
        assert_eq!(
            decode_store_metadata(&bytes).unwrap(),
            (true, vec![sectioned])
        );

        let unstamped = concat!(
            r#"{"version":1,"components":[{"name":"dictionary","role":"dictionary","#,
            r#""implementation":"sorted-terms-fsst-v1","version":3,"required":true,"#,
            r#""fields":[{"name":"_dict_term","kind":"utf8"}]}]}"#,
        );
        let unsorted_dict = StoreComponentDescriptor {
            sorted: false,
            ..dict
        };
        assert_eq!(
            decode_store_metadata(unstamped.as_bytes()).unwrap(),
            (false, vec![unsorted_dict])
        );
    }

    /// A dictionary child's dtype with every value column beside its terms,
    /// the decimal column at `precision` and `scale`.
    fn valued_dict_dtype(precision: u8, scale: i8) -> DType {
        use vortex_array::dtype::{DecimalDType, PType, StructFields};

        let nullable = Nullability::Nullable;
        DType::Struct(
            StructFields::new(
                [
                    COL_DICT_TERM,
                    "boolean",
                    "int",
                    "decimal",
                    "float",
                    "double",
                    "number",
                    "datetime",
                    "date",
                    "tz_offset",
                ]
                .into(),
                vec![
                    DType::Utf8(Nullability::NonNullable),
                    DType::Bool(nullable),
                    DType::Primitive(PType::I64, nullable),
                    DType::Decimal(DecimalDType::new(precision, scale), nullable),
                    DType::Primitive(PType::F32, nullable),
                    DType::Primitive(PType::F64, nullable),
                    DType::Primitive(PType::F64, nullable),
                    DType::Primitive(PType::I64, nullable),
                    DType::Primitive(PType::I32, nullable),
                    DType::Primitive(PType::I16, nullable),
                ],
            ),
            Nullability::NonNullable,
        )
    }

    /// A rule for each of `fields`, by name.
    fn rules(fields: &[(&str, &str)]) -> std::collections::BTreeMap<String, String> {
        fields
            .iter()
            .map(|&(field, rule)| (field.to_owned(), rule.to_owned()))
            .collect()
    }

    /// A dictionary's value columns are nullable fields beside its terms.
    /// Each is written with its kind and the rule its values follow, a
    /// decimal with its precision and scale too; a field without a rule
    /// writes none.
    #[test]
    fn value_columns_are_written_with_their_kinds_and_rules() {
        let descriptor = StoreComponentDescriptor {
            rules: rules(&[
                ("boolean", "xsd-boolean"),
                ("int", "xsd-integer"),
                ("decimal", "xsd-decimal"),
                ("float", "xsd-float"),
                ("double", "xsd-double"),
                ("number", "spelled-number"),
                ("datetime", "xsd-datetime-micros"),
                ("date", "xsd-date"),
                ("tz_offset", "xsd-timezone"),
            ]),
            ..dict_descriptor(valued_dict_dtype(9, 2))
        };
        assert!(descriptor.validate().is_ok());
        let bytes = encode_store_metadata(true, std::slice::from_ref(&descriptor)).unwrap();
        assert_eq!(
            std::str::from_utf8(&bytes).unwrap(),
            concat!(
                r#"{"version":1,"quads_sorted":true,"components":["#,
                r#"{"name":"dictionary","role":"dictionary","implementation":"sorted-terms-fsst-v1","#,
                r#""version":3,"required":true,"sorted":true,"#,
                r#""fields":[{"name":"_dict_term","kind":"utf8"},"#,
                r#"{"name":"boolean","kind":"nullable-bool","rule":"xsd-boolean"},"#,
                r#"{"name":"int","kind":"nullable-i64","rule":"xsd-integer"},"#,
                r#"{"name":"decimal","kind":"nullable-decimal","precision":9,"scale":2,"#,
                r#""rule":"xsd-decimal"},"#,
                r#"{"name":"float","kind":"nullable-f32","rule":"xsd-float"},"#,
                r#"{"name":"double","kind":"nullable-f64","rule":"xsd-double"},"#,
                r#"{"name":"number","kind":"nullable-f64","rule":"spelled-number"},"#,
                r#"{"name":"datetime","kind":"nullable-i64","rule":"xsd-datetime-micros"},"#,
                r#"{"name":"date","kind":"nullable-i32","rule":"xsd-date"},"#,
                r#"{"name":"tz_offset","kind":"nullable-i16","rule":"xsd-timezone"}]}]}"#,
            )
        );
        assert_eq!(
            decode_store_metadata(&bytes).unwrap(),
            (true, vec![descriptor])
        );
    }

    /// A rule is of one of the descriptor's fields, and is not empty: any
    /// other is refused when the descriptor is validated, written or read.
    #[test]
    fn a_rule_is_of_one_of_the_fields() {
        let valid = dict_descriptor(valued_dict_dtype(9, 2));
        for (case, field, rule) in [
            ("a rule of no field", "time", "xsd-time"),
            ("an empty rule", "int", ""),
        ] {
            let refused = StoreComponentDescriptor {
                rules: rules(&[(field, rule)]),
                ..valid.clone()
            };
            assert!(refused.validate().is_err(), "{case}");
            assert!(encode_store_metadata(true, &[refused]).is_err(), "{case}");
        }
        let read = |field: &str| {
            let json = format!(
                concat!(
                    r#"{{"version":1,"components":[{{"name":"dictionary","role":"dictionary","#,
                    r#""implementation":"sorted-terms-fsst-v1","version":3,"required":true,"#,
                    r#""fields":[{{"name":"_dict_term","kind":"utf8"}},{}]}}]}}"#,
                ),
                field
            );
            decode_store_metadata(json.as_bytes())
        };
        assert!(read(r#"{"name":"int","kind":"nullable-i64","rule":"xsd-integer"}"#).is_ok());
        assert!(
            read(r#"{"name":"int","kind":"nullable-i64","rule":""}"#).is_err(),
            "an empty rule"
        );
    }

    /// A decimal field gives a precision and a scale Vortex takes, and no
    /// other kind gives either.
    #[test]
    fn a_decimal_field_gives_its_precision_and_scale() {
        let read = |field: &str| {
            let json = format!(
                concat!(
                    r#"{{"version":1,"components":[{{"name":"dictionary","role":"dictionary","#,
                    r#""implementation":"sorted-terms-fsst-v1","version":3,"required":true,"#,
                    r#""fields":[{{"name":"_dict_term","kind":"utf8"}},{}]}}]}}"#,
                ),
                field
            );
            decode_store_metadata(json.as_bytes())
        };
        let (_, read_back) =
            read(r#"{"name":"decimal","kind":"nullable-decimal","precision":38,"scale":18}"#)
                .unwrap();
        let fields = read_back[0].dtype.as_struct_fields_opt().unwrap();
        assert_eq!(
            fields.field("decimal"),
            Some(DType::Decimal(
                vortex_array::dtype::DecimalDType::new(38, 18),
                Nullability::Nullable
            ))
        );
        for refused in [
            r#"{"name":"decimal","kind":"nullable-decimal"}"#,
            r#"{"name":"decimal","kind":"nullable-decimal","precision":9}"#,
            r#"{"name":"decimal","kind":"nullable-decimal","scale":2}"#,
            r#"{"name":"decimal","kind":"nullable-decimal","precision":0,"scale":0}"#,
            r#"{"name":"decimal","kind":"nullable-decimal","precision":3,"scale":4}"#,
            r#"{"name":"decimal","kind":"nullable-decimal","precision":77,"scale":2}"#,
            r#"{"name":"int","kind":"nullable-i64","precision":9,"scale":2}"#,
            r#"{"name":"int","kind":"nullable-i64","scale":2}"#,
        ] {
            assert!(read(refused).is_err(), "{refused}");
        }
    }

    /// A field outside the vocabulary is refused: a nullable form of a kind
    /// that has none, and a non-nullable form of a nullable kind.
    #[test]
    fn descriptor_rejects_fields_outside_the_vocabulary() {
        use vortex_array::dtype::{DecimalDType, PType, StructFields};

        let (non_null, nullable) = (Nullability::NonNullable, Nullability::Nullable);
        for (case, field) in [
            ("a nullable utf8", DType::Utf8(nullable)),
            ("a nullable u64", DType::Primitive(PType::U64, nullable)),
            ("a non-nullable bool", DType::Bool(non_null)),
            ("a non-nullable i64", DType::Primitive(PType::I64, non_null)),
            ("a non-nullable f64", DType::Primitive(PType::F64, non_null)),
            (
                "a non-nullable decimal",
                DType::Decimal(DecimalDType::new(9, 2), non_null),
            ),
        ] {
            let dtype = DType::Struct(
                StructFields::new(
                    [COL_DICT_TERM, "other"].into(),
                    vec![DType::Utf8(non_null), field],
                ),
                non_null,
            );
            assert!(dict_descriptor(dtype).validate().is_err(), "{case}");
        }
    }

    /// A column is found by its name, so no two fields share one.
    #[test]
    fn descriptor_rejects_two_fields_of_one_name() {
        use vortex_array::dtype::{PType, StructFields};

        let int = DType::Primitive(PType::I64, Nullability::Nullable);
        let dtype = DType::Struct(
            StructFields::new(
                [COL_DICT_TERM, "int", "int"].into(),
                vec![DType::Utf8(Nullability::NonNullable), int.clone(), int],
            ),
            Nullability::NonNullable,
        );
        assert!(dict_descriptor(dtype).validate().is_err());
    }

    #[test]
    fn metadata_rejects_unknown_version() {
        let json = br#"{"version":999,"components":[]}"#;
        assert!(decode_store_metadata(json).is_err());
    }

    #[test]
    fn descriptor_rejects_reserved_name_and_foreign_dtypes() {
        let mut d = dict_descriptor(dict_chunk(&["a"]).dtype().clone());
        d.name = QUAD_SOURCE_NAME.into();
        assert!(d.validate().is_err());

        let mut d = dict_descriptor(DType::Utf8(Nullability::NonNullable));
        d.name = DICT_COMPONENT_NAME.into();
        assert!(d.validate().is_err(), "non-struct dtype must be rejected");
    }

    #[test]
    fn descriptor_rejects_empty_fields_and_zero_version() {
        let valid = dict_descriptor(dict_chunk(&["a"]).dtype().clone());
        assert!(valid.validate().is_ok());

        let mut d = valid.clone();
        d.name = String::new();
        assert!(d.validate().is_err(), "empty name must be rejected");

        let mut d = valid.clone();
        d.implementation = String::new();
        assert!(
            d.validate().is_err(),
            "empty implementation must be rejected"
        );

        let mut d = valid;
        d.version = 0;
        assert!(d.validate().is_err(), "version 0 must be rejected");
    }

    /// Absent root metadata decodes as an unsorted, component-less store.
    #[test]
    fn empty_metadata_decodes_to_no_components() {
        assert_eq!(decode_store_metadata(b"").unwrap(), (false, Vec::new()));
    }

    /// A component write pairs a descriptor with a source of the same dtype;
    /// a mismatch is rejected at construction.
    #[test]
    fn component_write_rejects_descriptor_source_dtype_mismatch() {
        use std::sync::Arc;
        let source =
            Arc::new(sources::BufferedComponentSource::try_new(vec![dict_chunk(&["a"])]).unwrap());
        let mismatched = dict_descriptor(quad_chunk(0, 1).dtype().clone());
        assert!(
            NativeComponentWrite::new(mismatched, source.clone(), default_child_strategy())
                .is_err()
        );
        let matching = dict_descriptor(dict_chunk(&["a"]).dtype().clone());
        assert!(NativeComponentWrite::new(matching, source, default_child_strategy()).is_ok());
    }

    #[test]
    fn buffered_source_rejects_empty_and_mixed_dtypes() {
        assert!(sources::BufferedComponentSource::try_new(Vec::new()).is_err());
        assert!(
            sources::BufferedComponentSource::try_new(vec![dict_chunk(&["a"]), quad_chunk(0, 1)])
                .is_err()
        );
        assert!(
            sources::BufferedComponentSource::try_new(vec![dict_chunk(&["a"]), dict_chunk(&["b"])])
                .is_ok()
        );
    }

    /// The write-side round trips.
    mod write_tests {
        use std::sync::Arc;

        use super::super::layout::is_native_root;
        use super::sources::NativeComponentSource;
        use super::*;
        use vortex_array::stream::{ArrayStreamAdapter, ArrayStreamExt as _};
        use vortex_buffer::ByteBuffer;
        use vortex_file::OpenOptionsSessionExt as _;

        #[tokio::test]
        async fn quads_only_root_round_trips_scan() {
            let chunks = vec![quad_chunk(0, 4), quad_chunk(4, 3)];
            let dtype = chunks[0].dtype().clone();
            let stream = ArrayStreamAdapter::new(
                dtype.clone(),
                futures::stream::iter(chunks.into_iter().map(Ok)),
            );
            let mut bytes: Vec<u8> = Vec::new();
            let summary = write_store(
                &VORTEX_SESSION,
                &mut bytes,
                stream,
                default_child_strategy(),
                false,
                Vec::new(),
            )
            .await
            .unwrap();
            assert!(is_native_root(summary.footer().layout()));

            let file = VORTEX_SESSION
                .open_options()
                .open_buffer(ByteBuffer::from(bytes))
                .unwrap();
            assert!(is_native_file(&file));
            let root = file.footer().layout();
            assert_eq!(
                root.child_names().collect::<Vec<_>>(),
                vec![Arc::<str>::from(QUAD_SOURCE_NAME)]
            );
            assert_eq!(file.row_count(), 7);
            assert_eq!(file.dtype(), &dtype);

            let rows = file
                .scan()
                .unwrap()
                .into_array_stream()
                .unwrap()
                .read_all()
                .await
                .unwrap();
            assert_eq!(rows.len(), 7);
            assert_eq!(rows.dtype(), &dtype);
        }

        #[tokio::test]
        async fn dictionary_component_shares_file_and_scans_independently() {
            let quads = vec![quad_chunk(0, 5)];
            let dict_chunks = vec![dict_chunk(&["a", "b"]), dict_chunk(&["c"])];
            let dict_dtype = dict_chunks[0].dtype().clone();
            let dtype = quads[0].dtype().clone();

            let component = NativeComponentWrite::new(
                dict_descriptor(dict_dtype.clone()),
                Arc::new(BufferedComponentSource::try_new(dict_chunks).unwrap()),
                default_child_strategy(),
            )
            .unwrap();

            let stream = ArrayStreamAdapter::new(
                dtype.clone(),
                futures::stream::iter(quads.into_iter().map(Ok)),
            );
            let mut bytes: Vec<u8> = Vec::new();
            write_store(
                &VORTEX_SESSION,
                &mut bytes,
                stream,
                default_child_strategy(),
                false,
                vec![component],
            )
            .await
            .unwrap();

            let file = VORTEX_SESSION
                .open_options()
                .open_buffer(ByteBuffer::from(bytes))
                .unwrap();
            let root = file.footer().layout();
            assert_eq!(
                root.child_names().collect::<Vec<_>>(),
                vec![
                    Arc::<str>::from(QUAD_SOURCE_NAME),
                    Arc::<str>::from(DICT_COMPONENT_NAME)
                ]
            );
            // The root reads as the quad table…
            assert_eq!(file.row_count(), 5);
            assert_eq!(file.dtype(), &dtype);

            // …while the dictionary child scans independently.
            let typed = root.as_::<RdfStoreLayoutVTable>();
            let descriptor = &typed.data().components[0];
            let child = component_child(typed, 0).unwrap();
            assert_eq!(descriptor.name, DICT_COMPONENT_NAME);
            assert_eq!(descriptor.role, StoreComponentRole::Dictionary);
            assert_eq!(child.row_count(), 3);
            assert_eq!(child.dtype(), &dict_dtype);
            assert!(
                subtree_bytes(&child, file.footer().segment_map()).unwrap() > 0,
                "dict child must own segment bytes"
            );

            let reader = child
                .new_reader(
                    DICT_COMPONENT_NAME.into(),
                    file.segment_source(),
                    file.session(),
                    &Default::default(),
                )
                .unwrap();
            let terms =
                vortex_layout::scan::scan_builder::ScanBuilder::new(file.session().clone(), reader)
                    .into_array_stream()
                    .unwrap()
                    .read_all()
                    .await
                    .unwrap();
            assert_eq!(terms.len(), 3);
            assert_eq!(terms.dtype(), &dict_dtype);
        }

        /// A component's chunks, logging when the writer opens them and when
        /// their stream ends.
        struct LoggedSource {
            name: &'static str,
            inner: sources::BufferedComponentSource,
            log: Arc<std::sync::Mutex<Vec<String>>>,
        }

        impl NativeComponentSource for LoggedSource {
            fn dtype(&self) -> &DType {
                self.inner.dtype()
            }

            fn open(
                &self,
            ) -> vortex_error::VortexResult<vortex_array::stream::SendableArrayStream> {
                use futures::StreamExt as _;
                self.log.lock().unwrap().push(format!("open {}", self.name));
                let (name, log) = (self.name, Arc::clone(&self.log));
                let inner = self.inner.open()?;
                let dtype = inner.dtype().clone();
                let chunks = futures::stream::unfold(Some(inner), move |state| {
                    let log = Arc::clone(&log);
                    async move {
                        let mut inner = state?;
                        match inner.next().await {
                            Some(chunk) => Some((chunk, Some(inner))),
                            None => {
                                log.lock().unwrap().push(format!("end {name}"));
                                None
                            }
                        }
                    }
                });
                Ok(vortex_array::stream::ArrayStreamExt::boxed(
                    ArrayStreamAdapter::new(dtype, chunks),
                ))
            }
        }

        /// The quad table is written to its end before any component is
        /// opened, and each component's stream ends before the next one
        /// opens: no component's segments wait in the sink for the quad
        /// table's (design §8.9a of #224). The quad stream yields to the
        /// runtime before every chunk, so a writer that ran the components
        /// beside it would open them first.
        #[tokio::test]
        async fn components_write_after_the_quad_table_one_at_a_time() {
            let log = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
            let chunks = vec![quad_chunk(0, 4), quad_chunk(4, 3), quad_chunk(7, 2)];
            let dtype = chunks[0].dtype().clone();
            let quad_log = Arc::clone(&log);
            let quads = futures::stream::unfold(chunks.into_iter(), move |mut chunks| {
                let log = Arc::clone(&quad_log);
                async move {
                    tokio::task::yield_now().await;
                    match chunks.next() {
                        Some(chunk) => Some((Ok(chunk), chunks)),
                        None => {
                            log.lock().unwrap().push("quads end".to_owned());
                            None
                        }
                    }
                }
            });
            let component = |name: &'static str| {
                let inner = sources::BufferedComponentSource::try_new(vec![
                    quad_chunk(0, 2),
                    quad_chunk(2, 2),
                ])
                .unwrap();
                let descriptor = StoreComponentDescriptor {
                    name: name.into(),
                    role: StoreComponentRole::Index,
                    implementation: "test/logged".into(),
                    version: INDEX_VERSION,
                    required: false,
                    sorted: false,
                    bracketed_iris: false,
                    sections: None,
                    dtype: inner.dtype().clone(),
                    rules: Default::default(),
                };
                let source = LoggedSource {
                    name,
                    inner,
                    log: Arc::clone(&log),
                };
                NativeComponentWrite::new(descriptor, Arc::new(source), default_child_strategy())
                    .unwrap()
            };
            let components = vec![component("index:a"), component("index:b")];
            let mut bytes: Vec<u8> = Vec::new();
            write_store(
                &VORTEX_SESSION,
                &mut bytes,
                ArrayStreamAdapter::new(dtype, quads),
                default_child_strategy(),
                false,
                components,
            )
            .await
            .unwrap();
            assert_eq!(
                *log.lock().unwrap(),
                [
                    "quads end",
                    "open index:a",
                    "end index:a",
                    "open index:b",
                    "end index:b"
                ]
            );
        }
    }
}
