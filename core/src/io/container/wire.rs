//! The persisted component inventory and its wire codec: per component its
//! name, role, implementation slug, version, required and sorted flags, and
//! column shape in a small field-kind vocabulary (no serialized DTypes), as
//! JSON in the root layout's metadata. A reader skips an unknown *optional*
//! component and must fail the open on an unknown *required* one, whose
//! rows a query would otherwise miss or misread.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::sync::Arc;

use serde::{Deserialize, Serialize, Serializer};
use vortex_array::dtype::{DType, DecimalDType, Nullability, PType, StructFields};
use vortex_error::{VortexError, VortexResult, vortex_bail, vortex_ensure_eq, vortex_err};

use super::QUAD_SOURCE_NAME;
use crate::store::layouts::dictionary::order::WireTypeSections;

const STORE_METADATA_VERSION: u32 = 1;

/// Persisted role of an auxiliary child. `Other` keeps the vocabulary open
/// without a wire break.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub(crate) enum StoreComponentRole {
    Dictionary,
    Index,
    Other,
}

/// The column-type vocabulary components may use on the wire. Every
/// component is a non-nullable struct of these leaves: the ids and the
/// strings are never null, and the kinds of a dictionary's value columns
/// always may be. Extending the vocabulary is backward-compatible (old
/// readers fail to parse only files that actually use the new kind).
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
enum WireFieldKind {
    U32,
    U64,
    Utf8,
    NullableBool,
    NullableI16,
    NullableI32,
    NullableI64,
    NullableF32,
    NullableF64,
    /// A decimal, of the precision and the scale its field gives.
    NullableDecimal,
}

/// One column of a component, as its `fields` entry spells it.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
struct WireField {
    name: String,
    kind: WireFieldKind,
    /// A decimal's digits, and how many of them follow the point: given by
    /// a [`NullableDecimal`](WireFieldKind::NullableDecimal) field, and by
    /// no other.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    precision: Option<u8>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    scale: Option<i8>,
    /// The rule the column's values follow, where it declares one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    rule: Option<String>,
}

impl WireField {
    /// The field of a column `name` of `dtype`, following `rule` if any.
    fn new(name: &str, dtype: &DType, rule: Option<&String>) -> VortexResult<Self> {
        let (non_null, nullable) = (Nullability::NonNullable, Nullability::Nullable);
        let kind = match dtype {
            DType::Primitive(PType::U32, n) if *n == non_null => WireFieldKind::U32,
            DType::Primitive(PType::U64, n) if *n == non_null => WireFieldKind::U64,
            DType::Utf8(n) if *n == non_null => WireFieldKind::Utf8,
            DType::Bool(n) if *n == nullable => WireFieldKind::NullableBool,
            DType::Primitive(PType::I16, n) if *n == nullable => WireFieldKind::NullableI16,
            DType::Primitive(PType::I32, n) if *n == nullable => WireFieldKind::NullableI32,
            DType::Primitive(PType::I64, n) if *n == nullable => WireFieldKind::NullableI64,
            DType::Primitive(PType::F32, n) if *n == nullable => WireFieldKind::NullableF32,
            DType::Primitive(PType::F64, n) if *n == nullable => WireFieldKind::NullableF64,
            DType::Decimal(_, n) if *n == nullable => WireFieldKind::NullableDecimal,
            _ => vortex_bail!(
                "store component field {name} has a dtype outside the wire vocabulary: {dtype}"
            ),
        };
        let decimal = match dtype {
            DType::Decimal(decimal, _) => Some(decimal),
            _ => None,
        };
        Ok(Self {
            name: name.to_owned(),
            kind,
            precision: decimal.map(DecimalDType::precision),
            scale: decimal.map(DecimalDType::scale),
            rule: rule.cloned(),
        })
    }

    /// The column's dtype.
    fn dtype(&self) -> VortexResult<DType> {
        let (non_null, nullable) = (Nullability::NonNullable, Nullability::Nullable);
        Ok(match (self.kind, self.precision, self.scale) {
            (WireFieldKind::NullableDecimal, Some(precision), Some(scale)) => {
                DType::Decimal(DecimalDType::try_new(precision, scale)?, nullable)
            }
            (WireFieldKind::NullableDecimal, ..) => vortex_bail!(
                "store component field {} is a decimal without its precision and its scale",
                self.name
            ),
            (_, Some(_), _) | (_, _, Some(_)) => vortex_bail!(
                "store component field {} gives a precision or a scale, and is no decimal",
                self.name
            ),
            (WireFieldKind::U32, ..) => DType::Primitive(PType::U32, non_null),
            (WireFieldKind::U64, ..) => DType::Primitive(PType::U64, non_null),
            (WireFieldKind::Utf8, ..) => DType::Utf8(non_null),
            (WireFieldKind::NullableBool, ..) => DType::Bool(nullable),
            (WireFieldKind::NullableI16, ..) => DType::Primitive(PType::I16, nullable),
            (WireFieldKind::NullableI32, ..) => DType::Primitive(PType::I32, nullable),
            (WireFieldKind::NullableI64, ..) => DType::Primitive(PType::I64, nullable),
            (WireFieldKind::NullableF32, ..) => DType::Primitive(PType::F32, nullable),
            (WireFieldKind::NullableF64, ..) => DType::Primitive(PType::F64, nullable),
        })
    }
}

/// A descriptor as the root metadata spells it: its columns as `fields`,
/// each with its kind and, where it declares one, its rule.
#[derive(Serialize, Deserialize)]
struct WireDescriptor<'a> {
    name: Cow<'a, str>,
    role: StoreComponentRole,
    implementation: Cow<'a, str>,
    version: u32,
    required: bool,
    #[serde(default)]
    sorted: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    bracketed_iris: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    sections: Option<Cow<'a, WireTypeSections>>,
    fields: Vec<WireField>,
}

/// Descriptor of one auxiliary child, as persisted in the root metadata.
#[derive(Clone, Debug, Eq, PartialEq, Deserialize)]
#[serde(try_from = "WireDescriptor<'static>")]
pub(crate) struct StoreComponentDescriptor {
    pub(crate) name: String,
    pub(crate) role: StoreComponentRole,
    /// Implementation slug (e.g. `sorted-terms-fsst-v1`): how a reader that
    /// knows the component interprets its columns.
    pub(crate) implementation: String,
    pub(crate) version: u32,
    /// Readers must reject the file when they cannot interpret a required
    /// component; unknown optional components are skipped.
    pub(crate) required: bool,
    /// Whether the component's sort-key columns are *globally* sorted, not
    /// merely per chunk. Written `true` for every index child and the
    /// dictionary, which are sorted by definition: this version's readers
    /// search an index child whatever the flag says (a writer that leaves one
    /// out of order writes a wrong file), while the term resolvers of 0.14
    /// and earlier search one only when it is set (their located code runs
    /// never read it). Absent decodes as `false`.
    pub(crate) sorted: bool,
    /// Dictionary children only: whether every IRI term (every term starting
    /// with `<`) is spelled `<`, its text, `>`. Provenance like `sorted`,
    /// recorded by the writer from the terms it wrote: a reader may then
    /// decide a `STR()` prefix over the IRIs by the code range of `<` and the
    /// prefix instead of reading them. Absent means `false`, and a `false`
    /// is written absent.
    pub(crate) bracketed_iris: bool,
    /// Dictionary children only: the type section map, the sections of the
    /// child's terms in code order, each the terms of one class and one
    /// language tag or datatype ([`WireTypeSections`]). A reader finds a
    /// term's codes, a kind's and a type's by it, with no term read.
    pub(crate) sections: Option<WireTypeSections>,
    /// The column shape, written as `fields` in the kind vocabulary.
    pub(crate) dtype: DType,
    /// The rule the values of a column follow, by the column's name, for
    /// each column that declares one: written in the column's `fields`
    /// entry. A dictionary's value columns each declare the rule that reads
    /// their values off the terms' spellings, and a reader refuses one it
    /// does not know.
    pub(crate) rules: BTreeMap<String, String>,
}

impl StoreComponentDescriptor {
    pub(crate) fn validate(&self) -> VortexResult<()> {
        if self.name.is_empty() {
            vortex_bail!("store component name must not be empty");
        }
        if self.name == QUAD_SOURCE_NAME {
            vortex_bail!("{QUAD_SOURCE_NAME} is reserved for the transparent root child");
        }
        if self.implementation.is_empty() {
            vortex_bail!("store component implementation must not be empty");
        }
        if self.version == 0 {
            vortex_bail!("store component version must be positive");
        }
        self.wire_fields()?;
        Ok(())
    }

    /// The columns as their `fields` entries, each with its rule: of a
    /// non-nullable struct whose columns are of the vocabulary and differ in
    /// name, every rule that of one of them.
    fn wire_fields(&self) -> VortexResult<Vec<WireField>> {
        let DType::Struct(fields, Nullability::NonNullable) = &self.dtype else {
            vortex_bail!(
                "store component dtype must be a non-nullable struct, got {}",
                self.dtype
            );
        };
        let mut names = std::collections::BTreeSet::new();
        for name in fields.names().iter() {
            if !names.insert(name.as_ref()) {
                vortex_bail!("store component {} has two fields named {name}", self.name);
            }
        }
        for (field, rule) in &self.rules {
            if !names.contains(field.as_str()) {
                vortex_bail!(
                    "store component {} has a rule of {field}, no field of its",
                    self.name
                );
            }
            if rule.is_empty() {
                vortex_bail!("store component field {field} has an empty rule");
            }
        }
        (fields.names().iter().zip(fields.fields()))
            .map(|(name, dtype)| {
                WireField::new(name.as_ref(), &dtype, self.rules.get(name.as_ref()))
            })
            .collect()
    }
}

impl Serialize for StoreComponentDescriptor {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        WireDescriptor {
            name: Cow::Borrowed(&self.name),
            role: self.role,
            implementation: Cow::Borrowed(&self.implementation),
            version: self.version,
            required: self.required,
            sorted: self.sorted,
            bracketed_iris: self.bracketed_iris,
            sections: self.sections.as_ref().map(Cow::Borrowed),
            fields: self.wire_fields().map_err(serde::ser::Error::custom)?,
        }
        .serialize(serializer)
    }
}

impl TryFrom<WireDescriptor<'_>> for StoreComponentDescriptor {
    type Error = VortexError;

    fn try_from(wire: WireDescriptor<'_>) -> VortexResult<Self> {
        let names: Vec<Arc<str>> = (wire.fields.iter())
            .map(|field| field.name.as_str().into())
            .collect();
        let dtypes = (wire.fields.iter())
            .map(WireField::dtype)
            .collect::<VortexResult<Vec<_>>>()?;
        let mut rules = BTreeMap::new();
        for field in wire.fields {
            let Some(rule) = field.rule else { continue };
            if rule.is_empty() {
                vortex_bail!("store component field {} has an empty rule", field.name);
            }
            rules.insert(field.name, rule);
        }
        Ok(Self {
            name: wire.name.into_owned(),
            role: wire.role,
            implementation: wire.implementation.into_owned(),
            version: wire.version,
            required: wire.required,
            sorted: wire.sorted,
            bracketed_iris: wire.bracketed_iris,
            sections: wire.sections.map(Cow::into_owned),
            dtype: DType::Struct(
                StructFields::new(names.into(), dtypes),
                Nullability::NonNullable,
            ),
            rules,
        })
    }
}

/// Validate a component inventory: every descriptor
/// ([`StoreComponentDescriptor::validate`]) and name uniqueness across the
/// set. Run once on each side: by [`decode_store_metadata`] on read and
/// `RdfStoreWriteStrategy::with_components` on write.
pub(super) fn validate_components<'a>(
    components: impl IntoIterator<Item = &'a StoreComponentDescriptor>,
) -> VortexResult<()> {
    let mut names = std::collections::BTreeSet::new();
    for descriptor in components {
        descriptor.validate()?;
        if !names.insert(descriptor.name.as_str()) {
            vortex_bail!("duplicate store component name: {}", descriptor.name);
        }
    }
    Ok(())
}

#[derive(Serialize, Deserialize)]
struct WireMetadata {
    version: u32,
    /// Whether the quad rows are in *global* `(s, p, o, g)` order: the
    /// writer's provenance (a sorted builder or rebuild produced them). A
    /// reader materializing the quads may restore the sorted stamp only when
    /// this is set, and that stamp licenses binary search on every role of a
    /// bound prefix, not the subject alone; the file's own statistics do not
    /// record sortedness, and a false claim corrupts matches.
    #[serde(default)]
    quads_sorted: bool,
    components: Vec<StoreComponentDescriptor>,
}

pub(super) fn encode_store_metadata(
    quads_sorted: bool,
    components: &[StoreComponentDescriptor],
) -> VortexResult<Vec<u8>> {
    let wire = WireMetadata {
        version: STORE_METADATA_VERSION,
        quads_sorted,
        components: components.to_vec(),
    };
    serde_json::to_vec(&wire).map_err(|e| vortex_err!("{e}"))
}

pub(super) fn decode_store_metadata(
    bytes: &[u8],
) -> VortexResult<(bool, Vec<StoreComponentDescriptor>)> {
    if bytes.is_empty() {
        return Ok((false, Vec::new()));
    }
    let wire: WireMetadata = serde_json::from_slice(bytes).map_err(|e| vortex_err!("{e}"))?;
    vortex_ensure_eq!(
        wire.version,
        STORE_METADATA_VERSION,
        "unsupported vortex-rdf store metadata version"
    );
    validate_components(&wire.components)?;
    Ok((wire.quads_sorted, wire.components))
}
