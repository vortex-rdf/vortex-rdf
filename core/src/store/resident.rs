//! The compressed-resident form of a store's integer children:
//! [`with_compressed_int_children`] encodes a build's code and row-id columns
//! into encodings the probes read in place, [`with_searchable_int_children`]
//! keeps an adopted store's encodings wherever a probe binds them (less the
//! `vortex.shared` wrappers a dictionary layout puts its values behind), and
//! [`shared_code_primitive`] / [`cached_code_primitive`] hand back the
//! canonical code primitive a slice-bound read path needs (decoding into the
//! shared wrapper's cache, or only when an earlier read already did).

use crate::error::Result;
use crate::observe::observe;
use crate::session::VORTEX_SESSION;
use crate::store::array::{column_is_sorted, stamp_is_sorted};
use crate::store::schema;
use crate::store::schema::CODE_PTYPE;
use crate::zone_stats::quad_zones::{QuadZones, ZoneBuilder};

use vortex_array::arrays::StructArray;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::dtype::FieldName;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray, VortexSessionExecute};

/// Keep a base struct's integer children (the Dictionary layout's term codes,
/// TypedObject's kind column) in their encoding wherever an encoded-search
/// probe binds them, and decode the rest to canonical primitives once,
/// keeping each child's `IsSorted` stamp.
///
/// A kept child loses the `vortex.shared` wrappers in its tree
/// ([`without_shared`]): a file's dictionary layout puts its values behind
/// one, whose one-way cache would keep their decoded copy for the store's
/// lifetime, uncapped, once a Vortex read decoded them. Without it the store
/// keeps no decoded copy: a probe reads the values in place, and a Vortex
/// read decodes the whole values array again each time (a dictionary decodes
/// its values before taking them by its codes).
///
/// The match fast paths ([`search_sorted_bounds`]' probes, the typed residual
/// loops) bind canonical primitives and every encoding a probe resolves; any
/// other encoding (e.g. dictionary encoding) would pay the generic per-scalar
/// kernel on every match. String children keep their encoding: their
/// canonical `VarBinView` costs real memory, and the mask scan handles them at
/// selection cost. Serialization re-compresses every child, so the wire format
/// is unaffected. A nullable struct (never a base) passes through untouched.
///
/// [`search_sorted_bounds`]: crate::store::array::search_sorted_bounds
#[cfg(feature = "file-io")]
pub(crate) fn with_searchable_int_children(rows: ArrayRef) -> Result<ArrayRef> {
    use vortex_array::arrays::PrimitiveArray;

    map_struct_children(rows, |_, child, ctx| {
        if !child.dtype().is_int() || child.dtype().is_nullable() {
            return Ok(None);
        }
        if vortex_rdf_encoded_search::SortedProbe::resolve(child).is_some() {
            let Some(bare) = without_shared(child)? else {
                return Ok(None);
            };
            if column_is_sorted(child) {
                stamp_is_sorted(&bare);
            }
            return Ok(Some(bare));
        }
        let canonical = child.clone().execute::<PrimitiveArray>(ctx)?.into_array();
        if column_is_sorted(child) {
            stamp_is_sorted(&canonical);
        }
        Ok(Some(canonical))
    })
}

/// `array` with each `vortex.shared` wrapper in its tree replaced by the
/// wrapper's source: the same values, in the same encodings, with no one-way
/// cache left to fill. `None` when its tree holds none. Chunks sharing one
/// wrapper share its source.
#[cfg(feature = "file-io")]
fn without_shared(array: &ArrayRef) -> Result<Option<ArrayRef>> {
    use vortex_array::ArraySlots;
    use vortex_layout::arrays::shared::{Shared, SharedArraySlotsExt as _};

    if let Some(shared) = array.as_opt::<Shared>() {
        let source = shared.source();
        return Ok(Some(
            without_shared(source)?.unwrap_or_else(|| source.clone()),
        ));
    }
    let slots = array.slots();
    let mut bare: Option<ArraySlots> = None;
    for (k, slot) in slots.iter().enumerate() {
        if let Some(child) = slot
            && let Some(child) = without_shared(child)?
        {
            bare.get_or_insert_with(|| slots.iter().cloned().collect())[k] = Some(child);
        }
    }
    let Some(bare) = bare else {
        return Ok(None);
    };
    // SAFETY: a physical rewrite. Each replaced slot holds the values it held
    // before: a wrapper's source is the array whose values the wrapper
    // presents, so the slot's dtype, length and values, and the statistics
    // the parent keeps of them, are unchanged.
    Ok(Some(unsafe { array.clone().with_slots(bare) }?))
}

/// Compress a built struct's `u64` columns (the codes,
/// [`TermCode`](schema::TermCode), and the row ids, [`RowId`](schema::RowId))
/// into encodings an encoded-search probe resolves, in place of the canonical
/// primitives the builders emit, so the match fast paths keep binding them:
/// the construction half of the compressed-resident form
/// ([`with_searchable_int_children`] is the adoption half). The choice comes
/// from bounds the build already knows (Constant for one value, RunEnd for a
/// sorted column with few runs, BitPacked at the observed width); sortedness
/// stamps carry across, and other widths and nullable children pass through
/// untouched. A chunked column is compressed chunk by chunk
/// ([`compress_int_child`]).
///
/// `table` says which table `rows` is ([`CodeTable`]), and so what its code
/// columns keep. The pass that picks a code column's encoding reads all its
/// codes, and takes the zone map of each column the table zones on the way
/// ([`ZoneBuilder`]): they come back beside the struct ([`QuadZones`]),
/// `g`'s with its recorded graphs, counted in the same pass.
pub(crate) fn with_compressed_int_children(
    rows: ArrayRef,
    table: CodeTable,
) -> Result<(ArrayRef, QuadZones)> {
    use crate::store::schema::{GRAPH_SLOT, primary_slot};
    use vortex_array::arrays::Primitive;
    use vortex_layout::arrays::shared::Shared;

    let mut zones = QuadZones::default();
    let rows = map_struct_children(rows, |name, child, ctx| {
        let slot = primary_slot(name.as_ref()).filter(|&slot| table.zoned(slot));
        let mut zones_of = match slot {
            Some(GRAPH_SLOT) => ZoneBuilder::recording(),
            _ => ZoneBuilder::new(),
        };
        let sorted = column_is_sorted(child);
        let Some(mut encoded) = compress_int_child(child, sorted, &mut zones_of, ctx)? else {
            return Ok(None);
        };
        if let Some(slot) = slot
            && let Some(column) = zones_of.finish(child.len())?
        {
            zones.set(slot, column);
        }
        if table.shared() && !encoded.is::<Primitive>() {
            encoded = Shared::new(encoded).into_array();
        }
        if sorted {
            stamp_is_sorted(&encoded);
        }
        Ok(Some(encoded))
    })?;
    Ok((rows, zones))
}

/// Which table a build's struct is ([`with_compressed_int_children`]), and so
/// what its code columns keep.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CodeTable {
    /// The store's primary base. Each code column keeps its zone map, which
    /// a residual reads, its whole bounds first
    /// ([`ColumnZones::column_bounds`](crate::zone_stats::zone_map::ColumnZones::column_bounds));
    /// and each compressed column is wrapped in a `vortex.shared` wrapper:
    /// the match fast paths probe the compressed source through it, while
    /// the code-column payload path decodes the canonical primitive once into
    /// its cache (`shared_code_primitive`) and is zero-copy on every later
    /// call.
    Base,
    /// An index component's child. Only its graph column (`g`) keeps a zone
    /// map, with its recorded graphs, which a run bound to a graph checks
    /// inside the component
    /// ([`IndexComponent::graph_zones`](crate::store::indexes::components::IndexComponent::graph_zones));
    /// no column is wrapped, as no payload path reads them.
    Component,
}

impl CodeTable {
    /// Whether the column in slot `slot` of `(s, p, o, g)` keeps its zone map.
    fn zoned(self, slot: usize) -> bool {
        self == CodeTable::Base || slot == crate::store::schema::GRAPH_SLOT
    }

    /// Whether a compressed column is wrapped in `vortex.shared`.
    fn shared(self) -> bool {
        self == CodeTable::Base
    }
}

/// `rows` executed to a struct, each child replaced by the array `f` returns
/// for it or kept where `f` returns `None`; the executed struct itself when
/// `f` keeps every child. A nullable struct passes through untouched.
fn map_struct_children(
    rows: ArrayRef,
    mut f: impl FnMut(&FieldName, &ArrayRef, &mut ExecutionCtx) -> Result<Option<ArrayRef>>,
) -> Result<ArrayRef> {
    if rows.dtype().is_nullable() {
        return Ok(rows);
    }
    let mut ctx = VORTEX_SESSION.create_execution_ctx();
    let struct_arr = rows.execute::<StructArray>(&mut ctx)?;
    let names = struct_arr.names().clone();
    let mut children = Vec::with_capacity(names.len());
    let mut changed = false;
    for name in names.iter() {
        let child = struct_arr.unmasked_field_by_name(name.as_ref())?;
        match f(name, child, &mut ctx)? {
            Some(replacement) => {
                children.push(replacement);
                changed = true;
            }
            None => children.push(child.clone()),
        }
    }
    if !changed {
        return Ok(struct_arr.into_array());
    }
    let len = struct_arr.len();
    Ok(StructArray::try_new(names, children, len, Validity::NonNullable)?.into_array())
}

/// A base child as a canonical non-nullable code primitive
/// ([`TermCode`](schema::TermCode)), zero-copy where one exists: a canonical
/// column directly, a `vortex.shared` wrapper through its one-way cache (the
/// first call decodes the compressed source into it, every later call is a
/// refcount bump shared by all views over the base). `None` for any other
/// encoding (callers fall back to the gather pipeline). Filling the cache is
/// one pass over the whole column, so a caller that reads a few rows takes
/// [`cached_code_primitive`] instead.
pub(crate) fn shared_code_primitive(
    child: &ArrayRef,
) -> Option<vortex_array::arrays::PrimitiveArray> {
    use vortex_array::Canonical;
    use vortex_array::arrays::{Primitive, PrimitiveArray};
    use vortex_layout::arrays::shared::{Shared, SharedArrayExt as _};

    if let Some(prim) = canonical_code(child) {
        return Some(prim);
    }
    let shared = child.as_opt::<Shared>()?;
    let cached = shared
        .get_or_compute(|source| {
            observe!(SharedDecoded);
            use vortex_rdf_encoded_search::counters::{SHARED_DECODED, note};
            note(SHARED_DECODED, source.len());
            let mut ctx = VORTEX_SESSION.create_execution_ctx();
            source
                .clone()
                .execute::<PrimitiveArray>(&mut ctx)
                .map(Canonical::Primitive)
        })
        .ok()?;
    let prim = cached.try_downcast::<Primitive>().ok()?;
    (prim.ptype() == CODE_PTYPE).then_some(prim)
}

/// How an in-memory base's four code columns read, fixed when the base is
/// built ([`CodeAccess::of`]): what decides whether a served view's reads
/// gather the base at the view's row ids or read the serving index's own
/// columns.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CodeAccess {
    /// Each keeps its decode once made: a canonical column, or a
    /// `vortex.shared` wrapper, whose one-way cache holds its decoded
    /// source (a built store's). A gather at scattered row ids decodes
    /// nothing twice.
    Resident,
    /// Encoded (a store read off a file or adopted from bytes keeps its
    /// columns wire-encoded): every take decodes them again, so a gather at
    /// scattered ids is a whole-column decode per chunk. Also a base whose
    /// code columns are not where the schema puts them.
    Encoded,
}

impl CodeAccess {
    /// The access of `base`'s code columns, each found at its schema
    /// position and its name checked there (a base of another shape reads as
    /// encoded). Decodes nothing.
    pub(crate) fn of(base: &ArrayRef) -> Self {
        use vortex_array::arrays::Struct;
        use vortex_layout::arrays::shared::Shared;

        let Some(base) = base.as_opt::<Struct>() else {
            return CodeAccess::Encoded;
        };
        let names = base.names();
        let resident = schema::QuadColumn::ALL.iter().all(|column| {
            let k = column.index();
            names
                .iter()
                .nth(k)
                .is_some_and(|name| name.as_ref() == column.name())
                && base
                    .unmasked_field_opt(k)
                    .is_some_and(|child| child.is_canonical() || child.as_opt::<Shared>().is_some())
        });
        if resident {
            CodeAccess::Resident
        } else {
            CodeAccess::Encoded
        }
    }
}

/// The non-decoding half of [`shared_code_primitive`]: a base child's
/// canonical code primitive when one already exists (the column itself, or a
/// `vortex.shared` wrapper whose cache an earlier read filled). `None` when
/// producing one would decode the compressed source, so a caller reading a
/// handful of rows can take per-row point reads over a whole-column pass.
pub(crate) fn cached_code_primitive(
    child: &ArrayRef,
) -> Option<vortex_array::arrays::PrimitiveArray> {
    use vortex_layout::arrays::shared::{Shared, SharedArrayExt as _};

    if let Some(prim) = canonical_code(child) {
        return Some(prim);
    }
    let shared = child.as_opt::<Shared>()?;
    canonical_code(shared.current_array_ref())
}

/// A non-nullable canonical code primitive ([`TermCode`](schema::TermCode)),
/// or `None` for anything else: the shape both `*_code_primitive` accessors
/// hand back.
fn canonical_code(arr: &ArrayRef) -> Option<vortex_array::arrays::PrimitiveArray> {
    use vortex_array::arrays::Primitive;

    if !arr.dtype().is_unsigned_int() || arr.dtype().is_nullable() {
        return None;
    }
    let prim = arr.clone().try_downcast::<Primitive>().ok()?;
    (prim.ptype() == CODE_PTYPE).then_some(prim)
}

/// One child column's compressed form, or `None` for a column left alone
/// (not a `u64` code or row-id column, nullable, or already not a canonical
/// primitive). A chunked column (any build past `DEFAULT_CHUNK_ROWS` rows) is
/// compressed chunk by chunk and reassembled; a chunk of a globally sorted
/// column is itself sorted, so the RunEnd choice stays valid per chunk.
/// `zones` sees the codes of every chunk compressed, in row order.
fn compress_int_child(
    child: &ArrayRef,
    sorted: bool,
    zones: &mut ZoneBuilder,
    ctx: &mut vortex_array::ExecutionCtx,
) -> Result<Option<ArrayRef>> {
    use vortex_array::arrays::chunked::ChunkedArrayExt as _;
    use vortex_array::arrays::{Chunked, ChunkedArray, Primitive};

    if child.dtype().is_nullable() || !child.dtype().is_unsigned_int() {
        return Ok(None);
    }
    if let Some(chunked) = child.as_opt::<Chunked>() {
        let mut out = Vec::with_capacity(chunked.nchunks());
        let mut compressed_any = false;
        for chunk in chunked.chunks() {
            match compress_int_child(&chunk, sorted, zones, ctx)? {
                Some(encoded) => {
                    if sorted {
                        stamp_is_sorted(&encoded);
                    }
                    out.push(encoded);
                    compressed_any = true;
                }
                None => out.push(chunk),
            }
        }
        if !compressed_any {
            return Ok(None);
        }
        return Ok(Some(
            ChunkedArray::try_new(out, child.dtype().clone())?.into_array(),
        ));
    }
    let Ok(prim) = child.clone().try_downcast::<Primitive>() else {
        return Ok(None);
    };
    // Neither a code nor a row id; both are u64 wide.
    if prim.ptype() != CODE_PTYPE && prim.ptype() != schema::ROW_ID_PTYPE {
        return Ok(None);
    }
    Ok(Some(compress_int_column(
        &prim,
        prim.as_slice::<u64>(),
        sorted,
        zones,
        ctx,
    )?))
}

/// One column's encoding choice; see [`with_compressed_int_children`].
/// `values` is `prim`'s slice; `zones` folds them in zone by zone (their
/// bounds, and a graph column's values), in the pass that takes the column's
/// own bounds.
fn compress_int_column(
    prim: &vortex_array::arrays::PrimitiveArray,
    values: &[u64],
    sorted: bool,
    zones: &mut ZoneBuilder,
    ctx: &mut vortex_array::ExecutionCtx,
) -> Result<ArrayRef> {
    use vortex::encodings::fastlanes::BitPacked;
    use vortex::encodings::runend::RunEnd;
    use vortex_array::arrays::ConstantArray;

    if values.is_empty() {
        return Ok(prim.clone().into_array());
    }
    let (mut min, mut max) = (u64::MAX, u64::MIN);
    let mut runs = 1usize;
    let mut prev = values[0];
    let mut rest = values;
    while !rest.is_empty() {
        // Up to the end of the zone being filled.
        let (part, next) = rest.split_at(zones.room().min(rest.len()));
        let (mut lo, mut hi) = (u64::MAX, u64::MIN);
        for &v in part {
            if v > hi {
                hi = v;
            }
            if v < lo {
                lo = v;
            }
            if v != prev {
                runs += 1;
                prev = v;
            }
        }
        zones.push(part, lo, hi);
        min = min.min(lo);
        max = max.max(hi);
        rest = next;
    }
    if min == max {
        return Ok(ConstantArray::new(min, values.len()).into_array());
    }
    if sorted && runs * 4 <= values.len() {
        let re = RunEnd::encode(prim.clone().into_array(), ctx)?;
        return Ok(re.into_array());
    }
    // At most 64, so the narrowing to u8 is exact.
    let bit_width = (u64::BITS - max.leading_zeros()).max(1) as u8;
    if u32::from(bit_width) >= u64::BITS {
        return Ok(prim.clone().into_array());
    }
    let packed = BitPacked::encode(&prim.clone().into_array(), bit_width, ctx)?;
    Ok(packed.into_array())
}

#[cfg(all(test, feature = "file-io"))]
mod tests {
    use super::*;
    use vortex_array::arrays::{ChunkedArray, Dict, DictArray, PrimitiveArray};
    use vortex_layout::arrays::shared::Shared;

    /// Whether `array`'s tree holds a node `is` picks.
    fn holds(array: &ArrayRef, is: &dyn Fn(&ArrayRef) -> bool) -> bool {
        is(array) || array.slots().iter().flatten().any(|child| holds(child, is))
    }

    /// A store read off a file into memory holds a dictionary-encoded code
    /// column as the dictionary layout's reader returns it: its values behind
    /// a `vortex.shared` wrapper, one its chunks share, whose one-way cache
    /// would keep their decoded copy for the store's lifetime once a Vortex
    /// read decoded them. Loading drops the wrapper: the column stays
    /// dictionary-encoded for the probes and holds the same values, with no
    /// cache left to keep a decoded copy.
    #[test]
    fn loading_drops_the_dictionary_values_wrapper() {
        let mut ctx = VORTEX_SESSION.create_execution_ctx();
        let plain: Vec<u64> = (0..1_000).map(|k| 10 + 3 * k).collect();
        let packed = vortex::encodings::fastlanes::bitpack_compress::bitpack_encode(
            &PrimitiveArray::from_iter(plain.iter().copied()),
            12,
            None,
            &mut ctx,
        )
        .unwrap()
        .into_array();
        let values = Shared::new(packed).into_array();
        let dict = |codes: Vec<u16>| {
            DictArray::try_new(
                PrimitiveArray::from_iter(codes).into_array(),
                values.clone(),
            )
            .unwrap()
            .into_array()
        };
        let codes: Vec<u16> = (0..4_096u16).map(|i| (i * 7) % 1_000).collect();
        let want: Vec<u64> = codes.iter().map(|&c| plain[c as usize]).collect();
        let (low, high) = codes.split_at(2_048);
        let chunked = ChunkedArray::try_new(
            [dict(low.to_vec()), dict(high.to_vec())],
            values.dtype().clone(),
        )
        .unwrap()
        .into_array();
        for (tag, column) in [("one array", dict(codes.clone())), ("chunked", chunked)] {
            let rows = StructArray::try_new(
                ["o"].into(),
                vec![column],
                want.len(),
                Validity::NonNullable,
            )
            .unwrap()
            .into_array();
            let loaded = with_searchable_int_children(rows)
                .unwrap()
                .execute::<StructArray>(&mut ctx)
                .unwrap();
            let o = loaded.unmasked_field_by_name("o").unwrap().clone();
            assert!(
                !holds(&o, &|a| a.is::<Shared>()),
                "{tag}: no shared wrapper is left"
            );
            assert!(
                holds(&o, &|a| a.is::<Dict>()),
                "{tag}: still dictionary-encoded"
            );
            assert!(
                vortex_rdf_encoded_search::SortedProbe::resolve(&o).is_some(),
                "{tag}: a probe binds it"
            );
            let read = o.execute::<PrimitiveArray>(&mut ctx).unwrap();
            assert_eq!(read.as_slice::<u64>(), want, "{tag}: the same values");
        }
    }
}
