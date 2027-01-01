//! The index-agnostic *serving* path: reading a resolved view's quads out of
//! the answering index's own columns instead of gathering the primary
//! columns by scattered row id. An index builds a serve plan during
//! resolution and the store executes it without knowing which index produced
//! it. A permutation index (whole quads in another order,
//! `IndexType::SecondaryByCopy`) can serve; a back-reference index
//! (`(value, row id)` pairs, `IndexType::SecondaryByReference`) cannot.
//!
//! The plans are typed by backend, as only the acquisition of the matched
//! columns differs: [`InMemoryServePlan`] slices the matched run of an
//! in-memory component, and [`FileServePlan`] (in `file.rs`, its scans in
//! `file/scan.rs`) reads the index child, its located run through the child's
//! probes or by row range, else under a pushed-down term-equality filter.
//! Each backend's base (`MemoryBase`, `FileBase`) carries only its own plan
//! type. Both plans decode through [`ServeDecode`] and choose between point
//! reads and one Vortex read as [`RowsRead`] decides, but for the codes of a
//! file's located run, which the probes read whatever its length.
//!
//! A plan reproduces exactly the view's rows: the run the resolution's row
//! ids name, or the part of it a window, keep, partition or chained match
//! narrowed it to, so an operation that cannot honor it (materialization in
//! base order) reads through the ids instead. A match keeps the plan only
//! while its resolution is the view's sole restriction; the narrowings of a
//! served view keep it, narrowed, but a set of subjects a keep locates in
//! the base, which drops it (see `MemoryBase`, `FileBase`). A plan is
//! what lets the resolution defer the ids (`LazyRowIds`): reads through the
//! plan never touch them.
//!
//! What a served view covers of its index ([`ServedSpan`], [`ServedRows`])
//! lives in [`span`], and how a read takes it ([`RowsRead`], [`PointRead`])
//! in [`read`].

use vortex_array::arrays::PrimitiveArray;
use vortex_array::arrays::struct_::StructArray;
use vortex_array::arrays::struct_::StructArrayExt as _;
use vortex_array::dtype::FieldNames;
use vortex_array::scalar::Scalar;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, IntoArray, VortexSessionExecute};
use vortex_buffer::Buffer;

use crate::error::Result;
use crate::observe::observe;
use crate::session::VORTEX_SESSION;
use crate::store::SortOrder;
use crate::store::array::unsigned_value;
use crate::store::layouts::{ChunkDecode, ResolvedLayout};
use crate::store::scan::gather::point_rows_at;
use crate::store::schema::{PRIMARY_COLUMNS, QuadColumn, TermCode};

#[cfg(feature = "file-io")]
mod file;
mod memory;
mod pass;
mod read;
mod span;
mod zones;

#[cfg(feature = "file-io")]
pub(crate) use file::{FileServePlan, PlanRead};
pub(crate) use memory::InMemoryServePlan;
#[cfg(test)]
pub(crate) use read::whole_runs;
pub(crate) use read::{PointRead, RowsRead, positions_of};
pub(crate) use span::{ServedRows, ServedSpan, SpanRows, kept_buffer};

/// The decode both serve plans share. A serving child holds the whole quad
/// under the primary column names ([`PRIMARY_COLUMNS`]) beside the primary
/// row id ([`COL_RID`](super::COL_RID)), which names the base row each of
/// its rows mirrors. A serve read takes the four quad columns only: the row
/// id is read where a view needs its base row ids (a keep or partition that
/// lists its rows, a chained match).
#[derive(Clone)]
pub(crate) struct ServeDecode {
    /// The layout the projected source columns decode through (an index that
    /// stores whole terms decodes them as strings, or dictionary codes under
    /// the Dictionary layout).
    pub(super) decode_layout: ResolvedLayout,
    /// The order the plan's reads follow, which the copy that chose the run
    /// knows: `(p, o, s, g)` for an `index:posg` run whose terms leave the
    /// object unbound (`?p??`, `?p?g`); else base order, `(s, p, o, g)`, which
    /// every other served run's order reduces to (its bound columns lead the
    /// copy's sort).
    pub(super) order: SortOrder,
    /// The copy's sort keys, in key order: `(p, o, s, g)` for `index:posg`,
    /// `(o, s, p, g)` for `index:ospg`. With the codes a view's terms pin
    /// ([`ServedKeys`]), what tells a keep of the view which column its run
    /// is sorted by.
    pub(super) keys: [QuadColumn; 4],
}

impl ServeDecode {
    /// Whether the decode reads codes off the index (the Dictionary layout's
    /// copies hold codes; the string layouts', terms).
    pub(crate) fn decodes_codes(&self) -> bool {
        matches!(self.decode_layout, ResolvedLayout::Dictionary(_))
    }

    /// Decode the `(s, p, o, g)` rows out of a chunk of the plan's projected
    /// index columns.
    pub(crate) fn decode_columns<T: ChunkDecode>(&self, chunk: &ArrayRef) -> Vec<Result<T>> {
        match self.chunk_rows(chunk) {
            Ok(rows) => T::decode(&self.decode_layout, &rows),
            Err(e) => vec![Err(e)],
        }
    }

    /// [`decode_columns`](Self::decode_columns) through the layout's async
    /// decode, for a file-backed dictionary: each chunk's codes are resolved
    /// by reading the dictionary windows that hold them.
    #[cfg(feature = "file-io")]
    pub(crate) async fn decode_columns_async<T: ChunkDecode>(
        &self,
        chunk: &ArrayRef,
    ) -> Vec<Result<T>> {
        match self.chunk_rows(chunk) {
            Ok(rows) => T::decode_async(&self.decode_layout, &rows).await,
            Err(e) => vec![Err(e)],
        }
    }

    /// The rows of the `(s, p, o, g)` code buffers read off the plan's run,
    /// decoded through the Dictionary decode layout
    /// ([`decodes_codes`](Self::decodes_codes)) with no row struct built
    /// around them.
    pub(crate) fn decode_codes<T: ChunkDecode>(
        &self,
        codes: &[Buffer<TermCode>; 4],
    ) -> Vec<Result<T>> {
        T::decode_codes(&self.decode_layout, codes)
    }

    /// [`decode_codes`](Self::decode_codes) through the layout's async
    /// decode, for a file-backed dictionary.
    #[cfg(feature = "file-io")]
    pub(crate) async fn decode_codes_async<T: ChunkDecode>(
        &self,
        codes: &[Buffer<TermCode>; 4],
    ) -> Vec<Result<T>> {
        T::decode_codes_async(&self.decode_layout, codes).await
    }

    /// A chunk's rows as the code columns `columns`, in their order: the
    /// code-payload counterpart of [`decode_columns`](Self::decode_columns)
    /// for a Dictionary decode layout, whose columns hold codes. Only the
    /// columns asked are read ([`read_rows`]), so a small chunk's point read
    /// reads them alone, and each is decoded once, however often it is asked.
    pub(crate) fn chunk_codes(
        &self,
        chunk: &ArrayRef,
        columns: &[QuadColumn],
    ) -> Result<Vec<Buffer<TermCode>>> {
        let mut ctx = VORTEX_SESSION.create_execution_ctx();
        let asked: FieldNames = (QuadColumn::ALL.iter())
            .filter(|column| columns.contains(column))
            .map(|column| column.name())
            .collect();
        let rows = chunk.clone().execute::<StructArray>(&mut ctx)?;
        let rows = read_rows(rows, &asked)?.execute::<StructArray>(&mut ctx)?;
        let mut decoded: [Option<Buffer<TermCode>>; 4] = Default::default();
        columns
            .iter()
            .map(|&column| {
                if let Some(codes) = &decoded[column.index()] {
                    return Ok(codes.clone());
                }
                let codes = crate::store::array::field_as::<PrimitiveArray>(
                    &rows,
                    column.name(),
                    &mut ctx,
                )?
                .into_buffer::<TermCode>();
                decoded[column.index()] = Some(codes.clone());
                Ok(codes)
            })
            .collect()
    }

    /// A chunk's rows as four code columns, `(s, p, o, g)`
    /// ([`chunk_codes`](Self::chunk_codes)).
    pub(crate) fn chunk_code_columns(&self, chunk: &ArrayRef) -> Result<[Buffer<TermCode>; 4]> {
        Ok(all_four(self.chunk_codes(chunk, &QuadColumn::ALL)?))
    }

    /// A chunk's rows as the struct a serve read decodes. Every plan reads
    /// the four quad columns under the primary names ([`PRIMARY_COLUMNS`]),
    /// which each decode takes by name, so the chunk's struct is decoded as
    /// read, every column of it ([`read_rows`]).
    pub(crate) fn chunk_rows(&self, chunk: &ArrayRef) -> Result<ArrayRef> {
        let mut ctx = VORTEX_SESSION.create_execution_ctx();
        let rows = chunk.clone().execute::<StructArray>(&mut ctx)?;
        let names = rows.names().clone();
        read_rows(rows, &names)
    }
}

/// A chunk's struct `rows` as a decode reads its `names` columns: a small
/// chunk read point by point into a canonical struct of those columns alone
/// ([`point_rows_at`], within
/// [`SCATTERED_POINT_READ_MAX_ROWS`](crate::store::view::selection::SCATTERED_POINT_READ_MAX_ROWS)
/// rows, as [`gather_by_point_reads`] reads), a wider one as it is, each
/// column decoded where a decode takes it.
///
/// [`gather_by_point_reads`]: crate::store::scan::gather::gather_by_point_reads
fn read_rows(rows: StructArray, names: &FieldNames) -> Result<ArrayRef> {
    observe!(ServedColumnsRead(
        names.iter().map(|name| name.to_string()).collect()
    ));
    let len = rows.len();
    let rows = rows.into_array();
    if len as u64 <= crate::store::view::selection::SCATTERED_POINT_READ_MAX_ROWS {
        let positions: Vec<usize> = (0..len).collect();
        if let Some(read) = point_rows_at(&rows, names, &positions, None)? {
            return Ok(read);
        }
    }
    Ok(rows)
}

/// The code columns a read of [`QuadColumn::ALL`] takes, in its order, as
/// the four `(s, p, o, g)` columns.
pub(crate) fn all_four(columns: Vec<Buffer<TermCode>>) -> [Buffer<TermCode>; 4] {
    columns
        .try_into()
        .unwrap_or_else(|columns: Vec<_>| unreachable!("{} columns read for four", columns.len()))
}

/// Four `(s, p, o, g)` code columns as a primary-named canonical struct: a
/// served view's row chunk read off its index component.
pub(crate) fn primary_struct(columns: [Buffer<TermCode>; 4]) -> Result<ArrayRef> {
    let len = columns[0].len();
    Ok(StructArray::try_new(
        FieldNames::from(PRIMARY_COLUMNS),
        Vec::from(columns.map(IntoArray::into_array)),
        len,
        Validity::NonNullable,
    )?
    .into_array())
}

/// A served view's sort keys: its copy's key order ([`ServeDecode::keys`])
/// beside the code each column holds over every row of the view where the
/// view's terms pin it. The view's run is the run of its pinned leading keys,
/// so its rows are sorted by the keys after them, in order
/// ([`free`](Self::free)): what lets a keep of the view search its run rather
/// than test each row.
#[derive(Clone, Copy, Debug)]
pub(crate) struct ServedKeys {
    order: [QuadColumn; 4],
    /// Each column's pinned code, by its `(s, p, o, g)` position.
    pinned: [Option<TermCode>; 4],
}

impl ServedKeys {
    /// The keys of a view sorted by `order` whose rows hold the term
    /// equalities `terms`, each a column beside its native probe value: a
    /// code under the Dictionary layout, which pins its column; a term under
    /// the string layouts, which pins none.
    pub(crate) fn new(order: [QuadColumn; 4], terms: &[(&str, Scalar)]) -> Self {
        let mut pinned = [None; 4];
        for (column, value) in terms {
            if let Some((column, code)) = QuadColumn::from_name(column).zip(unsigned_value(value)) {
                pinned[column.index()] = Some(code);
            }
        }
        Self { order, pinned }
    }

    /// The code every row of the view holds in `column`, where the view's
    /// terms pin it.
    pub(crate) fn pinned(&self, column: QuadColumn) -> Option<TermCode> {
        self.pinned[column.index()]
    }

    /// Each column's pinned code, by its `(s, p, o, g)` position.
    pub(crate) fn pins(&self) -> [Option<TermCode>; 4] {
        self.pinned
    }

    /// The columns of `columns` a read of the view's rows takes off the
    /// copy: those the view's terms do not pin, each once, in `(s, p, o,
    /// g)` order. The read fills the pinned ones with their codes
    /// ([`fill_pinned`](Self::fill_pinned)).
    pub(crate) fn unpinned(&self, columns: &[QuadColumn]) -> Vec<QuadColumn> {
        QuadColumn::ALL
            .into_iter()
            .filter(|column| self.pinned(*column).is_none() && columns.contains(column))
            .collect()
    }

    /// The code columns `columns` of `len` rows of the view, in their
    /// order: each the view's terms pin filled with its code, every row of
    /// the view holding it, and each other one the codes `read` holds for
    /// it, read off the copy (the [`unpinned`](Self::unpinned) columns'
    /// values read point by point, or codes decoded off a chunk, in that
    /// order).
    pub(crate) fn fill_pinned(
        &self,
        columns: &[QuadColumn],
        read: Vec<impl Into<Buffer<TermCode>>>,
        len: usize,
    ) -> Vec<Buffer<TermCode>> {
        let unpinned = self.unpinned(columns);
        debug_assert_eq!(read.len(), unpinned.len(), "one read a free column");
        let mut read_columns: [Option<Buffer<TermCode>>; 4] = Default::default();
        for (column, codes) in unpinned.into_iter().zip(read) {
            read_columns[column.index()] = Some(codes.into());
        }
        columns
            .iter()
            .map(|&column| match self.pinned(column) {
                Some(code) => Buffer::from(vec![code; len]),
                None => read_columns[column.index()]
                    .clone()
                    .expect("every unpinned column asked was read"),
            })
            .collect()
    }

    /// The sort keys after the leading ones the view's terms pin, in key
    /// order: the view's rows lie in the run of the pinned keys, which the
    /// copy sorts by these. A pinned key after an unpinned one (a bound
    /// graph, the last key of both copies) is among them.
    pub(crate) fn free(&self) -> &[QuadColumn] {
        let pinned = self
            .order
            .iter()
            .take_while(|column| self.pinned(**column).is_some())
            .count();
        &self.order[pinned..]
    }

    /// What `column` is to the view's rows ([`KeyRole`]): pinned to one
    /// code, the first [`free`](Self::free) key their run is sorted by, or a
    /// free key behind it.
    pub(crate) fn role(&self, column: QuadColumn) -> KeyRole {
        if let Some(code) = self.pinned(column) {
            KeyRole::Pinned(code)
        } else if self.free().first() == Some(&column) {
            KeyRole::Sorted
        } else {
            KeyRole::Behind
        }
    }
}

/// What a column is to a served view's rows ([`ServedKeys::role`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum KeyRole {
    /// The view's terms pin it: every row holds this code.
    Pinned(TermCode),
    /// The view's run is sorted by it: the first key its terms leave free.
    Sorted,
    /// A free key behind the one the run is sorted by, in no order over it.
    Behind,
}
