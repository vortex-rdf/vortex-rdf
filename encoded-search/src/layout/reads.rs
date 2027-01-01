//! [`ColumnChunks`]' point reads: values at rows, takes and counts, and the
//! searches and reads of a [`LeafRows`] window inside one leaf.

use std::ops::Range;
use std::sync::Arc;

use vortex_array::arrays::PrimitiveArray;
use vortex_array::{ArrayRef, IntoArray, VortexSessionExecute};
use vortex_error::{VortexExpect as _, VortexResult};
use vortex_layout::segments::SegmentSource;
use vortex_session::VortexSession;

use super::{ChunkLeaf, ColumnChunks, LeafRows};
use crate::runs::RunRead;
use crate::{OwnedSortedProbe, RunReads, SortedProbe};

impl ColumnChunks {
    /// The row past the end of the chunk leaf holding `row`, from the layout
    /// alone: walking a run leaf by leaf, each piece is one [`Self::leaf_rows`].
    ///
    /// # Panics
    /// Panics if `row >= self.row_count()`.
    pub fn leaf_end(&self, row: u64) -> u64 {
        assert!(row < self.row_count, "row {row} out of bounds");
        self.chunks[self.leaf_holding(row)].end()
    }

    /// The rows `rows` (absolute, non-empty) as a [`LeafRows`] of the one
    /// chunk leaf holding them all, whose probe is fetched once: searches and
    /// reads inside a located run then touch that leaf only, where each
    /// [`Self::bounds_in`] step or [`Self::value_at`] finds its chunk again.
    /// `Ok(None)` when the rows span leaves or the leaf's encoding declines.
    ///
    /// # Panics
    /// Panics if `rows` is empty or ends past `self.row_count()`.
    pub async fn leaf_rows(
        &self,
        rows: Range<u64>,
        source: &Arc<dyn SegmentSource>,
        session: &VortexSession,
    ) -> VortexResult<Option<LeafRows<'_>>> {
        assert!(
            rows.start < rows.end && rows.end <= self.row_count,
            "rows {rows:?} out of bounds"
        );
        let idx = self.leaf_holding(rows.start);
        let leaf = &self.chunks[idx];
        if rows.end > leaf.end() {
            return Ok(None);
        }
        let Some(probe) = self.chunk_probe(idx, source, session).await? else {
            return Ok(None);
        };
        let local = |row: u64| (row - leaf.row_offset) as usize;
        Ok(Some(LeafRows {
            probe: probe.probe(),
            row_offset: leaf.row_offset,
            window: local(rows.start)..local(rows.end),
        }))
    }

    /// Exact value at global `row`, fetching (and caching) only the chunk
    /// that holds it. Needs no sort order. `Ok(None)` when that chunk's
    /// encoding declines the probe.
    ///
    /// # Panics
    /// Panics if `row >= self.row_count()`.
    pub async fn value_at(
        &self,
        row: u64,
        source: &Arc<dyn SegmentSource>,
        session: &VortexSession,
    ) -> VortexResult<Option<u64>> {
        assert!(row < self.row_count, "row {row} out of bounds");
        let idx = self.leaf_holding(row).min(self.chunks.len() - 1);
        let Some(probe) = self.chunk_probe(idx, source, session).await? else {
            return Ok(None);
        };
        // The local row is below the leaf's row count, which its fetch
        // checked fits a `usize`.
        Ok(Some(
            probe
                .probe()
                .value_at((row - self.chunks[idx].row_offset) as usize),
        ))
    }

    /// Exact values at global `rows`, in their order: each chunk leaf holding
    /// some of them fetched (and cached) once for the rows that follow one
    /// another in it, and those rows read through the leaf's probe as
    /// [`SortedProbe::read_at`] reads them. Needs no sort order. `Ok(None)`
    /// when a leaf the rows reach declines the probe.
    ///
    /// # Panics
    /// Panics if a row is `>= self.row_count()`.
    pub async fn values_at(
        &self,
        rows: &[u64],
        source: &Arc<dyn SegmentSource>,
        session: &VortexSession,
    ) -> VortexResult<Option<Vec<u64>>> {
        let mut values = vec![0; rows.len()];
        let mut i = 0;
        while i < rows.len() {
            assert!(rows[i] < self.row_count, "row {} out of bounds", rows[i]);
            let idx = self.leaf_holding(rows[i]);
            let leaf = &self.chunks[idx];
            let in_leaf = |row: u64| leaf.row_offset <= row && row < leaf.end();
            let end = i + rows[i..].iter().take_while(|&&row| in_leaf(row)).count();
            let Some(probe) = self.chunk_probe(idx, source, session).await? else {
                return Ok(None);
            };
            read_leaf_rows(
                probe.probe(),
                leaf.row_offset,
                &rows[i..end],
                &mut values[i..end],
            );
            i = end;
        }
        Ok(Some(values))
    }

    /// Exact values at the rows of `runs`, in order, as `runs` plans them
    /// ([`RunReads`]): a run read whole, a leaf's piece of it at a time, and
    /// a stretch of short runs at its listed rows, a leaf's share of them at
    /// a time in one batched read, each through the probe of the chunk leaf
    /// holding them, fetched (and cached) once. Needs no sort order.
    /// `Ok(None)` when a leaf the runs reach declines the probe.
    ///
    /// # Panics
    /// Panics if a run ends past `self.row_count()`.
    pub async fn values_in(
        &self,
        runs: &RunReads,
        source: &Arc<dyn SegmentSource>,
        session: &VortexSession,
    ) -> VortexResult<Option<Vec<u64>>> {
        let end = runs.end() as u64;
        assert!(end <= self.row_count, "runs to row {end} out of bounds");
        let mut values = Vec::with_capacity(runs.len());
        // A stretch's rows inside one leaf, in the leaf's own rows: below its
        // row count, which its fetch checked fits a `usize`.
        let mut local = Vec::new();
        // The leaf the last read reached and its probe, where the next read
        // most often starts: runs a search found lie several to a leaf.
        let mut last = None;
        // The output grows a read at a time: a run's piece appended as the
        // leaf's probe reads it (`SortedProbe::extend_into`), and a
        // stretch's rows zeroed just before their read.
        for read in runs.reads() {
            match read {
                RunRead::Whole(run) => {
                    let (mut from, end) = (run.start as u64, run.end as u64);
                    while from < end {
                        let Some((leaf, probe)) =
                            self.leaf_probe(from, &mut last, source, session).await?
                        else {
                            return Ok(None);
                        };
                        let to = end.min(leaf.end());
                        let first = (from - leaf.row_offset) as usize;
                        probe
                            .probe()
                            .extend_into(first, (to - from) as usize, &mut values);
                        from = to;
                    }
                }
                RunRead::Listed(mut rows) => {
                    // Room for the stretch, the most a leaf's share of it
                    // holds: grown share by share, the rows would be copied
                    // over each time they doubled.
                    local.clear();
                    local.reserve(rows.len());
                    while let Some(&first) = rows.first() {
                        let Some((leaf, probe)) = self
                            .leaf_probe(first as u64, &mut last, source, session)
                            .await?
                        else {
                            return Ok(None);
                        };
                        let in_leaf = |row: u64| leaf.row_offset <= row && row < leaf.end();
                        let held = rows.iter().take_while(|&&row| in_leaf(row as u64)).count();
                        let (here, rest) = rows.split_at(held);
                        local.clear();
                        local.extend(
                            here.iter()
                                .map(|&row| (row as u64 - leaf.row_offset) as usize),
                        );
                        let at = values.len();
                        values.resize(at + held, 0);
                        probe.probe().read_at(&local, &mut values[at..]);
                        rows = rest;
                    }
                }
            }
        }
        debug_assert_eq!(values.len(), runs.len(), "a value a row");
        Ok(Some(values))
    }

    /// The chunk leaf holding `row` (below the row count) and its probe:
    /// `last`'s where it holds the row, else the leaf found and its probe
    /// fetched (and cached) through `source`, kept in `last` for the next
    /// read. `Ok(None)` when the leaf declines the probe.
    async fn leaf_probe<'a>(
        &'a self,
        row: u64,
        last: &mut Option<(&'a ChunkLeaf, &'a OwnedSortedProbe)>,
        source: &Arc<dyn SegmentSource>,
        session: &VortexSession,
    ) -> VortexResult<Option<(&'a ChunkLeaf, &'a OwnedSortedProbe)>> {
        if let Some((leaf, _)) = *last
            && leaf.row_offset <= row
            && row < leaf.end()
        {
            return Ok(*last);
        }
        let idx = self.leaf_holding(row);
        let Some(probe) = self.chunk_probe(idx, source, session).await? else {
            return Ok(None);
        };
        *last = Some((&self.chunks[idx], probe));
        Ok(*last)
    }

    /// The values at `rows` (ascending), as one array of the column's dtype:
    /// each leaf holding some of them takes them from its array in the wire
    /// encoding (the take kernels decode only what they touch), and only
    /// those leaves are fetched and cached. A leaf whose encoding declines
    /// the probe is taken from all the same.
    ///
    /// Rows inside one leaf come back as the leaf's take, still to decode.
    /// Rows spanning leaves come back as one part per leaf, each decoded
    /// already: decoding a chunk of takes appends every part to one builder,
    /// which decodes the whole leaf behind a part before it gathers the
    /// part's rows, where a part decoded on its own decodes only its rows.
    ///
    /// # Panics
    /// Panics if a row is `>= self.row_count()`.
    pub async fn take(
        &self,
        rows: &[u64],
        source: &Arc<dyn SegmentSource>,
        session: &VortexSession,
    ) -> VortexResult<ArrayRef> {
        use vortex_array::Canonical;
        use vortex_array::arrays::{ChunkedArray, PrimitiveArray};

        let mut parts = Vec::new();
        let mut rest = rows;
        let mut idx = 0;
        while let Some(&first) = rest.first() {
            assert!(first < self.row_count, "row {first} out of bounds");
            idx += self.chunks[idx..].partition_point(|c| c.end() <= first);
            let leaf = &self.chunks[idx];
            let inside = rest.partition_point(|&row| row < leaf.end());
            let array = self.chunk_leaf(idx, source, session).await?.array();
            let offsets =
                PrimitiveArray::from_iter(rest[..inside].iter().map(|&row| row - leaf.row_offset));
            parts.push(array.take(offsets.into_array())?);
            rest = &rest[inside..];
        }
        if parts.len() == 1 {
            return Ok(parts.pop().vortex_expect("one part"));
        }
        let mut ctx = session.create_execution_ctx();
        let parts = parts
            .into_iter()
            .map(|part| Ok(part.execute::<Canonical>(&mut ctx)?.into_array()))
            .collect::<VortexResult<Vec<_>>>()?;
        Ok(ChunkedArray::try_new(parts, self.dtype.clone())?.into_array())
    }

    /// The values at `rows` (absolute, not none, all inside one leaf) as a
    /// slice of that leaf's array in its wire encoding, still to decode:
    /// what reads a run's part of a leaf whose encoding declines the probe
    /// ([`leaf_rows`](Self::leaf_rows)). Decoding it reads what its rows
    /// cover, where a [`take`](Self::take) of them may read the whole leaf.
    ///
    /// # Panics
    /// Panics if `rows` reaches past the leaf that holds its first row.
    pub async fn leaf_slice(
        &self,
        rows: Range<u64>,
        source: &Arc<dyn SegmentSource>,
        session: &VortexSession,
    ) -> VortexResult<ArrayRef> {
        let idx = self.leaf_holding(rows.start);
        let leaf = &self.chunks[idx];
        assert!(rows.end <= leaf.end(), "rows {rows:?} reach past a leaf");
        // Local rows are below the leaf's row count, which its fetch
        // checked fits a `usize`.
        let local = |row: u64| (row - leaf.row_offset) as usize;
        let fetched = self.chunk_leaf(idx, source, session).await?;
        fetched.array().slice(local(rows.start)..local(rows.end))
    }

    /// How many of the values at `rows` (absolute) equal `needle`: each leaf
    /// the rows reach fetched (and cached) once and counted through its probe
    /// on the encoding where it allows ([`SortedProbe::count_eq`]), and a
    /// leaf whose encoding declines the probe decoded and counted.
    ///
    /// # Panics
    /// Panics if `rows` ends past `self.row_count()`.
    pub async fn count_eq(
        &self,
        rows: Range<u64>,
        needle: u64,
        source: &Arc<dyn SegmentSource>,
        session: &VortexSession,
    ) -> VortexResult<u64> {
        use vortex_array::arrays::PrimitiveArray;

        assert!(rows.end <= self.row_count, "rows {rows:?} out of bounds");
        let mut count = 0;
        let mut at = rows.start;
        while at < rows.end {
            let idx = self.leaf_holding(at);
            let leaf = &self.chunks[idx];
            let to = rows.end.min(leaf.end());
            // Local rows are below the leaf's row count, which its fetch
            // checked fits a `usize`.
            let local = (at - leaf.row_offset) as usize..(to - leaf.row_offset) as usize;
            let fetched = self.chunk_leaf(idx, source, session).await?;
            count += match fetched.probe() {
                Some(probe) => probe.probe().count_eq(local.start, local.len(), needle) as u64,
                None => {
                    let mut ctx = session.create_execution_ctx();
                    let values = fetched
                        .array()
                        .slice(local)?
                        .execute::<PrimitiveArray>(&mut ctx)?;
                    count_decoded_eq(&values, needle, &mut ctx)?
                }
            };
            at = to;
        }
        Ok(count)
    }
}

impl LeafRows<'_> {
    /// The window's rows, absolute.
    pub fn rows(&self) -> Range<u64> {
        self.row_offset + self.window.start as u64..self.row_offset + self.window.end as u64
    }

    /// The rows of the window equal to `needle`, absolute, under the window
    /// contract of [`SortedProbe::bounds_in`]: only the window must be sorted
    /// ascending.
    pub fn bounds(&self, needle: u64) -> Range<u64> {
        let (lo, hi) = self.probe.bounds_in(self.window.clone(), needle);
        self.row_offset + lo as u64..self.row_offset + hi as u64
    }

    /// The value at absolute `row`.
    ///
    /// # Panics
    /// Panics if `row` is outside the window.
    pub fn value_at(&self, row: u64) -> u64 {
        assert!(self.rows().contains(&row), "row {row} outside the window");
        self.probe.value_at((row - self.row_offset) as usize)
    }

    /// The values at the absolute rows `first..first + out.len()`, into
    /// `out`, read in one pass through the leaf's probe
    /// ([`SortedProbe::read_into`]).
    ///
    /// # Panics
    /// Panics if the rows leave the window.
    pub fn read_into(&self, first: u64, out: &mut [u64]) {
        let rows = self.rows();
        assert!(
            rows.start <= first && first + out.len() as u64 <= rows.end,
            "rows {first}..+{} outside the window {rows:?}",
            out.len()
        );
        self.probe
            .read_into((first - self.row_offset) as usize, out);
    }

    /// The values at the absolute rows `first..first + len`, appended to
    /// `out`: what [`Self::read_into`] reads into a buffer of `len` values,
    /// appended as [`SortedProbe::extend_into`] appends.
    ///
    /// # Panics
    /// Panics if the rows leave the window.
    pub fn extend_into(&self, first: u64, len: usize, out: &mut Vec<u64>) {
        let rows = self.rows();
        assert!(
            rows.start <= first && first + len as u64 <= rows.end,
            "rows {first}..+{len} outside the window {rows:?}"
        );
        self.probe
            .extend_into((first - self.row_offset) as usize, len, out);
    }

    /// The values at the absolute `rows`, in their order, into `out`, read
    /// through the leaf's probe as [`SortedProbe::read_at`] reads them.
    ///
    /// # Panics
    /// Panics if a row is outside the window or `out` is not as long as
    /// `rows`.
    pub fn values_at(&self, rows: &[u64], out: &mut [u64]) {
        let window = self.rows();
        if let Some(row) = rows.iter().find(|row| !window.contains(row)) {
            panic!("row {row} outside the window {window:?}");
        }
        read_leaf_rows(self.probe, self.row_offset, rows, out);
    }
}

/// The values at the absolute `rows` of a chunk leaf starting at row
/// `row_offset`, in their order, into `out`: [`SortedProbe::read_at`] at the
/// rows' local indices, gathered onto the stack for up to 256 rows. Requires
/// every row inside the leaf, whose fetch checked its row count fits a
/// `usize`.
fn read_leaf_rows(probe: &SortedProbe<'_>, row_offset: u64, rows: &[u64], out: &mut [u64]) {
    let local = |row: &u64| (row - row_offset) as usize;
    if rows.len() <= 256 {
        let mut indices = [0usize; 256];
        for (index, row) in indices.iter_mut().zip(rows) {
            *index = local(row);
        }
        probe.read_at(&indices[..rows.len()], out);
    } else {
        probe.read_at(&rows.iter().map(local).collect::<Vec<_>>(), out);
    }
}

/// How many of a decoded leaf's valid `values` equal `needle`, for a leaf
/// whose encoding declines the probe: a null slot holds a value in its
/// buffer, which is no value of the column. A needle wider than the values'
/// type matches none of them.
fn count_decoded_eq(
    values: &PrimitiveArray,
    needle: u64,
    ctx: &mut vortex_array::ExecutionCtx,
) -> VortexResult<u64> {
    let valid = values.validity()?.execute_mask(values.len(), ctx)?;
    Ok(vortex_array::match_each_unsigned_integer_ptype!(
        values.ptype(),
        |T| {
            match T::try_from(needle) {
                Ok(needle) => values
                    .as_slice::<T>()
                    .iter()
                    .enumerate()
                    .filter(|&(row, &v)| v == needle && valid.value(row))
                    .count() as u64,
                Err(_) => 0,
            }
        }
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A decoded leaf counts only its valid slots: a null slot holds a value
    /// in its buffer, which is no value of the column.
    #[test]
    fn decoded_counts_skip_null_slots() {
        let session = VortexSession::empty().with::<vortex_array::session::ArraySession>();
        let mut ctx = session.create_execution_ctx();
        let values = PrimitiveArray::from_option_iter([Some(5u64), None, Some(5)]);
        assert_eq!(count_decoded_eq(&values, 5, &mut ctx).unwrap(), 2);
        assert_eq!(
            count_decoded_eq(&values, 0, &mut ctx).unwrap(),
            0,
            "a null slot is no value"
        );
    }
}
