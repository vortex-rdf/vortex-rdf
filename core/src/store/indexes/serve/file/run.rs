//! How a [`FileServePlan`] finds the rows of an unlocated run, one a
//! residual term filters or no location bounds: read by row range over the
//! keys' run it lies in ([`RunBound`]), the residual terms compared in the
//! read, else scanned under the plan's filter; in growing pieces where a
//! window of its first rows or a capped count stops early
//! ([`growing_pieces`]). What the reads find is kept for every clone of the
//! plan: the run's span ([`located_span`](FileServePlan::located_span),
//! built once by [`run_span`]) and its count
//! ([`count`](FileServePlan::count)).

use std::ops::Range;
use std::sync::Arc;

use vortex_array::ArrayRef;
use vortex_array::dtype::Nullability;
use vortex_array::scalar::Scalar;
use vortex_buffer::Buffer;
use vortex_expr::{col, pack};
use vortex_layout::layouts::row_idx::row_idx;
use vortex_mask::{AllOr, Mask};

use super::FileServePlan;
use crate::error::Result;
use crate::observe::observe;
use crate::store::array::bool_array_to_mask;
use crate::store::indexes::serve::{ServedRows, ServedSpan};
use crate::store::indexes::{COL_RID, base_row};
use crate::store::persist::native_file::NativeStoreFile;
use crate::store::read::chunks::extract_codes;
use crate::store::scan::file_scans::read_all_rows;
use crate::store::scan::pieces::{FIRST_PIECE_ROWS, growing_pieces};
use crate::store::scan::residual::mask_for;

/// The child rows an unlocated run lies in: the run of the plan's keys,
/// located by them, when a residual term (never a searched key) filters it.
/// Every row of it holds the keys, so a row of it is in the run when it
/// holds the residual terms.
#[derive(Clone)]
pub(super) struct RunBound {
    /// The keys' run of child rows.
    pub(super) rows: Range<u64>,
    /// How many of the plan's constraints lead as its keys: those after are
    /// its residual terms.
    pub(super) keys: usize,
}

/// A run's rows as reads of its bound found them, read by read: each read's
/// child rows (ascending, past the read before's) beside their rids. The
/// reads keep their buffers until the run's span is built from them, once
/// ([`run_span`]).
type FoundRows = [(Buffer<u64>, Buffer<u64>)];

/// The span of the first `limit` rows `found` holds, in order: the range
/// they cover when contiguous in the child, else the rows kept, each beside
/// its base row id, copied once into buffers of their number.
pub(super) fn run_span(found: &FoundRows, limit: usize) -> ServedSpan {
    let len = found
        .iter()
        .map(|(positions, _)| positions.len())
        .sum::<usize>()
        .min(limit);
    let last = len.checked_sub(1).and_then(|last| position_at(found, last));
    match (position_at(found, 0), last) {
        (Some(first), Some(last)) if last - first + 1 == len as u64 => {
            ServedSpan::Range(first..last + 1)
        }
        _ => {
            let (mut positions, mut rids) = (Vec::with_capacity(len), Vec::with_capacity(len));
            for (read_positions, read_rids) in found {
                let take = read_positions.len().min(len - positions.len());
                positions.extend_from_slice(&read_positions[..take]);
                rids.extend(read_rids[..take].iter().map(|&rid| base_row(rid)));
            }
            ServedSpan::Kept(Arc::new(ServedRows {
                positions: positions.into(),
                rids: rids.into(),
            }))
        }
    }
}

/// The child row of row `at` among the rows `found` holds, in order.
fn position_at(found: &FoundRows, mut at: usize) -> Option<u64> {
    for (positions, _) in found {
        match positions.get(at) {
            Some(&position) => return Some(position),
            None => at -= positions.len(),
        }
    }
    None
}

impl FileServePlan {
    /// The child rows an unlocated run lies in: its [`bound`](Self::bound)'s,
    /// else the whole child.
    pub(super) fn run_bound(&self) -> Range<u64> {
        match &self.bound {
            Some(bound) => bound.rows.clone(),
            None => 0..self.child.reader.row_count(),
        }
    }

    /// The rows of an unlocated run among the child rows `rows` (of its
    /// bound), in the child's order, which is the index's: each row's child
    /// position beside its rid. Within a [`RunBound`], whose rows hold the
    /// keys, those rows' residual columns and rids are read by row range and
    /// the residual terms compared in them ([`mask_for`]), no filter pushed
    /// down: a filter's zone maps cost more to consult than a piece of the
    /// run costs to read. Without one, one scan of those rows under the
    /// plan's filter, its zones pruned by every term, projecting each row's
    /// child position (vortex's `#row_idx`) beside its rid.
    pub(super) async fn run_rows_in(&self, rows: Range<u64>) -> Result<(Buffer<u64>, Buffer<u64>)> {
        if self.bound.is_some() {
            return self.residual_rows_in(self.tested(), rows).await;
        }
        let filter = self.filter()?;
        let projection = self.child.bind(&pack(
            [("position", row_idx()), ("rid", col(COL_RID))],
            Nullability::NonNullable,
        ))?;
        let rows = read_all_rows(
            self.child_scan()
                .with_projection(projection)
                .with_filter(filter)
                .with_row_range(rows),
        )
        .await?;
        let mut columns = extract_codes(rows, &["position", "rid"])?;
        let rids = columns.remove(1);
        Ok((columns.remove(0), rids))
    }

    /// The child rows among `rows` holding every `residual` equality, each
    /// beside its rid: the residual columns and the rid column read over
    /// `rows` by row range, the equalities compared in them
    /// ([`residual_read`](Self::residual_read)), and the rids of the rows
    /// holding them taken off the read.
    async fn residual_rows_in(
        &self,
        residual: &[(&'static str, Scalar)],
        rows: Range<u64>,
    ) -> Result<(Buffer<u64>, Buffer<u64>)> {
        let (read, holds) = self
            .residual_read(residual, &[COL_RID], rows.clone())
            .await?;
        let positions = match holds.indices() {
            AllOr::All => rows.collect(),
            AllOr::None => Buffer::empty(),
            AllOr::Some(at) => at.iter().map(|&at| rows.start + at as u64).collect(),
        };
        let rids = extract_codes(read.filter(holds)?, &[COL_RID])?.remove(0);
        Ok((positions, rids))
    }

    /// The child's `residual` columns, then its `also` columns, over the
    /// child rows `rows`, read by row range, beside which of those rows hold
    /// every `residual` equality, compared in the read ([`mask_for`]).
    async fn residual_read(
        &self,
        residual: &[(&'static str, Scalar)],
        also: &[&'static str],
        rows: Range<u64>,
    ) -> Result<(ArrayRef, Mask)> {
        let columns: Vec<&'static str> = residual
            .iter()
            .map(|&(column, _)| column)
            .chain(also.iter().copied())
            .collect();
        let read = read_all_rows(self.child.scan(&columns)?.with_row_range(rows)).await?;
        let holds = bool_array_to_mask(mask_for(&read, residual)?)?;
        Ok((read, holds))
    }

    /// The first `limit` rows of an unlocated run: its rows read as
    /// [`located_span`](Self::located_span) reads them, but in growing pieces
    /// of its bound ([`growing_pieces`]), stopping at the piece that brings
    /// them to `limit`, so a window of a wide run's first rows reads about
    /// as many of its rows as it holds. Pieces that reach the bound's end
    /// have located the run: it is kept as `located_span` keeps it. `None`
    /// when the window holds no row; a limit of none reads nothing.
    async fn first_rows(&self, limit: usize) -> Result<Option<ServedSpan>> {
        if limit == 0 {
            return Ok(None);
        }
        let bound = self.run_bound();
        let (mut found, mut rows) = (Vec::new(), 0);
        for (_, piece) in growing_pieces([bound.clone()], FIRST_PIECE_ROWS as u64) {
            observe!(ServedRunPiece(piece.clone()));
            let read = self.run_rows_in(piece.clone()).await?;
            rows += read.0.len();
            found.push(read);
            if piece.end == bound.end {
                observe!(ServedRunLocated);
                let span = self
                    .cells
                    .located
                    .get_or_init(|| run_span(&found, usize::MAX));
                return Ok(span.window(0, limit));
            }
            if rows >= limit {
                return Ok(Some(run_span(&found, limit)));
            }
        }
        Ok(None)
    }

    /// The run's bound, while its rows are pending: an unlocated run within
    /// a [`RunBound`] that no narrowing or read has located, which a lookup
    /// of the view searches or locates against before it reads the rows it
    /// found ([`pending_rows_in`](Self::pending_rows_in)). `None` for a
    /// located run, a narrowed view, and a run with no bound.
    pub(crate) fn pending_run(&self) -> Option<Range<u64>> {
        let bound = self.bound.as_ref()?;
        (self.span().is_none() && self.cells.located.get().is_none()).then(|| bound.rows.clone())
    }

    /// The rows of an unlocated run among the child rows `runs` (ascending
    /// runs of its bound), in the child's order, each beside its rid: the
    /// residual columns read at those rows alone and the residual terms
    /// compared in them ([`mask_for`]), as the whole bound's are read to
    /// locate the run. What a lookup keeps of the rows it found before the
    /// run is located; nothing is kept for the plan.
    pub(crate) async fn pending_rows_in(
        &self,
        file: &NativeStoreFile,
        runs: &[Range<u64>],
    ) -> Result<ServedSpan> {
        let residual = self.tested();
        let columns: Vec<&'static str> = residual.iter().map(|&(column, _)| column).collect();
        let span = ServedSpan::of_runs(runs.iter().cloned());
        let rows = self
            .rows_where_in(file, &span, &columns, |read| {
                bool_array_to_mask(mask_for(read, residual)?)
            })
            .await?;
        Ok(ServedSpan::Kept(Arc::new(rows)))
    }

    /// What a narrowing cuts: [`span`](Self::span), or an unlocated run
    /// located on the first call and kept for every clone of the plan. The
    /// run's rows are read once by row index, over its bound
    /// ([`run_rows_in`](Self::run_rows_in)); they are the range they span
    /// when contiguous in the child (a run no residual term filters, such as
    /// a string layout's), else kept rows ([`run_span`]).
    pub(crate) async fn located_span(&self) -> Result<ServedSpan> {
        if let Some(span) = self.span().or_else(|| self.cells.located.get().cloned()) {
            return Ok(span);
        }
        observe!(ServedRunLocated);
        let found = [self.run_rows_in(self.run_bound()).await?];
        Ok(self
            .cells
            .located
            .get_or_init(|| run_span(&found, usize::MAX))
            .clone())
    }

    /// How many rows the view holds, when the plan counts them: unread where
    /// they are known ([`known_count`](Self::known_count)), else, for an
    /// unlocated run within a [`RunBound`], inside the keys' run, in one
    /// read ([`rows_holding`](Self::rows_holding)), and the count kept for
    /// every count after. `None` for an unlocated run with no bound that no
    /// narrowing has located, which the general count answers.
    pub(crate) async fn count(&self) -> Result<Option<usize>> {
        if let Some(rows) = self.known_count() {
            return Ok(Some(rows));
        }
        let Some(bound) = &self.bound else {
            return Ok(None);
        };
        let rows = self.rows_holding(bound.rows.clone()).await?;
        Ok(Some(*self.cells.count.get_or_init(|| rows)))
    }

    /// `min(rows, limit)` exactly, when the plan counts the view: a count
    /// known unread, capped; else, for an unlocated run within a
    /// [`RunBound`], the growing pieces of the keys' run a window of its
    /// first rows reads ([`growing_pieces`]) counted in order
    /// ([`rows_holding`](Self::rows_holding)), stopping at the piece that
    /// brings the count to `limit`. Pieces that reach the bound's end have
    /// counted the run: the count is kept as [`count`](Self::count) keeps
    /// it. A limit of at least the bound's rows, which no piece meets before
    /// its end, is the run counted whole, as `count` counts it. `None` where
    /// `count` is.
    pub(crate) async fn count_capped(&self, limit: usize) -> Result<Option<usize>> {
        if limit == 0 {
            return Ok(Some(0));
        }
        if let Some(rows) = self.known_count() {
            return Ok(Some(rows.min(limit)));
        }
        let Some(bound) = &self.bound else {
            return Ok(None);
        };
        if bound.rows.end - bound.rows.start <= limit as u64 {
            return self.count().await;
        }
        let mut rows = 0;
        for (_, piece) in growing_pieces([bound.rows.clone()], FIRST_PIECE_ROWS as u64) {
            let end = piece.end;
            rows += self.rows_holding(piece).await?;
            if rows >= limit && end < bound.rows.end {
                return Ok(Some(limit));
            }
        }
        Ok(Some((*self.cells.count.get_or_init(|| rows)).min(limit)))
    }

    /// How many of the child rows `rows`, inside the plan's keys' run, hold
    /// its residual terms: their residual columns read by row range and
    /// compared ([`residual_read`](Self::residual_read)), no row id read.
    async fn rows_holding(&self, rows: Range<u64>) -> Result<usize> {
        observe!(ServedRunCounted(rows.clone()));
        let (_, holds) = self.residual_read(self.tested(), &[], rows).await?;
        Ok(holds.true_count())
    }

    /// The view's rows when known without reading: what a narrowing left of
    /// the run (whose plan shares its cells with the match's, so they never
    /// answer for it), the run the resolution located, an unlocated run's
    /// rows a narrowing located, or a count kept.
    fn known_count(&self) -> Option<usize> {
        if let Some(span) = &self.narrowed {
            return Some(span.len());
        }
        if let Some(run) = &self.run {
            return Some((run.end - run.start) as usize);
        }
        let located = self.cells.located.get().map(ServedSpan::len);
        located.or_else(|| self.cells.count.get().copied())
    }

    /// Rows `offset..offset + limit` of the view in the index's order, `None`
    /// when the window holds none. A window of an unlocated run's first rows
    /// reads only the pieces of the run that hold them
    /// ([`first_rows`](Self::first_rows)); any other is cut from the
    /// [`located_span`](Self::located_span), an unlocated run located once
    /// for every narrowing after, so paging by repeated windows reads the
    /// run once.
    pub(crate) async fn window_span(
        &self,
        offset: usize,
        limit: usize,
    ) -> Result<Option<ServedSpan>> {
        if offset == 0 && self.span().is_none() && self.cells.located.get().is_none() {
            return self.first_rows(limit).await;
        }
        Ok(self.located_span().await?.window(offset, limit))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A run found in pieces spans the range of child rows its rows cover
    /// where they are contiguous across the pieces (an empty piece among
    /// them), and is kept rows otherwise, each beside its base row id; a
    /// limit takes the run's first rows, cutting the piece it ends in.
    #[test]
    fn a_run_found_in_pieces_spans_its_rows() {
        let piece = |positions: &[u64], rids: &[u64]| {
            (
                Buffer::from(positions.to_vec()),
                Buffer::from(rids.to_vec()),
            )
        };
        let range = |span: ServedSpan| match span {
            ServedSpan::Range(rows) => rows,
            _ => panic!("a contiguous run is a range"),
        };
        let kept = |span: ServedSpan| match span {
            ServedSpan::Kept(rows) => (rows.positions.to_vec(), rows.rids.to_vec()),
            _ => panic!("a scattered run is kept rows"),
        };
        let contiguous = [
            piece(&[5, 6], &[50, 60]),
            piece(&[], &[]),
            piece(&[7, 8, 9], &[70, 80, 90]),
        ];
        assert_eq!(range(run_span(&contiguous, usize::MAX)), 5..10);
        assert_eq!(range(run_span(&contiguous, 3)), 5..8);
        let scattered = [piece(&[5, 7], &[50, 70]), piece(&[9, 12], &[90, 120])];
        let rows = |positions: &[u64], rids: &[u64]| {
            let rids = rids.iter().map(|&rid| base_row(rid)).collect();
            (positions.to_vec(), rids)
        };
        assert_eq!(
            kept(run_span(&scattered, usize::MAX)),
            rows(&[5, 7, 9, 12], &[50, 70, 90, 120])
        );
        assert_eq!(
            kept(run_span(&scattered, 3)),
            rows(&[5, 7, 9], &[50, 70, 90])
        );
        assert_eq!(kept(run_span(&[], usize::MAX)), rows(&[], &[]));
    }
}
