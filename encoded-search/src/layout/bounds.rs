//! [`ColumnChunks`]' bounds queries over a column sorted ascending, across
//! the whole file or inside a window of it.

use std::ops::Range;
use std::sync::Arc;

use vortex_error::VortexResult;
use vortex_layout::segments::SegmentSource;
use vortex_session::VortexSession;

use super::{ColumnChunks, LeafRows};

impl ColumnChunks {
    /// Exact global `[lo, hi)` of `needle` in the column: the
    /// [`lower_bound`](Self::lower_bound)s of `needle` and of `needle + 1`
    /// (the row count when `needle` is `u64::MAX`). Requires the sorted
    /// contract. `Ok(None)` when a needed chunk's encoding declines the
    /// probe, for the caller to scan instead.
    pub async fn bounds(
        &self,
        needle: u64,
        source: &Arc<dyn SegmentSource>,
        session: &VortexSession,
    ) -> VortexResult<Option<Range<u64>>> {
        // The first chunk whose last value reaches the needle holds its first
        // row. A run that ends inside that chunk is bounded by one search of
        // the chunk; one that reaches its end may continue into the next
        // chunks, whose bound the global search finds.
        let Some(idx) = self
            .first_reaching(0..self.chunks.len(), needle, source, session)
            .await?
        else {
            return Ok(None);
        };
        if idx == self.chunks.len() {
            return Ok(Some(self.row_count..self.row_count));
        }
        let Some(probe) = self.chunk_probe(idx, source, session).await? else {
            return Ok(None);
        };
        let leaf = &self.chunks[idx];
        let (lo, hi) = probe.probe().bounds(needle);
        let lower = leaf.row_offset + lo as u64;
        if (hi as u64) < leaf.row_count {
            return Ok(Some(lower..leaf.row_offset + hi as u64));
        }
        let upper = match needle.checked_add(1) {
            Some(next) => self.lower_bound(next, source, session).await?,
            None => Some(self.row_count),
        };
        Ok(upper.map(|upper| lower..upper.max(lower)))
    }

    /// Exact global row of the first value `>= needle` (the row count when
    /// every value is below it), fetching at most the chunks a binary search
    /// over the chunks' last values touches (cached thereafter). Requires the
    /// sorted contract. `Ok(None)` when a needed chunk's encoding declines
    /// the probe.
    pub async fn lower_bound(
        &self,
        needle: u64,
        source: &Arc<dyn SegmentSource>,
        session: &VortexSession,
    ) -> VortexResult<Option<u64>> {
        // The first chunk whose last value reaches the needle holds it.
        let Some(lo) = self
            .first_reaching(0..self.chunks.len(), needle, source, session)
            .await?
        else {
            return Ok(None);
        };
        if lo == self.chunks.len() {
            return Ok(Some(self.row_count));
        }
        let Some(probe) = self.chunk_probe(lo, source, session).await? else {
            return Ok(None);
        };
        Ok(Some(
            self.chunks[lo].row_offset + probe.probe().lower_bound(needle) as u64,
        ))
    }

    /// [`Self::lower_bound`] found now, through chunks already fetched, so
    /// nothing is read: `None` where the search needs a chunk not fetched
    /// yet, else its answer, `Some(None)` where a needed chunk's encoding
    /// declines the probe.
    pub fn lower_bound_now(&self, needle: u64) -> Option<Option<u64>> {
        let (mut lo, mut hi) = (0, self.chunks.len());
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            let Some(last) = self.chunk_last_now(mid)? else {
                return Some(None);
            };
            if last < needle {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        if lo == self.chunks.len() {
            return Some(Some(self.row_count));
        }
        let Some(probe) = self.chunks[lo].cell.get()?.probe() else {
            return Some(None);
        };
        Some(Some(
            self.chunks[lo].row_offset + probe.probe().lower_bound(needle) as u64,
        ))
    }

    /// Index of the first chunk of `leaves` whose last value is `>= needle`
    /// (`leaves.end` when none is), by bisection over the chunks' cached last
    /// values. `Ok(None)` when a needed chunk's encoding declines the probe.
    async fn first_reaching(
        &self,
        leaves: Range<usize>,
        needle: u64,
        source: &Arc<dyn SegmentSource>,
        session: &VortexSession,
    ) -> VortexResult<Option<usize>> {
        let (mut lo, mut hi) = (leaves.start, leaves.end);
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            let Some(last) = self.chunk_last(mid, source, session).await? else {
                return Ok(None);
            };
            if last < needle {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        Ok(Some(lo))
    }

    /// Chunk `idx`'s last value, read from its probe on first use; `None`
    /// when its encoding declines the probe.
    async fn chunk_last(
        &self,
        idx: usize,
        source: &Arc<dyn SegmentSource>,
        session: &VortexSession,
    ) -> VortexResult<Option<u64>> {
        if let Some(&last) = self.chunks[idx].last.get() {
            return Ok(Some(last));
        }
        let Some(probe) = self.chunk_probe(idx, source, session).await? else {
            return Ok(None);
        };
        let probe = probe.probe();
        let last = probe.value_at(probe.len() - 1);
        Ok(Some(*self.chunks[idx].last.get_or_init(|| last)))
    }

    /// [`chunk_last`](Self::chunk_last) found now: `None` where chunk `idx`
    /// is not fetched yet, `Some(None)` where its encoding declines the
    /// probe.
    fn chunk_last_now(&self, idx: usize) -> Option<Option<u64>> {
        if let Some(&last) = self.chunks[idx].last.get() {
            return Some(Some(last));
        }
        let Some(probe) = self.chunks[idx].cell.get()?.probe() else {
            return Some(None);
        };
        let probe = probe.probe();
        let last = probe.value_at(probe.len() - 1);
        Some(Some(*self.chunks[idx].last.get_or_init(|| last)))
    }

    /// [`Self::bounds`] restricted to `range`, in absolute rows, under the
    /// window contract of [`SortedProbe::bounds_in`](crate::SortedProbe::bounds_in):
    /// only the window must be sorted ascending, and rows outside it are never
    /// read. A window inside one chunk leaf is searched through that leaf's
    /// probe; a wider one picks the leaf holding each bound by the leaves'
    /// last values (rows of the window for every leaf but its last), then
    /// searches inside that leaf. Fetches only the chunks those searches touch
    /// (cached thereafter). `Ok(None)` when a needed chunk's encoding declines.
    ///
    /// # Panics
    /// Panics if `range.end > self.row_count()`.
    pub async fn bounds_in(
        &self,
        range: Range<u64>,
        needle: u64,
        source: &Arc<dyn SegmentSource>,
        session: &VortexSession,
    ) -> VortexResult<Option<Range<u64>>> {
        assert!(range.end <= self.row_count, "window out of bounds");
        if range.is_empty() {
            return Ok(Some(range.start..range.start));
        }
        // The leaf holding the lower bound is searched for both bounds at
        // once; only a run that reaches the end of that leaf's part of the
        // window needs its upper bound searched past it.
        let Some(leaf) = self
            .window_leaf(range.clone(), needle, source, session)
            .await?
        else {
            return Ok(None);
        };
        let bounds = leaf.bounds(needle);
        if bounds.end < leaf.rows().end || bounds.end == range.end {
            return Ok(Some(bounds));
        }
        let upper = match needle.checked_add(1) {
            Some(next) => match self
                .window_leaf(bounds.end..range.end, next, source, session)
                .await?
            {
                Some(leaf) => leaf.bounds(next).start,
                None => return Ok(None),
            },
            None => range.end,
        };
        Ok(Some(bounds.start..upper))
    }

    /// The part of the non-empty `window` in the leaf
    /// holding its first row whose value is `>= needle`, under the window
    /// contract: the first leaf whose last row in the window reaches the
    /// needle, which for every leaf but the window's last is the leaf's own
    /// last row. `Ok(None)` when a needed chunk's encoding declines.
    async fn window_leaf(
        &self,
        window: Range<u64>,
        needle: u64,
        source: &Arc<dyn SegmentSource>,
        session: &VortexSession,
    ) -> VortexResult<Option<LeafRows<'_>>> {
        let first = self.leaf_holding(window.start);
        let last = self.leaf_holding(window.end - 1).max(first);
        let Some(lo) = self
            .first_reaching(first..last, needle, source, session)
            .await?
        else {
            return Ok(None);
        };
        let leaf = &self.chunks[lo];
        let Some(probe) = self.chunk_probe(lo, source, session).await? else {
            return Ok(None);
        };
        let start = window.start.max(leaf.row_offset) - leaf.row_offset;
        let end = window.end.min(leaf.end()) - leaf.row_offset;
        Ok(Some(LeafRows {
            probe: probe.probe(),
            row_offset: leaf.row_offset,
            window: start as usize..end as usize,
        }))
    }
}
