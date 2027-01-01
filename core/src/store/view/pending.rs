//! A view's selection left pending as a residual compare ([`PendingResidual`],
//! [`ViewSelection::Residual`]): in memory, the equalities no prefix search or
//! index answered, over more rows than one piece holds, compared only when a
//! read needs them ([`residual_selection`], [`ResidualCompare`]). A read of
//! rows compares the whole selection once and keeps the matches. A count, a
//! window, and a probe's keep pass under a window or a capped count, which
//! tests each part as it is compared ([`walk`](PendingResidual::walk)),
//! compare only as far as they reach:
//! - by zones, where the base keeps zone maps: a count takes a zone's matches
//!   from the map where it settles them, as a window does for the zones its
//!   offset skips, and the matches of the others are found on the columns'
//!   encodings;
//! - by runs of zones, a zone's rows first and four times as many each after,
//!   in a window or a pass that can't search the columns so (string columns,
//!   rows listed by id);
//! - in pieces that grow alike, with zones off or without zone maps.
//!
//! So the bindings' ASK (`count_probe` at a limit of one) and `LIMIT`
//! (`run_probe` with a limit) over a pattern no index serves stop at the
//! first zone, run or piece that holds their rows, instead of comparing every
//! row the pattern's other roles leave.
//!
//! [`ViewSelection::Residual`]: super::selection::ViewSelection::Residual

use std::sync::{Arc, OnceLock};

use vortex_array::scalar::Scalar;
use web_time::Instant;

use crate::debug;
use crate::error::Result;
use crate::observe::observe;
use crate::store::MemoryBase;
use crate::store::indexes::get_or_try_init;
use crate::store::scan::pieces::FIRST_PIECE_ROWS;
use crate::store::scan::residual::{Classes, ResidualCompare, ResidualTable};
use crate::store::view::selection::{RowSelection, ViewSelection};
use crate::zone_stats::zone_set::ZoneSet;

/// `rows` (of `memory`'s base) narrowed to the rows where every equality of
/// `eqs` holds, walked as `classes` say: compared now when the rows fit the
/// first piece ([`FIRST_PIECE_ROWS`]), where a count or a window would walk
/// them whole anyway; otherwise left pending ([`PendingResidual`]) until a
/// read needs it.
pub(crate) fn residual_selection(
    memory: &MemoryBase,
    rows: RowSelection,
    eqs: Vec<(&'static str, Scalar)>,
    classes: Classes,
    t: Option<Instant>,
) -> Result<ViewSelection> {
    if rows.len(memory.base.len()) > FIRST_PIECE_ROWS {
        debug::step!(t, "[match_pattern] In-memory residual left pending");
        let pending = PendingResidual::new(memory.clone(), rows, eqs, classes);
        return Ok(ViewSelection::Residual(Arc::new(pending)));
    }
    let matches = ResidualCompare {
        table: ResidualTable::base(memory),
        selection: &rows,
        eqs: &eqs,
        classes: &classes,
        t,
    }
    .rows()?;
    Ok(ViewSelection::Exact(matches))
}

/// A residual compare left pending: the rows of `rows` (of `memory`'s
/// base) where every equality of `eqs` holds, walked as `classes` say
/// ([`ResidualCompare`]): whole by a consumer that needs every match
/// ([`materialized`](Self::materialized)), or part by part by a count or a
/// window, only as far as it needs ([`count_capped`](Self::count_capped),
/// [`window`](Self::window)). The matches, once every one is known, are the
/// compare's own selection, kept for every clone of the view that holds the
/// compare.
pub(crate) struct PendingResidual {
    memory: MemoryBase,
    rows: RowSelection,
    eqs: Vec<(&'static str, Scalar)>,
    classes: Classes,
    matches: OnceLock<RowSelection>,
}

impl PendingResidual {
    /// The compare of `eqs` over `rows`, of `memory`'s base, left pending,
    /// walked as `classes` say.
    pub(crate) fn new(
        memory: MemoryBase,
        rows: RowSelection,
        eqs: Vec<(&'static str, Scalar)>,
        classes: Classes,
    ) -> Self {
        observe!(ResidualDeferred);
        Self {
            memory,
            rows,
            eqs,
            classes,
            matches: OnceLock::new(),
        }
    }

    /// The rows of the base.
    fn base_len(&self) -> usize {
        self.memory.base.len()
    }

    /// The walk of the compare.
    fn compare(&self) -> ResidualCompare<'_> {
        ResidualCompare {
            table: ResidualTable::base(&self.memory),
            selection: &self.rows,
            eqs: &self.eqs,
            classes: &self.classes,
            t: None,
        }
    }

    /// Whether a count or a window of `want` rows reaches every row the
    /// compare selects: no part could stop it short, so it takes the
    /// compare whole ([`every_match`](Self::every_match)).
    fn reaches_every_row(&self, want: usize) -> bool {
        want >= self.rows.len(self.base_len())
    }

    /// Every match, for a count or a window that reaches every selected row:
    /// the whole selection compared at once, unless the matches are kept (in
    /// pieces, one piece of every selected row).
    fn every_match(&self) -> Result<RowSelection> {
        if self.matches.get().is_none() && matches!(self.classes, Classes::Pieces { .. }) {
            observe!(ResidualPiece(self.rows.len(self.base_len())));
        }
        self.materialized()
    }

    /// Every match: the whole selection compared at once on first need,
    /// the compare's own selection kept.
    pub(crate) fn materialized(&self) -> Result<RowSelection> {
        get_or_try_init(&self.matches, || self.compare().rows())
    }

    /// How many rows match: by zones, with no match materialized unless the
    /// count compares the whole selection to find them, when it keeps them
    /// ([`ResidualCompare::full_count`]); in pieces, every match compared
    /// once and kept.
    pub(crate) fn count(&self) -> Result<usize> {
        if self.matches.get().is_none() && matches!(self.classes, Classes::Zoned(_)) {
            let (count, matches) = self.compare().full_count()?;
            if let Some(matches) = matches {
                self.matches.get_or_init(|| matches);
            }
            return Ok(count);
        }
        Ok(self.every_match()?.len(self.base_len()))
    }

    /// The rows the compare still has to compare: `None` once every match
    /// is known.
    pub(crate) fn rows_to_compare(&self) -> Option<&RowSelection> {
        self.matches.get().is_none().then_some(&self.rows)
    }

    /// The rows the compare knows: its matches once compared, else the rows
    /// it compares.
    pub(crate) fn known_rows(&self) -> &RowSelection {
        self.matches.get().unwrap_or(&self.rows)
    }

    /// This compare over `rows`, part of the rows it still has to compare
    /// (those a keep located, or those from the first zone a keep's zone
    /// checks leave), the zones `vetoes` rule out skipped as well where it
    /// goes zone by zone ([`Classes::vetoed_by`]): left pending again, or
    /// compared now where they fit the first piece
    /// ([`residual_selection`]). Its matches lack those in the zones the
    /// vetoes rule out, so they stand for this compare's only once the keeps
    /// whose checks the vetoes are have narrowed them.
    pub(crate) fn narrowed(&self, rows: RowSelection, vetoes: &[ZoneSet]) -> Result<ViewSelection> {
        residual_selection(
            &self.memory,
            rows,
            self.eqs.clone(),
            self.classes.vetoed_by(vetoes),
            None,
        )
    }

    /// How many rows match, once every one is known.
    pub(crate) fn len_if_known(&self) -> Option<usize> {
        self.matches
            .get()
            .map(|matches| matches.len(self.base_len()))
    }

    /// `min(matches, limit)`: walked part by part only until `limit` rows
    /// are counted, or the whole [`count`](Self::count) where `limit`
    /// reaches every selected row.
    pub(crate) fn count_capped(&self, limit: usize) -> Result<usize> {
        if self.matches.get().is_none() && !self.reaches_every_row(limit) {
            return Ok(self.compare().count(Some(limit))?.min(limit));
        }
        Ok(self.count()?.min(limit))
    }

    /// The rows `offset..offset + limit` of the matches, in base row order:
    /// walked part by part only until the window's last row, or taken from
    /// every match where the window reaches every selected row or the matches
    /// are kept. A window of no rows walks wherever it starts, so it reads
    /// nothing: its offset alone may reach every selected row, but it takes
    /// no row there.
    pub(crate) fn window(&self, offset: usize, limit: usize) -> Result<RowSelection> {
        if self.matches.get().is_none()
            && (limit == 0 || !self.reaches_every_row(offset.saturating_add(limit)))
        {
            let ids = self.compare().window(offset, limit)?;
            return Ok(RowSelection::from_ids(ids));
        }
        let matches = self.every_match()?;
        Ok(matches.window(offset, limit, self.base_len()))
    }

    /// The matches part by part, in base row order, each handed to `take`
    /// until it answers `false`, for a read of `want` rows: walked as a
    /// window of them walks the compare ([`ResidualCompare::walk`]), or
    /// handed whole as one part where they are known or `want` reaches
    /// every selected row ([`every_match`](Self::every_match)), kept for
    /// every clone of the view.
    pub(crate) fn walk(
        &self,
        want: usize,
        mut take: impl FnMut(RowSelection) -> Result<bool>,
    ) -> Result<()> {
        if self.matches.get().is_some() || self.reaches_every_row(want) {
            take(self.every_match()?)?;
            return Ok(());
        }
        self.compare().walk(want, take)
    }

    /// Test-only hook: whether every match has been computed, so a test can
    /// pin a read answered without them.
    #[cfg(test)]
    pub(crate) fn debug_materialized(&self) -> bool {
        self.matches.get().is_some()
    }
}
