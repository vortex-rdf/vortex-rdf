//! A view's selection left pending as a residual compare ([`PendingResidual`],
//! [`ViewSelection::Residual`]): in memory, the equalities no prefix search or
//! index answered, over more rows than one piece holds, compared only when a
//! read needs them ([`residual_selection`], [`ResidualCompare`]). A read of
//! rows compares the whole selection once and keeps the matches; a count or
//! a window compares only as far as it reaches. Where the base keeps zone
//! maps, a count or a window goes zone by zone, from the zones' counts where
//! they settle them; with zones off, or without zone maps, the selection is
//! compared in pieces, a zone's rows first and four times as many each
//! after. The bindings' ASK (`count_probe` at a limit of one) and `LIMIT`
//! (`run_probe` with a limit) over a pattern no index serves stop at the
//! first zone or piece that holds their rows, instead of comparing every row
//! the pattern's other roles leave.
//!
//! [`ViewSelection::Residual`]: super::selection::ViewSelection::Residual

use std::sync::{Arc, OnceLock};

use vortex_array::scalar::Scalar;
use vortex_mask::Mask;
use web_time::Instant;

use crate::debug;
use crate::error::Result;
use crate::observe::observe;
use crate::store::MemoryBase;
use crate::store::read::live::Live;
use crate::store::scan::pieces::FIRST_PIECE_ROWS;
use crate::store::scan::residual::{Classes, ResidualCompare, ResidualTable};
use crate::store::view::selection::{RowSelection, SelectedRows, ViewSelection};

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
        deleted: None,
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

    /// The walk of the compare, `deleted` tombstoned.
    fn compare<'a>(&'a self, deleted: Option<&'a Mask>) -> ResidualCompare<'a> {
        ResidualCompare {
            table: ResidualTable::base(&self.memory),
            selection: &self.rows,
            eqs: &self.eqs,
            classes: &self.classes,
            deleted,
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
        if let Some(matches) = self.matches.get() {
            return Ok(matches.clone());
        }
        let matches = self.compare(None).rows()?;
        Ok(self.matches.get_or_init(|| matches).clone())
    }

    /// How many live rows match (`deleted` tombstoned): by zones, with no
    /// match materialized; in pieces, every match compared once and kept.
    pub(crate) fn count(&self, deleted: Option<&Mask>) -> Result<usize> {
        if self.matches.get().is_none() && matches!(self.classes, Classes::Zoned(_)) {
            return self.compare(deleted).count(None);
        }
        Ok(count_live(&self.every_match()?, deleted, self.base_len()))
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
    /// (those a keep located): left pending again, or compared now where
    /// they fit the first piece ([`residual_selection`]).
    pub(crate) fn narrowed(&self, rows: RowSelection) -> Result<ViewSelection> {
        residual_selection(
            &self.memory,
            rows,
            self.eqs.clone(),
            self.classes.clone(),
            None,
        )
    }

    /// How many rows match, once every one is known.
    pub(crate) fn len_if_known(&self) -> Option<usize> {
        self.matches
            .get()
            .map(|matches| matches.len(self.base_len()))
    }

    /// `min(live matches, limit)`, `deleted` tombstoned: walked part by part
    /// only until `limit` live rows are counted, or the whole
    /// [`count`](Self::count) where `limit` reaches every selected row.
    pub(crate) fn count_capped(&self, limit: usize, deleted: Option<&Mask>) -> Result<usize> {
        if self.matches.get().is_none() && !self.reaches_every_row(limit) {
            return Ok(self.compare(deleted).count(Some(limit))?.min(limit));
        }
        Ok(self.count(deleted)?.min(limit))
    }

    /// The live rows `offset..offset + limit` of the matches (`deleted`
    /// tombstoned), in base row order, beside the base's live matches as far
    /// as they are known ([`Live`]): walked part by part only until the
    /// window's last row, or taken from every match where the window reaches
    /// every selected row or the matches are kept.
    pub(crate) fn window(
        &self,
        offset: usize,
        limit: usize,
        deleted: Option<&Mask>,
    ) -> Result<(RowSelection, Live)> {
        if self.matches.get().is_none() && !self.reaches_every_row(offset.saturating_add(limit)) {
            let (ids, live) = self.compare(deleted).window(offset, limit)?;
            return Ok((RowSelection::from_ids(ids), live));
        }
        let matches = self.every_match()?;
        let base_len = self.base_len();
        let live = Live::Exact(count_live(&matches, deleted, base_len));
        Ok((matches.window(offset, limit, deleted, base_len), live))
    }

    /// Test-only hook: whether every match has been computed, so a test can
    /// pin a read answered without them.
    #[cfg(test)]
    pub(crate) fn debug_materialized(&self) -> bool {
        self.matches.get().is_some()
    }
}

/// How many of `matches` (of a base of `base_len` rows) are not tombstoned
/// in `deleted`.
fn count_live(matches: &RowSelection, deleted: Option<&Mask>, base_len: usize) -> usize {
    match deleted {
        None => matches.len(base_len),
        Some(deleted) => match matches.as_rows(base_len) {
            SelectedRows::Run(run) => run.filter(|&row| !deleted.value(row)).count(),
            SelectedRows::Ids(ids) => ids
                .iter()
                .filter(|&&id| !deleted.value(id as usize))
                .count(),
        },
    }
}
