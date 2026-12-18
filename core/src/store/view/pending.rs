//! A view's selection left pending as a residual compare ([`PendingResidual`],
//! [`ViewSelection::Residual`]): in memory, the equalities no prefix search or
//! index answered, over more rows than one piece holds, compared only when a
//! read needs them ([`residual_selection`], [`ResidualCompare`]). A read of
//! rows compares the whole selection once and keeps the matches; a count or
//! a window compares only as far as it reaches, as does a probe's keep pass
//! under a window or a capped count, which tests each part as it is compared
//! ([`walk`](PendingResidual::walk)). Where the base keeps zone maps, a count
//! goes zone by zone, from the zones' counts where they settle them, and a
//! window or a pass reads the zones in runs that grow alike in the rows they
//! read, past the zones a window's offset skips by their counts; with zones
//! off, or without zone maps, the selection is compared in pieces, a zone's
//! rows first and four times as many each after. A window or a pass over
//! every row of a base no larger than a walk's first two parts compares it
//! whole ([`reads_whole`](PendingResidual::reads_whole)). The bindings' ASK
//! (`count_probe` at a limit of one) and `LIMIT` (`run_probe` with a limit)
//! over a pattern no index serves stop at the first zone, run or piece that
//! holds their rows, instead of comparing every row the pattern's other
//! roles leave.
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
use crate::store::scan::pieces::{FIRST_PIECE_ROWS, FIRST_TWO_PIECES_ROWS};
use crate::store::scan::residual::{Classes, ResidualCompare, ResidualTable};
use crate::store::view::selection::{RowSelection, ViewSelection};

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

    /// Whether a window or a walk of `want` rows takes the compare whole
    /// ([`every_match`](Self::every_match)): where it reaches every selected
    /// row ([`reaches_every_row`](Self::reaches_every_row)), or where the
    /// compare selects every row of a base no larger than a walk's first two
    /// parts ([`FIRST_TWO_PIECES_ROWS`]). The whole base is compared on its
    /// encodings, but a part of it only once its bit-packed chunks are
    /// decoded, so a walk of such a base costs about as much more when its
    /// matches never fill it as it saves when its first part does; the whole
    /// compare costs neither.
    fn reads_whole(&self, want: usize) -> bool {
        let base = self.base_len();
        self.reaches_every_row(want)
            || (base <= FIRST_TWO_PIECES_ROWS && self.rows.len(base) == base)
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
    /// every match where the window takes the compare whole
    /// ([`reads_whole`](Self::reads_whole)) or the matches are kept. A
    /// window of no rows walks wherever it starts, so it reads nothing: its
    /// offset alone may reach every selected row, but it takes no row there.
    pub(crate) fn window(&self, offset: usize, limit: usize) -> Result<RowSelection> {
        if self.matches.get().is_none()
            && (limit == 0 || !self.reads_whole(offset.saturating_add(limit)))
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
    /// handed whole as one part where they are known or a window of `want`
    /// rows takes the compare whole ([`reads_whole`](Self::reads_whole)),
    /// kept for every clone of the view ([`every_match`](Self::every_match)).
    pub(crate) fn walk(
        &self,
        want: usize,
        mut take: impl FnMut(RowSelection) -> Result<bool>,
    ) -> Result<()> {
        if self.matches.get().is_some() || self.reads_whole(want) {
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
