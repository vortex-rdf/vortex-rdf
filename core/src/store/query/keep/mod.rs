//! [`Keep`]: a view narrowed to the rows whose code in one column is in a
//! set or range, the restriction a `VALUES` block or a `FILTER` on a term
//! predicate pushes below a pattern. Windows (`LIMIT`/`OFFSET`) are in
//! `query/window.rs`, the capped counts behind `ASK` in `read/count.rs`;
//! what a keep admits, and the per-row test it compiles to, in `codes.rs`.
//!
//! A keep is a derived view that composes with
//! [`match_pattern`](VortexRdfStore::match_pattern) in either order and reads
//! through the same paths (`size`, `code_columns_gathered`, `quads`). Keeps
//! apply after the pattern and never as scan expressions: in memory
//! (`memory/`) as a binary search inside a sorted run or a pass over the
//! column's selected rows, on file (`file.rs`) as the located runs of a sorted
//! subject column or else one pass over the view's splits, the column read at
//! the rows the pending filter leaves. A served view's keep stays served,
//! but for a subject set located in the base (`query/served/keep.rs`), as a
//! by-reference view's whole run, its ids unread, is kept too
//! (`subjects.rs`); its keeps on the other slots wait, the ids still
//! unread, for a read to run them on the located run of its pattern, as a
//! probe's keeps are run, but on a file run few enough rows for point reads,
//! which keep them when called (`reference.rs`). Every
//! keep on a view that locates its rows by binary search searches through one
//! handle, whichever backend holds the column ([`SortedColumn`]), and every
//! rule that weighs a lookup against the pass, or a located run's listing
//! against its test, is the keep planner's (`query/planner`).
//! A [`Probe`](crate::Probe)'s keeps are applied to the located run of its
//! pattern where one answers it (`query/located/keep.rs`), through the
//! run's own columns. A list of keeps, `keep_many`'s or a probe's, is
//! planned together before any keep runs: settled first by the bounds
//! (`zones.rs`), then run in column order ([`in_column_order`]).
//!
//! A keep only a pass over a view's rows answers waits on the view
//! (`pending.rs`), no row tested, while one a search, a location or point
//! reads answer narrows its rows at once, beneath any keep waiting, but on
//! a served view one of a column `keep_many` runs before a waiting keep's
//! plans them all as `keep_many` does (elsewhere a subject set is located
//! or searched beneath waiting keeps), so keeps called one at a time read
//! alike in any order but behind a keep that ran when called, which is not
//! planned again. A
//! window of the view runs the waiting
//! keeps only as far as its last row, a capped count only until it reaches
//! its cap, in one pass that stops there, as a probe's keeps are passed: an
//! unserved view's in base order, a served one's in the index's order, a
//! run whose graph is checked, or whose rows on file are found, only as far
//! as the pass reaches (`query/served/keep.rs`). Any other read runs them
//! over every row first, once for the view and its clones, as does a
//! window's or count's pass that keeps fewer rows than it reaches for. A
//! by-reference view whose match names its pattern (a run at least 1,024 rows
//! wide, or of unknown width: `query/matching`) settles a keep on a slot the
//! pattern binds when it is called, by the code the match resolved there; a
//! keep on another of `p`, `o` or `g` that no point reads answer waits too,
//! and its reads run on the pattern's located run in place of the pass over
//! the run's ids where that costs less: a window or capped count walks it,
//! and a read of every row takes it where it tests nothing at its rows by row
//! id, each keep listed. A small file run whose ids the point reads read
//! passes over them where its run would test every keep at every row
//! (`reference.rs`).

mod codes;
#[cfg(feature = "file-io")]
mod file;
mod listed;
mod memory;
mod pending;
mod reference;
mod sorted;
mod subjects;
mod zones;

pub(in crate::store::query) use codes::KeepTest;
pub use codes::{CodeRanges, Keep};
pub(in crate::store) use pending::PendingKeeps;
pub(in crate::store::query) use sorted::SortedColumn;
pub(in crate::store::query) use subjects::Located;
pub(in crate::store::query) use subjects::pinned_past_prefix;
pub(in crate::store::query) use zones::keeps_zone_set;

use std::borrow::Cow;

use crate::error::Result;
use crate::store::Backend;
use crate::store::VortexRdfStore;
use crate::store::query::located::RunMove;
use crate::store::query::served::Served;
use crate::store::schema::QuadColumn;

impl VortexRdfStore {
    /// Narrow this view to the rows whose code in `column` the keep admits
    /// (the rows a `VALUES` block or a term predicate selects; see
    /// `DictReader::filter_codes`), inside the store rather than over
    /// gathered columns. Composes with [`match_pattern`] in either order and
    /// reads through the same paths; an empty keep is the empty view.
    ///
    /// Requires the Dictionary layout (codes are the store's vocabulary only
    /// then, as for [`dict_reader`](Self::dict_reader)); anything else is an
    /// `InvalidOperation` error.
    ///
    /// A keep that only a pass over the view's rows answers waits on the
    /// view, none of its rows tested (a pending view's deferred row ids
    /// still materialize first, as below): the view `keep` returns holds it.
    /// A later keep of its column or a later one that a binary search, a
    /// location or point reads answer narrows the rows beneath it at once,
    /// so the kept rows are those the keeps leave run when called, in the
    /// same order (base order, or a served view's index's order); on a
    /// served view, one of a column [`keep_many`] runs before a waiting
    /// keep's plans them all as `keep_many` does, over the rows beneath
    /// them, whether or not a read ran them: a subject set kept after the
    /// view's waiting keeps is located in the base, in base order, as when
    /// kept first (on any other view, a subject set is located or searched
    /// beneath waiting keeps, and nothing is planned again). Each such keep
    /// plans every keep waiting before it again, none of their rows read: a
    /// chain alternating a column with an earlier one plans in time growing
    /// with the square of its length, where [`keep_many`] plans the same
    /// keeps once.
    /// Where a read ran them, the keep narrows their run instead wherever
    /// planning again would only pass the rows beneath them: where every
    /// keep would wait again as a pass, the same rows in the same order, and
    /// in memory for a column no probe of the serving component reads, kept
    /// now. A
    /// [`window`](Self::window) of the view
    /// runs the waiting keeps only as far as its last row, and a
    /// [`size_capped`](Self::size_capped) count only until it reaches its
    /// cap, in one pass over the rows in that order that stops there; any
    /// other read, and a partition into more than one view, runs them over
    /// every row first, in the order given, once for the view and its
    /// clones, as does a window's or count's pass that keeps fewer rows than
    /// it reaches for. Until then [`view_statistics`](Self::view_statistics)
    /// bounds the rows by those before the keeps, with `pending_filter` set.
    /// An error of a run of the waiting keeps, such as a file's I/O error,
    /// comes back from the read that ran it, not from `keep`, and nothing of
    /// that run is kept: the next read runs the keeps again.
    /// In memory a keep on a column no probe of the serving component reads
    /// runs when called, the keeps waiting before it with it. A set of at
    /// least 128 codes kept of a served view's whole run, with no keep
    /// waiting before it, that the binary search below answers (but for
    /// consecutive codes, searched as the range they fill) behind no column
    /// pinned past a free one, or the location in the base behind no column
    /// pinned past the base's prefix, waits too: a window or capped count
    /// stops its lookups once they have found the rows it reaches, the kept
    /// rows' first, any other read runs them over every code, as above, and
    /// a later keep runs them first, as they ran when called, but one of an
    /// earlier column, which plans them with it. A located set's view is a
    /// view on the base, in base order, before the read as after it. The
    /// paths below are those a keep takes when it runs.
    ///
    /// In memory the keep is a binary search when the selected rows are a
    /// run of the sorted base that `column` orders (a bound prefix of the
    /// `(s, p, o, g)` order, as a subject-bound match leaves, or every row of
    /// a base sorted by subject for a keep on `s`), or when it is a keep on
    /// `s` of a base sorted by subject over an id list (the admitted runs are
    /// found in the whole base and intersected with the ids), else one pass over the
    /// column's selected rows: read in place from a canonical column, else a
    /// piece of a chunk at a time, decoded and compared where the selected
    /// rows are dense and read through the column's probe where they are
    /// sparse or few. A match's compare left pending is narrowed by
    /// that binary search to the rows it admits, and stays pending over them
    /// (compared at once where they fit one piece), as a file view's pending
    /// filter does; any other keep compares it first. On file, a keep on
    /// the subject column of a store sorted by it is located: the rows it
    /// admits are runs of that column, found in the mapped leaf metadata and
    /// intersected with the view's rows, so nothing is read and a pending
    /// filter stays pending (a set of more codes than the view's rows pay for,
    /// not consecutive, streams instead). In memory and on file alike, a keep
    /// on `p` or `o` that neither a search nor a location answers is listed
    /// from that slot's own index (`query/keep/listed.rs`) where its codes and
    /// the rows they list between them cost less than the pass: each run it
    /// lists cut to the view's first to last row, the runs merged by row id
    /// and intersected with the view's rows, a pending compare or filter left
    /// pending over them. Any other keep on file is one pass over the splits
    /// the view's rows touch: each evaluates the view's pending filter, reads
    /// the column at the rows it left and tests them (a range, or a set
    /// of consecutive codes, by Vortex's `between` kernel, any other set
    /// against the decoded codes), never as a scan expression. A view
    /// a by-copy index serves is kept in its index's order and stays
    /// served, the kept rows read off the index: a keep on a column
    /// the view's terms pin is answered by its code; one on the column the
    /// view's run is sorted by (the object of `?p??`, the subject of `?po?`
    /// and `??o?`) by binary search of the run, a range, a set of consecutive
    /// codes or a set small against the view; any other keep tests the view's
    /// rows in the index's order (on file an unlocated run's rows are found
    /// by row index first, a window's or capped count's pass finding them only
    /// as far as it reaches). A small subject set of a whole `?p??` or `?p?g`
    /// view, whose run sorts the subject behind the object, is located in the
    /// subject-sorted base instead, and kept as a view on the base, read in
    /// base order: finding its rows in the index would cost a search a row.
    /// A subject range of such a whole view moves the view's pattern's run to
    /// the base's rows of the range where checking the pattern's terms there
    /// costs less than testing the range at the run's (asked when called,
    /// none of the view's rows read, and asked alike by each read, whose
    /// window or capped count reads those rows only to its last row), kept
    /// as a view on the base, in base order; otherwise the pass tests it. A
    /// keep of the column the run is sorted by, kept after the range while
    /// its move waits, searches first instead, and the pass tests the range
    /// at the rows that search leaves, the run not moved: the move is
    /// weighed against the whole run, which the search narrows.
    /// A window, partition, keep or chained match of such a view tests its
    /// rows. In memory that pass reads the column through the serving
    /// component's probe; a column none reads (an encoding the probes
    /// decline) is kept as an unserved view is, in base order. A small
    /// subject set of a by-reference index's whole run (`?p??`, `??o?`),
    /// whose ids the match leaves unread and whose pattern it names (a run at
    /// least 1,024 rows wide, or of unknown width), is located in the base
    /// the same way, none of the run's ids read. A keep on a slot the pattern
    /// binds is settled when called by the code the match resolved there, as
    /// a pinned code settles a served view's: the view unchanged where the
    /// keep holds that code, the empty view where it does not, no id read
    /// (the `code_bounds` of [`view_statistics`](Self::view_statistics)). A
    /// keep on another of its `p`, `o` or `g` (of a pattern binding no
    /// subject), or a subject range over a base sorted by subject, which a
    /// read cuts the run to by searches alone, waits with the ids unread, but
    /// on file where the run counts few enough rows to read point by point
    /// (at most 4,096), as a small selection's keep is read: such a keep
    /// reads the run's ids and is kept when called, where waiting it would
    /// walk the run again for every window, or else waits, its reads passing
    /// over the ids read where the run would test every keep at every row. A
    /// read of every row runs the waiting keeps on the pattern's located run,
    /// as a probe's keeps run, where the run tests nothing at its rows by row
    /// id: each keep a set or range on the other reference slot, listed from
    /// that slot's own index (its codes and rows costing less than the run's
    /// test), or a subject range the run is cut to, and no bound slot checked
    /// by row id; otherwise it passes over the run's ids. A window or capped
    /// count walks that run only to its last row, as a probe's window does;
    /// where the run declines, the keeps are looked up, then passed, as they
    /// would have been when called, and no later read of the view or its
    /// clones asks the run again. Any other pending view's
    /// deferred row ids (a narrower run, a larger set of subjects, a keep on
    /// another column of a pattern binding the subject) materialize first.
    ///
    /// [`match_pattern`]: Self::match_pattern
    /// [`keep_many`]: Self::keep_many
    pub async fn keep(&self, column: QuadColumn, keep: &Keep) -> Result<Self> {
        self.ensure_code_view("keep")?;
        let keep = &*keep.ascending();
        if keep.is_empty() {
            return Ok(self.empty_view());
        }
        if let Some(all) = self.settled_by_bounds(column, keep) {
            return Ok(if all { self.clone() } else { self.empty_view() });
        }
        // On a served view, a keep `keep_many` runs before one waiting plans
        // them all as `keep_many` does, over the rows beneath them, whether
        // or not a read ran them: there a subject set is located only as the
        // view's first keep. On any other view (by reference, with no index
        // or of a pattern no copy serves), it is located or searched beneath
        // waiting keeps, so planning again would build the view this keep
        // builds. Where a read ran them, this keep narrows
        // their run instead wherever planning again would only pass the rows
        // beneath them, every one tested again for the run's fewer: a keep
        // of a column no probe of the view in memory reads, kept now, or
        // keeps that all wait again as passes, which read as the run
        // narrowed does.
        // Boxed, the view and the keeps with it: `keep_many` keeps through
        // this function. The planned view is dropped before the run's keep,
        // so this future holds no view across it.
        if self.waits_past(column)
            && let Some(served) = Served::of(&self.quads)
        {
            if !served.passes(column)
                && let Some(run) = self.resolved_if_run()
            {
                return Box::pin(run.keep(column, keep)).await;
            }
            let mut keeps = self.waiting_keeps();
            keeps.push((column, keep.clone()));
            let count = keeps.len();
            let unkept = self.without_pending_keeps();
            let planned = Box::pin(async move { unkept.keep_many(&keeps).await }).await?;
            let Some(run) = self
                .resolved_if_run()
                .filter(|_| planned.waits_as_passes(count))
            else {
                return Ok(planned);
            };
            drop(planned);
            return Box::pin(run.keep(column, keep)).await;
        }
        // A subject range waiting for its run's move gives way to a keep the
        // served run searches: the range waits as a pass, as when the two are
        // kept together (`keep_many`), and this keep searches the rows
        // beneath it. So it does where a read ran the move, or the order of
        // the kept rows would depend on whether one did.
        if let Some(range) = self.waiting_moved_range()
            && self.served_searches(column, keep)
        {
            let unkept = self.without_pending_keeps();
            let passed = Box::pin(unkept.pass_waits(QuadColumn::S, range)).await?;
            return Box::pin(passed.keep(column, keep)).await;
        }
        // Waiting keeps a read has run over every row: keep their run.
        if let Some(run) = self.resolved_if_run() {
            return Box::pin(run.keep(column, keep)).await;
        }
        // A lookup waiting for the view's read runs first, over every code,
        // as it ran when called, and its run is kept for the view and its
        // clones: this keep narrows the rows it finds.
        if self.has_waiting_lookup() {
            let run = Box::pin(self.resolved()).await?;
            return Box::pin(run.keep(column, keep)).await;
        }
        // A served view's lookup that finds the kept rows in order waits for
        // the view's read, which may stop it at the rows it reaches.
        if !self.has_pending_keeps() && self.served_lookup_waits(column, keep) {
            return Ok(self.with_waiting_lookup(column, keep));
        }
        // A served view's subject range behind the run's key, asked now
        // whether its run moves to the base's rows of it: if so a lookup
        // waits, each read taking those rows, else the pass, as below.
        // Boxed: the move's searches would otherwise enlarge every keep's
        // future; told first, so neither a keep whose run stays unread nor
        // any other keep allocates it.
        if !self.has_pending_keeps()
            && let Some(told) = self.served_range_move(column, keep)
        {
            if !matches!(told, RunMove::Stays)
                && Box::pin(self.served_range_moves(told, keep)).await?
            {
                return Ok(self.with_waiting_lookup(column, keep));
            }
            return self.pass_waits(column, keep).await;
        }
        // A keep no pass answers runs now, on the rows before the waiting
        // keeps, and its view carries them; any other keep waits with them.
        let unkept = self.without_pending_keeps();
        // A subject set of a run whose ids are unread, located in the base.
        if let Some(kept) = unkept.located_keep(column, keep).await? {
            return Ok(self.carrying_pending_keeps(kept));
        }
        // A keep on another slot of a by-reference run, or a subject range
        // over a base sorted by subject, which the run is cut to, waits, the
        // run's ids unread, for a read to run it on the pattern's located
        // run; on file, a run few enough to read point by point is kept now,
        // and a range whose run's ids a read sorted is searched among them.
        let cut =
            matches!(keep, Keep::Range(..)) && self.quads.subject_sorted() && !unkept.ids_read();
        if (column != QuadColumn::S || cut)
            && unkept.run_pattern().is_some()
            && !unkept.read_by_points()?
        {
            return Ok(self.with_pending_keep(column, keep));
        }
        let first = !self.has_pending_keeps();
        if let Some(kept) = unkept
            .keep_without_pass(column, keep, first, usize::MAX)
            .await?
        {
            return Ok(self.carrying_pending_keeps(kept));
        }
        self.pass_waits(column, keep).await
    }

    /// [`keep`](Self::keep) answered by a pass over the view's rows: waiting
    /// with its other keeps, but where a served pass in memory reads the
    /// column through a probe of the component and none reads it, kept now,
    /// on the keeps' run.
    async fn pass_waits(&self, column: QuadColumn, keep: &Keep) -> Result<Self> {
        if Served::of(&self.quads).is_some_and(|served| !served.passes(column)) {
            return self.resolved().await?.keep_now(column, keep).await;
        }
        Ok(self.with_pending_keep(column, keep))
    }

    /// [`keep`](Self::keep) for several columns at once, the keeps planned
    /// together before any runs: settled first by the bounds
    /// ([`settled_keeps`](Self::settled_keeps)), a keep holding none of the
    /// view's codes answering the empty view before any other is looked up
    /// and one holding every code dropped, then applied in column order
    /// ([`in_column_order`]), each over the previous one's result, whatever
    /// the order given. So every order of a list keeping each column once
    /// reads alike (two keeps of one column run in the order given, keeping
    /// the same rows in either order), and a served view's subject set is
    /// kept before any keep that waits, located in the base as it is when
    /// kept first, but its subject range waits as a pass behind a later keep
    /// its run searches, its move not weighed
    /// ([`served_range_defers`](Self::served_range_defers)), as a later call
    /// of that keep leaves it. Keeps called one at a time read alike but
    /// behind a keep that ran when called: on a served view, those waiting
    /// are planned again with a keep this runs before them
    /// ([`keep`](Self::keep)). The keeps only a pass answers wait together,
    /// and a window or capped count of the view tests them all in one pass
    /// that stops at its last row, or at its cap.
    pub async fn keep_many(&self, keeps: &[(QuadColumn, Keep)]) -> Result<Self> {
        if keeps.is_empty() {
            return Ok(self.clone());
        }
        self.ensure_code_view("keep")?;
        let ordered = in_column_order(keeps);
        let Some(keeps) = self.settled_keeps(&ordered) else {
            return Ok(self.empty_view());
        };
        let mut view = self.clone();
        for (at, (column, keep)) in keeps.iter().enumerate() {
            // A served view's subject range before a keep its run searches
            // waits as a pass, its run's move not weighed: the search leaves
            // fewer rows than the whole run the move is weighed against.
            view = if view.served_range_defers(*column, keep, &keeps[at + 1..]) {
                Box::pin(view.pass_waits(*column, keep)).await?
            } else {
                view.keep(*column, keep).await?
            };
        }
        Ok(view)
    }

    /// The keep of this view, which no keep waits on, run when called: a
    /// served view's served too, in the index's order, or a subject set
    /// located in the base, in base order; any other view's searched, located
    /// or passed over its rows, in base order.
    async fn keep_now(&self, column: QuadColumn, keep: &Keep) -> Result<Self> {
        self.ensure_code_view("keep")?;
        if keep.is_empty() {
            return Ok(self.empty_view());
        }
        if let Some(all) = self.settled_by_bounds(column, keep) {
            return Ok(if all { self.clone() } else { self.empty_view() });
        }
        // A served view's keep: served too, in the index's order, or a
        // subject set located in the base, in base order.
        if let Some(kept) = self.served_keep(column, keep).await? {
            return Ok(kept);
        }
        // A subject set of a run whose ids are unread, located in the base.
        if let Some(kept) = self.located_keep(column, keep).await? {
            return Ok(kept);
        }
        match &self.quads.backend {
            Backend::InMemory(memory) => self.keep_in_memory(memory, column, keep).await,
            #[cfg(feature = "file-io")]
            Backend::File(base) => self.keep_file(base, column, keep).await,
        }
    }

    /// [`keep_now`](Self::keep_now) for several columns at once, applied in
    /// the order given (each over the previous one's result).
    async fn keep_many_now(&self, keeps: &[(QuadColumn, Keep)]) -> Result<Self> {
        let mut view = self.clone();
        for (column, keep) in keeps {
            view = view.keep_now(*column, keep).await?;
        }
        Ok(view)
    }

    /// [`keep_many`](Self::keep_many) for a probe's read that takes only the
    /// kept view's first `reach` rows (a window's `offset + limit`, a capped
    /// count's cap; `usize::MAX`: every row): the view it returns holds those
    /// rows, the kept view's first, and those past them a lookup found, or,
    /// where a served view's in-memory column has no probe for the pass,
    /// every kept row ([`passed`](Self::passed)), for the reader to cut.
    /// Every read takes the keeps in the order given (a probe's reads give
    /// them in column order, [`in_column_order`]), settled first by the
    /// bounds ([`settled_keeps`](Self::settled_keeps)), so a keep holding
    /// none of the view's codes reads nothing. A read of every row of a view
    /// no plan serves runs them when called
    /// ([`keep_many_now`](Self::keep_many_now)): its rows come in base order
    /// however its keeps are answered. A served view's keeps pick the order
    /// its rows come in, so every read of it, whole or not, answers them the
    /// one way, and a window is the whole read's rows from its offset: that
    /// way, and every other window's, takes first the keeps answered without
    /// a pass over the view's rows,
    /// in order (a subject set of a run whose ids are unread located in the
    /// base, as [`keep`](Self::keep) locates it, else
    /// [`keep_without_pass`](Self::keep_without_pass); a served view's
    /// subjects located only while no pass keep is before them, and its
    /// subject range left to the pass behind a later keep its run searches,
    /// as [`keep_many`](Self::keep_many) leaves it), the last,
    /// with no pass keep before it, found only as far as the code whose rows
    /// reach `reach` where its lookup finds them in order, then every other
    /// keep in one pass over its rows, which stops once `reach` rows are
    /// kept ([`passed`](Self::passed)); a reach of no row reads nothing. The
    /// pass runs in the order of the view the lookups leave (base order, or
    /// a served view's index's order), so its first `reach` rows are those
    /// the pass stops at.
    pub(in crate::store::query) async fn keep_reaching(
        &self,
        keeps: &[(QuadColumn, Keep)],
        reach: usize,
    ) -> Result<Self> {
        self.ensure_code_view("keep")?;
        let Some(keeps) = self.settled_keeps(keeps) else {
            return Ok(self.empty_view());
        };
        if reach == usize::MAX && Served::of(&self.quads).is_none() {
            return self.keep_many_now(&keeps).await;
        }
        // A read of no row keeps none, so it reads nothing.
        if reach == 0 {
            return Ok(self.empty_view());
        }
        let mut view = self.clone();
        let mut passes: Vec<(QuadColumn, &Keep)> = Vec::new();
        for (i, (column, keep)) in keeps.iter().enumerate() {
            // A keep may be settled by the bounds of the view those before
            // it leave.
            match view.settled_by_bounds(*column, keep) {
                Some(true) => continue,
                Some(false) => return Ok(self.empty_view()),
                None => {}
            }
            // A subject set of a run whose ids are unread, located in the
            // base as `keep` locates it.
            if let Some(kept) = view.located_keep(*column, keep).await? {
                view = kept;
                continue;
            }
            // A served view's subject range before a keep its run searches
            // is passed over the rows that search leaves, as `keep_many`
            // keeps it.
            if view.served_range_defers(*column, keep, &keeps[i + 1..]) {
                passes.push((*column, keep));
                continue;
            }
            // The last keep's lookup, no keep left to a pass before it, finds
            // rows nothing narrows after it, the kept view's: it may stop at
            // the reach.
            let last = i + 1 == keeps.len() && passes.is_empty();
            let bound = if last { reach } else { usize::MAX };
            match view
                .keep_without_pass(*column, keep, passes.is_empty(), bound)
                .await?
            {
                Some(kept) => view = kept,
                None => passes.push((*column, keep)),
            }
        }
        if passes.is_empty() {
            return Ok(view);
        }
        view.passed(&passes, reach).await
    }

    /// The keep of this view where no pass over its rows answers it: a
    /// served view's pinned code, a search of its run, or, `first` (no keep
    /// a pass answers before it), a keep on `p` or `o` behind its run's key
    /// listed from that slot's own index or its subjects located in the
    /// base, a search and a location stopping at `reach` kept rows where
    /// they find them in order
    /// ([`served_keep_without_pass`](Self::served_keep_without_pass)); an
    /// unserved view's searched or located in the sorted base, or on file
    /// read point by point at a small selection, else a keep on `p` or `o`
    /// listed from that slot's own index
    /// ([`listed_keep`](Self::listed_keep)), every kept row found. `None`
    /// where only a pass answers it.
    async fn keep_without_pass(
        &self,
        column: QuadColumn,
        keep: &Keep,
        first: bool,
        reach: usize,
    ) -> Result<Option<Self>> {
        if Served::of(&self.quads).is_some() {
            let found = self
                .served_keep_without_pass(column, keep, first, reach)
                .await?;
            return Ok(found.map(|(kept, _)| kept));
        }
        match &self.quads.backend {
            Backend::InMemory(memory) => {
                self.keep_without_pass_in_memory(memory, column, keep).await
            }
            #[cfg(feature = "file-io")]
            Backend::File(base) => self.keep_without_pass_file(base, column, keep).await,
        }
    }

    /// The rows of this view that every keep of `passes` admits, by one pass
    /// over them that stops once `reach` are kept: the first `reach` of
    /// them, every one for `usize::MAX`. A served view's are passed in the
    /// index's order and stay served
    /// ([`served_passed`](Self::served_passed)), every one of them a keep at
    /// a time ([`served_pass`](Self::served_pass)); where an in-memory column
    /// has no probe for either, its keep runs over every row as
    /// [`keep_now`](Self::keep_now) runs it. Any other view's are passed in
    /// base order.
    async fn passed(&self, passes: &[(QuadColumn, &Keep)], reach: usize) -> Result<Self> {
        if Served::of(&self.quads).is_some() {
            if reach < usize::MAX
                && let Some(kept) = self.served_passed(passes, reach).await?
            {
                return Ok(kept);
            }
            let mut view = self.clone();
            for (column, keep) in passes {
                // Boxed: a read that stops early keeps its future small.
                let kept = match Box::pin(view.served_pass(*column, keep)).await? {
                    Some(kept) => kept,
                    None => view.keep_now(*column, keep).await?,
                };
                view = kept;
            }
            return Ok(view);
        }
        match &self.quads.backend {
            Backend::InMemory(memory) => self.passed_in_memory(memory, passes, reach),
            #[cfg(feature = "file-io")]
            Backend::File(base) => self.passed_file(base, passes, reach).await,
        }
    }
}

/// `keeps` in column order, each with its codes ascending and unique
/// ([`Keep::ascending`]): the subject's first, then the predicate's, the
/// object's and the graph's, the keeps of one column in the order given.
/// The order [`keep_many`](VortexRdfStore::keep_many) and a probe's reads
/// run a list of keeps in, whatever its order, so every order of a list
/// keeping each column once takes one path: the subject's keep first, which
/// a served view or a by-reference run may locate in the base only while no
/// keep waits before it. Borrowed where `keeps` are so already.
pub(in crate::store::query) fn in_column_order(
    keeps: &[(QuadColumn, Keep)],
) -> Cow<'_, [(QuadColumn, Keep)]> {
    if keeps.is_sorted_by_key(|(column, _)| column.index())
        && keeps.iter().all(|(_, keep)| keep.is_ascending())
    {
        return Cow::Borrowed(keeps);
    }
    let mut ordered: Vec<_> = keeps
        .iter()
        .map(|(column, keep)| (*column, keep.ascending().into_owned()))
        .collect();
    ordered.sort_by_key(|(column, _)| column.index());
    Cow::Owned(ordered)
}

#[cfg(test)]
mod tests;
