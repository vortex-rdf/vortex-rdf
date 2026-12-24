//! The keep planner: the choices core makes between looking up the rows a
//! keep admits and passing over the rows a view or run selects to test
//! them, asked as a [`Question`] of plain facts and answered by [`decide`]
//! with a [`Pick`]. Each question is priced by its own rule, at rates
//! measured for that choice alone ([`rates`]). The code that asks keeps its
//! own checks of whether a question applies, in the order it makes them,
//! and asks again where its facts change. One question's facts cost a
//! search to find, which [`moves_to_some_base`] spares a run no answer would
//! move, and a second asking of another a read of a run's statistics, which
//! [`locates_over_any_view`] spares a set of subjects whose answer no view
//! changes.
//!
//! Three other choices of how a read goes are made where they apply, not
//! here: whether a probe's located run applies at all, the caps up to which
//! a selection's rows are read one by one, and whether a pass in memory
//! decodes a span of a column or reads its selected rows one by one.

pub(crate) mod rates;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod view_listing_tests;

use crate::observe::observe;
use crate::store::view::selection::SCATTERED_POINT_READ_MAX_ROWS;
use rates::{
    BASE_ROW_TEST_ROWS, CHECKED_ROW_ROWS, DECODED_PASS_FIXED_READS, DECODED_ROWS_PER_READ,
    FOUND_ROW_TEST_ROWS, GAP_SERVE_TEST_ROWS, LISTED_CODE_TEST_ROWS, LISTED_ROW_TEST_ROWS,
    LOCATED_CODE_ROWS, LOCATED_TEST_ROWS, MOVED_RUN_FIXED_ROWS, PASS_FIXED_ROWS,
    PROBED_PASS_FIXED_READS, PROJECTED_SEARCHES, SEARCHED_CODE_ROWS, SEARCHED_TEST_ROWS,
    WHOLE_COLUMN_SEARCH_READS,
};
use rates::{FOUND_ROW_ROWS_IN_MEMORY, FOUND_ROW_ROWS_ON_FILE, FOUND_RUN_ROWS, PENDING_CODE_ROWS};
#[cfg(feature = "file-io")]
use rates::{
    PARALLEL_ROWS_PER_CODE, PASS_SETUP_CODES, POINT_KEEP_MAX_ROWS, POINT_ROWS_PER_CODE,
    SPLIT_PASS_ROWS, SPLIT_ROWS_PER_CODE,
};

/// What [`decide`] picks for a [`Question`]: the side its rule prices as
/// the lookup, or the pass that lookup is weighed against. Each question
/// says what the two mean for it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Pick {
    /// The lookup: the keep's rows searched, located, read or listed, or a
    /// located run's keep declined to the general match, which looks it up.
    Lookup,
    /// The pass: the keep tested at every row it covers.
    Pass,
}

impl Pick {
    /// Whether this is [`Pick::Lookup`].
    pub(crate) fn is_lookup(self) -> bool {
        self == Self::Lookup
    }
}

/// How the general match would look up a keep that a located run declines
/// ([`Question::RunDecline`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RunLookup {
    /// A search of the run the keep's slot orders: a set's codes, or a
    /// range's bounds.
    Searched,
    /// A set of subjects located in the subject-sorted base.
    Located,
}

/// What a keep that declines its search does instead, which the search is
/// weighed against ([`Question::MemorySearch`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Declined {
    /// A pass over the selected rows.
    Pass,
    /// A pending compare of the selected rows, then the keep over its
    /// matches, by a search or a pass.
    Compare,
}

/// One choice between a lookup and a pass, with the facts its rule weighs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Question {
    /// Whether a set of `codes` codes on the slot a served view's run sorts
    /// is searched in that run rather than tested over its `rows` rows
    /// (`query/served/keep.rs`), `pending` where no read has found the run's
    /// rows yet, so the rows each code's search finds are checked too.
    /// `Lookup` searches, `Pass` passes. Priced by [`cheaper_than_pass`] at
    /// [`SEARCHED_CODE_ROWS`] a code, and [`PENDING_CODE_ROWS`] more where
    /// `pending`.
    ServedSearch {
        codes: usize,
        rows: usize,
        pending: bool,
    },
    /// Whether a set of `subjects` subjects is located in the subject-sorted
    /// base rather than tested over the view's `rows` rows
    /// (`query/served/keep.rs`, `query/keep/subjects.rs`). `Lookup` locates,
    /// `Pass` passes. Priced by [`cheaper_than_pass`] at
    /// [`LOCATED_CODE_ROWS`] a subject.
    ServedLocate { subjects: usize, rows: usize },
    /// Whether the `located` base rows of the located subjects' runs are read
    /// at the columns the view pins past the base's prefix, rather than the
    /// keep tested over the view's `view_rows` rows (`query/keep/subjects.rs`).
    /// `Lookup` reads them, `Pass` passes. Priced by [`cheaper_than_pass`]
    /// at [`CHECKED_ROW_ROWS`] a row.
    LocatedRowsRead { located: usize, view_rows: usize },
    /// Whether a lookup of a served view whose run's rows are pending (its
    /// graph check in memory, its location on file) checks the `found` rows
    /// its searches found, in `runs` runs, alone, rather than finding the
    /// run's rows whole, its `rows` rows checked once and kept for the
    /// view's later reads, and cutting them (`query/served.rs`): `on_file`
    /// for a file's view. `Lookup` checks the rows found, `Pass` the run.
    /// Priced by [`found_rows_cost_less`].
    FoundRowsCheck {
        found: u64,
        runs: usize,
        rows: u64,
        on_file: bool,
    },
    /// Whether a located run of `rows` rows with keeps left to test is
    /// longer than a checked run is read row by row, `gap_rows`
    /// (`query/located/keep.rs`): past them, not at them. `Lookup` declines
    /// the run for the general match whatever its keeps, `Pass` goes on to
    /// [`RunDecline`](Self::RunDecline).
    RunLength { rows: u64, gap_rows: u64 },
    /// Whether the general match looks up a keep that a located run of
    /// `rows` rows would test, in `lookups` lookups of kind `lookup`, for
    /// less than the run's test (`query/located/keep/decline.rs`): on a `copy`
    /// index's run only while it looks them up rather than pass over the
    /// `view_rows` rows of its view, or, asked again of a gap run's set of
    /// subjects, the run's rows its statistics leave it to read. `Lookup`
    /// declines the keep to the
    /// general match, `Pass` tests it on the run. Priced by
    /// [`run_declines`]. A set on the slot a copy index's gap run sorts asks
    /// [`CopyGapDecline`](Self::CopyGapDecline) instead.
    RunDecline {
        lookups: usize,
        lookup: RunLookup,
        copy: bool,
        view_rows: u64,
        rows: u64,
    },
    /// Whether the general match serves a set of `codes` codes on the slot
    /// a copy index's gap run sorts, its searches finding `found` rows, for
    /// less than the run's test of the `rows` rows the set spans
    /// (`query/located/keep/decline.rs`): only while it searches them rather
    /// than pass over the `view_rows` rows of its view, whose rows are pending.
    /// `Lookup` declines the set to the general match, `Pass` tests it on
    /// the run. Priced by [`copy_gap_declines`].
    CopyGapDecline {
        codes: usize,
        found: u64,
        view_rows: u64,
        rows: u64,
    },
    /// Whether a copy index's located run of `rows` rows, left to test a
    /// subject range, moves to the range's `base_rows` rows of the quad table
    /// sorted by subject, checked there at the columns its pattern binds
    /// (`query/located/keep.rs`). `Lookup` moves, `Pass` tests the range on
    /// the run. Priced by [`moves_to_base`].
    RunToBase { base_rows: u64, rows: u64 },
    /// Whether a keep on the column that orders a window of `window_rows`
    /// rows of the sorted base, a column of `column_rows` rows, is searched
    /// in that window rather than left to what `declined` does over the
    /// `selected` rows (`query/keep/memory/`): a set of `codes` codes, or
    /// a range (`None`), which is always searched. `Lookup` searches,
    /// `Pass` declines. Priced by [`searches_cost_less`].
    MemorySearch {
        codes: Option<usize>,
        window_rows: usize,
        column_rows: usize,
        selected: usize,
        declined: Declined,
    },
    /// Whether a set of `codes` codes on the subject column of a file sorted
    /// by subject is located code by code over a selection of `rows` rows
    /// rather than streamed (`query/keep/file.rs`). `Lookup` locates, `Pass`
    /// streams. Priced by [`set_is_located`].
    #[cfg(feature = "file-io")]
    FileLocate { codes: usize, rows: usize },
    /// Whether a keep on the column that orders a run of `rows` rows of a
    /// file sorted by `(s, p, o, g)`, every earlier column constant over the
    /// run, is searched in that run rather than read point by point or
    /// passed (`query/keep/file.rs`): a set of `codes` codes, or a range
    /// (`None`), which is always searched. `Lookup` searches, `Pass`
    /// declines. Priced by [`set_is_located`], as a subject set's location
    /// is: each code is a bounded search through the column's chunk probes.
    #[cfg(feature = "file-io")]
    FileSearch { codes: Option<usize>, rows: usize },
    /// Whether a file's keep tests its `selected` rows by point reads at
    /// them rather than a pass over the splits holding them
    /// (`query/keep/file.rs`): up to [`POINT_KEEP_MAX_ROWS`] rows. `Lookup`
    /// reads points, `Pass` passes.
    #[cfg(feature = "file-io")]
    FilePoints { selected: usize },
    /// Whether a set or range on `p` or `o` of a located run of `rows` rows,
    /// a slot the run neither binds nor sorts, is listed from its codes' own
    /// runs in that slot's own index (a copy whose key leads with it, else
    /// its reference index) rather than tested over the run, for a window
    /// reaching `reach` of the run's matches (`usize::MAX`: all of them)
    /// whose test reads `first` rows at least (`query/located/listed.rs`):
    /// `codes` counts the codes the listing searches, a set's, a range's or
    /// 2 for a range's one slice. Asked before the first search, and after
    /// each with the first `searched` codes' runs having listed `listed`
    /// rows, which past a checked run's `gap_rows` end the listing. `Lookup`
    /// lists, `Pass` tests. Priced by [`listing_pays`].
    Listing {
        codes: usize,
        searched: usize,
        listed: u64,
        rows: u64,
        reach: usize,
        first: u64,
        gap_rows: u64,
    },
    /// Whether a window that a [`Listing`](Self::Listing) left to test a
    /// set or range on a reference run, its listing searching `codes` codes
    /// (2 for a range's slice), having tested the first `tested` of its
    /// `rows` rows, lists the rest of them now (`query/located/listed.rs`):
    /// the codes' searches while they are not yet searched (`listed`:
    /// `None`), then the listing of the rows they list. `Lookup` relists,
    /// `Pass` keeps testing. Priced by [`relisting_pays`].
    Relisting {
        codes: usize,
        listed: Option<u64>,
        tested: u64,
        rows: u64,
    },
    /// Whether a set or range on `p` or `o` is listed for a view from its
    /// codes' own runs in that slot's own index rather than tested over the
    /// view's `rows` rows (`query/located/listed.rs`), by a served pass where
    /// `served`: `codes` counts the codes the listing searches, a set's, a
    /// range's or 2 for a range's one slice. Asked before the first search,
    /// and after each with the `searched` codes' runs listing `listed` rows
    /// between them. `Lookup` lists, `Pass` passes. Priced by
    /// [`view_listing_pays`].
    ViewListing {
        codes: usize,
        searched: usize,
        listed: u64,
        rows: usize,
        served: bool,
    },
}

impl Question {
    /// The question's variant name, as tests read it off the record.
    #[cfg(test)]
    pub(crate) fn kind(&self) -> &'static str {
        match self {
            Self::ServedSearch { .. } => "ServedSearch",
            Self::ServedLocate { .. } => "ServedLocate",
            Self::LocatedRowsRead { .. } => "LocatedRowsRead",
            Self::FoundRowsCheck { .. } => "FoundRowsCheck",
            Self::RunToBase { .. } => "RunToBase",
            Self::RunLength { .. } => "RunLength",
            Self::RunDecline { .. } => "RunDecline",
            Self::CopyGapDecline { .. } => "CopyGapDecline",
            Self::MemorySearch { .. } => "MemorySearch",
            Self::FileLocate { .. } => "FileLocate",
            Self::FileSearch { .. } => "FileSearch",
            Self::FilePoints { .. } => "FilePoints",
            Self::Listing { .. } => "Listing",
            Self::Relisting { .. } => "Relisting",
            Self::ViewListing { .. } => "ViewListing",
        }
    }
}

/// Answers `question` by its rule, and records for tests what it asked and
/// picked. Always inlined: each caller asks one kind of question, so its
/// copy folds to that question's rule, as a direct call to the rule would;
/// called out of line, the match cost a listed probe about 230 instructions.
#[inline(always)]
pub(crate) fn decide(question: Question) -> Pick {
    let lookup = match question {
        Question::ServedSearch {
            codes,
            rows,
            pending,
        } => {
            let checked = if pending { PENDING_CODE_ROWS } else { 0 };
            cheaper_than_pass(codes, SEARCHED_CODE_ROWS + checked, rows)
        }
        Question::ServedLocate { subjects, rows } => {
            cheaper_than_pass(subjects, LOCATED_CODE_ROWS, rows)
        }
        Question::LocatedRowsRead { located, view_rows } => {
            cheaper_than_pass(located, CHECKED_ROW_ROWS, view_rows)
        }
        Question::FoundRowsCheck {
            found,
            runs,
            rows,
            on_file,
        } => found_rows_cost_less(found, runs, rows, on_file),
        Question::RunLength { rows, gap_rows } => rows > gap_rows,
        Question::RunDecline {
            lookups,
            lookup,
            copy,
            view_rows,
            rows,
        } => run_declines(lookups, lookup, copy, view_rows, rows),
        Question::CopyGapDecline {
            codes,
            found,
            view_rows,
            rows,
        } => copy_gap_declines(codes, found, view_rows, rows),
        Question::RunToBase { base_rows, rows } => moves_to_base(base_rows, rows),
        Question::MemorySearch {
            codes,
            window_rows,
            column_rows,
            selected,
            declined,
        } => searches_cost_less(codes, window_rows, column_rows, selected, declined),
        #[cfg(feature = "file-io")]
        Question::FileLocate { codes, rows } => set_is_located(codes, rows),
        #[cfg(feature = "file-io")]
        Question::FileSearch { codes, rows } => {
            codes.is_none_or(|codes| set_is_located(codes, rows))
        }
        #[cfg(feature = "file-io")]
        Question::FilePoints { selected } => selected <= POINT_KEEP_MAX_ROWS,
        Question::Listing {
            codes,
            searched,
            listed,
            rows,
            reach,
            first,
            gap_rows,
        } => listed <= gap_rows && listing_pays(codes, searched, listed, rows, reach, first),
        Question::Relisting {
            codes,
            listed,
            tested,
            rows,
        } => relisting_pays(codes, listed, tested, rows),
        Question::ViewListing {
            codes,
            searched,
            listed,
            rows,
            served,
        } => view_listing_pays(codes, searched, listed, rows, served),
    };
    let pick = if lookup { Pick::Lookup } else { Pick::Pass };
    observe!(Planned { question, pick });
    pick
}

// ── A served view (`query/served/keep.rs`) ──────────────────────────────

/// Whether `lookups` lookups costing `cost` rows of the pass each cost less
/// than a pass over the view's `rows` rows, its fixed cost included. A
/// search and a location are each priced inside the range one was measured
/// to cost against the pass (over runs of 31,776 and 212,342 rows, in
/// memory and on file), so at its limit a lookup costs about what the pass
/// does. Each allows 64 lookups plus one per 128 rows.
fn cheaper_than_pass(lookups: usize, cost: usize, rows: usize) -> bool {
    lookups.saturating_mul(cost) <= rows.saturating_add(PASS_FIXED_ROWS)
}

/// Whether checking the `found` rows a lookup found over a pending run, in
/// `runs` runs, alone costs less than the run's whole check of its `rows`
/// rows, in rows of that check: a row found at
/// [`FOUND_ROW_ROWS_ON_FILE`] on file (`on_file`), where it is read point
/// by point and the run by range, and [`FOUND_ROW_ROWS_IN_MEMORY`] in
/// memory, and each run found at [`FOUND_RUN_ROWS`] more.
fn found_rows_cost_less(found: u64, runs: usize, rows: u64, on_file: bool) -> bool {
    let per_row = if on_file {
        FOUND_ROW_ROWS_ON_FILE
    } else {
        FOUND_ROW_ROWS_IN_MEMORY
    };
    found
        .saturating_mul(per_row)
        .saturating_add((runs as u64).saturating_mul(FOUND_RUN_ROWS))
        < rows
}

// ── A located run (`query/located/keep.rs`, `keep/decline.rs`) ──────────

/// What `lookups` of the general match cost, in rows of a located run's
/// test, at `per_lookup` each ([`SEARCHED_TEST_ROWS`],
/// [`LOCATED_TEST_ROWS`], or what a test forced on this thread).
fn lookups_test_rows(lookups: usize, per_lookup: u64) -> u64 {
    #[cfg(test)]
    let per_lookup = crate::store::test_hooks::forced_lookup_test_rows().unwrap_or(per_lookup);
    (lookups as u64).saturating_mul(per_lookup)
}

/// Whether the general match finds the rows a located run's keep admits,
/// in `lookups` lookups of kind `lookup`, for less than the run's test of
/// its `rows` rows ([`lookups_test_rows`]: [`SEARCHED_TEST_ROWS`] a search,
/// [`LOCATED_TEST_ROWS`] a subject located). On a copy index's run
/// (`copy`), whose view the general match serves, only while it looks the
/// keep up rather than pass over the rows of its view, `view_rows`
/// ([`looks_up_rather_than_pass`]), as that pass costs more than
/// the run's test: by copy, over a predicate's 99,999 rows kept to 256 to
/// 1,024 objects, 1.5 to 1.9 times on file and 5.4 to 5.8 in memory. The
/// rows a location reads in every graph, where the view binds one
/// ([`CHECKED_ROW_ROWS`]), are not known before it searches for them: the
/// run declines as though they fit the pass, and the general match passes
/// over a view whose kept subjects hold more rows in other graphs. On a
/// copy index's gap run the general match checks the graph only at the rows
/// its locations find, so a set of subjects is weighed as on an exact run,
/// then, unless any view would locate it ([`locates_over_any_view`]), again
/// with the run's rows its statistics leave it to read as `view_rows`,
/// which its test reads; a set on the slot that run sorts is weighed by
/// [`copy_gap_declines`].
fn run_declines(lookups: usize, lookup: RunLookup, copy: bool, view_rows: u64, rows: u64) -> bool {
    let per_lookup = match lookup {
        RunLookup::Searched => SEARCHED_TEST_ROWS,
        RunLookup::Located => LOCATED_TEST_ROWS,
    };
    (!copy || looks_up_rather_than_pass(lookups, lookup, view_rows))
        && lookups_test_rows(lookups, per_lookup) < rows
}

/// Whether the general match looks up `lookups` keeps of kind `lookup` on a
/// copy index's run rather than pass over the `view_rows` rows of its view
/// ([`cheaper_than_pass`]: [`SEARCHED_CODE_ROWS`] a code searched,
/// [`LOCATED_CODE_ROWS`] a subject located).
fn looks_up_rather_than_pass(lookups: usize, lookup: RunLookup, view_rows: u64) -> bool {
    let per_pass = match lookup {
        RunLookup::Searched => SEARCHED_CODE_ROWS,
        RunLookup::Located => LOCATED_CODE_ROWS,
    };
    let view = usize::try_from(view_rows).unwrap_or(usize::MAX);
    cheaper_than_pass(lookups, per_pass, view)
}

/// Whether the general match locates `lookups` subjects on a copy index's
/// run rather than pass over its view, whatever rows the view holds:
/// whether it would over a view of none ([`looks_up_rather_than_pass`]). A
/// gap run that declines a set of subjects reads its statistics, to weigh
/// the set again over the rows its zones leave it to read, only where this
/// fails.
pub(crate) fn locates_over_any_view(lookups: usize) -> bool {
    looks_up_rather_than_pass(lookups, RunLookup::Located, 0)
}

/// Whether the general match finds the rows a set on the slot a copy
/// index's gap run sorts admits for less than the run's test of the `rows`
/// rows the set spans: it searches the set's `codes` codes in its view's
/// run, whose rows are pending, only while that costs less than a pass over
/// the view's `view_rows` rows ([`cheaper_than_pass`] at
/// [`SEARCHED_CODE_ROWS`] and [`PENDING_CODE_ROWS`] a code, as
/// [`Question::ServedSearch`] prices it), and checks the graph at the
/// `found` rows its searches find. Its serve costs [`GAP_SERVE_TEST_ROWS`]
/// rows of the run's test, [`SEARCHED_TEST_ROWS`] a code (or what a test
/// forced on this thread) and [`FOUND_ROW_TEST_ROWS`] a row found.
fn copy_gap_declines(codes: usize, found: u64, view_rows: u64, rows: u64) -> bool {
    let view = usize::try_from(view_rows).unwrap_or(usize::MAX);
    cheaper_than_pass(codes, SEARCHED_CODE_ROWS + PENDING_CODE_ROWS, view)
        && GAP_SERVE_TEST_ROWS
            .saturating_add(lookups_test_rows(codes, SEARCHED_TEST_ROWS))
            .saturating_add(found.saturating_mul(FOUND_ROW_TEST_ROWS))
            < rows
}

/// Whether checking a subject range's `base_rows` rows of the quad table,
/// at [`BASE_ROW_TEST_ROWS`] rows of a located run's test each and
/// [`MOVED_RUN_FIXED_ROWS`] more, costs less than the run's test of its
/// `rows` rows. A keep the run searched that the moved rows test instead
/// (a range, or a set of one code, on the slot the run sorts) is not
/// counted: its test adds about a row of the run's test to each row moved,
/// so a move costs at most about 7/6 of staying.
fn moves_to_base(base_rows: u64, rows: u64) -> bool {
    base_rows
        .saturating_mul(BASE_ROW_TEST_ROWS)
        .saturating_add(MOVED_RUN_FIXED_ROWS)
        < rows
}

/// Whether a copy index's located run of `rows` rows moves to any subject
/// range's rows of the quad table: whether it would to none of them, which
/// cost least ([`Question::RunToBase`]). The run's range is searched for in
/// the quad table, and the question asked, only where this holds.
pub(crate) fn moves_to_some_base(rows: u64) -> bool {
    moves_to_base(0, rows)
}

// ── In memory (`query/keep/memory/mod.rs`) ──────────────────────────────

/// Whether searching a window of `window_rows` rows (a run of the sorted
/// base that the keep's column orders, of a column of `column_rows` rows)
/// for the rows a keep admits costs less than what `declined` does over the
/// `selected` rows: a range (`codes`: `None`) is always two lower bounds; a
/// set's `codes` searches, one per code, are counted in probe reads against
/// a pass that reads its rows through the probe up to
/// [`SCATTERED_POINT_READ_MAX_ROWS`] rows, at one probe read a row and
/// [`PROBED_PASS_FIXED_READS`] more, and decodes them when wider, at
/// [`DECODED_ROWS_PER_READ`] decoded rows a read and
/// [`DECODED_PASS_FIXED_READS`] more. A code costs
/// [`WHOLE_COLUMN_SEARCH_READS`] against a pass over an id list, which only
/// the whole column holds and which is priced by its rows alone, as that
/// rate was measured; else ⌊log2 window⌋ + 1, one at each step of a bounded
/// search.
///
/// The whole column's encoding also searches a pass over every row, or a
/// pending compare's rows, but their declines cost less than an id list's
/// pass, so their searches keep the bounded price. Over a BSBM-shaped base of
/// 3.37 M rows, a pass over every row took 1.1 ns a row, where one over a
/// predicate's id list took 3.6 ns or more; and a pattern's compare took 0.05
/// to 1.6 ms, where the pass over its rows is priced at about 10 ms.
fn searches_cost_less(
    codes: Option<usize>,
    window_rows: usize,
    column_rows: usize,
    selected: usize,
    declined: Declined,
) -> bool {
    let Some(codes) = codes else {
        return true;
    };
    let id_list =
        declined == Declined::Pass && window_rows == column_rows && selected < column_rows;
    let per_code = if id_list {
        WHOLE_COLUMN_SEARCH_READS
    } else {
        window_rows.max(1).ilog2() as usize + 1
    };
    let searches = codes.saturating_mul(per_code);
    let (rows, fixed) = if selected as u64 <= SCATTERED_POINT_READ_MAX_ROWS {
        (selected, PROBED_PASS_FIXED_READS)
    } else {
        (selected / DECODED_ROWS_PER_READ, DECODED_PASS_FIXED_READS)
    };
    searches < if id_list { rows } else { rows + fixed }
}

// ── On file (`query/keep/file.rs`) ──────────────────────────────────────

/// Whether a set of `codes` codes on the subject column is looked up code by
/// code over a selection of `rows` rows rather than declined: while it has
/// no more codes than the cheaper of the keeps a decline leaves is worth in
/// codes located. Point reads are worth one per [`POINT_ROWS_PER_CODE`] rows;
/// a pass [`PASS_SETUP_CODES`], one per [`SPLIT_ROWS_PER_CODE`] of the first
/// [`SPLIT_PASS_ROWS`] rows and one per [`PARALLEL_ROWS_PER_CODE`] past them.
/// Point reads are the cheaper below 3,072 rows, within their reach
/// ([`POINT_KEEP_MAX_ROWS`]). A selection that small but dense in its splits
/// is passed rather than read point by point, so fewer of its codes are
/// located than its pass would pay for.
///
/// A set on the column that orders a file run of `rows` rows is searched in
/// the run, rather than declined, on the same terms
/// ([`Question::FileSearch`]).
#[cfg(feature = "file-io")]
fn set_is_located(codes: usize, rows: usize) -> bool {
    let points = rows.div_ceil(POINT_ROWS_PER_CODE);
    let pass = PASS_SETUP_CODES
        + rows.min(SPLIT_PASS_ROWS) / SPLIT_ROWS_PER_CODE
        + rows.saturating_sub(SPLIT_PASS_ROWS) / PARALLEL_ROWS_PER_CODE;
    codes <= points.min(pass)
}

// ── A reference run's set or range, listed (`query/located/listed.rs`) ──

/// Whether listing a keep's `codes` codes, whose runs list `listed`
/// rows between them, costs less than the run's test of the `tested` rows
/// it reads ([`LISTED_CODE_TEST_ROWS`] a code, [`LISTED_ROW_TEST_ROWS`] a
/// row listed, or what a test forced on this thread). Over 604 reads
/// (counts, whole reads and windows of 1 to 1,000 rows, in memory and on
/// file) of a tree's, BSBM's and a generated store's predicate runs of
/// 10,000 to 336,255 rows, kept to 1 to 16,384 of their objects, each at
/// its fastest of five runs, the rule took 328 ms, and 362 ms weighing a
/// row listed at 8 rows of the test, which tests sets this rule lists: one
/// class's 100,000 rows of BSBM's 336,255, counted, listed in a fifth to a
/// quarter of the test's time, and 16 classes' 100,602 rows in 0.6 to 0.8.
fn listing_costs_less(codes: usize, listed: u64, tested: u64) -> bool {
    let (per_code, per_row) = (LISTED_CODE_TEST_ROWS, LISTED_ROW_TEST_ROWS);
    #[cfg(test)]
    let (per_code, per_row) =
        crate::store::test_hooks::forced_listing_test_rows().unwrap_or((per_code, per_row));
    (codes as u64)
        .saturating_mul(per_code)
        .saturating_add(listed.saturating_mul(per_row))
        < tested
}

/// Whether listing a keep of `codes` codes on a located run of `rows` rows
/// costs less than the run's test for a window reaching `reach` of its
/// matches (`usize::MAX`: all of them), its first `searched` codes' runs
/// having listed `listed` rows ([`listing_costs_less`]): weighed before the
/// first search, and after each with the rows listed so far, or from the
/// [`PROJECTED_SEARCHES`]th on with those the codes not yet searched would
/// list at the same rate. The test reads the run in order and stops at the
/// window's last kept row, having read at least its first block, of `first`
/// rows: the kept rows taken as spread evenly, as many as the rows listed,
/// and at least one a code, a window short of them all reads its share of
/// the run. A listing this ends has spent its searches alone, its row ids
/// read after the last: fewer than its codes, which cost less than the test
/// where the listing began.
fn listing_pays(
    codes: usize,
    searched: usize,
    listed: u64,
    rows: u64,
    reach: usize,
    first: u64,
) -> bool {
    let listed = match searched < PROJECTED_SEARCHES {
        true => listed,
        false => listed.saturating_mul(codes as u64) / searched as u64,
    };
    let kept = listed.max(codes as u64).max(1);
    let tested = (reach as u64).saturating_mul(rows) / kept;
    listing_costs_less(codes, listed, tested.max(first).min(rows))
}

/// Whether a window that [`listing_pays`] left to test a keep of `codes`
/// codes on a reference run, having read the first `tested` of the run's
/// `rows` rows without filling, takes its next step to list the rest of
/// them instead: while the codes are not yet searched (`listed`: `None`),
/// their searches, once the test has cost more rows than they do; once
/// they have shown the rows their runs list, the listing, once the test has
/// cost more than all of it. Either step is taken only while it costs less
/// than the rest of the run's test. That estimate takes the rows the codes
/// list as all in the run, so a keep the run rarely holds would have the
/// window read the whole run; this way a window costs about twice the
/// cheaper of its test and the listing at most, and the rows of the block
/// it reads past a step.
fn relisting_pays(codes: usize, listed: Option<u64>, tested: u64, rows: u64) -> bool {
    let rest = rows.saturating_sub(tested);
    match listed {
        None => listing_costs_less(codes, 0, tested) && listing_costs_less(codes, 0, rest),
        Some(listed) => {
            listing_costs_less(codes, listed, tested) && listing_costs_less(0, listed, rest)
        }
    }
}

// ── A view's set or range, listed (`query/located/listed.rs`) ───────────

/// Whether listing a keep's `codes` codes for a view, the runs of the
/// first `searched` listing `listed` rows between them, costs no more than
/// a pass over the view's `rows` rows, its fixed cost included: a served
/// pass's ([`PASS_FIXED_ROWS`]) where `served`, else an unserved one's
/// ([`VIEW_PASS_FIXED_ROWS`](rates::VIEW_PASS_FIXED_ROWS))
/// ([`VIEW_LISTED_CODE_ROWS`](rates::VIEW_LISTED_CODE_ROWS) a code,
/// [`VIEW_LISTED_ROW_ROWS`](rates::VIEW_LISTED_ROW_ROWS) a row listed, or
/// what a test forced on this thread): weighed before the first search,
/// and after each with the rows listed so far, or from the
/// [`PROJECTED_SEARCHES`]th on with those the codes not yet searched would
/// list at the same rate.
fn view_listing_pays(
    codes: usize,
    searched: usize,
    listed: u64,
    rows: usize,
    served: bool,
) -> bool {
    let (per_code, per_row) = (rates::VIEW_LISTED_CODE_ROWS, rates::VIEW_LISTED_ROW_ROWS);
    #[cfg(test)]
    let (per_code, per_row) =
        crate::store::test_hooks::forced_view_listing_rows().unwrap_or((per_code, per_row));
    let listed = match searched < PROJECTED_SEARCHES {
        true => listed,
        false => listed.saturating_mul(codes as u64) / searched as u64,
    };
    let fixed = match served {
        true => PASS_FIXED_ROWS as u64,
        false => rates::VIEW_PASS_FIXED_ROWS,
    };
    (codes as u64)
        .saturating_mul(per_code)
        .saturating_add(listed.saturating_mul(per_row))
        <= (rows as u64).saturating_add(fixed)
}
