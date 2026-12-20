//! The keep planner: every choice core makes between looking up the rows a
//! keep admits and passing over the rows a view or run selects to test
//! them, asked as a [`Question`] of plain facts and answered by [`decide`]
//! with a [`Pick`]. Each question is priced by its own rule, at rates
//! measured for that choice alone ([`rates`]). The code that asks keeps its
//! own checks of whether a question applies, in the order it makes them,
//! and asks again where its facts change.

pub(crate) mod rates;
#[cfg(test)]
mod tests;

use crate::observe::observe;
use crate::store::view::selection::SCATTERED_POINT_READ_MAX_ROWS;
use rates::{
    CHECKED_ROW_ROWS, GAP_VIEW_ROWS_PER_TEST_ROW, KEEP_DECODE_ROWS_PER_ID, LOCATED_CODE_ROWS,
    LOCATED_TEST_ROWS, PASS_FIXED_ROWS, SEARCHED_CODE_ROWS, SEARCHED_TEST_ROWS,
    WHOLE_COLUMN_SEARCH_READS,
};
#[cfg(feature = "file-io")]
use rates::{LOCATED_SET_ROWS_PER_CODE, POINT_KEEP_MAX_ROWS};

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
    /// (`query/served/keep.rs`). `Lookup` searches, `Pass` passes. Priced by
    /// [`cheaper_than_pass`] at [`SEARCHED_CODE_ROWS`] a code.
    ServedSearch { codes: usize, rows: usize },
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
    /// Whether a located run of `rows` rows with keeps left to test is
    /// longer than a checked run is read row by row, `gap_rows`
    /// (`query/located/keep.rs`): past them, not at them. `Lookup` declines
    /// the run for the general match whatever its keeps, `Pass` goes on to
    /// [`RunDecline`](Self::RunDecline).
    RunLength { rows: u64, gap_rows: u64 },
    /// Whether the general match looks up a keep that a located run of
    /// `rows` rows would test, in `lookups` lookups of kind `lookup`, for
    /// less than the run's test (`query/located/keep.rs`): on a `copy`
    /// index's run only while it looks them up rather than pass over the
    /// `view_rows` rows of its view, the `checked` rows of that view whose
    /// checks it reads first counted in. `Lookup` declines the keep to the
    /// general match, `Pass` tests it on the run. Priced by
    /// [`run_declines`].
    RunDecline {
        lookups: usize,
        lookup: RunLookup,
        copy: bool,
        view_rows: u64,
        checked: u64,
        rows: u64,
    },
    /// Whether a keep on the column that orders a window of `window_rows`
    /// rows of the sorted base, a column of `column_rows` rows, is searched
    /// in that window rather than left to what `declined` does over the
    /// `selected` rows (`query/keep/memory.rs`): a set of `codes` codes, or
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
    /// Whether a file's keep tests its `selected` rows by point reads at
    /// them rather than a pass over the splits holding them
    /// (`query/keep/file.rs`): up to [`POINT_KEEP_MAX_ROWS`] rows. `Lookup`
    /// reads points, `Pass` passes.
    #[cfg(feature = "file-io")]
    FilePoints { selected: usize },
}

impl Question {
    /// The question's variant name, as tests read it off the record.
    #[cfg(test)]
    pub(crate) fn kind(&self) -> &'static str {
        match self {
            Self::ServedSearch { .. } => "ServedSearch",
            Self::ServedLocate { .. } => "ServedLocate",
            Self::LocatedRowsRead { .. } => "LocatedRowsRead",
            Self::RunLength { .. } => "RunLength",
            Self::RunDecline { .. } => "RunDecline",
            Self::MemorySearch { .. } => "MemorySearch",
            #[cfg(feature = "file-io")]
            Self::FileLocate { .. } => "FileLocate",
            #[cfg(feature = "file-io")]
            Self::FilePoints { .. } => "FilePoints",
        }
    }
}

/// Answers `question` by its rule, and records for tests what it asked and
/// picked.
#[inline]
pub(crate) fn decide(question: Question) -> Pick {
    let lookup = match question {
        Question::ServedSearch { codes, rows } => {
            cheaper_than_pass(codes, SEARCHED_CODE_ROWS, rows)
        }
        Question::ServedLocate { subjects, rows } => {
            cheaper_than_pass(subjects, LOCATED_CODE_ROWS, rows)
        }
        Question::LocatedRowsRead { located, view_rows } => {
            cheaper_than_pass(located, CHECKED_ROW_ROWS, view_rows)
        }
        Question::RunLength { rows, gap_rows } => rows > gap_rows,
        Question::RunDecline {
            lookups,
            lookup,
            copy,
            view_rows,
            checked,
            rows,
        } => run_declines(lookups, lookup, copy, view_rows, checked, rows),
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
        Question::FilePoints { selected } => selected <= POINT_KEEP_MAX_ROWS,
    };
    let pick = if lookup { Pick::Lookup } else { Pick::Pass };
    observe!(Planned { question, pick });
    pick
}

// ── A served view (`query/served/keep.rs`) ──────────────────────────────

/// Whether `lookups` lookups costing `cost` rows of the pass each cost less
/// than a pass over the view's `rows` rows, its fixed cost included. The
/// costs are about twice what a lookup was measured to cost against the
/// pass, in memory and on file (a search over views of 1,000 to 32,000
/// rows, a location over runs of 21,153 and 212,342), so a lookup taken
/// beats the pass by a margin: a search allows 16 codes plus one per 512
/// rows, a location 32 subjects plus one per 256.
fn cheaper_than_pass(lookups: usize, cost: usize, rows: usize) -> bool {
    lookups.saturating_mul(cost) <= rows.saturating_add(PASS_FIXED_ROWS)
}

// ── A located run (`query/located/keep.rs`) ─────────────────────────────

/// Whether `lookups` of the general match, at `per_lookup` rows of a
/// located run's test each ([`SEARCHED_TEST_ROWS`], [`LOCATED_TEST_ROWS`],
/// or what a test forced on this thread), cost less than the run's test of
/// its `rows` rows.
fn lookups_cost_less(lookups: usize, per_lookup: u64, rows: u64) -> bool {
    #[cfg(test)]
    let per_lookup = crate::store::test_hooks::forced_lookup_test_rows().unwrap_or(per_lookup);
    (lookups as u64).saturating_mul(per_lookup) < rows
}

/// Whether the general match finds the rows a located run's keep admits,
/// in `lookups` lookups of kind `lookup`, for less than the run's test of
/// its `rows` rows ([`lookups_cost_less`]: [`SEARCHED_TEST_ROWS`] a search,
/// [`LOCATED_TEST_ROWS`] a subject located). On a copy index's run
/// (`copy`), whose view the general match serves, only while it looks the
/// keep up rather than pass over the rows of its view, `view_rows`
/// ([`cheaper_than_pass`]: [`SEARCHED_CODE_ROWS`] a code searched,
/// [`LOCATED_CODE_ROWS`] a subject located), as that pass costs more than
/// the run's test: by copy, over a predicate's 99,999 rows kept to 256 to
/// 1,024 objects, 1.5 to 1.9 times on file and 5.4 to 5.8 in memory. The
/// rows a location reads in every graph, where the view binds one
/// ([`CHECKED_ROW_ROWS`]), are not known before it searches for them: the
/// run declines as though they fit the pass, and the general match passes
/// over a view whose kept subjects hold more rows in other graphs. The
/// general match reads the checks of a gap run's view first, `checked`
/// rows, which the lookups are weighed with
/// ([`GAP_VIEW_ROWS_PER_TEST_ROW`] rows read a row of the test).
fn run_declines(
    lookups: usize,
    lookup: RunLookup,
    copy: bool,
    view_rows: u64,
    checked: u64,
    rows: u64,
) -> bool {
    let (per_lookup, per_pass) = match lookup {
        RunLookup::Searched => (SEARCHED_TEST_ROWS, SEARCHED_CODE_ROWS),
        RunLookup::Located => (LOCATED_TEST_ROWS, LOCATED_CODE_ROWS),
    };
    let view = usize::try_from(view_rows).unwrap_or(usize::MAX);
    let tested = rows.saturating_sub(checked / GAP_VIEW_ROWS_PER_TEST_ROW);
    (!copy || cheaper_than_pass(lookups, per_pass, view))
        && lookups_cost_less(lookups, per_lookup, tested)
}

// ── In memory (`query/keep/memory.rs`) ──────────────────────────────────

/// Whether searching a window of `window_rows` rows (a run of the sorted
/// base that the keep's column orders, of a column of `column_rows` rows)
/// for the rows a keep admits costs less than what `declined` does over the
/// `selected` rows: a range (`codes`: `None`) is always two lower bounds; a
/// set's `codes` searches, one per code, are counted in probe reads against
/// a pass that reads each row through the probe up to
/// [`SCATTERED_POINT_READ_MAX_ROWS`] rows, one probe read (`value_at`) a
/// row, and decodes them when wider, a probe read costing
/// [`KEEP_DECODE_ROWS_PER_ID`] decoded rows. A code costs
/// [`WHOLE_COLUMN_SEARCH_READS`] against a pass over an id list, which only
/// the whole column holds, else ⌊log2 window⌋ + 1, one at each step of a
/// bounded search.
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
    let over_ids = window_rows == column_rows && selected < column_rows;
    let per_code = match declined {
        Declined::Pass if over_ids => WHOLE_COLUMN_SEARCH_READS,
        _ => window_rows.max(1).ilog2() as usize + 1,
    };
    let searches = codes.saturating_mul(per_code);
    let pass = if selected as u64 <= SCATTERED_POINT_READ_MAX_ROWS {
        selected
    } else {
        selected / KEEP_DECODE_ROWS_PER_ID
    };
    searches < pass
}

// ── On file (`query/keep/file.rs`) ──────────────────────────────────────

/// Whether a set of `codes` codes on the subject column is looked up code by
/// code over a selection of `rows` rows rather than streamed: while it has at
/// most one code per [`LOCATED_SET_ROWS_PER_CODE`] rows, rounded up, so at
/// least one code over any non-empty selection.
#[cfg(feature = "file-io")]
fn set_is_located(codes: usize, rows: usize) -> bool {
    codes <= rows.div_ceil(LOCATED_SET_ROWS_PER_CODE)
}
