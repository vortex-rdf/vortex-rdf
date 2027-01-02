//! The keep planner: the choices core makes between looking up the rows a
//! keep admits and passing over the rows a view or run selects to test
//! them, asked as a [`Question`] of plain facts and answered by [`decide`]
//! with a [`Pick`]. Each question is priced by its own rule ([`rules`]), at
//! rates measured for that choice alone ([`rates`]). The code that asks keeps
//! its own checks of whether a question applies, in the order it makes them,
//! and asks again where its facts change. One question's facts cost a
//! search to find, which [`moves_to_some_base`] spares a run no answer would
//! move, and a second asking of another a read of a run's statistics, which
//! [`locates_over_any_view`] spares a set of subjects whose answer no view
//! changes.
//!
//! The calibration test (`tests/same_path/calibration.rs`; CONTRIBUTING.md
//! says how to run it) checks the rates against the picks they lead to: it
//! times both sides of every question the same-path cases ask, under each
//! index set, read into memory and off its file.
//!
//! Three other choices of how a read goes are made where they apply, not
//! here: whether a probe's located run applies at all, the caps up to which
//! a selection's rows are read one by one, and whether a pass in memory
//! decodes a span of a column or reads its selected rows one by one.

pub(crate) mod rates;
mod rules;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod view_listing_tests;

use crate::observe::observe;
use rates::{CHECKED_ROW_ROWS, LOCATED_CODE_ROWS, PENDING_CODE_ROWS, SEARCHED_CODE_ROWS};
use rules::{
    cheaper_than_pass, copy_gap_declines, found_rows_cost_less, listing_pays, moves_to_base,
    relisting_pays, run_declines, searches_cost_less, view_listing_pays,
};
pub(crate) use rules::{locates_over_any_view, moves_to_some_base};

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
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum RunLookup {
    /// A search of the run the keep's slot orders: a set's codes, or a
    /// range's bounds.
    Searched,
    /// A set of subjects located in the subject-sorted base.
    Located,
}

/// What a keep that declines its search does instead, which the search is
/// weighed against ([`Question::MemorySearch`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum Declined {
    /// A pass over the selected rows.
    Pass,
    /// A pending compare of the selected rows, then the keep over its
    /// matches, by a search or a pass.
    Compare,
}

/// One choice between a lookup and a pass, with the facts its rule weighs.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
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
    ///
    /// [`set_is_located`]: rules::set_is_located
    #[cfg(feature = "file-io")]
    FileLocate { codes: usize, rows: usize },
    /// Whether a keep on the column that orders a run of `rows` rows of a
    /// file sorted by `(s, p, o, g)`, every earlier column constant over the
    /// run, is searched in that run rather than read point by point or
    /// passed (`query/keep/file.rs`): a set of `codes` codes, or a range
    /// (`None`), which is always searched. `Lookup` searches, `Pass`
    /// declines. Priced by [`set_is_located`], as a subject set's location
    /// is: each code is a bounded search through the column's chunk probes.
    ///
    /// [`set_is_located`]: rules::set_is_located
    #[cfg(feature = "file-io")]
    FileSearch { codes: Option<usize>, rows: usize },
    /// Whether a file's keep tests its `selected` rows by point reads at
    /// them rather than a pass over the splits holding them
    /// (`query/keep/file.rs`): up to [`POINT_KEEP_MAX_ROWS`] rows. `Lookup`
    /// reads points, `Pass` passes.
    ///
    /// [`POINT_KEEP_MAX_ROWS`]: rates::POINT_KEEP_MAX_ROWS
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

    /// The pick a test forces on this question, in place of its rule's. At
    /// random none for a run that no rule moves: to a subject range of as many
    /// rows of the quad table as the run has, which may hold its every row.
    #[cfg(test)]
    fn forced(&self) -> Option<Pick> {
        use crate::store::test_hooks::{forced_pick, random_picks};
        use std::hash::{DefaultHasher, Hash, Hasher};
        if let Some(seed) = random_picks() {
            if matches!(self, Self::RunToBase { base_rows, rows } if base_rows >= rows) {
                return None;
            }
            let mut hasher = DefaultHasher::new();
            (seed, self).hash(&mut hasher);
            let picks = [Pick::Lookup, Pick::Pass];
            return Some(picks[(hasher.finish() % 2) as usize]);
        }
        let (kind, pick) = forced_pick()?;
        (kind == self.kind()).then_some(pick)
    }
}

/// Answers `question` by its rule, and records for tests what it asked and
/// picked. Always inlined: each caller asks one kind of question, so its
/// copy folds to that question's rule.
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
        Question::FileLocate { codes, rows } => rules::set_is_located(codes, rows),
        #[cfg(feature = "file-io")]
        Question::FileSearch { codes, rows } => {
            codes.is_none_or(|codes| rules::set_is_located(codes, rows))
        }
        #[cfg(feature = "file-io")]
        Question::FilePoints { selected } => selected <= rates::POINT_KEEP_MAX_ROWS,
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
    #[cfg(test)]
    let pick = question.forced().unwrap_or(pick);
    observe!(Planned { question, pick });
    pick
}
