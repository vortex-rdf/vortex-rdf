//! A subject keep located in the base rather than tested at the view's rows:
//! the base is sorted by subject, so each kept subject's rows are one run of
//! it, found by binary search, and narrowed to the codes the view's terms
//! pin behind the subject the same way ([`Backend::located_subjects`]). The
//! kept view is a view on the base, an exact selection read in base order
//! ([`located_view`](VortexRdfStore::located_view)). Two views take it:
//!
//! - a served view's whole run whose index sorts the subject behind another
//!   key (`?p??` by `index:posg`), where finding the rows in the index would
//!   cost a search a row (`query/served/keep.rs`);
//! - a by-reference index's whole run, whose ids a match leaves pending with
//!   no plan to read them through: it keeps the subjects' rows without
//!   reading any of the run's ids ([`located_keep`](VortexRdfStore::located_keep)).
//!
//! Either way the rows' only cost is the subjects' lookups, which a set too
//! large to cost less than a pass over the view's rows declines
//! ([`Question::ServedLocate`]). On file a chunk whose encoding the probes
//! decline is found only when a search reaches it, and the location gives
//! up there ([`Located`]).

use std::ops::Range;

use vortex_buffer::Buffer;

use super::Keep;
use super::SortedColumn;
use crate::error::Result;
use crate::observe::observe;
use crate::store::layouts::{Prepared, QuadPattern, TermRef};
use crate::store::query::planner::{Question, decide};
use crate::store::schema::{QuadColumn, TermCode};
use crate::store::view::selection::{RowSelection, ViewSelection};
use crate::store::{Backend, VortexRdfStore};
use crate::zone_stats::zone_map::eq_on_bounds;

/// The code each column holds over every row of a view, where its terms pin
/// one, by the column's `(s, p, o, g)` position.
pub(in crate::store::query) type Pins = [Option<TermCode>; 4];

/// What a location of subjects in the base found
/// ([`Backend::located_subjects`]).
pub(in crate::store::query) enum Located {
    /// The base rows located, ascending.
    Rows(Vec<u64>),
    /// No location, whatever a read reaches: a base not sorted by subject,
    /// a column without probes, or, where a column is pinned past the
    /// base's prefix, runs whose rows would cost more to read than the pass,
    /// or a search or a read of that column the probes cannot answer.
    Declined,
    /// A search reached a file chunk whose encoding the probes decline,
    /// found only there, behind no column pinned past the prefix, so how
    /// many subjects were located first depends on how far the read reaches.
    GaveUp,
}

/// The columns `pins` pins past the base's prefix behind the subject, each
/// beside its code: those after the first of the predicate, object and
/// graph it leaves free (the graph of `?p?g`, past its free object). A
/// location reads them at its runs' rows, which may leave some of those
/// rows out, so only without them do the runs hold the view's rows alone,
/// the first subjects' first ([`Backend::located_subjects`]).
pub(in crate::store::query) fn pinned_past_prefix(
    pins: &Pins,
) -> impl Iterator<Item = (QuadColumn, TermCode)> + '_ {
    [QuadColumn::P, QuadColumn::O, QuadColumn::G]
        .into_iter()
        .skip_while(|column| pins[column.index()].is_some())
        .filter_map(|column| pins[column.index()].map(|code| (column, code)))
}

impl VortexRdfStore {
    /// [`keep`](Self::keep) of a subject set of a view whose run's ids are
    /// pending with no plan to read them through (a by-reference index's
    /// whole run, its match naming its pattern): the rows of the kept
    /// subjects located in the base from the codes the pattern pins
    /// ([`Backend::located_subjects`]), as a view on the base in base order,
    /// none of the run's ids read. `None` declines to the keep over the
    /// run's ids: any other keep or view, a run of unknown width, a pattern
    /// binding the subject or a term the layout gives no code, or a set too
    /// large for its lookups to cost less than a pass over the run.
    pub(in crate::store::query) async fn located_keep(
        &self,
        column: QuadColumn,
        keep: &Keep,
    ) -> Result<Option<Self>> {
        let (QuadColumn::S, Keep::Set(codes)) = (column, keep) else {
            return Ok(None);
        };
        let ViewSelection::Pending {
            ids,
            matches: Some(named),
        } = &self.quads.selection
        else {
            return Ok(None);
        };
        if self.quads.served_component().is_some() {
            return Ok(None);
        }
        let Some(view_rows) = ids.width_if_known() else {
            return Ok(None);
        };
        let locate = Question::ServedLocate {
            subjects: codes.len(),
            rows: view_rows,
        };
        if !decide(locate).is_lookup() {
            return Ok(None);
        }
        let pattern = named.pattern.as_pattern();
        if pattern.subject.is_some() {
            return Ok(None);
        }
        let Some(pins) = self.pattern_pins(pattern).await? else {
            return Ok(None);
        };
        let located = self
            .quads
            .backend
            .located_subjects(&pins, codes.as_slice(), view_rows, usize::MAX)
            .await?;
        // Every subject is searched, whatever a read reaches, so a location
        // that gives up declines like one that never ran.
        Ok(match located {
            Located::Rows(rows) => Some(self.located_view(rows)),
            Located::Declined | Located::GaveUp => None,
        })
    }

    /// The codes `pattern`'s bound terms pin, by position: resolved again, a
    /// dictionary search per term, though the match that named the pattern
    /// resolved them once. A graph every base quad is in, which that match
    /// dropped, pins nothing. `None` where a term has no code, or where the
    /// layout proves the pattern unmatchable, for the caller's pass, which
    /// finds no row: neither arises for a view whose match left its ids
    /// pending, as that match resolved every term.
    pub(super) async fn pattern_pins(&self, pattern: QuadPattern<'_>) -> Result<Option<Pins>> {
        let Prepared::Codes(prepared) = self.layout.prepare_pattern(pattern).await? else {
            return Ok(None);
        };
        let mut pins: Pins = [None; 4];
        for term in pattern.bound_roles() {
            let Some(code) = prepared.probe_code(term)? else {
                return Ok(None);
            };
            pins[term.role().index()] = Some(code);
        }
        if let Some(graph) = pattern.graph
            && let Some((min, max)) = self.quads.backend.column_bounds(QuadColumn::G)
            && let Some(code) = prepared.probe_code(TermRef::Graph(graph))?
            && eq_on_bounds(min, max, code) == Some(true)
        {
            pins[QuadColumn::G.index()] = None;
        }
        Ok(Some(pins))
    }

    /// The view on the base a located keep leaves: the base rows `rows`
    /// (ascending) as an exact selection, read in base order, or the empty
    /// view for none. Every located row passes the view's terms, so a file's
    /// filter is resolved, its pinned codes kept for the reads by id.
    pub(in crate::store::query) fn located_view(&self, rows: Vec<u64>) -> Self {
        if rows.is_empty() {
            return self.empty_view();
        }
        self.on_base_rows(RowSelection::from_ids(Buffer::from(rows)))
    }

    /// This served view's rows as a view on the base, read in base order:
    /// their ids, read off the index and sorted, as the exact selection a
    /// location of the same rows leaves ([`located_view`](Self::located_view)).
    pub(in crate::store::query) async fn served_on_base(&self) -> Result<Self> {
        let rows = self.quads.materialized_selection().await?;
        Ok(self.on_base_rows(rows))
    }

    /// The view on the base over `rows`, every one passing the view's terms:
    /// a file's filter resolved, its pinned codes kept for the reads by id.
    fn on_base_rows(&self, rows: RowSelection) -> Self {
        let selection = ViewSelection::Exact(rows);
        self.derived(self.quads.with_selection(selection).with_filter_resolved())
    }
}

impl Backend {
    /// The base rows whose subject is one of `codes` (ascending and unique)
    /// and that hold every code of `pins`, ascending, located in the base,
    /// which is sorted by subject: the base rows of each subject the pinned
    /// prefix behind it leaves ([`subject_runs`]), those holding the codes
    /// pinned past that prefix (a bound graph) read off the base at them.
    /// With no column pinned past the prefix, the first subjects' rows once
    /// they hold `reach` (`usize::MAX`: every subject's): the first rows of
    /// the whole location. [`Located::Declined`] for the pass: a base not
    /// sorted by subject, a column without probes, or, where a column is
    /// pinned past the prefix, runs whose rows would cost more to read than
    /// testing the view's `view_rows` ([`Question::LocatedRowsRead`]), since
    /// they hold the subjects' rows in every graph, not the view's alone, or
    /// a search or read there the probes cannot answer. [`Located::GaveUp`]
    /// where, with no column pinned past the prefix, a search reaches a file
    /// chunk without a probe.
    pub(in crate::store::query) async fn located_subjects(
        &self,
        pins: &Pins,
        codes: &[TermCode],
        view_rows: usize,
        reach: usize,
    ) -> Result<Located> {
        #[cfg(test)]
        if crate::store::test_hooks::forced_location_declines() == Some(true) {
            return Ok(Located::Declined);
        }
        let Some((subjects, behind)) = self.subject_columns(pins) else {
            return Ok(Located::Declined);
        };
        let (columns, past): (Vec<QuadColumn>, Vec<TermCode>) = pinned_past_prefix(pins).unzip();
        // Behind no column pinned past the prefix every row of a run is the
        // view's, so the runs may stop at the reach; a column pinned past it
        // is checked at the runs' rows, which may leave some out.
        let reach = if columns.is_empty() {
            reach
        } else {
            usize::MAX
        };
        let Some(runs) = subject_runs(&subjects, &behind, codes, reach).await? else {
            // Searched to the last subject behind a column pinned past the
            // prefix, the location gives up alike for every read.
            return Ok(if columns.is_empty() {
                Located::GaveUp
            } else {
                Located::Declined
            });
        };
        // The base rows the subjects' runs hold.
        let located: usize = runs.iter().map(|run| (run.end - run.start) as usize).sum();
        // A column pinned past the prefix is read at every row the runs
        // hold, whether the view holds it or not.
        if !columns.is_empty()
            && !decide(Question::LocatedRowsRead { located, view_rows }).is_lookup()
        {
            return Ok(Located::Declined);
        }
        // Sized once: a list grown as it fills copies at each growth.
        let mut rows: Vec<u64> = Vec::with_capacity(located);
        for run in &runs {
            rows.extend(run.clone());
        }
        if !columns.is_empty() && !rows.is_empty() {
            let Some(values) = self.base_codes_at(&columns, &rows).await? else {
                return Ok(Located::Declined);
            };
            // `retain` visits the rows once, in order: `i` is each one's index.
            let mut i = 0;
            rows.retain(|_| {
                let kept = past.iter().zip(&values).all(|(&code, at)| at[i] == code);
                i += 1;
                kept
            });
        }
        observe!(SubjectsLocated(located));
        Ok(Located::Rows(rows))
    }

    /// The base's columns a location of subjects searches: its subjects,
    /// and each column `pins` pins behind them in base order, beside its
    /// code. `None` where no subject is located: a base not sorted by
    /// subject, or a column without probes.
    fn subject_columns(
        &self,
        pins: &Pins,
    ) -> Option<(SortedColumn<'_>, Vec<(SortedColumn<'_>, TermCode)>)> {
        if !self.sorted_by_subject() {
            return None;
        }
        let subjects = self.sorted_column(QuadColumn::S)?;
        let behind = [QuadColumn::P, QuadColumn::O, QuadColumn::G]
            .into_iter()
            .map_while(|column| pins[column.index()].map(|code| (column, code)))
            .map(|(column, code)| Some((self.sorted_column(column)?, code)))
            .collect::<Option<Vec<_>>>()?;
        Some((subjects, behind))
    }

    /// Whether a location of subjects in the base may answer behind `pins`,
    /// as far as is known before it runs ([`subject_columns`]): on file a
    /// chunk without a probe is found only once a search crosses it.
    ///
    /// [`subject_columns`]: Self::subject_columns
    pub(in crate::store::query) fn may_locate_subjects(&self, pins: &Pins) -> bool {
        self.subject_columns(pins).is_some()
    }

    /// Whether the base's rows are sorted by subject, then by predicate,
    /// object and graph: what lets a subject keep locate them.
    fn sorted_by_subject(&self) -> bool {
        match self {
            Backend::InMemory(memory) => crate::store::array::subject_sorted(&memory.base),
            #[cfg(feature = "file-io")]
            Backend::File(base) => base.file.quads_sorted(),
        }
    }

    /// The base's `column`, searched through its cached probes: the base
    /// array's in memory, the quad table's chunk probes on file. `None` for a
    /// column without probes.
    fn sorted_column(&self, column: QuadColumn) -> Option<SortedColumn<'_>> {
        match self {
            Backend::InMemory(memory) => memory
                .probes
                .by_name(&memory.base, column.name())
                .flatten()
                .map(|probe| SortedColumn::Memory(probe.probe())),
            #[cfg(feature = "file-io")]
            Backend::File(base) => {
                base.file
                    .column_chunks(column.name())
                    .map(|chunks| SortedColumn::File {
                        chunks,
                        file: &base.file,
                    })
            }
        }
    }

    /// The base's `columns` at the base rows `rows`, one code buffer per
    /// column in that order, read through their cached probes: point by
    /// point on file ([`file_point_codes`]). `None` for a column without
    /// probes.
    ///
    /// [`file_point_codes`]: crate::store::scan::file_reads::file_point_codes
    async fn base_codes_at(
        &self,
        columns: &[QuadColumn],
        rows: &[u64],
    ) -> Result<Option<Vec<Buffer<TermCode>>>> {
        match self {
            Backend::InMemory(memory) => {
                let indices: Vec<usize> = rows.iter().map(|&row| row as usize).collect();
                Ok(columns
                    .iter()
                    .map(|column| {
                        let probe = memory
                            .probes
                            .by_name(&memory.base, column.name())
                            .flatten()?;
                        let mut codes = vec![0; rows.len()];
                        probe.probe().read_at(&indices, &mut codes);
                        Some(Buffer::from(codes))
                    })
                    .collect())
            }
            #[cfg(feature = "file-io")]
            Backend::File(base) => {
                let names: Vec<&str> = columns.iter().map(|column| column.name()).collect();
                crate::store::scan::file_reads::file_point_codes(
                    &base.file,
                    &names,
                    None,
                    rows.to_vec(),
                )
                .await
            }
        }
    }
}

/// The base rows of each subject of `codes` (ascending and unique) in a base
/// sorted by subject, searched in its `subjects` column and narrowed by the
/// codes the columns of `behind` hold behind the subject in base order (a
/// prefix of the predicate, object and graph: the predicate of `?p??`), as
/// one run per subject that holds rows, ascending, until they hold `reach`
/// rows: each code's run found by binary search through the base's probes,
/// then each pinned column's inside the run before it. `None` where a search
/// reaches a file chunk without a probe ([`Located::GaveUp`]).
async fn subject_runs(
    subjects: &SortedColumn<'_>,
    behind: &[(SortedColumn<'_>, TermCode)],
    codes: &[TermCode],
    reach: usize,
) -> Result<Option<Vec<Range<u64>>>> {
    let mut runs = Vec::new();
    let mut held = 0;
    for &code in codes {
        if held >= reach {
            break;
        }
        let Some(mut run) = subjects.bounds(code).await? else {
            return Ok(None);
        };
        for (column, code) in behind {
            if run.is_empty() {
                break;
            }
            let Some(narrowed) = column.bounds_in(run.clone(), *code).await? else {
                return Ok(None);
            };
            run = narrowed;
        }
        if !run.is_empty() {
            held += (run.end - run.start) as usize;
            runs.push(run);
        }
    }
    Ok(Some(runs))
}
