//! A served view's [`keep`](VortexRdfStore::keep), served too: the rows it
//! keeps, in the index's order, found by the cheapest access path the view's
//! sort keys and the keep's column leave ([`ServedKeys`]), so the rows
//! tested are those that can pass rather than every row the view covers.
//!
//! 1. A column the view's terms pin holds one code over the view: the keep
//!    keeps the view as it is, or nothing.
//! 2. The column the view's run is sorted by (the first sort key after the
//!    pinned ones: the object of `?p??`, the subject of `?po?` and `??o?`)
//!    is searched: each kept code's rows are a run of the view's run, found
//!    by binary search ([`Served::searched`]).
//! 3. A subject, which `index:posg` sorts behind the object, is located in
//!    the base, which is sorted by subject: each kept subject's rows found by
//!    binary search and narrowed to the view's pinned codes, then mapped onto
//!    the index by binary search ([`Served::located_subjects`]).
//! 4. Any other keep, and a set too large for its lookups to cost less than
//!    the pass ([`cheaper_than_pass`]), tests every row the view covers
//!    ([`Served::admitted`]).

use std::ops::Range;

use super::{Backend, Served};
use crate::error::Result;
use crate::observe::observe;
use crate::store::indexes::{LiveRows, Needles, ServedKeys, ServedRows, ServedSpan};
use crate::store::query::keep::Keep;
use crate::store::schema::{QuadColumn, RowId, TermCode};
use crate::store::{MemoryBase, VortexRdfStore};

/// What testing every row a served view covers costs whatever its rows, in
/// rows of the pass: setting up the column's read and building the test.
const PASS_FIXED_ROWS: usize = 8192;

/// What one code of a set costs searched in the view's run, in rows of the
/// pass: a binary search of the run for each of its bounds, through the
/// copy's probes.
const SEARCHED_CODE_ROWS: usize = 512;

/// What one subject, and one of its located rows, costs located in the base
/// and found in the copy, in rows of the pass: binary searches of the base
/// for the subject and each pinned column, a point read of each free key,
/// and a binary search of the run for each.
const LOCATED_CODE_ROWS: usize = 2048;

/// Whether `lookups` lookups costing `cost` rows of the pass each cost less
/// than a pass over the view's `rows` rows, its fixed cost included. The
/// costs are about twice what a lookup was measured to cost against the
/// pass, over views of 1,000 to 32,000 rows in memory and on file, so a
/// lookup taken beats the pass by a margin: a search allows 16 codes plus
/// one per 512 rows, a location 4 plus one per 2,048.
fn cheaper_than_pass(lookups: usize, cost: usize, rows: usize) -> bool {
    lookups.saturating_mul(cost) <= rows.saturating_add(PASS_FIXED_ROWS)
}

impl VortexRdfStore {
    /// [`keep`](Self::keep) of a served view, served too: its rows whose
    /// `column` code the keep admits, in its index's order, kept on the plan
    /// with their row ids unsorted, by the first access path that answers
    /// (see the module docs): the pinned code, a search of the view's run, a
    /// location of the kept subjects in the base, else a pass testing every
    /// row the view covers. None kept is the empty view. `None` for a view
    /// no plan serves, or an in-memory one whose column neither the base's
    /// code cache nor the component's probes read.
    pub(in crate::store::query) async fn served_keep(
        &self,
        column: QuadColumn,
        keep: &Keep,
    ) -> Result<Option<Self>> {
        let Some(served) = Served::of(&self.quads) else {
            return Ok(None);
        };
        let keys = served.keys();
        if let Some(code) = keys.pinned(column) {
            observe!(ServedKeepPinned);
            return Ok(Some(if keep.admits(code) {
                self.clone()
            } else {
                self.empty_view()
            }));
        }
        let rows = served.span_len().await?;
        if rows == 0 {
            return Ok(Some(self.empty_view()));
        }
        if keys.sorted() == Some(column) {
            if let Some(kept) = served.searched(column, keep, rows).await? {
                observe!(ServedKeepSearched(kept.len()));
                return self.served_kept(&served, kept).map(Some);
            }
        } else if let (QuadColumn::S, Keep::Set(codes)) = (column, keep)
            && let Some(kept) = served
                .located_subjects(keys, codes.as_slice(), rows)
                .await?
        {
            return self.served_kept(&served, kept).map(Some);
        }
        let test = keep.test(rows);
        let Some(kept) = served.admitted(column, |code| test.admits(code)).await? else {
            return Ok(None);
        };
        observe!(ServedKeepPass(rows));
        self.served_kept(&served, LiveRows::Kept(kept)).map(Some)
    }
}

impl Served<'_> {
    /// The view's live rows whose `column` code the keep admits, `column`
    /// being the one its run is sorted by ([`ServedKeys::sorted`]): each of a
    /// set's codes a run of the rows the view covers, a range one, found by
    /// binary search through the index's probes (the component's in memory,
    /// the child's cached chunk probes on file, which read only the leaves
    /// the searches cross), then the view's rows inside them
    /// (`rows_in_runs`). On file an unlocated run is located first. `None`
    /// declines to the pass: a set whose searches would not cost less than
    /// testing the view's `rows` ([`cheaper_than_pass`]), or a column without
    /// probes.
    async fn searched(
        &self,
        column: QuadColumn,
        keep: &Keep,
        rows: usize,
    ) -> Result<Option<LiveRows>> {
        let needles = match keep {
            Keep::Range(lo, hi) => Needles::Range(*lo, *hi),
            Keep::Set(codes) if cheaper_than_pass(codes.len(), SEARCHED_CODE_ROWS, rows) => {
                Needles::Set(codes.as_slice())
            }
            Keep::Set(_) => return Ok(None),
        };
        let deleted = self.deleted();
        match &self.backend {
            Backend::Memory { plan, .. } => {
                let Some(runs) = plan.sorted_runs(column, plan.span().extent(), needles) else {
                    return Ok(None);
                };
                plan.rows_in_runs(deleted, &runs).map(Some)
            }
            #[cfg(feature = "file-io")]
            Backend::File { base, plan } => {
                let span = plan.located_span(deleted).await?;
                let Some(runs) = plan
                    .sorted_runs(&base.file, column, span.extent(), needles)
                    .await?
                else {
                    return Ok(None);
                };
                plan.rows_in_runs(&base.file, &span, deleted, &runs)
                    .await
                    .map(Some)
            }
        }
    }

    /// The view's live rows whose subject is one of `codes`, located in the
    /// base, which is sorted by subject: each subject's run found by binary
    /// search, narrowed by the codes the view pins behind the subject in base
    /// order (the predicate of `?p??`), each live row's codes of the view's
    /// free keys read off the base (a row whose code differs from one the
    /// view pins is left out), and the rows holding those quads found in the
    /// index by binary search inside the rows the view covers (`rows_of`),
    /// the ones it does not hold left out. Only those searches touch the rows
    /// the view covers (on file an unlocated run is located first). `None`
    /// declines to the pass: more codes, or located rows, than cost less to
    /// look up than testing the view's `rows` ([`cheaper_than_pass`]), a base
    /// not sorted by subject, or a column without probes.
    async fn located_subjects(
        &self,
        keys: ServedKeys,
        codes: &[TermCode],
        rows: usize,
    ) -> Result<Option<LiveRows>> {
        if !cheaper_than_pass(codes.len(), LOCATED_CODE_ROWS, rows) {
            return Ok(None);
        }
        let behind: Vec<(QuadColumn, TermCode)> = [QuadColumn::P, QuadColumn::O, QuadColumn::G]
            .into_iter()
            .map_while(|column| keys.pinned(column).map(|code| (column, code)))
            .collect();
        let free = keys.free();
        let deleted = self.deleted();
        let live = |runs: &[Range<u64>]| -> Vec<u64> {
            runs.iter()
                .flat_map(Range::clone)
                .filter(|&row| deleted.is_none_or(|d| !d.value(row as usize)))
                .collect()
        };
        match &self.backend {
            Backend::Memory { memory, plan } => {
                let Some(runs) = memory_subject_rows(memory, codes, &behind) else {
                    return Ok(None);
                };
                let located = rows_in(&runs);
                if !cheaper_than_pass(located, LOCATED_CODE_ROWS, rows) {
                    return Ok(None);
                }
                let base_rows = live(&runs);
                let Some(values) = free
                    .iter()
                    .map(|&column| memory_codes_at(memory, column, &base_rows))
                    .collect::<Option<Vec<_>>>()
                else {
                    return Ok(None);
                };
                let keyed = keyed_quads(keys, &values, &base_rows);
                let span = plan.span();
                let Some(found) = plan.rows_of(deleted, span.extent(), free, &keyed) else {
                    return Ok(None);
                };
                observe!(ServedKeepLocated(located));
                Ok(Some(LiveRows::Kept(within_span(span, found))))
            }
            #[cfg(feature = "file-io")]
            Backend::File { base, plan } => {
                use crate::store::scan::{file_reads, subject_runs};

                let file = &base.file;
                let Some(runs) = subject_runs::locate_subject_rows(file, codes, &behind).await?
                else {
                    return Ok(None);
                };
                let located = rows_in(&runs);
                if !cheaper_than_pass(located, LOCATED_CODE_ROWS, rows) {
                    return Ok(None);
                }
                let base_rows = live(&runs);
                let mut values = Vec::with_capacity(free.len());
                for column in free {
                    let Some(handle) = file.column_chunks(column.name()) else {
                        return Ok(None);
                    };
                    let read = match base_rows.as_slice() {
                        [] => Some(Vec::new()),
                        rows => file_reads::values_at(file, &handle, rows).await?,
                    };
                    let Some(read) = read else {
                        return Ok(None);
                    };
                    values.push(read);
                }
                let keyed = keyed_quads(keys, &values, &base_rows);
                let span = plan.located_span(deleted).await?;
                let Some(found) = plan
                    .rows_of(file, deleted, span.extent(), free, &keyed)
                    .await?
                else {
                    return Ok(None);
                };
                observe!(ServedKeepLocated(located));
                Ok(Some(LiveRows::Kept(within_span(&span, found))))
            }
        }
    }
}

/// How many rows `runs` hold.
fn rows_in(runs: &[Range<u64>]) -> usize {
    runs.iter().map(|run| (run.end - run.start) as usize).sum()
}

/// The base rows `rows` as the quads a plan finds in its index (`rows_of`):
/// each row's codes of the view's free keys ([`ServedKeys::free`]), in key
/// order (`values` holding each free key's column at the rows), beside its
/// row id, sorted by those codes. A row whose code differs from one the view
/// pins (a bound graph, which no copy sorts ahead of the subject) is left
/// out.
fn keyed_quads(
    keys: ServedKeys,
    values: &[Vec<TermCode>],
    rows: &[u64],
) -> Vec<([TermCode; 4], RowId)> {
    let free = keys.free();
    let mut keyed: Vec<([TermCode; 4], RowId)> = rows
        .iter()
        .enumerate()
        .filter(|&(i, _)| {
            free.iter()
                .zip(values)
                .all(|(&column, codes)| keys.pinned(column).is_none_or(|code| codes[i] == code))
        })
        .map(|(i, &row)| {
            let mut codes = [0; 4];
            for (k, column) in values.iter().enumerate() {
                codes[k] = column[i];
            }
            (codes, row)
        })
        .collect();
    keyed.sort_unstable();
    keyed
}

/// Those of `found` (rows of the index inside `span`'s extent, ascending)
/// that `span` covers: all of a range's, the kept rows' among them.
fn within_span(span: &ServedSpan, found: ServedRows) -> ServedRows {
    match span {
        ServedSpan::Range(_) => found,
        ServedSpan::Kept(kept) => found.among(kept),
    }
}

/// The base rows of each subject of `codes` (ascending and unique) in an
/// in-memory base sorted by subject, narrowed by `behind` (codes of the
/// columns after the subject in base order, a prefix of them), as one run per
/// subject that holds rows, ascending: each a binary search through the
/// base's cached probes inside the run before it, the in-memory counterpart
/// of `subject_runs::locate_subject_rows`. `None` declines: a base not
/// sorted by subject, or a column without a probe.
fn memory_subject_rows(
    memory: &MemoryBase,
    codes: &[TermCode],
    behind: &[(QuadColumn, TermCode)],
) -> Option<Vec<Range<u64>>> {
    if !crate::store::array::subject_sorted(&memory.base) {
        return None;
    }
    let probe = |column: QuadColumn| {
        memory
            .probes
            .by_name(&memory.base, column.name())
            .flatten()
            .map(|probe| probe.probe())
    };
    let subjects = probe(QuadColumn::S)?;
    let narrowing = behind
        .iter()
        .map(|&(column, code)| Some((probe(column)?, code)))
        .collect::<Option<Vec<_>>>()?;
    let mut runs = Vec::new();
    for &code in codes {
        let (mut lo, mut hi) = subjects.bounds(code);
        for (probe, code) in &narrowing {
            if lo == hi {
                break;
            }
            (lo, hi) = probe.bounds_in(lo..hi, *code);
        }
        if lo < hi {
            runs.push(lo as u64..hi as u64);
        }
    }
    Some(runs)
}

/// The in-memory base's `column` codes at `rows`, in order, read through the
/// column's cached probe. `None` when no probe resolves the column.
fn memory_codes_at(memory: &MemoryBase, column: QuadColumn, rows: &[u64]) -> Option<Vec<TermCode>> {
    let probe = memory
        .probes
        .by_name(&memory.base, column.name())
        .flatten()?
        .probe();
    let indices: Vec<usize> = rows.iter().map(|&row| row as usize).collect();
    let mut codes = vec![0; rows.len()];
    probe.read_at(&indices, &mut codes);
    Some(codes)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A search takes up to 16 codes plus one per 512 rows of the view, a
    /// location up to 4 plus one per 2,048.
    #[test]
    fn lookups_are_bounded_by_the_pass() {
        assert!(cheaper_than_pass(16, SEARCHED_CODE_ROWS, 0));
        assert!(!cheaper_than_pass(17, SEARCHED_CODE_ROWS, 0));
        assert!(cheaper_than_pass(17, SEARCHED_CODE_ROWS, 512));
        assert!(cheaper_than_pass(2_064, SEARCHED_CODE_ROWS, 1 << 20));
        assert!(!cheaper_than_pass(2_065, SEARCHED_CODE_ROWS, 1 << 20));
        assert!(cheaper_than_pass(4, LOCATED_CODE_ROWS, 0));
        assert!(!cheaper_than_pass(5, LOCATED_CODE_ROWS, 2_047));
        assert!(cheaper_than_pass(5, LOCATED_CODE_ROWS, 2_048));
        assert!(!cheaper_than_pass(usize::MAX, LOCATED_CODE_ROWS, 1 << 20));
    }
}
