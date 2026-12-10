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

use vortex_buffer::Buffer;

use super::Served;
use crate::error::Result;
use crate::observe::observe;
use crate::store::VortexRdfStore;
use crate::store::indexes::{KeyRole, LiveRows, ServedKeys, ServedRows, ServedSpan};
use crate::store::query::keep::Keep;
use crate::store::schema::{QuadColumn, RowId, TermCode};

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
        let sorted = match keys.role(column) {
            KeyRole::Pinned(code) => {
                observe!(ServedKeepPinned);
                return Ok(Some(if keep.admits(code) {
                    self.clone()
                } else {
                    self.empty_view()
                }));
            }
            KeyRole::Sorted => true,
            KeyRole::Behind => false,
        };
        let span = served.span().await?;
        if span.len() == 0 {
            return Ok(Some(self.empty_view()));
        }
        if sorted {
            if let Some(kept) = served.searched(column, keep, &span).await? {
                observe!(ServedKeepSearched(kept.len()));
                return self.served_kept(&served, kept).map(Some);
            }
        } else if let (QuadColumn::S, Keep::Set(codes)) = (column, keep)
            && let Some(kept) = served
                .located_subjects(keys, codes.as_slice(), &span)
                .await?
        {
            return self.served_kept(&served, kept).map(Some);
        }
        let test = keep.test(span.len());
        let Some(kept) = served.admitted(column, |code| test.admits(code)).await? else {
            return Ok(None);
        };
        observe!(ServedKeepPass(span.len()));
        self.served_kept(&served, LiveRows::Kept(kept)).map(Some)
    }
}

impl Served<'_> {
    /// The view's live rows whose `column` code the keep admits, `column`
    /// being the one its run is sorted by ([`KeyRole::Sorted`]): the runs of
    /// the rows the view covers (`span`) that hold the kept codes, found by
    /// binary search through the index's probes
    /// ([`SortedColumn::runs`](crate::store::query::keep::SortedColumn::runs)),
    /// then the view's live rows inside them ([`Served::rows_in_runs`]).
    /// `None` declines to the pass: a set whose searches would not cost less
    /// than testing the view's rows ([`cheaper_than_pass`]), or a column
    /// without probes.
    async fn searched(
        &self,
        column: QuadColumn,
        keep: &Keep,
        span: &ServedSpan,
    ) -> Result<Option<LiveRows>> {
        if let Keep::Set(codes) = keep
            && !cheaper_than_pass(codes.len(), SEARCHED_CODE_ROWS, span.len())
        {
            return Ok(None);
        }
        let Some(index) = self.index_column(column) else {
            return Ok(None);
        };
        let Some(runs) = index.runs(span.extent(), keep).await? else {
            return Ok(None);
        };
        self.rows_in_runs(span, &runs).await.map(Some)
    }

    /// The view's live rows whose subject is one of `codes`, located in the
    /// base, which is sorted by subject: the base rows of each subject the
    /// view's pinned codes leave ([`subject_runs`](Self::subject_runs)), each
    /// live row's codes of the view's free keys read off the base (a row
    /// whose code differs from one the view pins is left out), and the rows
    /// holding those quads found in the index by binary search inside the
    /// rows the view covers, `span` ([`rows_of`](Self::rows_of)), the ones it
    /// does not hold left out. Only those searches touch the index. `None`
    /// declines to the pass: more codes, or located rows, than cost less to
    /// look up than testing the view's rows ([`cheaper_than_pass`]), a base
    /// not sorted by subject, or a column without probes.
    async fn located_subjects(
        &self,
        keys: ServedKeys,
        codes: &[TermCode],
        span: &ServedSpan,
    ) -> Result<Option<LiveRows>> {
        let rows = span.len();
        if !cheaper_than_pass(codes.len(), LOCATED_CODE_ROWS, rows) {
            return Ok(None);
        }
        let Some(runs) = self.subject_runs(keys, codes).await? else {
            return Ok(None);
        };
        let located: usize = runs.iter().map(|run| (run.end - run.start) as usize).sum();
        if !cheaper_than_pass(located, LOCATED_CODE_ROWS, rows) {
            return Ok(None);
        }
        let deleted = self.deleted();
        let base_rows: Vec<u64> = runs
            .iter()
            .flat_map(Range::clone)
            .filter(|&row| deleted.is_none_or(|d| !d.value(row as usize)))
            .collect();
        let free = keys.free();
        let Some(values) = self.base_codes_at(free, &base_rows).await? else {
            return Ok(None);
        };
        let quads = keyed_quads(keys, &values, &base_rows);
        let Some(found) = self.rows_of(span.extent(), free, &quads).await? else {
            return Ok(None);
        };
        observe!(ServedKeepLocated(located));
        Ok(Some(LiveRows::Kept(within_span(span, found))))
    }

    /// The base rows of each subject of `codes` (ascending and unique) in a
    /// base sorted by subject, narrowed by the codes the view pins behind the
    /// subject in base order (a prefix of the predicate, object and graph:
    /// the predicate of `?p??`), as one run per subject that holds rows,
    /// ascending: each code's run found by binary search through the base's
    /// probes, then each pinned column's inside the run before it. `None`
    /// declines: a base not sorted by subject, or a column without probes.
    async fn subject_runs(
        &self,
        keys: ServedKeys,
        codes: &[TermCode],
    ) -> Result<Option<Vec<Range<u64>>>> {
        if !self.base_sorted_by_subject() {
            return Ok(None);
        }
        let Some(subjects) = self.base_column(QuadColumn::S) else {
            return Ok(None);
        };
        let Some(behind) = [QuadColumn::P, QuadColumn::O, QuadColumn::G]
            .into_iter()
            .map_while(|column| keys.pinned(column).map(|code| (column, code)))
            .map(|(column, code)| Some((self.base_column(column)?, code)))
            .collect::<Option<Vec<_>>>()
        else {
            return Ok(None);
        };
        let mut runs = Vec::new();
        for &code in codes {
            let Some(mut run) = subjects.bounds(code).await? else {
                return Ok(None);
            };
            for (column, code) in &behind {
                if run.is_empty() {
                    break;
                }
                let Some(narrowed) = column.bounds_in(run.clone(), *code).await? else {
                    return Ok(None);
                };
                run = narrowed;
            }
            if !run.is_empty() {
                runs.push(run);
            }
        }
        Ok(Some(runs))
    }

    /// The index rows inside `window` (rows of the view's run) holding
    /// `quads`, in the index's order. A quad's rows are the run of its first
    /// free code in the window, narrowed by each later one in turn through
    /// the index's probes, the runs of the leading codes it shares with the
    /// quad before it searched once; a quad the window does not hold has
    /// none. One row mirrors the quad's own base row; more (a quad the base
    /// holds more than once) are read with their row ids, the tombstoned ones
    /// left out ([`range_rows`](Self::range_rows)). `None` declines: a free
    /// key's column without probes.
    async fn rows_of(
        &self,
        window: Range<u64>,
        free: &[QuadColumn],
        quads: &[KeyedQuad],
    ) -> Result<Option<ServedRows>> {
        let Some(columns) = free
            .iter()
            .map(|&column| self.index_column(column))
            .collect::<Option<Vec<_>>>()
        else {
            return Ok(None);
        };
        let mut runs = vec![window.start..window.start; free.len()];
        let mut previous: Option<&KeyedQuad> = None;
        let (mut positions, mut rids) = (Vec::new(), Vec::new());
        for quad in quads {
            let shared = previous.map_or(0, |previous| previous.shared_keys(quad, free.len()));
            if shared == free.len() {
                continue;
            }
            previous = Some(quad);
            for k in shared..free.len() {
                let within = if k == 0 {
                    window.clone()
                } else {
                    runs[k - 1].clone()
                };
                let Some(rows) = columns[k].bounds_in(within, quad.codes[k]).await? else {
                    return Ok(None);
                };
                runs[k] = rows;
            }
            let rows = runs[free.len() - 1].clone();
            match rows.end - rows.start {
                0 => {}
                1 => {
                    positions.push(rows.start);
                    rids.push(quad.rid);
                }
                // The quad's copies, each live one kept.
                _ => {
                    let Some(copies) = self.range_rows(rows).await? else {
                        return Ok(None);
                    };
                    positions.extend(copies.positions.iter().copied());
                    rids.extend(copies.rids.iter().copied());
                }
            }
        }
        Ok(Some(ServedRows {
            positions: Buffer::from(positions),
            rids: Buffer::from(rids),
        }))
    }
}

/// A quad a subject keep located in the base, as the index is searched for
/// it ([`Served::rows_of`]): its codes of the view's free keys
/// ([`ServedKeys::free`]), in key order (the slots past them zero), beside
/// the base row id it was found at. Quads order by those codes first, so
/// sorted ones that share leading codes follow each other.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct KeyedQuad {
    codes: [TermCode; 4],
    rid: RowId,
}

impl KeyedQuad {
    /// How many of the first `free` codes this quad shares with `other`.
    fn shared_keys(&self, other: &KeyedQuad, free: usize) -> usize {
        (0..free)
            .take_while(|&k| self.codes[k] == other.codes[k])
            .count()
    }
}

/// The base rows `rows` as the quads the index is searched for
/// ([`KeyedQuad`]), `values` holding each free key's column at the rows,
/// sorted. A row whose code differs from one the view pins (a bound graph,
/// which no copy sorts ahead of the subject) is left out.
fn keyed_quads(keys: ServedKeys, values: &[Buffer<TermCode>], rows: &[u64]) -> Vec<KeyedQuad> {
    let free = keys.free();
    let mut quads: Vec<KeyedQuad> = rows
        .iter()
        .enumerate()
        .filter(|&(i, _)| {
            free.iter()
                .zip(values)
                .all(|(&column, codes)| keys.pinned(column).is_none_or(|code| codes[i] == code))
        })
        .map(|(i, &rid)| {
            let mut codes = [0; 4];
            for (k, column) in values.iter().enumerate() {
                codes[k] = column[i];
            }
            KeyedQuad { codes, rid }
        })
        .collect();
    quads.sort_unstable();
    quads
}

/// Those of `found` (rows of the index inside `span`'s extent, ascending)
/// that `span` covers: all of a range's, the kept rows' among them.
fn within_span(span: &ServedSpan, found: ServedRows) -> ServedRows {
    match span {
        ServedSpan::Range(_) => found,
        ServedSpan::Kept(kept) => found.among(kept),
    }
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
