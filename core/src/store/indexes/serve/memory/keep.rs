//! A served in-memory view's keep passes: the rows of the view whose codes
//! in the component's columns a keep admits, read through the component's
//! probes a piece of the view's rows at a time, every row
//! ([`InMemoryServePlan::rows_admitted`]) or until a window or capped count
//! has the rows it reaches
//! ([`InMemoryServePlan::rows_admitted_reaching`]). Given the keeps' zone
//! checks against the component's zone maps, a pass cuts the rows by the
//! zones they lie in ([`ServedSpan::zone_parts`]): it skips a zone holding
//! none of the kept codes, keeps a zone holding only kept codes untested,
//! and tests the rest.

use std::cell::LazyCell;
use std::ops::Range;

use super::{InMemoryServePlan, PlanSpan, PointRows};
use crate::error::Result;
use crate::observe::observe;
use crate::store::array::batch_ranges;
use crate::store::indexes::COL_RID;
use crate::store::indexes::serve::pass::{PassRows, span_pieces};
use crate::store::indexes::serve::zones::{PartPass, Parts, ZoneTally};
use crate::store::indexes::serve::{ServedRows, ServedSpan, SpanRows, kept_buffer};
use crate::store::schema::{RowId, TermCode};
use crate::store::view::selection::{RowSelection, SelectedRows};
use crate::zone_stats::zone_set::ZoneSet;
use vortex_rdf_encoded_search::SortedProbe;

/// How many of a view's rows a keep's pass over them in memory reads off
/// the component at once ([`InMemoryServePlan::rows_admitted`]): a piece's
/// codes in one bounded buffer (512 KiB), the work a read's rows share (a
/// chunk unpacked, a dictionary's values decoded) done once a piece rather
/// than once a row.
const PASS_PIECE_ROWS: usize = 1 << 16;

impl InMemoryServePlan {
    /// The view's rows whose code in the component's column `column`
    /// `admits`, in the component's order: what a keep of the view keeps.
    /// The rows are cut by `zones`, the keep's zone checks
    /// ([`ServedSpan::zone_parts`]): those of zones holding none of the kept
    /// codes skipped, those of zones holding only kept codes kept untested,
    /// and the column read at the rest through its cached probe a piece of
    /// them at a time ([`kept_in_parts`]); the admitted rows' base row ids
    /// are read at those rows alone ([`ComponentRun::ids_at_positions`]),
    /// kept rows carrying theirs. Whether the base's codes are resident or
    /// encoded, this costs less than testing each row's code at its row id
    /// in the base, which takes every row's id and reads the base out of
    /// order. `None` where no probe reads the column.
    pub(crate) fn rows_admitted(
        &self,
        column: &str,
        zones: Option<&ZoneSet>,
        admits: impl Fn(TermCode) -> bool,
    ) -> Result<Option<ServedRows>> {
        let Some(probe) = self.component_probe(column) else {
            return Ok(None);
        };
        let span = self.span()?;
        let offered = span.len();
        let parts = span.zone_parts(0..offered, zones);
        if zones.is_some() {
            ZoneTally::of(&parts).observe();
        }
        let mut positions = Vec::with_capacity(offered);
        let rids = match span.rows() {
            SpanRows::Listed(kept) => {
                let mut rids = Vec::with_capacity(offered);
                kept_in_parts(span, &parts, probe, admits, |i, position| {
                    positions.push(position);
                    rids.push(kept.rids[i]);
                });
                kept_buffer(rids, offered)
            }
            SpanRows::Runs(_) => {
                kept_in_parts(span, &parts, probe, admits, |_, position| {
                    positions.push(position)
                });
                self.ids.ids_at_positions(
                    self.run.start,
                    self.component_probe(COL_RID),
                    &positions,
                )?
            }
        };
        Ok(Some(ServedRows {
            positions: kept_buffer(positions, offered),
            rids,
        }))
    }

    /// The first `reach` of the view's rows whose code in every one of
    /// `columns` is admitted (`admits` takes the column's index among them
    /// and the code), in the component's order, beside how many rows were
    /// tested: what a window or capped count of a view keeps wait on keeps.
    /// The view's rows are tested in windows that grow from a zone's rows
    /// ([`growing_windows`]), stopping at the one that brings `reach`, each
    /// read through the component's probes ([`ReachingKeep`]). The first
    /// window is tested whole, so a read whose rows it holds builds no zone
    /// check; each later one is cut by the keeps' zone checks, `zones` called
    /// for them then ([`ServedSpan::zone_parts`]). A run whose graph check has not run is
    /// checked only as far as the pass reaches: its matches walked part by
    /// part ([`CheckedRun::walk`]). The kept rows' base row ids are read at
    /// those rows alone ([`ComponentRun::ids_at_positions`]), kept rows
    /// carrying theirs. `None` where no probe reads one of the columns.
    pub(crate) fn rows_admitted_reaching(
        &self,
        columns: &[&str],
        zones: impl FnOnce() -> Option<ZoneSet>,
        admits: impl Fn(usize, TermCode) -> bool,
        reach: usize,
    ) -> Result<Option<(ServedRows, usize)>> {
        let Some(probes) = columns
            .iter()
            .map(|&column| self.component_probe(column))
            .collect::<Option<Vec<_>>>()
        else {
            return Ok(None);
        };
        let mut pass = ReachingKeep::new(probes, admits, reach);
        let listed = match &self.span {
            PlanSpan::Checked(checked) if checked.found_span().is_none() => {
                let len = self.array.len();
                checked.walk(reach, |matched| Ok(pass.take_matches(&matched, len)))?;
                false
            }
            _ => {
                let span = self.span()?;
                let listed = match span.rows() {
                    SpanRows::Listed(kept) => Some(&kept.rids),
                    SpanRows::Runs(_) => None,
                };
                let (zones, mut tally) = (LazyCell::new(zones), ZoneTally::default());
                let rids = listed.map(|rids| &rids[..]);
                for (n, window) in growing_windows(span.len()).enumerate() {
                    // The first window is tested whole: a read its rows
                    // hold builds no zone check and cuts no parts.
                    let zones = if n == 0 { None } else { zones.as_ref() };
                    let reads_on = match zones {
                        Some(zones) => {
                            let parts = span.zone_parts(window, Some(zones));
                            pass.take_parts(span, &parts, rids, &mut tally)
                        }
                        None => pass.take_rows(span, window, rids),
                    };
                    if !reads_on {
                        break;
                    }
                }
                tally.observe();
                listed.is_some()
            }
        };
        let (mut rows, tested) = pass.kept();
        if !listed {
            rows.rids = self.ids.ids_at_positions(
                self.run.start,
                self.component_probe(COL_RID),
                &rows.positions,
            )?;
        }
        Ok(Some((rows, tested)))
    }
}

/// Calls `keep` with the index among `span`'s rows and the component
/// position of every row of `parts` (parts of the span's rows, in order)
/// that passes: none of a skipped part, every row of a taken one, read
/// nowhere, and the rows of a tested one whose code `probe` reads there
/// `admits`, the codes read a piece at a time into one buffer
/// ([`codes_in_pieces`]). `admits` is moved in, not borrowed: through a
/// reference, what it captures is read again at every row, and a pass
/// costs about 1.6 times as many instructions.
fn kept_in_parts(
    span: &ServedSpan,
    parts: &Parts,
    probe: &SortedProbe<'_>,
    admits: impl Fn(TermCode) -> bool,
    mut keep: impl FnMut(usize, u64),
) {
    let mut codes = Vec::new();
    for (pass, part) in parts {
        match pass {
            PartPass::Skip => {}
            PartPass::Take => {
                let rows = PointRows::of(&span.read(part.clone()));
                rows.each_position(|k, position| keep(part.start + k, position));
            }
            PartPass::Test => {
                let each = |i, position, code| {
                    if admits(code) {
                        keep(i, position);
                    }
                };
                codes_in_pieces(span, probe, part.clone(), PASS_PIECE_ROWS, &mut codes, each);
            }
        }
    }
}

/// Calls `each` with the index among `span`'s rows, the component position
/// and the code `probe` reads there of every row of `rows` (indices among
/// the span's rows), in order: the codes read `piece_rows` rows at a time
/// into `codes`, one buffer, each piece as a read of the span takes it
/// ([`ServedSpan::read`]), a range in one pass and listed rows in one
/// batched read, rather than a probe walk a row.
fn codes_in_pieces(
    span: &ServedSpan,
    probe: &SortedProbe<'_>,
    rows: Range<usize>,
    piece_rows: usize,
    codes: &mut Vec<TermCode>,
    mut each: impl FnMut(usize, u64, TermCode),
) {
    for piece in batch_ranges(rows.len(), piece_rows) {
        let piece = rows.start + piece.start..rows.start + piece.end;
        let read = PointRows::of(&span.read(piece.clone()));
        codes.resize(read.len(), 0);
        read.read(probe, codes);
        observe!(ServedPassRead(codes.len()));
        read.observe_runs();
        read.each_coded(codes, |k, position, code| {
            each(piece.start + k, position, code)
        });
    }
}

/// Rows `0..len` of a view in windows that grow from a zone's rows
/// ([`span_pieces`]), each at most [`PASS_PIECE_ROWS`]: a pass that stops
/// at a read's reach reads about as many rows as it keeps, and a long one
/// reads its codes in bounded buffers.
fn growing_windows(len: usize) -> impl Iterator<Item = Range<usize>> {
    span_pieces(len).flat_map(|piece| {
        let start = piece.start;
        batch_ranges(piece.len(), PASS_PIECE_ROWS)
            .map(move |window| start + window.start..start + window.end)
    })
}

/// A keep's pass over a view's rows that stops once `reach` rows are kept
/// ([`InMemoryServePlan::rows_admitted_reaching`]): each piece of the rows
/// it tests is read through the component's probes ([`kept_in_piece`]),
/// and the rows of a zone its keeps take are kept untested
/// ([`take_parts`](Self::take_parts)); the rows kept so far and how many
/// were tested are held in a [`PassRows`].
struct ReachingKeep<'p, A> {
    /// The probes of the keeps' columns, in their order.
    probes: Vec<&'p SortedProbe<'p>>,
    /// Whether a code is admitted: the column's index among the probes', the
    /// code.
    admits: A,
    scratch: PieceScratch,
    /// The rows kept so far, in the component's order, beside their base
    /// row ids where the rows taken carry theirs, and how many rows were
    /// tested.
    kept: PassRows,
}

impl<'p, A: Fn(usize, TermCode) -> bool> ReachingKeep<'p, A> {
    /// A pass keeping the rows whose codes in the columns `probes` read
    /// `admits`, which stops once `reach` are kept.
    fn new(probes: Vec<&'p SortedProbe<'p>>, admits: A, reach: usize) -> Self {
        Self {
            probes,
            admits,
            scratch: PieceScratch::default(),
            kept: PassRows::new(reach, 0),
        }
    }

    /// Tests `rows`, keeping those whose codes are admitted, beside their
    /// base row ids where `rids` lists them (one a row); whether the pass
    /// reads on: fewer than `reach` rows kept.
    fn take(&mut self, rows: &PointRows, rids: Option<&[RowId]>) -> bool {
        self.kept.tested += rows.len();
        kept_in_piece(rows, &self.probes, &self.admits, &mut self.scratch);
        rows.each_position_of(&self.scratch.kept, |k, position| {
            self.kept.positions.push(position);
            if let Some(rids) = rids {
                self.kept.rids.push(rids[k]);
            }
        });
        !self.kept.reached()
    }

    /// Tests rows `rows` of `span`'s rows (indices among them) as
    /// [`take`](Self::take) tests them, beside their base row ids where
    /// `rids` lists the span's rows' (one a row); whether the pass reads on.
    fn take_rows(&mut self, span: &ServedSpan, rows: Range<usize>, rids: Option<&[RowId]>) -> bool {
        let read = PointRows::of(&span.read(rows.clone()));
        self.take(&read, rids.map(|rids| &rids[rows]))
    }

    /// Takes `parts` of `span`'s rows (in order, as
    /// [`ServedSpan::zone_parts`] cuts them; `rids` the span's rows' base
    /// row ids where it lists them) until the pass reaches: a skipped part
    /// neither read nor tested, a taken one's rows kept untested as far as
    /// the pass still reaches ([`take_untested`](Self::take_untested)) and
    /// a tested one's as [`take_rows`](Self::take_rows) tests them; each
    /// part counted in `tally` as far as the pass went. Whether the pass
    /// reads on.
    fn take_parts(
        &mut self,
        span: &ServedSpan,
        parts: &Parts,
        rids: Option<&[RowId]>,
        tally: &mut ZoneTally,
    ) -> bool {
        for (pass, part) in parts {
            let handled = match pass {
                PartPass::Skip => part.len(),
                PartPass::Take => {
                    let rows = part.start..part.start + part.len().min(self.kept.left());
                    let read = PointRows::of(&span.read(rows.clone()));
                    self.take_untested(&read, rids.map(|rids| &rids[rows.clone()]));
                    rows.len()
                }
                PartPass::Test => {
                    self.take_rows(span, part.clone(), rids);
                    part.len()
                }
            };
            tally.add(*pass, handled);
            if self.kept.reached() {
                return false;
            }
        }
        true
    }

    /// Keeps `rows` untested, every one of them passing, beside their base
    /// row ids where `rids` lists them (one a row).
    fn take_untested(&mut self, rows: &PointRows, rids: Option<&[RowId]>) {
        rows.each_position(|_, position| self.kept.positions.push(position));
        if let Some(rids) = rids {
            self.kept.rids.extend_from_slice(rids);
        }
    }

    /// Tests the component rows `matched` (of a component of `len` rows; a
    /// part of a checked run's matches) in pieces of at most
    /// [`PASS_PIECE_ROWS`]; whether the pass reads on.
    fn take_matches(&mut self, matched: &RowSelection, len: usize) -> bool {
        match matched.as_rows(len) {
            SelectedRows::Run(run) => batch_ranges(run.len(), PASS_PIECE_ROWS).all(|piece| {
                let rows = PointRows::Range(run.start + piece.start..run.start + piece.end);
                self.take(&rows, None)
            }),
            SelectedRows::Ids(positions) => {
                batch_ranges(positions.len(), PASS_PIECE_ROWS).all(|piece| {
                    let at = positions[piece].iter().map(|&row| row as usize).collect();
                    self.take(&PointRows::At(at), None)
                })
            }
        }
    }

    /// The first `reach` rows kept, beside how many rows were tested; the
    /// rows carry their base row ids where the rows taken listed theirs,
    /// and none where those were a run's.
    fn kept(self) -> (ServedRows, usize) {
        self.kept.into_rows()
    }
}

/// The buffers a keep's pass reuses from piece to piece
/// ([`kept_in_piece`]).
#[derive(Default)]
struct PieceScratch {
    /// A column's codes at the rows read.
    codes: Vec<u64>,
    /// The piece's rows kept, as indices among its rows, in order.
    kept: Vec<usize>,
    /// The kept rows' positions in the component.
    at: Vec<usize>,
}

/// The rows of `rows` (a piece of a view's) whose code in the column of
/// every one of `probes` `admits` (the column's index, the code), into
/// `scratch.kept` as indices among `rows`, in order: the first column read
/// at every row ([`PointRows::read`]), each later one at the rows still
/// kept, in one batched read.
fn kept_in_piece(
    rows: &PointRows,
    probes: &[&SortedProbe<'_>],
    admits: &impl Fn(usize, TermCode) -> bool,
    scratch: &mut PieceScratch,
) {
    let PieceScratch { codes, kept, at } = scratch;
    kept.clear();
    let Some((first, rest)) = probes.split_first() else {
        kept.extend(0..rows.len());
        return;
    };
    codes.resize(rows.len(), 0);
    rows.read(first, codes);
    observe!(ServedPassRead(codes.len()));
    rows.observe_runs();
    // A plain loop: `extend` over a filter of the rows costs about 1.7 times
    // as much a row.
    for (k, &code) in codes.iter().enumerate() {
        if admits(0, code) {
            kept.push(k);
        }
    }
    for (i, probe) in rest.iter().enumerate() {
        if kept.is_empty() {
            break;
        }
        at.clear();
        rows.each_position_of(kept, |_, position| at.push(position as usize));
        codes.resize(at.len(), 0);
        probe.read_at(at, codes);
        let mut codes = codes.iter();
        kept.retain(|_| codes.next().is_some_and(|&code| admits(i + 1, code)));
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use vortex_array::IntoArray;
    use vortex_array::arrays::PrimitiveArray;
    use vortex_array::validity::Validity;
    use vortex_buffer::Buffer;
    use vortex_rdf_encoded_search::OwnedSortedProbe;

    use super::super::PointRows;
    use super::codes_in_pieces;
    use crate::observe::{Event, Recorder};
    use crate::store::indexes::serve::{ServedRows, ServedSpan};
    use crate::store::schema::TermCode;

    /// Rows walk in order, each with its index among them and its position
    /// in the component, beside its code where the walk takes codes: a
    /// range's, several runs' and listed rows' alike. A walk of picked
    /// indices finds each one's position, across runs too.
    #[test]
    fn point_rows_walk_their_rows_in_order() {
        let shapes = [
            ("a range", PointRows::Range(10..14), vec![10, 11, 12, 13]),
            (
                "runs",
                PointRows::Runs(vec![3..5, 20..23, 40..41]),
                vec![3, 4, 20, 21, 22, 40],
            ),
            ("listed rows", PointRows::At(vec![2, 7, 9]), vec![2, 7, 9]),
        ];
        for (shape, rows, positions) in &shapes {
            let want: Vec<(usize, u64)> = positions.iter().copied().enumerate().collect();
            let mut walked = Vec::new();
            rows.each_position(|k, position| walked.push((k, position)));
            assert_eq!(walked, want, "{shape}: each position");

            let codes: Vec<TermCode> = positions.iter().map(|&position| position * 10).collect();
            let mut coded = Vec::new();
            rows.each_coded(&codes, |k, position, code| coded.push((k, position, code)));
            let want_coded: Vec<(usize, u64, TermCode)> = (want.iter())
                .map(|&(k, position)| (k, position, position * 10))
                .collect();
            assert_eq!(coded, want_coded, "{shape}: each coded");

            let picked: Vec<usize> = (0..positions.len()).step_by(2).collect();
            let mut found = Vec::new();
            rows.each_position_of(&picked, |k, position| found.push((k, position)));
            let want_found: Vec<(usize, u64)> = picked.iter().map(|&k| (k, positions[k])).collect();
            assert_eq!(found, want_found, "{shape}: each picked position");
        }
    }

    /// A pass over a span in pieces of any size offers each of its rows
    /// once, in order, with the row's index among the span's rows, its
    /// position and the code the column holds there: a range, short runs,
    /// long runs, both mixed and kept rows alike, each piece one read, and
    /// a piece reads each long run it holds whole, short runs beside it or
    /// not. A pass over a part of the rows offers that part's alone,
    /// indexed among the span's.
    #[test]
    fn a_pass_in_pieces_offers_every_row_once_in_order() {
        // Not sorted: a pass reads codes, it searches none.
        let column: Vec<u64> = (0..400).map(|row| row * 37 % 401).collect();
        let array = PrimitiveArray::new(Buffer::from(column.clone()), Validity::NonNullable);
        let probe = OwnedSortedProbe::resolve(array.into_array()).expect("a u64 column resolves");
        let short_runs = [3..5, 20..40, 41..42, 60..95];
        // Each of `WHOLE_RUN_MIN_ROWS` rows or more: each read whole.
        let long_runs = [100..170, 200..280, 300..380];
        // One run read whole among four too short.
        let mixed_runs = [0..2, 5..6, 10..90, 92..95, 99..100];
        let kept = ServedRows {
            positions: Buffer::from(vec![1, 4, 9, 16, 25, 36, 49, 64, 81]),
            rids: Buffer::from(vec![9, 8, 7, 6, 5, 4, 3, 2, 1]),
        };
        // Each shape's rows, and the runs each read whole notes, read in
        // one piece.
        let spans = [
            (
                "a range",
                ServedSpan::Range(10..90),
                (10..90).collect(),
                vec![1],
            ),
            ("no rows", ServedSpan::Range(5..5), Vec::new(), vec![]),
            (
                "short runs",
                ServedSpan::of_runs(short_runs.clone()),
                short_runs.into_iter().flatten().collect(),
                vec![],
            ),
            (
                "long runs",
                ServedSpan::of_runs(long_runs.clone()),
                long_runs.into_iter().flatten().collect(),
                vec![3],
            ),
            (
                "mixed runs",
                ServedSpan::of_runs(mixed_runs.clone()),
                mixed_runs.into_iter().flatten().collect(),
                vec![1],
            ),
            (
                "kept rows",
                ServedSpan::Kept(Arc::new(kept.clone())),
                kept.positions.to_vec(),
                vec![],
            ),
        ];
        for (shape, span, positions, whole) in &spans {
            let want: Vec<(usize, u64, u64)> = (positions.iter().enumerate())
                .map(|(i, &position)| (i, position, column[position as usize]))
                .collect();
            let mut codes = Vec::new();
            for piece_rows in [1, 3, 7, positions.len().max(1), positions.len() + 5] {
                let tag = format!("{shape} in pieces of {piece_rows}");
                if positions.len() > 2 {
                    let part = 1..positions.len() - 1;
                    let mut offered = Vec::new();
                    codes_in_pieces(
                        span,
                        probe.probe(),
                        part.clone(),
                        piece_rows,
                        &mut codes,
                        |i, position, code| offered.push((i, position, code)),
                    );
                    assert_eq!(offered, want[part], "{tag}: a part");
                }
                let rec = Recorder::start();
                let mut offered = Vec::new();
                codes_in_pieces(
                    span,
                    probe.probe(),
                    0..positions.len(),
                    piece_rows,
                    &mut codes,
                    |i, position, code| offered.push((i, position, code)),
                );
                assert_eq!(offered, want, "{tag}");
                let pieces = rec.picked(|e| match e {
                    Event::ServedPassRead(rows) => Some(*rows),
                    _ => None,
                });
                assert_eq!(
                    pieces.len(),
                    positions.len().div_ceil(piece_rows),
                    "{tag}: a read a piece"
                );
                assert!(pieces.iter().all(|&rows| rows <= piece_rows), "{tag}");
                if piece_rows >= positions.len() {
                    let runs = rec.picked(|e| match e {
                        Event::ServedRunsRead { runs, .. } => Some(*runs),
                        _ => None,
                    });
                    assert_eq!(&runs, whole, "{tag}: the runs read whole");
                }
            }
        }
    }
}
