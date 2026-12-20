//! A served view's rows cut by the zones of the index rows they lie in
//! ([`ServedSpan::zone_parts`]): a keep's pass skips the rows of a zone
//! whose bounds or recorded values hold none of the kept codes, keeps those
//! of a zone holding only kept codes untested, and tests the rest.

use std::ops::Range;

use super::{ServedSpan, SpanRows};
use crate::observe::observe;
use crate::zone_stats::zone_set::{ZoneClass, ZoneSet};

/// What a keep's pass does with a part of a view's rows, by the class of
/// the zones of the index rows it lies in ([`ServedSpan::zone_parts`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PartPass {
    /// No row passes: the part is neither read nor tested.
    Skip,
    /// Every row passes: the part is kept untested.
    Take,
    /// The part's rows are read and tested.
    Test,
}

impl From<ZoneClass> for PartPass {
    fn from(class: ZoneClass) -> Self {
        match class {
            ZoneClass::None => PartPass::Skip,
            ZoneClass::All => PartPass::Take,
            ZoneClass::Mixed { .. } => PartPass::Test,
        }
    }
}

/// Parts of a view's rows (indices among them), each beside what a keep's
/// pass does with it, in order.
pub(crate) type Parts = Vec<(PartPass, Range<usize>)>;

impl ServedSpan {
    /// Rows `rows` of the span (indices among its rows) cut by the classes
    /// `zones` gives the zones of the index rows they lie in, each part
    /// beside what a keep's pass does with it ([`PartPass`]), in order,
    /// adjacent parts of one pass joined, across runs too: a range's or
    /// run's rows cut where its zones' classes change
    /// ([`ZoneSet::runs_in_order`]), kept rows grouped by the zone each lies
    /// in. Without `zones`, the rows are one part to test; no rows, no part.
    pub(crate) fn zone_parts(&self, rows: Range<usize>, zones: Option<&ZoneSet>) -> Parts {
        let offered = rows.len();
        let mut parts = Parts::new();
        match zones {
            _ if rows.is_empty() => {}
            None => parts.push((PartPass::Test, rows)),
            Some(zones) => match self.rows() {
                SpanRows::Runs(runs) => {
                    // `at`: the index of the run's first row among the span's.
                    let mut at = 0;
                    for run in runs {
                        let len = (run.end - run.start) as usize;
                        let (from, to) = (rows.start.max(at), rows.end.min(at + len));
                        if from < to {
                            let first = run.start + (from - at) as u64;
                            let last = first + (to - from) as u64;
                            for (class, part) in zones.runs_in_order(first..last) {
                                let start = from + (part.start - first) as usize;
                                let end = start + (part.end - part.start) as usize;
                                push_part(&mut parts, class.into(), start..end);
                            }
                        }
                        at += len;
                        if at >= rows.end {
                            break;
                        }
                    }
                }
                SpanRows::Listed(kept) => {
                    let positions = &kept.positions[rows.clone()];
                    let zone_len = zones.zone_len();
                    let mut i = 0;
                    while i < positions.len() {
                        let zone = positions[i] / zone_len;
                        let end = (zone + 1) * zone_len;
                        let n = positions[i..].partition_point(|&position| position < end);
                        let start = rows.start + i;
                        push_part(&mut parts, zones.class(zone).into(), start..start + n);
                        i += n;
                    }
                }
            },
        }
        debug_assert_eq!(
            parts.iter().map(|(_, part)| part.len()).sum::<usize>(),
            offered,
            "the zones cover the rows"
        );
        parts
    }
}

/// Pushes `part` (of `pass`) after `parts`, joined to the last where both
/// are of one pass and it ends where `part` starts.
fn push_part(parts: &mut Parts, pass: PartPass, part: Range<usize>) {
    match parts.last_mut() {
        Some((last, joined)) if *last == pass && joined.end == part.start => joined.end = part.end,
        _ => parts.push((pass, part)),
    }
}

/// `parts` in the runs a pass reads at once, in order: each skipped part
/// alone (adjacent parts of one pass are joined), read nowhere, and each
/// run of the parts between skipped ones, its rows from its first part's
/// start to its last's end: how a file pass reads them.
#[cfg(feature = "file-io")]
pub(crate) fn read_runs(parts: &Parts) -> impl Iterator<Item = &[(PartPass, Range<usize>)]> {
    parts.chunk_by(|(a, _), (b, _)| (*a == PartPass::Skip) == (*b == PartPass::Skip))
}

/// The rows a keep's pass skipped, kept untested and tested by its zones
/// ([`ServedSpan::zone_parts`]), observed once the pass is done.
#[derive(Default)]
pub(crate) struct ZoneTally {
    skipped: u64,
    taken: u64,
    tested: u64,
}

impl ZoneTally {
    /// The tally of a pass that handles every one of `parts`.
    pub(crate) fn of(parts: &Parts) -> Self {
        let mut tally = Self::default();
        for (pass, part) in parts {
            tally.add(*pass, part.len());
        }
        tally
    }

    /// `rows` more rows that a pass handled as `pass` says.
    pub(crate) fn add(&mut self, pass: PartPass, rows: usize) {
        let rows = rows as u64;
        match pass {
            PartPass::Skip => self.skipped += rows,
            PartPass::Take => self.taken += rows,
            PartPass::Test => self.tested += rows,
        }
    }

    /// Observes the tally ([`KeepZones`](crate::observe::Event::KeepZones)),
    /// unless it counts no row: a pass that classed no zone.
    pub(crate) fn observe(&self) {
        if self.skipped + self.taken + self.tested > 0 {
            observe!(KeepZones {
                skipped: self.skipped,
                taken: self.taken,
                tested: self.tested,
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use vortex_buffer::Buffer;

    use super::*;
    use crate::observe::{Event, Recorder};
    use crate::store::indexes::serve::ServedRows;
    use crate::zone_stats::codes::ZoneCodes;
    use crate::zone_stats::zone_map::ColumnZones;
    use crate::zone_stats::zone_set::ZoneCheck;

    /// Zones of 4 rows over 22 index rows, against a keep of codes 10..20:
    /// zone 0 none, 1 all, 2 and 3 mixed, 4 none and 5 (rows 20..22) all.
    fn zones() -> ZoneSet {
        let mins = Buffer::from(vec![0, 10, 5, 15, 30, 12]);
        let maxes = Buffer::from(vec![9, 19, 12, 25, 40, 13]);
        let zones = Arc::new(ColumnZones::from_bounds(mins, maxes, 4, 22).unwrap());
        let codes = ZoneCodes::Range(10..20);
        ZoneSet::new(
            vec![ZoneCheck {
                bit: 0,
                codes,
                zones,
            }],
            0,
        )
        .unwrap()
    }

    use PartPass::{Skip, Take, Test};

    /// A range's rows are cut where their zones' classes change, adjacent
    /// mixed zones one part; a window of them is cut alike, its rows
    /// counted among the span's.
    #[test]
    fn a_range_is_cut_by_its_zones() {
        let span = ServedSpan::Range(2..22);
        let zones = zones();
        assert_eq!(
            span.zone_parts(0..20, Some(&zones)),
            [
                (Skip, 0..2),
                (Take, 2..6),
                (Test, 6..14),
                (Skip, 14..18),
                (Take, 18..20)
            ]
        );
        assert_eq!(
            span.zone_parts(3..15, Some(&zones)),
            [(Take, 3..6), (Test, 6..14), (Skip, 14..15)]
        );
    }

    /// Runs are cut run by run, a part joined across runs where the next
    /// run's first zone is of the last one's pass.
    #[test]
    fn runs_are_cut_by_their_zones_across_runs() {
        let span = ServedSpan::of_runs([1..3, 5..6, 7..8, 9..13, 17..22]);
        assert!(matches!(span, ServedSpan::Runs(_)));
        let zones = zones();
        assert_eq!(
            span.zone_parts(0..13, Some(&zones)),
            [
                (Skip, 0..2),
                (Take, 2..4),
                (Test, 4..8),
                (Skip, 8..11),
                (Take, 11..13)
            ]
        );
        assert_eq!(
            span.zone_parts(3..9, Some(&zones)),
            [(Take, 3..4), (Test, 4..8), (Skip, 8..9)]
        );
    }

    /// Kept rows are grouped by the zone each lies in.
    #[test]
    fn kept_rows_are_grouped_by_their_zones() {
        let positions: Vec<u64> = vec![0, 3, 5, 6, 10, 13, 17, 21];
        let rids = (0..positions.len() as u64).rev().collect::<Vec<_>>();
        let span = ServedSpan::Kept(Arc::new(ServedRows {
            positions: Buffer::from(positions),
            rids: Buffer::from(rids),
        }));
        let zones = zones();
        assert_eq!(
            span.zone_parts(0..span.len(), Some(&zones)),
            [
                (Skip, 0..2),
                (Take, 2..4),
                (Test, 4..6),
                (Skip, 6..7),
                (Take, 7..8)
            ]
        );
        assert_eq!(
            span.zone_parts(3..7, Some(&zones)),
            [(Take, 3..4), (Test, 4..6), (Skip, 6..7)]
        );
    }

    /// Without zones the rows are one part to test; no rows, no part,
    /// with zones or without.
    #[test]
    fn rows_without_zones_are_tested_whole() {
        let span = ServedSpan::Range(2..22);
        assert_eq!(span.zone_parts(0..20, None), [(Test, 0..20)]);
        assert_eq!(span.zone_parts(5..5, None), []);
        assert_eq!(span.zone_parts(5..5, Some(&zones())), []);
    }

    /// A pass reads each run of the parts between skipped ones at once,
    /// each skipped part alone.
    #[cfg(feature = "file-io")]
    #[test]
    fn skipped_parts_separate_the_reads() {
        let parts = vec![
            (Skip, 0..2),
            (Take, 2..6),
            (Test, 6..14),
            (Skip, 14..18),
            (Take, 18..20),
        ];
        assert_eq!(
            read_runs(&parts).collect::<Vec<_>>(),
            [&parts[0..1], &parts[1..3], &parts[3..4], &parts[4..5]]
        );
        let skipped = vec![(Skip, 0..4)];
        assert_eq!(read_runs(&skipped).collect::<Vec<_>>(), [&skipped[..]]);
        assert_eq!(read_runs(&Parts::new()).count(), 0);
    }

    /// A tally counts the rows of the parts it is given and those added,
    /// observed once, unless it counts no row.
    #[test]
    fn a_tally_observes_what_it_counts() {
        let rec = Recorder::start();
        ZoneTally::default().observe();
        let mut tally = ZoneTally::of(&vec![(Skip, 0..5), (Take, 5..8), (Test, 8..10)]);
        tally.add(Skip, 1);
        tally.observe();
        let observed = rec.picked(|e| match e {
            Event::KeepZones {
                skipped,
                taken,
                tested,
            } => Some((*skipped, *taken, *tested)),
            _ => None,
        });
        assert_eq!(observed, [(6, 3, 2)]);
    }
}
