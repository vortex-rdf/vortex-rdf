//! The zone steps of a file filter of equalities over the quad table
//! (`file_filter`), each a code or a string layout's term: the rows of a
//! split it takes unread, in zones where every row holds every value
//! ([`every_row_zones`]) or, for a count, also in mixed zones a record
//! counts ([`unread_zones`]); and the ranges a count evaluates, cut at zone
//! starts so that no zone a record could count lies in two of them
//! ([`FilterZones::count_ranges`]).

use std::ops::{BitAnd, Range};

use vortex_array::dtype::FieldName;
use vortex_array::scalar::Scalar;
use vortex_mask::Mask;

use crate::error::Result;
use crate::observe::observe;
use crate::store::persist::native_file::NativeStoreFile;
use crate::store::scan::file_exprs::PushedFilter;
use crate::store::scan::file_filter::split_slices;
use crate::store::scan::residual::asks_statistics;
use crate::zone_stats::file_maps::ZoneMaps;
use crate::zone_stats::zone_set::{ZoneCheck, ZoneClass, ZonePart, ZoneSet};

/// The zone step of a filter of equalities over a file: each equality's
/// column and value (a code, or a string layout's term), the file's zone
/// maps ([`ZoneMaps`]) that decide it, and the equalities' zone checks over
/// the quad table, built from the maps once, by the first split that asks
/// ([`checks`](Self::checks)).
pub(super) struct FilterZones {
    eqs: Vec<(FieldName, Scalar)>,
    maps: ZoneMaps,
    checks: tokio::sync::OnceCell<Option<ZoneChecks>>,
}

/// A filter's zone checks over the quad table, one per equality, and
/// whether any equality's column records its zones' values, so that a
/// count may take a mixed zone from a record.
struct ZoneChecks {
    set: ZoneSet,
    recorded: bool,
}

impl FilterZones {
    /// The zone step `filter` takes over `file` for a selection of `rows`
    /// rows, decided once per evaluation on the calling thread: none with
    /// zones off (`VORTEX_RDF_ZONES=0`), for a filter of any other shape
    /// than equalities, or past 32 of them. A filter of a string layout's
    /// terms takes none over a selection of one zone's rows or fewer either,
    /// as an in-memory residual asks no zone ([`asks_statistics`]): a
    /// string column records nothing, so such a selection could take only a
    /// zone one value fills, where a code column's record counts a zone the
    /// selection holds whole.
    pub(super) fn of(file: &NativeStoreFile, filter: &PushedFilter, rows: usize) -> Option<Self> {
        if !crate::zone_stats::rules::zones_enabled() {
            return None;
        }
        if filter.eqs().is_none() && !asks_statistics(rows) {
            return None;
        }
        let eqs = filter.terms()?;
        (!eqs.is_empty() && eqs.len() <= u32::BITS as usize).then(|| Self {
            eqs: eqs.to_vec(),
            maps: file.zone_maps(),
            checks: tokio::sync::OnceCell::new(),
        })
    }

    /// The equalities' zone checks over the quad table
    /// ([`ZoneMaps::quad_check`]): `None` where an equality's column has no
    /// zone map, as a filter over such a column takes no zone unread. Built
    /// once; a failed read is tried again by the next split.
    async fn checks(&self) -> Result<Option<&ZoneChecks>> {
        let checks = self
            .checks
            .get_or_try_init(|| async {
                let mut checks = Vec::with_capacity(self.eqs.len());
                for (bit, (column, value)) in self.eqs.iter().enumerate() {
                    let check = self
                        .maps
                        .quad_check(bit as u32, column.as_ref(), value)
                        .await?;
                    let Some(check) = check else {
                        return Ok(None);
                    };
                    checks.push(check);
                }
                let recorded = checks.iter().any(ZoneCheck::records);
                Result::Ok(ZoneSet::new(checks, 0).map(|set| ZoneChecks { set, recorded }))
            })
            .await?;
        Ok(checks.as_ref())
    }

    /// The ranges a count evaluates for `ranges`, a selection's split
    /// ranges in file order: where an equality's column records its zones'
    /// values, each boundary two of them share moved down to its zone's
    /// start ([`zone_aligned`]), so that each zone a record could count lies
    /// whole in one range, as Vortex cuts a long run of rows into even
    /// splits whatever its zones; `ranges` otherwise.
    pub(super) async fn count_ranges(&self, ranges: Vec<Range<u64>>) -> Result<Vec<Range<u64>>> {
        if ranges.len() < 2 {
            return Ok(ranges);
        }
        Ok(match self.checks().await? {
            Some(checks) if checks.recorded => zone_aligned(ranges, checks.set.zone_len()),
            _ => ranges,
        })
    }
}

/// The zone checks of `zones` for the rows of `start` (over split
/// `range`): `None` without zones, for a split task with no row to
/// evaluate, and where an equality's column has no zone map
/// ([`FilterZones::checks`]).
async fn split_checks<'a>(
    zones: Option<&'a FilterZones>,
    range: &Range<u64>,
    start: &Mask,
) -> Result<Option<&'a ZoneChecks>> {
    match zones {
        Some(zones) if !range.is_empty() && !start.all_false() => zones.checks().await,
        _ => Ok(None),
    }
}

/// The rows of `start` (over split `range`) in zones where every row holds
/// every value of a filter of equalities, `None` for none, beside the rest
/// of `start` for the filter to evaluate; without zones, `None` and
/// `start`. A zone qualifies where each equality's column has a zone map
/// whose bounds there are both its value (and, for a string column, no
/// null), the class all of the equalities' zone checks
/// ([`FilterZones::checks`]): the rule Vortex's pruning of `col != c`
/// applies, read for the split's own zones.
pub(super) async fn every_row_zones(
    zones: Option<&FilterZones>,
    range: &Range<u64>,
    start: Mask,
) -> Result<(Option<Mask>, Mask)> {
    let Some(checks) = split_checks(zones, range, &start).await? else {
        return Ok((None, start));
    };
    // Every row holds every value only where each zone's bounds are its
    // value alone: a class of all reads no record.
    let slices = split_slices(&checks.set.class_runs(range.clone()).all, range);
    if slices.is_empty() {
        return Ok((None, start));
    }
    let all = (&start).bitand(&Mask::from_slices(start.len(), slices));
    if all.all_false() {
        return Ok((None, start));
    }
    observe!(SplitAllRows(all.true_count() as u64));
    let rest = start.bitand(&!&all);
    Ok((Some(all), rest))
}

/// How many of the rows of `start` (over split `range`) a count takes
/// unread match, beside the rest of `start` for the filter to evaluate;
/// without zones, `0` and `start`. A count takes a zone where every row
/// holds every value by the rows of it `start` holds, as a read does
/// ([`every_row_zones`]), and a mixed zone by its record
/// ([`ZoneChecks::unread`]), a code column's alone.
pub(super) async fn unread_zones(
    zones: Option<&FilterZones>,
    range: &Range<u64>,
    start: Mask,
) -> Result<(usize, Mask)> {
    Ok(match split_checks(zones, range, &start).await? {
        Some(checks) => checks.unread(range, start),
        None => (0, start),
    })
}

impl ZoneChecks {
    /// [`unread_zones`] over these checks, in one walk of the zones of
    /// split `range`: the rows of `start` in zones of class all, and each
    /// mixed zone whose matches a record counts ([`recorded_part`]), where
    /// an equality's column records its zones' values. A record says how
    /// many of a zone's rows hold a code but not which, so it answers a
    /// count alone.
    fn unread(&self, range: &Range<u64>, start: Mask) -> (usize, Mask) {
        let mut all = Vec::new();
        let mut unread = Vec::new();
        let mut recorded = 0;
        for part in self.set.parts(range.clone()) {
            let rows =
                (part.rows.start - range.start) as usize..(part.rows.end - range.start) as usize;
            match self.set.class(part.zone) {
                ZoneClass::All => push_joined(&mut all, &rows),
                ZoneClass::Mixed { unsettled } if self.recorded => {
                    let selected = || start.slice(rows.clone()).all_true();
                    let Some(matches) = recorded_part(&self.set, &part, unsettled, selected) else {
                        continue;
                    };
                    observe!(ZoneRecorded(rows.len() as u64));
                    recorded += matches as usize;
                }
                _ => continue,
            }
            push_joined(&mut unread, &rows);
        }
        if unread.is_empty() {
            return (0, start);
        }
        let all = match all.is_empty() {
            true => 0,
            false => (&start)
                .bitand(&Mask::from_slices(start.len(), all))
                .true_count(),
        };
        if all > 0 {
            observe!(SplitAllRows(all as u64));
        }
        let unread = Mask::from_slices(start.len(), unread);
        let rest = start.bitand(&!&unread);
        (all + recorded, rest)
    }
}

/// The rows of `part`, of a mixed zone that leaves the checks `unsettled`
/// to its rows, holding its one unsettled equality's code, as that
/// equality's column recorded them: only where the zone leaves that
/// equality alone, `part` is the whole zone ([`ZoneSet::recorded_in`]) and
/// `selected`, asked last, answers that every row of it is selected. `None`
/// for a part the filter evaluates.
fn recorded_part(
    set: &ZoneSet,
    part: &ZonePart,
    unsettled: u32,
    selected: impl FnOnce() -> bool,
) -> Option<u64> {
    if unsettled.count_ones() != 1 {
        return None;
    }
    let matches = set.recorded_in(unsettled.trailing_zeros(), part)?;
    selected().then_some(matches)
}

/// Push `rows` onto `slices`, ascending, joined to the last slice where
/// that ends at `rows`' start.
fn push_joined(slices: &mut Vec<(usize, usize)>, rows: &Range<usize>) {
    match slices.last_mut() {
        Some((_, end)) if *end == rows.start => *end = rows.end,
        _ => slices.push((rows.start, rows.end)),
    }
}

/// `ranges`, ascending and disjoint, with each boundary two of them share
/// moved down to the start of its zone of `zone_len` rows (at least one),
/// so that no zone lies in both; a range that keeps no rows of its own then
/// joins the next. The ranges cover the same rows as before: a start no
/// range ends at stays, as does the last end.
fn zone_aligned(ranges: Vec<Range<u64>>, zone_len: u64) -> Vec<Range<u64>> {
    let mut aligned: Vec<Range<u64>> = Vec::with_capacity(ranges.len());
    for range in ranges {
        match aligned.last_mut() {
            Some(last) if last.end == range.start => {
                let boundary = range.start / zone_len * zone_len;
                if boundary > last.start {
                    last.end = boundary;
                    aligned.push(boundary..range.end);
                } else {
                    last.end = range.end;
                }
            }
            _ => aligned.push(range),
        }
    }
    aligned
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::zone_stats::zone_map::{ColumnZones, ZONE_ROWS};
    use std::sync::Arc;
    use vortex_buffer::buffer;

    /// Each boundary two ranges share moves down to its zone's start, a
    /// range left with no rows of its own joins the next, and a start or end
    /// no other range shares stays.
    #[test]
    #[allow(
        clippy::single_range_in_vec_init,
        reason = "the aligned ranges are a list of ranges, and one case holds just one"
    )]
    fn zone_aligned_moves_shared_boundaries_to_zone_starts() {
        assert_eq!(
            zone_aligned(vec![0..25, 25..50, 50..75], 10),
            [0..20, 20..50, 50..75]
        );
        assert_eq!(
            zone_aligned(vec![0..12, 12..15, 15..40], 10),
            [0..10, 10..40],
            "12..15 keeps no rows of its own"
        );
        assert_eq!(
            zone_aligned(vec![0..25, 50..75], 10),
            [0..25, 50..75],
            "no boundary shared"
        );
        assert_eq!(zone_aligned(vec![5..25, 25..30], 10), [5..20, 20..30]);
        assert_eq!(
            zone_aligned(vec![5..8, 8..30], 10),
            [5..30],
            "5..8 inside one zone"
        );
        assert_eq!(
            zone_aligned(vec![0..20, 20..30], 10),
            [0..20, 20..30],
            "a boundary on a zone start"
        );
    }

    /// A count takes a zone of class all by the rows of it selected, and a
    /// mixed zone by its record only where the zone leaves one equality to
    /// its rows, that equality's column recorded it, and the split holds and
    /// selects the whole zone. `g` (bit 0, code 5) holds code 5 alone in
    /// zone 0, in 100 rows of zones 1 and 2 as recorded, and in no row of
    /// zone 3; `p` (bit 1, code 7) holds code 7 alone in every zone but
    /// zone 2, which it leaves to its rows.
    #[test]
    fn unread_takes_every_row_zones_and_recorded_mixed_zones() {
        let z = ZONE_ROWS as u64;
        let record = || Some(vec![(4, ZONE_ROWS as u32 - 192), (5, 100), (6, 92)].into());
        let g = ColumnZones::from_bounds(buffer![5u64, 4, 4, 1], buffer![5u64, 6, 6, 3], z, 4 * z)
            .unwrap()
            .with_records(vec![None, record(), record(), None])
            .unwrap();
        let p = ColumnZones::from_bounds(buffer![7u64, 7, 1, 7], buffer![7u64, 7, 9, 7], z, 4 * z)
            .unwrap();
        let set = ZoneSet::new(
            vec![
                ZoneCheck::eq(0, 5, Arc::new(g)),
                ZoneCheck::eq(1, 7, Arc::new(p)),
            ],
            0,
        )
        .unwrap();
        let checks = ZoneChecks {
            set,
            recorded: true,
        };
        let zones = |range: Range<usize>| {
            Mask::from_slices(
                4 * ZONE_ROWS,
                vec![(range.start * ZONE_ROWS, range.end * ZONE_ROWS)],
            )
        };

        let (matches, rest) = checks.unread(&(0..4 * z), Mask::new_true(4 * ZONE_ROWS));
        assert_eq!(
            matches,
            ZONE_ROWS + 100,
            "zone 0 by its size, zone 1 by its record"
        );
        assert_eq!(
            rest,
            zones(2..4),
            "zone 2 leaves two equalities, zone 3 to pruning"
        );

        let holed = Mask::from_slices(
            4 * ZONE_ROWS,
            vec![(1, ZONE_ROWS + 10), (ZONE_ROWS + 11, 4 * ZONE_ROWS)],
        );
        let (matches, rest) = checks.unread(&(0..4 * z), holed.clone());
        assert_eq!(
            matches,
            ZONE_ROWS - 1,
            "zone 0's selected rows; zone 1 holed"
        );
        assert_eq!(rest, holed.bitand(&zones(1..4)));

        let (matches, rest) = checks.unread(&(z + 1..4 * z), Mask::new_true(3 * ZONE_ROWS - 1));
        assert_eq!(matches, 0, "a part of zone 1");
        assert!(rest.all_true());
    }

    /// A count cuts its ranges at zone starts only where an equality's
    /// column records its zones' values: Vortex cuts fifteen zones of rows
    /// into two even splits, the second starting inside zone 7, and a count
    /// over `g`, whose column records, moves that boundary down to zone 7's
    /// start, where one over `p`, zoned but recording nothing, keeps it.
    #[tokio::test]
    async fn count_ranges_cut_at_zone_starts_only_over_recorded_columns() {
        use crate::store::test_hooks::ForcedZones;
        use vortex_expr::{eq, get_item, lit, root};

        let _zones = ForcedZones::set(true);
        let quads = crate::tests::modular_quads(15 * ZONE_ROWS, 3, 4);
        let (_dir, path) =
            crate::tests::write_store_file(quads, crate::LayoutStrategy::Dictionary, vec![]).await;
        let file = crate::tests::open_mapped(&path).await;
        let z = ZONE_ROWS as u64;
        let splits = file.splits().unwrap().to_vec();
        assert_eq!(
            splits,
            [0..15 * z / 2, 15 * z / 2..15 * z],
            "two even splits"
        );
        let zones = |column| {
            let filter = PushedFilter::new(eq(get_item(column, root()), lit(0u64)));
            FilterZones::of(&file, &filter, 15 * ZONE_ROWS).unwrap()
        };

        let g = zones("g");
        let ranges = g.count_ranges(splits.clone()).await.unwrap();
        assert_eq!(ranges, [0..7 * z, 7 * z..15 * z], "g records");
        let p = zones("p");
        assert!(p.checks().await.unwrap().is_some(), "p is zoned");
        let ranges = p.count_ranges(splits.clone()).await.unwrap();
        assert_eq!(ranges, splits, "p records nothing");
    }
}
