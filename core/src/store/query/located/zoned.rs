//! A located run's rows by their zones, once its statistics are asked
//! (`located/statistics.rs`): where the zones of its table class every check
//! and keep of the run, its windows are found and its matches counted zone by
//! zone, a zone of class none skipped and one of class all taken unread; and
//! a check by row id or a keep the zones of the table its codes are read from
//! class is read only in the zones that leave it mixed.

use super::keep::RowTest;
use super::run::{Check, LocatedRun, Rows};
use crate::counters::{self, note};
use crate::error::Result;
use crate::observe::observe;
use crate::store::read::window_cursor::WindowCursor;
use crate::zone_stats::zone_set::{ZoneClass, ZonePart, ZoneSet};

impl LocatedRun {
    /// The zones that decide the run's every check and keep, where the
    /// statistics class them all: the run's matches are counted zone by
    /// zone ([`zoned_window`](Self::zoned_window)). A run with a check by row
    /// id has none, as a zone its positions' zones take whole may hold rows
    /// that check fails, and is read a block at a time.
    pub(super) fn zoned(&self) -> Option<&ZoneSet> {
        let zones = self.zones()?;
        let bits = zones.bits();
        let decided = self.checks.iter().all(Check::is_positional)
            && self.keeps.iter().all(|keep| keep.mask() & bits != 0);
        decided.then_some(zones)
    }

    /// [`window_of_matches`](Self::window_of_matches) of a run decided by
    /// zones, from its row `from` on, `cursor` holding the matches a walk a
    /// block at a time met before it (none from the run's first row): the
    /// zone holding the window's first match found by the zones' counts
    /// ([`zone_matches`](Self::zone_matches)), the window read from there a
    /// zone at a time, and the count, when `whole`, finished by the counts of
    /// the zones past it ([`zone_count`](Self::zone_count)).
    pub(super) async fn zoned_window(
        &self,
        zones: &ZoneSet,
        mut cursor: WindowCursor<u64>,
        from: u64,
        whole: bool,
    ) -> Result<(u64, Rows)> {
        let run = &self.positions();
        let parts: Vec<ZonePart> = zones.parts(run.start + from..run.end).collect();
        let mut at = 0;
        while at < parts.len() && !cursor.is_full() {
            let part = &parts[at];
            at += 1;
            // Until the zone holding the window's first match, each zone is
            // skipped by its count, unread where the zones count it; a zone
            // read has its matches taken where the window starts in it.
            if cursor.before_window()
                && let ZoneMatches::Counted(n) = self.zone_matches(zones, part).await?
                && cursor.skips(n as usize)
            {
                continue;
            }
            let rows = &part.rows;
            let kept = self
                .block(rows.start - run.start..rows.end - run.start)
                .await?
                .into_ids();
            cursor.take(&kept);
        }
        let (window, counted) = cursor.finish(at == parts.len());
        let mut total = counted.at_least() as u64;
        if whole {
            for part in &parts[at..] {
                total += self.zone_count(zones, part).await?;
            }
        }
        Ok((total, Rows::Ids(window)))
    }

    /// The matches of the run's positions `part` (a zone's, one of
    /// `zones`'), as far as they are counted unread ([`ZoneMatches`]): none
    /// for a zone of class none, its rows for one of class all, and for a
    /// mixed zone with one check or keep unsettled there its recorded rows
    /// of the codes when the part is the whole zone
    /// ([`ZoneSet::recorded_in`]), else, for a positional check, its rows
    /// counted on the check's column's encoding ([`Column::count_eq`]); any
    /// other mixed zone's matches are known by reading its rows.
    async fn zone_matches(&self, zones: &ZoneSet, part: &ZonePart) -> Result<ZoneMatches> {
        let rows = part.rows.clone();
        let unsettled = match zones.class(part.zone) {
            ZoneClass::None => {
                note(counters::ZONE_NONE, rows.end - rows.start);
                return Ok(ZoneMatches::Counted(0));
            }
            ZoneClass::All => {
                note(counters::ZONE_ALL, rows.end - rows.start);
                return Ok(ZoneMatches::Counted(rows.end - rows.start));
            }
            ZoneClass::Mixed { unsettled } => unsettled,
        };
        if unsettled.count_ones() != 1 {
            return Ok(ZoneMatches::Unsettled(unsettled));
        }
        let bit = unsettled.trailing_zeros();
        if let Some(matches) = zones.recorded_in(bit, part) {
            observe!(ZoneRecorded(rows.end - rows.start));
            note(counters::ZONE_RECORDED, rows.end - rows.start);
            return Ok(ZoneMatches::Counted(matches));
        }
        let Some((check, column)) = self.positional(bit as usize) else {
            return Ok(ZoneMatches::Unsettled(unsettled));
        };
        observe!(ZoneCounted(rows.end - rows.start));
        note(counters::ZONE_COUNTED, rows.end - rows.start);
        Ok(ZoneMatches::Counted(
            column.count_eq(rows, check.code).await?,
        ))
    }

    /// The matches of the run's positions `part` (a zone's, one of
    /// `zones`'), counted: unread where the zones count them
    /// ([`zone_matches`](Self::zone_matches)), else read for the checks
    /// and keeps the zone leaves unsettled.
    async fn zone_count(&self, zones: &ZoneSet, part: &ZonePart) -> Result<u64> {
        Ok(match self.zone_matches(zones, part).await? {
            ZoneMatches::Counted(matches) => matches,
            ZoneMatches::Unsettled(bits) => {
                self.checked_rows(part.rows.clone(), bits).await?.len() as u64
            }
        })
    }

    /// Of `rows`, those every test of `tests` passes, in order, as `zones`
    /// (the zone maps of the table `rows` are read from) class them: a row
    /// in a zone of class none is dropped and one of class all passes every
    /// test the zones class unread; each test is read at the rows the tests
    /// before it left in the zones that leave it unsettled, one read a test
    /// across all of them, and at every row where the zones do not class it.
    /// The rows a test passes among those it reads replace them in place, a
    /// run of zones' at once ([`narrow`]).
    pub(super) async fn kept_by_zones(
        &self,
        zones: &ZoneSet,
        rows: Rows,
        tests: &[RowTest<'_>],
    ) -> Result<Rows> {
        let mut ids = rows.into_ids();
        let mut runs = zone_runs(zones, &mut ids);
        let classed = zones.bits();
        for &test in tests {
            if ids.is_empty() {
                break;
            }
            // A test the zones do not class, a check of a slot other than
            // the graph by row id or every keep beside one past a class's
            // bits, is unsettled in every zone.
            let mask = test.mask();
            let unsettled = |bits: u32| classed & mask == 0 || bits & mask != 0;
            let gathered;
            let read: &[u64] = match runs.iter().all(|&(_, bits)| unsettled(bits)) {
                true => &ids,
                false => {
                    gathered = unsettled_rows(&ids, &runs, unsettled);
                    &gathered
                }
            };
            if read.is_empty() {
                continue;
            }
            let passed = match test {
                RowTest::ById(check, other) => self.by_id(check, other, read.to_vec()).await?,
                RowTest::Keep(keep) => {
                    observe!(LocatedKeepRead(read.len() as u64));
                    let codes = self.table.columns()[keep.slot].take(read).await?;
                    let mut passed = read.to_vec();
                    // One code a row, in the rows' order.
                    passed.truncate(codes.len());
                    keep.test.retain(&mut passed, |at, _| codes[at]);
                    passed
                }
            };
            narrow(&mut ids, &mut runs, unsettled, &passed);
        }
        Ok(Rows::Ids(ids))
    }
}

/// What a run's zones tell of the matches at a zone's positions, unread
/// ([`zone_matches`](LocatedRun::zone_matches)).
enum ZoneMatches {
    /// So many, by the zone's class, a record or a column's encoding.
    Counted(u64),
    /// Known by reading the rows for the checks and keeps these bits name.
    Unsettled(u32),
}

/// `ids`, ascending, by the zones of `zones` they fall in: the rows of the
/// zones of class none dropped, in place, and the rest as runs of zones of
/// one class, each the index of `ids` its rows end at beside the checks that
/// class leaves unsettled (none where every check passes its rows). A zone's
/// rows are found by binary search, so the runs cost a class a zone.
fn zone_runs(zones: &ZoneSet, ids: &mut Vec<u64>) -> Vec<(usize, u32)> {
    let zone_len = zones.zone_len();
    let mut runs: Vec<(usize, u32)> = Vec::new();
    let (mut kept, mut start) = (0, 0);
    while let Some(&first) = ids.get(start) {
        let zone = first / zone_len;
        let zone_end = (zone + 1).saturating_mul(zone_len);
        let end = start + ids[start..].partition_point(|&id| id < zone_end);
        let rows = (end - start) as u64;
        let unsettled = match zones.class(zone) {
            ZoneClass::None => {
                note(counters::ZONE_NONE, rows);
                start = end;
                continue;
            }
            ZoneClass::All => {
                note(counters::ZONE_ALL, rows);
                0
            }
            ZoneClass::Mixed { unsettled } => unsettled,
        };
        if kept != start {
            ids.copy_within(start..end, kept);
        }
        kept += end - start;
        match runs.last_mut() {
            Some((run_end, bits)) if *bits == unsettled => *run_end = kept,
            _ => runs.push((kept, unsettled)),
        }
        start = end;
    }
    ids.truncate(kept);
    runs
}

/// The rows of `ids` in the runs of `runs` ([`zone_runs`]) whose bits
/// `unsettled` holds for, in order.
fn unsettled_rows(ids: &[u64], runs: &[(usize, u32)], unsettled: impl Fn(u32) -> bool) -> Vec<u64> {
    let (mut rows, mut start) = (Vec::new(), 0);
    for &(end, bits) in runs {
        if unsettled(bits) {
            rows.extend_from_slice(&ids[start..end]);
        }
        start = end;
    }
    rows
}

/// `ids` narrowed in place, as `runs` ([`zone_runs`]) cut them: of each run
/// whose bits `unsettled` holds for, the rows of `passed` (the rows a test
/// passed among those runs' rows, ascending as `ids` is), and every row of
/// the others, each run's end moved with its rows. A run's passed rows are
/// those of `passed` up to its last row, copied at once.
fn narrow(
    ids: &mut Vec<u64>,
    runs: &mut [(usize, u32)],
    unsettled: impl Fn(u32) -> bool,
    mut passed: &[u64],
) {
    let (mut kept, mut start) = (0, 0);
    for (end, bits) in runs.iter_mut() {
        if unsettled(*bits) {
            // Read before the copy, which may reach it; a run the tests
            // before emptied has none, and keeps none.
            if let Some(&last) = ids[start..*end].last() {
                let (run, rest) = passed.split_at(passed.partition_point(|&row| row <= last));
                ids[kept..kept + run.len()].copy_from_slice(run);
                kept += run.len();
                passed = rest;
            }
        } else {
            if kept != start {
                ids.copy_within(start..*end, kept);
            }
            kept += *end - start;
        }
        start = *end;
        *end = kept;
    }
    ids.truncate(kept);
}

#[cfg(test)]
mod tests {
    use super::narrow;

    /// A narrowing keeps the rows passed of a run the test reads, every row
    /// of one it leaves settled, and none of one the tests before emptied,
    /// each run's end moved with its rows.
    #[test]
    fn narrow_keeps_passed_rows_settled_runs_and_emptied_runs_empty() {
        // An emptied run first, then runs the test reads (bit 1) beside one
        // it leaves settled (bit 0).
        let mut ids = vec![10, 11, 12, 20, 21, 30, 31];
        let mut runs = [(0, 1), (3, 1), (5, 0), (7, 1)];
        narrow(&mut ids, &mut runs, |bits| bits & 1 != 0, &[11, 31]);
        assert_eq!(ids, [11, 20, 21, 31]);
        assert_eq!(runs, [(0, 1), (1, 1), (3, 0), (4, 1)]);
    }
}
