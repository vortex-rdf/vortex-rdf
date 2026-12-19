//! A located run's rows by their zones, once its statistics are asked
//! (`located/statistics.rs`): where the zones of its table class every check
//! and keep of the run, its windows are found and its matches counted zone by
//! zone, a zone of class none skipped and one of class all taken unread; and
//! a keep the zones of the table its codes are read from class is tested
//! only in the zones that leave it mixed.

use super::keep::RunKeep;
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
    /// zones: the zone holding the window's first match found by the zones'
    /// counts ([`zone_matches`](Self::zone_matches)), the window read from
    /// there a zone at a time, and the count, when `whole`, finished by the
    /// counts of the zones past it ([`zone_count`](Self::zone_count)).
    pub(super) async fn zoned_window(
        &self,
        zones: &ZoneSet,
        offset: usize,
        limit: Option<usize>,
        whole: bool,
    ) -> Result<(u64, Rows)> {
        let run = &self.positions();
        let parts: Vec<ZonePart> = zones.parts(run.clone()).collect();
        let mut cursor = WindowCursor::new(offset, limit);
        // Until the zone holding the window's first match, each zone is
        // skipped by its count: unread where the zones count it, else read
        // once, its matches taken where the window starts in it.
        let mut before = true;
        let mut at = 0;
        while at < parts.len() && !cursor.is_full() {
            let part = &parts[at];
            at += 1;
            if before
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
            if before && cursor.skips(kept.len()) {
                continue;
            }
            before = false;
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

    /// Of `rows`, those every keep of `keeps` admits, as `zones` (the keeps'
    /// zone maps over the table `rows` are read from) class them: a row in a
    /// zone of class none is dropped and one of class all kept unread; the
    /// rows of the zones of class mixed are read once for each keep they
    /// leave unsettled, in order, at the rows the keeps before it left, one
    /// read a keep across all the zones of `rows` that leave it unsettled.
    /// The rows are narrowed in
    /// place, so a keep every zone leaves unsettled costs the zones' classes
    /// beside its test, and no copy of the rows.
    pub(super) async fn kept_by_zones<'a>(
        &'a self,
        zones: &ZoneSet,
        rows: Rows,
        keeps: impl Iterator<Item = &'a RunKeep>,
    ) -> Result<Rows> {
        let mut ids = rows.into_ids();
        let mut runs = zone_runs(zones, &mut ids);
        for keep in keeps {
            if ids.is_empty() {
                break;
            }
            let mask = keep.mask();
            let unsettled = |bits: u32| bits & mask != 0;
            let column = &self.table.columns()[keep.slot];
            let codes = if runs.iter().all(|&(_, bits)| unsettled(bits)) {
                observe!(LocatedKeepRead(ids.len() as u64));
                column.take(&ids).await?
            } else {
                let (mut read, mut start) = (Vec::new(), 0);
                for &(end, bits) in &runs {
                    if unsettled(bits) {
                        read.extend_from_slice(&ids[start..end]);
                    }
                    start = end;
                }
                if read.is_empty() {
                    continue;
                }
                observe!(LocatedKeepRead(read.len() as u64));
                column.take(&read).await?
            };
            let mut admits = codes.iter().map(|&code| keep.test.admits(code));
            let (mut kept, mut start) = (0, 0);
            for (end, bits) in &mut runs {
                if unsettled(*bits) {
                    for at in start..*end {
                        if admits.next() == Some(true) {
                            ids[kept] = ids[at];
                            kept += 1;
                        }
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
/// one class, each the index of `ids` its rows end at beside the keeps that
/// class leaves unsettled (none where every keep admits its rows). A zone's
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
