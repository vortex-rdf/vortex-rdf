//! How a residual compare counts its matches: a capped count part by part,
//! as it may stop at its first ([`count`](ResidualCompare::count)); a full
//! count zone by zone, or the whole selection compared once
//! ([`full_count`](ResidualCompare::full_count)). Either counts a mixed
//! zone's matches unread where it can, from the zone's record or its
//! column's encoding ([`Unread`]), as a window counts the zones it skips.

use std::ops::Range;
use std::sync::Arc;

use crate::error::Result;
use crate::observe::observe;
use crate::store::array::unsigned_value;
use crate::store::view::selection::{RowSelection, SelectedRows};
use crate::zone_stats::zone_set::{ZoneClass, ZonePart, ZoneSet};

use super::{Classes, Part, ResidualCompare, Step, every_eq, part_of, span};

impl ResidualCompare<'_> {
    /// How many rows match, stopping once `cap` are counted (`None`:
    /// every one, [`full_count`](Self::full_count)): the count, or at least
    /// `cap` and never more than the count. A capped count goes part by
    /// part, each counted unread where it can be ([`unread`](Self::unread))
    /// and by its matches otherwise ([`matched`](Self::matched)), as it may
    /// stop at its first.
    pub(crate) fn count(&self, cap: Option<usize>) -> Result<usize> {
        let Some(cap) = cap else {
            return Ok(self.full_count()?.0);
        };
        let Some(span) = span(&self.selected_rows()) else {
            return Ok(0);
        };
        // The search for the zones not counted unread, made for the first.
        let (mut count, mut search) = (0, None);
        for part in self.parts(span, cap) {
            if count >= cap {
                break;
            }
            count += match self.unread(&part) {
                Some(matches) => matches,
                None => {
                    let search = search.get_or_insert_with(|| self.zone_search());
                    self.matched(&part, search.as_mut())?.len(self.len())
                }
            };
        }
        Ok(count)
    }

    /// How many rows match, beside every match where the count compared the
    /// whole selection once to find them, for a caller that keeps them: in
    /// pieces always; by zones, which plan every zone first
    /// ([`zone_count`](Self::zone_count)), where their compares would hold
    /// enough of it ([`compares_whole`](Self::compares_whole)). The matches
    /// are [`rows`](Self::rows)'.
    pub(crate) fn full_count(&self) -> Result<(usize, Option<RowSelection>)> {
        let Some(span) = span(&self.selected_rows()) else {
            return Ok((0, None));
        };
        match self.classes {
            Classes::Zoned(set) => self.zone_count(set, span),
            Classes::Pieces { .. } => {
                let matches = self.rows()?;
                Ok((matches.len(self.len()), Some(matches)))
            }
        }
    }

    /// [`full_count`](Self::full_count) by zones: the walk's steps
    /// ([`steps`](Self::steps)), a mixed zone counted unread where it can be
    /// ([`unread_plan`](Self::unread_plan)), summed; or the whole selection
    /// compared once instead ([`compares_whole`](Self::compares_whole)),
    /// its matches handed back. Where this compares whole, so does
    /// [`rows_by`](Self::rows_by), its steps comparing every mixed zone.
    fn zone_count(&self, set: &ZoneSet, span: Range<u64>) -> Result<(usize, Option<RowSelection>)> {
        let rows = self.selected_rows();
        let steps = self.steps(set, &rows, span, |zone, selected, bits| {
            match self.unread_plan(set, zone, selected, bits) {
                Some(plan) => Step::Unread(plan),
                None => Step::Compare(bits),
            }
        });
        if self.compares_whole(&rows, &steps, self.work()) {
            let every = every_eq(self.eqs.len());
            let matches = self.compare(self.selection.clone(), every)?;
            return Ok((matches.len(self.len()), Some(matches)));
        }
        let mut count = 0;
        for (run, step) in steps {
            count += match step {
                Step::Skip => 0,
                Step::Take => {
                    let part = part_of(&rows, run);
                    self.observe_taken(&part);
                    part.len(self.len())
                }
                Step::Unread(plan) => unread_count(plan),
                Step::Compare(bits) => self.compare(part_of(&rows, run), bits)?.len(self.len()),
            };
        }
        Ok((count, None))
    }

    /// A part's matches counted unread, where a zone's can be: none in a
    /// "none" zone, the rows of an "all" zone, a mixed zone's from its
    /// record or its column's encoding ([`unread_plan`](Self::unread_plan)).
    /// `None` for a zone that must be compared, and for every run of zones
    /// and piece.
    pub(super) fn unread(&self, part: &Part<'_>) -> Option<usize> {
        let Part::Zone {
            set,
            zone,
            selected,
            class,
        } = part
        else {
            return None;
        };
        match *class {
            ZoneClass::None => Some(0),
            ZoneClass::All => {
                self.observe_taken(selected);
                Some(selected.len(self.len()))
            }
            ZoneClass::Mixed { unsettled } => self
                .unread_plan(set, zone, selected, unsettled)
                .map(unread_count),
        }
    }

    /// How a mixed zone's selected rows `part` are counted unread, where its
    /// one equality left to compare (`bits`) allows: the zone's recorded
    /// count of the code when the selection holds the whole zone
    /// ([`ZoneSet::recorded_in`]), else the column's encoding counted over
    /// the selected rows when they are contiguous (`count_eq`). `None` when
    /// neither applies.
    fn unread_plan(
        &self,
        set: &ZoneSet,
        zone: &ZonePart,
        part: &RowSelection,
        bits: u32,
    ) -> Option<Unread> {
        let len = self.len();
        if bits.count_ones() != 1 {
            return None;
        }
        let eq = bits.trailing_zeros();
        let (field, value) = &self.eqs[eq as usize];
        let code = unsigned_value(value)?;
        let whole = set.zone_rows(zone.zone);
        let rows = whole.end - whole.start;
        if part.len(len) as u64 == rows
            && let Some(matches) = set.recorded_in(
                eq,
                &ZonePart {
                    zone: zone.zone,
                    rows: whole,
                },
            )
        {
            return Some(Unread::Recorded { rows, matches });
        }
        let SelectedRows::Run(run) = part.as_rows(len) else {
            return None;
        };
        let column = Arc::clone(
            self.table
                .probes
                .by_name(self.table.rows, field)
                .flatten()?,
        );
        Some(Unread::Encoded { column, code, run })
    }
}

/// How a mixed zone's matches are counted without reading them
/// ([`ResidualCompare::unread`]).
pub(super) enum Unread {
    /// The zone's recorded count of the code, for a zone of `rows` rows.
    Recorded { rows: u64, matches: u64 },
    /// The column's encoding, through the table's probe of it, counted over
    /// the contiguous selected rows `run` for `code`.
    Encoded {
        column: Arc<vortex_rdf_encoded_search::OwnedSortedProbe>,
        code: u64,
        run: Range<usize>,
    },
}

/// The matches `plan` counts.
fn unread_count(plan: Unread) -> usize {
    match plan {
        Unread::Recorded { rows, matches } => {
            // The zone's rows feed the test event alone.
            let _ = rows;
            observe!(ZoneRecorded(rows));
            matches as usize
        }
        Unread::Encoded { column, code, run } => {
            observe!(ZoneCounted(run.len() as u64));
            column.probe().count_eq(run.start, run.len(), code)
        }
    }
}
