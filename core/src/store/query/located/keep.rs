//! A probe's keeps on the located run of its pattern
//! ([`LocatedRun::keep`]): each keep narrows the run by the cheapest step
//! its slot allows, as a served view's keep does (`query/served/keep.rs`).
//! A slot the pattern binds holds one code over the run, which the keep
//! admits or not; the slot the run sorts, the key after its bound prefix,
//! is searched for the keep's span, which a range, or a set of one code,
//! fills; any other keep would be tested row by row, which a located run
//! declines, for the general match to answer.

use std::ops::Range;

use super::run::{LocatedRun, RunTable};
use crate::error::Result;
use crate::observe::observe;
use crate::store::query::keep::Keep;
use crate::store::schema::QuadColumn;

impl LocatedRun {
    /// The run narrowed by `keeps`, in order: an empty keep leaves no row; a
    /// keep on a bound slot leaves the run as it is or no row, by the bound
    /// code alone; one on the slot the run sorts narrows it to the keep's
    /// span by binary search ([`searched`](Self::searched)), which applies a
    /// range, or a set of one code, whole. `false` declines the run: a keep
    /// left to test row by row, a wider set or a keep on any other slot.
    pub(super) async fn keep(&mut self, keeps: &[(QuadColumn, Keep)]) -> Result<bool> {
        for (column, keep) in keeps {
            if self.len() == 0 {
                break;
            }
            let slot = column.index();
            if keep.is_empty() {
                self.clear_rows();
            } else if let Some(code) = self.codes[slot] {
                observe!(LocatedKeepPinned);
                if !keep.admits(code) {
                    self.clear_rows();
                }
            } else if !self.searched(slot, keep).await? {
                observe!(LocatedKeepDeclined);
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Whether `keep` on `slot` is applied whole by searching the run: on
    /// the slot a sorted run sorts, the run is narrowed to the keep's span,
    /// from the first row holding its first code to the last holding its
    /// last ([`span`](Self::span)), which holds exactly the rows a range, or
    /// a set of one code, admits. `false` leaves a wider set to test on the
    /// narrowed run, and a keep on any other slot, or one whose search a
    /// chunk declines, to test on the run as it is.
    async fn searched(&mut self, slot: usize, keep: &Keep) -> Result<bool> {
        let Some(span) = self.span(slot, keep).await? else {
            return Ok(false);
        };
        observe!(LocatedKeepSearched);
        self.narrow(span);
        Ok(match keep {
            Keep::Range(..) => true,
            Keep::Set(codes) => codes.len() == 1,
        })
    }

    /// The run's positions from the first holding `keep`'s first code to the
    /// last holding its last, found by binary search in `slot`'s column,
    /// where the run is a sorted table's and `slot` the key after its bound
    /// prefix: a range's `lo..hi`, a set's first code to its last. `None`
    /// where the run does not sort `slot`, or a chunk declines a search.
    async fn span(&self, slot: usize, keep: &Keep) -> Result<Option<Range<u64>>> {
        let RunTable::Sorted {
            columns,
            sorted_slot: Some(sorted),
            ..
        } = &self.table
        else {
            return Ok(None);
        };
        if *sorted != slot {
            return Ok(None);
        }
        let column = &columns[slot];
        let run = self.positions();
        // `bounds_in` answers a code's rows: their start is where the code's
        // first row is or would be, their end past its last.
        let (from, to) = match keep {
            Keep::Range(lo, hi) => {
                let Some(from) = column.bounds_in(run.clone(), *lo).await? else {
                    return Ok(None);
                };
                let Some(to) = column.bounds_in(from.start..run.end, *hi).await? else {
                    return Ok(None);
                };
                (from.start, to.start)
            }
            Keep::Set(codes) => {
                let (Some(&first), Some(&last)) = (codes.first(), codes.last()) else {
                    return Ok(Some(run.start..run.start));
                };
                let Some(from) = column.bounds_in(run.clone(), first).await? else {
                    return Ok(None);
                };
                let Some(to) = column.bounds_in(from.start..run.end, last).await? else {
                    return Ok(None);
                };
                (from.start, to.end)
            }
        };
        Ok(Some(from..to))
    }
}
