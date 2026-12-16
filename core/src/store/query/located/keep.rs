//! A probe's keeps on the located run of its pattern
//! ([`LocatedRun::keep`]): each keep narrows the run by the cheapest step
//! its slot allows, as a served view's keep does (`query/served/keep.rs`).
//! A slot the pattern binds holds one code over the run, which the keep
//! admits or not; the slot the run sorts, the key after its bound prefix,
//! is searched for the keep's span, which a range, or a set of one code,
//! fills; any other keep is tested on the run's rows as its blocks are read
//! ([`kept`](LocatedRun::kept)), on a run of at most
//! [`LOCATED_KEEP_MAX_ROWS`] positions once the other keeps have narrowed
//! it. A longer run declines, for the general match, whose keeps look their
//! rows up where that costs less than a pass.
//!
//! [`LOCATED_KEEP_MAX_ROWS`]: crate::store::query::keep::cost::LOCATED_KEEP_MAX_ROWS

use std::ops::Range;

use super::run::{LocatedRun, Rows, RunTable};
use super::statistics::Statistics;
use crate::error::Result;
use crate::observe::observe;
use crate::store::query::keep::cost::located_keep_rows;
use crate::store::query::keep::{Keep, KeepTest};
use crate::store::schema::QuadColumn;

/// A probe's keep that a [`LocatedRun`] tests on its rows as they are read
/// ([`kept`](LocatedRun::kept)).
pub(super) struct RunKeep {
    /// The slot whose codes the keep tests, `(s, p, o, g)`: one the pattern
    /// leaves free.
    slot: usize,
    test: KeepTest,
}

impl LocatedRun {
    /// The run narrowed by `keeps`: an empty keep leaves no row; a keep on a
    /// bound slot leaves the run as it is or no row, by the bound code
    /// alone; one on the slot the run sorts narrows it to the keep's span by
    /// binary search ([`searched`](Self::searched)), which applies a range,
    /// or a set of one code, whole. Every other keep is left to test on the
    /// run's rows as its blocks are read ([`kept`](Self::kept)), where the
    /// run, narrowed by the rest, holds at most [`located_keep_rows`]
    /// positions: such a run asks no statistics, whose zones count its
    /// checks alone. `false` declines a longer one.
    pub(super) async fn keep(&mut self, keeps: &[(QuadColumn, Keep)]) -> Result<bool> {
        let mut tested = Vec::new();
        for (column, keep) in keeps {
            if self.len() == 0 {
                return Ok(true);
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
                tested.push((slot, keep));
            }
        }
        let rows = self.len();
        if tested.is_empty() || rows == 0 {
            return Ok(true);
        }
        if rows > located_keep_rows() {
            observe!(LocatedKeepDeclined);
            return Ok(false);
        }
        observe!(LocatedKeepTested(rows));
        self.statistics = Statistics::Settled;
        let rows = usize::try_from(rows).unwrap_or(usize::MAX);
        self.keeps = tested
            .into_iter()
            .map(|(slot, keep)| RunKeep {
                slot,
                test: keep.test(rows),
            })
            .collect();
        Ok(true)
    }

    /// Of a block's `rows`, which passed the run's checks, those every keep
    /// left to test admits ([`keep`](Self::keep)), in order: each keep's
    /// slot read at the rows the keeps before it left. With no keep to test,
    /// `rows` as they are.
    pub(super) async fn kept(&self, mut rows: Rows) -> Result<Rows> {
        for keep in &self.keeps {
            if rows.is_empty() {
                break;
            }
            let codes = self.column(keep.slot, &rows).await?;
            let admitted = rows
                .into_ids()
                .into_iter()
                .zip(codes.iter())
                .filter(|&(_, &code)| keep.test.admits(code))
                .map(|(row, _)| row)
                .collect();
            rows = Rows::Ids(admitted);
        }
        Ok(rows)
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
