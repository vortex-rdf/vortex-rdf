//! A probe whose rows are found and not read yet ([`FoundProbe`]).

use std::time::Duration;

use vortex_buffer::Buffer;

use super::run::{LocatedRun, RunTable};
use crate::Probe;
use crate::error::Result;
use crate::observe::observe;
use crate::store::VortexRdfStore;
use crate::store::query::batch::Coded;
use crate::store::schema::TermCode;

/// The most that a brief read ([`FoundProbe`]) costs, in rows that lie side by
/// side.
const BRIEF: u64 = 4_096;

/// What a row that lies scattered over the quad table costs, in rows that lie
/// side by side.
const SCATTERED_ROW: u64 = 16;

/// A probe whose rows are found and not read yet
/// ([`find_probe`](VortexRdfStore::find_probe)): it says whether a read of
/// them is brief, then reads them. A brief read takes less time than waking
/// another thread does, so a caller makes it at once where it would hand a
/// longer one to another thread, or give up a lock for it.
pub struct FoundProbe<'a> {
    store: &'a VortexRdfStore,
    rows: FoundRows<'a>,
}

/// Where a [`FoundProbe`]'s rows are.
// A run is what nearly every probe finds: boxed, each would cost an
// allocation.
#[allow(clippy::large_enum_variant)]
enum FoundRows<'a> {
    /// A located run's, and of those that match the probe's window.
    Run {
        run: LocatedRun<'a>,
        offset: usize,
        limit: Option<usize>,
    },
    /// None: the dictionary lacks one of the probe's terms.
    Empty,
    /// Not known: the probe's own reads find them.
    Unknown(Coded<'a>),
}

impl VortexRdfStore {
    /// `probe`, its rows found and none of them read: its terms looked up as
    /// codes and the run of rows answering its pattern located, as
    /// [`count_probe`](Self::count_probe) and
    /// [`probe_codes`](Self::probe_codes) do before they read, whose answers
    /// the found probe's reads give. Where no run answers the probe, or a
    /// keep has still to be applied, how many rows they take is not known
    /// before they have read them, and none counts as brief.
    pub async fn find_probe<'a>(&'a self, probe: &'a Probe) -> Result<FoundProbe<'a>> {
        let found = |rows| FoundProbe { store: self, rows };
        if self.has_pending_keeps() {
            return Ok(found(FoundRows::Unknown(Coded::Given(probe))));
        }
        // Asked first: a probe taken as given builds no lookup future.
        let coded = match self.coded_as_given(probe) {
            Some(given) => Some(given),
            None => self.coded(probe).await?,
        };
        let Some(probe) = coded else {
            return Ok(found(FoundRows::Empty));
        };
        let run = match probe.keeps.is_empty() {
            true => self.probe_run(&probe).await?,
            false => None,
        };
        let Some(run) = run else {
            return Ok(found(FoundRows::Unknown(probe)));
        };
        observe!(ProbeLocated);
        let (offset, limit) = (probe.offset, probe.limit);
        Ok(found(FoundRows::Run { run, offset, limit }))
    }
}

// The reads take the found probe by reference: by value, its run would be
// copied into their futures.
impl FoundProbe<'_> {
    /// Longer than a probe takes to be found and read briefly where the
    /// pages it reads are in memory: one that took longer may have waited for
    /// its file. An unoptimised build takes up to a hundred times as long.
    pub const WAITED: Duration = match cfg!(debug_assertions) {
        true => Duration::from_millis(5),
        false => Duration::from_micros(50),
    };

    /// Whether [`count`](Self::count) is brief.
    pub fn counts_briefly(&self) -> bool {
        self.count_cost() <= BRIEF
    }

    /// Whether [`codes`](Self::codes) is brief.
    pub fn reads_briefly(&self) -> bool {
        self.read_cost() <= BRIEF
    }

    /// What [`count`](Self::count) costs at most, in rows that lie side by
    /// side: `u64::MAX` where that is not known.
    pub(crate) fn count_cost(&self) -> u64 {
        self.cost(self.rows_to_count())
    }

    /// What [`codes`](Self::codes) costs at most, likewise.
    pub(crate) fn read_cost(&self) -> u64 {
        self.cost(self.rows_to_read())
    }

    /// What it costs to read `rows` of its rows.
    fn cost(&self, rows: Option<u64>) -> u64 {
        let row = if self.scattered() { SCATTERED_ROW } else { 1 };
        rows.map_or(u64::MAX, |rows| rows.saturating_mul(row))
    }

    /// How many rows [`count`](Self::count) reads at most: none of a run
    /// whose every row matches, counted whole. `None` where that is not known.
    pub(crate) fn rows_to_count(&self) -> Option<u64> {
        match &self.rows {
            FoundRows::Run {
                run, limit: None, ..
            } if run.exact() => Some(0),
            _ => self.rows_to_read(),
        }
    }

    /// How many rows [`codes`](Self::codes) reads at most: the window's of a
    /// run whose every row matches, every row of a run that checks them.
    /// `None` where that is not known.
    pub(crate) fn rows_to_read(&self) -> Option<u64> {
        match &self.rows {
            FoundRows::Run { run, offset, limit } if run.exact() => {
                let window = run.exact_window(*offset, *limit);
                Some(window.end - window.start)
            }
            FoundRows::Run { run, .. } => Some(run.len()),
            FoundRows::Empty => Some(0),
            FoundRows::Unknown(_) => None,
        }
    }

    /// Whether those rows lie scattered over the quad table, each where a
    /// reference index's id says, rather than side by side in a copy or in
    /// the quad table's own order. `false` where the rows are not known.
    pub(crate) fn scattered(&self) -> bool {
        match &self.rows {
            FoundRows::Run { run, .. } => !matches!(run.table, RunTable::Sorted { .. }),
            FoundRows::Empty | FoundRows::Unknown(_) => false,
        }
    }

    /// The probe's row count, as [`count_probe`](VortexRdfStore::count_probe)
    /// gives it.
    pub async fn count(&mut self) -> Result<usize> {
        match &mut self.rows {
            FoundRows::Run { run, offset, limit } => Ok(run.count(*offset, *limit).await? as usize),
            FoundRows::Empty => Ok(0),
            FoundRows::Unknown(probe) => self.store.count_probe(probe).await,
        }
    }

    /// The code columns of the probe's rows, as
    /// [`probe_codes`](VortexRdfStore::probe_codes) gives them.
    pub async fn codes(&mut self) -> Result<[Buffer<TermCode>; 4]> {
        match &mut self.rows {
            FoundRows::Run { run, offset, limit } => run.window_rows(*offset, *limit).await,
            FoundRows::Empty => Ok(std::array::from_fn(|_| Buffer::empty())),
            FoundRows::Unknown(probe) => self.store.probe_codes(probe).await,
        }
    }
}
