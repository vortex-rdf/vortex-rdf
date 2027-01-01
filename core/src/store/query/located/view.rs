//! A view's code reads from the located run of its rows: a code view whose
//! rows are one run of base rows, neither served nor filtered (a subject's
//! match over a base sorted by subject, a window of a view of one run, the
//! whole store), reads them as a probe reads its located run, through the
//! quad table's chunk probes, only the columns asked (`column.rs`): a stream
//! a block of rows a pull, the one-shot read the whole run at once. On file
//! they run on the polling task, the one-shot read of a long run yielding to
//! the runtime as it goes (`scan/column_reads.rs`); in memory they read
//! columns that stay encoded. Every position of the run is the view's, so
//! the run checks nothing and its blocks are cut from its positions unread.

use vortex_buffer::Buffer;

use super::locate_enabled;
use super::plan::{Tables, sorted_table};
use super::run::{LocatedRun, RowsRef, RunTable};
use crate::error::Result;
use crate::observe::observe;
use crate::store::VortexRdfStore;
use crate::store::indexes::StoreTable;
use crate::store::schema::TermCode;
use crate::{CodeChunkStream, QuadColumn};

impl VortexRdfStore {
    /// This view's rows as a located run of the quad table, when they are
    /// one run of its rows: a code view, with locating on
    /// ([`locate_enabled`]), neither served nor filtered on file
    /// ([`Tables::of`]), whose selection is exact and one run (every row, or
    /// a range:
    /// [`exact_run`](crate::store::view::selection::ViewSelection::exact_run)),
    /// over a quad table whose four columns have chunk probes. `None` for any
    /// other view.
    fn view_run(&self) -> Option<LocatedRun> {
        if !locate_enabled() || !self.is_code_view() {
            return None;
        }
        let positions = self.quads.selection.exact_run(self.quads.base_len())?;
        // The quad table, read at the run's positions whether or not it is
        // sorted: the run searches nothing.
        let columns = Tables::of(self)?
            .sorted(sorted_table(StoreTable::Quads)?)?
            .clone();
        let table = RunTable::Sorted {
            columns,
            table: StoreTable::Quads,
        };
        Some(LocatedRun::new([None; 4], positions, table, Vec::new()))
    }

    /// [`code_chunks`](Self::code_chunks) of a view of one run
    /// ([`view_run`](Self::view_run)), `None` for any other: the run read a
    /// block at a time as the stream is pulled, only `columns`, handed out
    /// in chunks of exactly `batch_rows` rows but the last
    /// ([`LocatedRun::chunks`]).
    pub(in crate::store) fn view_run_chunks(
        &self,
        columns: &[QuadColumn],
        batch_rows: usize,
    ) -> Option<CodeChunkStream> {
        let run = self.view_run()?;
        observe!(ViewLocated);
        Some(run.chunks(columns.to_vec(), batch_rows, 0, None))
    }

    /// [`code_columns_gathered`](Self::code_columns_gathered) of a view of
    /// one run ([`view_run`](Self::view_run)), `None` for any other: the
    /// run's `(s, p, o, g)` code columns, read at once.
    ///
    /// Read as a stream's block is ([`LocatedRun::columns_of`]), and not
    /// through what reads a probe's window: one more caller there would have
    /// the compiler call it out of line on every probe.
    pub(in crate::store) async fn view_run_codes(&self) -> Result<Option<[Buffer<TermCode>; 4]>> {
        let Some(run) = self.view_run() else {
            return Ok(None);
        };
        observe!(ViewLocated);
        let rows = RowsRef::Run(run.positions());
        let columns = run.columns_of(rows, &QuadColumn::ALL).await?;
        let columns = <[Buffer<TermCode>; 4]>::try_from(columns);
        Ok(Some(columns.unwrap_or_else(|_| {
            unreachable!("one buffer a column asked")
        })))
    }
}
