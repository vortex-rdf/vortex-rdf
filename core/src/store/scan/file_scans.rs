//! Row scans of a store file ([`RowScan`]), read whole or streamed: where
//! their splits run, and those of every other loop over a file's splits, by
//! the work each split has ([`SplitWork`], [`ScanDriver`],
//! [`streamed_splits`], [`collected_splits`]), an index child's row-id scan,
//! and [`RowSelection::restrict_scan`].

use std::future::Future;

use futures::stream::BoxStream;
use futures::{Stream, StreamExt, future};
use vortex_array::ArrayRef;
use vortex_array::expr::BoundExpression;
use vortex_buffer::Buffer;
use vortex_error::{VortexExpect as _, VortexResult};
use vortex_layout::scan::scan_builder::ScanBuilder;
use vortex_scan::strict_sorted_buffer::StrictSortedBuffer;

use crate::error::{Result, VortexRdfError};
use crate::io::read::{
    available_parallelism, collect_scan, collect_scan_spawned, collect_whole_scan, inline_splits,
    inline_then_spawned_splits, spawned_splits,
};
use crate::observe::observe;
use crate::store::scan::column_reads::paced;
use crate::store::schema::{COL_G, COL_P, RowId};
use crate::store::view::selection::RowSelection;

/// How a loop over a file's splits drives their futures.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ScanDriver {
    /// Polled on the calling task ([`inline_splits`]).
    Inline,
    /// Spawned onto the runtime's workers ([`spawned_splits`]).
    Spawned,
}

impl ScanDriver {
    /// The driver for a loop over `splits` splits of `work` each: inline up
    /// to the most that work is run inline for
    /// ([`SplitWork::most_inline`]), or on a thread with no tokio runtime,
    /// which has nothing to spawn onto; spawned above.
    pub(crate) fn for_splits(work: SplitWork, splits: usize) -> Self {
        let most = split_limit(work.most_inline());
        if splits <= most || tokio::runtime::Handle::try_current().is_err() {
            ScanDriver::Inline
        } else {
            ScanDriver::Spawned
        }
    }
}

/// What each split of a loop over a file's splits has to do, which sets how
/// many splits it takes before the runtime's workers pay. Waking them costs
/// 100 to 400 microseconds, and a mask one of them evaluated comes back from
/// another core's cache; the calling task compares the predicate's codes in
/// one of a Dictionary store's splits (some 87,000 rows) in about 30.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SplitWork {
    /// Terms to decode, a keep's values to test, or matches to count, where
    /// a split hands back nothing but a number.
    Heavy,
    /// Codes to compare that cost twice the predicate's, the subject's or the
    /// object's, or those of several columns, for the rows that match.
    WideCodes,
    /// The codes of the predicate or the graph alone to compare, for the rows
    /// that match.
    NarrowCodes,
    /// A filter of no codes to evaluate: a string layout's, whose splits hold
    /// fewer rows. Or any filter, in a loop that may stop at its first
    /// matches: the calling task has found those in the first splits before a
    /// worker starts, and those in the last of 42, or that there are none,
    /// about as soon as the workers would.
    Light,
}

impl SplitWork {
    /// Comparing a code with those of each of `columns`.
    pub(crate) fn of_codes<'a>(columns: impl IntoIterator<Item = &'a str>) -> Self {
        let mut columns = columns.into_iter();
        match (columns.next(), columns.next()) {
            (Some(COL_P | COL_G), None) => SplitWork::NarrowCodes,
            _ => SplitWork::WideCodes,
        }
    }

    /// The most splits of this work a loop runs on its calling task where a
    /// runtime runs: over up to as many of BSBM's, the workers took as long
    /// or longer.
    const fn most_inline(self) -> usize {
        match self {
            SplitWork::Heavy => 1,
            SplitWork::WideCodes => 8,
            SplitWork::NarrowCodes => 32,
            SplitWork::Light => 42,
        }
    }
}

/// `limit`, a work's [`most_inline`](SplitWork::most_inline), or what a test
/// forced on this thread in place of every one.
fn split_limit(limit: usize) -> usize {
    #[cfg(test)]
    if let Some(forced) = crate::store::test_hooks::forced_split_limit() {
        return forced;
    }
    limit
}

/// A scan of a file's rows, beside what its filter has each split do, which
/// the Vortex scan does not tell. A split of a scan without a filter only
/// slices the encoded chunks of its columns, their decode left to whoever
/// reads the rows: nothing a worker could take over, so its splits run on
/// the calling task, however many there are. A filter is evaluated inside
/// the splits.
pub(crate) struct RowScan {
    scan: ScanBuilder<ArrayRef>,
    /// `None` without a filter.
    filter_work: Option<SplitWork>,
}

impl RowScan {
    /// `scan`, which holds no filter.
    pub(crate) fn plain(scan: ScanBuilder<ArrayRef>) -> Self {
        Self {
            scan,
            filter_work: None,
        }
    }

    /// `scan` of the rows that pass `filter`, evaluating which is `work` for
    /// each split.
    pub(crate) fn filtered(
        scan: ScanBuilder<ArrayRef>,
        filter: BoundExpression,
        work: SplitWork,
    ) -> Self {
        Self {
            scan: scan.with_filter(filter),
            filter_work: Some(work),
        }
    }

    /// The scan itself, for a reader that gives its splits more work than
    /// the scan has and drives them on its own (a quad read's decode).
    pub(crate) fn into_scan(self) -> ScanBuilder<ArrayRef> {
        self.scan
    }

    /// Every row the scan yields, in one in-memory array in the scan's row
    /// order, whatever its `ordered` flag says. The splits are planned here:
    /// a filter's run as [`ScanDriver::for_splits`] picks for its work and
    /// their count, [`split_window`] in flight when spawned, any other
    /// scan's on the calling task ([`collect_scan`]). An index child's
    /// row-id scan goes through [`read_index_row_ids`] instead.
    pub(crate) async fn read_all(self) -> Result<ArrayRef> {
        observe!(RowScan);
        let dtype = self.scan.dtype()?;
        let tasks = self.scan.build()?;
        let driver = self.filter_work.map_or(ScanDriver::Inline, |work| {
            ScanDriver::for_splits(work, tasks.len())
        });
        match driver {
            ScanDriver::Inline => collect_scan(dtype, tasks).await,
            ScanDriver::Spawned => collect_scan_spawned(dtype, tasks, split_window()).await,
        }
    }

    /// [`read_all`](Self::read_all)'s rows as a stream of the scan's chunks:
    /// one chunk per split that keeps a row, in split order, the splits that
    /// keep none dropped, and a split's error as one error item. The splits
    /// are planned here, so a planning error is the `Err`; a filter's run as
    /// [`streamed_splits`] has it, any other scan's on the calling task,
    /// which yields to the runtime as their rows pass ([`paced`]).
    pub(crate) fn stream(self) -> Result<BoxStream<'static, Result<ArrayRef>>> {
        observe!(RowScan);
        let tasks = self.scan.build()?;
        Ok(match self.filter_work {
            Some(work) => stream_split_reads(work, tasks),
            None => paced(kept_rows(inline_splits(tasks)), |rows| rows.len()),
        })
    }
}

/// Split futures in flight per unit of available parallelism when a split
/// loop's futures are spawned: Vortex's default scan concurrency, the value
/// `ScanBuilder::new` sets, which Vortex does not export.
const SPLITS_IN_FLIGHT_PER_CORE: usize = 4;

/// How many split futures a split loop keeps in flight:
/// [`SPLITS_IN_FLIGHT_PER_CORE`] per unit of available parallelism. Every
/// loop over a file's splits outside Vortex's own scan takes it but the ones
/// that may stop at a few matches, which would run too far past them.
pub(crate) fn split_window() -> usize {
    SPLITS_IN_FLIGHT_PER_CORE * available_parallelism()
}

/// `tasks` (one future per split of a filter's read, in split order, each of
/// `work`, answering the split's rows, as `R`, or none) run for a stream,
/// whose reader may stop at its first rows: one at a time on the calling
/// task, and where [`ScanDriver::for_splits`] spawns so many of that work,
/// no further than the first split that keeps a row, the splits after it
/// spawned, [`split_window`] in flight ([`inline_then_spawned_splits`]). The
/// first rows so wait for no worker, and a stream dropped at them leaves
/// none busy. A split's error hands over as its rows do, and of more splits
/// than a loop that may stop runs inline ([`SplitWork::Light`]) the first
/// hands over whatever it keeps. The runtime is looked up here and spawned
/// onto at a later poll, which has to be on it.
pub(crate) fn streamed_splits<F, R>(
    work: SplitWork,
    tasks: Vec<F>,
) -> BoxStream<'static, VortexResult<Option<R>>>
where
    F: Future<Output = VortexResult<Option<R>>> + Send + 'static,
    R: Send + 'static,
{
    let spawns = |work| ScanDriver::for_splits(work, tasks.len()) == ScanDriver::Spawned;
    let (at_rows, at_once) = (spawns(work), spawns(SplitWork::Light));
    inline_then_spawned_splits(tasks, split_window(), move |split| {
        at_once || at_rows && !matches!(split, Ok(None))
    })
}

/// `tasks` (one future per split, in split order, each of `work`) run for a
/// reader that takes every one: as [`ScanDriver::for_splits`] picks,
/// [`split_window`] in flight when spawned.
pub(crate) fn collected_splits<F, T>(work: SplitWork, tasks: Vec<F>) -> BoxStream<'static, T>
where
    F: Future<Output = T> + Send + 'static,
    T: Send + 'static,
{
    match ScanDriver::for_splits(work, tasks.len()) {
        ScanDriver::Inline => inline_splits(tasks).boxed(),
        ScanDriver::Spawned => spawned_splits(tasks, split_window()).boxed(),
    }
}

/// The rows of a filter's split `reads`, each of `work`, run as
/// [`streamed_splits`] has it: in split order, the splits that keep none
/// dropped, a split's error as one error item.
pub(crate) fn stream_split_reads<F, R>(
    work: SplitWork,
    reads: Vec<F>,
) -> BoxStream<'static, Result<R>>
where
    F: Future<Output = VortexResult<Option<R>>> + Send + 'static,
    R: Send + 'static,
{
    kept_rows(streamed_splits(work, reads))
}

/// The rows of per-split results, in their order, the splits that keep none
/// dropped, a split's error as one error item.
fn kept_rows<R: Send + 'static>(
    splits: impl Stream<Item = VortexResult<Option<R>>> + Send + 'static,
) -> BoxStream<'static, Result<R>> {
    splits
        .filter_map(|split| future::ready(split.map_err(VortexRdfError::Vortex).transpose()))
        .boxed()
}

/// An index child's row-id scan run to completion, its rows in one array,
/// always inline whatever its split count: zone maps prune almost every
/// split of such a scan, and a located run is sliced out of the row-id
/// column, so there is no work to spread. A scan is an index scan because
/// its caller says so here, not by its `ordered` flag; any other scan is a
/// [`RowScan`].
pub(crate) async fn read_index_row_ids(scan: ScanBuilder<ArrayRef>) -> Result<ArrayRef> {
    collect_whole_scan(scan).await
}

impl RowSelection {
    /// This selection applied to a file scan.
    ///
    /// A range sets the scan's row range and an id list its row indices.
    /// A `RowSelection` never holds both, though Vortex would read their
    /// intersection. `All` keeps the full row range (every file row is a quad
    /// row).
    pub(crate) fn restrict_scan<A: 'static + Send>(&self, scan: ScanBuilder<A>) -> ScanBuilder<A> {
        match self {
            RowSelection::All => scan,
            RowSelection::Range(range) => scan.with_row_range(range.clone()),
            RowSelection::Ids(ids) => scan.with_row_indices(strict_ids(ids)),
        }
    }
}

/// A [`RowSelection::Ids`] list as the strictly sorted buffer the scan wants:
/// ascending and unique is that variant's invariant.
pub(super) fn strict_ids(ids: &Buffer<RowId>) -> StrictSortedBuffer<RowId> {
    StrictSortedBuffer::try_new(ids.clone())
        .vortex_expect("a RowSelection id list is ascending and unique")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::observe::{Event, Recorder};
    use crate::store::persist::native_file::NativeStoreFile;
    use crate::store::scan::file_exprs::QUAD_SCOPE;
    use crate::store::schema::{self, TermCode};
    use crate::store::test_hooks::ForcedLimit;
    use std::ops::Range;
    use vortex_array::VortexSessionExecute as _;
    use vortex_array::arrays::{PrimitiveArray, StructArray};
    use vortex_expr::{Expression, eq, get_item, gt_eq, lit, root};
    use vortex_layout::scan::split_by::SplitBy;

    /// A scan of `rows` of `file`, cut into splits of `per_split` rows.
    fn scan_of(
        file: &NativeStoreFile,
        rows: Range<u64>,
        per_split: usize,
        ordered: bool,
    ) -> ScanBuilder<ArrayRef> {
        file.scan()
            .unwrap()
            .with_row_range(rows)
            .with_split_by(SplitBy::RowCount(per_split))
            .with_ordered(ordered)
    }

    /// `filter` over the quad columns of `file`, bound as its scans take it.
    fn bound(file: &NativeStoreFile, filter: &Expression) -> BoundExpression {
        let scope = file.scan().unwrap().dtype().unwrap();
        file.bound_exprs().bind(QUAD_SCOPE, filter, &scope).unwrap()
    }

    /// `scan` under a filter every row of `file` passes, which each of its
    /// splits evaluates as `work`.
    fn passing_as(work: SplitWork, file: &NativeStoreFile, scan: ScanBuilder<ArrayRef>) -> RowScan {
        let every_row = gt_eq(get_item(schema::COL_S, root()), lit(0 as TermCode));
        RowScan::filtered(scan, bound(file, &every_row), work)
    }

    /// [`passing_as`] the work that goes to the workers from two splits up.
    fn all_passing(file: &NativeStoreFile, scan: ScanBuilder<ArrayRef>) -> RowScan {
        passing_as(SplitWork::Heavy, file, scan)
    }

    /// The four code columns of `rows`, each in row order.
    fn quad_codes(rows: ArrayRef) -> Vec<Vec<TermCode>> {
        let mut ctx = crate::session::VORTEX_SESSION.create_execution_ctx();
        let rows = rows.execute::<StructArray>(&mut ctx).unwrap();
        schema::PRIMARY_COLUMNS
            .iter()
            .map(|&column| {
                crate::store::array::field_as::<PrimitiveArray>(&rows, column, &mut ctx)
                    .unwrap()
                    .as_slice::<TermCode>()
                    .to_vec()
            })
            .collect()
    }

    /// The four code columns of `chunks`, each concatenated in chunk order.
    fn chunk_code_columns(chunks: Vec<ArrayRef>) -> Vec<Vec<TermCode>> {
        let mut columns = vec![Vec::new(); schema::PRIMARY_COLUMNS.len()];
        for chunk in chunks {
            for (column, codes) in columns.iter_mut().zip(quad_codes(chunk)) {
                column.extend(codes);
            }
        }
        columns
    }

    /// The driver a scan of `splits` split futures ran under, given how many
    /// of them were spawned: none is the inline driver, all of them the
    /// spawned one. Anything between is neither, and fails the test.
    fn driver_of(splits: usize, spawned: usize) -> ScanDriver {
        match spawned {
            0 => ScanDriver::Inline,
            n if n == splits => ScanDriver::Spawned,
            n => panic!("{n} of {splits} splits were spawned: neither driver"),
        }
    }

    /// What `read_all` did with a scan: its split count, how many of them it
    /// spawned, and the rows it returned.
    struct Driven {
        splits: usize,
        spawned: usize,
        rows: Vec<Vec<TermCode>>,
    }

    impl Driven {
        /// The driver that ran the scan, read off the splits it spawned.
        fn driver(&self) -> ScanDriver {
            driver_of(self.splits, self.spawned)
        }
    }

    /// `read_all` over [`scan_of`] these rows under a filter every row
    /// passes.
    async fn drive(
        file: &NativeStoreFile,
        rows: Range<u64>,
        per_split: usize,
        ordered: bool,
    ) -> Driven {
        drive_scan(|| all_passing(file, scan_of(file, rows.clone(), per_split, ordered))).await
    }

    /// `read_all` over the scans `scan` builds, one to count the splits and
    /// one to read.
    async fn drive_scan(scan: impl Fn() -> RowScan) -> Driven {
        let splits = scan().into_scan().build().unwrap().len();
        let recorder = Recorder::start();
        let rows = scan().read_all().await.unwrap();
        Driven {
            splits,
            spawned: recorder.count(&Event::SplitSpawned),
            rows: quad_codes(rows),
        }
    }

    /// What `stream` yielded for a scan: how many of its splits it spawned,
    /// each chunk's row count, and the rows.
    struct Streamed {
        spawned: usize,
        chunk_rows: Vec<usize>,
        rows: Vec<Vec<TermCode>>,
    }

    /// `scan` streamed, its chunks collected.
    async fn stream_scan(scan: RowScan) -> Streamed {
        use futures::TryStreamExt as _;

        let recorder = Recorder::start();
        let chunks: Vec<ArrayRef> = scan.stream().unwrap().try_collect().await.unwrap();
        Streamed {
            spawned: recorder.count(&Event::SplitSpawned),
            chunk_rows: chunks.iter().map(|chunk| chunk.len()).collect(),
            rows: chunk_code_columns(chunks),
        }
    }

    /// The first `n` rows of `columns`.
    fn head(columns: &[Vec<TermCode>], n: usize) -> Vec<Vec<TermCode>> {
        columns.iter().map(|c| c[..n].to_vec()).collect()
    }

    /// `read_all` hands a scan's rows back whole and in row order, split
    /// after split, under either driver: the same four-split scan is forced
    /// down each path and must return all four columns identically.
    #[tokio::test]
    async fn read_all_keeps_order_on_either_driver() {
        let (_dir, file) = crate::tests::mapped_file(50, vec![]).await;

        // The whole file in one split is the reference.
        let whole = drive(&file, 0..50, 50, true).await;
        assert_eq!((whole.splits, whole.rows[0].len()), (1, 50));
        // The file is subject-sorted and its subjects are unique, so the
        // subject codes rise with the row order.
        let subjects = &whole.rows[0];
        assert!(
            subjects.windows(2).all(|pair| pair[0] < pair[1]),
            "{subjects:?}"
        );

        // Splits of 16 rows: four futures for the driver to run, the last short.
        for (limit, driver) in [(4, ScanDriver::Inline), (3, ScanDriver::Spawned)] {
            let _limit = ForcedLimit::set(limit);
            let driven = drive(&file, 0..50, 16, true).await;
            assert_eq!(driven.splits, 4);
            assert_eq!(
                driven.driver(),
                driver,
                "limit {limit} on a four-split scan"
            );
            assert_eq!(driven.rows, whole.rows, "{driver:?}: rows and order");
        }

        // An unordered scan is collected in split order as well, by either
        // driver: the flag relaxes what a caller may rely on, not what it gets.
        for (limit, driver) in [(4, ScanDriver::Inline), (0, ScanDriver::Spawned)] {
            let _limit = ForcedLimit::set(limit);
            let driven = drive(&file, 0..50, 16, false).await;
            assert_eq!(driven.driver(), driver, "unordered, limit {limit}");
            assert_eq!(driven.rows, whole.rows, "unordered, {driver:?}");
        }
    }

    /// The scans this crate builds take Vortex's default concurrency, which
    /// [`SPLITS_IN_FLIGHT_PER_CORE`] mirrors: Vortex exports no constant of it.
    #[tokio::test]
    async fn scans_take_vortex_default_concurrency() {
        let (_dir, file) = crate::tests::mapped_file(8, vec![]).await;
        assert_eq!(
            file.scan().unwrap().concurrency(),
            SPLITS_IN_FLIGHT_PER_CORE
        );
    }

    /// Vortex intersects a scan's row range with its row indices, the
    /// pairing [`RowSelection::restrict_scan`] never builds: of the ids 5, 12,
    /// 30 and 45, a scan of rows `10..40` reads 12 and 30.
    #[tokio::test]
    async fn a_row_range_and_row_indices_intersect() {
        let (_dir, file) = crate::tests::mapped_file(64, vec![]).await;
        let read_plain = |scan| async { RowScan::plain(scan).read_all().await.map(quad_codes) };
        let whole = read_plain(file.scan().unwrap()).await.unwrap();
        let ids = StrictSortedBuffer::try_new(Buffer::from_iter([5u64, 12, 30, 45])).unwrap();
        let scan = file
            .scan()
            .unwrap()
            .with_row_range(10..40)
            .with_row_indices(ids);
        let rows = read_plain(scan).await.unwrap();
        assert_eq!(rows[0], vec![whole[0][12], whole[0][30]]);
    }

    /// With no limit forced, the work of a filtered scan's splits sets how
    /// many of them the calling task runs, however few rows they hold: of
    /// one more, a read spawns every one and a stream those after the first
    /// rows, unless a single one is left. Off a tokio runtime no work is
    /// spawned.
    #[tokio::test]
    async fn a_filtered_scan_spreads_by_the_work_of_its_splits() {
        let (_dir, file) = crate::tests::mapped_file(43, vec![]).await;
        let whole = drive(&file, 0..43, 43, true).await;
        for (work, most) in [
            (SplitWork::Heavy, 1),
            (SplitWork::WideCodes, 8),
            (SplitWork::NarrowCodes, 32),
            (SplitWork::Light, 42),
        ] {
            let scan = |splits| passing_as(work, &file, scan_of(&file, 0..splits, 1, true));
            let after_first = if most == 1 { 0 } else { most };
            for (splits, read, streamed) in [(most, 0, 0), (most + 1, most + 1, after_first)] {
                let tag = format!("{work:?} over {splits} splits");
                let rows = head(&whole.rows, splits);
                let driven = drive_scan(|| scan(splits as u64)).await;
                assert_eq!((driven.splits, driven.spawned), (splits, read), "{tag}");
                assert_eq!(driven.rows, rows, "{tag}");
                let stream = stream_scan(scan(splits as u64)).await;
                assert_eq!(stream.spawned, streamed, "{tag}: streamed");
                assert_eq!(stream.rows, rows, "{tag}: streamed");
            }
            let off_runtime = std::thread::spawn(move || ScanDriver::for_splits(work, 1_000));
            assert_eq!(off_runtime.join().unwrap(), ScanDriver::Inline, "{work:?}");
        }
    }

    /// A split's error hands a stream over as a split's rows do: it comes in
    /// its split's place, and the splits after it run spawned.
    #[tokio::test]
    async fn a_splits_error_hands_a_stream_over() {
        use futures::StreamExt as _;

        let splits = (0..5u32).map(|split| async move {
            match split {
                1 => Err(vortex_error::vortex_err!("split 1")),
                4 => Ok(Some(split)),
                _ => Ok(None),
            }
        });
        let recorder = Recorder::start();
        let results: Vec<_> = streamed_splits(SplitWork::Heavy, splits.collect())
            .map(|result| result.map_err(|_| ()))
            .collect()
            .await;
        assert_eq!(
            results,
            [Ok(None), Err(()), Ok(None), Ok(None), Ok(Some(4))]
        );
        assert_eq!(recorder.count(&Event::SplitSpawned), 3);
    }

    /// A scan without a filter spawns none of its splits, however many they
    /// are and whatever the limit: collected and streamed, it runs on the
    /// calling task.
    #[tokio::test]
    async fn a_scan_without_a_filter_is_never_spawned() {
        let splits = SplitWork::Light.most_inline() + 1;
        let (_dir, file) = crate::tests::mapped_file(splits, vec![]).await;
        let whole = drive(&file, 0..splits as u64, splits, true).await;
        let plain = || RowScan::plain(scan_of(&file, 0..splits as u64, 1, true));
        for forced in [None, Some(0)] {
            let _limit = forced.map(ForcedLimit::set);
            let read = drive_scan(plain).await;
            assert_eq!((read.splits, read.spawned), (splits, 0), "{forced:?}: read");
            assert_eq!(read.rows, whole.rows, "{forced:?}: read");
            let streamed = stream_scan(plain()).await;
            assert_eq!(streamed.spawned, 0, "{forced:?}: streamed");
            assert_eq!(streamed.chunk_rows, vec![1; splits], "{forced:?}: chunks");
            assert_eq!(streamed.rows, whole.rows, "{forced:?}: streamed");
        }
    }

    /// A filtered scan above the limit reads with no tokio runtime to spawn
    /// onto: it runs inline. Driven here by a bare executor on a plain
    /// thread.
    #[tokio::test]
    async fn read_all_above_the_limit_reads_outside_a_tokio_runtime() {
        let limit = SplitWork::Heavy.most_inline();
        let (_dir, file) = crate::tests::mapped_file(limit + 8, vec![]).await;
        let whole = drive(&file, 0..(limit + 8) as u64, limit + 8, true).await;
        let scan = || all_passing(&file, scan_of(&file, 0..limit as u64 + 1, 1, true));
        assert_eq!(scan().into_scan().build().unwrap().len(), limit + 1);
        let scan = scan();

        let (rows, spawned) = std::thread::spawn(move || {
            futures::executor::block_on(async {
                let recorder = Recorder::start();
                let rows = scan.read_all().await.unwrap();
                (quad_codes(rows), recorder.count(&Event::SplitSpawned))
            })
        })
        .join()
        .expect("a scan above the limit must not panic without a tokio runtime");
        assert_eq!(spawned, 0, "no runtime to spawn onto, so nothing spawned");
        assert_eq!(rows, head(&whole.rows, limit + 1));
    }

    /// `stream` yields `read_all`'s rows chunk by chunk, one chunk per split
    /// that keeps a row, in split order, whichever of its splits run on the
    /// calling task: of a filter's four, whose second keeps the one row that
    /// passes, those up to it with no limit forced and the first above a
    /// forced one, and all of them at the limit, or on a thread with no
    /// tokio runtime to spawn onto.
    #[tokio::test]
    async fn stream_matches_read_all_under_every_driver() {
        let (_dir, file) = crate::tests::mapped_file(50, vec![]).await;
        let whole = drive(&file, 0..50, 50, true).await;
        // Row 20's subject: the subjects are unique, so of the four 16-row
        // splits only the second keeps a row under this filter.
        let row_20: Vec<Vec<TermCode>> = whole.rows.iter().map(|column| vec![column[20]]).collect();
        let subject = eq(get_item(schema::COL_S, root()), lit(row_20[0][0]));
        let scan = || scan_of(&file, 0..50, 16, true);
        let kept = || RowScan::filtered(scan(), bound(&file, &subject), SplitWork::Heavy);
        let every = || all_passing(&file, scan());

        // The forced limit, then the splits spawned: of a filtered scan read
        // whole, of the one that keeps row 20 streamed, and of the one that
        // keeps every row streamed.
        for (forced, read, one_row, every_row) in
            [(None, 4, 2, 3), (Some(4), 0, 0, 0), (Some(3), 4, 3, 3)]
        {
            let _limit = forced.map(ForcedLimit::set);
            for (tag, streamed, spawned, chunk_rows, rows) in [
                ("one row", stream_scan(kept()), one_row, vec![1], &row_20),
                (
                    "every row",
                    stream_scan(every()),
                    every_row,
                    vec![16, 16, 16, 2],
                    &whole.rows,
                ),
            ] {
                let tag = format!("{tag}, limit {forced:?}");
                let streamed = streamed.await;
                assert_eq!(streamed.spawned, spawned, "{tag}: streamed");
                assert_eq!(streamed.chunk_rows, chunk_rows, "{tag}: chunks");
                assert_eq!(&streamed.rows, rows, "{tag}: rows and order");
            }
            for (tag, driven, rows) in [
                ("one row", drive_scan(kept).await, &row_20),
                ("every row", drive_scan(every).await, &whole.rows),
            ] {
                assert_eq!(
                    (driven.splits, driven.spawned),
                    (4, read),
                    "{tag}: read, limit {forced:?}"
                );
                assert_eq!(&driven.rows, rows, "{tag}: read, limit {forced:?}");
            }
        }

        let no_runtime = every();
        let streamed = std::thread::spawn(move || {
            let _limit = ForcedLimit::set(0);
            futures::executor::block_on(stream_scan(no_runtime))
        })
        .join()
        .expect("a streamed scan must not panic without a tokio runtime");
        assert_eq!(
            streamed.spawned, 0,
            "no runtime to spawn onto, so nothing spawned"
        );
        assert_eq!(streamed.chunk_rows, [16, 16, 16, 2]);
        assert_eq!(streamed.rows, whole.rows);
    }

    /// An index child's row-id scan is driven inline however many splits it
    /// has, its filter with it, where a row scan of the same shape is
    /// spawned: the classification is the entry point's, not the scan's.
    #[tokio::test]
    async fn read_index_row_ids_drives_inline_above_the_split_limit() {
        let (_dir, file) = crate::tests::mapped_file(50, vec![]).await;
        let _limit = ForcedLimit::set(1);

        let recorder = Recorder::start();
        let scan = all_passing(&file, scan_of(&file, 0..50, 16, false));
        let rows = read_index_row_ids(scan.into_scan()).await.unwrap();
        assert_eq!(
            recorder.count(&Event::SplitSpawned),
            0,
            "no split of it was spawned"
        );
        let spawned = drive(&file, 0..50, 16, false).await;
        assert_eq!(
            spawned.driver(),
            ScanDriver::Spawned,
            "the same scan as a row scan"
        );
        assert_eq!(quad_codes(rows), spawned.rows);
    }
}
