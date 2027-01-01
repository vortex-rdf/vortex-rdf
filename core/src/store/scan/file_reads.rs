//! Reads by id through a [`NativeStoreFile`]'s cached chunk probes: rows and
//! codes point by point, takes at exact ids, a located serve run's component
//! columns, a filter checked at sparse ids, and, in [`masked`](mod@masked),
//! the reads of the rows a filter's split masks keep, as
//! [`read_plan`](super::read_plan) chooses them. Functions of the file, with
//! no store state.

use std::borrow::Cow;
use std::ops::Range;
use std::sync::Arc;

use futures::{StreamExt, stream};
use vortex_array::{ArrayRef, MaskFuture};
use vortex_buffer::Buffer;
use vortex_expr::root;
use vortex_functions::expr::select;
use vortex_rdf_encoded_search::RunReads;

use crate::error::{Result, VortexRdfError};
use crate::io::read::available_parallelism;
use crate::observe::observe;
use crate::store::array::named_struct;
use crate::store::persist::native_file::NativeStoreFile;
use crate::store::scan::column_reads::read_codes;
use crate::store::scan::file_exprs::{CodeEqs, PushedFilter, QUAD_SCOPE};
use crate::store::scan::gather::primitive_from_u64_reads;
use crate::store::scan::read_plan::{Footprint, POINT_READ_ROWS, ids_by_split};
use crate::store::schema::{RowId, TermCode};

mod masked;

pub(crate) use masked::{KeptRead, KeptRows, MaskedRows, SplitRead, masks_first_split_reads};

/// The rows of `columns` at `rows`, the rows
/// [`ExactRead`](super::read_plan::ExactRead) chose to read point by point,
/// read through the file's cached wire-encoded chunk probes
/// instead of a scan: the file analogue of the in-memory
/// [`gather_by_point_reads`](super::gather::gather_by_point_reads). A pushed
/// filter of equality conjuncts is checked per row first, and each of its
/// columns, which must be among `columns`, is then filled with its constant,
/// so no column is read twice. `None` declines (a filter that is not an eq
/// conjunction, a column without a probeable chunk handle), and the caller
/// keeps its scan path. Chunk fetches are cached on `file`, so warm repeats
/// touch no segments.
pub(crate) async fn file_point_rows(
    file: &NativeStoreFile,
    columns: &[&str],
    filter: Option<&PushedFilter>,
    rows: Vec<u64>,
) -> Result<Option<ArrayRef>> {
    observe!(ColumnsRead(columns.iter().map(|c| c.to_string()).collect()));
    let Some(points) = PointRows::read(file, columns, filter, rows).await? else {
        return Ok(None);
    };
    let Some(values) = points.columns(file, columns).await? else {
        return Ok(None);
    };
    u64_struct(&points.handles, columns, values, points.rows.len())
}

/// [`file_point_rows`] as one code buffer per column of `columns`, in that
/// order, for a Dictionary file: the same rows, read point by point through
/// the chunk probes, without building the struct a row read returns.
/// `Ok(None)` declines as [`file_point_rows`] does.
pub(crate) async fn file_point_codes(
    file: &NativeStoreFile,
    columns: &[&str],
    filter: Option<&PushedFilter>,
    rows: Vec<u64>,
) -> Result<Option<Vec<Buffer<TermCode>>>> {
    observe!(ColumnsRead(columns.iter().map(|c| c.to_string()).collect()));
    let Some(points) = PointRows::read(file, columns, filter, rows).await? else {
        return Ok(None);
    };
    let values = points.columns(file, columns).await?;
    observe!(when values.is_some(), PointCodesRead(points.rows.len()));
    Ok(values.map(|values| values.into_iter().map(Buffer::from).collect()))
}

/// What a point read by id reads: the chunk-probe handle of each read
/// column, the code equalities of the pending filter, and the rows that pass
/// them.
struct PointRows<'a> {
    handles: Vec<Arc<vortex_rdf_encoded_search::ColumnChunks>>,
    eqs: CodeEqs,
    /// The rows read: those a filtered read's checks passed, or a served
    /// read's rows, borrowed.
    rows: ReadRows<'a>,
}

/// The rows a point read takes: listed rows (ascending), or runs of rows
/// planned by their lengths ([`RunReads`]) once for every column read at
/// them, each read through the probes of the chunks it spans
/// ([`ColumnChunks::values_in`]: a long run in one pass a leaf at a time, a
/// stretch of short ones at their rows in one batched read a leaf at a
/// time), where their rows listed would each be found by its chunk.
///
/// [`ColumnChunks::values_in`]: vortex_rdf_encoded_search::ColumnChunks::values_in
pub(crate) enum ReadRows<'a> {
    /// Listed rows: those a filtered read's checks passed, or the rows a
    /// served view kept.
    At(Cow<'a, [u64]>),
    /// Runs of a served view's rows, planned.
    Runs(RunReads),
}

impl ReadRows<'_> {
    /// How many rows these are.
    pub(crate) fn len(&self) -> usize {
        match self {
            ReadRows::At(rows) => rows.len(),
            ReadRows::Runs(runs) => runs.len(),
        }
    }
}

impl PointRows<'_> {
    /// The point read of `columns` at `rows` with `filter` pending: `None`
    /// when the filter is not code equalities, a column has no chunk probes,
    /// or a chunk the filter's reads reach has no probe.
    async fn read(
        file: &NativeStoreFile,
        columns: &[&str],
        filter: Option<&PushedFilter>,
        rows: Vec<u64>,
    ) -> Result<Option<Self>> {
        let eqs = match filter {
            None => CodeEqs::default(),
            Some(f) => match f.eqs() {
                Some(eqs) => eqs.clone(),
                None => return Ok(None),
            },
        };
        let Some(handles) = columns
            .iter()
            .map(|c| file.column_chunks(c))
            .collect::<Option<Vec<_>>>()
        else {
            return Ok(None);
        };

        // Filter first: a row survives when every eq column reads its code.
        let Some(checks) = eqs
            .iter()
            .map(|(col, code)| {
                let idx = columns.iter().position(|&c| c == col.as_ref())?;
                Some((Arc::clone(&handles[idx]), code))
            })
            .collect::<Option<Vec<_>>>()
        else {
            return Ok(None);
        };
        let Some(rows) = rows_reading(file, &checks, rows).await? else {
            return Ok(None);
        };
        Ok(Some(Self {
            handles,
            eqs,
            rows: ReadRows::At(Cow::Owned(rows)),
        }))
    }

    /// The rows' values of `columns`, the columns `handles` read, in
    /// their order, one value column each: a column the filter pins filled
    /// with its code, every other read point by point, listed rows at their
    /// rows ([`values_at`]) and runs by their lengths
    /// ([`ColumnChunks::values_in`](vortex_rdf_encoded_search::ColumnChunks::values_in)),
    /// so no column is read twice.
    /// `None` when a chunk the reads reach has no probe.
    async fn columns(
        &self,
        file: &NativeStoreFile,
        columns: &[&str],
    ) -> Result<Option<Vec<Vec<u64>>>> {
        let mut out = Vec::with_capacity(columns.len());
        for (handle, column) in self.handles.iter().zip(columns) {
            let read = match (self.eqs.code(column), &self.rows) {
                (Some(code), _) => Some(vec![code; self.rows.len()]),
                (None, ReadRows::At(rows)) => values_at(file, handle, rows).await?,
                (None, ReadRows::Runs(runs)) => {
                    (handle.values_in(runs, &file.segment_source(), file.session())).await?
                }
            };
            let Some(values) = read else {
                return Ok(None);
            };
            out.push(values);
        }
        Ok(Some(out))
    }
}

/// The values of `handle`'s column at `rows`, in order, read through its
/// chunk probes (chunk fetches cached on `file`), each leaf found once for
/// the rows that follow one another in it and each run of consecutive rows
/// read in one pass: the one read every point read by row makes. `None` when
/// a chunk the reads reach has no probe.
pub(crate) async fn values_at(
    file: &NativeStoreFile,
    handle: &vortex_rdf_encoded_search::ColumnChunks,
    rows: &[u64],
) -> Result<Option<Vec<u64>>> {
    Ok(handle
        .values_at(rows, &file.segment_source(), file.session())
        .await?)
}

/// A column's chunk-probe handle beside the code its rows must read.
type CodeCheck = (Arc<vortex_rdf_encoded_search::ColumnChunks>, u64);

/// The rows of `rows` at which every check's column reads its code, read
/// point by point through the chunk probes; `rows` itself when there is no
/// check. `None` when a chunk the reads reach has no probe.
async fn rows_reading(
    file: &NativeStoreFile,
    checks: &[CodeCheck],
    rows: Vec<u64>,
) -> Result<Option<Vec<u64>>> {
    let mut passed = rows;
    for (handle, code) in checks {
        if passed.is_empty() {
            break;
        }
        let Some(values) = values_at(file, handle, &passed).await? else {
            return Ok(None);
        };
        passed = (passed.into_iter().zip(values))
            .filter_map(|(row, value)| (value == *code).then_some(row))
            .collect();
    }
    Ok(Some(passed))
}

/// The ids of `ids` whose rows satisfy `filter`, a conjunction of term
/// equalities, read point by point through the file's chunk probes: what a
/// filtered scan of the splits holding them answers, without decoding those
/// splits. `None` declines (a filter of another shape, a column without
/// chunk probes, or ids denser than one per [`POINT_READ_ROWS`] rows of
/// their splits, where the scan costs less), and the caller keeps the filter.
pub(crate) async fn point_filter_ids(
    file: &NativeStoreFile,
    filter: &PushedFilter,
    ids: &Buffer<RowId>,
) -> Result<Option<Buffer<RowId>>> {
    let Some(eqs) = filter.eqs() else {
        return Ok(None);
    };
    if !points_fit(file, ids)? {
        return Ok(None);
    }
    eqs_at_points(file, eqs, ids).await
}

/// Whether `ids` (ascending) are few enough to read point by point: at most
/// one per [`POINT_READ_ROWS`] rows of the splits holding them.
fn points_fit(file: &NativeStoreFile, ids: &[RowId]) -> Result<bool> {
    Ok(Footprint::of(ids, &file.splits()?).sparse(POINT_READ_ROWS))
}

/// The ids of `ids` whose rows hold every code of `eqs`, read point by point
/// ([`point_filter_ids`] once [`points_fit`] holds). `None` when a column
/// has no chunk probes.
async fn eqs_at_points(
    file: &NativeStoreFile,
    eqs: &CodeEqs,
    ids: &Buffer<RowId>,
) -> Result<Option<Buffer<RowId>>> {
    let Some(checks) = eqs
        .iter()
        .map(|(col, code)| Some((file.column_chunks(col.as_ref())?, code)))
        .collect::<Option<Vec<_>>>()
    else {
        return Ok(None);
    };
    Ok(rows_reading(file, &checks, ids.to_vec())
        .await?
        .map(Buffer::from))
}

/// The ids of `ids` (ascending) whose `column` value `admits`, after the
/// pending `filter`, every one read point by point through the file's chunk
/// probes: what [`kept_file_rows`](super::file_keeps::kept_file_rows) answers by
/// evaluating each split that holds them, without building a split task,
/// mask and decode per split; the caller bounds how many. `None` declines
/// (ids denser than one per [`POINT_READ_ROWS`] rows of their splits, a
/// filter point reads cannot test, or a column without chunk probes), and
/// the caller makes the pass.
pub(crate) async fn kept_point_ids(
    file: &NativeStoreFile,
    filter: Option<&PushedFilter>,
    ids: &Buffer<RowId>,
    column: &'static str,
    admits: impl Fn(TermCode) -> bool,
) -> Result<Option<Vec<RowId>>> {
    if !points_fit(file, ids)? {
        return Ok(None);
    }
    let ids = match filter {
        None => ids.clone(),
        Some(filter) => {
            let Some(eqs) = filter.eqs() else {
                return Ok(None);
            };
            match eqs_at_points(file, eqs, ids).await? {
                Some(ids) => ids,
                None => return Ok(None),
            }
        }
    };
    if ids.is_empty() {
        return Ok(Some(Vec::new()));
    }
    let Some(handle) = file.column_chunks(column) else {
        return Ok(None);
    };
    let Some(values) = values_at(file, &handle, &ids).await? else {
        return Ok(None);
    };
    observe!(KeepByPoints(ids.len()));
    Ok(Some(
        ids.iter()
            .zip(values)
            .filter_map(|(&id, value)| admits(value).then_some(id))
            .collect(),
    ))
}

/// The rows of `columns` at `ids`, the ids
/// [`ExactRead`](super::read_plan::ExactRead) chose to take: taken at the
/// ids, so only what the take kernels touch is decoded, as in
/// the in-memory gather, where the scan would run a row mask over every split
/// (which filters a run-end column run by run). Each column takes from its
/// chunk probes' leaves when every column has them ([`chunk_take`]);
/// otherwise each split's rows from its first to its last id are projected
/// unmasked and taken. `None` for no id on the split path, and the caller
/// scans.
pub(crate) async fn take_file_rows(
    file: &NativeStoreFile,
    columns: &[&'static str],
    ids: &[RowId],
) -> Result<Option<ArrayRef>> {
    use vortex_array::IntoArray;
    use vortex_array::arrays::PrimitiveArray;
    use vortex_array::validity::Validity;

    observe!(ColumnsRead(columns.iter().map(|c| c.to_string()).collect()));
    if let Some(rows) = chunk_take(file, columns, ids).await? {
        observe!(Take {
            through_chunks: true
        });
        return Ok(Some(rows));
    }
    if ids.is_empty() {
        return Ok(None);
    }
    let splits = file.splits()?;
    // The ids grouped by split: the rows from the group's first to past its
    // last id, and each id's offset in them.
    let groups = ids_by_split(ids, &splits).map(|(_, group)| {
        let (first, last) = (group[0], group[group.len() - 1]);
        let offsets: Vec<u64> = group.iter().map(|&id| id - first).collect();
        (first..last + 1, offsets)
    });
    let reader = file.layout_reader()?;
    let projection =
        file.bound_exprs()
            .bind(QUAD_SCOPE, &select(columns, root()), reader.dtype())?;
    let mut tasks = Vec::new();
    for (rows, offsets) in groups {
        let len = (rows.end - rows.start) as usize;
        let projected =
            reader.projection_evaluation(&rows, &projection, MaskFuture::new_true(len))?;
        tasks.push(async move {
            let indices =
                PrimitiveArray::new(Buffer::from(offsets), Validity::NonNullable).into_array();
            projected
                .await
                .and_then(|rows| rows.take(indices))
                .map_err(VortexRdfError::Vortex)
        });
    }
    let chunks = stream::iter(tasks)
        .buffered(available_parallelism())
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<Vec<ArrayRef>>>()?;
    observe!(Take {
        through_chunks: false
    });
    let dtype = chunks[0].dtype().clone();
    crate::store::array::chunked_or_single(chunks, dtype).map(Some)
}

/// `columns` at `ids` (ascending), each taken from its chunk leaves
/// ([`ColumnChunks::take`](vortex_rdf_encoded_search::ColumnChunks::take)),
/// as one struct. `None` when a column has no chunk probes.
async fn chunk_take(
    file: &NativeStoreFile,
    columns: &[&'static str],
    ids: &[RowId],
) -> Result<Option<ArrayRef>> {
    use vortex_array::IntoArray;

    let Some(handles) = columns
        .iter()
        .map(|c| file.column_chunks(c))
        .collect::<Option<Vec<_>>>()
    else {
        return Ok(None);
    };
    let source = file.segment_source();
    let session = file.session();
    let mut children = Vec::with_capacity(handles.len());
    for handle in &handles {
        children.push(handle.take(ids, &source, session).await?);
    }
    Ok(Some(
        named_struct(columns, children, ids.len())?.into_array(),
    ))
}

/// One canonical struct chunk of `columns` holding `values`, `len` rows of
/// each, every column as the primitive type its chunk-probe handle (of
/// `handles`) reads. `Ok(None)` for a column type the canonical child cannot
/// hold.
fn u64_struct(
    handles: &[Arc<vortex_rdf_encoded_search::ColumnChunks>],
    columns: &[&str],
    values: Vec<Vec<u64>>,
    len: usize,
) -> Result<Option<ArrayRef>> {
    use vortex_array::IntoArray;

    let mut children = Vec::with_capacity(columns.len());
    for (handle, values) in handles.iter().zip(values) {
        let Some(child) = primitive_from_u64_reads(handle.dtype().as_ptype(), values.into_iter())
        else {
            return Ok(None);
        };
        children.push(child);
    }
    Ok(Some(named_struct(columns, children, len)?.into_array()))
}

/// The cached chunk probes of a serving `component`'s `columns`, in their
/// order: what the reads of its rows and codes below read through. `None`
/// for a column the file holds none of.
fn component_handles(
    file: &NativeStoreFile,
    component: &str,
    columns: &[&'static str],
) -> Option<Vec<Arc<vortex_rdf_encoded_search::ColumnChunks>>> {
    #[cfg(test)]
    if crate::store::test_hooks::forced_point_reads_decline() == Some(true) {
        return None;
    }
    // A loop, not a collect into `Option<Vec<_>>`, whose adapter the
    // optimizer may leave out of line: a call more every chunk read pays.
    let mut handles = Vec::with_capacity(columns.len());
    for column in columns {
        handles.push(file.component_column_chunks(component, column)?);
    }
    Some(handles)
}

/// The rows of a serving `component` at its child rows `rows`, every
/// column of `columns` read, under no filter: what the component's point
/// reads take. `None` for a column the file holds no chunk probes of.
fn component_points<'a>(
    file: &NativeStoreFile,
    component: &str,
    columns: &[&'static str],
    rows: ReadRows<'a>,
) -> Option<PointRows<'a>> {
    Some(PointRows {
        handles: component_handles(file, component, columns)?,
        eqs: CodeEqs::default(),
        rows,
    })
}

/// The codes of the component's `columns` over its child rows `run`, of any
/// number, one buffer a column in that order: each read whole through its
/// cached chunk probes ([`read_codes`]). `Ok(None)` declines where a column
/// has none; a chunk without one is taken on its own.
pub(crate) async fn component_run_codes(
    file: &NativeStoreFile,
    component: &str,
    columns: &[&'static str],
    run: Range<u64>,
) -> Result<Option<Vec<Buffer<TermCode>>>> {
    let Some(handles) = component_handles(file, component, columns) else {
        return Ok(None);
    };
    let (source, session) = (file.segment_source(), file.session());
    let mut codes = Vec::with_capacity(handles.len());
    for handle in &handles {
        codes.push(read_codes(handle, run.clone(), &source, session).await?);
    }
    Ok(Some(codes))
}

/// [`component_point_rows`] as one value column per column of `columns`, in
/// that order, without building the chunk: the values a code read of kept
/// rows or of several runs takes, where one run's is
/// [`component_run_codes`]. `Ok(None)` declines as [`component_point_rows`]
/// does.
pub(crate) async fn component_point_values(
    file: &NativeStoreFile,
    component: &str,
    columns: &[&'static str],
    rows: ReadRows<'_>,
) -> Result<Option<Vec<Vec<u64>>>> {
    match component_points(file, component, columns, rows) {
        Some(rows) => rows.columns(file, columns).await,
        None => Ok(None),
    }
}

/// The component's `columns` at the child rows `rows`, read point by point
/// through its cached chunk probes into one canonical child-named chunk, in
/// the rows' order: a located run's rows, the runs a keep's searches found
/// in one, or the rows a narrowed served view kept of one. `Ok(None)`
/// declines (a column or chunk without a probe).
pub(crate) async fn component_point_rows(
    file: &NativeStoreFile,
    component: &str,
    columns: &[&'static str],
    rows: ReadRows<'_>,
) -> Result<Option<ArrayRef>> {
    let Some(points) = component_points(file, component, columns, rows) else {
        return Ok(None);
    };
    let Some(values) = points.columns(file, columns).await? else {
        return Ok(None);
    };
    u64_struct(&points.handles, columns, values, points.rows.len())
}
