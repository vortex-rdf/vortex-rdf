//! The reads of the rows a filter's split masks keep, as
//! [`read_plan`](crate::store::scan::read_plan) chooses them: each split's
//! kept rows taken or projected ([`masked_split_tasks`]), a stream's reads
//! with the masks first, one future per split ([`masks_first_split_reads`]),
//! and the one read of a filter's kept rows ([`MaskedRows`]).

use std::borrow::Cow;
use std::sync::Arc;

use futures::FutureExt as _;
use futures::future::BoxFuture;
use vortex_array::dtype::DType;
use vortex_array::{ArrayRef, MaskFuture};
use vortex_buffer::Buffer;
use vortex_error::{VortexError, VortexResult};
use vortex_expr::root;
use vortex_functions::expr::select;
use vortex_mask::{AllOr, Mask};

use crate::error::Result;
use crate::observe::observe;
use crate::store::persist::native_file::NativeStoreFile;
use crate::store::scan::file_exprs::{CodeEqs, PushedFilter, QUAD_SCOPE};
use crate::store::scan::file_filter::{self, SplitMasks};
use crate::store::scan::file_scans::{collect_row_splits, split_window};
use crate::store::scan::read_plan::MaskedRead;
use crate::store::schema::TermCode;
use crate::store::view::selection::RowSelection;

use super::{file_point_codes, file_point_rows, take_file_rows};

/// One split's read of the rows its mask keeps, handed on as `R`: the rows,
/// or what a masks-first read hands on of them ([`KeptRead`]).
pub(crate) type SplitRead<R = ArrayRef> = BoxFuture<'static, VortexResult<Option<R>>>;

/// One split's kept rows as a masks-first read of code columns hands them on
/// ([`masks_first_split_reads`]): read point by point straight into the code
/// buffers of its columns, in their order, with no row struct built, or,
/// denser, read as rows.
pub(crate) enum KeptRows {
    Codes(Vec<Buffer<TermCode>>),
    Rows(ArrayRef),
}

/// What a masks-first split read hands on of the rows one split's mask keeps
/// ([`masks_first_split_reads`]): the rows ([`ArrayRef`]), or, for the reads
/// that take a Dictionary view's codes (its decodes and the bindings' code
/// reads), [`KeptRows`].
pub(crate) trait KeptRead: Sized + Send + 'static {
    /// The rows `masked` keeps, read as `Self`; `None` when it keeps none.
    fn read(masked: MaskedRows<'_>) -> impl Future<Output = Result<Option<Self>>> + Send + '_;
}

impl KeptRead for ArrayRef {
    async fn read(masked: MaskedRows<'_>) -> Result<Option<Self>> {
        if let Some(rows) = masked.points().await? {
            return Ok(Some(rows));
        }
        masked.split_rows().await
    }
}

impl KeptRead for KeptRows {
    async fn read(masked: MaskedRows<'_>) -> Result<Option<Self>> {
        if let Some(codes) = masked.point_codes().await? {
            return Ok(Some(KeptRows::Codes(codes)));
        }
        Ok(masked.split_rows().await?.map(KeptRows::Rows))
    }
}

/// The reads of the rows `masks` keep, one per split with a match in split
/// order, beside their struct dtype: `columns` taken at the split's kept ids
/// (`take`), or projected at its mask. A projection is handed a mask of its
/// own over the kept mask's bits, so nothing the projection caches on its
/// mask stays on `masks`.
pub(crate) fn masked_split_tasks(
    file: &Arc<NativeStoreFile>,
    columns: &[&'static str],
    masks: &SplitMasks,
    take: bool,
) -> Result<(DType, Vec<SplitRead>)> {
    observe!(ColumnsRead(columns.iter().map(|c| c.to_string()).collect()));
    let reader = file.layout_reader()?;
    let projection =
        file.bound_exprs()
            .bind(QUAD_SCOPE, &select(columns, root()), reader.dtype())?;
    let dtype = projection.dtype().clone();
    let columns: Arc<[&'static str]> = Arc::from(columns);
    let mut tasks: Vec<SplitRead> = Vec::new();
    for (mask, range) in masks.iter() {
        if mask.all_false() {
            continue;
        }
        if take {
            let mut ids = Vec::new();
            file_filter::push_kept_ids(&mut ids, mask, range);
            let (file, columns) = (Arc::clone(file), Arc::clone(&columns));
            tasks.push(
                async move {
                    Ok::<_, vortex_error::VortexError>(take_file_rows(&file, &columns, &ids).await?)
                }
                .boxed(),
            );
            continue;
        }
        let split_mask = match mask.bit_buffer() {
            AllOr::Some(bits) => Mask::from_buffer(bits.clone()),
            _ => Mask::new_true(mask.len()),
        };
        let projected =
            reader.projection_evaluation(range, &projection, MaskFuture::ready(split_mask))?;
        tasks.push(async move { projected.await.map(Some) }.boxed());
    }
    Ok((dtype, tasks))
}

/// The reads of the rows `filter` keeps in `selection`, the filter's masks
/// first, one future per split the selection touches, in file order: each
/// evaluates the filter over its split
/// ([`split_filter_tasks`](file_filter::split_filter_tasks)), then reads
/// `columns` at the rows its mask keeps, as [`MaskedRead`] chooses for that
/// split alone, filling the columns the filter's equalities pin rather than
/// reading them, and hands them on as `R` ([`KeptRead`]); a split the filter
/// keeps nothing of reads nothing. Nothing is evaluated until a future is
/// polled, so a stream of them evaluates only the splits it reaches.
pub(crate) fn masks_first_split_reads<R: KeptRead>(
    file: &Arc<NativeStoreFile>,
    filter: &PushedFilter,
    selection: &RowSelection,
    columns: &[&'static str],
) -> Result<Vec<SplitRead<R>>> {
    let columns: Arc<[&'static str]> = Arc::from(columns);
    let pinned = filter.eqs().cloned().unwrap_or_default();
    Ok(file_filter::split_filter_tasks(file, filter, selection)?
        .into_iter()
        .map(|evaluate| {
            let (file, columns) = (Arc::clone(file), Arc::clone(&columns));
            let pinned = pinned.clone();
            async move {
                let (mask, range) = evaluate.await?;
                if mask.all_false() {
                    return Ok(None);
                }
                let masks = Arc::new(SplitMasks::of_split(mask, range));
                R::read(MaskedRows::of(&file, &columns, masks, &pinned)?).await
            }
            .map(|rows| rows.map_err(VortexError::from))
            .boxed()
        })
        .collect())
}

/// A read of `columns` at the rows a filter's split masks keep, as
/// [`MaskedRead`] chooses it for their density over the splits holding them:
/// point by point through the chunk probes, taken at the kept ids, or each
/// split projected at its own mask. Every row the masks keep passed the
/// filter, so the read reads only the columns its equalities leave free and
/// fills the others with their codes where it fills them
/// ([`CodeEqs::for_points`]). A read by id that a chunk declines falls to the
/// next: points to a take, a take to the projection. The one read of a
/// filter's kept rows: a window's kept masks', a one-shot read's evaluated
/// first, and a stream's split by split ([`masks_first_split_reads`]).
pub(crate) struct MaskedRows<'a> {
    file: &'a Arc<NativeStoreFile>,
    columns: &'a [&'static str],
    masks: Arc<SplitMasks>,
    read: MaskedRead,
    pins: CodeEqs,
}

impl<'a> MaskedRows<'a> {
    /// The read of `columns` (primary column names) at the rows `masks`
    /// keep, every one of which holds the codes of the equalities `pins`.
    pub(crate) fn of(
        file: &'a Arc<NativeStoreFile>,
        columns: &'a [&'static str],
        masks: Arc<SplitMasks>,
        pins: &CodeEqs,
    ) -> Result<Self> {
        let read = MaskedRead::of(file, &masks)?;
        let pins = match read {
            MaskedRead::Points => pins.for_points(masks.kept()),
            MaskedRead::Take | MaskedRead::Project => pins,
        }
        .clone();
        Ok(Self {
            file,
            columns,
            masks,
            read,
            pins,
        })
    }

    /// How many rows the masks keep.
    pub(crate) fn kept(&self) -> usize {
        self.masks.kept()
    }

    /// The columns the read reads, in order: those the equalities leave free
    /// ([`CodeEqs::columns_to_read`]).
    pub(crate) fn read_columns(&self) -> Cow<'a, [&'static str]> {
        self.pins.columns_to_read(self.columns)
    }

    /// The kept rows read point by point, every column of `columns` filled
    /// in, when the read is point by point; `None` for a denser read, or
    /// where a chunk declines.
    pub(crate) async fn points(&self) -> Result<Option<ArrayRef>> {
        if self.read != MaskedRead::Points {
            return Ok(None);
        }
        let ids = self.masks.first_ids(usize::MAX);
        file_point_rows(self.file, &self.read_columns(), None, ids)
            .await?
            .map(|rows| self.pins.fill_rows(rows, self.columns))
            .transpose()
    }

    /// [`points`](Self::points) as the code buffers of `columns`, in their
    /// order, read point by point straight into them, with no row struct
    /// built.
    pub(crate) async fn point_codes(&self) -> Result<Option<Vec<Buffer<TermCode>>>> {
        if self.read != MaskedRead::Points {
            return Ok(None);
        }
        let read_columns = self.read_columns();
        let ids = self.masks.first_ids(usize::MAX);
        file_point_codes(self.file, &read_columns, None, ids)
            .await?
            .map(|codes| self.fill_codes(&read_columns, codes))
            .transpose()
    }

    /// `codes`, the buffers of the `read_columns` ([`read_columns`](Self::read_columns))
    /// of every kept row, as those of `columns`, in their order, each column
    /// the equalities pin filled with its code.
    pub(crate) fn fill_codes(
        &self,
        read_columns: &[&'static str],
        codes: Vec<Buffer<TermCode>>,
    ) -> Result<Vec<Buffer<TermCode>>> {
        self.pins
            .fill_code_columns(read_columns, codes, self.kept(), self.columns)
    }

    /// One read per split with a match, in split order, of the rows its mask
    /// keeps, every column of `columns` filled in: taken at the kept ids (a
    /// point read is taken where a chunk declines it), or projected at the
    /// split's mask.
    pub(crate) fn split_reads(&self) -> Result<Vec<SplitRead>> {
        let take = self.read != MaskedRead::Project;
        let (_, tasks) = masked_split_tasks(self.file, &self.read_columns(), &self.masks, take)?;
        let columns: Arc<[&'static str]> = Arc::from(self.columns);
        Ok(tasks
            .into_iter()
            .map(|task| {
                let (pins, columns) = (self.pins.clone(), Arc::clone(&columns));
                async move {
                    task.await?
                        .map(|rows| pins.fill_rows(rows, &columns).map_err(VortexError::from))
                        .transpose()
                }
                .boxed()
            })
            .collect())
    }

    /// The rows of the one split the masks cover, read as
    /// [`split_reads`](Self::split_reads) reads each: a masks-first read's,
    /// one split at a time.
    async fn split_rows(&self) -> Result<Option<ArrayRef>> {
        match self.split_reads()?.into_iter().next() {
            Some(read) => Ok(read.await?),
            None => Ok(None),
        }
    }

    /// The read columns of every kept row in one array, in file order, the
    /// pinned ones not filled in: one take of all the kept ids, or, denser
    /// than a take (or a take declined), each split projected at its mask,
    /// the splits driven as a row scan's ([`collect_row_splits`]).
    pub(crate) async fn collected(&self) -> Result<ArrayRef> {
        let read_columns = self.read_columns();
        if self.read != MaskedRead::Project {
            let ids = self.masks.first_ids(usize::MAX);
            if let Some(rows) = take_file_rows(self.file, &read_columns, &ids).await? {
                return Ok(rows);
            }
        }
        let (dtype, tasks) = masked_split_tasks(self.file, &read_columns, &self.masks, false)?;
        let window = split_window();
        collect_row_splits(dtype, tasks, window).await
    }

    /// Every kept row in one array, in file order, every column of `columns`
    /// filled in: [`points`](Self::points), else
    /// [`collected`](Self::collected).
    pub(crate) async fn rows(&self) -> Result<ArrayRef> {
        if let Some(rows) = self.points().await? {
            return Ok(rows);
        }
        self.pins.fill_rows(self.collected().await?, self.columns)
    }
}
