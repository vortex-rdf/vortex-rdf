//! Component sources: producers of one component's chunks, the
//! descriptor-source-strategy triple ([`NativeComponentWrite`]) a write
//! consumes, and the per-child write strategies.

use std::num::{NonZeroU32, NonZeroUsize};
use std::sync::Arc;

use vortex_array::dtype::DType;
use vortex_array::stream::{ArrayStreamAdapter, ArrayStreamExt};
use vortex_error::{VortexResult, vortex_bail, vortex_ensure_eq};

use super::wire::StoreComponentDescriptor;
use crate::zone_stats::zone_map::ZONE_ROWS;

/// A producer of one component's chunks: buffered arrays
/// ([`BufferedComponentSource`], replayable) or a spill-run merger pulled
/// chunk by chunk (the out-of-core builder's, single-shot). Nothing is
/// produced until the write strategy opens it, after the quad table and the
/// components before it are written, so one component compresses at a time.
pub(crate) trait NativeComponentSource: Send + Sync + 'static {
    fn dtype(&self) -> &DType;
    fn open(&self) -> VortexResult<vortex_array::stream::SendableArrayStream>;
    fn buffered_bytes(&self) -> u64 {
        0
    }
}

/// A component source over already-materialized chunks; replay is
/// `Arc`-cheap.
#[derive(Clone)]
pub(crate) struct BufferedComponentSource {
    dtype: DType,
    chunks: Arc<[vortex_array::ArrayRef]>,
    retained_bytes: u64,
}

impl BufferedComponentSource {
    pub(crate) fn try_new(chunks: Vec<vortex_array::ArrayRef>) -> VortexResult<Self> {
        let Some(first) = chunks.first() else {
            vortex_bail!("a buffered component source requires at least one chunk");
        };
        let dtype = first.dtype().clone();
        for chunk in &chunks {
            vortex_ensure_eq!(
                chunk.dtype(),
                &dtype,
                "component chunks must share one dtype"
            );
        }
        let retained_bytes = chunks.iter().map(|c| c.nbytes()).sum();
        Ok(Self {
            dtype,
            chunks: chunks.into(),
            retained_bytes,
        })
    }
}

impl NativeComponentSource for BufferedComponentSource {
    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn open(&self) -> VortexResult<vortex_array::stream::SendableArrayStream> {
        let chunks = Arc::clone(&self.chunks);
        let stream = futures::stream::unfold((chunks, 0usize), |(chunks, index)| async move {
            let chunk = chunks.get(index)?.clone();
            Some((Ok(chunk), (chunks, index + 1)))
        });
        Ok(ArrayStreamExt::boxed(ArrayStreamAdapter::new(
            self.dtype.clone(),
            stream,
        )))
    }

    fn buffered_bytes(&self) -> u64 {
        self.retained_bytes
    }
}

/// A component to write: its descriptor, chunk source and per-child write
/// strategy.
#[derive(Clone)]
pub(crate) struct NativeComponentWrite {
    pub(crate) descriptor: StoreComponentDescriptor,
    pub(crate) source: Arc<dyn NativeComponentSource>,
    pub(crate) strategy: Arc<dyn vortex_layout::LayoutStrategy>,
}

impl NativeComponentWrite {
    /// Pair a descriptor with its source and per-child write strategy; the
    /// source's dtype must match the descriptor's.
    pub(crate) fn new(
        descriptor: StoreComponentDescriptor,
        source: Arc<dyn NativeComponentSource>,
        strategy: Arc<dyn vortex_layout::LayoutStrategy>,
    ) -> VortexResult<Self> {
        vortex_ensure_eq!(
            &descriptor.dtype,
            source.dtype(),
            "component source dtype mismatch"
        );
        Ok(Self {
            descriptor,
            source,
            strategy,
        })
    }
}

/// Vortex's default uncompressed block target, the coalescing size of every
/// column the store writes outside [`id_column_strategy`].
pub(crate) const ONE_MEG: u64 = 1 << 20;

/// The compressor every store child is written with: the session's schemes,
/// limited to the wire forms its write editions allow, minus FastLanes delta.
/// Delta is the smallest encoding for exactly the columns the store
/// binary-searches in place (the sorted subject column, the index children's
/// lead columns), but a delta value is a running sum, so a point read decodes
/// its whole 1,024-value block where a bit-packed or frame-of-reference column
/// answers from one word. The reader still probes delta, for files written
/// elsewhere. The pinned core edition already leaves delta out; the exclusion
/// keeps it out under one that admits it.
fn store_compressor() -> vortex_btrblocks::BtrBlocksCompressorBuilder {
    use vortex_btrblocks::schemes::integer::DeltaScheme;
    use vortex_btrblocks::{BtrBlocksCompressorBuilder, SchemeExt as _};

    BtrBlocksCompressorBuilder::from_session(&crate::session::VORTEX_SESSION)
        .exclude_schemes([DeltaScheme::new(1.25).id()])
}

/// The stock write strategy's builder (`write_options()`'s) with the
/// [`store_compressor`]: what every store child's strategy is built from but
/// the dictionary child's (`dict_child_strategy`, its pre-compressed chunks
/// written verbatim).
fn stock_builder() -> vortex_file::WriteStrategyBuilder {
    vortex_file::WriteStrategyBuilder::from_session(&crate::session::VORTEX_SESSION)
        .with_btrblocks_builder(store_compressor())
}

/// The stock write strategy with the [`store_compressor`], no column
/// overridden: the strategy the tests compare [`child_strategy`]'s columns
/// against, and write the hand-assembled stores of their fixtures with.
#[cfg(test)]
pub(crate) fn default_child_strategy() -> Arc<dyn vortex_layout::LayoutStrategy> {
    stock_builder().build()
}

/// The write strategy for a store child whose columns are `dtype`'s fields:
/// the stock strategy ([`stock_builder`]), with each id column
/// ([`is_id_field`](crate::store::schema::is_id_field): a `u64` term-code
/// `s`, `p`, `o`, `g` or `val`, or a `u64` row-id `rid`) written by
/// [`id_column_strategy`] instead, through the writer's per-field override
/// (`WriteStrategyBuilder::with_field_writer`).
///
/// The override cuts a plain id column into leaves of 262,144 rows (2 MiB
/// uncompressed, where the stock 1 MiB holds 131,072 `u64` values) and a
/// dictionary-encoded column's codes into leaves of 1 MiB: fewer leaves for
/// every probe that walks or rebuilds them.
///
/// `concurrency` is how many chunks each column's pipeline compresses, and
/// aggregates zone statistics for, at once. `None` leaves Vortex's default,
/// a chunk a core, and every other column (the Default and TypedObject
/// layouts' strings, the typed object's kind) on the stock strategy. A
/// build sizes it to its memory budget (`MemoryPlan::write_concurrency`),
/// and every other column then takes [`string_column_strategy`], the stock
/// pipeline at that concurrency: the bytes are the same either way.
pub(crate) fn child_strategy(
    dtype: &DType,
    concurrency: Option<NonZeroUsize>,
) -> Arc<dyn vortex_layout::LayoutStrategy> {
    child_strategy_with(dtype, ONE_MEG, 2 * ONE_MEG, concurrency)
}

/// The fields of `dtype` that are id columns
/// ([`is_id_field`](crate::store::schema::is_id_field): a non-nullable `u64`
/// `s`, `p`, `o`, `g`, `val` or `rid`), in field order: the fields
/// [`child_strategy`] overrides.
pub(crate) fn id_fields(dtype: &DType) -> Vec<vortex_array::dtype::FieldName> {
    let DType::Struct(fields, _) = dtype else {
        return Vec::new();
    };
    fields
        .names()
        .iter()
        .zip(fields.fields())
        .filter(|(name, field)| crate::store::schema::is_id_field(name.as_ref(), field))
        .map(|(name, _)| name.clone())
        .collect()
}

/// [`child_strategy`] with explicit [`id_column_strategy`] targets: the
/// tests' handle on the override, which at 1 MiB and 1 MiB must write exactly
/// what the stock strategy writes for every column but a graph column, whose
/// zones also record its graphs ([`graph_column_aggregates`]).
pub(crate) fn child_strategy_with(
    dtype: &DType,
    codes_target: u64,
    fallback_target: u64,
    concurrency: Option<NonZeroUsize>,
) -> Arc<dyn vortex_layout::LayoutStrategy> {
    use vortex_array::dtype::FieldPath;

    let id_fields = id_fields(dtype);
    let mut builder = stock_builder();
    if !id_fields.is_empty() {
        let id = id_column_strategy(codes_target, fallback_target, None, concurrency);
        let graph = records_value_counts().then(|| {
            id_column_strategy(
                codes_target,
                fallback_target,
                Some(graph_column_aggregates()),
                concurrency,
            )
        });
        for name in &id_fields {
            let strategy = match &graph {
                Some(graph) if name.as_ref() == crate::store::schema::COL_G => graph,
                _ => &id,
            };
            builder =
                builder.with_field_writer(FieldPath::from_name(name.clone()), Arc::clone(strategy));
        }
    }
    if let Some(concurrency) = concurrency
        && let Some(fields) = dtype.as_struct_fields_opt()
    {
        let strings = string_column_strategy(concurrency);
        for name in fields
            .names()
            .iter()
            .filter(|name| !id_fields.contains(name))
        {
            builder =
                builder.with_field_writer(FieldPath::from_name(name.clone()), Arc::clone(&strings));
        }
    }
    builder.build()
}

/// What a leaf pipeline compresses a column the dictionary step turns down
/// with.
#[derive(Clone, Copy)]
enum Fallback {
    /// Every scheme of the [`store_compressor`], as the stock pipeline does.
    Stock,
    /// The schemes a dictionary's codes compress with: integer dictionaries
    /// left out.
    AsCodes,
}

/// A column's leaf pipeline: the per-column pipeline
/// `WriteStrategyBuilder::build` assembles (vortex-file 0.99, `strategy.rs`)
/// step for step, all but the constant step it starts with: repartition into
/// 8 Ki-row blocks, zone statistics per block, dictionary encoding or its
/// `fallback`, coalescing into whole blocks of `codes_target` bytes (a
/// dictionary's codes) or `fallback_target` (a column the dictionary step
/// turns down), compression, buffering, one flat leaf per chunk. Every
/// compression and the zone statistics take `concurrency` chunks at once,
/// `None` Vortex's default of a chunk a core.
fn leaf_pipeline(
    codes_target: u64,
    fallback_target: u64,
    fallback: Fallback,
    aggregate_fns: Option<Arc<[vortex_array::aggregate_fn::AggregateFnRef]>>,
    concurrency: Option<NonZeroUsize>,
) -> vortex_layout::layouts::repartition::RepartitionStrategy {
    use vortex_btrblocks::SchemeExt as _;
    use vortex_btrblocks::schemes::integer::IntDictScheme;
    use vortex_layout::layouts::buffered::BufferedStrategy;
    use vortex_layout::layouts::chunked::writer::ChunkedLayoutStrategy;
    use vortex_layout::layouts::compressed::{CompressingStrategy, CompressorPlugin};
    use vortex_layout::layouts::dict::writer::{DictLayoutOptions, DictStrategy};
    use vortex_layout::layouts::flat::writer::FlatLayoutStrategy;
    use vortex_layout::layouts::repartition::{RepartitionStrategy, RepartitionWriterOptions};
    use vortex_layout::layouts::zoned::writer::{
        ZoneMapOptions, ZonedLayoutOptions, ZonedStrategy,
    };

    let compressor = store_compressor();
    let flat = FlatLayoutStrategy::default();
    // A dictionary's codes compress without integer dictionaries, left to
    // the dictionary step, as the stock builder's do; zone tables and
    // dictionary values with every scheme.
    let codes_compressor: Arc<dyn CompressorPlugin> = Arc::new(
        compressor
            .clone()
            .exclude_schemes([IntDictScheme.id()])
            .build(),
    );
    let full_compressor: Arc<dyn CompressorPlugin> = Arc::new(compressor.build());
    let fallback_compressor = match fallback {
        Fallback::Stock => &full_compressor,
        Fallback::AsCodes => &codes_compressor,
    };
    let at_concurrency = |strategy: CompressingStrategy| match concurrency {
        Some(concurrency) => strategy.with_concurrency(concurrency.get()),
        None => strategy,
    };
    // Coalesce to `target` bytes in whole blocks, then compress, buffer and
    // write one flat leaf per chunk.
    let coalescing = |target: u64, compressor: &Arc<dyn CompressorPlugin>| {
        let chunked = ChunkedLayoutStrategy::new(flat.clone());
        let buffered = BufferedStrategy::new(chunked, 2 * ONE_MEG);
        RepartitionStrategy::new(
            at_concurrency(CompressingStrategy::new(buffered, Arc::clone(compressor))),
            RepartitionWriterOptions {
                block_size_minimum: target,
                block_len_multiple: ZONE_ROWS,
                block_size_target: Some(target),
                canonicalize: true,
            },
        )
    };
    // Zone tables and dictionary values, compressed whole.
    let compress_then_flat = at_concurrency(CompressingStrategy::new(
        flat.clone(),
        Arc::clone(&full_compressor),
    ));
    let dict = DictStrategy::new(
        coalescing(codes_target, &codes_compressor),
        compress_then_flat.clone(),
        coalescing(fallback_target, fallback_compressor),
        // The stock builder probes a block's rows for the dictionary.
        DictLayoutOptions {
            probe_len: ZONE_ROWS,
            ..Default::default()
        },
        full_compressor,
    );
    let zone_len = u32::try_from(ZONE_ROWS)
        .ok()
        .and_then(NonZeroU32::new)
        .expect("a zone is 8,192 rows");
    let zone_map = match aggregate_fns {
        Some(aggregates) => ZoneMapOptions::new(zone_len, aggregates.iter().cloned()),
        None => ZoneMapOptions::default_with_zone_len(zone_len),
    };
    let mut zones = ZonedLayoutOptions::default().with_default_zone_maps([zone_map]);
    if let Some(concurrency) = concurrency {
        zones = zones.with_concurrency(concurrency);
    }
    RepartitionStrategy::new(
        ZonedStrategy::new(dict, compress_then_flat, zones),
        RepartitionWriterOptions {
            block_size_minimum: 0,
            block_len_multiple: ZONE_ROWS,
            block_size_target: None,
            canonicalize: false,
        },
    )
}

/// An id column's pipeline: the [`leaf_pipeline`], its coalescing target
/// split in two, `codes_target` for the codes of a column that
/// dictionary-encodes, `fallback_target` for a column that does not.
///
/// Two stock steps are left out on purpose. A column with one value in every
/// row (a triples-only store's graph column) is written as any other, not as
/// the one unzoned constant leaf the stock pipeline writes first, so its
/// zones still record its graph. And the fallback compresses as the codes
/// do, without integer dictionaries: the stock fallback may encode a chunk
/// the dictionary step turned down as one, ordered by descending frequency,
/// so a sorted column's codes would no longer ascend with its rows, and the
/// probes' dictionary reads would lose the walk they take over ascending
/// codes (as delta is left out of [`store_compressor`] for the probes).
///
/// [`child_strategy`] passes 1 MiB and 2 MiB. A dictionary's codes are as
/// wide as its cardinality needs, so they keep the stock 1 MiB; a plain `u64`
/// column (a term-code column that does not dictionary-encode, or a row-id
/// column, whose ids are unique) takes 2 MiB, 262,144 rows per leaf. 1 MiB
/// twice gives the stock pipeline for every other column, which tests pin by
/// writing columns both ways (the two steps left out included), so a Vortex
/// upgrade that changes the stock pipeline fails them.
fn id_column_strategy(
    codes_target: u64,
    fallback_target: u64,
    aggregate_fns: Option<Arc<[vortex_array::aggregate_fn::AggregateFnRef]>>,
    concurrency: Option<NonZeroUsize>,
) -> Arc<dyn vortex_layout::LayoutStrategy> {
    Arc::new(leaf_pipeline(
        codes_target,
        fallback_target,
        Fallback::AsCodes,
        aggregate_fns,
        concurrency,
    ))
}

/// The pipeline of a column that is not an id column under a build's
/// [`child_strategy`]: the stock one, a column of one value written as one
/// constant leaf and every other through the [`leaf_pipeline`] at 1 MiB,
/// `concurrency` chunks at once. Tests pin it to the stock pipeline's bytes,
/// so a Vortex upgrade that changes that pipeline fails them.
fn string_column_strategy(concurrency: NonZeroUsize) -> Arc<dyn vortex_layout::LayoutStrategy> {
    use vortex_layout::layouts::constant::ConstantStrategy;
    use vortex_layout::layouts::flat::writer::FlatLayoutStrategy;

    let pipeline = leaf_pipeline(ONE_MEG, ONE_MEG, Fallback::Stock, None, Some(concurrency));
    Arc::new(ConstantStrategy::new(
        pipeline,
        FlatLayoutStrategy::default(),
    ))
}

/// The zone aggregates of a graph column (`g`, a `u64` term code): the zoned
/// writer's defaults for a `u64` column (exact `max` and `min`, then the null
/// count; no NaN count, which has no state for an integer column and which
/// the writer refuses to list), and `vortexrdf.value_counts`, each zone's
/// graphs with their rows
/// ([`value_counts`](crate::zone_stats::value_counts::value_counts)).
pub(crate) fn graph_column_aggregates() -> Arc<[vortex_array::aggregate_fn::AggregateFnRef]> {
    use vortex_aggregates::{max::Max, min::Min, null_count::NullCount};
    use vortex_array::aggregate_fn::{
        AggregateFnVTableExt as _, EmptyOptions, NumericalAggregateOpts,
    };
    Arc::from([
        Max.bind(NumericalAggregateOpts::skip_nans()),
        Min.bind(NumericalAggregateOpts::skip_nans()),
        NullCount.bind(EmptyOptions),
        crate::zone_stats::value_counts::value_counts(),
    ])
}

/// Whether graph columns are written with [`graph_column_aggregates`]:
/// always, but for a test standing for a file written before them
/// ([`ForcedValueCounts`](crate::store::test_hooks::ForcedValueCounts)).
fn records_value_counts() -> bool {
    #[cfg(test)]
    if let Some(on) = crate::store::test_hooks::forced_value_counts() {
        return on;
    }
    true
}

/// The dictionary child's strategy. The term column's chunks are each
/// written verbatim as one flat leaf under a chunked node (no sampling, no
/// re-encoding), so the leaves are the self-contained FSST windows
/// (`TermDictionary::compress`) the file-backed dictionary reads. The term
/// column carries no zone map: its terms are in the dictionary's order, not
/// their bytes', so the least and greatest bytes of a window bound no
/// search, and each window's first and last term are written beside the
/// child instead ([`dict_bounds_strategy`]). Each of `value_fields`, the
/// child's value columns, is written a leaf a piece
/// ([`PieceStrategy`](super::pieces::PieceStrategy)): a leaf all null, or
/// the values of one valued part's terms of one window, compressed with the
/// [`store_compressor`].
pub(crate) fn dict_child_strategy<'a>(
    value_fields: impl IntoIterator<Item = &'a str>,
) -> Arc<dyn vortex_layout::LayoutStrategy> {
    use vortex_layout::layouts::chunked::writer::ChunkedLayoutStrategy;
    use vortex_layout::layouts::flat::writer::FlatLayoutStrategy;
    use vortex_layout::layouts::struct_::StructStrategy;

    let leaves = || Arc::new(ChunkedLayoutStrategy::new(FlatLayoutStrategy::default()));
    let mut child = StructStrategy::new(Arc::new(FlatLayoutStrategy::default()), leaves());
    let mut pieces: Option<Arc<dyn vortex_layout::LayoutStrategy>> = None;
    for field in value_fields {
        let pieces = pieces.get_or_insert_with(|| {
            Arc::new(super::pieces::PieceStrategy::new(
                leaves(),
                store_compressor().build(),
            ))
        });
        child = child.with_field_writer(field, Arc::clone(pieces));
    }
    Arc::new(child)
}

/// The strategy of the dictionary's window bounds
/// ([`bounds`](crate::store::layouts::dictionary::bounds)): their one chunk
/// written verbatim as one flat leaf, which an open reads whole in one read.
pub(crate) fn dict_bounds_strategy() -> Arc<dyn vortex_layout::LayoutStrategy> {
    Arc::new(vortex_layout::layouts::flat::writer::FlatLayoutStrategy::default())
}
