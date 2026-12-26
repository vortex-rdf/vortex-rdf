# vortex-rdf-encoded-search
[![Crates.io](https://img.shields.io/crates/v/vortex-rdf-encoded-search.svg)](https://crates.io/crates/vortex-rdf-encoded-search)

Bounds search and point access over compressed [Vortex](https://github.com/spiraldb/vortex)
arrays, without decoding them.

Vortex's `search_sorted` is correct for every encoding, but it is one
bisection over point reads: each read goes through the array's probe with an
`ExecutionCtx` and comes back as a `Scalar`. Since Vortex 0.97 a searcher
(the typed `SearchSortedPrimitiveArray` or the by-`Scalar` `SearchSortedArray`)
reads through one `RepeatedArrayProbe`, which keeps what an encoding prepares
on its first read for the reads that follow (a run-end array decodes its run
ends once rather than bisecting them on every read; a delta array sums one
lane's deltas per read and keeps the last block it decoded), but every read
still builds a `Scalar`. When the column is a sorted, non-nullable
unsigned integer column (a dictionary code column, a row-id column, an index
key), that adds significant overhead to queries like "where does value `v`
start and end".

This crate resolves such an array once into a borrowed tree of typed probe
nodes, then answers queries against the compressed representation directly:
slice reads, integer arithmetic, and bit-packed extraction (one word for a
point read, the covered parts of a 1,024-value chunk for a bulk read), with
the search pushed into the encoding where it allows (a frame of reference
shifts the needle, a run-end column bisects its run ends once). No
`ExecutionCtx` and no scalars. Searches and point reads allocate nothing
(but for the blocks a delta column decodes and keeps), and batched reads
allocate only in three cases: a run-end or chunked column read at scattered
indices, and a dictionary read through out-of-order codes.

It is not RDF-specific: it is independent from
[vortex-rdf](https://github.com/vortex-rdf/vortex-rdf), which uses it to probe
its sorted code columns.

## Example

```rust
use vortex_array::arrays::PrimitiveArray;
use vortex_array::scalar_fn::session::ScalarFnSession;
use vortex_array::session::ArraySession;
use vortex_array::{IntoArray, VortexSessionExecute};
use vortex_btrblocks::BtrBlocksCompressorBuilder;
use vortex_btrblocks::schemes::integer::{RunEndScheme, SequenceScheme};
use vortex_rdf_encoded_search::SortedProbe;
use vortex_session::VortexSession;

let session = VortexSession::empty()
    .with::<ArraySession>()
    .with::<ScalarFnSession>();
let mut ctx = session.create_execution_ctx();
let compressor = BtrBlocksCompressorBuilder::empty()
    .with_new_scheme(&RunEndScheme)
    .with_new_scheme(&SequenceScheme)
    .build();

// A sorted column with 11-row runs, compressed into whatever encoding the
// cascade picks for it (here: run-end, with its values a sequence and its
// run ends left plain: the last run holds only two rows, so the ends are no
// sequence).
let data: Vec<u32> = (0..2_097_152).map(|i| (i / 11) as u32).collect();
let canonical = PrimitiveArray::from_iter(data.iter().copied()).into_array();
let encoded = compressor.compress(&canonical, &mut ctx)?;

// Resolve once; probe many times.
let probe = SortedProbe::resolve(&encoded).expect("supported encoding tree");

assert_eq!(probe.bounds(1_000), (11_000, 11_011));
assert_eq!(probe.value_at(11_000), 1_000);

// Read a range in one pass: the run-end node finds the range's first run
// once and walks the runs from there.
let mut values = [0; 4];
probe.read_into(10_999, &mut values);
assert_eq!(values, [999, 1_000, 1_000, 1_000]);

// Restrict a search to a window — useful when a column is sorted only
// within the run of a preceding key.
assert_eq!(probe.bounds_in(11_000..22_000, 1_500), (16_500, 16_511));
# Ok::<(), vortex_error::VortexError>(())
```

`resolve` returns `None` rather than failing: any array it does not support —
a nullable dtype, a signed or floating dtype, a non-host buffer, an encoding
outside the supported set — declines, and the caller falls back to its generic
search path. Supporting a new encoding is therefore always additive.

If the probe must outlive the borrow of the array (caching it beside the data,
for instance), `OwnedSortedProbe` holds the `ArrayRef` and the probe tree
together in one self-referential value; its `probe()` is the `SortedProbe`
every query goes through.

## Supported encodings

`Primitive`, `Constant`, `Sequence`, `RunEnd`, `FoR` (with one reference for
the whole array, or one per 1,024-value chunk: the `fastlanes.for.v2` wire
form), `BitPacked` (with one bit width, including its patches, which a read
searches only between the first and last patched positions), `Delta`
(FastLanes delta, decoded one 1,024-value block at a time on first touch),
`Slice`, `Chunked`, `Dict`, `Sparse` (a fill value with patches) and FastLanes
run-length (`fastlanes.rle`: per 1,024-value chunk, run values and an index
per position into them), composed arbitrarily; the transparent `Shared`
wrapper (which Vortex keeps in `vortex-layout`) resolves to whatever it
wraps. `NodeKind` reports the resolved tree's shape for tests and
diagnostics. Bit-packing with a width per block (the `fastlanes.bitpacked.v2`
wire form) declines: BtrBlocks' bit-packing scheme picks a width per 1,024-value
block wherever the blocks' best widths differ when its builder allows that form,
as `empty()` does, and no Vortex core edition includes it. Since Vortex 0.93
its frame-of-reference scheme packs its child the same way when that form is
allowed, so such a frame of reference declines too.
A frame of reference per chunk, a sparse array and a run-length array have no
order-preserving map from a needle to their children, so their bounds searches
probe the composed values. When its
builder allows `fastlanes.for.v2`, BtrBlocks' frame-of-reference scheme
computes a reference per chunk, and an array whose chunk minima differ keeps
them (one whose references come out constant is still single-reference
`fastlanes.for`). `empty()` allows every wire form; `from_session` allows those
both registered in the session and included in an edition it enables, and no
Vortex core edition includes `fastlanes.for.v2`: files written before the
writer was limited to an edition can still hold it.

## The sortedness contract

`lower_bound`, `upper_bound`, and `bounds` require the array to be sorted
ascending. This is a caller contract, exactly as it is for
`slice::partition_point`: an unsorted array yields an unspecified — but never
panicking, never unsound — answer. `bounds_in` requires only its window to be
sorted, and never reads a row outside it. `value_at`, and `read_into` and
`read_at` (a range, or a list of indices, each run of consecutive indices read
in one pass: a run-end node's first run found once, a bit-packed node's
1024-value chunks unpacked whole where the run takes more than a measured
crossover of them and its patches searched once, a delta node's decoded blocks
copied, a dictionary's codes through its compressed values, decoding only
the values they need: one value a run of equal codes where ascending codes
average at least 64 rows a value, a range of codes narrow against the rows
read decoded once, other ascending codes a chunk of values at a time, and the
rest grouped by the chunk of values they fall in), and
`read_runs` (ranges planned by their lengths as a `RunReads`, once for every
column read at them: each of at least `WHOLE_RUN_MIN_ROWS` rows read whole, and
each stretch of shorter ones between them at their rows, listed once, in one
`read_at`, which unpacks a chunk once for every range of the stretch inside
it), are exact regardless of order. So are `extend_into` and `extend_runs`,
which append what `read_into` and `read_runs` read to a vector, with no buffer
filled first for the read to write over (values append as they are read,
except under a frame of reference a chunk, deltas, sparse or run-length values,
which read into a zeroed tail), and a layout leaf's `LeafRows::extend_into`.

Searches over ascending codes in a run-end node's values, and a `bounds_in`
window's lower bound, interpolate: once a probe has landed on each side of the
needle, a few splits go where an even spread between the two values puts it,
and the rest of the window is bisected. The answer is the bisection's; codes
spread about evenly cost a few reads instead of one per halving, while
plateaus and windows of 16 values or fewer cost what bisection does. A
`bounds_in` window's upper bound is then bisected for between its lower bound
and the nearest row the lower search found past the needle: a few rows when
the needle's rows are few. A bit-packed node's `bounds`, and a frame of
reference's over one (the needle less the reference), search the same way. A
dictionary whose codes are runs is searched by its runs' values, each read
through the dictionary, for one bound or both; one whose codes are chunked, as
a column read into memory from a file of several chunks holds them, first
picks the chunks holding the bounds by their last values, as a chunked node
does. A chunked node's `bounds` searches one chunk holding both bounds by that
chunk's own `bounds`; a value whose rows run on into later chunks takes its
lower bound from its first chunk and its upper bound from its last, and a
needle past every value searches no chunk.

## The `layout` feature

Off by default. With it, `ColumnChunks` extends the same treatment to a column
inside a written Vortex file: it locates one field's flat chunk leaves in a
layout tree, then answers global lower bounds, bounds queries, point reads and
takes at ascending rows by fetching only the chunks a binary search over the
chunks' last values, or the rows, actually touch; a take has each leaf take its
rows from its array, and a take spanning leaves hands back each leaf's share
decoded, since decoding a chunk of takes would decode every leaf whole before
gathering its rows. A `bounds_in` window is searched inside the leaf holding
its lower bound, which the leaves' last values pick, and `leaf_rows` hands
back a window inside one leaf as a `LeafRows`, whose bounds searches and point
reads go through that leaf's probe without finding the leaf again. `values_at`
reads any list of rows, finding each leaf once for the rows that follow one
another in it and reading each run of consecutive rows in one pass; `values_in`
reads runs of rows as a `RunReads` plans them, a long run whole a leaf's piece at
a time and a stretch of short ones at their rows a leaf's share at a time. Each fetched chunk is reconstructed in its wire encoding
(`SerializedArray::decode` rebuilds metadata over the segment buffers — it does
not decompress), resolved into a probe once, and cached, so repeated queries
against a hot file do no further I/O. `lower_bound_now` answers a lower bound
at once, without a future, through the chunks already fetched, and declines
(`None`) where the search would need one that is not.

A column the writer dictionary-encoded at the layout level (a `vortex.dict`
node — a values leaf beside a codes subtree, possibly one of a chunked run of
such dictionaries) is probed through its codes leaves: each is composed with
the dictionary's values, fetched once and shared, into a dictionary array the
probe resolves like any other. Because the probe's dictionary node searches the
values its codes name, the order the writer assigned codes in never matters.

The walk and the fetch beneath `ColumnChunks` serve columns of any dtype:
`flat_leaves` lists the flat leaves holding a column's rows (a `FlatLeaf` is
the leaf, its first row, and the values leaf of the dictionary whose codes it
holds, if any), and `fetch_flat` reads one leaf's array in its wire encoding.

```console
cargo add vortex-rdf-encoded-search --features layout
```

## Performance

[`benches/probe.rs`](./benches/probe.rs) times two-sided `bounds` queries on
a 2M-row column per fixture (`runend_2m`, `for_bitpacked_2m`, `dict_2m`)
against Vortex's `search_sorted` (typed and by `Scalar`) and a
`partition_point` over the decoded column, plus the one-time cost of resolving
a probe. One query, on a 4-core VM:

| Fixture | Probe | Vortex, typed | Vortex, `Scalar` | `partition_point` on decoded values |
|---|---|---|---|---|
| `runend_2m` | 0.04 µs | 14.6 µs | 13.2 µs | 0.18 µs |
| `for_bitpacked_2m` | 0.28 µs | 20.8 µs | 18.7 µs | 0.17 µs |
| `dict_2m` | 0.46 µs | 7.83 µs | 6.57 µs | 0.30 µs |

```console
cargo bench -p vortex-rdf-encoded-search --bench probe
```

## Compatibility

Built against Vortex `0.99`.

Minimum supported Rust version: 1.95 (edition 2024).

## License

MIT. See [LICENSE](https://github.com/vortex-rdf/vortex-rdf/blob/main/encoded-search/LICENSE).
