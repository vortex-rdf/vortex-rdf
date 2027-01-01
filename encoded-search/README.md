# vortex-rdf-encoded-search
[![Crates.io](https://img.shields.io/crates/v/vortex-rdf-encoded-search.svg)](https://crates.io/crates/vortex-rdf-encoded-search)

Search and read unsigned integer columns in [Vortex](https://github.com/spiraldb/vortex)
without first decompressing the whole array. `SortedProbe` borrows an array
and resolves its encodings once. Queries use typed reads rather than building
a Vortex `Scalar` at each step. No RDF data or schema is required.

## Example

```rust
use vortex_array::arrays::{PrimitiveArray, RunEnd};
use vortex_array::session::ArraySession;
use vortex_array::{IntoArray, VortexSessionExecute};
use vortex_rdf_encoded_search::SortedProbe;
use vortex_session::VortexSession;

// The logical column is [3, 3, 7, 7, 7, 9]. Run ends are exclusive.
let session = VortexSession::empty().with::<ArraySession>();
let mut ctx = session.create_execution_ctx();
let ends = PrimitiveArray::from_iter([2u32, 5, 6]).into_array();
let values = PrimitiveArray::from_iter([3u32, 7, 9]).into_array();
let array = RunEnd::try_new(ends, values, &mut ctx)?.into_array();
let probe = SortedProbe::resolve(&array).expect("supported encoding");

assert_eq!(probe.bounds(7), (2, 5));
assert_eq!(probe.bounds(8), (5, 5)); // Insertion point.
assert_eq!(probe.bounds_in(3..6, 7), (3, 5));
assert_eq!(probe.value_at(5), 9);

let mut out = [0; 3];
probe.read_at(&[5, 1, 3], &mut out);
assert_eq!(out, [9, 3, 7]);
# Ok::<(), vortex_error::VortexError>(())
```

## Choosing a query

- `lower_bound` and `upper_bound` find the first row `>=` and `>` the
  needle, respectively, or the column length. `bounds` returns both indices.
  The column must be sorted in ascending order; the probe does not check it.
- `bounds_in` requires only the given window to be sorted and returns
  absolute row indices. Use it for a secondary key within one group.
- `value_at`, `read_into` (a range), and `read_at` (a list of indices)
  work on unsorted data and return values widened to `u64`. Ascending
  indices let the probe batch reads within each chunk.
- `RunReads` plans a list of ranges for reuse across columns. `read_runs`
  reads long ranges directly and batches adjacent short ranges. `extend_runs`
  and `extend_into` append to a vector instead of filling a slice.
- `count_eq` counts matches in an unsorted or sorted range. `eq_offsets`
  appends matching offsets relative to the start of that range.
- `eq_search` looks for one value in range after range, and sets a bit for
  each match. It finds the value's dictionary code once for all of them.

Use `OwnedSortedProbe` to cache an array and its probe together. Call
`probe()` to access the same query methods.

## Supported arrays

`resolve` returns `None` for unsupported arrays so the caller can fall back
to Vortex. Arrays must be host-resident, non-nullable unsigned integers.
Supported encodings can be nested:

- Primitive, constant, non-decreasing sequence, slice, chunked and shared.
- Run-end, dictionary, sparse and FastLanes run-length.
- Frame of reference with a global or per-chunk reference, bit-packing
  with one width and optional patches, and FastLanes delta.

Per-block bit widths are unsupported, including inside a frame of reference.
`node_kinds()` reports the resolved encoding tree.

The probe searches run values instead of individual rows and uses chunk
end values to locate candidate chunks. Dictionary searches compare the
values named by codes, so the dictionary itself need not be sorted.
Delta probes decode and cache each 1,024-value block on first use.

## Reading Vortex files

```console
cargo add vortex-rdf-encoded-search --features layout
```

`ColumnChunks::from_struct_layout` locates a field's flat leaves without
reading the data. Queries fetch and cache the leaves they touch, sharing
dictionary values across their code leaves. Use `leaf_rows` for repeated
queries within one leaf, `values_at` for arbitrary rows, or `values_in`
for a `RunReads` plan. `take` accepts ascending rows and returns a Vortex
array, and `leaf_slice` slices one leaf's array without decoding it.
`lower_bound_now` searches cached leaves without I/O.

For columns of any dtype, `flat_leaves` lists the leaves in row order and
`fetch_flat` reconstructs one leaf in its stored encoding.

## Benchmarks

Compare probe queries with Vortex's `search_sorted` and `partition_point`
on decoded data:

```console
cargo bench -p vortex-rdf-encoded-search --bench probe
```

## Compatibility and license

Vortex 0.99. Rust 1.95 or newer (edition 2024).
[MIT](https://github.com/vortex-rdf/vortex-rdf/blob/main/encoded-search/LICENSE).
