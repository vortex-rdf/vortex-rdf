//! Views a by-copy index serves read straight off the index, in its order,
//! and the views cut from them stay served. [`ids`] holds the lazy id caches
//! a served view carries, which count and narrow a run without sorting its
//! ids into base order; [`reads`] a served view's streams, one-shot reads and
//! export; [`windows`] its windows and partitions; [`keeps`] its keeps;
//! [`runs`] the reads of the runs a keep's searches found; [`wide_runs`] the
//! code reads of a range on file past a point read; and [`chained`] a
//! pattern matched on a narrowed one. Most cases run over the
//! same store in memory and on file ([`served_stores`]).

use super::*;

mod chained;
mod ids;
mod keeps;
mod reads;
mod runs;
mod wide_runs;
mod windows;

/// How many times `rec` saw a pending selection's ids sorted into base order.
fn ids_sorted(rec: &Recorder) -> usize {
    rec.count_where(|e| matches!(e, Event::IdsSorted(_)))
}

/// The by-copy [`stock_file`] under `layout`, opened in memory.
async fn memory_store(layout: LayoutStrategy) -> (tempfile::TempDir, VortexRdfStore) {
    let (dir, path) = stock_file(layout, IndexConfig::Copy).await;
    (
        dir,
        VortexRdfStore::from_file_in_memory(&path).await.unwrap(),
    )
}

/// The by-copy Dictionary [`stock_file`], opened from its file.
async fn file_store() -> (tempfile::TempDir, VortexRdfStore) {
    let (dir, path) = stock_file(LayoutStrategy::Dictionary, IndexConfig::Copy).await;
    (dir, VortexRdfStore::from_file(&path).await.unwrap())
}

/// The by-copy Dictionary [`stock_file`] three ways, each beside its name, for
/// a case that runs over all of them: the two in memory ([`memory_stores`])
/// and read off its file. Keep each `TempDir` alive while its store is used.
async fn served_stores() -> Vec<(&'static str, Option<tempfile::TempDir>, VortexRdfStore)> {
    let mut stores = memory_stores().await;
    let (file_dir, file) = file_store().await;
    stores.push(("on file", Some(file_dir), file));
    stores
}

/// The by-copy Dictionary [`stock_file`] in memory two ways, each beside its
/// name: built there (its code columns resident, so a served read gathers
/// the base at the view's ids) and read from its file (its code columns
/// encoded, so a served read takes the index's own columns). Keep each
/// `TempDir` alive while its store is used.
async fn memory_stores() -> Vec<(&'static str, Option<tempfile::TempDir>, VortexRdfStore)> {
    let built = built_store(
        modular_quads(20_000, 7, 11),
        LayoutStrategy::Dictionary,
        vec![IndexType::SecondaryByCopy],
    )
    .await;
    let (read_dir, read) = memory_store(LayoutStrategy::Dictionary).await;
    vec![
        ("built in memory", None, built),
        ("read into memory", Some(read_dir), read),
    ]
}

/// The by-reference Dictionary [`stock_file`] three ways, as
/// [`served_stores`] has the by-copy one: built in memory, read into memory
/// and read off its file. No plan serves their views: a whole match leaves
/// its run's ids pending. Keep each `TempDir` alive while its store is used.
async fn reference_stores() -> Vec<(&'static str, Option<tempfile::TempDir>, VortexRdfStore)> {
    let built = built_store(
        modular_quads(20_000, 7, 11),
        LayoutStrategy::Dictionary,
        vec![IndexType::SecondaryByReference],
    )
    .await;
    let (read_dir, read) = stock_file(LayoutStrategy::Dictionary, IndexConfig::Reference).await;
    let read = VortexRdfStore::from_file_in_memory(&read).await.unwrap();
    let (file_dir, file) = stock_file(LayoutStrategy::Dictionary, IndexConfig::Reference).await;
    let file = VortexRdfStore::from_file(&file).await.unwrap();
    vec![
        ("built in memory", None, built),
        ("read into memory", Some(read_dir), read),
        ("on file", Some(file_dir), file),
    ]
}

/// A quad's terms as the store spells them, `(s, p, o, g)`: their N-Triples
/// forms, the default graph as the empty string.
fn spellings(quad: &Quad) -> [String; 4] {
    let crate::store::RawQuad { s, p, o, g } = crate::store::RawQuad::from_quad(quad);
    [s, p, o, g]
}

/// `modular_quads(rows, 7, 11)` with every third quad in the named graph
/// `g1`: the default graph's rows of a predicate are scattered over its run
/// in (p, o, s, g) order, so a bound default graph is a residual term.
fn graphed_quads(rows: usize) -> Vec<Quad> {
    modular_quads(rows, 7, 11)
        .into_iter()
        .enumerate()
        .map(|(i, mut quad)| {
            if i % 3 == 0 {
                quad.graph_name = iri_graph("g1");
            }
            quad
        })
        .collect()
}

/// `view` cut into `n` partitions, each served as the view is, gathered in
/// turn; beside how many partitions there are.
async fn partition_rows(view: &VortexRdfStore, n: usize) -> (usize, Vec<[TermCode; 4]>) {
    let parts = view
        .partitions(std::num::NonZeroUsize::new(n).unwrap())
        .await
        .unwrap();
    let mut rows = Vec::new();
    for part in &parts {
        assert_eq!(
            served_component(part),
            served_component(view),
            "a partition is served as its view is"
        );
        rows.extend(row_list(part).await);
    }
    (parts.len(), rows)
}

/// The `?p2??` view of `store` and its rows in the index's order.
async fn p2_view(store: &VortexRdfStore) -> (VortexRdfStore, Vec<[TermCode; 4]>) {
    let p = matched_view(store, None, Some(&iri("p2")), None, None).await;
    let want = posg(base_ordered_codes(&p).await);
    (p, want)
}

/// The rows of a window, none when it is empty.
async fn window_rows(view: &VortexRdfStore) -> Vec<[TermCode; 4]> {
    if view.size().await.unwrap() == 0 {
        return vec![];
    }
    row_list(view).await
}

/// `rows[offset..offset + limit]`, clamped to `rows`.
fn slice_of<T: Clone>(rows: &[T], offset: usize, limit: usize) -> Vec<T> {
    let n = rows.len();
    rows[offset.min(n)..offset.saturating_add(limit).min(n)].to_vec()
}

/// The objects of `rows`, each once, ascending.
fn objects_of(rows: &[[TermCode; 4]]) -> Vec<TermCode> {
    let objects: std::collections::BTreeSet<TermCode> = rows.iter().map(|r| r[2]).collect();
    objects.into_iter().collect()
}

/// The copy's columns each read of a served view's codes took off it, in
/// order: those asked that the view's terms leave free.
fn served_codes_read(rec: &Recorder) -> Vec<Vec<&'static str>> {
    rec.picked(|e| match e {
        Event::ServedCodesRead(columns) => Some(columns.clone()),
        _ => None,
    })
}

/// How many served streams `rec` saw read off their plans.
fn served_streams(rec: &Recorder) -> usize {
    rec.count(&Event::ServedRunChunks)
}

/// The quads of `quads` in `index:posg`'s order over their N-Triples
/// spellings, (p, o, s, g): a served `?p??` view's order on a string layout.
fn posg_quads(quads: &[Quad]) -> Vec<[String; 4]> {
    let mut rows: Vec<[String; 4]> = quads.iter().map(spellings).collect();
    rows.sort_by(|a, b| (&a[1], &a[2], &a[0], &a[3]).cmp(&(&b[1], &b[2], &b[0], &b[3])));
    rows
}

/// The quads of `quads` in `index:posg`'s order over their codes, (p, o, s,
/// g), each term at its place in the dictionary's order: a served `?p??`
/// view's order on a Dictionary store.
fn posg_coded_quads(quads: &[Quad]) -> Vec<[String; 4]> {
    use crate::store::layouts::dictionary::order::cmp_terms;
    let mut rows: Vec<[String; 4]> = quads.iter().map(spellings).collect();
    rows.sort_by(|a, b| {
        [1, 2, 0, 3]
            .into_iter()
            .map(|column| cmp_terms(&a[column], &b[column]))
            .find(|order| order.is_ne())
            .unwrap_or(std::cmp::Ordering::Equal)
    });
    rows
}
