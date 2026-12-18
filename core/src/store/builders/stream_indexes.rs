//! The index side of the out-of-core build: each requested family's
//! `(term ranks, row id)` entries spilled as the quad merge assigns row ids,
//! then streamed off their own merger as native components after the quad
//! chunks, a child chunk's ranks spelled as the layout's terms (dictionary
//! codes, or the terms' strings) all at once as it is built. A family's
//! merger opens at its child's first pull, so its runs are read only while
//! that child is written. The entries hold their ranks at the build's width
//! ([`EntryRank`]): `u32`s while every rank fits one.

use super::BuildSizes;
use super::runs::{
    CopyEntry, EntryRank, EntryRunReader, EntryRuns, EntrySpiller, IndexEntry, QuadRuns, Rank,
    RankWidth, RefEntry, RunMerger,
};
use super::spill::TempRunsGuard;
use crate::error::{Result, VortexRdfError};
use crate::io::container::sources::NativeComponentSource;
use crate::store::indexes::components::{ChildStream, ComponentIdentity, TermColumn};
use crate::store::indexes::copy::CopyFamily;
use crate::store::indexes::copy::out_of_core::{CopyKey, copy_child_chunk};
use crate::store::indexes::reference::RefFamily;
use crate::store::indexes::reference::out_of_core::ref_child_chunk;
use crate::store::indexes::{IndexType, next_row_id};
use crate::store::schema::RowId;

use std::path::Path;
use std::sync::{Arc, Mutex};

use vortex_array::ArrayRef;
use vortex_array::dtype::DType;
use vortex_array::stream::{ArrayStreamAdapter, ArrayStreamExt, SendableArrayStream};
use vortex_error::VortexResult;

/// One of each child of a family.
type Pair<T> = (T, T);

/// The merger of one family's spilled entries.
type EntryMerger<E> = RunMerger<EntryRunReader<E>>;

/// The spillers of a build's requested index families, fed one quad of ranks
/// at a time as the merge assigns row ids, their entries' ranks held as `R`.
struct IndexSpillers<R: EntryRank> {
    /// `SecondaryByReference`: (objects, predicates).
    refs: Option<Pair<EntrySpiller<RefEntry<R>>>>,
    /// `SecondaryByCopy`: (POSG keys, OSPG keys).
    copies: Option<Pair<EntrySpiller<CopyEntry<R>>>>,
}

/// The runs [`IndexSpillers`] finish into, each family's to stream its
/// entries in global sort order once merged.
struct IndexRuns<R: EntryRank> {
    refs: Option<Pair<EntryRuns<RefEntry<R>>>>,
    copies: Option<Pair<EntryRuns<CopyEntry<R>>>>,
}

/// Both spillers of a family named `names`, runs of `capacity` entries.
fn spiller_pair<E: IndexEntry>(
    dir: &Path,
    names: Pair<&'static str>,
    capacity: usize,
) -> Result<Pair<EntrySpiller<E>>> {
    Ok((
        EntrySpiller::new(dir, names.0, capacity)?,
        EntrySpiller::new(dir, names.1, capacity)?,
    ))
}

impl<R: EntryRank> IndexSpillers<R> {
    /// Spillers for the families `indexes` need, their runs under `dir` in
    /// windows of `capacity` entries.
    fn new(indexes: &[IndexType], dir: &Path, capacity: usize) -> Result<Self> {
        Ok(Self {
            refs: indexes
                .contains(&IndexType::SecondaryByReference)
                .then(|| spiller_pair(dir, ("idx_o", "idx_p"), capacity))
                .transpose()?,
            copies: indexes
                .contains(&IndexType::SecondaryByCopy)
                .then(|| spiller_pair(dir, ("idx_posg", "idx_ospg"), capacity))
                .transpose()?,
        })
    }

    /// Push the quad of ranks `[s, p, o, g]` at row `rid`: the ranks each
    /// requested family keys on, in its key order, held as `R` (a rank past
    /// it refused).
    fn push(&mut self, ranks: [Rank; 4], rid: RowId) -> Result<()> {
        let [s, p, o, g] = ranks;
        let ranks = [R::narrow(s)?, R::narrow(p)?, R::narrow(o)?, R::narrow(g)?];
        if let Some((o, p)) = self.refs.as_mut() {
            o.push((ranks[2], rid, ranks[3]))?;
            p.push((ranks[1], rid, ranks[3]))?;
        }
        if let Some((posg, ospg)) = self.copies.as_mut() {
            posg.push((CopyKey::new(CopyFamily::Posg, ranks).0, rid))?;
            ospg.push((CopyKey::new(CopyFamily::Ospg, ranks).0, rid))?;
        }
        Ok(())
    }

    /// Every family's runs, those past `fan_in` pre-merged.
    fn finish(self, fan_in: usize) -> Result<IndexRuns<R>> {
        Ok(IndexRuns {
            refs: self
                .refs
                .map(|pair| finish_pair(pair, fan_in))
                .transpose()?,
            copies: self
                .copies
                .map(|pair| finish_pair(pair, fan_in))
                .transpose()?,
        })
    }
}

/// Both spillers of a family finished into their runs.
fn finish_pair<E: IndexEntry>(
    pair: Pair<EntrySpiller<E>>,
    fan_in: usize,
) -> Result<Pair<EntryRuns<E>>> {
    Ok((pair.0.finish(fan_in)?, pair.1.finish(fan_in)?))
}

/// A family's entry runs, merged from its child's first pull on: the store
/// writer writes the components one at a time after the quad table, so a
/// family's runs are read only while its own child is written, never beside
/// another merge.
struct LazyMerger<E: IndexEntry> {
    /// The runs, until the first pull opens their merge.
    runs: Option<EntryRuns<E>>,
    merger: Option<EntryMerger<E>>,
}

impl<E: IndexEntry> LazyMerger<E> {
    fn new(runs: EntryRuns<E>) -> Self {
        Self {
            runs: Some(runs),
            merger: None,
        }
    }

    /// Up to `n` more entries in global order (fewer at the end), the merge
    /// opened at the first call.
    fn next_batch(&mut self, n: usize) -> Result<Vec<E>> {
        if let Some(runs) = self.runs.take() {
            self.merger = Some(runs.merger()?);
        }
        match self.merger.as_mut() {
            Some(merger) => merger.next_batch(n),
            None => Ok(Vec::new()),
        }
    }
}

/// The indexed pipeline's first pass and its index children: run a merge of
/// `runs` to the end while the spillers of the families `indexes` requests
/// take each quad's ranks, then stream each family's child off its merger
/// ([`merger_components`]), each chunk's ranks spelled as `V` by one call of
/// `spell`, one `V` a rank in order (a dictionary code, or the term's
/// string). The merge yields each distinct quad once, so its row ids number
/// the deduplicated rows. `sizes` gives the run capacity, the fan-in and the
/// child chunk size, `width` the bytes the entries hold each rank in (in
/// memory as in their runs); `runs` stays readable for the quad chunks' own
/// merge.
pub(super) fn merge_feeding_indexes<V>(
    runs: &QuadRuns,
    guard: &Arc<TempRunsGuard>,
    sizes: BuildSizes,
    width: RankWidth,
    indexes: &[IndexType],
    spell: impl Fn(&[Rank]) -> Result<Vec<V>> + Clone + Send + 'static,
) -> Result<Vec<ChildStream>>
where
    V: TermColumn + Send + 'static,
{
    match width {
        RankWidth::Four => merge_feeding::<u32, V>(runs, guard, sizes, indexes, spell),
        RankWidth::Eight => merge_feeding::<u64, V>(runs, guard, sizes, indexes, spell),
    }
}

/// [`merge_feeding_indexes`] with the entries' ranks held as `R`.
fn merge_feeding<R: EntryRank, V>(
    runs: &QuadRuns,
    guard: &Arc<TempRunsGuard>,
    sizes: BuildSizes,
    indexes: &[IndexType],
    spell: impl Fn(&[Rank]) -> Result<Vec<V>> + Clone + Send + 'static,
) -> Result<Vec<ChildStream>>
where
    V: TermColumn + Send + 'static,
{
    let mut merger = runs.merger()?;
    let mut spillers = IndexSpillers::<R>::new(indexes, guard.path(), sizes.run_rows)?;
    // Rows are numbered as the merge emits them, so the count is unknown up
    // front: each id is a checked increment, refusing the store at the first
    // row past the last row id rather than wrapping.
    let mut rows: u64 = 0;
    while let Some(ranks) = merger.next()? {
        spillers.push(ranks, next_row_id(&mut rows)?)?;
    }
    // Closed before the entry runs pre-merge: no two merges read at once.
    drop(merger);
    log::debug!(
        "[SortedStreamBuilder] Merged {} quads; index entry runs written",
        rows
    );
    merger_components(
        spillers.finish(sizes.fan_in)?,
        sizes.chunk_rows,
        guard,
        spell,
    )
}

/// `spelled`, the spelling of `ranks` ranks, checked to hold one term a
/// rank: the chunks pair terms with their rows by position, so a spelling
/// of another length would shift or drop rows. It fails the build with a
/// `Serialization` error instead.
pub(super) fn one_a_rank<V>(spelled: Vec<V>, ranks: usize) -> Result<Vec<V>> {
    if spelled.len() == ranks {
        Ok(spelled)
    } else {
        Err(VortexRdfError::Serialization(format!(
            "spelled {} terms for {ranks} ranks",
            spelled.len()
        )))
    }
}

/// Each family's child as a [`ChildStream`] whose source streams its chunks
/// off its runs' merger ([`LazyMerger`]) in windows of `chunk_size` entries,
/// never materialized and not in lockstep with the quad stream; `spell`
/// spells each window's ranks as `V` at once. Each child's empty chunk,
/// built by the same chunk builder over no entries, gives the child its
/// dtype. Every pull holds the run guard, so the run files outlive their
/// readers.
fn merger_components<R: EntryRank, V>(
    runs: IndexRuns<R>,
    chunk_size: usize,
    guard: &Arc<TempRunsGuard>,
    spell: impl Fn(&[Rank]) -> Result<Vec<V>> + Clone + Send + 'static,
) -> Result<Vec<ChildStream>>
where
    V: TermColumn + Send + 'static,
{
    let spell = move |ranks: &[Rank]| one_a_rank(spell(ranks)?, ranks.len());
    let mut families: Vec<(&'static ComponentIdentity, ArrayRef, PullFn)> = Vec::new();
    if let Some((posg, ospg)) = runs.copies {
        for (family, runs) in [(CopyFamily::Posg, posg), (CopyFamily::Ospg, ospg)] {
            let empty = copy_child_chunk::<V>(family, &[])?;
            let mut merger = LazyMerger::new(runs);
            let spell = spell.clone();
            let pull = pull_fn(guard, move |n| {
                chunk_of(merger.next_batch(n)?, |entries| {
                    copy_chunk(family, entries, &spell)
                })
            });
            families.push((family.identity(), empty, pull));
        }
    }
    if let Some((o, p)) = runs.refs {
        // Read here, on the building thread: the chunks are pulled later.
        let graphs = V::RECORDS_GRAPH && crate::store::indexes::reference::records_graphs();
        for (family, runs) in [(RefFamily::Object, o), (RefFamily::Predicate, p)] {
            let empty = ref_child_chunk::<V>(&[], graphs)?;
            let mut merger = LazyMerger::new(runs);
            let spell = spell.clone();
            let pull = pull_fn(guard, move |n| {
                chunk_of(merger.next_batch(n)?, |entries| {
                    ref_chunk(entries, graphs, &spell)
                })
            });
            families.push((family.identity(), empty, pull));
        }
    }
    Ok(families
        .into_iter()
        .map(|(identity, empty, pull)| ChildStream {
            identity,
            // The merger emits the family in its global sort order.
            source: Arc::new(PullComponentSource::new(empty, chunk_size, pull)),
        })
        .collect())
}

/// A by-copy family's child chunk of `entries`: their keys' ranks spelled
/// in one call, four terms an entry. The ranks go once they are spelled,
/// and the spelled terms once they are moved into the keys, so building
/// the chunk holds no more than spelling each key on its own would.
fn copy_chunk<R: EntryRank, V: TermColumn>(
    family: CopyFamily,
    entries: &[CopyEntry<R>],
    spell: &impl Fn(&[Rank]) -> Result<Vec<V>>,
) -> Result<ArrayRef> {
    let ranks: Vec<Rank> = entries
        .iter()
        .flat_map(|(key, _)| key.map(R::widen))
        .collect();
    let mut terms = spell(&ranks)?;
    drop(ranks);
    let keys: Vec<_> = entries
        .iter()
        .zip(terms.chunks_exact_mut(4))
        .map(|(&(_, rid), key)| {
            (
                CopyKey(std::array::from_fn(|i| std::mem::take(&mut key[i]))),
                rid,
            )
        })
        .collect();
    drop(terms);
    copy_child_chunk(family, &keys)
}

/// A by-reference family's child chunk of `entries`: their key ranks, then
/// their graphs' if the child records them, spelled in one call. The ranks
/// and the spelled terms go as in [`copy_chunk`].
fn ref_chunk<R: EntryRank, V: TermColumn>(
    entries: &[RefEntry<R>],
    graphs: bool,
    spell: &impl Fn(&[Rank]) -> Result<Vec<V>>,
) -> Result<ArrayRef> {
    let mut ranks: Vec<Rank> = entries.iter().map(|e| e.0.widen()).collect();
    if graphs {
        ranks.extend(entries.iter().map(|e| e.2.widen()));
    }
    let mut spelled = spell(&ranks)?;
    drop(ranks);
    let (keys, graph_terms) = spelled.split_at_mut(entries.len());
    let mut graph_terms = graph_terms.iter_mut();
    let rows: Vec<_> = keys
        .iter_mut()
        .zip(entries)
        .map(|(key, &(_, rid, _))| {
            let graph = graph_terms.next().map(std::mem::take).unwrap_or_default();
            (std::mem::take(key), rid, graph)
        })
        .collect();
    drop(spelled);
    ref_child_chunk(&rows, graphs)
}

/// `batch`, a window of a family's merged entries, as one child chunk;
/// `None` once the merger is exhausted and the window comes back empty.
fn chunk_of<T>(
    batch: Vec<T>,
    chunk: impl FnOnce(&[T]) -> Result<ArrayRef>,
) -> Result<Option<ArrayRef>> {
    if batch.is_empty() {
        return Ok(None);
    }
    chunk(&batch).map(Some)
}

/// `pull` as the writer's [`PullFn`], holding the run guard.
fn pull_fn(
    guard: &Arc<TempRunsGuard>,
    mut pull: impl FnMut(usize) -> Result<Option<ArrayRef>> + Send + 'static,
) -> PullFn {
    let guard = Arc::clone(guard);
    Box::new(move |n| {
        let _hold_runs = &guard;
        Ok(pull(n)?)
    })
}

/// A pull closure yielding one component chunk of at most the given rows per
/// call, `Ok(None)` once exhausted.
type PullFn = Box<dyn FnMut(usize) -> VortexResult<Option<ArrayRef>> + Send>;

/// A single-shot component source over a pull closure: each call reads the
/// next window off a spill-run merger's run files, so the component is never
/// materialized. `empty` is the child's empty chunk: its dtype is the
/// source's, and it is the one chunk a child whose first pull is exhausted
/// writes.
struct PullComponentSource {
    empty: ArrayRef,
    batch_rows: usize,
    pull: Mutex<Option<PullFn>>,
}

impl PullComponentSource {
    fn new(empty: ArrayRef, batch_rows: usize, pull: PullFn) -> Self {
        Self {
            empty,
            batch_rows,
            pull: Mutex::new(Some(pull)),
        }
    }
}

impl NativeComponentSource for PullComponentSource {
    fn dtype(&self) -> &DType {
        self.empty.dtype()
    }

    fn open(&self) -> VortexResult<SendableArrayStream> {
        let pull = self
            .pull
            .lock()
            .expect("pull source lock")
            .take()
            .ok_or_else(|| {
                vortex_error::vortex_err!("a pull-backed component source replays only once")
            })?;
        let batch_rows = self.batch_rows;
        // At least one chunk is emitted: the child strategy needs one,
        // possibly empty, to write a schema-complete component, so an empty
        // component contributes the empty chunk the source holds.
        let empty = Some(self.empty.clone());
        let stream =
            futures::stream::unfold((Some(pull), empty), move |(state, empty)| async move {
                let mut pull = state?;
                match pull(batch_rows) {
                    Ok(Some(chunk)) => Some((Ok(chunk), (Some(pull), None))),
                    Ok(None) => empty.map(|empty| (Ok(empty), (None, None))),
                    Err(e) => Some((Err(e), (None, None))),
                }
            });
        Ok(ArrayStreamExt::boxed(ArrayStreamAdapter::new(
            self.empty.dtype().clone(),
            stream,
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::VortexRdfError;
    use crate::store::schema::TermCode;
    use crate::tests::heap::peak_growth;

    /// The spillers of a width-four build hold four-byte ranks: a quad with
    /// a rank past `u32::MAX` is refused as it is pushed, never truncated.
    #[test]
    fn width_four_spillers_refuse_a_rank_past_u32() {
        let guard = TempRunsGuard::create(None, None).unwrap();
        let indexes = [IndexType::SecondaryByReference, IndexType::SecondaryByCopy];
        let mut spillers = IndexSpillers::<u32>::new(&indexes, guard.path(), 4).unwrap();
        spillers.push([0, 1, 2, 3], 0).unwrap();
        let pushed = spillers.push([0, 0, 1 << 32, 0], 1);
        assert!(
            matches!(pushed, Err(VortexRdfError::Serialization(_))),
            "{pushed:?}"
        );
    }

    /// A family's entry runs take the build's width: a reference record (a
    /// value rank, a graph rank and a row offset) is 12 bytes in a
    /// width-four build and 20 in a width-eight one, beside each run's
    /// 8-byte header.
    #[test]
    fn entry_runs_take_the_build_width() {
        for (width, record) in [(RankWidth::Four, 12), (RankWidth::Eight, 20)] {
            let guard = Arc::new(TempRunsGuard::create(None, None).unwrap());
            let quads: Arc<[[u32; 4]]> = (0..4u32).map(|i| [i; 4]).collect();
            let sizes = BuildSizes {
                chunk_rows: 2,
                run_rows: 2,
                ..BuildSizes::DEFAULT
            };
            let children = merge_feeding_indexes(
                &QuadRuns::Memory(quads),
                &guard,
                sizes,
                width,
                &[IndexType::SecondaryByReference],
                |ranks| Ok(ranks.iter().map(Rank::to_string).collect()),
            )
            .unwrap();
            assert_eq!(children.len(), 2);
            let run = std::fs::metadata(guard.path().join("idx_o_run_0.bin")).unwrap();
            assert_eq!(run.len(), 8 + 2 * record, "{width:?}");
        }
    }

    /// A spelling that hands back one term fewer than its ranks fails the
    /// child's chunk with a `Serialization` error, never shortens it: a
    /// by-copy child's four keys an entry, a by-reference child's keys.
    #[test]
    fn a_short_spelling_fails_the_chunk() {
        for index in [IndexType::SecondaryByCopy, IndexType::SecondaryByReference] {
            let guard = Arc::new(TempRunsGuard::create(None, None).unwrap());
            let quads: Arc<[[u32; 4]]> = (0..4u32).map(|i| [i, i + 1, i + 2, 0]).collect();
            let sizes = BuildSizes {
                chunk_rows: 2,
                run_rows: 2,
                ..BuildSizes::DEFAULT
            };
            let children = merge_feeding_indexes(
                &QuadRuns::Memory(quads),
                &guard,
                sizes,
                RankWidth::Four,
                &[index],
                |ranks| Ok(ranks.iter().skip(1).map(Rank::to_string).collect()),
            )
            .unwrap();
            for child in children {
                use futures::StreamExt;
                let stream = child.source.open().unwrap();
                let chunks = futures::executor::block_on(stream.collect::<Vec<_>>());
                assert!(
                    matches!(chunks.first(), Some(Err(e)) if e.to_string().contains("spelled")),
                    "{index:?}: {:?}",
                    chunks
                        .iter()
                        .map(|c| c.as_ref().map(|a| a.len()))
                        .collect::<Vec<_>>()
                );
            }
        }
    }

    /// 1,024 terms of 48 bytes, about an IRI's length, and a spelling of
    /// their ranks as the terms, or as codes, in one call.
    fn terms() -> Vec<String> {
        (0..1024)
            .map(|i| format!("http://example.org/terms/{i:0>23}"))
            .collect()
    }

    fn term(terms: &[String], rank: u32) -> String {
        terms[usize::try_from(rank).unwrap()].clone()
    }

    /// A by-copy chunk builds its child from its keys with nothing more
    /// beside them than main's pull held, which spelled each entry's key on
    /// its own: the ranks and the spelled terms the keys came out of are
    /// gone first. Terms and codes alike.
    #[test]
    fn a_copy_chunk_holds_only_its_keys_while_it_builds() {
        let terms = terms();
        let entries: Vec<CopyEntry<u32>> = (0..4096u32)
            .map(|i| {
                (
                    [i % 1024, (i * 7) % 1024, (i * 13) % 1024, 0],
                    RowId::from(i),
                )
            })
            .collect();
        let spell_terms = |ranks: &[Rank]| -> Result<Vec<String>> {
            Ok(ranks
                .iter()
                .map(|&r| term(&terms, u32::try_from(r).unwrap()))
                .collect())
        };
        let (_, at_once) =
            peak_growth(|| copy_chunk(CopyFamily::Posg, &entries, &spell_terms).unwrap());
        let (_, by_entry) = peak_growth(|| {
            let keys: Vec<_> = entries
                .iter()
                .map(|&(key, rid)| (CopyKey(key.map(|r| term(&terms, r))), rid))
                .collect();
            copy_child_chunk(CopyFamily::Posg, &keys).unwrap()
        });
        assert!(at_once <= by_entry, "terms: {at_once} > {by_entry}");

        let spell_codes = |ranks: &[Rank]| -> Result<Vec<TermCode>> { Ok(ranks.to_vec()) };
        let (_, at_once) =
            peak_growth(|| copy_chunk(CopyFamily::Ospg, &entries, &spell_codes).unwrap());
        let (_, by_entry) = peak_growth(|| {
            let keys: Vec<_> = entries
                .iter()
                .map(|&(key, rid)| (CopyKey(key.map(TermCode::from)), rid))
                .collect();
            copy_child_chunk(CopyFamily::Ospg, &keys).unwrap()
        });
        assert!(at_once <= by_entry, "codes: {at_once} > {by_entry}");
    }

    /// A by-reference chunk builds its child from its rows with nothing more
    /// beside them than main's pull held: the ranks the rows were spelled
    /// from are gone first. Terms, and codes with their graphs.
    #[test]
    fn a_reference_chunk_holds_only_its_rows_while_it_builds() {
        let terms = terms();
        let entries: Vec<RefEntry<u32>> = (0..4096u32)
            .map(|i| (i % 1024, RowId::from(i), (i * 7) % 1024))
            .collect();
        let spell_terms = |ranks: &[Rank]| -> Result<Vec<String>> {
            Ok(ranks
                .iter()
                .map(|&r| term(&terms, u32::try_from(r).unwrap()))
                .collect())
        };
        let (_, at_once) = peak_growth(|| ref_chunk(&entries, false, &spell_terms).unwrap());
        let (_, by_entry) = peak_growth(|| {
            let rows: Vec<_> = entries
                .iter()
                .map(|&(r, rid, _)| (term(&terms, r), rid, String::default()))
                .collect();
            ref_child_chunk(&rows, false).unwrap()
        });
        assert!(at_once <= by_entry, "terms: {at_once} > {by_entry}");

        let spell_codes = |ranks: &[Rank]| -> Result<Vec<TermCode>> { Ok(ranks.to_vec()) };
        let (_, at_once) = peak_growth(|| ref_chunk(&entries, true, &spell_codes).unwrap());
        let (_, by_entry) = peak_growth(|| {
            let rows: Vec<_> = entries
                .iter()
                .map(|&(r, rid, g)| (TermCode::from(r), rid, TermCode::from(g)))
                .collect();
            ref_child_chunk(&rows, true).unwrap()
        });
        assert!(at_once <= by_entry, "codes: {at_once} > {by_entry}");
    }

    /// A pull-backed source hands out its stream once; a second open is an
    /// error.
    #[test]
    fn pull_source_replays_once() {
        let empty = ref_child_chunk::<String>(&[], false).unwrap();
        let source = PullComponentSource::new(empty, 1, Box::new(|_| Ok(None)));
        assert!(source.open().is_ok());
        assert!(source.open().is_err());
    }
}
