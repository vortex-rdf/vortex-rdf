use super::*;
use crate::error::VortexRdfError;
use crate::store::builders::spill::make_run_dir;
use crate::store::schema::TermCode;
use crate::tests::heap::peak_growth;

/// A run directory as the quad runs of a build that spills leave it to the
/// entry runs: made.
fn run_dir() -> Arc<TempRunsGuard> {
    let guard = TempRunsGuard::new(None, None);
    make_run_dir(guard.path()).unwrap();
    Arc::new(guard)
}

/// The spillers of a width-four build hold four-byte ranks: a quad with
/// a rank past `u32::MAX` is refused as it is pushed, never truncated.
#[test]
fn width_four_spillers_refuse_a_rank_past_u32() {
    let dir = tempfile::tempdir().unwrap();
    let indexes = [IndexType::SecondaryByReference, IndexType::SecondaryByCopy];
    let mut spillers = IndexSpillers::<u32>::new(&indexes, dir.path(), 4).unwrap();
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
        let guard = run_dir();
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
        let guard = run_dir();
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
