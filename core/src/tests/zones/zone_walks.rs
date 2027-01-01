//! A pending compare walked by a read that may stop short: a window, a
//! capped count, a keep's pass. Where every equality binds a code whose
//! column has a probe, each zone's matches are found on the columns'
//! encodings, so a zone without one costs about what counting it does, and
//! the walk goes one zone at a time and stops at the one holding its last
//! row. Anything else (string columns, rows listed by id) is compared, in
//! runs of zones that grow.

use std::ops::Range;

use super::component_runs::component_checks;
use super::*;
use crate::store::test_hooks::ForcedZones;

/// The rows of [`deep_quads`]: eight zones and a short one.
const ROWS: usize = 8 * ZONE_ROWS + 1_000;

/// The first row that may hold `p1`: in the sixth zone.
const DEEP: usize = 5 * ZONE_ROWS + 4_000;

/// The predicate, object and graph of row `i` of [`deep_quads`], by number.
fn deep_row(i: usize) -> [usize; 3] {
    let p = if i >= DEEP && i.is_multiple_of(97) {
        1
    } else {
        2 * (i % 2)
    };
    [p, i % 50, i % 20]
}

/// [`ROWS`] quads in row order, one per subject `s{i:06}`: the predicates
/// `p0` and `p2` in turn, and `p1` instead on every 97th row from [`DEEP`]
/// on; the objects `"o00"` to `"o49"` in turn; the graphs `g10` to `g29` in
/// turn, more of them in a zone than it records. Each zone's bounds span
/// every one of these terms, so each is left to compare for any of them.
fn deep_quads() -> Vec<Quad> {
    (0..ROWS)
        .map(|i| {
            let [p, o, g] = deep_row(i);
            make_quad(
                &format!("http://example.org/s{i:06}"),
                &format!("http://example.org/p{p}"),
                &format!("o{o:02}"),
                numbered_graph(10 + g),
            )
        })
        .collect()
}

/// A pattern over [`deep_quads`]: a predicate, an object and a graph, by
/// number.
type Pattern = [Option<usize>; 3];

/// The patterns walked, by name: one equality, two and three, whose first
/// match lies in the sixth zone or past it; two with a match in every zone;
/// and two whose every zone holds both terms and no row does.
const PATTERNS: [(&str, Pattern); 5] = [
    ("p1", [Some(1), None, None]),
    ("p1 o07", [Some(1), Some(7), None]),
    ("p1 o07 g17", [Some(1), Some(7), Some(7)]),
    ("o07 g17", [None, Some(7), Some(7)]),
    ("p0 o07", [Some(0), Some(7), None]),
];

/// The probe of `pattern`.
fn probe([p, o, g]: Pattern) -> Probe {
    Probe::new(
        None,
        p.map(|p| iri(&format!("p{p}"))),
        o.map(|o| plain_literal(&format!("o{o:02}"))),
        g.map(|g| numbered_graph(10 + g)),
    )
}

/// The rows of [`deep_quads`] that match `pattern`, in order.
fn matching(pattern: Pattern) -> Vec<usize> {
    let holds = |row: [usize; 3]| {
        (pattern.iter().zip(row)).all(|(want, is)| want.is_none_or(|want| want == is))
    };
    (0..ROWS).filter(|&i| holds(deep_row(i))).collect()
}

/// The rows of each of `zones`, in order.
fn rows_of(zones: Range<usize>) -> Vec<u64> {
    zones
        .map(|zone| ZONE_ROWS.min(ROWS - zone * ZONE_ROWS) as u64)
        .collect()
}

/// How many zones a walk from the first row reads to find `n` of `rows`:
/// those up to the `n`th's, or every zone where there are fewer.
fn zones_to(rows: &[usize], n: usize) -> usize {
    rows.get(n - 1)
        .map_or(ROWS.div_ceil(ZONE_ROWS), |last| last / ZONE_ROWS + 1)
}

/// The in-memory stores of `quads` under `layout` without an index, built
/// and loaded from its file. Keep the `TempDir` alive while they are used.
async fn stores_of(
    quads: Vec<Quad>,
    layout: LayoutStrategy,
) -> (tempfile::TempDir, [(&'static str, VortexRdfStore); 2]) {
    let built = built_store(quads.clone(), layout, vec![]).await;
    let (dir, path) = write_store_file(quads, layout, vec![]).await;
    let loaded = VortexRdfStore::from_file_in_memory(&path).await.unwrap();
    (dir, [("built", built), ("loaded", loaded)])
}

/// The rows of each zone `rec` saw searched on its columns' encodings, in
/// order.
fn searched_rows(rec: &Recorder) -> Vec<u64> {
    rec.picked(|e| match e {
        Event::ZoneSearched(rows) => Some(*rows),
        _ => None,
    })
}

/// The row numbers of `view`, whose subjects are `store`'s `s{i:06}`.
async fn row_numbers(view: &VortexRdfStore) -> Vec<usize> {
    let quads = view.quads_vec().await.unwrap();
    quads
        .iter()
        .map(|quad| {
            let subject = quad.subject.to_string();
            let number = subject.trim_start_matches("<http://example.org/s");
            number.trim_end_matches('>').parse().unwrap()
        })
        .collect()
}

/// A window from the first match searches the zones one at a time, as far
/// as the one holding its last row, and compares and counts none; one that
/// never fills searches every zone.
#[tokio::test]
async fn a_window_searches_the_zones_up_to_its_last_row() {
    let (_dir, stores) = stores_of(deep_quads(), LayoutStrategy::Dictionary).await;
    for (name, pattern) in PATTERNS {
        let rows = matching(pattern);
        for (label, store) in &stores {
            for limit in [1, 10, 200] {
                let tag = format!("{label}: {limit} rows of {name}");
                let window = probe(pattern).window(0, Some(limit));
                let read = || async { row_numbers(&store.run_probe(&window).await.unwrap()).await };
                let (got, rec) = zones_agree(&tag, read).await;
                assert_eq!(got, rows[..limit.min(rows.len())], "{tag}");
                let zones = rows_of(0..zones_to(&rows, limit));
                assert_eq!(searched_rows(&rec), zones, "{tag}: the zones searched");
                assert_eq!(compared_rows(&rec), zones, "{tag}: no other compared");
                let counted =
                    |e: &Event| matches!(e, Event::ZoneCounted(_) | Event::ZoneRecorded(_));
                assert_eq!(rec.count_where(counted), 0, "{tag}: none counted");
            }
        }
    }
}

/// A window past the first match skips the zones whose matches all lie
/// before it by their counts, where one equality is left to count, and
/// searches from the one holding its first row; with two it searches every
/// zone from the first.
#[tokio::test]
async fn a_window_with_an_offset_searches_from_its_first_row() {
    let (_dir, stores) = stores_of(deep_quads(), LayoutStrategy::Dictionary).await;
    for (name, pattern) in PATTERNS.into_iter().take(2) {
        let rows = matching(pattern);
        let (offset, limit) = (rows.len() / 2, rows.len() / 4);
        for (label, store) in &stores {
            let tag = format!("{label}: {name} {offset}..+{limit}");
            let window = probe(pattern).window(offset, Some(limit));
            let read = || async { row_numbers(&store.run_probe(&window).await.unwrap()).await };
            let (got, rec) = zones_agree(&tag, read).await;
            assert_eq!(got, rows[offset..offset + limit], "{tag}");
            let one_equality = pattern.iter().flatten().count() == 1;
            let from = if one_equality {
                rows[offset] / ZONE_ROWS
            } else {
                0
            };
            let zones = rows_of(from..zones_to(&rows, offset + limit));
            assert_eq!(searched_rows(&rec), zones, "{tag}: the zones searched");
            let counted = rec.count_where(|e| matches!(e, Event::ZoneCounted(_)));
            // The zone holding the window's first row is counted as well.
            let want = if one_equality { from + 1 } else { 0 };
            assert_eq!(counted, want, "{tag}: the zones counted");
        }
    }
}

/// A capped count and a kept window walk as a window does: a count of rows
/// two equalities admit, which no record or encoding counts, and a window of
/// the rows a keep tests, search one zone at a time as far as they need.
#[tokio::test]
async fn capped_counts_and_kept_windows_search_as_far_as_they_need() {
    let (_dir, stores) = stores_of(deep_quads(), LayoutStrategy::Dictionary).await;
    for (label, store) in &stores {
        for (name, pattern) in &PATTERNS[1..] {
            let rows = matching(*pattern);
            let tag = format!("{label}: a row of {name}");
            let one = probe(*pattern).window(0, Some(1));
            let count = || async { store.count_probe(&one).await.unwrap() };
            let (count, rec) = zones_agree(&tag, count).await;
            assert_eq!(count, rows.len().min(1), "{tag}");
            let zones = rows_of(0..zones_to(&rows, 1));
            assert_eq!(searched_rows(&rec), zones, "{tag}: the zones searched");
        }

        // `p1`'s rows kept to the objects of every other row's.
        let objects = (row_list(store).await.into_iter().step_by(2)).map(|row| row[2]);
        let keep = Keep::set(objects.take(25));
        let rows: Vec<usize> = (matching(PATTERNS[0].1).into_iter())
            .filter(|i| i.is_multiple_of(2))
            .collect();
        let kept = (probe(PATTERNS[0].1).keep(QuadColumn::O, keep)).window(0, Some(10));
        let tag = format!("{label}: ten kept rows");
        let read = || async { row_numbers(&store.run_probe(&kept).await.unwrap()).await };
        let (got, rec) = zones_agree(&tag, read).await;
        assert_eq!(got, rows[..10], "{tag}");
        let zones = zones_to(&rows, 10);
        assert_eq!(
            searched_rows(&rec),
            rows_of(0..zones),
            "{tag}: the zones searched"
        );
        let passed: Vec<usize> = rec.picked(|e| match e {
            Event::KeepPassPart(rows) => Some(*rows),
            _ => None,
        });
        let in_zones = matching(PATTERNS[0].1)
            .into_iter()
            .filter(|i| i / ZONE_ROWS < zones);
        assert_eq!(passed, [in_zones.count()], "{tag}: the matches tested");
    }
}

/// A column whose dictionary holds more values than a zone has rows is
/// searched as any other: for one equality and for two, with matches and
/// without, up to the zone of the last row.
#[tokio::test]
async fn a_walk_searches_a_column_with_a_large_dictionary() {
    use vortex_array::arrays::Struct;
    use vortex_array::arrays::struct_::StructArrayExt as _;

    // The first zone holds few objects, far apart, as the writer looks at a
    // column's first rows to choose a dictionary; the rows after it hold ten
    // thousand, in no order.
    let object = |i: usize| match i < ZONE_ROWS {
        true => i % 50 * 200,
        false => i * 7 % 10_000,
    };
    let quads = (0..ROWS)
        .map(|i| {
            make_quad(
                &format!("http://example.org/s{i:06}"),
                &format!("http://example.org/p{}", deep_row(i)[0]),
                &format!("o{:04}", object(i)),
                GraphName::DefaultGraph,
            )
        })
        .collect();
    let (_dir, stores) = stores_of(quads, LayoutStrategy::Dictionary).await;
    let table = stores[1].1.to_serializable_parts().await.unwrap().array;
    let table = table.try_downcast::<Struct>().unwrap();
    let objects = table.unmasked_field_by_name("o").unwrap();
    assert_eq!(objects.encoding_id().as_str(), "vortex.dict", "loaded");
    let values = objects.children()[1].len();
    assert!(values > ZONE_ROWS, "the dictionary holds {values} values");

    // Object 5,001 is on six rows, all of them `p2`'s; 5,056 is on `p1`'s
    // first row.
    for (p, o) in [
        (None, 5_001),
        (Some(2), 5_001),
        (Some(0), 5_001),
        (Some(1), 5_056),
    ] {
        let rows: Vec<usize> = (0..ROWS)
            .filter(|&i| object(i) == o && p.is_none_or(|p| deep_row(i)[0] == p))
            .collect();
        let pattern = Probe::new(
            None,
            p.map(|p| iri(&format!("p{p}"))),
            Some(plain_literal(&format!("o{o:04}"))),
            None,
        );
        for (label, store) in &stores {
            for limit in [1, 10] {
                let tag = format!("{label}: {limit} rows of {p:?} {o}");
                let window = pattern.clone().window(0, Some(limit));
                let read = || async { row_numbers(&store.run_probe(&window).await.unwrap()).await };
                let (got, rec) = zones_agree(&tag, read).await;
                assert_eq!(got, rows[..limit.min(rows.len())], "{tag}");
                let zones = rows_of(0..zones_to(&rows, limit));
                assert_eq!(searched_rows(&rec), zones, "{tag}: the zones searched");
            }
        }
    }
}

/// The rows of a part of [`patchy_quads`]: half a zone.
const PART: usize = ZONE_ROWS / 2;

/// The term of row `i` in a column of [`patchy_quads`], by number, `shape`
/// being how the row's part of the column holds term 1: in no row, though
/// between the terms it does hold; in every 97th row; in every third; in
/// every row; or in none, all of them below it.
fn patchy_term(shape: usize, i: usize) -> usize {
    match shape {
        0 => 2 * (i % 2),
        1 if i.is_multiple_of(97) => 1,
        1 => 2 * (i % 2),
        2 => i % 3,
        3 => 1,
        _ => 0,
    }
}

/// The predicate, object and graph of row `i` of [`patchy_quads`], by
/// number: over the 25 parts every two columns meet in every pair of shapes,
/// so zones settle each column's term, rule it out or leave it open in every
/// mix.
fn patchy_row(i: usize) -> [usize; 3] {
    let (a, b) = (i / PART % 5, i / PART / 5);
    [a, b, (a + b) % 5].map(|shape| patchy_term(shape, i))
}

/// 25 parts of [`PART`] quads in row order, one per subject `s{i:06}`, of
/// the predicates, objects and graphs [`patchy_row`] gives.
fn patchy_quads() -> Vec<Quad> {
    (0..25 * PART)
        .map(|i| {
            let [p, o, g] = patchy_row(i);
            make_quad(
                &format!("http://example.org/s{i:06}"),
                &format!("http://example.org/p{p}"),
                &format!("o{o:02}"),
                numbered_graph(10 + g),
            )
        })
        .collect()
}

/// Every window, capped count and kept window of one, two and three
/// equalities over the base answers as the rows do, whatever the zones they
/// walk hold.
#[tokio::test]
async fn walks_answer_as_the_rows_do() {
    walks_answer(IndexConfig::NoIndex).await;
}

/// The same of a store whose index serves the predicate's or the object's
/// run, by copy.
#[tokio::test]
async fn walks_of_a_copy_index_answer_as_the_rows_do() {
    walks_answer(IndexConfig::Copy).await;
}

/// The same by reference.
#[tokio::test]
async fn walks_of_a_reference_index_answer_as_the_rows_do() {
    walks_answer(IndexConfig::Reference).await;
}

/// Checks the walks over [`patchy_quads`] with `index` against their rows,
/// on a store built in memory, loaded from its file and adopted from its
/// bytes, which each hold their columns in encodings of their own.
async fn walks_answer(index: IndexConfig) {
    let _zones = ForcedZones::set(true);
    let (layout, index) = (LayoutStrategy::Dictionary, index.types());
    let (_dir, path) = write_store_file(patchy_quads(), layout, index.clone()).await;
    let stores = [
        ("built", built_store(patchy_quads(), layout, index).await),
        ("loaded", Open::Loaded.open(&path).await.unwrap()),
        ("adopted", Open::BytesOwned.open(&path).await.unwrap()),
    ];
    for (label, store) in &stores {
        let all = row_list(store).await;
        let mut searched = 0;
        for bound in 1..8 {
            let pattern: Pattern = std::array::from_fn(|c| (bound >> c & 1 == 1).then_some(1));
            let tag = format!("{label}: {pattern:?}");
            let holds = |row: [usize; 3]| {
                (pattern.iter().zip(row)).all(|(want, is)| want.is_none_or(|want| want == is))
            };
            let want: Vec<_> = (all.iter().enumerate())
                .filter(|&(i, _)| holds(patchy_row(i)))
                .map(|(_, row)| *row)
                .collect();
            // In the order the view reads them: an index's, where it serves.
            let whole = row_list(&store.run_probe(&probe(pattern)).await.unwrap()).await;
            let mut sorted = whole.clone();
            sorted.sort_unstable();
            assert_eq!(sorted, want, "{tag}: every row");

            // A keep on the first column the pattern leaves open: of two of
            // its three terms, or of every other subject.
            let c = (0..3).find(|&c| pattern[c].is_none()).unwrap_or(3);
            let open = [QuadColumn::P, QuadColumn::O, QuadColumn::G, QuadColumn::S][c];
            let admits = |i: usize| match c {
                3 => i.is_multiple_of(2),
                c => patchy_row(i)[c] < 2,
            };
            let codes = (all.iter().enumerate()).filter(|&(i, _)| admits(i));
            let keep = Keep::set(codes.map(|(_, row)| row[open.index()]));
            let kept = brute_keep(&whole, open, &keep);

            for (rows, keep) in [(&whole, None), (&kept, Some((open, keep)))] {
                let n = rows.len();
                for offset in [0, n / 2, n.saturating_sub(3), n] {
                    for limit in [1, 10, n + 1] {
                        let tag = format!("{tag}, kept {}: {offset}..+{limit}", keep.is_some());
                        let mut window = probe(pattern).window(offset, Some(limit));
                        if let Some((column, keep)) = &keep {
                            window = window.keep(*column, keep.clone());
                        }
                        let rec = Recorder::start();
                        let got = row_list(&store.run_probe(&window).await.unwrap()).await;
                        searched += searched_rows(&rec).len();
                        let from = offset.min(n);
                        let to = (offset + limit).min(n);
                        assert!(got == rows[from..to], "{tag}: {} rows", got.len());
                        let count = store.count_probe(&window).await.unwrap();
                        assert_eq!(count, to - from, "{tag}: counted");
                    }
                }
            }
        }
        assert!(searched > 0, "{label}: some zones were searched");
    }
}

/// Inside an index's run, a window of one graph's rows searches the
/// component's graph column one zone at a time too: every other row of the
/// base is in `p0`'s run, in the rows' order, with more graphs in a zone
/// than it records, and graph 17 on every 48th row from the third zone on.
#[tokio::test]
async fn a_window_of_an_index_run_searches_the_zones_up_to_its_last_row() {
    let quads: Vec<Quad> = (0..ROWS)
        .map(|i| {
            // 19 graphs in turn, `g10` to `g29` without `g17`.
            let other = 10 + i % 19;
            let g = match i >= DEEP && i.is_multiple_of(96) {
                true => 17,
                false => other + usize::from(other >= 17),
            };
            make_quad(
                &format!("http://example.org/s{i:06}"),
                &format!("http://example.org/p{}", 2 * (i % 2)),
                &format!("o{:02}", 50 * i / ROWS),
                numbered_graph(g),
            )
        })
        .collect();
    let bound = Probe::new(None, Some(iri("p0")), None, Some(numbered_graph(17)));
    let rows: Vec<usize> = (DEEP..ROWS).filter(|i| i.is_multiple_of(96)).collect();
    for index in [IndexConfig::Copy, IndexConfig::Reference] {
        let label = index.name();
        let store = built_store(quads.clone(), LayoutStrategy::Dictionary, index.types()).await;
        let window = bound.clone().window(0, Some(10));
        let read = || async { row_numbers(&store.run_probe(&window).await.unwrap()).await };
        let (got, rec) = zones_agree(label, read).await;
        assert_eq!(got, rows[..10], "{label}");
        let zones = [ZONE_ROWS as u64; 3];
        assert_eq!(searched_rows(&rec), zones, "{label}: the zones searched");
        assert_eq!(component_checks(&rec), zones, "{label}: no other compared");
    }
}

/// Where a zone can't be searched, a walk compares runs of zones that grow:
/// over string columns, which bind no code, and over rows listed by id. A
/// zone's rows first, then four times as many.
#[tokio::test]
async fn a_walk_that_cannot_search_compares_runs_that_grow() {
    for layout in [LayoutStrategy::Default, LayoutStrategy::TypedObject] {
        let (_dir, stores) = stores_of(deep_quads(), layout).await;
        let rows = matching(PATTERNS[0].1);
        for (label, store) in &stores {
            let tag = format!("{layout:?}, {label}");
            let window = probe(PATTERNS[0].1).window(0, Some(10));
            let read = || async { row_numbers(&store.run_probe(&window).await.unwrap()).await };
            let (got, rec) = zones_agree(&tag, read).await;
            assert_eq!(got, rows[..10], "{tag}");
            let zone = ZONE_ROWS as u64;
            let runs = [zone, 4 * zone, ROWS as u64 - 5 * zone];
            assert_eq!(compared_rows(&rec), runs, "{tag}: the runs compared");
            assert_eq!(searched_rows(&rec), [0u64; 0], "{tag}: none searched");
        }
    }

    let (_dir, stores) = stores_of(deep_quads(), LayoutStrategy::Dictionary).await;
    let listed = matching([Some(2), None, None]);
    let rows = matching([Some(2), Some(7), None]);
    for (label, store) in &stores {
        let view = matched_view(store, None, Some(&iri("p2")), None, None).await;
        assert_eq!(view.size().await.unwrap(), listed.len(), "{label}");
        // More rows than match: the walk goes to the end.
        let window = probe([None, Some(7), None]).window(0, Some(rows.len() + 1));
        let read = || async { row_numbers(&view.run_probe(&window).await.unwrap()).await };
        let (got, rec) = zones_agree(label, read).await;
        assert_eq!(got, rows, "{label}");
        // Two zones list a zone's rows of `p2` between them.
        let first = listed.partition_point(|&i| i < 2 * ZONE_ROWS);
        let runs = [first as u64, (listed.len() - first) as u64];
        assert_eq!(compared_rows(&rec), runs, "{label}: the runs compared");
        assert_eq!(searched_rows(&rec), [0u64; 0], "{label}: none searched");
    }
}
