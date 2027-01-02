//! Random reads of random quads, the planner's picks and the limits reads go
//! by random too.
//!
//! The suites with written cases aim each read at one side of one rule. The
//! scripts here aim at nothing: each matches a random pattern, narrows what
//! it finds by random keeps, patterns, windows and partitions, and reads the
//! views it made in any order, under picks and limits drawn at random.
//! Whatever those are:
//!
//! - a read holds the rows its pattern and keeps admit, each once;
//! - a window holds the rows at its place in the whole read of its probe or
//!   view, whatever was read before it, and a view reads as one made again
//!   by the same calls, nothing read on the way;
//! - a view's statistics, its order among them, hold for its rows.
//!
//! So the planner's prices and the limits decide what a read costs, never
//! what it answers. A failure names its script by number: to run that one
//! alone, narrow the numbers of its test to it; after a change of what the
//! planner decides or what a keep does, widen them for once.

use std::any::Any;
use std::collections::{BTreeMap, HashMap};
use std::num::NonZeroUsize;
use std::ops::Range;

use super::*;
use crate::store::test_hooks::{
    ForcedChunkRows, ForcedGapRows, ForcedKeepsBound, ForcedLocationGivesUp, ForcedPointCap,
    ForcedPointReadsDecline, ForcedRowsPerSearchedCode, ForcedWaitingLookupMin, ForcedZones,
    RandomPicks,
};
use crate::{CodePattern, Keep, Probe, QuadColumn, SortOrder, ViewStatistics};

/// A row's codes, `(s, p, o, g)`.
type CodeRow = [TermCode; 4];

/// The codes a pattern binds each slot to, `None` for a free one.
type Slots = [Option<TermCode>; 4];

/// A window: its first row and its most rows, `usize::MAX` for every one.
type Window = (usize, usize);

/// Numbers that look random and are the same for a seed.
struct Rng(u64);

impl Rng {
    fn of(seed: u64) -> Self {
        let mut rng = Self(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15));
        rng.next();
        rng
    }

    fn next(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        self.0 >> 33
    }

    /// A number below `n`, 0 for no number.
    fn below(&mut self, n: usize) -> usize {
        (self.next() % n.max(1) as u64) as usize
    }

    fn one_in(&mut self, n: usize) -> bool {
        self.below(n) == 0
    }

    /// A size from 1 to `most`, a small one as likely as a large one: every
    /// power of two up to `most` is as likely to bound it.
    fn size(&mut self, most: usize) -> usize {
        let most = most.max(1);
        let bound = 1 << self.below(most.ilog2() as usize + 2);
        (1 + self.below(bound)).min(most)
    }

    fn pick<T: Copy>(&mut self, from: &[T]) -> T {
        from[self.below(from.len())]
    }
}

/// Quads none of which comes twice: 1,200 subjects with up to eight each,
/// most of `big` with one of six objects, many of `wide` with one of 600, some
/// of `mid` and `rare`, and one subject that `lists` 1,500 objects, each in a
/// graph of `graphs`, one listed twice as likely as one listed once.
fn random_quads(rng: &mut Rng, graphs: &[usize]) -> Vec<Quad> {
    let mut quads = BTreeMap::new();
    let mut add = |rng: &mut Rng, subject: &str, predicate: &str, object: String| {
        let graph = numbered_graph(rng.pick(graphs));
        let [s, p] = [subject, predicate].map(|name| format!("http://example.org/{name}"));
        let quad = make_quad(&s, &p, &object, graph);
        quads.insert(quad.to_string(), quad);
    };
    for i in 0..1_200 {
        let subject = format!("s{i:04}");
        for _ in 0..8 {
            let (predicate, object) = match rng.below(10) {
                0..5 => ("big", format!("v{}", rng.below(6))),
                5..8 => ("wide", format!("x{:03}", rng.below(600))),
                8 => ("mid", format!("v{}", rng.below(40))),
                _ => ("rare", format!("x{:03}", rng.below(3))),
            };
            add(rng, &subject, predicate, object);
        }
    }
    for k in 0..1_500 {
        add(rng, "s0600b", "lists", format!("x{k:04}"));
    }
    quads.into_values().collect()
}

/// Random quads, and the stores that hold them.
struct Stock {
    /// Each store beside what it is called, as [`stock`] makes them.
    stores: Vec<(&'static str, VortexRdfStore)>,
    /// The rows of each, in `(s, p, o, g)` order.
    rows: Vec<CodeRow>,
    /// The row of each quad.
    row_of: HashMap<Quad, CodeRow>,
    /// Where the files are.
    _dirs: Vec<tempfile::TempDir>,
}

/// [`random_quads`] of `graphs` with `indexes`: built in memory, read into
/// memory, and on file, each column one leaf, many, and many of which one has
/// no probe, in `index:posg` where there is one, else in the quad table.
async fn stock(graphs: &[usize], indexes: &Indexes) -> Stock {
    let quads = random_quads(&mut Rng::of(0), graphs);
    let (dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, indexes.clone()).await;
    let (mut dirs, mut stores) = (vec![dir], Vec::from(stores));
    let unprobed = if indexes.contains(&IndexType::SecondaryByCopy) {
        Unprobed::IndexLeaf {
            component: "index:posg",
            column: "s",
            leaf: 2,
        }
    } else {
        Unprobed::LastChunk("s")
    };
    for (name, unprobed) in [
        ("on file, in chunks", None),
        ("on file, a chunk unprobed", Some(unprobed)),
    ] {
        let (dir, path) =
            write_chunked_store(&quads, 1_000, indexes.clone(), false, unprobed).await;
        dirs.push(dir);
        stores.push((name, VortexRdfStore::from_file(&path).await.unwrap()));
    }
    // One dictionary of the same terms, so one code a term, in every store.
    let codes = coded(&stores[0].1, &quads).await;
    let mut rows = codes.clone();
    rows.sort_unstable();
    Stock {
        stores,
        rows,
        row_of: quads.into_iter().zip(codes).collect(),
        _dirs: dirs,
    }
}

/// The row of each of `quads` in `store`.
async fn coded(store: &VortexRdfStore, quads: &[Quad]) -> Vec<CodeRow> {
    let terms: Vec<String> = quads
        .iter()
        .flat_map(|quad| {
            let graph = match &quad.graph_name {
                GraphName::DefaultGraph => String::new(),
                graph => graph.to_string(),
            };
            let [s, p, o] = [
                quad.subject.to_string(),
                quad.predicate.to_string(),
                quad.object.to_string(),
            ];
            [s, p, o, graph]
        })
        .collect();
    let asked: Vec<&str> = terms.iter().map(String::as_str).collect();
    let dict = store.dict_reader().expect("a Dictionary layout");
    let codes = dict.encode_many(&asked).await.unwrap();
    let codes: Vec<TermCode> = codes.into_iter().map(Option::unwrap).collect();
    codes.chunks(4).map(|row| row.try_into().unwrap()).collect()
}

/// The codes `rows` hold in `column`, ascending, each once beside the number
/// of rows that hold it.
fn counted(rows: &[CodeRow], column: QuadColumn) -> Vec<(TermCode, u64)> {
    let mut codes: Vec<TermCode> = rows.iter().map(|row| row[column.index()]).collect();
    codes.sort_unstable();
    codes
        .chunk_by(|a, b| a == b)
        .map(|run| (run[0], run.len() as u64))
        .collect()
}

/// The codes `rows` hold in `column`, ascending, each once.
fn held(rows: &[CodeRow], column: QuadColumn) -> Vec<TermCode> {
    let counts = counted(rows, column);
    counts.into_iter().map(|(code, _)| code).collect()
}

/// The rows of `rows` that `slots` matches, in order.
fn matching(rows: &[CodeRow], slots: Slots) -> Vec<CodeRow> {
    let matches = |row: &&CodeRow| (0..4).all(|i| slots[i].is_none_or(|code| code == row[i]));
    rows.iter().filter(matches).copied().collect()
}

/// The rows of `window` in `rows`.
fn cut(rows: &[CodeRow], (offset, limit): Window) -> &[CodeRow] {
    let from = offset.min(rows.len());
    &rows[from..from.saturating_add(limit).min(rows.len())]
}

fn sorted(mut rows: Vec<CodeRow>) -> Vec<CodeRow> {
    rows.sort_unstable();
    rows
}

/// The codes of `rows` in each of `columns`.
fn projected(rows: &[CodeRow], columns: &[QuadColumn]) -> Vec<Vec<TermCode>> {
    let codes = |column: &QuadColumn| rows.iter().map(|row| row[column.index()]).collect();
    columns.iter().map(codes).collect()
}

/// The codes of `columns` that `chunks` stream.
async fn streamed(columns: &[QuadColumn], chunks: CodeChunkStream) -> Vec<Vec<TermCode>> {
    let mut codes = vec![Vec::new(); columns.len()];
    for chunk in chunks.try_collect::<Vec<_>>().await.unwrap() {
        for (codes, chunk) in codes.iter_mut().zip(chunk) {
            codes.extend_from_slice(&chunk);
        }
    }
    codes
}

fn code_pattern([s, p, o, g]: Slots) -> CodePattern {
    CodePattern::new(s, p, o, g)
}

/// A random pattern of a row of `rows`, each slot bound one time in as many
/// as `one_in` says (0: never).
fn random_slots(rng: &mut Rng, rows: &[CodeRow], one_in: [usize; 4]) -> Slots {
    let row = rng.pick(rows);
    std::array::from_fn(|i| (one_in[i] > 0 && rng.one_in(one_in[i])).then_some(row[i]))
}

/// A random keep of some of `codes`, ascending: a range, two or three ranges,
/// a set of neighbours, or a set.
fn random_keep(rng: &mut Rng, codes: &[TermCode]) -> Keep {
    let range = |rng: &mut Rng| {
        let count = rng.size(codes.len());
        let from = rng.below(codes.len() - count + 1);
        codes[from]..codes[from + count - 1] + 1
    };
    match rng.below(6) {
        0 | 1 => Keep::range(range(rng)),
        2 => Keep::ranges(
            (0..2 + rng.below(2))
                .map(|_| range(rng))
                .collect::<Vec<_>>(),
        ),
        3 => Keep::set(range(rng).take(400)),
        _ => {
            let count = rng.size(codes.len().min(400));
            Keep::set((0..count).map(|_| rng.pick(codes)).collect::<Vec<_>>())
        }
    }
}

/// One to three random keeps, three in four of codes `rows` hold, the others
/// of any code of `all`.
fn random_keeps(rng: &mut Rng, all: &[CodeRow], rows: &[CodeRow]) -> Vec<(QuadColumn, Keep)> {
    use QuadColumn::{G, O, P, S};
    (0..rng.pick(&[1, 1, 1, 2, 2, 3]))
        .map(|_| {
            let column = rng.pick(&[S, S, S, S, O, O, O, P, G]);
            let from = if rows.is_empty() || rng.one_in(4) {
                all
            } else {
                rows
            };
            (column, random_keep(rng, &held(from, column)))
        })
        .collect()
}

/// A random window of `len` rows, some past them.
fn random_window(rng: &mut Rng, len: usize) -> Window {
    let offset = if rng.one_in(2) { 0 } else { rng.below(len + 2) };
    let limit = if rng.one_in(4) {
        usize::MAX
    } else {
        rng.size(len)
    };
    (offset, limit)
}

/// One to four random columns, each once.
fn random_columns(rng: &mut Rng) -> Vec<QuadColumn> {
    let mut columns = QuadColumn::ALL.to_vec();
    let most = 1 + rng.below(4);
    while columns.len() > most {
        columns.swap_remove(rng.below(columns.len()));
    }
    columns
}

/// Random picks and limits, in force while these live: each alone at random,
/// so a script mixes some with those reads go by.
fn random_limits(rng: &mut Rng) -> Vec<Box<dyn Any>> {
    let mut forced: Vec<Box<dyn Any>> = Vec::new();
    if !rng.one_in(4) {
        forced.push(Box::new(RandomPicks::set(rng.next())));
    }
    if rng.one_in(2) {
        forced.push(Box::new(ForcedWaitingLookupMin::set(rng.size(200))));
    }
    if rng.one_in(3) {
        forced.push(Box::new(ForcedGapRows::set(rng.size(20_000) as u64)));
    }
    if rng.one_in(3) {
        forced.push(Box::new(ForcedPointCap::set(rng.size(5_000))));
    }
    if rng.one_in(3) {
        forced.push(Box::new(ForcedChunkRows::set(rng.size(5_000))));
    }
    #[cfg(feature = "file-io")]
    if rng.one_in(3) {
        let rows = rng.size(5_000);
        forced.push(Box::new(crate::store::test_hooks::ForcedPassReadRows::set(
            rows,
        )));
    }
    if rng.one_in(3) {
        forced.push(Box::new(
            ForcedRowsPerSearchedCode::set(rng.size(64) as u64),
        ));
    }
    if rng.one_in(4) {
        forced.push(Box::new(ForcedZones::set(false)));
    }
    if rng.one_in(4) {
        forced.push(Box::new(ForcedKeepsBound::set(false)));
    }
    if rng.one_in(8) {
        forced.push(Box::new(ForcedLocationGivesUp::set(true)));
    }
    if rng.one_in(8) {
        forced.push(Box::new(ForcedPointReadsDecline::set(true)));
    }
    forced
}

/// What makes a view of another.
enum Step {
    Match(Slots),
    Keep(Vec<(QuadColumn, Keep)>),
    Window(Window),
    /// One of at most so many partitions, counted round again past the last.
    Part(usize, NonZeroUsize),
}

impl Step {
    /// A random step from a view of some of `rows`.
    fn random(rng: &mut Rng, all: &[CodeRow], rows: &[CodeRow]) -> Self {
        match rng.below(10) {
            0 if !rows.is_empty() => Step::Match(random_slots(rng, rows, [6, 3, 3, 3])),
            1 => Step::Window(random_window(rng, rows.len())),
            2 => {
                let parts = 1 + rng.below(4);
                Step::Part(rng.below(parts), NonZeroUsize::new(parts).unwrap())
            }
            _ => Step::Keep(random_keeps(rng, all, rows)),
        }
    }

    /// The view this step makes of `view`.
    async fn of(&self, view: &VortexRdfStore) -> VortexRdfStore {
        match self {
            Step::Match(slots) => view.run_probe(&Probe::from(code_pattern(*slots))).await,
            Step::Keep(keeps) => match &keeps[..] {
                [(column, keep)] => view.keep(*column, keep).await,
                keeps => view.keep_many(keeps).await,
            },
            Step::Window((offset, limit)) => view.window(*offset, *limit).await,
            Step::Part(at, parts) => {
                let parts = view.partitions(*parts).await;
                parts.map(|mut parts| parts.swap_remove(at % parts.len()))
            }
        }
        .unwrap()
    }

    /// The rows the view this step makes may hold, of a view that may hold
    /// `rows`.
    fn most(&self, rows: &[CodeRow]) -> Vec<CodeRow> {
        match self {
            Step::Match(slots) => matching(rows, *slots),
            Step::Keep(keeps) => admitted(rows, keeps),
            Step::Window(_) | Step::Part(..) => rows.to_vec(),
        }
    }
}

impl std::fmt::Display for Step {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Step::Match(slots) => write!(f, "matched {slots:?}"),
            Step::Keep(keeps) => write!(f, "kept to {}", described(keeps)),
            Step::Window(window) => write!(f, "window {window:?}"),
            Step::Part(at, parts) => write!(f, "partition {at} of {parts}"),
        }
    }
}

/// `keeps` as a failure names them.
fn described(keeps: &[(QuadColumn, Keep)]) -> String {
    let keeps = keeps.iter().map(|(column, keep)| match keep {
        Keep::Set(codes) => format!("{} codes of {}", codes.len(), column.name()),
        Keep::Range(from, to) => format!("{from}..{to} of {}", column.name()),
        Keep::Ranges(ranges) => format!("{} ranges of {}", ranges.iter().len(), column.name()),
    });
    keeps.collect::<Vec<_>>().join(" and ")
}

/// What of `statistics` does not hold for `rows`, a view's every row in its
/// order.
fn broken(statistics: &ViewStatistics, rows: &[CodeRow]) -> Vec<String> {
    let mut broken = Vec::new();
    let count = &statistics.rows;
    if count.exact.is_some_and(|exact| exact != rows.len()) || count.upper_bound < rows.len() {
        broken.push(format!("{count:?}"));
    }
    // Every store here is sorted, so every view has an order.
    let order = statistics.sort_order;
    let ascends = order.is_some_and(|order| {
        rows.is_sorted_by_key(|&[s, p, o, g]| match order {
            SortOrder::Spog => [s, p, o, g],
            SortOrder::Posg => [p, o, s, g],
            SortOrder::Ospg => [o, s, p, g],
        })
    });
    if !ascends {
        broken.push(format!("order {order:?}"));
    }
    for column in QuadColumn::ALL {
        let codes = held(rows, column);
        let bounds = statistics.code_bounds[column.index()];
        if let Some((least, greatest)) = bounds
            && codes.iter().any(|code| !(least..=greatest).contains(code))
        {
            broken.push(format!("{} within {bounds:?}", column.name()));
        }
        if let Some(distinct) = statistics.distinct_counts[column.index()]
            && (distinct.exact.is_some_and(|exact| exact != codes.len())
                || distinct.upper_bound < codes.len())
        {
            broken.push(format!("{}: {distinct:?}", column.name()));
        }
    }
    broken
}

/// What a read of a view was, and whether what it read is right of a view
/// that holds the given rows, in order.
type Read = (String, Box<dyn Fn(&[CodeRow]) -> bool>);

/// A view a script made, and what was read of it.
struct Made {
    view: VortexRdfStore,
    /// The view it was made of, `None` for the store, and how.
    from: Option<usize>,
    step: Step,
    /// The rows it may hold.
    most: Vec<CodeRow>,
    /// What its statistics said when it was made.
    statistics: ViewStatistics,
    reads: Vec<Read>,
}

/// One script over a store: what it did, and what was wrong.
struct Script<'a> {
    store: &'a VortexRdfStore,
    stock: &'a Stock,
    rng: Rng,
    log: Vec<String>,
    wrong: Vec<String>,
}

impl Script<'_> {
    fn check(&mut self, right: bool, what: impl FnOnce() -> String) {
        if !right {
            self.wrong.push(what());
        }
    }

    /// Reads a random probe of `view`, which holds `rows`, whole and in
    /// windows, by each of a probe's reads.
    async fn read_probe(&mut self, view: &VortexRdfStore, rows: &[CodeRow]) {
        let slots = random_slots(&mut self.rng, &self.stock.rows, [10, 1, 6, 3]);
        let slots = if self.rng.one_in(4) {
            [slots[0], None, slots[2], slots[3]]
        } else {
            slots
        };
        let matched = matching(rows, slots);
        let keeps = random_keeps(&mut self.rng, &self.stock.rows, &matched);
        self.log
            .push(format!("probe {slots:?} kept to {}", described(&keeps)));
        let mut probe = Probe::from(code_pattern(slots));
        for (column, keep) in &keeps {
            probe = probe.keep(*column, keep.clone());
        }
        let whole = probe_rows(view, &probe).await;
        let viewed = row_list(&view.run_probe(&probe).await.unwrap()).await;
        let due = sorted(admitted(&matched, &keeps));
        for (read, rows) in [("probe_codes", &whole), ("run_probe", &viewed)] {
            self.check(sorted(rows.clone()) == due, || {
                format!("{read}: {} rows, not the {} due", rows.len(), due.len())
            });
        }
        for turn in 0..4 {
            let window = match turn {
                0 => (0, usize::MAX),
                _ => random_window(&mut self.rng, due.len()),
            };
            self.read_probe_window(view, &probe, window, &whole, &viewed)
                .await;
        }
    }

    /// Reads `window` of `probe`, whose whole reads are `whole` and, of its
    /// view, `viewed`.
    async fn read_probe_window(
        &mut self,
        view: &VortexRdfStore,
        probe: &Probe,
        window: Window,
        whole: &[CodeRow],
        viewed: &[CodeRow],
    ) {
        let (offset, limit) = window;
        let limit = (limit != usize::MAX).then_some(limit);
        let probe = &probe.clone().window(offset, limit);
        let (due, due_viewed) = (cut(whole, window), cut(viewed, window));
        let columns = random_columns(&mut self.rng);
        let batch = self.rng.size(3_000);

        let codes = probe_rows(view, probe).await;
        self.check(codes == due, || format!("probe_codes, {window:?}"));
        let chunks = view.probe_code_chunks(probe, &columns, batch).await;
        let codes = streamed(&columns, chunks.unwrap()).await;
        self.check(codes == projected(due, &columns), || {
            format!("probe_code_chunks of {columns:?}, {window:?}, {batch} rows a chunk")
        });
        let count = view.count_probe(probe).await.unwrap();
        self.check(count == due.len(), || {
            format!("count_probe, {window:?}: {count}, not {}", due.len())
        });
        let mut found = view.find_probe(probe).await.unwrap();
        let count = found.count().await.unwrap();
        let codes = code_rows(&found.codes().await.unwrap());
        self.check(count == due.len() && codes == due, || {
            format!(
                "find_probe, {window:?}: {count} counted, {} read",
                codes.len()
            )
        });

        let column = columns[0];
        let values = counted(due, column);
        let bounds = values.first().zip(values.last());
        let bounds = bounds.map(|(least, greatest)| (least.0, greatest.0));
        let read = view.probe_code_bounds(probe, column).await.unwrap();
        self.check(read == bounds, || {
            format!("probe_code_bounds of {column:?}, {window:?}: {read:?}, not {bounds:?}")
        });
        let (codes, counts) = view.probe_value_counts(probe, column).await.unwrap();
        let read = codes.iter().copied().zip(counts.iter().copied());
        self.check(read.eq(values), || {
            format!("probe_value_counts of {column:?}, {window:?}")
        });

        let rows = row_list(&view.run_probe(probe).await.unwrap()).await;
        self.check(rows == due_viewed, || format!("run_probe, {window:?}"));
        let statistics = view.probe_statistics(probe).await.unwrap();
        let broken = broken(&statistics, due_viewed);
        self.check(broken.is_empty(), || {
            format!("probe_statistics, {window:?}: {broken:?}")
        });
    }

    /// Reads `view`, of at most `most` rows, in a random way.
    async fn read_view(&mut self, view: &VortexRdfStore, most: usize) -> Read {
        match self.rng.below(8) {
            0..3 => {
                let window = random_window(&mut self.rng, most);
                let windowed = view.window(window.0, window.1).await.unwrap();
                let read = row_list(&windowed).await;
                (
                    format!("window {window:?}"),
                    Box::new(move |rows| read == cut(rows, window)),
                )
            }
            3 => {
                let size = view.size().await.unwrap();
                (
                    format!("size {size}"),
                    Box::new(move |rows| size == rows.len()),
                )
            }
            4 => {
                let cap = self.rng.size(most);
                let size = view.size_capped(cap).await.unwrap();
                (
                    format!("size {size} up to {cap}"),
                    Box::new(move |rows| size == rows.len().min(cap)),
                )
            }
            5 => {
                let exists = view.exists().await.unwrap();
                (
                    format!("exists {exists}"),
                    Box::new(move |rows| exists != rows.is_empty()),
                )
            }
            6 => {
                let columns = random_columns(&mut self.rng);
                let batch = self.rng.size(3_000);
                let chunks = view.code_chunks(&columns, batch).unwrap();
                let codes = streamed(&columns, chunks).await;
                (
                    format!("chunks of {columns:?}, {batch} rows each"),
                    Box::new(move |rows| codes == projected(rows, &columns)),
                )
            }
            _ => {
                let quads = view.quads_vec().await.unwrap();
                let read: Vec<_> = quads.iter().map(|quad| self.stock.row_of[quad]).collect();
                ("quads".to_string(), Box::new(move |rows| read == rows))
            }
        }
    }

    /// Makes random views of a random match, reading them in between.
    async fn make_views(&mut self) -> Vec<Made> {
        let slots = random_slots(&mut self.rng, &self.stock.rows, [10, 1, 6, 3]);
        let mut made: Vec<Made> = Vec::new();
        self.make(&mut made, None, Step::Match(slots)).await;
        for _ in 0..4 + self.rng.below(8) {
            let at = self.rng.below(made.len());
            if self.rng.one_in(2) {
                let step = Step::random(&mut self.rng, &self.stock.rows, &made[at].most);
                self.make(&mut made, Some(at), step).await;
            } else {
                let read = self.read_view(&made[at].view, made[at].most.len()).await;
                self.log.push(format!("view {at} read: {}", read.0));
                made[at].reads.push(read);
            }
        }
        made
    }

    /// Makes the view `step` leaves of view `from`.
    async fn make(&mut self, made: &mut Vec<Made>, from: Option<usize>, step: Step) {
        let (view, rows) = match from {
            Some(from) => (&made[from].view, &made[from].most[..]),
            None => (self.store, &self.stock.rows[..]),
        };
        let view = step.of(view).await;
        let most = step.most(rows);
        let of = from.map_or("the store".to_string(), |from| format!("view {from}"));
        self.log.push(format!("view {}: {of} {step}", made.len()));
        made.push(Made {
            statistics: view.view_statistics(),
            view,
            from,
            step,
            most,
            reads: Vec::new(),
        });
    }

    /// Reads every view of `made` whole, and checks what it holds and what
    /// was read of it before.
    async fn check_views(&mut self, made: &[Made]) {
        let mut wholes: Vec<Vec<CodeRow>> = Vec::new();
        for (at, view) in made.iter().enumerate() {
            let whole = row_list(&view.view).await;
            let parent = match view.from {
                Some(from) => &wholes[from][..],
                None => &self.stock.rows[..],
            };
            let right = match &view.step {
                Step::Match(slots) => sorted(whole.clone()) == sorted(matching(parent, *slots)),
                Step::Keep(keeps) => sorted(whole.clone()) == sorted(admitted(parent, keeps)),
                Step::Window(window) => whole == cut(parent, *window),
                Step::Part(part, parts) => {
                    let of = &made[view.from.expect("a partition is one of a view's")].view;
                    let mut read = Vec::new();
                    for part in of.partitions(*parts).await.unwrap() {
                        read.push(row_list(&part).await);
                    }
                    read.concat() == parent && read[part % read.len()] == whole
                }
            };
            self.check(right, || {
                format!("view {at} holds {} rows, not those due", whole.len())
            });
            for (read, right) in &view.reads {
                self.check(right(&whole), || {
                    format!("view {at}, read before its rows: {read}")
                });
            }
            let (read, right) = self.read_view(&view.view, whole.len()).await;
            self.check(right(&whole), || {
                format!("view {at}, read after its rows: {read}")
            });
            for (statistics, when) in [
                (&view.statistics, "made"),
                (&view.view.view_statistics(), "read"),
            ] {
                let broken = broken(statistics, &whole);
                self.check(broken.is_empty(), || {
                    format!("view {at}: its statistics when {when}: {broken:?}")
                });
            }
            let mut path = vec![at];
            while let Some(from) = made[path[path.len() - 1]].from {
                path.push(from);
            }
            // A view may be cut into other parts once it has been read: its
            // parts hold its rows in turn, each as many as is known then.
            let parted = |at: &usize| matches!(made[*at].step, Step::Part(..));
            if !path.iter().any(parted) {
                let mut again = self.store.clone();
                for at in path.into_iter().rev() {
                    again = made[at].step.of(&again).await;
                }
                let again = row_list(&again).await;
                self.check(again == whole, || {
                    format!("view {at}: made again, nothing read on the way, it reads another way")
                });
            }
            wholes.push(whole);
        }
        // A probe of a view reads that view's rows alone.
        let at = self.rng.below(made.len());
        self.log.push(format!("of view {at}"));
        self.read_probe(&made[at].view, &sorted(wholes.swap_remove(at)))
            .await;
    }
}

/// Runs each of `scripts` over a store with `indexes` of its own: of quads
/// in one graph, as most data is, or shared unevenly by three, in each
/// [`stock`]'s stores by turns.
async fn read_at_random(indexes: Indexes, scripts: Range<u64>) {
    let stocks = [
        stock(&[0], &indexes).await,
        stock(&[0, 0, 0, 1, 1, 2], &indexes).await,
    ];
    let mut wrong = Vec::new();
    for number in scripts {
        let stock = &stocks[number as usize % stocks.len()];
        let (name, store) = &stock.stores[number as usize / stocks.len() % stock.stores.len()];
        let mut script = Script {
            store,
            stock,
            rng: Rng::of(number),
            log: Vec::new(),
            wrong: Vec::new(),
        };
        let _forced = random_limits(&mut script.rng);
        script.read_probe(store, &stock.rows).await;
        let made = script.make_views().await;
        script.check_views(&made).await;
        if !script.wrong.is_empty() {
            let [wrongs, log] = [script.wrong, script.log].map(|lines| lines.join("\n    "));
            wrong.push(format!(
                "{name}, script {number}:\n    {wrongs}\n  after:\n    {log}"
            ));
        }
    }
    assert!(
        wrong.is_empty(),
        "{} scripts read wrong:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
}

#[tokio::test]
async fn random_reads_without_an_index_hold_their_rows_in_one_order() {
    read_at_random(IndexConfig::NoIndex.types(), 0..50).await;
}

#[tokio::test]
async fn random_reads_by_copy_hold_their_rows_in_one_order() {
    read_at_random(IndexConfig::Copy.types(), 50..200).await;
}

#[tokio::test]
async fn random_reads_by_reference_hold_their_rows_in_one_order() {
    read_at_random(IndexConfig::Reference.types(), 200..250).await;
}

/// With both families, where the copies answer first.
#[tokio::test]
async fn random_reads_with_both_families_hold_their_rows_in_one_order() {
    read_at_random(ALL_INDEX_TYPES.to_vec(), 250..300).await;
}
