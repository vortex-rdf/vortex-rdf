//! A keep reads alike through every entry point: a probe counted
//! (`count_probe`), a probe's window read four ways (`probe_codes`,
//! `probe_code_chunks`, `probe_rows`, `probe_row_chunks`), and a matched view
//! kept by `keep` or `keep_many`, then counted (`size`) or windowed
//! (`window`). Each case is a pattern, a keep and the cost hooks its reads
//! force, read through each entry point in every residency under every index
//! set: each count is a brute-force count over the quads, and each window
//! holds as many of the matches as it reaches, every row one of them, none
//! twice. The cases sit on either side of the rules that pick a lookup, a
//! listing, a search or a run's test over another, so the reads of one case
//! take different paths to the same rows.
//!
//! Each read records the questions it asks the planner, each kind with each
//! pick it gets. The reads of a group (a probe's count, its window read
//! whole or by chunks, a view's count or window) ask alike, and so do the
//! stores built in memory and read into memory; what each group asks is
//! [`EXPECTED`]'s; and the cases ask every kind of question with each pick.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use vortex_buffer::Buffer;

use super::*;
use crate::store::query::located::locate_enabled;
use crate::store::query::planner::Pick;
use crate::{QuadColumn, QuadRows};

mod cases;
mod expected;

use cases::{CASES, PRODUCTS, Resolved, same_path_quads};
use expected::{EXPECTED, REASONS};

/// Rows each windowed read takes.
const WINDOW: usize = 64;

/// Rows a chunked read takes a chunk: short of the window, so a window
/// spans chunks.
const CHUNK_ROWS: usize = 25;

/// A read of a case.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Entry {
    /// `count_probe` of the probe.
    CountProbe,
    /// `probe_codes` of the probe's window.
    ProbeCodes,
    /// `probe_code_chunks` of the probe's window.
    ProbeCodeChunks,
    /// `probe_rows` of the probe's window.
    ProbeRows,
    /// `probe_row_chunks` of the probe's window.
    ProbeRowChunks,
    /// `match_pattern`, `keep`, `size`.
    KeepSize,
    /// `match_pattern`, `keep_many`, `size`.
    KeepManySize,
    /// `match_pattern`, `keep`, `window`.
    KeepWindow,
    /// `match_pattern`, `keep_many`, `window`.
    KeepManyWindow,
}

const ENTRIES: [Entry; 9] = [
    Entry::CountProbe,
    Entry::ProbeCodes,
    Entry::ProbeCodeChunks,
    Entry::ProbeRows,
    Entry::ProbeRowChunks,
    Entry::KeepSize,
    Entry::KeepManySize,
    Entry::KeepWindow,
    Entry::KeepManyWindow,
];

/// The entry points that read a case one way, and so ask the planner the
/// same questions: a probe's count, a probe's window read whole or by
/// chunks (as codes, or as rows, which a Dictionary store reads as codes),
/// a view's count and a view's window (kept by `keep` or by `keep_many`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Group {
    ProbeCount,
    ProbeWindow,
    ProbeChunks,
    ViewCount,
    ViewWindow,
}

const GROUPS: [Group; 5] = [
    Group::ProbeCount,
    Group::ProbeWindow,
    Group::ProbeChunks,
    Group::ViewCount,
    Group::ViewWindow,
];

impl Entry {
    fn group(self) -> Group {
        match self {
            Entry::CountProbe => Group::ProbeCount,
            Entry::ProbeCodes | Entry::ProbeRows => Group::ProbeWindow,
            Entry::ProbeCodeChunks | Entry::ProbeRowChunks => Group::ProbeChunks,
            Entry::KeepSize | Entry::KeepManySize => Group::ViewCount,
            Entry::KeepWindow | Entry::KeepManyWindow => Group::ViewWindow,
        }
    }
}

impl Group {
    fn name(self) -> &'static str {
        match self {
            Group::ProbeCount => "probe count",
            Group::ProbeWindow => "probe window",
            Group::ProbeChunks => "probe chunks",
            Group::ViewCount => "view count",
            Group::ViewWindow => "view window",
        }
    }
}

/// The questions one read asked the planner, each kind with each pick it
/// got ([`Recorder::planned`]).
type Asked = BTreeSet<(&'static str, Pick)>;

/// Every kind of question, each of which some read must ask with each pick.
const KINDS: [&str; 10] = [
    "ServedSearch",
    "ServedLocate",
    "LocatedRowsRead",
    "RunLength",
    "RunDecline",
    "MemorySearch",
    "FileLocate",
    "FilePoints",
    "Listing",
    "Relisting",
];

/// What a read answers.
#[derive(Debug)]
enum Outcome {
    /// A count.
    Count(usize),
    /// A window's code rows, in the order read.
    Rows(Vec<[TermCode; 4]>),
    /// An error, or rows decoded where codes were due.
    Failed(String),
}

/// The codes one store's dictionary gives the quads' terms, by spelling.
struct Dictionary(HashMap<String, TermCode>);

impl Dictionary {
    async fn of(store: &VortexRdfStore, quads: &[Quad]) -> Self {
        let mut spellings: Vec<String> = quads.iter().flat_map(spellings).collect();
        spellings.sort_unstable();
        spellings.dedup();
        let asked: Vec<&str> = spellings.iter().map(String::as_str).collect();
        let dict = store.dict_reader().expect("a Dictionary layout");
        let codes = dict.encode_many(&asked).await.unwrap();
        let codes = spellings.into_iter().zip(codes).map(|(spelling, code)| {
            let code = code.unwrap_or_else(|| panic!("{spelling} is in the dictionary"));
            (spelling, code)
        });
        Dictionary(codes.collect())
    }

    /// The code of the term spelled `spelled`.
    fn code(&self, spelled: impl ToString) -> TermCode {
        let spelled = spelled.to_string();
        *self
            .0
            .get(&spelled)
            .unwrap_or_else(|| panic!("{spelled} is a term of the quads"))
    }

    /// `quad`'s codes, `(s, p, o, g)`.
    fn row(&self, quad: &Quad) -> [TermCode; 4] {
        spellings(quad).map(|spelled| self.code(spelled))
    }
}

/// `quad`'s terms spelled, `(s, p, o, g)`: the default graph as `DEFAULT`,
/// which the dictionary reads as its own empty spelling.
fn spellings(quad: &Quad) -> [String; 4] {
    [
        quad.subject.to_string(),
        quad.predicate.to_string(),
        quad.object.to_string(),
        quad.graph_name.to_string(),
    ]
}

/// One read of `case` in `store` through `entry`, the case's hooks forced
/// while it reads, beside the questions it asked the planner.
async fn read(store: &VortexRdfStore, case: &Resolved, entry: Entry) -> (Outcome, Asked) {
    let _hooks = case.force_hooks();
    let rec = Recorder::start();
    let outcome = attempt(store, case, entry)
        .await
        .unwrap_or_else(|error| Outcome::Failed(error.to_string()));
    (outcome, rec.planned())
}

/// The read [`read`] makes, its error returned.
async fn attempt(store: &VortexRdfStore, case: &Resolved, entry: Entry) -> Result<Outcome> {
    let window = case.probe().window(0, Some(WINDOW));
    let outcome = match entry {
        Entry::CountProbe => Outcome::Count(store.count_probe(&case.probe()).await?),
        Entry::ProbeCodes => Outcome::Rows(code_rows(&store.probe_codes(&window).await?)),
        Entry::ProbeCodeChunks => {
            let chunks: Vec<Vec<Buffer<TermCode>>> = store
                .probe_code_chunks(&window, &QuadColumn::ALL, CHUNK_ROWS)
                .await?
                .try_collect()
                .await?;
            Outcome::Rows(chunks.iter().flat_map(|chunk| code_rows(chunk)).collect())
        }
        Entry::ProbeRows => coded([store.probe_rows(&window).await?]),
        Entry::ProbeRowChunks => coded(
            store
                .probe_row_chunks(&window, &QuadColumn::ALL, CHUNK_ROWS)
                .await?
                .try_collect::<Vec<_>>()
                .await?,
        ),
        Entry::KeepSize => Outcome::Count(case.kept(store, false).await?.size().await?),
        Entry::KeepManySize => Outcome::Count(case.kept(store, true).await?.size().await?),
        Entry::KeepWindow => windowed(case.kept(store, false).await?).await?,
        Entry::KeepManyWindow => windowed(case.kept(store, true).await?).await?,
    };
    Ok(outcome)
}

/// The rows of `chunks`, in order: codes, as a Dictionary store hands them
/// out.
fn coded(chunks: impl IntoIterator<Item = QuadRows>) -> Outcome {
    let mut rows = Vec::new();
    for chunk in chunks {
        match chunk {
            QuadRows::Codes { columns, .. } => rows.extend(code_rows::<4>(&columns)),
            QuadRows::Terms(_) => return Outcome::Failed("rows decoded, not codes".into()),
        }
    }
    Outcome::Rows(rows)
}

/// The rows of `view`'s first window.
async fn windowed(view: VortexRdfStore) -> Result<Outcome> {
    let window = view.window(0, WINDOW).await?;
    let columns = window.code_columns_gathered().await?;
    Ok(Outcome::Rows(code_rows(&columns)))
}

/// What is wrong with `outcome` for a case whose matches are `matches`, if
/// anything.
fn disagreement(outcome: &Outcome, matches: &HashSet<[TermCode; 4]>) -> Option<String> {
    match outcome {
        Outcome::Failed(error) => Some(format!("failed: {error}")),
        Outcome::Count(count) => {
            (*count != matches.len()).then(|| format!("counted {count}, not {}", matches.len()))
        }
        Outcome::Rows(rows) => {
            let due = matches.len().min(WINDOW);
            if rows.len() != due {
                return Some(format!("read {} rows, not {due}", rows.len()));
            }
            let mut seen = HashSet::new();
            rows.iter().find_map(|row| {
                if !matches.contains(row) {
                    Some(format!("read {row:?}, not a match"))
                } else if !seen.insert(row) {
                    Some(format!("read {row:?} twice"))
                } else {
                    None
                }
            })
        }
    }
}

/// Where a case's groups of reads ask otherwise, the end of its line.
const KNOWN: &str = " | known difference";

/// What a case's reads in one store asked ([`Reads`]), as its line of
/// [`EXPECTED`] lists it: `group: kind pick, …` a group, the groups that
/// asked alike merged, then [`KNOWN`] where they did not all ask alike.
fn rendered(reads: &[Asked]) -> String {
    let mut merged: Vec<(Vec<Group>, &Asked)> = Vec::new();
    for group in GROUPS {
        let asked = &reads[first_of(group)];
        match merged.iter_mut().find(|(_, other)| *other == asked) {
            Some((groups, _)) => groups.push(group),
            None => merged.push((vec![group], asked)),
        }
    }
    let line: Vec<String> = merged
        .iter()
        .map(|(groups, asked)| format!("{}: {}", named(groups), listed(asked)))
        .collect();
    let line = line.join("; ");
    if merged.len() == 1 {
        line
    } else {
        line + KNOWN
    }
}

/// The groups that asked alike, as a line names them: `all`, `probes` for
/// the three groups of probe reads, `views` for the two of view reads, or
/// each by name.
fn named(groups: &[Group]) -> String {
    match groups {
        _ if groups.len() == GROUPS.len() => "all".into(),
        [Group::ProbeCount, Group::ProbeWindow, Group::ProbeChunks] => "probes".into(),
        [Group::ViewCount, Group::ViewWindow] => "views".into(),
        _ => {
            let names: Vec<&str> = groups.iter().map(|group| group.name()).collect();
            names.join(", ")
        }
    }
}

/// `asked` as `kind pick, …`, or `nothing`.
fn listed(asked: &Asked) -> String {
    if asked.is_empty() {
        return "nothing".into();
    }
    let pairs: Vec<String> = asked
        .iter()
        .map(|&(kind, pick)| format!("{kind} {}", picked(pick)))
        .collect();
    pairs.join(", ")
}

/// `pick`, as a line lists it.
fn picked(pick: Pick) -> &'static str {
    match pick {
        Pick::Lookup => "lookup",
        Pick::Pass => "pass",
    }
}

/// The place in [`ENTRIES`] of `group`'s first entry point.
fn first_of(group: Group) -> usize {
    ENTRIES
        .iter()
        .position(|entry| entry.group() == group)
        .expect("every group has an entry point")
}

/// `line` of [`EXPECTED`] as [`rendered`] writes it: the reasons for a
/// known difference dropped, once checked that it gives at least one and
/// only [`REASONS`].
fn without_reason(line: &str) -> &str {
    let Some((groups, reason)) = line.split_once(KNOWN) else {
        return line;
    };
    let reasons = reason.strip_prefix(": ").unwrap_or_default();
    assert!(!reasons.is_empty(), "{line}: a known difference says why");
    for why in reasons.split(", ") {
        assert!(
            REASONS.contains(&why),
            "{line}: `{why}` is not a known difference's reason ({})",
            REASONS.join(", ")
        );
    }
    &line[..groups.len() + KNOWN.len()]
}

/// A known difference gives only the reasons [`EXPECTED`] explains.
#[test]
#[should_panic(expected = "is not a known difference's reason")]
fn a_known_difference_gives_an_explained_reason() {
    without_reason(
        "copy | case | memory | probes: nothing; views: nothing | known difference: paths, chance",
    );
}

/// What the reads of a case in one store asked, in the order of
/// [`ENTRIES`].
type Reads = Vec<Asked>;

#[tokio::test]
async fn keeps_read_alike_through_every_entry_point() {
    if !locate_enabled() {
        return;
    }
    let quads = same_path_quads(PRODUCTS);
    let mut disagreements = Vec::new();
    // What each case's reads asked, by index set, case and residency.
    let mut asked: BTreeMap<(&str, &str, &str), Reads> = BTreeMap::new();
    for config in IndexConfig::ALL {
        let (_dir, stores) = residencies(&quads, LayoutStrategy::Dictionary, config.types()).await;
        for (residency, store) in &stores {
            let dictionary = Dictionary::of(store, &quads).await;
            let rows: Vec<[TermCode; 4]> = quads.iter().map(|quad| dictionary.row(quad)).collect();
            for case in CASES {
                let resolved = case.resolve(&dictionary);
                let matches: HashSet<[TermCode; 4]> = rows
                    .iter()
                    .filter(|row| resolved.admits(row))
                    .copied()
                    .collect();
                assert_eq!(matches.len(), case.matches, "{}: its matches", case.name);
                let mut reads = Reads::new();
                for entry in ENTRIES {
                    let (outcome, planned) = read(store, &resolved, entry).await;
                    if let Some(wrong) = disagreement(&outcome, &matches) {
                        let (config, name) = (config.name(), case.name);
                        disagreements
                            .push(format!("{config}, {residency}, {name}: {entry:?} {wrong}"));
                    }
                    reads.push(planned);
                }
                asked.insert((config.name(), case.name, residency), reads);
            }
        }
    }
    assert!(
        disagreements.is_empty(),
        "{} reads disagree with the quads:\n{}",
        disagreements.len(),
        disagreements.join("\n")
    );
    let mut differences = Vec::new();
    for (&(config, case, residency), reads) in &asked {
        for (entry, planned) in ENTRIES.iter().zip(reads) {
            let first = first_of(entry.group());
            if *planned != reads[first] {
                differences.push(format!(
                    "{config}, {residency}, {case}: {entry:?} asked [{}], {:?} asked [{}]",
                    listed(planned),
                    ENTRIES[first],
                    listed(&reads[first])
                ));
            }
        }
        if residency == "read into memory" {
            let built = &asked[&(config, case, "built in memory")];
            for ((entry, read), built) in ENTRIES.iter().zip(reads).zip(built) {
                if read != built {
                    differences.push(format!(
                        "{config}, {case}: {entry:?} asked [{}] built in memory, [{}] read into memory",
                        listed(built),
                        listed(read)
                    ));
                }
            }
        }
    }
    assert!(
        differences.is_empty(),
        "{} reads ask otherwise than their group or residency:\n{}",
        differences.len(),
        differences.join("\n")
    );
    let union: Asked = asked.values().flatten().flatten().copied().collect();
    let missing: Vec<String> = KINDS
        .iter()
        .flat_map(|kind| [(*kind, Pick::Lookup), (*kind, Pick::Pass)])
        .filter(|pair| !union.contains(pair))
        .map(|(kind, pick)| format!("{kind} {}", picked(pick)))
        .collect();
    assert!(missing.is_empty(), "no read asked {}", missing.join(", "));
    let mut observed = Vec::new();
    for config in IndexConfig::ALL.map(IndexConfig::name) {
        for case in CASES.map(|case| case.name) {
            for (held, residency) in [("memory", "built in memory"), ("file", "on file")] {
                let reads = rendered(&asked[&(config, case, residency)]);
                observed.push(format!("{config} | {case} | {held} | {reads}"));
            }
        }
    }
    let expected: Vec<&str> = EXPECTED.lines().map(without_reason).collect();
    let mut wrong: Vec<String> = observed
        .iter()
        .filter(|line| !expected.contains(&line.as_str()))
        .map(|line| format!("observed, not expected: {line}"))
        .collect();
    wrong.extend(
        expected
            .iter()
            .filter(|line| !observed.iter().any(|seen| seen == *line))
            .map(|line| format!("expected, not observed: {line}")),
    );
    assert!(
        wrong.is_empty(),
        "{} lines differ from EXPECTED:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
}
