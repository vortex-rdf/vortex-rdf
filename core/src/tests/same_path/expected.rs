//! What each case's reads ask the planner.

/// The reasons a known difference may give, each explained in
/// [`EXPECTED`]'s doc.
pub(super) const REASONS: [&str; 2] = ["paths", "reach"];

/// What a case's reads ask the planner, a line by index set, case and
/// residency (`memory` for the stores built in memory and read into memory,
/// which ask alike; `file` for the store read off its file): each group of
/// reads' questions, as `kind pick`, the groups that ask alike merged
/// (`all`; `probes` for a probe's count, window and chunks; `views` for a
/// view's count and window; `probe match` for `run_probe`). Every line was
/// checked against the planner's rules with the facts its questions carried,
/// and those facts against the store.
///
/// A pick is the rule's answer to the question asked, not always the path
/// the read then took: a read can ask before a later check finds the path
/// doesn't apply, and then passes over the rows instead. A located run's
/// listing of a keep on `p` or `o`, say, is weighed before the read finds
/// whether the kept slot has an index of its own to list from (a copy whose
/// key leads with it, or a reference); a view's, only once it has found
/// one.
///
/// A line whose groups ask otherwise says why, as a known difference
/// ([`REASONS`]):
///
/// - `paths`: a probe binds a free slot to the one code of a set on it where
///   it may, asking nothing then, and otherwise reads the pattern's located
///   run, or the general match where the run declines the keep or does not
///   apply, and a view keeps the view matched, each asking its own path's
///   questions: a by-reference view's keeps on `p`, `o` or `g` read the
///   located run as the probe's do, but on file each weighs reading the
///   run's rows point by point when kept (read so where they answer), its
///   subjects are located, or passed up, when kept, and a read the run
///   declines, or a read of every row whose keep the run would test at every
///   row, asks the view's own questions too. `run_probe` always takes the
///   general match, matched for a window or count: its keeps on `p`, `o` or
///   `g` of a by-reference run read as that view's are. A set or range on
///   `p` or `o` listed from that slot's own index is weighed as a located
///   run's listing (`Listing`) by a probe and by a by-reference view
///   (`run_probe`'s on such a run too), and as a view's (`ViewListing`) by
///   any other view (`run_probe`'s on any other run too);
/// - `reach`: a window reaches 64 rows, so it weighs a listing against a
///   shorter test than a count does, and relisting the rows past that test.
pub(super) const EXPECTED: &str = "\
no-index | ?p?? o-set of 3 | memory | all: nothing
no-index | ?p?? o-set of 3 | file | all: FilePoints pass
no-index | ?p?? o-range of 40 features at a gap of 7,999 rows; reference: its run declines it | memory | all: nothing
no-index | ?p?? o-range of 40 features at a gap of 7,999 rows; reference: its run declines it | file | all: FilePoints pass
no-index | ?p?? s-set of 127; indexed views: passed, locating its subjects costs more | memory | all: MemorySearch pass
no-index | ?p?? s-set of 127; indexed views: passed, locating its subjects costs more | file | all: FileLocate lookup
no-index | ?p?? p-set of its own predicate | memory | all: nothing
no-index | ?p?? p-set of its own predicate | file | all: nothing
no-index | ?p?? s-set of 7; indexed probes: the run declines it, its lookups cost less than the test | memory | all: MemorySearch lookup
no-index | ?p?? s-set of 7; indexed probes: the run declines it, its lookups cost less than the test | file | all: FileLocate lookup
no-index | ?p?? s-set of 8; indexed probes: the run tests it, the test costs less than its lookups | memory | all: MemorySearch lookup
no-index | ?p?? s-set of 8; indexed probes: the run tests it, the test costs less than its lookups | file | all: FileLocate lookup
no-index | ?p?? o-set of 76; reference: listed for a count | memory | all: nothing
no-index | ?p?? o-set of 76; reference: listed for a count | file | all: FilePoints pass
no-index | ?p?? o-set of 77; reference: tested, listing costs more | memory | all: nothing
no-index | ?p?? o-set of 77; reference: tested, listing costs more | file | all: FilePoints pass
no-index | ?p?? o-set of 77, listing free; reference: listed | memory | all: nothing
no-index | ?p?? o-set of 77, listing free; reference: listed | file | all: FilePoints pass
no-index | ?p?? o-set of 5, a row listed 50; reference: searched again past a window's first block | memory | all: nothing
no-index | ?p?? o-set of 5, a row listed 50; reference: searched again past a window's first block | file | all: FilePoints pass
no-index | ?p?? o-range of 196 features; reference: listed as its slice | memory | all: nothing
no-index | ?p?? o-range of 196 features; reference: listed as its slice | file | all: FilePoints pass
no-index | ?p?? o-range of 197 features; reference: tested, its slice costs more | memory | all: nothing
no-index | ?p?? o-range of 197 features; reference: tested, its slice costs more | file | all: FilePoints pass
no-index | ?po? s-set of 10 | memory | all: MemorySearch lookup
no-index | ?po? s-set of 10 | file | all: FileLocate lookup
no-index | ?po? s-range | memory | all: MemorySearch lookup
no-index | ?po? s-range | file | all: nothing
no-index | ??o? s-set of 10, 2 of them of the type | memory | all: MemorySearch lookup
no-index | ??o? s-set of 10, 2 of them of the type | file | all: FileLocate lookup
no-index | ??o? s-range | memory | all: MemorySearch lookup
no-index | ??o? s-range | file | all: nothing
no-index | ??o? p-set of rdf:type | memory | all: nothing
no-index | ??o? p-set of rdf:type | file | probes: nothing; probe match, views: FilePoints pass | known difference: paths
no-index | ??o? p-set of rdfs:label: none | memory | all: nothing
no-index | ??o? p-set of rdfs:label: none | file | probes: nothing; probe match, views: FilePoints pass | known difference: paths
no-index | ??o? p-set of rdf:type and rdfs:label | memory | all: nothing
no-index | ??o? p-set of rdf:type and rdfs:label | file | all: FilePoints pass
no-index | ??o? s-set of 99; no-index in memory: searched, cheaper than the compare | memory | all: MemorySearch lookup
no-index | ??o? s-set of 99; no-index in memory: searched, cheaper than the compare | file | all: FileLocate lookup
no-index | ??o? s-set of 100; no-index in memory: compared, cheaper than the searches | memory | all: MemorySearch pass
no-index | ??o? s-set of 100; no-index in memory: compared, cheaper than the searches | file | all: FileLocate lookup
no-index | ?p?g s-range at a gap of 8,000 rows; copy: its run moves to the base | memory | all: MemorySearch lookup
no-index | ?p?g s-range at a gap of 8,000 rows; copy: its run moves to the base | file | all: nothing
no-index | ?p?g wider s-range at a gap of 8,000 rows; copy: its run tests it | memory | all: MemorySearch lookup
no-index | ?p?g wider s-range at a gap of 8,000 rows; copy: its run tests it | file | all: nothing
no-index | ?p?g s-range at a gap of 7,999 rows; copy: its run declines it | memory | all: MemorySearch lookup
no-index | ?p?g s-range at a gap of 7,999 rows; copy: its run declines it | file | all: nothing
no-index | ?p?g o-range at a gap of 8,000 rows; reference: its run tests it | memory | all: nothing
no-index | ?p?g o-range at a gap of 8,000 rows; reference: its run tests it | file | all: FilePoints pass
no-index | ?p?g o-range at a gap of 7,999 rows; reference: its run declines it | memory | all: nothing
no-index | ?p?g o-range at a gap of 7,999 rows; reference: its run declines it | file | all: FilePoints pass
no-index | ?p?g o-range of 100 features; reference: listed for a count, its slice searched once | memory | all: nothing
no-index | ?p?g o-range of 100 features; reference: listed for a count, its slice searched once | file | all: FilePoints pass
no-index | ?p?g o-set of 3; copy probes: tested, the run's test of their span costing less | memory | all: nothing
no-index | ?p?g o-set of the first and last features; copy probes: declined, their span the run | memory | all: nothing
no-index | ?p?g o-set of 3; copy probes: tested, the run's test of their span costing less | file | all: FilePoints pass
no-index | ?p?g o-set of the first and last features; copy probes: declined, their span the run | file | all: FilePoints pass
no-index | ?p?g o-range of 399 features; copy views: checked whole, the rows found costing more | memory | all: nothing
no-index | ?p?g o-range of 399 features; copy views: checked whole, the rows found costing more | file | all: FilePoints pass
no-index | ?p?g s-set of 6 adjacent products, 3 of them in g1; no-index on file: located as a range | memory | all: MemorySearch lookup
no-index | ?p?g s-set of 6 adjacent products, 3 of them in g1; no-index on file: located as a range | file | all: nothing
no-index | ?p?g s-set of the catalog; indexed views: tested, reading its rows costs more | memory | probes: nothing; probe match, views: MemorySearch lookup | known difference: paths
no-index | ?p?g s-set of the catalog; indexed views: tested, reading its rows costs more | file | probes: nothing; probe match, views: FileLocate lookup | known difference: paths
no-index | s??? o-set of 3 offers; indexed probes and file views: listed | memory | probes: Listing lookup, RunLength pass; probe match, views: MemorySearch lookup | known difference: paths
no-index | s??? o-set of 3 offers; indexed probes and file views: listed | file | probes: Listing lookup, RunLength pass; probe match, views: FilePoints pass, FileSearch lookup | known difference: paths
no-index | s??? o-set of 2,100 offers; listing costs more | memory | probes: Listing pass, RunLength pass; probe match, views: MemorySearch pass | known difference: paths
no-index | s??? o-set of 2,100 offers; listing costs more | file | probes: Listing pass, RunLength pass; probe match, views: FilePoints pass, FileSearch pass | known difference: paths
no-index | ?p?? o-ranges of 3 features each, 193 end to end; copy probes: declined, their searches cost less | memory | all: nothing
no-index | ?p?? o-ranges of 3 features each, 193 end to end; copy probes: declined, their searches cost less | file | all: FilePoints pass
no-index | ?p?? o-ranges of 3 features each, 8 end to end; copy probes: tested on their span | memory | all: nothing
no-index | ?p?? o-ranges of 3 features each, 8 end to end; copy probes: tested on their span | file | all: FilePoints pass
no-index | ?p?? s-ranges of 5 products each; reference probes: declined; copy: tested, or passed | memory | all: MemorySearch lookup
no-index | ?p?? s-ranges of 5 products each; reference probes: declined; copy: tested, or passed | file | all: FileLocate lookup
no-index | s??? o-ranges of 3 offers each; indexed probes and file views: listed, a slice each | memory | probes: Listing lookup, RunLength pass; probe match, views: MemorySearch lookup | known difference: paths
no-index | s??? o-ranges of 3 offers each; indexed probes and file views: listed, a slice each | file | probes: Listing lookup, RunLength pass; probe match, views: FilePoints pass, FileSearch lookup | known difference: paths
copy | ?p?? o-set of 3 | memory | probes: RunDecline lookup, RunLength pass, ServedSearch lookup; probe match, views: ServedSearch lookup | known difference: paths
copy | ?p?? o-set of 3 | file | probes: RunDecline lookup, RunLength pass, ServedSearch lookup; probe match, views: ServedSearch lookup | known difference: paths
copy | ?p?? o-range of 40 features at a gap of 7,999 rows; reference: its run declines it | memory | all: nothing
copy | ?p?? o-range of 40 features at a gap of 7,999 rows; reference: its run declines it | file | all: nothing
copy | ?p?? s-set of 127; indexed views: passed, locating its subjects costs more | memory | probes: RunDecline pass, RunLength pass; probe match, views: ServedLocate pass | known difference: paths
copy | ?p?? s-set of 127; indexed views: passed, locating its subjects costs more | file | probes: RunDecline pass, RunLength pass; probe match, views: ServedLocate pass | known difference: paths
copy | ?p?? p-set of its own predicate | memory | all: nothing
copy | ?p?? p-set of its own predicate | file | all: nothing
copy | ?p?? s-set of 7; indexed probes: the run declines it, its lookups cost less than the test | memory | probes: RunDecline lookup, RunLength pass, ServedLocate lookup; probe match, views: ServedLocate lookup | known difference: paths
copy | ?p?? s-set of 7; indexed probes: the run declines it, its lookups cost less than the test | file | probes: RunDecline lookup, RunLength pass, ServedLocate lookup; probe match, views: ServedLocate lookup | known difference: paths
copy | ?p?? s-set of 8; indexed probes: the run tests it, the test costs less than its lookups | memory | probes: RunDecline pass, RunLength pass; probe match, views: ServedLocate lookup | known difference: paths
copy | ?p?? s-set of 8; indexed probes: the run tests it, the test costs less than its lookups | file | probes: RunDecline pass, RunLength pass; probe match, views: ServedLocate lookup | known difference: paths
copy | ?p?? o-set of 76; reference: listed for a count | memory | probes: RunDecline lookup, RunLength pass, ServedSearch lookup; probe match, views: ServedSearch lookup | known difference: paths
copy | ?p?? o-set of 76; reference: listed for a count | file | probes: RunDecline lookup, RunLength pass, ServedSearch lookup; probe match, views: ServedSearch lookup | known difference: paths
copy | ?p?? o-set of 77; reference: tested, listing costs more | memory | probes: RunDecline lookup, RunLength pass, ServedSearch lookup; probe match, views: ServedSearch lookup | known difference: paths
copy | ?p?? o-set of 77; reference: tested, listing costs more | file | probes: RunDecline lookup, RunLength pass, ServedSearch lookup; probe match, views: ServedSearch lookup | known difference: paths
copy | ?p?? o-set of 77, listing free; reference: listed | memory | probes: RunDecline lookup, RunLength pass, ServedSearch lookup; probe match, views: ServedSearch lookup | known difference: paths
copy | ?p?? o-set of 77, listing free; reference: listed | file | probes: RunDecline lookup, RunLength pass, ServedSearch lookup; probe match, views: ServedSearch lookup | known difference: paths
copy | ?p?? o-set of 5, a row listed 50; reference: searched again past a window's first block | memory | probes: RunDecline lookup, RunLength pass, ServedSearch lookup; probe match, views: ServedSearch lookup | known difference: paths
copy | ?p?? o-set of 5, a row listed 50; reference: searched again past a window's first block | file | probes: RunDecline lookup, RunLength pass, ServedSearch lookup; probe match, views: ServedSearch lookup | known difference: paths
copy | ?p?? o-range of 196 features; reference: listed as its slice | memory | all: nothing
copy | ?p?? o-range of 196 features; reference: listed as its slice | file | all: nothing
copy | ?p?? o-range of 197 features; reference: tested, its slice costs more | memory | all: nothing
copy | ?p?? o-range of 197 features; reference: tested, its slice costs more | file | all: nothing
copy | ?po? s-set of 10 | memory | probes: RunDecline pass, RunLength pass; probe match, views: ServedSearch lookup | known difference: paths
copy | ?po? s-set of 10 | file | probes: RunDecline pass, RunLength pass; probe match, views: ServedSearch lookup | known difference: paths
copy | ?po? s-range | memory | all: nothing
copy | ?po? s-range | file | all: nothing
copy | ??o? s-set of 10, 2 of them of the type | memory | probes: RunDecline pass, RunLength pass; probe match, views: ServedSearch lookup | known difference: paths
copy | ??o? s-set of 10, 2 of them of the type | file | probes: RunDecline pass, RunLength pass; probe match, views: ServedSearch lookup | known difference: paths
copy | ??o? s-range | memory | all: nothing
copy | ??o? s-range | file | all: nothing
copy | ??o? p-set of rdf:type | memory | probes: nothing; probe match, views: ViewListing lookup | known difference: paths
copy | ??o? p-set of rdf:type | file | probes: nothing; probe match, views: ViewListing lookup | known difference: paths
copy | ??o? p-set of rdfs:label: none | memory | probes: nothing; probe match, views: ViewListing lookup | known difference: paths
copy | ??o? p-set of rdfs:label: none | file | probes: nothing; probe match, views: ViewListing lookup | known difference: paths
copy | ??o? p-set of rdf:type and rdfs:label | memory | probes: Listing lookup, Listing pass, RunLength pass; probe match, views: ViewListing lookup | known difference: paths
copy | ??o? p-set of rdf:type and rdfs:label | file | probes: Listing lookup, Listing pass, RunLength pass; probe match, views: ViewListing lookup | known difference: paths
copy | ??o? s-set of 99; no-index in memory: searched, cheaper than the compare | memory | probes: RunDecline pass, RunLength pass; probe match, views: ServedSearch pass | known difference: paths
copy | ??o? s-set of 99; no-index in memory: searched, cheaper than the compare | file | probes: RunDecline pass, RunLength pass; probe match, views: ServedSearch pass | known difference: paths
copy | ??o? s-set of 100; no-index in memory: compared, cheaper than the searches | memory | probes: RunDecline pass, RunLength pass; probe match, views: ServedSearch pass | known difference: paths
copy | ??o? s-set of 100; no-index in memory: compared, cheaper than the searches | file | probes: RunDecline pass, RunLength pass; probe match, views: ServedSearch pass | known difference: paths
copy | ?p?g s-range at a gap of 8,000 rows; copy: its run moves to the base | memory | all: RunToBase lookup
copy | ?p?g s-range at a gap of 8,000 rows; copy: its run moves to the base | file | all: RunToBase lookup
copy | ?p?g wider s-range at a gap of 8,000 rows; copy: its run tests it | memory | probes: RunLength pass, RunToBase pass; probe match, views: RunToBase pass | known difference: paths
copy | ?p?g wider s-range at a gap of 8,000 rows; copy: its run tests it | file | probes: RunLength pass, RunToBase pass; probe match, views: RunToBase pass | known difference: paths
copy | ?p?g s-range at a gap of 7,999 rows; copy: its run declines it | memory | all: nothing
copy | ?p?g s-range at a gap of 7,999 rows; copy: its run declines it | file | all: nothing
copy | ?p?g o-range at a gap of 8,000 rows; reference: its run tests it | memory | probes: nothing; probe match, views: FoundRowsCheck lookup | known difference: paths
copy | ?p?g o-range at a gap of 8,000 rows; reference: its run tests it | file | probes: nothing; probe match, views: FoundRowsCheck pass | known difference: paths
copy | ?p?g o-range at a gap of 7,999 rows; reference: its run declines it | memory | all: FoundRowsCheck lookup
copy | ?p?g o-range at a gap of 7,999 rows; reference: its run declines it | file | all: FoundRowsCheck pass
copy | ?p?g o-range of 100 features; reference: listed for a count, its slice searched once | memory | probes: nothing; probe match, views: FoundRowsCheck lookup | known difference: paths
copy | ?p?g o-range of 100 features; reference: listed for a count, its slice searched once | file | probes: nothing; probe match, views: FoundRowsCheck lookup | known difference: paths
copy | ?p?g o-set of 3; copy probes: tested, the run's test of their span costing less | memory | probes: CopyGapDecline pass, RunLength pass; probe match, views: FoundRowsCheck lookup, ServedSearch lookup | known difference: paths
copy | ?p?g o-set of the first and last features; copy probes: declined, their span the run | memory | probes: CopyGapDecline lookup, FoundRowsCheck lookup, RunLength pass, ServedSearch lookup; probe match, views: FoundRowsCheck lookup, ServedSearch lookup | known difference: paths
copy | ?p?g o-range of 399 features; copy views: checked whole, the rows found costing more | memory | probes: nothing; probe match, views: FoundRowsCheck pass | known difference: paths
copy | ?p?g o-set of 3; copy probes: tested, the run's test of their span costing less | file | probes: CopyGapDecline pass, RunLength pass; probe match, views: FoundRowsCheck lookup, ServedSearch lookup | known difference: paths
copy | ?p?g o-set of the first and last features; copy probes: declined, their span the run | file | probes: CopyGapDecline lookup, FoundRowsCheck lookup, RunLength pass, ServedSearch lookup; probe match, views: FoundRowsCheck lookup, ServedSearch lookup | known difference: paths
copy | ?p?g o-range of 399 features; copy views: checked whole, the rows found costing more | file | probes: nothing; probe match, views: FoundRowsCheck pass | known difference: paths
copy | ?p?g s-set of 6 adjacent products, 3 of them in g1; no-index on file: located as a range | memory | probes: LocatedRowsRead lookup, RunDecline lookup, RunLength pass, ServedLocate lookup; probe match, views: LocatedRowsRead lookup, ServedLocate lookup | known difference: paths
copy | ?p?g s-set of 6 adjacent products, 3 of them in g1; no-index on file: located as a range | file | probes: LocatedRowsRead lookup, RunDecline lookup, RunLength pass, ServedLocate lookup; probe match, views: LocatedRowsRead lookup, ServedLocate lookup | known difference: paths
copy | ?p?g s-set of the catalog; indexed views: tested, reading its rows costs more | memory | probes: nothing; probe match, views: LocatedRowsRead pass, ServedLocate lookup | known difference: paths
copy | ?p?g s-set of the catalog; indexed views: tested, reading its rows costs more | file | probes: nothing; probe match, views: LocatedRowsRead pass, ServedLocate lookup | known difference: paths
copy | s??? o-set of 3 offers; indexed probes and file views: listed | memory | probes: Listing lookup, RunLength pass; probe match, views: MemorySearch lookup | known difference: paths
copy | s??? o-set of 3 offers; indexed probes and file views: listed | file | probes: Listing lookup, RunLength pass; probe match, views: FilePoints pass, ViewListing lookup | known difference: paths
copy | s??? o-set of 2,100 offers; listing costs more | memory | probes: Listing pass, RunLength pass; probe match, views: MemorySearch pass, ViewListing pass | known difference: paths
copy | s??? o-set of 2,100 offers; listing costs more | file | probes: Listing pass, RunLength pass; probe match, views: FilePoints pass, FileSearch pass, ViewListing pass | known difference: paths
copy | ?p?? o-ranges of 3 features each, 193 end to end; copy probes: declined, their searches cost less | memory | probes: RunDecline lookup, RunLength pass, ServedSearch lookup; probe match, views: ServedSearch lookup | known difference: paths
copy | ?p?? o-ranges of 3 features each, 193 end to end; copy probes: declined, their searches cost less | file | probes: RunDecline lookup, RunLength pass, ServedSearch lookup; probe match, views: ServedSearch lookup | known difference: paths
copy | ?p?? o-ranges of 3 features each, 8 end to end; copy probes: tested on their span | memory | probes: RunDecline pass, RunLength pass; probe match, views: ServedSearch lookup | known difference: paths
copy | ?p?? o-ranges of 3 features each, 8 end to end; copy probes: tested on their span | file | probes: RunDecline pass, RunLength pass; probe match, views: ServedSearch lookup | known difference: paths
copy | ?p?? s-ranges of 5 products each; reference probes: declined; copy: tested, or passed | memory | probes: RunLength pass; probe match, views: nothing | known difference: paths
copy | ?p?? s-ranges of 5 products each; reference probes: declined; copy: tested, or passed | file | probes: RunLength pass; probe match, views: nothing | known difference: paths
copy | s??? o-ranges of 3 offers each; indexed probes and file views: listed, a slice each | memory | probes: Listing lookup, RunLength pass; probe match, views: MemorySearch lookup | known difference: paths
copy | s??? o-ranges of 3 offers each; indexed probes and file views: listed, a slice each | file | probes: Listing lookup, RunLength pass; probe match, views: FilePoints pass, ViewListing lookup | known difference: paths
reference | ?p?? o-set of 3 | memory | all: Listing lookup, RunLength pass
reference | ?p?? o-set of 3 | file | probes: Listing lookup, RunLength pass; probe match, views: FilePoints pass, Listing lookup, RunLength pass | known difference: paths
reference | ?p?? o-range of 40 features at a gap of 7,999 rows; reference: its run declines it | memory | all: RunLength lookup
reference | ?p?? o-range of 40 features at a gap of 7,999 rows; reference: its run declines it | file | all: FilePoints pass, RunLength lookup
reference | ?p?? s-set of 127; indexed views: passed, locating its subjects costs more | memory | probes: RunDecline pass, RunLength pass; probe match, view window: MemorySearch pass, RunDecline pass, RunLength pass, ServedLocate pass; view count: MemorySearch pass, ServedLocate pass | known difference: paths
reference | ?p?? s-set of 127; indexed views: passed, locating its subjects costs more | file | probes: RunDecline pass, RunLength pass; probe match, views: FileLocate lookup, ServedLocate pass | known difference: paths
reference | ?p?? p-set of its own predicate | memory | all: nothing
reference | ?p?? p-set of its own predicate | file | all: nothing
reference | ?p?? s-set of 7; indexed probes: the run declines it, its lookups cost less than the test | memory | probes: RunDecline lookup, RunLength pass, ServedLocate lookup; probe match, views: ServedLocate lookup | known difference: paths
reference | ?p?? s-set of 7; indexed probes: the run declines it, its lookups cost less than the test | file | probes: RunDecline lookup, RunLength pass, ServedLocate lookup; probe match, views: ServedLocate lookup | known difference: paths
reference | ?p?? s-set of 8; indexed probes: the run tests it, the test costs less than its lookups | memory | probes: RunDecline pass, RunLength pass; probe match, views: ServedLocate lookup | known difference: paths
reference | ?p?? s-set of 8; indexed probes: the run tests it, the test costs less than its lookups | file | probes: RunDecline pass, RunLength pass; probe match, views: ServedLocate lookup | known difference: paths
reference | ?p?? o-set of 76; reference: listed for a count | memory | probe count, view count: Listing lookup, RunLength pass; probe window, probe chunks, probe match, view window: Listing lookup, Listing pass, Relisting pass, RunLength pass | known difference: reach
reference | ?p?? o-set of 76; reference: listed for a count | file | probe count: Listing lookup, RunLength pass; probe window, probe chunks: Listing lookup, Listing pass, Relisting pass, RunLength pass; probe match, view window: FilePoints pass, Listing lookup, Listing pass, Relisting pass, RunLength pass; view count: FilePoints pass, Listing lookup, RunLength pass | known difference: paths, reach
reference | ?p?? o-set of 77; reference: tested, listing costs more | memory | probe count, view count: Listing lookup, Listing pass, RunLength pass; probe window, probe chunks, probe match, view window: Listing lookup, Listing pass, Relisting pass, RunLength pass | known difference: reach
reference | ?p?? o-set of 77; reference: tested, listing costs more | file | probe count: Listing lookup, Listing pass, RunLength pass; probe window, probe chunks: Listing lookup, Listing pass, Relisting pass, RunLength pass; probe match, view window: FilePoints pass, Listing lookup, Listing pass, Relisting pass, RunLength pass; view count: FilePoints pass, Listing lookup, Listing pass, RunLength pass | known difference: paths, reach
reference | ?p?? o-set of 77, listing free; reference: listed | memory | all: Listing lookup, RunLength pass
reference | ?p?? o-set of 77, listing free; reference: listed | file | probes: Listing lookup, RunLength pass; probe match, views: FilePoints pass, Listing lookup, RunLength pass | known difference: paths
reference | ?p?? o-set of 5, a row listed 50; reference: searched again past a window's first block | memory | probe count, view count: Listing lookup, RunLength pass; probe window, probe chunks, probe match, view window: Listing lookup, Listing pass, Relisting lookup, Relisting pass, RunLength pass | known difference: reach
reference | ?p?? o-set of 5, a row listed 50; reference: searched again past a window's first block | file | probe count: Listing lookup, RunLength pass; probe window, probe chunks: Listing lookup, Listing pass, Relisting lookup, Relisting pass, RunLength pass; probe match, view window: FilePoints pass, Listing lookup, Listing pass, Relisting lookup, Relisting pass, RunLength pass; view count: FilePoints pass, Listing lookup, RunLength pass | known difference: paths, reach
reference | ?p?? o-range of 196 features; reference: listed as its slice | memory | probe count, view count: Listing lookup, RunLength pass; probe window, probe chunks, probe match, view window: Listing lookup, Listing pass, Relisting pass, RunLength pass | known difference: reach
reference | ?p?? o-range of 196 features; reference: listed as its slice | file | probe count: Listing lookup, RunLength pass; probe window, probe chunks: Listing lookup, Listing pass, Relisting pass, RunLength pass; probe match, view window: FilePoints pass, Listing lookup, Listing pass, Relisting pass, RunLength pass; view count: FilePoints pass, Listing lookup, RunLength pass | known difference: paths, reach
reference | ?p?? o-range of 197 features; reference: tested, its slice costs more | memory | all: Listing lookup, Listing pass, RunLength pass
reference | ?p?? o-range of 197 features; reference: tested, its slice costs more | file | probes: Listing lookup, Listing pass, RunLength pass; probe match, views: FilePoints pass, Listing lookup, Listing pass, RunLength pass | known difference: paths
reference | ?po? s-set of 10 | memory | probes: RunDecline pass, RunLength pass; probe match, views: MemorySearch pass | known difference: paths
reference | ?po? s-set of 10 | file | probes: RunDecline pass, RunLength pass; probe match, views: FileLocate lookup | known difference: paths
reference | ?po? s-range | memory | probes: nothing; probe match, views: MemorySearch lookup | known difference: paths
reference | ?po? s-range | file | all: nothing
reference | ??o? s-set of 10, 2 of them of the type | memory | probes: RunDecline pass, RunLength pass; probe match, views: MemorySearch pass | known difference: paths
reference | ??o? s-set of 10, 2 of them of the type | file | probes: RunDecline pass, RunLength pass; probe match, views: FileLocate lookup | known difference: paths
reference | ??o? s-range | memory | probes: nothing; probe match, views: MemorySearch lookup | known difference: paths
reference | ??o? s-range | file | all: nothing
reference | ??o? p-set of rdf:type | memory | probes: nothing; probe match, views: ViewListing lookup, ViewListing pass | known difference: paths
reference | ??o? p-set of rdf:type | file | probes: nothing; probe match, views: FilePoints lookup, ViewListing lookup, ViewListing pass | known difference: paths
reference | ??o? p-set of rdfs:label: none | memory | probes: nothing; probe match, views: ViewListing lookup, ViewListing pass | known difference: paths
reference | ??o? p-set of rdfs:label: none | file | probes: nothing; probe match, views: FilePoints lookup, ViewListing lookup, ViewListing pass | known difference: paths
reference | ??o? p-set of rdf:type and rdfs:label | memory | probes: Listing lookup, Listing pass, RunLength pass; probe match, views: ViewListing lookup, ViewListing pass | known difference: paths
reference | ??o? p-set of rdf:type and rdfs:label | file | probes: Listing lookup, Listing pass, RunLength pass; probe match, views: FilePoints lookup, ViewListing lookup, ViewListing pass | known difference: paths
reference | ??o? s-set of 99; no-index in memory: searched, cheaper than the compare | memory | probes: RunDecline pass, RunLength pass; probe match, views: MemorySearch pass | known difference: paths
reference | ??o? s-set of 99; no-index in memory: searched, cheaper than the compare | file | probes: RunDecline pass, RunLength pass; probe match, views: FileLocate pass, FilePoints lookup | known difference: paths
reference | ??o? s-set of 100; no-index in memory: compared, cheaper than the searches | memory | probes: RunDecline pass, RunLength pass; probe match, views: MemorySearch pass | known difference: paths
reference | ??o? s-set of 100; no-index in memory: compared, cheaper than the searches | file | probes: RunDecline pass, RunLength pass; probe match, views: FileLocate pass, FilePoints lookup | known difference: paths
reference | ?p?g s-range at a gap of 8,000 rows; copy: its run moves to the base | memory | all: nothing
reference | ?p?g s-range at a gap of 8,000 rows; copy: its run moves to the base | file | probes: nothing; probe match, views: FilePoints lookup | known difference: paths
reference | ?p?g wider s-range at a gap of 8,000 rows; copy: its run tests it | memory | all: nothing
reference | ?p?g wider s-range at a gap of 8,000 rows; copy: its run tests it | file | probes: nothing; probe match, views: FilePoints lookup | known difference: paths
reference | ?p?g s-range at a gap of 7,999 rows; copy: its run declines it | memory | all: MemorySearch lookup
reference | ?p?g s-range at a gap of 7,999 rows; copy: its run declines it | file | probes: nothing; probe match, views: FilePoints lookup | known difference: paths
reference | ?p?g o-range at a gap of 8,000 rows; reference: its run tests it | memory | all: Listing lookup, Listing pass, RunLength pass
reference | ?p?g o-range at a gap of 8,000 rows; reference: its run tests it | file | probes: Listing lookup, Listing pass, RunLength pass; probe match, views: FilePoints lookup, Listing lookup, Listing pass, RunLength pass | known difference: paths
reference | ?p?g o-range at a gap of 7,999 rows; reference: its run declines it | memory | all: nothing
reference | ?p?g o-range at a gap of 7,999 rows; reference: its run declines it | file | all: FilePoints lookup
reference | ?p?g o-range of 100 features; reference: listed for a count, its slice searched once | memory | probe count, view count: Listing lookup, RunLength pass; probe window, probe chunks, probe match, view window: Listing lookup, Listing pass, Relisting pass, RunLength pass | known difference: reach
reference | ?p?g o-range of 100 features; reference: listed for a count, its slice searched once | file | probe count: Listing lookup, RunLength pass; probe window, probe chunks: Listing lookup, Listing pass, Relisting pass, RunLength pass; probe match, view window: FilePoints lookup, Listing lookup, Listing pass, Relisting pass, RunLength pass; view count: FilePoints lookup, Listing lookup, RunLength pass | known difference: paths, reach
reference | ?p?g o-set of 3; copy probes: tested, the run's test of their span costing less | memory | all: Listing lookup, RunLength pass
reference | ?p?g o-set of the first and last features; copy probes: declined, their span the run | memory | all: Listing lookup, RunLength pass
reference | ?p?g o-set of 3; copy probes: tested, the run's test of their span costing less | file | probes: Listing lookup, RunLength pass; probe match, views: FilePoints lookup, Listing lookup, RunLength pass | known difference: paths
reference | ?p?g o-set of the first and last features; copy probes: declined, their span the run | file | probes: Listing lookup, RunLength pass; probe match, views: FilePoints lookup, Listing lookup, RunLength pass | known difference: paths
reference | ?p?g o-range of 399 features; copy views: checked whole, the rows found costing more | memory | all: Listing lookup, Listing pass, RunLength pass
reference | ?p?g o-range of 399 features; copy views: checked whole, the rows found costing more | file | probes: Listing lookup, Listing pass, RunLength pass; probe match, views: FilePoints lookup, Listing lookup, Listing pass, RunLength pass | known difference: paths
reference | ?p?g s-set of 6 adjacent products, 3 of them in g1; no-index on file: located as a range | memory | probes: LocatedRowsRead lookup, RunDecline lookup, RunLength pass, ServedLocate lookup; probe match, views: LocatedRowsRead lookup, ServedLocate lookup | known difference: paths
reference | ?p?g s-set of 6 adjacent products, 3 of them in g1; no-index on file: located as a range | file | probes: LocatedRowsRead lookup, RunDecline lookup, RunLength pass, ServedLocate lookup; probe match, views: LocatedRowsRead lookup, ServedLocate lookup | known difference: paths
reference | ?p?g s-set of the catalog; indexed views: tested, reading its rows costs more | memory | probes: nothing; probe match, views: LocatedRowsRead pass, MemorySearch lookup, ServedLocate lookup | known difference: paths
reference | ?p?g s-set of the catalog; indexed views: tested, reading its rows costs more | file | probes: nothing; probe match, views: FileLocate lookup, LocatedRowsRead pass, ServedLocate lookup | known difference: paths
reference | s??? o-set of 3 offers; indexed probes and file views: listed | memory | probes: Listing lookup, RunLength pass; probe match, views: MemorySearch lookup | known difference: paths
reference | s??? o-set of 3 offers; indexed probes and file views: listed | file | probes: Listing lookup, RunLength pass; probe match, views: FilePoints pass, ViewListing lookup | known difference: paths
reference | s??? o-set of 2,100 offers; listing costs more | memory | probes: Listing pass, RunLength pass; probe match, views: MemorySearch pass, ViewListing pass | known difference: paths
reference | s??? o-set of 2,100 offers; listing costs more | file | probes: Listing pass, RunLength pass; probe match, views: FilePoints pass, FileSearch pass, ViewListing pass | known difference: paths
reference | ?p?? o-ranges of 3 features each, 193 end to end; copy probes: declined, their searches cost less | memory | all: Listing lookup, RunLength pass
reference | ?p?? o-ranges of 3 features each, 193 end to end; copy probes: declined, their searches cost less | file | probes: Listing lookup, RunLength pass; probe match, views: FilePoints pass, Listing lookup, RunLength pass | known difference: paths
reference | ?p?? o-ranges of 3 features each, 8 end to end; copy probes: tested on their span | memory | all: Listing lookup, RunLength pass
reference | ?p?? o-ranges of 3 features each, 8 end to end; copy probes: tested on their span | file | probes: Listing lookup, RunLength pass; probe match, views: FilePoints pass, Listing lookup, RunLength pass | known difference: paths
reference | ?p?? s-ranges of 5 products each; reference probes: declined; copy: tested, or passed | memory | probes: MemorySearch lookup, RunDecline lookup, RunLength pass; probe match, views: MemorySearch lookup | known difference: paths
reference | ?p?? s-ranges of 5 products each; reference probes: declined; copy: tested, or passed | file | probes: FileLocate lookup, RunDecline lookup, RunLength pass; probe match, views: FileLocate lookup | known difference: paths
reference | s??? o-ranges of 3 offers each; indexed probes and file views: listed, a slice each | memory | probes: Listing lookup, RunLength pass; probe match, views: MemorySearch lookup | known difference: paths
reference | s??? o-ranges of 3 offers each; indexed probes and file views: listed, a slice each | file | probes: Listing lookup, RunLength pass; probe match, views: FilePoints pass, ViewListing lookup | known difference: paths
";
