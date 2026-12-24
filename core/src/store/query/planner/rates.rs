//! The rates the keep planner prices its questions at, and the sizes where
//! they change, each in the unit its name gives: most in rows of the pass or
//! test its lookup is weighed against. Each comes from its own measurement,
//! so the rates are not interchangeable.

// ── A served view (`query/served/keep.rs`) ──────────────────────────────

/// What testing every row a served view covers costs whatever its rows, in
/// rows of the pass: setting up the column's read and building the test.
pub(super) const PASS_FIXED_ROWS: usize = 8192;

/// What one code of a set costs searched in the view's run, in rows of the
/// pass: a binary search of the run for each of its bounds, through the
/// copy's probes. Over sets of 128 to 4,096 codes counted, a code cost 94 to
/// 164 rows of the pass on BSBM-10K's `index:posg` run of
/// `bsbm:productFeature` (212,342 rows) and 68 to 90 on a generated store's
/// run of 31,776, in memory and on file.
pub(super) const SEARCHED_CODE_ROWS: usize = 128;

/// What one subject costs located in the base, in rows of the pass: binary
/// searches of the subject-sorted base for it and each column the view pins
/// next in base order, its rows then read off the base as a view in base
/// order (a column pinned past those read at the rows, weighed apart:
/// [`CHECKED_ROW_ROWS`]). Over sets of 128 to 4,096 subjects counted, a
/// subject cost 58 to 84 rows of the pass on BSBM-10K's `index:posg` run of
/// `bsbm:productFeature` (212,342 rows, about 21 a subject) and 86 to 112
/// on a generated store's run of 31,776, in memory and on file, and up to
/// 148 on a by-reference index's runs.
pub(super) const LOCATED_CODE_ROWS: usize = 128;

/// What one row of a located subject's run costs checked, in rows of the
/// pass: the codes the view pins past the base's prefix (a bound graph)
/// read off the base at the row. The runs hold the subjects' rows in every
/// graph, kept or not, so their reads are weighed against the pass apart
/// from the subjects' searches. On predicates of 20,096 and 200,096 rows in
/// the default graph, whose kept subjects held 17 to 32,784 rows of them in
/// another graph too, a row read cost 1.1 to 1.6 rows of the pass on file
/// and 0.3 to 0.6 in memory.
pub(super) const CHECKED_ROW_ROWS: usize = 3;

// ── A served view's pending run (`query/served.rs`) ─────────────────────

/// What a row a lookup found over a pending run costs checked alone, in
/// rows of the run's whole check, in memory: the graph compared over each
/// run found as over the whole run. Over ranges finding 10 to 99% of
/// BSBM-10K's `index:posg` run of `bsbm:productFeature` (212,342 rows)
/// under one of four graphs, a row found cost 0.85 to 1.0 rows of the whole
/// check.
pub(super) const FOUND_ROW_ROWS_IN_MEMORY: u64 = 1;

/// What a row a lookup found over a pending run costs checked alone, in
/// rows of the run's location, on file: the residual columns read at each
/// row found, point by point, where the location reads the run's rows by
/// range. Over ranges finding 6 to 99% of that run, a row found cost 2.5 to
/// 4.7 rows of the location, the two costing alike at about 63,000 rows
/// found (30%).
pub(super) const FOUND_ROW_ROWS_ON_FILE: u64 = 3;

/// What a run a lookup found over a pending run costs checked alone, beside
/// its rows, in rows of the run's whole check or location: a compare set up
/// over it in memory, its reads on file. Over sets of 1,024 and 1,722 codes
/// spread over that run (a run each), a run cost about 46 rows on file and
/// 54 to 65 in memory.
pub(super) const FOUND_RUN_ROWS: u64 = 48;

/// What one code of a set costs beyond its search ([`SEARCHED_CODE_ROWS`])
/// over a run whose rows are pending, in rows of the pass: the check of the
/// rows its search finds (the graph compared in memory, the residual
/// columns read on file), where a pass finds the run's rows once. On that
/// run under one of four graphs (20 rows a code), a set's searches and
/// checks cost as much as the pass at 1,350 to 1,650 codes spread over it,
/// counted, windowed or read whole, in memory and on file, where the
/// searches alone would have at 1,722: 160 rows a code.
pub(super) const PENDING_CODE_ROWS: usize = 32;

// ── A located run (`query/located/keep.rs`, `keep/decline.rs`) ──────────

/// What the general match's search of a keep costs, in rows of a located
/// run's test of it, a search being a set's code or a range's bounds found
/// in the view's run that the keep's slot orders (a copy index's run, or
/// the subject-sorted quad table a reference run's rows come from), against
/// the run reading the slot at each row. On BSBM's predicate runs of 305 to
/// 69,862 rows, the test of a run's first and last objects cost 1.3 times
/// their search at 305 rows, 3.2 to 4.4 times at 1,980 and 9.7 to 34
/// times at 21,153, and a test of one subject on a reference run 6.4 times
/// its search at 305 rows on file. At 64 rows a search, no measured keep
/// the run tests costs more than the general match. Rechecked once the
/// in-memory pass read its rows in batches, over the subject keeps of
/// predicate-bound probes on BSBM-10K, a 1M-quad generated store and a
/// tree, each with by-reference indexes, in memory and on file (468
/// reads): at 32, 16 and 0 rows a search, they took 5%, 17% and 19% longer
/// in all.
pub(super) const SEARCHED_TEST_ROWS: u64 = 64;

/// What the general match's location of a subject costs, in rows of a
/// located run's test of it: its rows found in the subject-sorted base and
/// read off it in base order (`served/keep.rs`), against the run reading
/// its subjects at each row. On BSBM-10K's `index:posg` runs of
/// `rdfs:label` (21,153 rows, one a subject) and `bsbm:productFeature`
/// (212,342, about 21 a subject), in memory
/// and on file, counted or read, the run's test of a subject set cost 0.3
/// to 0.9 times the location at 41 and 52 rows a subject, and 1.02 to 2.2
/// times at 165 and 207; at 64 rows a subject, no measured set the run
/// tests costs more than the general match.
pub(super) const LOCATED_TEST_ROWS: u64 = 64;

/// What the general match's serve of a set on the slot a copy index's gap
/// run sorts costs before its searches, in rows of the run's test of the
/// set's span: the view of the run it builds, whose rows are pending, and
/// its read of the rows its searches find (`served/keep.rs`). Over two copy
/// stores, one predicate's 200,000 rows in 8 graphs (1,000 objects of 200
/// rows) and BSBM-10K's `bsbm:productFeature` in 4 (212,342 rows, about 20
/// an object), sets of 2 to 1,600 objects, counted and read, in memory and
/// on file (296 reads), cost the general match about 6 µs in memory and
/// 9 µs on file before their searches, then about 1.1 µs a code in memory
/// and 0.8 µs a code and 6 ns a row found on file, against the run's test
/// at 2.7 to 3.1 ns a row of the first store's span and 5.7 to 12.3 ns of
/// the second's. At 2,048 rows, with [`SEARCHED_TEST_ROWS`] a code and
/// [`FOUND_ROW_TEST_ROWS`] a row found, no read took 15% (and 2 µs) longer
/// than under the statistics' decline this replaces, and all took 0.39
/// times as long (geometric mean); any cost from 1,024 to 8,192 rows held
/// that bound, 512 did not.
pub(super) const GAP_SERVE_TEST_ROWS: u64 = 2048;

/// What the general match's check of a row its searches find on a copy
/// index's gap run costs, in rows of the run's test: the row read where its
/// search found it and its graph checked. On the reads of
/// [`GAP_SERVE_TEST_ROWS`], a row found cost about 6 ns on file and little
/// in memory, against the run's test at 2.7 to 12.3 ns a row of a span;
/// any price from 2.5 rows held that bound, while at 2 sets of 200 objects
/// spread over half the first store's run declined where the test cost
/// about a fifth less.
pub(super) const FOUND_ROW_TEST_ROWS: u64 = 3;

/// What one row of the quad table sorted by subject costs checked, in rows
/// of a located run's test: a copy index's run moved to a subject range's
/// rows there reads the quad table's column of each slot its pattern binds
/// over them, against the run reading its subjects at each row. Over runs
/// of 1,000 to 64,000 rows of a store of 4.6 million quads, by copy, in
/// memory and on file, counted or read, a row moved to cost 0.5 to 4.8 ns,
/// by how the predicate column runs there, and a row of the run's test 0.9
/// to 1.9 ns: on the costliest column, a range of a fifth of the run's rows
/// took as long as the test. At 6 rows a row and [`MOVED_RUN_FIXED_ROWS`]
/// more, no measured range that moves takes longer than the test.
pub(super) const BASE_ROW_TEST_ROWS: u64 = 6;

/// What moving a run costs beyond its range's rows, in rows of its test:
/// the quad table's two searches of the range and the run set up again over
/// its rows. On runs of 1,000 rows, a move to 18 to 25 rows took 1.7 to 2.0
/// µs, against 2.3 to 2.5 for the run's test, whose rows cost about 1 ns
/// each: the move's own cost exceeds the test's by about 400 of them.
pub(super) const MOVED_RUN_FIXED_ROWS: u64 = 512;

// ── In memory (`query/keep/memory/mod.rs`) ──────────────────────────────

/// Rows a decode reads per selected row, at most, for a piece to be decoded
/// and compared rather than have its selected rows read through the column's
/// probe: a row read so costs as much as decoding many rows, so ids sparser
/// than this are cheaper read in place. A run-end piece has its own cut-off
/// ([`RUN_END_DECODE_ROWS_PER_ID`]). Rechecked once the probed rows were read
/// in one batched read: at 8 rows a selected row, BSBM-10K's predicate-bound
/// keeps on the objects of `dc:publisher` without an index, over bit-packed
/// pieces, took 6 to 15% more time.
pub(crate) const KEEP_DECODE_ROWS_PER_ID: usize = 16;

/// [`KEEP_DECODE_ROWS_PER_ID`] for a run-end piece: the probe's batched read
/// finds the selected rows' runs among the ends of the span's runs, where a
/// decode writes out every row of the span. At 8 rows a selected row, the
/// one cut-off below 16 measured, BSBM-10K's predicate-bound subject keeps
/// with by-reference indexes, over run-end pieces, took 16% less time in all
/// and up to 53% less a read, though more instructions (16% more for one): a
/// decode's time goes to the rows it writes.
pub(crate) const RUN_END_DECODE_ROWS_PER_ID: usize = 8;

/// Decoded rows of an in-memory pass that cost one probe read, the unit its
/// searches are weighed in (`searches_cost_less`): a pass over more than
/// `SCATTERED_POINT_READ_MAX_ROWS` rows decodes them a piece at a time.
/// Over runs of 384 to 1,536 rows, any rate from 4 to 64 rows a read priced
/// the pass within 1.5% of the best forced choice once its fixed cost
/// ([`DECODED_PASS_FIXED_READS`]) was counted.
pub(super) const DECODED_ROWS_PER_READ: usize = 16;

/// What an in-memory pass over at most `SCATTERED_POINT_READ_MAX_ROWS`
/// rows, which reads them through the probe, costs whatever its rows, in
/// probe reads: the keep waits on the view, then the view's first read sets
/// the pass up and admits its rows. On subject-bound views kept to a set
/// (runs of 1 to 240 rows of BSBM-10K, a 1M-quad generated store, a tree
/// and a generated store of wider subjects; 276 reads), such a pass over 3
/// rows took about 8,500 instructions more than a search for one code, its
/// rows' read and test 1,000 of them (callgrind), and over runs of 1 to 22
/// rows 1.2 to 2.1 µs more. Counting 32 to 96 reads made those reads 5%
/// faster in all, and 64 made those over runs of at most 37 rows 18%
/// faster.
pub(super) const PROBED_PASS_FIXED_READS: usize = 64;

/// What an in-memory pass over more rows, which decodes them, costs
/// whatever its rows, in probe reads. Over runs of 384 to 1,536 rows of a
/// generated store (120 reads), it cost 3.0 to 5.9 µs more than a search
/// for one code; counting 320 to 512 reads made those reads 17% faster,
/// within 1% of the best forced choice.
pub(super) const DECODED_PASS_FIXED_READS: usize = 384;

/// What one code of a set costs searched in the whole of a sorted column,
/// in probe reads, against a pass over an id list: the column's encoding
/// searched for its bounds
/// ([`SortedColumn::runs`](crate::store::query::keep::SortedColumn::runs)),
/// whatever the column's length. On a BSBM-shaped base of 3.37 M rows, a
/// subject cost 0.29 to 0.33 µs searched so, where a pass over the 209,207
/// rows of a predicate's id list cost 0.61 to 0.71 ms: 5 to 7 probe reads at
/// the pass's [`DECODED_ROWS_PER_READ`] rows a read. Measured while run-end
/// pieces were decoded down to one selected row in 16: probed now below one
/// in [`RUN_END_DECODE_ROWS_PER_ID`], such a pass over a run-end column costs
/// less, so near the break-even a search may be picked where the pass is now
/// faster.
pub(super) const WHOLE_COLUMN_SEARCH_READS: usize = 8;

// ── On file (`query/keep/file.rs`) ──────────────────────────────────────

/// The rows read point by point one code of a subject set located costs as
/// much as: locating a code is two binary searches over the mapped chunk
/// metadata, whatever the selection, and a point read costs a little a row.
/// Point reads are what a declined location leaves on a selection of at
/// most [`POINT_KEEP_MAX_ROWS`] rows sparse in its splits. Over windows of
/// 10 to 300 rows on the seven stores at [`PASS_SETUP_CODES`], kept to sets
/// of 2 to 256 codes, the 616 reads priced so (counts and whole reads) took
/// 1.7% longer in all than the faster choice in each.
#[cfg(feature = "file-io")]
pub(super) const POINT_ROWS_PER_CODE: usize = 16;

/// What a pass costs before its rows, in codes located: setting up the read
/// of the splits a selection touches. A pass is what a declined location
/// leaves on a selection too large or too dense for point reads. With
/// [`SPLIT_ROWS_PER_CODE`] and [`PARALLEL_ROWS_PER_CODE`], fitted together
/// to 945 reads on seven stores of 300,000 to 4.6 M rows: BSBM-10K, a
/// BSBM-shaped base, a store of 1 M subjects, generated stores of hubs and
/// of wide subjects, and one of six rows a subject, by copy and by
/// reference. The reads were counts, windows of 10 rows and whole reads of
/// selections holding 1% to all of a store's subjects, kept to sets of 4
/// codes to all of them; priced so, they took 3.9% longer in all than the
/// faster choice in each. There a located code cost about 200 ns, and the
/// cheapest pass 14 µs, over 2,200 rows of the store of hubs.
#[cfg(feature = "file-io")]
pub(super) const PASS_SETUP_CODES: usize = 64;

/// The rows of a split, as those stores' files split: the scan cuts the
/// writer's leaves of 262,144 rows into three even splits, each at most its
/// ideal 100,000 rows. A pass over a range of at most this many rows reads
/// one split, on one worker. Past it, the splits read in parallel
/// ([`PARALLEL_ROWS_PER_CODE`]). An id list's rows may lie in several
/// splits, so they read in parallel sooner than this prices.
#[cfg(feature = "file-io")]
pub(super) const SPLIT_PASS_ROWS: usize = 87_382;

/// The rows of a selection's first [`SPLIT_PASS_ROWS`] whose pass costs as
/// much as locating one code. On those stores a pass within one split cost
/// 2.4 to 16 ns a row in all, its setup included.
#[cfg(feature = "file-io")]
pub(super) const SPLIT_ROWS_PER_CODE: usize = 24;

/// The rows past a selection's first [`SPLIT_PASS_ROWS`] whose pass costs
/// as much as locating one code. Their splits read on the runtime's
/// workers, four where measured; a pass over many splits cost 0.1 to 1.8 ns
/// a row in all.
#[cfg(feature = "file-io")]
pub(super) const PARALLEL_ROWS_PER_CODE: usize = 128;

/// The most selected rows a keep tests by point reads at the rows rather
/// than a pass over the splits holding them
/// ([`kept_point_ids`](crate::store::scan::file_reads::kept_point_ids)).
#[cfg(feature = "file-io")]
pub(super) const POINT_KEEP_MAX_ROWS: usize = 4096;

// ── A reference run's set, listed (`query/located/listed.rs`) ───────────

/// What one code of a set keep costs listed on a reference run, in rows of
/// the run's test: a search of the kept slot's reference index for the
/// code's run, and the read of its row ids. On a tree's and BSBM's
/// predicate runs of 10,000 to 336,255 rows, kept to 1 to 16,384 of their
/// objects, a code cost 150 ns listed in memory and 245 ns on file, where
/// the test cost 3.9 to 15 ns a row (4.3 at least on file): 39 and 57 rows
/// of the cheapest test, 26 and 34 of the median one.
pub(super) const LISTED_CODE_TEST_ROWS: u64 = 64;

/// What one row a code's run lists costs, in rows of the run's test: its
/// row id merged with the other codes', and checked by id against the
/// run's pattern. On the same runs a row listed cost 12 to 14 ns, 2 to 4
/// rows of the cheapest test; rows a code lists one to a few, apart in the
/// quad table, cost up to 55 ns, and one long run's as little as 5 ns. At
/// the least of those, a set lists while its rows are fewer than about
/// half those its test reads ([`listing_costs_less`]).
///
/// [`listing_costs_less`]: super::rules::listing_costs_less
pub(super) const LISTED_ROW_TEST_ROWS: u64 = 2;

/// The search from which a listing takes the codes not yet searched to list
/// as many rows each as those searched did ([`listing_pays`]): before it, a
/// long run among the first codes would end a listing the others make cheap;
/// from it, a set of runs too long to list ends at that search rather than
/// near its last, where the rows listed alone would show it.
///
/// [`listing_pays`]: super::rules::listing_pays
pub(super) const PROJECTED_SEARCHES: usize = 16;

// ── A view's set, listed (`query/located/listed.rs`) ────────────────────

/// What one code of a set keep costs listed for a view, in rows of the
/// view's pass: a search of the kept slot's own index for the code's run,
/// and the read of its row ids. On stores of 200,000 and 2,000,000 rows,
/// their whole, subject, graph and served views kept to 1 to 4,096 objects
/// or predicates listing 1 to 64 rows each (copies and references, built in
/// memory, on file and read into memory from file), a code cost 210 to 440
/// ns listed, where the pass cost 1.0 to 2.4 ns a row over a whole or graph
/// view and 1.6 to 5.0 over a subject's or a served run: 70 to 400 rows of
/// it.
pub(super) const VIEW_LISTED_CODE_ROWS: u64 = 256;

/// What one row a code's run lists costs a view, in rows of its pass: its
/// row id read, merged with the other codes' and the view's rows, and the
/// kept view's count or read of it by id. On the same views a row listed
/// cost 18 to 27 ns, 4 to 21 rows of the pass. Of the rates tried, 256 and
/// 12 lost the least against always taking the faster path, 0.7% to 2.3%
/// over 664 and 996 views and sets in three runs, where 320 and 12 lost
/// 1.8% to 4.8%: views of 2,000,000 rows kept to 4,096 codes listing 16
/// rows each lie between the two, listed faster on some stores and passed
/// on others. Always passing took 4.4 to 5.2 times as long.
pub(super) const VIEW_LISTED_ROW_ROWS: u64 = 12;

/// What an unserved view's pass costs before its first row, over what its
/// listing does, in rows of the pass: the keep's test and zone checks
/// built, against the listing's index looked up. On subject, subject and
/// graph, and graph views of 4 to 16,000 rows in a store of 264,000
/// (copies and references, built in memory and read into memory from
/// file), the pass cost 2.7 to 4.0 µs over 8 rows and 1.3 to 1.5 ns a row
/// more, the listing 1.7 to 2.4 µs for its first code. Of the fixed costs
/// tried, 2,048 lost the least against always taking the faster path, 5.9%
/// over 2,196 views and sets, where a served pass's 8,192
/// ([`PASS_FIXED_ROWS`]) lost 9.3%: it listed 30 codes for a view of a few
/// hundred rows, which lists faster only to 2 to 8. On file, where only
/// views of more than 4,096 rows list, 2,048 and 8,192 lost alike, and the
/// views the rates above were measured on take the same paths under
/// either, within 0.1%.
pub(super) const VIEW_PASS_FIXED_ROWS: u64 = 2048;
