//! Each predicate's rows, distinct subjects and distinct objects (VoID's
//! `void:triples`, `void:distinctSubjects` and `void:distinctObjects` per
//! property partition, counted over quads), exact, counted when a
//! Dictionary-layout store is built. A view whose matches bind a predicate
//! reports them as its `s` and `o` distinct counts, for join planners
//! ([`ViewStatistics::distinct_counts`](crate::ViewStatistics::distinct_counts)),
//! and as its rows a match of it alone whose rows are still to be compared
//! or filtered. A file carries them in its optional `stats:predicates` child.

use std::num::NonZeroUsize;
use std::sync::Arc;

use vortex_array::arrays::{ChunkedArray, PrimitiveArray, StructArray};
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, IntoArray, VortexSessionExecute};
use vortex_buffer::Buffer;

use crate::error::Result;
use crate::io::container::{
    self, NativeComponentSource, NativeComponentWrite, StoreComponentDescriptor, StoreComponentRole,
};
use crate::session::VORTEX_SESSION;
use crate::store::array::{field_as, subject_sorted};
use crate::store::layouts::dictionary::QuadCodes;
use crate::store::read::chunks::extract_codes;
use crate::store::schema::{self, TermCode};

/// One predicate's counts over the quads that hold it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct PredicateCounts {
    /// The quads with this predicate.
    pub(crate) rows: u64,
    /// The distinct subjects of those quads.
    pub(crate) subjects: u64,
    /// The distinct objects of those quads.
    pub(crate) objects: u64,
}

/// Every predicate's [`PredicateCounts`], by the predicate's code, for every
/// predicate the store's quads hold.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct PredicateStats {
    /// The predicates' codes, strictly ascending.
    codes: Vec<TermCode>,
    /// `codes[i]`'s counts.
    counts: Vec<PredicateCounts>,
}

impl PredicateStats {
    /// The counts of the quads whose code columns are `s`, `p` and `o`, in
    /// `(s, p, o, g)` order, each quad once: a predicate's subjects are its
    /// runs of one `(s, p)` pair, adjacent in that order; its objects the
    /// distinct `(p, o)` pairs, sorted out of it.
    pub(crate) fn of_sorted_codes(s: &[TermCode], p: &[TermCode], o: &[TermCode]) -> Self {
        let mut tally = PredicateTally::default();
        for row in 0..p.len() {
            let pair_starts = row == 0 || (s[row], p[row]) != (s[row - 1], p[row - 1]);
            tally.add_row(p[row], pair_starts);
        }
        for (code, objects) in distinct_pairs(p, o) {
            tally.add_objects(code, objects);
        }
        tally.finish()
    }

    /// The counts of the quads whose code columns are `s`, `p` and `o`, in
    /// any order, each quad once: a predicate's subjects and objects are its
    /// distinct `(p, s)` and `(p, o)` pairs, sorted out of them.
    pub(crate) fn of_unsorted_codes(s: &[TermCode], p: &[TermCode], o: &[TermCode]) -> Self {
        let mut tally = PredicateTally::default();
        for &code in p {
            tally.add_row(code, false);
        }
        for (code, subjects) in distinct_pairs(p, s) {
            tally.add_subjects(code, subjects);
        }
        for (code, objects) in distinct_pairs(p, o) {
            tally.add_objects(code, objects);
        }
        tally.finish()
    }

    /// The counts of `rows`, Dictionary-layout quad rows, each quad once:
    /// [`of_sorted_codes`](Self::of_sorted_codes) when their `s` column's
    /// stamp says they are in `(s, p, o, g)` order, else
    /// [`of_unsorted_codes`](Self::of_unsorted_codes).
    pub(crate) fn of_rows(rows: &ArrayRef) -> Result<Self> {
        let sorted = subject_sorted(rows);
        let [s, p, o]: [Buffer<TermCode>; 3] =
            extract_codes(rows.clone(), &[schema::COL_S, schema::COL_P, schema::COL_O])?
                .try_into()
                .unwrap_or_else(|_| unreachable!("one buffer per column"));
        Ok(if sorted {
            Self::of_sorted_codes(&s, &p, &o)
        } else {
            Self::of_unsorted_codes(&s, &p, &o)
        })
    }

    /// The counts of a build's code columns, in `(s, p, o, g)` order
    /// ([`of_sorted_codes`](Self::of_sorted_codes)).
    pub(crate) fn of_codes(codes: &QuadCodes) -> Self {
        Self::of_sorted_codes(&codes.s, &codes.p, &codes.o)
    }

    /// The counts of the predicate with `code`; `None` for a code no quad
    /// holds as its predicate.
    pub(crate) fn get(&self, code: TermCode) -> Option<PredicateCounts> {
        let at = self.codes.binary_search(&code).ok()?;
        Some(self.counts[at])
    }

    /// The counts as the `stats:predicates` child holds them: one row per
    /// predicate, in code order, a `u64` column per count beside its code.
    pub(crate) fn to_array(&self) -> Result<ArrayRef> {
        let column = |values: Vec<u64>| {
            PrimitiveArray::new(Buffer::from(values), Validity::NonNullable).into_array()
        };
        let counts =
            |count: fn(&PredicateCounts) -> u64| column(self.counts.iter().map(count).collect());
        Ok(StructArray::try_new(
            COLUMNS.into(),
            vec![
                column(self.codes.clone()),
                counts(|c| c.rows),
                counts(|c| c.subjects),
                counts(|c| c.objects),
            ],
            self.codes.len(),
            Validity::NonNullable,
        )?
        .into_array())
    }

    /// The root's optional `stats:predicates` component over `source`, whose
    /// one chunk is [`to_array`](Self::to_array)'s, written as an index
    /// child is (`child_strategy`) at the writer's `concurrency`.
    pub(crate) fn write_component(
        source: Arc<dyn NativeComponentSource>,
        concurrency: Option<NonZeroUsize>,
    ) -> Result<NativeComponentWrite> {
        let dtype = Self::dtype();
        let strategy = container::child_strategy(&dtype, concurrency);
        let descriptor = StoreComponentDescriptor {
            name: container::PREDICATE_COUNTS_NAME.into(),
            role: StoreComponentRole::Other,
            implementation: container::PREDICATE_COUNTS_IMPLEMENTATION.into(),
            version: container::PREDICATE_COUNTS_VERSION,
            required: false,
            sorted: true,
            bracketed_iris: false,
            sections: None,
            dtype,
            rules: Default::default(),
        };
        Ok(NativeComponentWrite::new(descriptor, source, strategy)?)
    }

    /// The dtype of [`to_array`](Self::to_array)'s arrays.
    pub(crate) fn dtype() -> DType {
        let column = DType::Primitive(PType::U64, Nullability::NonNullable);
        DType::Struct(
            vortex_array::dtype::StructFields::new(
                COLUMNS.into(),
                vec![column.clone(), column.clone(), column.clone(), column],
            ),
            Nullability::NonNullable,
        )
    }

    /// The counts a `stats:predicates` child holds of a quad table of
    /// `quad_rows` rows, read whole through its `reader`; `None` for a child
    /// of another shape ([`from_array`](Self::from_array)) or that counts
    /// other rows: each quad holds one predicate, so the predicates' rows sum
    /// to the table's.
    pub(crate) async fn from_child_reader(
        reader: vortex_layout::LayoutReaderRef,
        quad_rows: u64,
    ) -> Result<Option<Self>> {
        if reader.dtype() != &Self::dtype() {
            return Ok(None);
        }
        let chunks = crate::io::read::scan_reader_chunks(reader).await?;
        let stats = Self::from_array(ChunkedArray::try_new(chunks, Self::dtype())?.into_array())?;
        Ok(stats.filter(|stats| {
            let counted = stats
                .counts
                .iter()
                .try_fold(0u64, |sum, counts| sum.checked_add(counts.rows));
            counted == Some(quad_rows)
        }))
    }

    /// The counts an array of [`to_array`](Self::to_array)'s shape holds;
    /// `None` for another shape, or for rows no writer of that shape writes
    /// (codes out of order, a count past its rows), which a reader skips.
    pub(crate) fn from_array(array: ArrayRef) -> Result<Option<Self>> {
        if array.dtype() != &Self::dtype() {
            return Ok(None);
        }
        let mut ctx = VORTEX_SESSION.create_execution_ctx();
        let table = array.execute::<StructArray>(&mut ctx)?;
        let [codes, rows, subjects, objects] = COLUMNS
            .map(|name| field_as::<PrimitiveArray>(&table, name, &mut ctx))
            .into_iter()
            .collect::<Result<Vec<_>>>()?
            .try_into()
            .unwrap_or_else(|_| unreachable!("one array per column"));
        let codes = codes.as_slice::<u64>().to_vec();
        let counts: Vec<PredicateCounts> = (0..codes.len())
            .map(|at| PredicateCounts {
                rows: rows.as_slice::<u64>()[at],
                subjects: subjects.as_slice::<u64>()[at],
                objects: objects.as_slice::<u64>()[at],
            })
            .collect();
        let ascending = codes.windows(2).all(|pair| pair[0] < pair[1]);
        let counted = counts
            .iter()
            .all(|c| (1..=c.rows).contains(&c.subjects) && (1..=c.rows).contains(&c.objects));
        Ok((ascending && counted).then_some(Self { codes, counts }))
    }
}

/// The predicate every row of a view holds, by its counts: they bound the
/// view's rows and their distinct subjects and objects, and count them when
/// the view holds every quad with the predicate, its rows still to be
/// compared or filtered.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct HeldPredicate {
    /// The predicate's counts over every quad with it.
    pub(crate) counts: PredicateCounts,
    /// Whether the counts count the view's rows: they are every quad with
    /// the predicate, a match binding it alone over every base row (its
    /// graph free or every base quad's) that left a compare or filter to
    /// run. An index's run counts a match it answers, as does a compare run
    /// as the view matched. A view narrowing one holds some of them.
    pub(crate) counted: bool,
}

impl HeldPredicate {
    /// The view's rows, when the counts count them.
    pub(crate) fn counted_rows(self) -> Option<usize> {
        self.counted
            .then(|| usize::try_from(self.counts.rows).unwrap_or(usize::MAX))
    }

    /// The predicate as a view narrowing this one's rows holds it: some of
    /// its quads.
    pub(crate) fn narrowed(self) -> Self {
        Self {
            counted: false,
            ..self
        }
    }

    /// The predicate a view derived from one holding `held` holds: some of
    /// its quads, or none when the derived view reads every base row, which
    /// holds every predicate's.
    pub(crate) fn derived(held: Option<Self>, every_base_row: bool) -> Option<Self> {
        held.filter(|_| !every_base_row).map(Self::narrowed)
    }
}

/// The columns of the `stats:predicates` child, in order.
const COLUMNS: [&str; 4] = ["p", "rows", "subjects", "objects"];

/// Each predicate's distinct `(p, x)` pairs among the quads whose `p` and
/// `x` code columns these are, counted, in code order.
fn distinct_pairs(p: &[TermCode], x: &[TermCode]) -> Vec<(TermCode, u64)> {
    let mut pairs: Vec<(TermCode, TermCode)> = p.iter().copied().zip(x.iter().copied()).collect();
    pairs.sort_unstable();
    pairs.dedup();
    pairs
        .chunk_by(|a, b| a.0 == b.0)
        .map(|run| (run[0].0, run.len() as u64))
        .collect()
}

/// A build's running counts, by predicate code: fed its rows in
/// `(s, p, o, g)` order, each predicate's rows and the `(s, p)` pairs they
/// start ([`add_row`](Self::add_row)), and its distinct `(p, o)` pairs as
/// they are sorted out ([`add_objects`](Self::add_objects)); fed rows in any
/// order, their distinct `(p, s)` pairs too
/// ([`add_subjects`](Self::add_subjects)).
#[derive(Default)]
pub(crate) struct PredicateTally {
    counts: rustc_hash::FxHashMap<TermCode, PredicateCounts>,
}

impl PredicateTally {
    /// One more row with predicate `p`, the first of its `(s, p)` pair when
    /// `pair_starts`.
    pub(crate) fn add_row(&mut self, p: TermCode, pair_starts: bool) {
        let counts = self.counts.entry(p).or_default();
        counts.rows += 1;
        counts.subjects += u64::from(pair_starts);
    }

    /// `subjects` more distinct subjects of predicate `p`: as many of its
    /// distinct `(p, s)` pairs.
    pub(crate) fn add_subjects(&mut self, p: TermCode, subjects: u64) {
        self.counts.entry(p).or_default().subjects += subjects;
    }

    /// `objects` more distinct objects of predicate `p`: as many of its
    /// distinct `(p, o)` pairs.
    pub(crate) fn add_objects(&mut self, p: TermCode, objects: u64) {
        self.counts.entry(p).or_default().objects += objects;
    }

    /// The counts, in code order.
    pub(crate) fn finish(self) -> PredicateStats {
        let mut counted: Vec<(TermCode, PredicateCounts)> = self.counts.into_iter().collect();
        counted.sort_unstable_by_key(|&(code, _)| code);
        let (codes, counts) = counted.into_iter().unzip();
        PredicateStats { codes, counts }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Eight quads in `(s, p, o, g)` order: predicate 10 shares object 100
    /// between two subjects and repeats one triple in a second graph,
    /// predicate 11 shares subject 1 with predicate 10, and predicate 12's
    /// objects sort below every predicate.
    fn sample() -> [Vec<TermCode>; 3] {
        let quads: [[TermCode; 4]; 8] = [
            [1, 10, 100, 0],
            [1, 10, 100, 5],
            [1, 10, 101, 0],
            [1, 11, 100, 0],
            [2, 10, 100, 0],
            [2, 11, 102, 0],
            [3, 12, 1, 0],
            [3, 12, 2, 0],
        ];
        [0, 1, 2].map(|role| quads.iter().map(|quad| quad[role]).collect())
    }

    fn counts(rows: u64, subjects: u64, objects: u64) -> PredicateCounts {
        PredicateCounts {
            rows,
            subjects,
            objects,
        }
    }

    #[test]
    fn sorted_codes_count_each_predicates_rows_subjects_and_objects() {
        let [s, p, o] = sample();
        let stats = PredicateStats::of_sorted_codes(&s, &p, &o);
        assert_eq!(stats.get(10), Some(counts(4, 2, 2)));
        assert_eq!(stats.get(11), Some(counts(2, 2, 2)));
        assert_eq!(stats.get(12), Some(counts(2, 1, 2)));
        assert_eq!(
            stats.get(100),
            None,
            "a code no quad holds as its predicate"
        );
        assert_eq!(stats.get(0), None);
    }

    #[test]
    fn unsorted_codes_count_as_sorted_ones_do() {
        let [s, p, o] = sample();
        let sorted = PredicateStats::of_sorted_codes(&s, &p, &o);
        assert_eq!(PredicateStats::of_unsorted_codes(&s, &p, &o), sorted);
        // `(1, 10)` and `(3, 12)` no longer adjacent.
        let order = [0, 4, 1, 6, 2, 5, 3, 7];
        let [s, p, o] = [s, p, o].map(|column| order.map(|row| column[row]));
        assert_ne!(
            PredicateStats::of_sorted_codes(&s, &p, &o),
            sorted,
            "rows out of order break the sorted count"
        );
        assert_eq!(PredicateStats::of_unsorted_codes(&s, &p, &o), sorted);
    }

    #[test]
    fn no_quads_count_no_predicates() {
        let stats = PredicateStats::of_sorted_codes(&[], &[], &[]);
        assert_eq!(stats, PredicateStats::default());
    }

    #[test]
    fn counts_survive_their_array() {
        let [s, p, o] = sample();
        for stats in [
            PredicateStats::of_sorted_codes(&s, &p, &o),
            PredicateStats::default(),
        ] {
            let array = stats.to_array().unwrap();
            assert_eq!(PredicateStats::from_array(array).unwrap(), Some(stats));
        }
    }

    fn table(columns: &[(&str, Vec<u64>)]) -> ArrayRef {
        let len = columns.first().map_or(0, |(_, values)| values.len());
        StructArray::try_new(
            columns
                .iter()
                .map(|(name, _)| *name)
                .collect::<Vec<_>>()
                .into(),
            columns
                .iter()
                .map(|(_, values)| {
                    PrimitiveArray::new(Buffer::from(values.clone()), Validity::NonNullable)
                        .into_array()
                })
                .collect::<Vec<_>>(),
            len,
            Validity::NonNullable,
        )
        .unwrap()
        .into_array()
    }

    #[test]
    fn arrays_no_writer_writes_hold_no_counts() {
        let rows = |p: Vec<u64>, rows: Vec<u64>, subjects: Vec<u64>, objects: Vec<u64>| {
            table(&[
                ("p", p),
                ("rows", rows),
                ("subjects", subjects),
                ("objects", objects),
            ])
        };
        let misshapen = [
            (
                "a missing column",
                table(&[("p", vec![1]), ("rows", vec![1])]),
            ),
            (
                "codes out of order",
                rows(vec![2, 1], vec![1, 1], vec![1, 1], vec![1, 1]),
            ),
            (
                "a repeated code",
                rows(vec![1, 1], vec![1, 1], vec![1, 1], vec![1, 1]),
            ),
            (
                "subjects past the rows",
                rows(vec![1], vec![1], vec![2], vec![1]),
            ),
            (
                "objects past the rows",
                rows(vec![1], vec![2], vec![1], vec![3]),
            ),
            (
                "a predicate with no rows",
                rows(vec![1], vec![0], vec![0], vec![0]),
            ),
        ];
        for (case, array) in misshapen {
            assert_eq!(PredicateStats::from_array(array).unwrap(), None, "{case}");
        }
        let narrow = StructArray::try_new(
            ["p", "rows", "subjects", "objects"].into(),
            (0..4)
                .map(|_| {
                    PrimitiveArray::new(Buffer::from(vec![1u32]), Validity::NonNullable)
                        .into_array()
                })
                .collect::<Vec<_>>(),
            1,
            Validity::NonNullable,
        )
        .unwrap()
        .into_array();
        assert_eq!(
            PredicateStats::from_array(narrow).unwrap(),
            None,
            "u32 columns"
        );
    }
}
