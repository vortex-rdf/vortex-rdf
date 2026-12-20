//! Each predicate's rows, distinct subjects and distinct objects (VoID's
//! `void:triples`, `void:distinctSubjects` and `void:distinctObjects` per
//! property partition, counted over quads), exact, counted when a
//! Dictionary-layout store is built. A view whose matches bind a predicate
//! reports them as its `s` and `o` distinct counts
//! ([`ViewStatistics::distinct_counts`](crate::ViewStatistics::distinct_counts)),
//! which a join planner needs to tell a key that repeats from one that does
//! not. A file carries them in its optional `stats:predicates` child.

use vortex_array::arrays::{PrimitiveArray, StructArray};
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, IntoArray, VortexSessionExecute};
use vortex_buffer::Buffer;

use crate::error::Result;
use crate::session::VORTEX_SESSION;
use crate::store::array::field_as;
use crate::store::layouts::dictionary::QuadCodes;
use crate::store::schema::TermCode;

/// One predicate's counts over the quads that hold it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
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
        let mut pairs: Vec<(TermCode, TermCode)> =
            p.iter().copied().zip(o.iter().copied()).collect();
        pairs.sort_unstable();
        pairs.dedup();
        tally.finish(pairs.into_iter().map(|(p, _)| p))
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

/// The columns of the `stats:predicates` child, in order.
const COLUMNS: [&str; 4] = ["p", "rows", "subjects", "objects"];

/// A build's running counts, fed its rows in `(s, p, o, g)` order: each
/// predicate's rows and the `(s, p)` pairs it starts, then, at the finish,
/// its distinct `(p, o)` pairs in `p` order. Keyed by whatever numbers the
/// predicates (a code, a build's rank), which the finish leaves as given.
#[derive(Default)]
pub(crate) struct PredicateTally {
    /// Per predicate: its rows and its distinct subjects so far.
    rows_and_subjects: rustc_hash::FxHashMap<TermCode, (u64, u64)>,
}

impl PredicateTally {
    /// One more row with predicate `p`, the first of its `(s, p)` pair when
    /// `pair_starts`.
    pub(crate) fn add_row(&mut self, p: TermCode, pair_starts: bool) {
        let (rows, subjects) = self.rows_and_subjects.entry(p).or_default();
        *rows += 1;
        *subjects += u64::from(pair_starts);
    }

    /// The counts, given the predicate of each distinct `(p, o)` pair the
    /// rows hold, in `p` order: a predicate's objects are its pairs.
    pub(crate) fn finish(
        self,
        pair_predicates: impl IntoIterator<Item = TermCode>,
    ) -> PredicateStats {
        let mut stats = PredicateStats::default();
        for p in pair_predicates {
            if stats.codes.last() == Some(&p) {
                stats.counts.last_mut().expect("a count per code").objects += 1;
                continue;
            }
            let (rows, subjects) = self.rows_and_subjects.get(&p).copied().unwrap_or_default();
            stats.codes.push(p);
            stats.counts.push(PredicateCounts {
                rows,
                subjects,
                objects: 1,
            });
        }
        stats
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
