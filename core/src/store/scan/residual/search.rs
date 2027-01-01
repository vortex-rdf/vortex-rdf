//! A zone's matches found on the encodings of its columns ([`ZoneSearch`]),
//! for a walk that may stop at any zone. A search that finds nothing costs
//! about what a count does, and it has no fixed cost for a longer read to
//! make up for. So the walk reads one zone at a time, on the calling thread,
//! and stops at the one that holds its last row.

use std::ops::Range;

use vortex_array::scalar::Scalar;
use vortex_rdf_encoded_search::EqSearch;

use super::{ResidualTable, picks};
use crate::store::array::unsigned_value;
use crate::store::schema::RowId;
use crate::store::view::selection::RowSelection;

/// The rows a later equality is searched for at a time: as many as a
/// bit-packed chunk holds, the least a packed column unpacks, so a block
/// takes one chunk or parts of two.
const BLOCK: usize = 1024;

/// The equalities of a residual, each bound to its column's probe.
pub(super) struct ZoneSearch<'a> {
    /// In the order the next zone is searched for them.
    eqs: Vec<CodeEq<'a>>,
    /// A bit for each row of the zone searched, set where every equality so
    /// far holds: kept from zone to zone for its memory alone.
    hits: Vec<u64>,
}

/// One equality: the rows whose column holds its code.
struct CodeEq<'a> {
    /// Its place among the residual's equalities.
    place: usize,
    /// One search for the whole walk, as it keeps what it learns of the
    /// column's dictionaries.
    search: EqSearch<'a>,
}

impl<'a> ZoneSearch<'a> {
    /// The search for `eqs` over `table`, the last of them (a graph before an
    /// object before a predicate) first. `None` where one binds no code or
    /// its column has no probe, as a string layout's.
    pub(super) fn of(table: ResidualTable<'a>, eqs: &[(&'static str, Scalar)]) -> Option<Self> {
        let eqs = (eqs.iter().enumerate().rev())
            .map(|(place, (field, value))| {
                let code = unsigned_value(value)?;
                let column = table.probes.by_name(table.rows, field).flatten()?.probe();
                let search = column.eq_search(code);
                Some(CodeEq { place, search })
            })
            .collect::<Option<_>>()?;
        let hits = Vec::new();
        Some(Self { eqs, hits })
    }

    /// The rows of `run` where every equality `bits` names (one at least)
    /// holds, found on the columns' encodings ([`EqSearch::set_bits`]): the
    /// first one's in the whole run, each later one's in the blocks where a
    /// row is left, until none is. An equality that rules out a block it is
    /// searched for in, its code nowhere there, goes first for the next run:
    /// one whose code few blocks hold leaves the others few to be searched
    /// for in.
    pub(super) fn find(&mut self, run: Range<usize>, bits: u32) -> RowSelection {
        let Self { eqs, hits } = self;
        let any = |hits: &[u64]| hits.iter().any(|&word| word != 0);
        hits.clear();
        for i in 0..eqs.len() {
            let eq = &mut eqs[i];
            if !picks(bits, eq.place) {
                continue;
            }
            // Whether every block it is searched for in holds its code.
            let mut everywhere = true;
            if hits.is_empty() {
                hits.resize(run.len().div_ceil(64), 0);
                eq.search.set_bits(run.start, run.len(), hits);
                everywhere = hits.chunks(BLOCK / 64).all(any);
            } else {
                let blocks = run.clone().step_by(BLOCK).zip(hits.chunks_mut(BLOCK / 64));
                for (at, hits) in blocks.filter(|(_, hits)| any(hits)) {
                    let mut held = [0; BLOCK / 64];
                    let rows = BLOCK.min(run.end - at);
                    eq.search.set_bits(at, rows, &mut held);
                    everywhere &= any(&held);
                    hits.iter_mut()
                        .zip(held)
                        .for_each(|(hit, held)| *hit &= held);
                }
            }
            if !everywhere {
                eqs[..=i].rotate_right(1);
            }
            if !any(hits) {
                return RowSelection::empty();
            }
        }
        debug_assert!(
            !hits.is_empty(),
            "a mixed zone leaves an equality to search for"
        );
        let matches = hits.iter().map(|word| word.count_ones() as usize).sum();
        let mut rows = Vec::with_capacity(matches);
        for (at, &word) in (run.start as RowId..).step_by(64).zip(&*hits) {
            let mut word = word;
            while word != 0 {
                rows.push(at + RowId::from(word.trailing_zeros()));
                word &= word - 1;
            }
        }
        RowSelection::Ids(rows.into())
    }
}

#[cfg(test)]
mod tests {
    use vortex_array::arrays::StructArray;
    use vortex_array::validity::Validity;
    use vortex_array::{ArrayRef, IntoArray};
    use vortex_buffer::Buffer;

    use super::*;
    use crate::store::probes::StructProbes;

    /// Three columns of `rows` rows, `p`, `o` and `g`, holding code 1 where
    /// `holds` says so of a column's place and a row, and code 0 elsewhere.
    fn columns(rows: usize, holds: impl Fn(usize, usize) -> bool) -> ArrayRef {
        let column = |place| {
            Buffer::from_iter((0..rows).map(|row| u64::from(holds(place, row)))).into_array()
        };
        let names = ["p", "o", "g"].into();
        StructArray::try_new(
            names,
            vec![column(0), column(1), column(2)],
            rows,
            Validity::NonNullable,
        )
        .unwrap()
        .into_array()
    }

    /// Code 1 in each of the three columns.
    fn ones() -> [(&'static str, Scalar); 3] {
        ["p", "o", "g"].map(|field| (field, Scalar::from(1u64)))
    }

    /// Runs `check` on the search for `eqs` over `rows`.
    fn searching(
        rows: &ArrayRef,
        eqs: &[(&'static str, Scalar)],
        check: impl FnOnce(Option<ZoneSearch<'_>>),
    ) {
        let probes = StructProbes::new();
        let table = ResidualTable {
            rows,
            probes: &probes,
            component: false,
        };
        check(ZoneSearch::of(table, eqs));
    }

    /// One equality that can't be searched for, its value no code or its
    /// column without a probe, leaves every zone to the compare.
    #[test]
    fn every_equality_needs_a_code_and_a_probe() {
        let rows = columns(10, |_, _| true);
        let mut eqs = ones();
        searching(&rows, &eqs, |search| assert!(search.is_some()));
        eqs[1].1 = Scalar::from("o1");
        searching(&rows, &eqs, |search| assert!(search.is_none(), "a string"));
        eqs[1] = ("x", Scalar::from(1u64));
        searching(&rows, &eqs, |search| assert!(search.is_none(), "no column"));
    }

    /// The matches of a run are the rows where each equality asked for holds,
    /// wherever the run starts and ends in a block of rows, and wherever in
    /// it the rows lie that one column leaves for the next: `p` holds the
    /// code in every third row, `o` in two stretches, one of them within a
    /// block, and `g` in every seventh.
    #[test]
    fn matches_are_the_rows_where_every_equality_holds() {
        let holds = |place: usize, row: usize| match place {
            0 => row.is_multiple_of(3),
            1 => (1_030..1_100).contains(&row) || (4_000..7_000).contains(&row),
            _ => row.is_multiple_of(7),
        };
        searching(&columns(9_000, holds), &ones(), |search| {
            let mut search = search.expect("every column has a probe");
            let runs = [
                0..9_000,
                5..8_999,
                1_000..1_001,
                1_050..1_051,
                1_023..2_049,
                1_100..4_000,
                1_099..4_001,
                6_000..7_024,
                300..300,
            ];
            for run in runs {
                for bits in 1..8u32 {
                    let all = |row| (0..3).all(|place| !picks(bits, place) || holds(place, row));
                    let want: Vec<RowId> = (run.clone().filter(|&row| all(row)))
                        .map(|row| row as RowId)
                        .collect();
                    let got = search.find(run.clone(), bits);
                    let got = got.filter_rows(9_000, |_| true);
                    assert_eq!(got, want, "{run:?} by {bits:03b}");
                }
            }
        });
    }

    /// An equality that rules out a block it is searched for in, one where
    /// its code isn't held, goes first for the next run, the others behind it
    /// in the order they were, whether or not it leaves rows of this one. One
    /// held in every such block keeps its place, even where the rows holding
    /// it are none that the others leave.
    #[test]
    fn an_equality_that_rules_out_a_block_goes_first() {
        // By run of three blocks, the blocks where `p`, `o` and `g` hold the
        // code: in every row, or in run 6 `o` and `g` in turn.
        const RUN: usize = 3 * BLOCK;
        let blocks = [
            [[true; 3], [false; 3], [true; 3]],
            [[false; 3], [true; 3], [true; 3]],
            [[true; 3]; 3],
            [[true; 3], [true, false, true], [true; 3]],
            [[true; 3], [true, false, false], [true, true, false]],
            [[true; 3], [false, true, true], [false, true, true]],
            [[true; 3]; 3],
            [[true; 3], [true, false, false], [true; 3]],
        ];
        let holds = |place: usize, row: usize| {
            let apart = row / RUN == 6 && place > 0 && row % 2 == place - 1;
            blocks[row / RUN][place][row % RUN / BLOCK] && !apart
        };
        searching(&columns(8 * RUN, holds), &ones(), |search| {
            let mut search = search.expect("every column has a probe");
            let order =
                |search: &ZoneSearch<'_>| search.eqs.iter().map(|eq| eq.place).collect::<Vec<_>>();
            assert_eq!(order(&search), [2, 1, 0], "the last first");
            for (run, (bits, matches, next)) in [
                (0b111, 0, [1, 2, 0]),
                (0b111, 0, [0, 1, 2]),
                (0b111, RUN, [0, 1, 2]),
                (0b111, 2 * BLOCK, [1, 0, 2]),
                // `o` is searched for first and leaves one block, which `g`
                // holds: the block `g` doesn't hold is ruled out already.
                (0b111, BLOCK, [1, 0, 2]),
                // `g` alone rules out a block, `o` not being asked for.
                (0b101, 2 * BLOCK, [2, 1, 0]),
                (0b111, 0, [2, 1, 0]),
                // The first searched for, `g` not being asked for.
                (0b011, BLOCK, [1, 2, 0]),
            ]
            .into_iter()
            .enumerate()
            {
                let got = search.find(run * RUN..(run + 1) * RUN, bits);
                assert_eq!(got.len(8 * RUN), matches, "run {run}");
                assert_eq!(order(&search), next, "after run {run}");
            }
        });
    }
}
