//! The codes a zone check admits ([`ZoneCodes`]): one code, a half-open
//! range of them, several such ranges or an ascending set, and the rules
//! that settle them on a zone's exact bounds
//! ([`on_bounds`](ZoneCodes::on_bounds)) and on the values it recorded
//! ([`on_records`](ZoneCodes::on_records)). An equality's check admits one
//! code; a keep's, its range, its ranges or its set. Each rule answers as
//! counting the admitted codes of the bounds, or of the recorded values,
//! would: on the bounds it refutes exactly where Vortex's own falsifier of
//! the matching predicate does (`x = c`, an `or` of them, `x >= lo and
//! x < hi`) and proves wherever its satisfier does on a column without
//! nulls, a set's proof reaching further, to bounds its codes fill.

use std::ops::Range;

use vortex_buffer::Buffer;

use crate::zone_stats::zone_map::eq_on_bounds;

/// The codes a zone check admits.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum ZoneCodes {
    /// One code: `x = c`.
    One(u64),
    /// Every code of a half-open range.
    Range(Range<u64>),
    /// Any of these codes, ascending and unique.
    Set(Buffer<u64>),
    /// Every code of several half-open ranges, ascending and apart: each
    /// range's first code and then its end, range after range, a code that
    /// none holds between any two.
    Ranges(Buffer<u64>),
}

impl ZoneCodes {
    /// Whether `code` is admitted.
    pub(crate) fn admits(&self, code: u64) -> bool {
        match self {
            ZoneCodes::One(one) => *one == code,
            ZoneCodes::Range(range) => range.contains(&code),
            ZoneCodes::Set(codes) => codes.as_slice().binary_search(&code).is_ok(),
            ZoneCodes::Ranges(bounds) => bounds.partition_point(|&bound| bound <= code) % 2 == 1,
        }
    }

    /// How rows of exact bounds `min..=max` stand: `Some(false)` where
    /// none can hold an admitted code, `Some(true)` where every one holds
    /// one, `None` where the bounds settle neither, as crossed bounds (`min`
    /// above `max`, which no rows' bounds are) settle nothing. One code is
    /// [`eq_on_bounds`]; a range holds no row past either end of the bounds
    /// and every row where it spans them; a set holds no row where none of
    /// its codes lies within the bounds and every row where they are every
    /// code from `min` to `max`; several ranges hold every row where one of
    /// them spans the bounds, and no row where the bounds lie between two
    /// of them or past them all.
    pub(crate) fn on_bounds(&self, min: u64, max: u64) -> Option<bool> {
        if min > max {
            return None;
        }
        match self {
            ZoneCodes::One(code) => eq_on_bounds(min, max, *code),
            ZoneCodes::Range(range) => {
                if range.is_empty() || max < range.start || min >= range.end {
                    Some(false)
                } else if range.start <= min && max < range.end {
                    Some(true)
                } else {
                    None
                }
            }
            ZoneCodes::Set(codes) => {
                let codes = codes.as_slice();
                let inside = codes.partition_point(|&code| code <= max)
                    - codes.partition_point(|&code| code < min);
                if inside == 0 {
                    Some(false)
                } else if inside as u128 == u128::from(max - min) + 1 {
                    Some(true)
                } else {
                    None
                }
            }
            ZoneCodes::Ranges(bounds) => {
                // An odd count of bounds at or below `min` puts it inside a
                // range, which ends at the next bound; an even one outside
                // every range, the next of them starting there.
                let at = bounds.partition_point(|&bound| bound <= min);
                match bounds.get(at) {
                    Some(&end) if at % 2 == 1 => (max < end).then_some(true),
                    Some(&start) => (max < start).then_some(false),
                    None => Some(false),
                }
            }
        }
    }

    /// How a zone stands by the values it recorded, its `(code, rows)`
    /// pairs: `Some(false)` where it recorded no admitted code, `Some(true)`
    /// where it recorded only admitted ones, `None` otherwise.
    pub(crate) fn on_records(&self, pairs: &[(u64, u32)]) -> Option<bool> {
        let admitted = pairs.iter().filter(|&&(code, _)| self.admits(code)).count();
        if admitted == 0 {
            Some(false)
        } else if admitted == pairs.len() {
            Some(true)
        } else {
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// What rows of exact bounds `min..=max` hold of `codes`, counted code
    /// by code: none, all, or neither.
    fn counted(codes: &ZoneCodes, min: u64, max: u64) -> Option<bool> {
        let held = (min..=max).filter(|&code| codes.admits(code)).count() as u64;
        match held {
            0 => Some(false),
            n if n == max - min + 1 => Some(true),
            _ => None,
        }
    }

    /// The ranges, ascending and apart, that hold the codes below 12 whose
    /// bit of `bits` is set, each run of set bits one range: `None` unless
    /// they are several.
    fn ranges_of(bits: u32) -> Option<ZoneCodes> {
        let mut bounds: Vec<u64> = Vec::new();
        for code in 0..=12u64 {
            let (set, was) = (bits >> code & 1 == 1, bounds.len() % 2 == 1);
            if set != was {
                bounds.push(code);
            }
        }
        (bounds.len() > 2).then(|| ZoneCodes::Ranges(bounds.into_iter().collect()))
    }

    /// Every rule on exact bounds answers as counting the admitted codes
    /// of the bounds does: one code, every range, every set and every
    /// several ranges of a small code space, over every bounds within it.
    #[test]
    fn bounds_rules_match_brute_force() {
        for min in 0..=9u64 {
            for max in min..=9 {
                for code in 0..=10 {
                    assert_eq!(
                        ZoneCodes::One(code).on_bounds(min, max),
                        eq_on_bounds(min, max, code),
                        "{code} on {min}..={max}"
                    );
                }
                for lo in 0..=11 {
                    for hi in lo..=11 {
                        let codes = ZoneCodes::Range(lo..hi);
                        assert_eq!(
                            codes.on_bounds(min, max),
                            counted(&codes, min, max),
                            "{lo}..{hi} on {min}..={max}"
                        );
                    }
                }
                for bits in 1u32..1 << 10 {
                    let codes = ZoneCodes::Set((0..10u64).filter(|c| bits >> c & 1 == 1).collect());
                    assert_eq!(
                        codes.on_bounds(min, max),
                        counted(&codes, min, max),
                        "{codes:?} on {min}..={max}"
                    );
                }
                for codes in (1u32..1 << 12).filter_map(ranges_of) {
                    assert_eq!(
                        codes.on_bounds(min, max),
                        counted(&codes, min, max),
                        "{codes:?} on {min}..={max}"
                    );
                }
            }
        }
    }

    /// Several ranges admit the codes each of them holds, and no other:
    /// every such ranges of a small code space, code by code.
    #[test]
    fn several_ranges_admit_the_codes_they_hold() {
        let mut seen = 0;
        for bits in 1u32..1 << 12 {
            let Some(codes) = ranges_of(bits) else {
                continue;
            };
            seen += 1;
            for code in 0..=13u64 {
                assert_eq!(
                    codes.admits(code),
                    bits >> code & 1 == 1,
                    "{codes:?}: {code}"
                );
            }
        }
        // Every set of the 12 codes but those in one run, and the empty one.
        assert_eq!(seen, (1 << 12) - 1 - 12 * 13 / 2);
    }

    /// The rules hold at the top of the codes, where a count of the
    /// bounds' codes would overflow.
    #[test]
    fn bounds_rules_hold_at_the_top_of_the_codes() {
        let top = u64::MAX;
        let set = |codes: &[u64]| ZoneCodes::Set(codes.iter().copied().collect());
        assert_eq!(ZoneCodes::Range(top - 1..top).on_bounds(top - 1, top), None);
        assert_eq!(
            ZoneCodes::Range(top - 1..top).on_bounds(top - 1, top - 1),
            Some(true)
        );
        assert_eq!(set(&[top - 1, top]).on_bounds(top - 1, top), Some(true));
        assert_eq!(set(&[0, top]).on_bounds(0, top), None);
        assert_eq!(set(&[0, top]).on_bounds(1, top - 1), Some(false));
        assert_eq!(set(&[top]).on_bounds(top, top), Some(true));
        let ranges = ZoneCodes::Ranges([0, 3, top - 3, top].into_iter().collect());
        assert_eq!(ranges.on_bounds(top - 1, top), None);
        assert_eq!(ranges.on_bounds(top - 3, top - 1), Some(true));
        assert_eq!(ranges.on_bounds(3, top - 4), Some(false));
        assert_eq!(ranges.on_bounds(top, top), Some(false));
        assert_eq!(ranges.on_bounds(0, top), None);
    }

    /// Crossed bounds, a minimum above the maximum, which no valid zone or
    /// footer holds, settle nothing: no rule reads them as a zone's codes.
    #[test]
    fn crossed_bounds_settle_nothing() {
        let set = |codes: &[u64]| ZoneCodes::Set(codes.iter().copied().collect());
        assert_eq!(ZoneCodes::One(5).on_bounds(9, 3), None);
        assert_eq!(ZoneCodes::One(9).on_bounds(9, 3), None);
        assert_eq!(ZoneCodes::Range(0..100).on_bounds(50, 10), None);
        assert_eq!(set(&[3, 5, 9]).on_bounds(9, 3), None);
        assert_eq!(set(&[4]).on_bounds(9, 3), None);
        let ranges = ZoneCodes::Ranges([0, 100, 200, 300].into_iter().collect());
        assert_eq!(ranges.on_bounds(50, 10), None);
        assert_eq!(ranges.on_bounds(150, 120), None);
    }

    /// A zone's recorded values settle what its bounds leave open: none
    /// where no recorded value is admitted, all where every one is.
    #[test]
    fn records_rules_match_brute_force() {
        let pairs = [(1u64, 10u32), (3, 5), (5, 1)];
        for lo in 0..=6 {
            for hi in lo..=7 {
                let codes = ZoneCodes::Range(lo..hi);
                let held = pairs.iter().filter(|pair| codes.admits(pair.0)).count();
                let want = match held {
                    0 => Some(false),
                    3 => Some(true),
                    _ => None,
                };
                assert_eq!(codes.on_records(&pairs), want, "{lo}..{hi}");
            }
        }
        let set = |codes: &[u64]| ZoneCodes::Set(codes.iter().copied().collect());
        assert_eq!(set(&[1, 3, 5]).on_records(&pairs), Some(true));
        assert_eq!(set(&[0, 1, 3, 5, 9]).on_records(&pairs), Some(true));
        assert_eq!(set(&[2, 4]).on_records(&pairs), Some(false));
        assert_eq!(set(&[3, 4]).on_records(&pairs), None);
        let ranges = |bounds: &[u64]| ZoneCodes::Ranges(bounds.iter().copied().collect());
        assert_eq!(ranges(&[1, 2, 3, 6]).on_records(&pairs), Some(true));
        assert_eq!(ranges(&[0, 1, 2, 3]).on_records(&pairs), Some(false));
        assert_eq!(ranges(&[1, 2, 5, 6]).on_records(&pairs), None);
        assert_eq!(ZoneCodes::One(3).on_records(&pairs), None);
        assert_eq!(ZoneCodes::One(4).on_records(&pairs), Some(false));
        assert_eq!(ZoneCodes::One(5).on_records(&[(5, 8)]), Some(true));
    }
}
