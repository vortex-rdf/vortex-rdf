//! The probes a Java read sends (`Probe.java`), decoded into core [`Probe`]s. A probe crosses as its terms beside its
//! spec:
//!
//! - its terms: four, `(s, p, o, g)`, N-Triples spellings, each `null` unless its position binds a term (`""` the
//!   default graph), and no array at all when no probe binds a term;
//! - its codes: four, each the term code its position binds, or negative where it binds none;
//! - its narrowing: its offset, its limit (negative for none) and its number of keeps, then each keep's position (0 to
//!   3), kind ([`SET`], [`RANGE`] or [`RANGES`]), number of codes and codes.
//!
//! A read of one probe takes its codes as four arguments and its narrowing as an array, none when it narrows nothing
//! ([`probe`]). A batch takes one array of specs: the number of probes, then each probe's codes and narrowing in turn
//! ([`probes`]). Every number is accounted for, so a spec that drifts from `Probe.java`'s is [`MALFORMED`], a fault of
//! the binding, rather than read as another probe.

use jni::objects::{JLongArray, JObjectArray, JString};
use jni::sys::jlong;
use jni::{Env, EnvUnowned};
use vortex_rdf_core::{Keep, Probe, QuadColumn, Slot};

use crate::exceptions::{call, call_without_env};
use crate::{Failure, code};

/// A spec the Java side never sends: a fault of the binding, not of the caller.
pub(crate) const MALFORMED: &str = "a malformed probe spec";

/// A keep's kind: a set of its codes (`Probe.SET`).
const SET: jlong = 0;

/// A keep's kind: the half-open range from its first code to its second (`Probe.RANGE`).
const RANGE: jlong = 1;

/// A keep's kind: the half-open ranges its codes give in pairs, start then end (`Probe.RANGES`).
const RANGES: jlong = 2;

/// The fewest numbers a probe's spec holds: its four codes, then its narrowing's offset, limit and number of keeps.
const LEAST_SPEC: usize = 7;

/// The one probe a read takes, as the Java side sends it ([`probe`]): `terms` (`Probe.terms()`), its `codes`, and
/// `narrowing` (`Probe.narrowing()`), `null` when it narrows nothing.
pub(crate) fn java_probe(
    env: &mut Env<'_>,
    terms: &JObjectArray<'_, JString<'_>>,
    codes: [jlong; 4],
    narrowing: &JLongArray<'_>,
) -> Result<Probe, Failure> {
    let terms = java_terms(env, terms)?;
    let narrowing = match narrowing.is_null() {
        true => None,
        false => Some(java_spec(env, narrowing)?),
    };
    probe(&terms, codes, narrowing.as_deref())
}

/// [`call`]s `read` with the one probe the Java side sent ([`java_probe`]). A probe that binds codes alone and narrows
/// nothing, as a join sends one a row, came whole in its four arguments, so its read attaches no [`Env`]
/// ([`call_without_env`]).
pub(crate) fn call_with_probe<'local, T: Default + 'local>(
    env: &mut EnvUnowned<'local>,
    terms: &JObjectArray<'local, JString<'local>>,
    codes: [jlong; 4],
    narrowing: &JLongArray<'local>,
    read: impl FnOnce(Probe) -> Result<T, Failure>,
) -> T {
    if terms.is_null() && narrowing.is_null() {
        call_without_env(env, |_| read(probe(&[], codes, None)?))
    } else {
        call(env, |env| read(java_probe(env, terms, codes, narrowing)?))
    }
}

/// The probes of a batch, as the Java side sends them ([`probes`]): `terms` (`Probe.terms(List)`) beside `specs`
/// (`Probe.specs(List)`).
pub(crate) fn java_probes(
    env: &mut Env<'_>,
    terms: &JObjectArray<'_, JString<'_>>,
    specs: &JLongArray<'_>,
) -> Result<Vec<Probe>, Failure> {
    probes(&java_terms(env, terms)?, &java_spec(env, specs)?)
}

/// Every term of a `String[]`, `None` for a `null`; none when no array came.
pub(crate) fn java_terms(
    env: &mut Env<'_>,
    terms: &JObjectArray<'_, JString<'_>>,
) -> Result<Vec<Option<String>>, Failure> {
    if terms.is_null() {
        return Ok(Vec::new());
    }
    let len = terms.len(env)?;
    let mut spellings = Vec::with_capacity(len);
    for i in 0..len {
        let term = terms.get_element(env, i)?;
        spellings.push(match term.is_null() {
            true => None,
            false => Some(term.try_to_string(env)?),
        });
        env.delete_local_ref(term);
    }
    Ok(spellings)
}

/// Every `long` of a spec's array.
fn java_spec(env: &Env<'_>, array: &JLongArray<'_>) -> Result<Vec<jlong>, Failure> {
    let mut spec = vec![0; array.len(env)?];
    array.get_region(env, 0, &mut spec)?;
    Ok(spec)
}

/// The one probe a read takes: its pattern of four `terms` (none when it binds no term) and four `codes`, narrowed by
/// `narrowing`, which must be read whole (none when it narrows nothing).
pub(crate) fn probe(
    terms: &[Option<String>],
    codes: [jlong; 4],
    narrowing: Option<&[jlong]>,
) -> Result<Probe, Failure> {
    if !matches!(terms.len(), 0 | 4) {
        return Err(MALFORMED.into());
    }
    let probe = pattern(terms, codes)?;
    let Some(narrowing) = narrowing else {
        return Ok(probe);
    };
    let mut spec = narrowing.iter().copied();
    let probe = narrow(probe, &mut spec)?;
    read_whole(spec)?;
    Ok(probe)
}

/// The probes of a batch, in their order: `specs` is their number, then each probe's four codes and narrowing in
/// turn, and must be read whole; `terms` holds four per probe, or none when no probe binds a term. Every probe is
/// parsed before any is read: a malformed term is an `InvalidInput` naming its position.
pub(crate) fn probes(terms: &[Option<String>], specs: &[jlong]) -> Result<Vec<Probe>, Failure> {
    let mut spec = specs.iter().copied();
    let count = unsigned(spec.next())?;
    // A count past what the specs can hold is malformed before anything is allocated for it.
    if count > spec.len() / LEAST_SPEC || !(terms.is_empty() || terms.len() == 4 * count) {
        return Err(MALFORMED.into());
    }
    let mut probes = Vec::with_capacity(count);
    for i in 0..count {
        let mut codes = [0; 4];
        for code in &mut codes {
            *code = spec.next().ok_or(MALFORMED)?;
        }
        let terms = terms.get(4 * i..4 * i + 4).unwrap_or_default();
        probes.push(narrow(pattern(terms, codes)?, &mut spec)?);
    }
    read_whole(spec)?;
    Ok(probes)
}

/// A probe's pattern: each position bound to its term in `terms` (four, or none for a probe binding none), or to its
/// code where `codes` binds one (not negative), or free. A position binds a term or a code, so one with both is
/// malformed.
fn pattern(terms: &[Option<String>], codes: [jlong; 4]) -> Result<Probe, Failure> {
    let mut slots: [Option<Slot<&str>>; 4] = Default::default();
    for (i, (slot, c)) in slots.iter_mut().zip(codes).enumerate() {
        let term = terms.get(i).and_then(Option::as_deref);
        *slot = match (term, code(c)) {
            (Some(_), Some(_)) => return Err(MALFORMED.into()),
            (Some(term), None) => Some(Slot::Term(term)),
            (None, code) => code.map(Slot::Code),
        };
    }
    Ok(Probe::from_slots(slots)?)
}

/// `probe` narrowed as `spec` says, read off it: its offset, its limit (negative for none) and its number of keeps,
/// then each keep's position (0 to 3, `(s, p, o, g)`), kind ([`SET`], [`RANGE`] or [`RANGES`]), number of codes and
/// codes.
fn narrow(
    mut probe: Probe,
    spec: &mut impl ExactSizeIterator<Item = jlong>,
) -> Result<Probe, Failure> {
    let (offset, limit) = (unsigned(spec.next())?, spec.next().ok_or(MALFORMED)?);
    for _ in 0..unsigned(spec.next())? {
        let column = *QuadColumn::ALL
            .get(unsigned(spec.next())?)
            .ok_or(MALFORMED)?;
        let kind = spec.next().ok_or(MALFORMED)?;
        let len = unsigned(spec.next())?;
        if len > spec.len() {
            return Err(MALFORMED.into());
        }
        let codes = spec
            .by_ref()
            .take(len)
            .map(|value| code(value).ok_or(MALFORMED))
            .collect::<Result<Vec<_>, _>>()?;
        let keep = match (kind, codes.as_slice()) {
            (SET, _) => Keep::set(codes),
            (RANGE, &[start, end]) => Keep::range(start..end),
            (RANGES, codes) => match codes.as_chunks::<2>() {
                (pairs, []) => Keep::ranges(pairs.iter().map(|&[start, end]| start..end)),
                _ => return Err(MALFORMED.into()),
            },
            _ => return Err(MALFORMED.into()),
        };
        probe = probe.keep(column, keep);
    }
    Ok(probe.window(offset, usize::try_from(limit).ok()))
}

/// A count or an index a spec holds: its next number, not negative.
fn unsigned(number: Option<jlong>) -> Result<usize, Failure> {
    let number = number.ok_or(MALFORMED)?;
    Ok(usize::try_from(number).map_err(|_| MALFORMED)?)
}

/// Fails unless `spec` was read whole.
fn read_whole(mut spec: impl Iterator<Item = jlong>) -> Result<(), Failure> {
    match spec.next() {
        None => Ok(()),
        Some(_) => Err(MALFORMED.into()),
    }
}

#[cfg(test)]
mod tests {
    use vortex_rdf_core::VortexRdfError;

    use super::*;

    const NONE: jlong = -1;
    const S: &str = "<http://example.org/s>";
    const LITERAL: &str = "\"o\"@en";

    fn terms(spellings: [Option<&str>; 4]) -> Vec<Option<String>> {
        spellings.map(|term| term.map(str::to_string)).to_vec()
    }

    /// A probe binding `S` and the default graph as terms, the predicate's code 7, keeping the subjects 3 and 9, the
    /// objects from 10 to 20, and the window of 5 rows after 2.
    fn narrowed() -> (Vec<Option<String>>, [jlong; 4], Vec<jlong>, Probe) {
        let terms = terms([Some(S), None, None, Some("")]);
        let codes = [NONE, 7, NONE, NONE];
        let narrowing = vec![2, 5, 2, 0, SET, 2, 3, 9, 2, RANGE, 2, 10, 20];
        let slots = [
            Some(Slot::Term(S)),
            Some(Slot::Code(7)),
            None,
            Some(Slot::Term("")),
        ];
        let probe = Probe::from_slots(slots)
            .unwrap()
            .keep(QuadColumn::S, Keep::set(vec![3, 9]))
            .keep(QuadColumn::O, Keep::range(10..20))
            .window(2, Some(5));
        (terms, codes, narrowing, probe)
    }

    fn malformed(result: Result<impl std::fmt::Debug, Failure>) -> bool {
        result.is_err_and(|failure| failure.to_string() == MALFORMED)
    }

    #[test]
    fn a_probe_decodes_its_terms_codes_keeps_and_window() {
        let (terms, codes, narrowing, want) = narrowed();
        assert_eq!(probe(&terms, codes, Some(&narrowing)).unwrap(), want);
        let codes_alone = Probe::from_slots([None, Some(Slot::Code(7)), None, None]).unwrap();
        assert_eq!(
            probe(&[], [NONE, 7, NONE, NONE], None).unwrap(),
            codes_alone
        );
        let no_limit = probe(&[], [NONE; 4], Some(&[4, NONE, 0])).unwrap();
        assert_eq!(no_limit, Probe::default().window(4, None));
        let several = [0, NONE, 1, 0, RANGES, 4, 8, 10, 13, 16];
        let kept = Probe::default().keep(QuadColumn::S, Keep::ranges([8..10, 13..16]));
        assert_eq!(probe(&[], [NONE; 4], Some(&several)).unwrap(), kept);
        let of_no_range = probe(&[], [NONE; 4], Some(&[0, NONE, 1, 0, RANGES, 0])).unwrap();
        let nothing = Keep::ranges([]);
        assert!(nothing.is_empty());
        assert_eq!(of_no_range, Probe::default().keep(QuadColumn::S, nothing));
    }

    #[test]
    fn a_batch_decodes_its_probes_in_turn() {
        let (narrowed_terms, codes, narrowing, narrowed) = narrowed();
        let mut specs = vec![2];
        specs.extend(codes);
        specs.extend(&narrowing);
        specs.extend([NONE, NONE, 5, NONE, 0, NONE, 0]);
        let mut both = narrowed_terms;
        both.extend(terms([None, None, Some(LITERAL), None]));
        let second = Probe::from_slots([None, None, Some(Slot::Code(5)), None]).unwrap();
        assert!(
            malformed(probes(&both, &specs)),
            "a term and a code at one position"
        );
        both[6] = None;
        assert_eq!(probes(&both, &specs).unwrap(), [narrowed, second]);
        let codes_alone = [1, 1, 2, 3, NONE, 0, NONE, 0];
        let want = Probe::from_slots([
            Some(Slot::Code(1)),
            Some(Slot::Code(2)),
            Some(Slot::Code(3)),
            None,
        ]);
        assert_eq!(probes(&[], &codes_alone).unwrap(), [want.unwrap()]);
        assert_eq!(probes(&[], &[0]).unwrap(), []);
    }

    #[test]
    fn a_spec_that_drifts_is_malformed() {
        let (terms, codes, narrowing, _) = narrowed();
        let cut = &narrowing[..narrowing.len() - 1];
        let past = [narrowing.as_slice(), &[0]].concat();
        assert!(
            malformed(probe(&terms, codes, Some(cut))),
            "a keep's code missing"
        );
        assert!(
            malformed(probe(&terms, codes, Some(&past))),
            "a number past the narrowing"
        );
        assert!(malformed(probe(&terms[..3], codes, None)), "three terms");
        for narrowing in [
            vec![-1, NONE, 0],                       // a negative offset
            vec![0, NONE, -1],                       // a negative number of keeps
            vec![0, NONE, 1, 4, SET, 0],             // a keep at a fifth position
            vec![0, NONE, 1, 0, 3, 0],               // a keep of an unknown kind
            vec![0, NONE, 1, 0, RANGE, 3, 1, 2, 3],  // a range of three codes
            vec![0, NONE, 1, 0, RANGES, 3, 1, 2, 3], // ranges of three codes
            vec![0, NONE, 1, 0, SET, 1, -1],         // a negative code kept
            vec![0, NONE, 1, 0, SET, jlong::MAX, 1], // truncated set
        ] {
            assert!(
                malformed(probe(&[], [NONE; 4], Some(&narrowing))),
                "{narrowing:?}"
            );
        }
        let one = [NONE, NONE, NONE, NONE, 0, NONE, 0];
        for specs in [
            vec![],                             // no count
            [&[2][..], &one].concat(),          // a probe missing
            [&[1][..], &one, &[0]].concat(),    // a number past the last probe
            [&[-1][..], &one].concat(),         // a negative count
            [&[jlong::MAX][..], &one].concat(), // a count past any batch
        ] {
            assert!(malformed(probes(&[], &specs)), "{specs:?}");
        }
        let five = vec![None; 5];
        assert!(
            malformed(probes(&five, &[&[1][..], &one].concat())),
            "five terms for one probe"
        );
    }

    #[test]
    fn a_malformed_term_is_the_callers() {
        let terms = terms([Some("<not an iri"), None, None, None]);
        let failure = probe(&terms, [NONE; 4], None).unwrap_err();
        let error = failure.downcast_ref::<VortexRdfError>();
        assert!(
            matches!(error, Some(VortexRdfError::InvalidInput(_))),
            "{failure}"
        );
    }
}
