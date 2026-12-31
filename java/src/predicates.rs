//! The predicate of `TermDictionary.filterCodes`, `filterCodesAll`, `filterRanges` and `filterRangesAll`, decoded into
//! a core [`TermPredicate`], and the candidates of the first two, into term codes. A predicate crosses as its members
//! (`TermPredicate.java`), each as four strings and a boolean:
//!
//! - its strings: the kind, its argument, the `regex` flags (`""` for none) and the case (`null` for none, `"lower"`
//!   or `"upper"`);
//! - its boolean: whether a string kind reads `STR()`.
//!
//! One member is tested bare and several as their conjunction ([`TermPredicate::All`]), so `filterCodesAll` reads
//! each candidate once. A member core refuses (an unknown kind, a malformed argument, an option the kind does not
//! take) is the caller's input ([`VortexRdfError::InvalidInput`], with core's message), and so are a conjunction of
//! no members and a negative candidate, with the binding's; a spec that drifts from `TermDictionary.java`'s is
//! [`MALFORMED`], a fault of the binding.

use jni::Env;
use jni::objects::{JBooleanArray, JLongArray, JObjectArray, JString};
use vortex_rdf_core::{CaseMap, TermCode, TermPredicate, TextOptions, VortexRdfError};

use crate::Failure;
use crate::probes::java_terms;

/// The refusal of a spec `TermDictionary.java` never sends.
const MALFORMED: &str = "a malformed term predicate spec";

/// The predicate of a call's member strings and `asStr` booleans; `call` is the Java method that takes several
/// members, which a refusal of none names.
pub(crate) fn java_predicate(
    env: &mut Env<'_>,
    texts: &JObjectArray<'_, JString<'_>>,
    as_str: &JBooleanArray<'_>,
    call: &str,
) -> Result<TermPredicate, Failure> {
    let texts = java_terms(env, texts)?;
    let mut as_strs = vec![false; as_str.len(env)?];
    as_str.get_region(env, 0, &mut as_strs)?;
    predicate(&texts, &as_strs, call)
}

/// The term codes of a call's `long`s, the candidates of a filter or the codes `valuesOfCodes` reads; a negative one is
/// the caller's input.
pub(crate) fn java_candidates(
    env: &Env<'_>,
    codes: &JLongArray<'_>,
) -> Result<Vec<TermCode>, Failure> {
    let mut longs = vec![0; codes.len(env)?];
    codes.get_region(env, 0, &mut longs)?;
    candidates(&longs)
}

/// The predicate of its members' strings, four each, and their `asStr` booleans: one member bare, several as their
/// conjunction, none refused naming `call`, as Python's `filter_codes_all` and `filter_ranges_all` refuse it.
fn predicate(
    texts: &[Option<String>],
    as_str: &[bool],
    call: &str,
) -> Result<TermPredicate, Failure> {
    let (members, []) = texts.as_chunks::<4>() else {
        return Err(MALFORMED.into());
    };
    if members.len() != as_str.len() {
        return Err(MALFORMED.into());
    }
    if members.is_empty() {
        let refusal = format!("{call} needs at least one predicate");
        return Err(VortexRdfError::InvalidInput(refusal).into());
    }
    let mut members = members
        .iter()
        .zip(as_str)
        .map(|(texts, &as_str)| member(texts, as_str))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(match members.len() {
        1 => members.remove(0),
        _ => TermPredicate::All(members),
    })
}

/// The member a kind, an argument, flags and a case spell, as core parses it.
fn member(texts: &[Option<String>; 4], as_str: bool) -> Result<TermPredicate, Failure> {
    let [Some(kind), Some(arg), Some(flags), case] = texts else {
        return Err(MALFORMED.into());
    };
    let case = match case.as_deref() {
        None => None,
        Some("lower") => Some(CaseMap::Lower),
        Some("upper") => Some(CaseMap::Upper),
        Some(_) => return Err(MALFORMED.into()),
    };
    let options = TextOptions {
        flags: flags.clone(),
        case,
        as_str,
    };
    Ok(TermPredicate::parse_with(kind, arg, &options)?)
}

/// The term codes of candidate `long`s, none negative.
fn candidates(codes: &[i64]) -> Result<Vec<TermCode>, Failure> {
    codes
        .iter()
        .map(|&code| {
            TermCode::try_from(code).map_err(|_| {
                VortexRdfError::InvalidInput(format!("codes must not be negative: {code}")).into()
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The Java method the tests' members come from.
    const CALL: &str = "filterCodesAll";

    /// A member's four strings, as `TermDictionary` sends them.
    fn texts(kind: &str, arg: &str, flags: &str, case: Option<&str>) -> Vec<Option<String>> {
        vec![
            Some(kind.to_string()),
            Some(arg.to_string()),
            Some(flags.to_string()),
            case.map(str::to_string),
        ]
    }

    fn malformed(result: Result<impl std::fmt::Debug, Failure>) -> bool {
        result.is_err_and(|failure| failure.to_string() == MALFORMED)
    }

    fn invalid_input(failure: &Failure) -> Option<&str> {
        match failure.downcast_ref() {
            Some(VortexRdfError::InvalidInput(message)) => Some(message),
            _ => None,
        }
    }

    #[test]
    fn a_member_parses_as_core_parses_it() {
        let lower_str = TextOptions {
            flags: String::new(),
            case: Some(CaseMap::Lower),
            as_str: true,
        };
        let want = TermPredicate::parse_with("contains", "\"b\"", &lower_str).unwrap();
        let member = texts("contains", "\"b\"", "", Some("lower"));
        assert_eq!(predicate(&member, &[true], CALL).unwrap(), want);
        let upper_flagged = TextOptions {
            flags: "i".to_string(),
            case: Some(CaseMap::Upper),
            as_str: false,
        };
        let want = TermPredicate::parse_with("regex", "^a", &upper_flagged).unwrap();
        let member = texts("regex", "^a", "i", Some("upper"));
        assert_eq!(predicate(&member, &[false], CALL).unwrap(), want);
    }

    #[test]
    fn one_member_is_tested_bare_and_several_as_their_conjunction() {
        let gt = TermPredicate::parse("num_gt", "5").unwrap();
        let lt = TermPredicate::parse("num_lt", "10").unwrap();
        let mut both = texts("num_gt", "5", "", None);
        assert_eq!(predicate(&both, &[false], CALL).unwrap(), gt);
        both.extend(texts("num_lt", "10", "", None));
        let conjunction = TermPredicate::All(vec![gt, lt]);
        assert_eq!(
            predicate(&both, &[false, false], CALL).unwrap(),
            conjunction
        );
    }

    /// What core refuses is the caller's input, with core's message: an unknown kind, a malformed argument, an
    /// option the kind does not take. So is a negative candidate.
    #[test]
    fn what_core_refuses_and_a_negative_code_are_the_callers_input() {
        for (member, as_str) in [
            (texts("no_such_kind", "", "", None), false),
            (texts("num_lt", "abc", "", None), false),
            (texts("contains", "not a spelling", "", None), false),
            (texts("contains", "\"a\"", "i", None), false),
            (texts("lang", "en", "", Some("lower")), false),
            (texts("num_lt", "5", "", None), true),
        ] {
            let failure = predicate(&member, &[as_str], CALL).unwrap_err();
            let options = TextOptions {
                flags: member[2].clone().unwrap(),
                case: member[3].as_ref().map(|_| CaseMap::Lower),
                as_str,
            };
            let refusal = TermPredicate::parse_with(
                member[0].as_deref().unwrap(),
                member[1].as_deref().unwrap(),
                &options,
            )
            .unwrap_err();
            assert_eq!(failure.to_string(), refusal.to_string(), "{member:?}");
            assert!(invalid_input(&failure).is_some(), "{failure}");
        }
        let failure = candidates(&[3, -1]).unwrap_err();
        assert_eq!(
            invalid_input(&failure),
            Some("codes must not be negative: -1")
        );
        assert_eq!(
            candidates(&[0, 3, i64::MAX]).unwrap(),
            [0, 3, i64::MAX as u64]
        );
        assert_eq!(candidates(&[]).unwrap(), Vec::<u64>::new());
    }

    #[test]
    fn a_spec_the_java_side_never_sends_is_malformed() {
        let gt = texts("num_gt", "5", "", None);
        assert!(
            malformed(predicate(&[], &[false], CALL)),
            "an asStr without its member"
        );
        assert!(malformed(predicate(&gt, &[], CALL)), "no asStr");
        assert!(
            malformed(predicate(&gt, &[false, false], CALL)),
            "an asStr too many"
        );
        assert!(
            malformed(predicate(&gt[..3], &[false], CALL)),
            "a string too few"
        );
        for i in 0..3 {
            let mut nulled = gt.clone();
            nulled[i] = None;
            assert!(
                malformed(predicate(&nulled, &[false], CALL)),
                "string {i} null"
            );
        }
        let titled = texts("contains", "\"a\"", "", Some("title"));
        assert!(
            malformed(predicate(&titled, &[false], CALL)),
            "another case"
        );
    }

    /// A conjunction of no members is the caller's input, named by the call it is given, which Python's
    /// `filter_codes_all` and `filter_ranges_all` refuse too.
    #[test]
    fn a_conjunction_of_no_members_is_the_callers_input() {
        for call in ["filterCodesAll", "filterRangesAll"] {
            let failure = predicate(&[], &[], call).unwrap_err();
            let refusal = format!("{call} needs at least one predicate");
            assert_eq!(invalid_input(&failure), Some(refusal.as_str()));
        }
    }
}
