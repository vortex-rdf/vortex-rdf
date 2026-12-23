//! The candidate checks both dictionary forms make for a term predicate: the
//! candidates' precondition ([`check_candidates`]), each candidate's verdict
//! from its kind ([`kind_verdicts`]), the IRI candidates a prefix's code range
//! decides ([`iri_prefix_to_decide`], [`decide_iris`]), and the verdicts split
//! into passed and undecided codes ([`split_verdicts`]).

use std::ops::Range;

use vortex_buffer::Buffer;

use crate::error::{Result, VortexRdfError};
use crate::store::schema::TermCode;

use super::super::predicates::{KindRanges, TermPredicate, Verdict};
use super::CodeSpace;

/// An [`InvalidInput`](VortexRdfError::InvalidInput) error unless `codes`
/// ascend strictly inside `code_space`: the precondition every candidate
/// read checks before it reads.
pub(in super::super) fn check_candidates(codes: &[TermCode], code_space: CodeSpace) -> Result<()> {
    if let Some(pair) = codes.windows(2).find(|pair| pair[0] >= pair[1]) {
        return Err(VortexRdfError::InvalidInput(format!(
            "codes must be sorted and unique: {} follows {}",
            pair[1], pair[0]
        )));
    }
    // Ascending, so the ends bound every candidate.
    for &code in [codes.first(), codes.last()].into_iter().flatten() {
        if code_space.rank_of(code).is_none() {
            return Err(VortexRdfError::InvalidInput(format!(
                "code {code} is outside the dictionary ({} terms)",
                code_space.len()
            )));
        }
    }
    Ok(())
}

/// Each candidate's verdict from its kind
/// ([`TermPredicate::code_kind_verdicts`]), `Unknown` where only its
/// spelling decides, beside the positions of those candidates in `codes`,
/// ascending: the ones to read.
pub(in super::super) fn kind_verdicts(
    predicate: &TermPredicate,
    kinds: &KindRanges,
    codes: &[TermCode],
) -> (Vec<Verdict>, Vec<usize>) {
    let verdict_of = predicate.code_kind_verdicts(kinds);
    let mut read = Vec::new();
    let verdicts = codes
        .iter()
        .enumerate()
        .map(|(at, &code)| {
            verdict_of(code).unwrap_or_else(|| {
                read.push(at);
                Verdict::Unknown
            })
        })
        .collect();
    (verdicts, read)
}

/// The prefix whose code range decides the IRI candidates
/// [`kind_verdicts`] left to `read` ([`decide_iris`]): `predicate`'s
/// ([`TermPredicate::iri_prefix`]), when the dictionary's IRIs are all
/// bracketed and an IRI is among the candidates to read. `None` otherwise:
/// they are read.
pub(in super::super) fn iri_prefix_to_decide<'p>(
    predicate: &'p TermPredicate,
    bracketed_iris: bool,
    kinds: &KindRanges,
    codes: &[TermCode],
    read: &[usize],
) -> Option<&'p str> {
    if !bracketed_iris {
        return None;
    }
    let prefix = predicate.iri_prefix()?;
    read.iter()
        .any(|&at| kinds.iris.contains(&codes[at]))
        .then_some(prefix)
}

/// Takes the IRI candidates out of `read`, each with its verdict from
/// `passing`, the code range of `<` and an [`iri_prefix_to_decide`]: every
/// IRI spelled `<`, its text, `>` and the prefix holding no `>`, an IRI's
/// `STR()` starts with the prefix exactly when its spelling starts with `<`
/// and the prefix. The other candidates stay to be read.
pub(in super::super) fn decide_iris(
    verdicts: &mut [Verdict],
    read: &mut Vec<usize>,
    codes: &[TermCode],
    iris: &Range<TermCode>,
    passing: &Range<TermCode>,
) {
    read.retain(|&at| {
        let code = codes[at];
        if !iris.contains(&code) {
            return true;
        }
        verdicts[at] = Verdict::from(passing.contains(&code));
        false
    });
}

/// The candidates' verdicts as `(passed, undecided)`, both ascending
/// subsets of `codes`; a code in neither failed.
pub(in super::super) fn split_verdicts(
    codes: &[TermCode],
    verdicts: &[Verdict],
) -> (Buffer<TermCode>, Buffer<TermCode>) {
    let (mut passed, mut undecided) = (Vec::new(), Vec::new());
    for (&code, verdict) in codes.iter().zip(verdicts) {
        match verdict {
            Verdict::True => passed.push(code),
            Verdict::Unknown => undecided.push(code),
            Verdict::False => {}
        }
    }
    (Buffer::from(passed), Buffer::from(undecided))
}
