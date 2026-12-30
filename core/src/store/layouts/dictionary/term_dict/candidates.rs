//! The candidate checks both dictionary forms make for a term predicate
//! around what their sections, code ranges and values decide
//! ([`decide`](super::super::verdicts::decide)): the candidates'
//! precondition ([`check_candidates`]), and the verdicts split into passed
//! and undecided codes ([`split_verdicts`]).

use vortex_buffer::Buffer;

use crate::error::{Result, VortexRdfError};
use crate::store::schema::TermCode;

use super::super::predicates::Verdict;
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
            return Err(outside_dictionary(code, code_space.len()));
        }
    }
    Ok(())
}

/// The error of a caller's code outside a dictionary of `terms` terms.
pub(in super::super) fn outside_dictionary(code: TermCode, terms: usize) -> VortexRdfError {
    VortexRdfError::InvalidInput(format!(
        "code {code} is outside the dictionary ({terms} terms)"
    ))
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
