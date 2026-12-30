//! What a predicate decides over a dictionary's codes before a term is read,
//! under either residency. A candidate's part of its type section decides it
//! where every term of the part gets one verdict
//! ([`TermPredicate::part_verdict`]); a comparison cuts a section's valued
//! part in runs of codes, one verdict each, found by searches of the
//! section's values ([`value_runs`]): a numeric one each numeric section, and
//! one of dates or dateTimes the section of its constant's datatype whose
//! values have a timezone where the constant has one and none where it has
//! none. A `STR()` prefix cuts the IRIs in three, found by a search of their
//! terms ([`prefix_runs`]). Where a column's values stand in no such runs, a
//! candidate's own value decides it ([`TermPredicate::value_verdict`]). Only
//! a candidate none of these decides is left for its term to be read.

use std::ops::Range;

use crate::error::{Result, VortexRdfError};
use crate::store::schema::TermCode;

use super::order::{OrderedBy, TermClass, TermValue, TypeSection, TypeSectionMap};
use super::predicates::{Comparison, PartVerdict, TermPredicate, Verdict};

/// What a verdict reads of a dictionary before any candidate's term, under
/// either residency: the values of its valued terms, and where a prefix's
/// IRIs stand among its codes. The reads are `Send`, so a caller's future
/// over them is.
pub(super) trait VerdictReads: Sync {
    /// The value of the term `code`, a valued term of `section`.
    fn value_of(
        &self,
        section: &TypeSection<'_>,
        code: TermCode,
    ) -> impl Future<Output = Result<TermValue>> + Send;

    /// The first of `codes`, a run of `section`'s valued terms, whose value
    /// is not `below`; `codes.end` when every one's is. `below` holds for
    /// the values of the run's first terms and for no value after them.
    fn first_not(
        &self,
        section: &TypeSection<'_>,
        codes: Range<TermCode>,
        below: impl Fn(TermValue) -> bool + Send + Sync,
    ) -> impl Future<Output = Result<TermCode>> + Send;

    /// The codes of the IRIs whose text starts with `prefix`, which holds
    /// no `>`: one run of them, found by a search of their terms. `None`
    /// where an IRI of the dictionary may not be spelled `<`, its text and
    /// `>`, so that its place among the codes does not tell how its `STR()`
    /// starts.
    fn iri_prefix_codes(
        &self,
        prefix: &str,
    ) -> impl Future<Output = Result<Option<Range<TermCode>>>> + Send;
}

/// What the values of `codes`, a run of `section`'s valued terms, ascend
/// by: the column holding them, or the two that give a zoned date's first
/// moment. An `InvalidOperation` error for no code, for codes outside the
/// section's valued part and for a section with no column.
pub(super) fn order_of(section: &TypeSection<'_>, codes: &Range<TermCode>) -> Result<OrderedBy> {
    let valued = section.valued();
    let inside = valued.start <= codes.start && codes.start < codes.end && codes.end <= valued.end;
    section.ordered_by().filter(|_| inside).ok_or_else(|| {
        VortexRdfError::InvalidOperation(format!(
            "codes {codes:?} are not valued terms of the dictionary's section {}",
            section.index()
        ))
    })
}

/// What decides the codes of one run.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Decision {
    /// Every code of the run gets this verdict.
    Verdict(Verdict),
    /// A code's value in its section's column decides it
    /// ([`TermPredicate::value_verdict`]).
    Value,
    /// A code's term decides it: it is read.
    Text,
}

impl Decision {
    /// The decision of a conjunction of two members that decide a run as
    /// `self` and `other`: failed where a member fails; else by the term
    /// where one reads it, by the value where one compares it, and
    /// undecided where one is.
    fn and(self, other: Decision) -> Decision {
        use Decision::{Text, Value};
        match (self, other) {
            (Decision::Verdict(Verdict::False), _) | (_, Decision::Verdict(Verdict::False)) => {
                Decision::Verdict(Verdict::False)
            }
            (Text, _) | (_, Text) => Text,
            (Value, _) | (_, Value) => Value,
            (Decision::Verdict(Verdict::Unknown), _) | (_, Decision::Verdict(Verdict::Unknown)) => {
                Decision::Verdict(Verdict::Unknown)
            }
            (Decision::Verdict(Verdict::True), Decision::Verdict(Verdict::True)) => {
                Decision::Verdict(Verdict::True)
            }
        }
    }
}

impl From<PartVerdict> for Decision {
    fn from(part: PartVerdict) -> Self {
        match part {
            PartVerdict::All(verdict) => Decision::Verdict(verdict),
            PartVerdict::ByValue => Decision::Value,
            PartVerdict::ByText => Decision::Text,
        }
    }
}

/// A run of codes one thing decides.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Run {
    pub(super) codes: Range<TermCode>,
    pub(super) decision: Decision,
}

/// Runs in code order, each starting where the one before ends, no two
/// neighbours decided alike.
#[derive(Debug, Default)]
pub(super) struct Runs(Vec<Run>);

impl Runs {
    /// Add the run of `codes` after the last one: none for no code, and
    /// one run with the last where both are decided alike.
    fn push(&mut self, codes: Range<TermCode>, decision: Decision) {
        if codes.is_empty() {
            return;
        }
        match self.0.last_mut() {
            Some(last) if last.decision == decision && last.codes.end == codes.start => {
                last.codes.end = codes.end;
            }
            _ => self.0.push(Run { codes, decision }),
        }
    }

    /// The runs of the conjunction of two members whose runs over the same
    /// codes are `self` and `other`.
    fn and(&self, other: &Runs) -> Runs {
        let mut both = Runs::default();
        let (mut mine, mut theirs) = (self.0.iter().peekable(), other.0.iter().peekable());
        while let (Some(a), Some(b)) = (mine.peek(), theirs.peek()) {
            let start = a.codes.start.max(b.codes.start);
            let end = a.codes.end.min(b.codes.end);
            both.push(start..end, a.decision.and(b.decision));
            if a.codes.end == end {
                mine.next();
            }
            if b.codes.end == end {
                theirs.next();
            }
        }
        both
    }

    pub(super) fn iter(&self) -> impl Iterator<Item = &Run> {
        self.0.iter()
    }
}

/// The members of `predicate` as one conjunction: itself, or the members a
/// conjunction nests, which hold together exactly when it does.
fn members<'p>(predicate: &'p TermPredicate, out: &mut Vec<&'p TermPredicate>) {
    match predicate {
        TermPredicate::All(nested) => nested.iter().for_each(|member| members(member, out)),
        member => out.push(member),
    }
}

/// The runs of one part of `section`, its valued part (`valued`) or its
/// tail, under `predicate`. A part the values decide is cut where a
/// comparison's verdict changes ([`value_runs`]), and the IRIs where a
/// prefix's begin and end ([`prefix_runs`]), member by member of a
/// conjunction, which fails where one fails; any other part is one run.
pub(super) async fn part_runs(
    values: &impl VerdictReads,
    predicate: &TermPredicate,
    section: &TypeSection<'_>,
    valued: bool,
) -> Result<Runs> {
    let codes = if valued {
        section.valued()
    } else {
        section.tail()
    };
    let (class, label) = (section.class(), section.label());
    let whole = |decision: Decision| {
        let mut runs = Runs::default();
        runs.push(codes.clone(), decision);
        runs
    };
    let part = predicate.part_verdict(class, label, valued);
    let cut = match part {
        PartVerdict::All(_) => false,
        PartVerdict::ByValue => true,
        PartVerdict::ByText => class == TermClass::Iri,
    };
    if !cut || codes.is_empty() {
        return Ok(whole(part.into()));
    }
    let mut leaves = Vec::new();
    members(predicate, &mut leaves);
    let mut runs = whole(Decision::Verdict(Verdict::True));
    for member in leaves {
        let part = member.part_verdict(class, label, valued);
        let of_member = match (member.comparison(), part) {
            (Some(comparison), PartVerdict::ByValue) => {
                value_runs(values, comparison, section).await?
            }
            (_, PartVerdict::ByText) if class == TermClass::Iri => {
                prefix_runs(values, member, codes.clone()).await?
            }
            (_, part) => whole(part.into()),
        };
        runs = runs.and(&of_member);
    }
    Ok(runs)
}

/// The runs a member on the text of the IRIs cuts their `codes` in: a
/// `STR()` prefix ([`TermPredicate::iri_prefix`]) passes the IRIs whose
/// text starts with it, one run of them, and fails those before and after,
/// where every IRI is spelled `<`, its text and `>`
/// ([`VerdictReads::iri_prefix_codes`]). Any other member, and a prefix
/// over IRIs that may not close, reads each IRI.
async fn prefix_runs(
    values: &impl VerdictReads,
    member: &TermPredicate,
    codes: Range<TermCode>,
) -> Result<Runs> {
    let mut runs = Runs::default();
    let passing = match member.iri_prefix() {
        Some(prefix) => values.iri_prefix_codes(prefix).await?,
        None => None,
    };
    let Some(passing) = passing else {
        runs.push(codes, Decision::Text);
        return Ok(runs);
    };
    let start = passing.start.clamp(codes.start, codes.end);
    let end = passing.end.clamp(start, codes.end);
    runs.push(codes.start..start, Decision::Verdict(Verdict::False));
    runs.push(start..end, Decision::Verdict(Verdict::True));
    runs.push(end..codes.end, Decision::Verdict(Verdict::False));
    Ok(runs)
}

/// The runs a comparison cuts the valued part of `section` in, a part its
/// values decide: as the section's values ascend their standings against the
/// constant do not descend ([`Comparison::standing`]), so each standing's
/// values are one run of codes, bounded by a search of the values, and get
/// one verdict. Where the standings do not ascend (a decimal column's long
/// fractions against a float or a double), each code's own value decides it.
async fn value_runs(
    values: &impl VerdictReads,
    comparison: Comparison<'_>,
    section: &TypeSection<'_>,
) -> Result<Runs> {
    let mut runs = Runs::default();
    let valued = section.valued();
    if !comparison.standings_ascend(section.has_long_fractions()) {
        runs.push(valued, Decision::Value);
        return Ok(runs);
    }
    let standing = |value: TermValue| {
        comparison.standing(value).ok_or_else(|| {
            VortexRdfError::Deserialization(format!(
                "the dictionary's {:?} section {:?} holds {value:?}, no value of its column",
                section.class(),
                section.label()
            ))
        })
    };
    let mut at = valued.start;
    while at < valued.end {
        let first = standing(values.value_of(section, at).await?)?;
        let last = standing(values.value_of(section, valued.end - 1).await?)?;
        let end = if last.rank() == first.rank() {
            valued.end
        } else {
            let same = |value| {
                comparison
                    .standing(value)
                    .is_some_and(|s| s.rank() <= first.rank())
            };
            values.first_not(section, at + 1..valued.end, same).await?
        };
        runs.push(at..end, Decision::Verdict(first.verdict(comparison.op())));
        at = end;
    }
    Ok(runs)
}

/// Each of the candidate `codes`' verdict where its part, a code range or
/// its value decides it, `Unknown` where only its term does, beside the
/// positions of those candidates in `codes`, ascending: the ones to read.
/// `codes` ascend strictly inside the dictionary. Only the sections the
/// candidates are in are looked at.
pub(super) async fn decide(
    values: &impl VerdictReads,
    sections: &TypeSectionMap,
    predicate: &TermPredicate,
    codes: &[TermCode],
) -> Result<(Vec<Verdict>, Vec<usize>)> {
    let mut verdicts = vec![Verdict::Unknown; codes.len()];
    let mut read = Vec::new();
    let mut at = 0;
    while at < codes.len() {
        let Some(index) = sections.section_of_code(codes[at]) else {
            // In no section: no term the predicates speak of.
            at += 1;
            continue;
        };
        let section = sections.section(index);
        for valued in [true, false] {
            let part = if valued {
                section.valued()
            } else {
                section.tail()
            };
            let end = at + codes[at..].partition_point(|&code| code < part.end);
            if end == at {
                continue;
            }
            let runs = part_runs(values, predicate, &section, valued).await?;
            let mut runs = runs.iter().peekable();
            for (i, &code) in codes[at..end].iter().enumerate() {
                while runs.next_if(|run| run.codes.end <= code).is_some() {}
                let decision = runs.peek().map(|run| run.decision);
                let verdict = match decision {
                    Some(Decision::Verdict(verdict)) => Some(verdict),
                    Some(Decision::Value) => {
                        let value = values.value_of(&section, code).await?;
                        predicate.value_verdict(section.class(), section.label(), value)
                    }
                    Some(Decision::Text) | None => None,
                };
                match verdict {
                    Some(verdict) => verdicts[at + i] = verdict,
                    None => read.push(at + i),
                }
            }
            at = end;
        }
    }
    Ok((verdicts, read))
}

/// The codes a term predicate decides by the dictionary's order: the code
/// ranges whose terms pass it and the ranges it leaves undecided, each list
/// ascending with a code between any two of its ranges, and no code in
/// both. Every other code of the dictionary fails. A range is undecided
/// where a term's text or its own value decides, or where no predicate
/// speaks of its terms: `filter_codes` answers for the codes of it a
/// caller's rows hold.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FilterRanges {
    /// The codes whose terms pass.
    pub passed: Vec<Range<TermCode>>,
    /// The codes the dictionary's order does not decide.
    pub undecided: Vec<Range<TermCode>>,
}

impl FilterRanges {
    /// Add `codes`, which follow every range of `ranges`, as one range
    /// with the last where they start at its end.
    fn push(ranges: &mut Vec<Range<TermCode>>, codes: Range<TermCode>) {
        match ranges.last_mut() {
            Some(last) if last.end == codes.start => last.end = codes.end,
            _ => ranges.push(codes),
        }
    }
}

/// The code ranges `predicate` passes and those it leaves undecided over
/// the whole dictionary ([`FilterRanges`]): the runs of each part of each
/// section ([`part_runs`]) pass where their verdict is true, fail where it
/// is false, and are undecided where a term's value or text decides or
/// nothing here does. No term is read but those the bounds of a prefix's
/// IRIs are searched among.
pub(super) async fn ranges(
    values: &impl VerdictReads,
    sections: &TypeSectionMap,
    predicate: &TermPredicate,
) -> Result<FilterRanges> {
    let mut found = FilterRanges::default();
    for section in sections.iter() {
        for valued in [true, false] {
            for run in part_runs(values, predicate, &section, valued).await?.iter() {
                let ranges = match run.decision {
                    Decision::Verdict(Verdict::True) => &mut found.passed,
                    Decision::Verdict(Verdict::False) => continue,
                    Decision::Verdict(Verdict::Unknown) | Decision::Value | Decision::Text => {
                        &mut found.undecided
                    }
                };
                FilterRanges::push(ranges, run.codes.clone());
            }
        }
    }
    Ok(found)
}

#[cfg(test)]
pub(crate) mod tests;
