//! What a predicate decides for a part of a type section before a term of
//! it is read: a section holds the terms of one class and one language tag
//! or datatype, and its valued part those whose lexical form decodes into a
//! value, so its class, its label and the part often give the verdict
//! [`eval`](TermPredicate::eval) gives each of its terms. A comparison is
//! decided by value in the valued part of a numeric section, or of the
//! section of the constant's datatype whose dates or dateTimes have a
//! timezone where the constant has one and none where it has none. The
//! values of the other section of that datatype are undecided whole, and so
//! is the tail of the literals with a timezone; the tail of the others is
//! read.

use crate::common::vocab::{RDF_LANG_STRING, XSD_STRING};

use super::super::order::{TermClass, TermValue};
use super::literal::{Kind, lang_matches};
use super::{NumOp, TermPredicate, Verdict};

/// What a predicate decides for the terms of one part of a type section,
/// its valued part or its tail.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PartVerdict {
    /// Every term of the part gets this verdict.
    All(Verdict),
    /// A term's value in the section's column decides
    /// ([`TermPredicate::value_verdict`]).
    ByValue,
    /// A term's text decides: it is read.
    ByText,
}

/// The datatype `datatype()` reports for the literals of the section of
/// `class` and `label`.
fn datatype_of(class: TermClass, label: &str) -> &str {
    match class {
        TermClass::String => XSD_STRING,
        TermClass::LangString => RDF_LANG_STRING,
        _ => label,
    }
}

/// The language tag `lang()` reports for the literals of the section of
/// `class` and `label`: empty for an untagged literal.
fn lang_of(class: TermClass, label: &str) -> &str {
    match class {
        TermClass::LangString => label,
        _ => "",
    }
}

impl TermPredicate {
    /// What the predicate decides for the valued part (`valued`) or the
    /// tail of the section of `class` and `label`: the verdict
    /// [`eval`](Self::eval) gives every term of it, or what decides a term
    /// there.
    pub(crate) fn part_verdict(&self, class: TermClass, label: &str, valued: bool) -> PartVerdict {
        use PartVerdict::{All, ByText, ByValue};
        let kind = class.kind();
        if kind == Kind::Other {
            // Neither the default graph's name nor a foreign spelling is a
            // term the predicates speak of.
            return All(Verdict::Unknown);
        }
        match self {
            TermPredicate::IsLiteral => All(Verdict::from(kind == Kind::Literal)),
            TermPredicate::IsIri => All(Verdict::from(kind == Kind::Iri)),
            TermPredicate::IsBlank => All(Verdict::from(kind == Kind::Blank)),
            TermPredicate::All(members) => {
                let mut whole = All(Verdict::True);
                for member in members {
                    whole = match (member.part_verdict(class, label, valued), whole) {
                        (All(Verdict::False), _) => return All(Verdict::False),
                        (All(Verdict::True), whole) => whole,
                        (ByText, _) | (_, ByText) => ByText,
                        (ByValue, _) | (_, ByValue) => ByValue,
                        (All(Verdict::Unknown), All(_)) => All(Verdict::Unknown),
                    };
                }
                whole
            }
            TermPredicate::Text(text) => text.part_verdict(class, label, valued),
            // Term inequality holds for every non-literal; any other
            // comparison of one, and its datatype or language, is a type
            // error.
            TermPredicate::Num(NumOp::Ne, _) | TermPredicate::Temporal(NumOp::Ne, _)
                if kind != Kind::Literal =>
            {
                All(Verdict::True)
            }
            _ if kind != Kind::Literal => All(Verdict::False),
            // A literal that does not split has no suffix to read.
            _ if class == TermClass::Malformed => All(Verdict::Unknown),
            TermPredicate::Datatype(datatype) => {
                All(Verdict::from(datatype_of(class, label) == datatype))
            }
            TermPredicate::Lang(tag) => All(Verdict::from(lang_of(class, label) == tag)),
            TermPredicate::LangMatches(range) => All(match class {
                TermClass::LangString => lang_matches(label, range),
                // `langMatches("", range)` is false for every range.
                _ => Verdict::False,
            }),
            TermPredicate::Num(op, number) => match class {
                TermClass::Numeric if !valued => ByText,
                TermClass::Numeric if number.is_decided() => ByValue,
                // The model leaves every comparison with such a constant
                // to the engine.
                TermClass::Numeric => All(Verdict::Unknown),
                _ => All(number.without_value(*op, datatype_of(class, label))),
            },
            TermPredicate::Temporal(op, constant) => match class {
                TermClass::Temporal | TermClass::TemporalZoned if constant.is_of(label) => {
                    constant.part_verdict(class, valued)
                }
                _ => All(constant.without_value(*op, datatype_of(class, label))),
            },
        }
    }

    /// The verdict of a valued term of the section of `class` and `label`
    /// whose value in the section's column is `value`, where
    /// [`part_verdict`](Self::part_verdict) has the part or the value
    /// decide it; `None` where the term's text does.
    pub(crate) fn value_verdict(
        &self,
        class: TermClass,
        label: &str,
        value: TermValue,
    ) -> Option<Verdict> {
        match self.part_verdict(class, label, true) {
            PartVerdict::All(verdict) => Some(verdict),
            PartVerdict::ByText => None,
            PartVerdict::ByValue => match self {
                TermPredicate::All(members) => {
                    let mut whole = Verdict::True;
                    for member in members {
                        match member.value_verdict(class, label, value)? {
                            Verdict::False => return Some(Verdict::False),
                            Verdict::Unknown => whole = Verdict::Unknown,
                            Verdict::True => {}
                        }
                    }
                    Some(whole)
                }
                _ => {
                    let comparison = self.comparison()?;
                    Some(comparison.standing(value)?.verdict(comparison.op()))
                }
            },
        }
    }
}

#[cfg(test)]
mod tests;
