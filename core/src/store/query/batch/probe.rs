//! [`Probe`]: a pattern of terms or term codes, each position a [`Slot`],
//! with the keeps and the window to apply to its match.

use oxrdf::{GraphName, NamedNode, NamedOrBlankNode, Term};

use crate::CodePattern;
use crate::common::terms::{self, Trust, at};
use crate::error::Result;
use crate::store::layouts::{QuadPattern, TermRef};
use crate::store::query::keep::Keep;
use crate::store::schema::{QuadColumn, Slot, TermCode};

/// One probe: a pattern (`None` = free, as for
/// [`match_pattern`](crate::VortexRdfStore::match_pattern)), each bound
/// position a term or its code in the store's dictionary ([`Slot`]), with
/// the narrowing to apply to its match: keeps per column, then a window. Two
/// probes are equal when built alike: the same slots, the same keeps in the
/// same order, and the same window.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Probe {
    pub subject: Option<Slot<NamedOrBlankNode>>,
    pub predicate: Option<Slot<NamedNode>>,
    pub object: Option<Slot<Term>>,
    pub graph: Option<Slot<GraphName>>,
    /// Keeps applied to the match, planned together as
    /// [`keep_many`](crate::VortexRdfStore::keep_many) plans them: settled
    /// first by the bounds, then applied in column order, whatever order they
    /// are listed in here. A keep of one code on a free subject, predicate or
    /// object may bind that position to its code instead, reading the same
    /// rows in the same order as the probe so bound.
    pub keeps: Vec<(QuadColumn, Keep)>,
    /// Rows to skip before the window (see
    /// [`window`](crate::VortexRdfStore::window)); `0` skips none.
    pub offset: usize,
    /// Rows to take; `None` takes every row after the offset.
    pub limit: Option<usize>,
}

/// A probe of `pattern`'s codes, with no narrowing.
impl From<CodePattern> for Probe {
    fn from(pattern: CodePattern) -> Self {
        Self {
            subject: pattern.subject.map(Slot::Code),
            predicate: pattern.predicate.map(Slot::Code),
            object: pattern.object.map(Slot::Code),
            graph: pattern.graph.map(Slot::Code),
            ..Self::default()
        }
    }
}

impl Probe {
    /// A probe of a pattern of terms, with no narrowing.
    pub fn new(
        subject: Option<NamedOrBlankNode>,
        predicate: Option<NamedNode>,
        object: Option<Term>,
        graph: Option<GraphName>,
    ) -> Self {
        Self {
            subject: subject.map(Slot::Term),
            predicate: predicate.map(Slot::Term),
            object: object.map(Slot::Term),
            graph: graph.map(Slot::Term),
            ..Self::default()
        }
    }

    /// A probe, with no narrowing, of a quad pattern spelled as text: the four
    /// optional term spellings the string-typed frontends (Python, Java and
    /// the CLI) accept. The subject is a named or blank node, the predicate a
    /// named node, the object any term (a bare IRI, without angle brackets,
    /// included), the graph a named or blank node or a default-graph spelling
    /// (`""`, `default`, `[]`); a `None` slot stays free.
    ///
    /// The first invalid slot, in subject-predicate-object-graph order, is an
    /// [`InvalidInput`](crate::VortexRdfError::InvalidInput) error whose
    /// message leads with the slot (`pattern subject:`, `pattern predicate:`,
    /// `pattern object:` or `pattern graph:`), then the term parser's reason.
    /// The CLI picks the hint it reports for a flag by that label.
    pub fn parse(
        subject: Option<&str>,
        predicate: Option<&str>,
        object: Option<&str>,
        graph: Option<&str>,
    ) -> Result<Self> {
        Self::from_slots([subject, predicate, object, graph].map(|term| term.map(Slot::Term)))
    }

    /// A probe, with no narrowing, of a pattern whose bound positions, in
    /// `(s, p, o, g)` order, are each a term spelled as text or a term code:
    /// the slots the bindings take, which bind a position to one or the
    /// other. A spelled term parses, and fails, as [`parse`](Self::parse)'s
    /// do; a code is bound as it is.
    pub fn from_slots(slots: [Option<Slot<&str>>; 4]) -> Result<Self> {
        let [subject, predicate, object, graph] = slots;
        Ok(Self {
            subject: parsed(subject, |s| {
                at("pattern subject", terms::subject(s, Trust::Input))
            })?,
            predicate: parsed(predicate, |p| {
                at("pattern predicate", terms::named_node(p, Trust::Input))
            })?,
            object: parsed(object, |o| {
                at("pattern object", terms::term(o, Trust::Input))
            })?,
            graph: parsed(graph, |g| {
                at("pattern graph", terms::graph_name(g, Trust::Input))
            })?,
            ..Self::default()
        })
    }

    /// This probe with a keep on `column` appended.
    pub fn keep(mut self, column: QuadColumn, keep: Keep) -> Self {
        self.keeps.push((column, keep));
        self
    }

    /// This probe windowed to `limit` rows after `offset`.
    pub fn window(mut self, offset: usize, limit: Option<usize>) -> Self {
        self.offset = offset;
        self.limit = limit;
        self
    }

    /// The rows of the match this probe's window reaches: the offset's and
    /// the limit's, none for a limit of no row, whatever the offset, or
    /// every row without a limit.
    pub(in crate::store::query) fn reach(&self) -> usize {
        match self.limit {
            Some(0) => 0,
            Some(limit) => self.offset.saturating_add(limit),
            None => usize::MAX,
        }
    }

    /// The probe's pattern, as the match takes it.
    pub(super) fn pattern(&self) -> QuadPattern<'_> {
        QuadPattern {
            subject: self.subject.as_ref().map(Slot::as_ref),
            predicate: self.predicate.as_ref().map(Slot::as_ref),
            object: self.object.as_ref().map(Slot::as_ref),
            graph: self.graph.as_ref().map(Slot::as_ref),
        }
    }

    /// What the probe's pattern binds `column` to, a term or a code; `None`
    /// for a free column.
    pub(super) fn bound_slot(&self, column: QuadColumn) -> Option<TermRef<'_>> {
        let pattern = self.pattern();
        match column {
            QuadColumn::S => pattern.subject.map(TermRef::Subject),
            QuadColumn::P => pattern.predicate.map(TermRef::Predicate),
            QuadColumn::O => pattern.object.map(TermRef::Object),
            QuadColumn::G => pattern.graph.map(TermRef::Graph),
        }
    }

    /// The probe's pattern as codes, when it binds no term: what a located
    /// run is asked for.
    pub(crate) fn code_pattern(&self) -> Option<CodePattern> {
        fn code<T>(slot: &Option<Slot<T>>) -> Option<Option<TermCode>> {
            match slot {
                None => Some(None),
                Some(Slot::Code(code)) => Some(Some(*code)),
                Some(Slot::Term(_)) => None,
            }
        }
        Some(CodePattern::new(
            code(&self.subject)?,
            code(&self.predicate)?,
            code(&self.object)?,
            code(&self.graph)?,
        ))
    }
}

/// A position's slot with its spelled term parsed by `parse`, a code kept.
fn parsed<T>(
    slot: Option<Slot<&str>>,
    parse: impl FnOnce(&str) -> Result<T>,
) -> Result<Option<Slot<T>>> {
    slot.map(|slot| match slot {
        Slot::Term(spelled) => parse(spelled).map(Slot::Term),
        Slot::Code(code) => Ok(Slot::Code(code)),
    })
    .transpose()
}

#[cfg(test)]
mod tests;
