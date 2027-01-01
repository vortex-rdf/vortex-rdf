//! The pattern form a match runs on: a [`QuadPattern`] of bound and free
//! terms, the [`PatternCodes`] witness that a layout's prelude
//! ([`ResolvedLayout::prepare_pattern`]) resolved its bound terms, or
//! [`Prepared::Empty`] when one has no code, and the [`Constraints`] the
//! terms still bound lower to: per-column equalities in the layout's own
//! columns.

use oxrdf::{GraphName, NamedNode, NamedOrBlankNode, Term};
use vortex_array::scalar::Scalar;

use super::{LayoutStrategy, ResolvedLayout, typed_object};
use crate::error::{Result, VortexRdfError};
use crate::observe::observe;
use crate::store::schema::{
    COL_O_DATATYPE, COL_O_KIND, COL_O_LANG, COL_O_VALUE, QuadColumn, Slot, TermCode,
};

/// A quad pattern: the four positions, each free or bound to a term or a
/// term's code ([`Slot`]), as one value through every stage of a match. The
/// fast paths clear the components they resolve, and whatever is still
/// bound afterwards is exactly what the residual filter must compare.
#[derive(Clone, Copy, Default)]
pub(crate) struct QuadPattern<'a> {
    pub(crate) subject: Option<Slot<&'a NamedOrBlankNode>>,
    pub(crate) predicate: Option<Slot<&'a NamedNode>>,
    pub(crate) object: Option<Slot<&'a Term>>,
    pub(crate) graph: Option<Slot<&'a GraphName>>,
}

impl<'a> QuadPattern<'a> {
    /// The pattern binding these terms.
    pub(crate) fn new(
        subject: Option<&'a NamedOrBlankNode>,
        predicate: Option<&'a NamedNode>,
        object: Option<&'a Term>,
        graph: Option<&'a GraphName>,
    ) -> Self {
        Self {
            subject: subject.map(Slot::Term),
            predicate: predicate.map(Slot::Term),
            object: object.map(Slot::Term),
            graph: graph.map(Slot::Term),
        }
    }

    /// Whether a bound position is a code, which only a term dictionary
    /// resolves.
    pub(crate) fn binds_codes(&self) -> bool {
        self.bound_roles().any(|term| term.code().is_some())
    }

    /// Whether the pattern binds the predicate and nothing else: over every
    /// base row, it matches every quad with the predicate.
    pub(crate) fn binds_predicate_alone(&self) -> bool {
        self.predicate.is_some()
            && self.subject.is_none()
            && self.object.is_none()
            && self.graph.is_none()
    }

    /// Whether any component is still bound, i.e. whether a residual filter
    /// has anything left to do.
    pub(crate) fn any_bound(&self) -> bool {
        self.subject.is_some()
            || self.predicate.is_some()
            || self.object.is_some()
            || self.graph.is_some()
    }

    /// The bound terms, each tagged with its role, in `s`, `p`, `o`, `g`
    /// order.
    pub(crate) fn bound_roles(&self) -> impl Iterator<Item = TermRef<'a>> {
        [
            self.subject.map(TermRef::Subject),
            self.predicate.map(TermRef::Predicate),
            self.object.map(TermRef::Object),
            self.graph.map(TermRef::Graph),
        ]
        .into_iter()
        .flatten()
    }

    /// The bound roles behind the subject in `(p, o, g)` order, up to the
    /// first unbound one: the prefix a bound subject's run narrows by in a
    /// base sorted by `(s, p, o, g)`, each role searched for inside the run
    /// the previous one left.
    pub(crate) fn prefix_behind_subject(&self) -> impl Iterator<Item = TermRef<'a>> + use<'a> {
        [
            self.predicate.map(TermRef::Predicate),
            self.object.map(TermRef::Object),
            self.graph.map(TermRef::Graph),
        ]
        .into_iter()
        .map_while(|term| term)
    }

    /// Unbind the first `answered` roles of
    /// [`prefix_behind_subject`](Self::prefix_behind_subject): the ones a
    /// prefix probe searched, which the narrowed run now satisfies.
    pub(crate) fn clear_prefix_behind_subject(&mut self, answered: usize) {
        if answered > 0 {
            self.predicate = None;
        }
        if answered > 1 {
            self.object = None;
        }
        if answered > 2 {
            self.graph = None;
        }
    }
}

/// The pattern binding `slot`'s role to it and no other.
impl<'a> From<TermRef<'a>> for QuadPattern<'a> {
    fn from(slot: TermRef<'a>) -> Self {
        let mut pattern = Self::default();
        match slot {
            TermRef::Subject(s) => pattern.subject = Some(s),
            TermRef::Predicate(p) => pattern.predicate = Some(p),
            TermRef::Object(o) => pattern.object = Some(o),
            TermRef::Graph(g) => pattern.graph = Some(g),
        }
        pattern
    }
}

/// A [`QuadPattern`] that owns its terms, so a view can keep it: the pattern
/// whose matches a pending selection holds (see
/// [`ViewSelection::Pending`](crate::store::view::selection::ViewSelection::Pending)).
#[derive(Clone, Debug)]
pub(crate) struct OwnedQuadPattern {
    subject: Option<Slot<NamedOrBlankNode>>,
    predicate: Option<Slot<NamedNode>>,
    object: Option<Slot<Term>>,
    graph: Option<Slot<GraphName>>,
}

impl OwnedQuadPattern {
    /// `pattern`'s slots, their terms owned.
    pub(crate) fn of(pattern: QuadPattern<'_>) -> Self {
        Self {
            subject: pattern.subject.map(Slot::cloned),
            predicate: pattern.predicate.map(Slot::cloned),
            object: pattern.object.map(Slot::cloned),
            graph: pattern.graph.map(Slot::cloned),
        }
    }

    /// One pattern binding what this one and `other` bind: each role bound
    /// by either, to its slot. `None` when the two bind a role to different
    /// slots (two terms, two codes, or a term and a code): no quad holds two
    /// different terms, but whether the layout spells them alike, or a code
    /// codes the term, is the match's to decide, so the caller matches them
    /// one after the other.
    pub(crate) fn and<'a>(&'a self, other: QuadPattern<'a>) -> Option<QuadPattern<'a>> {
        fn both<T: PartialEq>(
            mine: Option<Slot<T>>,
            theirs: Option<Slot<T>>,
        ) -> Option<Option<Slot<T>>> {
            match (mine, theirs) {
                (Some(a), Some(b)) if a != b => None,
                (a, b) => Some(a.or(b)),
            }
        }
        let mine = self.as_pattern();
        Some(QuadPattern {
            subject: both(mine.subject, other.subject)?,
            predicate: both(mine.predicate, other.predicate)?,
            object: both(mine.object, other.object)?,
            graph: both(mine.graph, other.graph)?,
        })
    }

    /// The pattern, its terms borrowed.
    pub(crate) fn as_pattern(&self) -> QuadPattern<'_> {
        QuadPattern {
            subject: self.subject.as_ref().map(Slot::as_ref),
            predicate: self.predicate.as_ref().map(Slot::as_ref),
            object: self.object.as_ref().map(Slot::as_ref),
            graph: self.graph.as_ref().map(Slot::as_ref),
        }
    }
}

/// A bound position of a quad pattern, a term or its code ([`Slot`]),
/// tagged with the role it occupies.
///
/// Carrying the role with the slot is what makes [`PatternCodes`] safe to
/// share across the match: a probe cannot be attributed to the wrong role,
/// because there is no way to name one separately from its slot.
#[derive(Clone, Copy, Debug)]
pub(crate) enum TermRef<'a> {
    Subject(Slot<&'a NamedOrBlankNode>),
    Predicate(Slot<&'a NamedNode>),
    Object(Slot<&'a Term>),
    Graph(Slot<&'a GraphName>),
}

/// A term's N-Triples form, as the columns store it: the default graph
/// renders as the empty string the `g` column holds, not as oxrdf's own
/// `Display` writes it (`DEFAULT`). A code renders as `code N`, for
/// messages: no column stores that form, and no search is made for it.
impl std::fmt::Display for TermRef<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match *self {
            TermRef::Subject(Slot::Term(s)) => write!(f, "{s}"),
            TermRef::Predicate(Slot::Term(p)) => write!(f, "{p}"),
            TermRef::Object(Slot::Term(o)) => write!(f, "{o}"),
            TermRef::Graph(Slot::Term(GraphName::DefaultGraph)) => Ok(()),
            TermRef::Graph(Slot::Term(g)) => write!(f, "{g}"),
            TermRef::Subject(Slot::Code(code))
            | TermRef::Predicate(Slot::Code(code))
            | TermRef::Object(Slot::Code(code))
            | TermRef::Graph(Slot::Code(code)) => write!(f, "code {code}"),
        }
    }
}

/// The bytes a term is rendered with room for from the start: most terms fit,
/// so their string is allocated once. Written piece by piece into an empty
/// one, a term grows it by `realloc`, which glibc serves under a lock
/// whatever the block's size, where a small `malloc` or `free` takes none:
/// lookups by terms on several threads would wait for each other.
const TERM_ROOM: usize = 128;

impl TermRef<'_> {
    /// The column the term's role occupies.
    pub(crate) fn role(&self) -> QuadColumn {
        match self {
            TermRef::Subject(_) => QuadColumn::S,
            TermRef::Predicate(_) => QuadColumn::P,
            TermRef::Object(_) => QuadColumn::O,
            TermRef::Graph(_) => QuadColumn::G,
        }
    }

    /// The code the position binds, when it binds one rather than a term.
    pub(crate) fn code(&self) -> Option<TermCode> {
        match self {
            TermRef::Subject(slot) => slot.code(),
            TermRef::Predicate(slot) => slot.code(),
            TermRef::Object(slot) => slot.code(),
            TermRef::Graph(slot) => slot.code(),
        }
    }

    /// Render a term into `out`, which is cleared first and has room for
    /// [`TERM_ROOM`] bytes from the start: [`Display`](std::fmt::Display)
    /// defines what is written. Never a code's: the prelude takes a code as
    /// its own resolution and refuses one under a layout without a
    /// dictionary.
    fn write_nt(&self, out: &mut String) {
        use std::fmt::Write as _;
        debug_assert!(self.code().is_none(), "{self} has no N-Triples form");
        out.clear();
        out.reserve(TERM_ROOM);
        write!(out, "{self}").expect("writing to a String cannot fail");
    }

    /// The term's N-Triples form, as [`write_nt`](Self::write_nt) renders
    /// it, in a string of its own.
    pub(in crate::store::layouts) fn rendered(&self) -> String {
        let mut out = String::new();
        self.write_nt(&mut out);
        out
    }
}

/// One match's prepared pattern: the term → dictionary-code resolutions the
/// async prelude computed, the layout later probes resolve through, and the
/// buffer bound terms are rendered into.
///
/// A *witness* type: its only constructor is the async prelude
/// ([`prepare_pattern`](ResolvedLayout::prepare_pattern)), the one place a
/// dictionary may perform I/O during a match, and every synchronous probe of
/// the match core is a method on it ([`probe_scalar`](Self::probe_scalar),
/// [`constraints`](Self::constraints)). Holding one proves the prelude ran
/// ("prelude skipped" is unrepresentable), which lets a file-backed
/// dictionary confine its I/O to the prelude, and that it resolved every
/// bound role: a prelude that finds a term the dictionary lacks stops there
/// and hands back [`Prepared::Empty`] instead, so no probe ever reads a role
/// it left unresolved.
///
/// The role cache memoizes: `match_base`'s stages (the unmatchable-pattern
/// gate, the sorted-subject probe, the index probes, the residual
/// constraints) derive the same term → code mapping, and caching per role
/// keeps a fully bound pattern to one dictionary search and one render per
/// bound term. The render goes into `scratch`: a term's N-Triples form is
/// needed only long enough to search the dictionary with it, so one buffer
/// serves all four roles and every stage.
///
/// Scoped to a single `match_base`.
pub(crate) struct PatternCodes {
    /// Per role: `None` = not resolved yet, `Some(None)` = resolved and absent
    /// from the dictionary (so the pattern cannot match).
    roles: [Option<Option<TermCode>>; 4],
    /// Reused render target for the bound terms; see the type docs.
    scratch: String,
    /// The layout the prelude prepared the pattern under, which fixes how a
    /// probe is answered: the string layouts probe with the rendered term
    /// itself (`TypedObject`'s constraints decomposing the object into its
    /// typed sub-columns), the Dictionary layout with the code the prelude
    /// resolved for the term's role under either residency, so the role
    /// cache is the complete answer and no probe reaches the dictionary.
    layout: LayoutStrategy,
}

impl PatternCodes {
    /// A fresh witness prepared under `layout`, reachable only from the async
    /// prelude ([`prepare_pattern`](ResolvedLayout::prepare_pattern)), which
    /// is what makes holding a `PatternCodes` proof that the prelude ran.
    fn new(layout: LayoutStrategy) -> Self {
        Self {
            roles: [None; 4],
            scratch: String::new(),
            layout,
        }
    }

    /// Take each code slot of `pattern` as its role's resolution: a code is
    /// its own, with no render and no search. What the prelude does first,
    /// so only term slots reach the dictionary.
    fn take_codes(&mut self, pattern: QuadPattern<'_>) {
        for term in pattern.bound_roles() {
            if let Some(code) = term.code() {
                self.roles[term.role().index()] = Some(Some(code));
            }
        }
    }

    /// The code for `term`'s role, resolved through `f` the first time only:
    /// `term` is rendered into the shared scratch buffer on a miss and not
    /// rendered at all on a hit. How the prelude seeds the cache.
    pub(in crate::store::layouts) fn resolve(
        &mut self,
        term: TermRef<'_>,
        f: impl FnOnce(&str) -> Option<TermCode>,
    ) -> Option<TermCode> {
        let role = term.role().index();
        if let Some(cached) = self.roles[role] {
            return cached;
        }
        term.write_nt(&mut self.scratch);
        observe!(TermResolved);
        let resolved = f(&self.scratch);
        self.roles[role] = Some(resolved);
        resolved
    }

    /// Seed `term`'s role with `code`, resolved without the rendered term (a
    /// file-backed dictionary's window search), unless the role is cached
    /// already.
    pub(in crate::store::layouts) fn seed(&mut self, term: TermRef<'_>, code: Option<TermCode>) {
        self.roles[term.role().index()].get_or_insert(code);
    }

    /// `term`'s N-Triples form in the shared scratch buffer, for the layouts
    /// that probe with the string itself (no dictionary code to cache).
    fn render(&mut self, term: TermRef<'_>) -> &str {
        term.write_nt(&mut self.scratch);
        &self.scratch
    }

    /// Whether this witness probes with the rendered term itself rather than
    /// a dictionary code: the `Default` and `TypedObject` layouts.
    fn probes_by_string(&self) -> bool {
        self.layout != LayoutStrategy::Dictionary
    }

    /// The dictionary code for `term`'s role, from the role cache the prelude
    /// seeded with every bound role.
    ///
    /// The error arm is the residual contract a witness cannot encode in its
    /// type: a probe for a role the prepared pattern never bound, which no
    /// synchronous resolver answers. `None` is reserved for "resolved and
    /// absent from the dictionary", so an unresolvable probe must be an
    /// error: answering `None` would fabricate an empty match result.
    fn code(&self, term: TermRef<'_>) -> Result<Option<TermCode>> {
        self.roles[term.role().index()].ok_or_else(|| {
            VortexRdfError::Deserialization(format!(
                "no code resolution for {term}: the prepared pattern does not bind its role, \
                 and no probe reaches the dictionary outside the prelude"
            ))
        })
    }

    /// The scalar a term column is probed with (the primary `s` column, a
    /// secondary index's value column, or a pushed-down filter equality).
    /// Under the Dictionary layout it is the term's code, its rank in the
    /// dictionary's order, by type and then by value; `None` means the
    /// term is absent from the dictionary and matches nothing. The string
    /// layouts probe with the rendered term itself.
    ///
    /// Memoized per role, so one match performs a single dictionary search
    /// and a single render per bound term however many stages and indexes ask
    /// for the same probe.
    pub(crate) fn probe_scalar(&mut self, term: TermRef<'_>) -> Result<Option<Scalar>> {
        if self.probes_by_string() {
            return Ok(Some(Scalar::from(self.render(term))));
        }
        Ok(self.code(term)?.map(Scalar::from))
    }

    /// The code a code column's probes search for `term`: its
    /// [`probe_scalar`](Self::probe_scalar) under the Dictionary layout.
    /// `None` for a term the dictionary lacks, and under the string layouts,
    /// whose columns hold terms rather than codes.
    pub(crate) fn probe_code(&self, term: TermRef<'_>) -> Result<Option<TermCode>> {
        if self.probes_by_string() {
            return Ok(None);
        }
        self.code(term)
    }

    /// Whether the layout proves the pattern matches no row: a bound term
    /// that resolved to no dictionary code, which the prelude answers as
    /// [`Prepared::Empty`].
    ///
    /// The allocation-free form of testing [`Constraints::AlwaysFalse`]: it
    /// reads the role cache instead of compiling the per-column equalities
    /// only to discard them. The string layouts probe with the term itself
    /// and have no code to miss, so they answer `false` without touching the
    /// cache.
    fn provably_empty(&self, pattern: QuadPattern<'_>) -> bool {
        !self.probes_by_string()
            && pattern
                .bound_roles()
                .any(|term| matches!(self.roles[term.role().index()], Some(None)))
    }

    /// `pattern` compiled into per-column equality constraints: the
    /// layout-specific term → (column, scalar) mapping, the single source of
    /// truth both the in-memory mask scan and the pushed-down file filter
    /// consume. Bound terms compile in `s`, `p`, `o`, `g` order: the rendered
    /// term per string column, the object's typed sub-columns under
    /// `TypedObject`, and under the Dictionary layout (either residency) the
    /// term's code; a term absent from the dictionary compiles to
    /// [`Constraints::AlwaysFalse`].
    pub(crate) fn constraints(&mut self, pattern: QuadPattern<'_>) -> Result<Constraints> {
        let typed_object = self.layout == LayoutStrategy::TypedObject;
        let mut eqs: Vec<(&'static str, Scalar)> = Vec::new();
        for term in pattern.bound_roles() {
            if typed_object && let TermRef::Object(Slot::Term(object)) = term {
                let (kind, value, dt, lang) = typed_object::decompose_object(object);
                eqs.push((COL_O_KIND, Scalar::from(kind)));
                eqs.push((COL_O_VALUE, Scalar::from(value.as_str())));
                if let Some(dt_str) = dt {
                    eqs.push((COL_O_DATATYPE, Scalar::from(dt_str.as_str())));
                }
                if let Some(lang_str) = lang {
                    eqs.push((COL_O_LANG, Scalar::from(lang_str.as_str())));
                }
            } else if self.probes_by_string() {
                eqs.push((term.role().name(), Scalar::from(self.render(term))));
            } else {
                match self.code(term)? {
                    Some(code) => eqs.push((term.role().name(), Scalar::from(code))),
                    None => return Ok(Constraints::AlwaysFalse),
                }
            }
        }
        Ok(Constraints::Eq(eqs))
    }
}

/// What the match prelude ([`prepare_pattern`](ResolvedLayout::prepare_pattern))
/// found: that the layout proves the pattern matches no row, or the witness
/// every synchronous probe of the match runs on.
pub(crate) enum Prepared {
    /// A bound term the dictionary lacks: no row matches, and no probe runs.
    /// The prelude stops at that term, leaving the roles after it unresolved.
    Empty,
    /// Every bound role resolved ([`PatternCodes`]).
    Codes(PatternCodes),
}

/// Column equality constraints a quad pattern compiles to under a given
/// layout: the single source of truth consumed by both the in-memory mask
/// scan and the pushed-down file filter in `match_pattern`.
pub(crate) enum Constraints {
    /// A bound term cannot match any quad (e.g. absent from the dictionary).
    AlwaysFalse,
    /// Conjunction of per-column equalities; empty means unconstrained.
    Eq(Vec<(&'static str, Scalar)>),
}

impl ResolvedLayout {
    /// `pattern` prepared for the synchronous match core: every bound term
    /// the layout probes by code pre-resolved into the [`PatternCodes`]
    /// witness the core's probes run on, or [`Prepared::Empty`] when a bound
    /// term resolves to no code: such a pattern needs no search and no scan
    /// on either backend. The one point in a match where a dictionary may
    /// perform I/O (see [`DictAccess::resolve_pattern`]), which is why this
    /// prelude is the witness's only constructor. The string layouts have
    /// nothing to resolve, so their preparation never suspends and is never
    /// empty.
    pub(crate) async fn prepare_pattern(&self, pattern: QuadPattern<'_>) -> Result<Prepared> {
        observe!(PatternPrepared);
        let mut codes = PatternCodes::new(self.strategy());
        if let ResolvedLayout::Dictionary(access) = self {
            codes.take_codes(pattern);
            access.resolve_pattern(pattern, &mut codes).await?;
        } else if pattern.binds_codes() {
            return Err(VortexRdfError::InvalidOperation(format!(
                "a {} store has no term dictionary to resolve a code with",
                self.strategy()
            )));
        }
        Ok(if codes.provably_empty(pattern) {
            Prepared::Empty
        } else {
            Prepared::Codes(codes)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::schema::COL_S;

    /// The prelude answers a pattern binding a term the dictionary lacks as
    /// `Prepared::Empty`, and any other with a witness that resolved every
    /// bound role: each probes with its code, and only a role the pattern
    /// leaves free has no resolution.
    #[tokio::test]
    async fn prelude_is_empty_or_resolves_every_bound_role() {
        use crate::LayoutStrategy;

        let quads = crate::tests::modular_quads(30, 3, 4);
        let store =
            crate::tests::built_store(quads.clone(), LayoutStrategy::Dictionary, vec![]).await;
        let (s, p, o) = (&quads[1].subject, &quads[1].predicate, &quads[1].object);
        let absent = NamedNode::new_unchecked("http://example.org/absent");
        let prepare = |pattern| store.layout.prepare_pattern(pattern);
        let empty = prepare(QuadPattern::new(Some(s), Some(&absent), Some(o), None));
        assert!(matches!(empty.await.unwrap(), Prepared::Empty));
        let pattern = QuadPattern::new(Some(s), Some(p), Some(o), None);
        let Prepared::Codes(codes) = prepare(pattern).await.unwrap() else {
            panic!("every term is in the dictionary");
        };
        for term in [
            TermRef::Subject(Slot::Term(s)),
            TermRef::Predicate(Slot::Term(p)),
            TermRef::Object(Slot::Term(o)),
        ] {
            assert!(codes.probe_code(term).unwrap().is_some(), "{term}");
        }
        let graph = GraphName::DefaultGraph;
        assert!(
            codes
                .probe_code(TermRef::Graph(Slot::Term(&graph)))
                .is_err()
        );
    }

    /// A witness prepared under the Dictionary layout answers a probe for a
    /// role the prelude never seeded with an error, and from the role cache
    /// once it is seeded.
    #[test]
    fn preresolved_witness_declines_unseeded_role() {
        let subject = NamedOrBlankNode::from(NamedNode::new("http://example.org/s").unwrap());
        let pattern = QuadPattern::new(Some(&subject), None, None, None);
        let mut codes = PatternCodes::new(LayoutStrategy::Dictionary);
        assert!(matches!(
            codes.constraints(pattern),
            Err(VortexRdfError::Deserialization(_))
        ));

        assert_eq!(
            codes.resolve(TermRef::Subject(Slot::Term(&subject)), |_| Some(7)),
            Some(7)
        );
        match codes.constraints(pattern).unwrap() {
            Constraints::Eq(eqs) => assert_eq!(eqs, vec![(COL_S, Scalar::from(7 as TermCode))]),
            Constraints::AlwaysFalse => panic!("a seeded role compiles to an equality"),
        }
    }
}
