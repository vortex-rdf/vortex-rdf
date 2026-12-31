//! The store the same-path test reads, and its cases: 2,000 products, each
//! with a type, four features and a label, and a catalog of 4,200 offers,
//! half of each in `g1`; and the patterns, keeps and forced hooks that land
//! each of the planner's rules on either side for some read.

use oxrdf::vocab::{rdf, rdfs};

use super::*;
use crate::store::test_hooks::{ForcedGapRows, ForcedListingTestRows, ForcedLookupTestRows};
use crate::{CodePattern, Keep, Probe, QuadColumn};

/// Products in the store: 12,000 of its 16,200 quads.
pub(super) const PRODUCTS: usize = 2_000;

/// Offers the catalog lists, beside the products' quads: one subject's
/// rows of one predicate, too many for a located keep to read for less than
/// a test of the view holding them (at 3 rows each, 12,600 rows, against
/// the view's 2,100 or 4,200 rows and 8,192 more).
const OFFERS: usize = 4_200;

/// Features the products have, each held by 20 products, 10 of them in `g1`.
const FEATURES: usize = 400;

/// Product types: product `i` is of type `i % 7`.
const TYPES: usize = 7;

/// Product `i`, zero-padded so that its code follows its number.
fn product(i: usize) -> NamedNode {
    iri(&format!("product{i:05}"))
}

/// Feature `j`, zero-padded so that its code follows its number.
fn feature(j: usize) -> NamedNode {
    iri(&format!("feature{j:04}"))
}

/// Product type `k`.
fn product_type(k: usize) -> NamedNode {
    iri(&format!("Type{k}"))
}

/// The predicate of a product's features.
fn has_feature() -> NamedNode {
    iri("productFeature")
}

/// The subject that lists every offer.
fn catalog() -> NamedNode {
    iri("catalog")
}

/// The predicate of the catalog's offers.
fn lists() -> NamedNode {
    iri("lists")
}

/// Offer `k`, zero-padded so that its code follows its number.
fn offer(k: usize) -> NamedNode {
    iri(&format!("offer{k:04}"))
}

/// Feature `t` of product `i`, for `t` in `0..4`: four distinct features a
/// product, each feature held by 20 products, 10 of each parity.
fn feature_of(i: usize, t: usize) -> usize {
    (7 * i + 101 * t) % FEATURES
}

/// `products` products, each with a type, four features and a label, the
/// odd ones' quads in graph `g1` and the even ones' in the default graph:
/// each feature's and each type's products are in both graphs, so a run
/// checked against `g1` keeps half its rows, row by row. Then the
/// catalog's [`OFFERS`] offers, the odd ones in `g1`.
pub(super) fn same_path_quads(products: usize) -> Vec<Quad> {
    let mut quads = Vec::with_capacity(products * 6 + OFFERS);
    for i in 0..products {
        let subject = NamedOrBlankNode::NamedNode(product(i));
        let graph = numbered_graph(i % 2);
        let quad = |p: NamedNode, o: Term| Quad::new(subject.clone(), p, o, graph.clone());
        quads.push(quad(rdf::TYPE.into_owned(), product_type(i % TYPES).into()));
        for t in 0..4 {
            quads.push(quad(has_feature(), feature(feature_of(i, t)).into()));
        }
        let label = plain_literal(&format!("product {i}"));
        quads.push(quad(rdfs::LABEL.into_owned(), label));
    }
    let subject = NamedOrBlankNode::NamedNode(catalog());
    for k in 0..OFFERS {
        let graph = numbered_graph(k % 2);
        quads.push(Quad::new(subject.clone(), lists(), offer(k), graph));
    }
    quads
}

/// A case's pattern.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Shape {
    /// `?p??`: every product's features, 8,000 rows.
    Features,
    /// `?po?`: the products of type `k`, by `rdf:type`.
    TypedAs(usize),
    /// `??o?`: the quads whose object is type `k`.
    Typed(usize),
    /// `?p?g`: the features of the products in `g1`, 4,000 of the
    /// predicate's 8,000 rows.
    FeaturesInG1,
    /// `?p?g`: the catalog's offers in `g1`, 2,100 of the predicate's 4,200
    /// rows.
    OffersInG1,
    /// `s???`: the catalog's 4,200 rows, one predicate's, sorted by object.
    Catalog,
}

/// A pattern's terms, as `match_pattern` takes them.
#[derive(Default)]
struct Terms {
    subject: Option<NamedOrBlankNode>,
    predicate: Option<NamedNode>,
    object: Option<Term>,
    graph: Option<GraphName>,
}

impl Shape {
    fn terms(self) -> Terms {
        match self {
            Shape::Features => Terms {
                predicate: Some(has_feature()),
                ..Terms::default()
            },
            Shape::TypedAs(k) => Terms {
                predicate: Some(rdf::TYPE.into_owned()),
                object: Some(product_type(k).into()),
                ..Terms::default()
            },
            Shape::Typed(k) => Terms {
                object: Some(product_type(k).into()),
                ..Terms::default()
            },
            Shape::FeaturesInG1 => Terms {
                predicate: Some(has_feature()),
                graph: Some(numbered_graph(1)),
                ..Terms::default()
            },
            Shape::OffersInG1 => Terms {
                predicate: Some(lists()),
                graph: Some(numbered_graph(1)),
                ..Terms::default()
            },
            Shape::Catalog => Terms {
                subject: Some(catalog().into()),
                ..Terms::default()
            },
        }
    }
}

/// `count` numbers, every `step`th from `from`.
#[derive(Clone, Copy, Debug, PartialEq)]
struct Spread {
    from: usize,
    count: usize,
    step: usize,
}

const fn spread(from: usize, count: usize, step: usize) -> Spread {
    Spread { from, count, step }
}

impl Spread {
    fn numbers(self) -> impl Iterator<Item = usize> {
        (0..self.count).map(move |k| self.from + k * self.step)
    }
}

/// A predicate of the quads.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Predicate {
    Type,
    Feature,
    Label,
}

impl Predicate {
    fn node(self) -> NamedNode {
        match self {
            Predicate::Type => rdf::TYPE.into_owned(),
            Predicate::Feature => has_feature(),
            Predicate::Label => rdfs::LABEL.into_owned(),
        }
    }
}

/// A case's keep, by the terms it admits.
#[derive(Clone, Copy, Debug, PartialEq)]
enum KeepOf {
    /// These products, a set.
    Products(Spread),
    /// These features, a set.
    Features(Spread),
    /// The one predicate, a set.
    Predicate(Predicate),
    /// The two predicates, a set.
    Predicates(Predicate, Predicate),
    /// The catalog alone, a set.
    Catalog,
    /// These offers, a set.
    Offers(Spread),
    /// The codes from the first product's to the second's, the second
    /// excluded.
    ProductRange(usize, usize),
    /// The codes from the first feature's to the second's, the second
    /// excluded.
    FeatureRange(usize, usize),
    /// Two ranges of products' codes, each as [`ProductRange`]'s.
    ProductRanges([(usize, usize); 2]),
    /// Two ranges of features' codes, each as [`FeatureRange`]'s.
    FeatureRanges([(usize, usize); 2]),
    /// Two ranges of offers' codes, each from its first offer's to its
    /// second's, the second excluded.
    OfferRanges([(usize, usize); 2]),
}

/// The cost hooks a case's reads force, each read the same.
#[derive(Clone, Copy, Debug)]
struct Hooks {
    /// [`ForcedGapRows`].
    gap_rows: Option<u64>,
    /// [`ForcedLookupTestRows`].
    lookup_rows: Option<u64>,
    /// [`ForcedListingTestRows`].
    listing_rows: Option<(u64, u64)>,
}

/// The guards of a case's hooks: each forced while they live.
type HookGuards = (
    Option<ForcedGapRows>,
    Option<ForcedLookupTestRows>,
    Option<ForcedListingTestRows>,
);

impl Hooks {
    const NONE: Hooks = Hooks {
        gap_rows: None,
        lookup_rows: None,
        listing_rows: None,
    };

    fn force(self) -> HookGuards {
        (
            self.gap_rows.map(ForcedGapRows::set),
            self.lookup_rows.map(ForcedLookupTestRows::set),
            self.listing_rows.map(ForcedListingTestRows::set),
        )
    }
}

/// A case: a pattern, a keep on one of its columns, the hooks its reads
/// force, and the quads the two admit.
#[derive(Clone, Copy, Debug)]
pub(super) struct Case {
    pub(super) name: &'static str,
    pattern: Shape,
    column: QuadColumn,
    keep: KeepOf,
    hooks: Hooks,
    pub(super) matches: usize,
}

const fn case(
    name: &'static str,
    pattern: Shape,
    column: QuadColumn,
    keep: KeepOf,
    matches: usize,
) -> Case {
    Case {
        name,
        pattern,
        column,
        keep,
        hooks: Hooks::NONE,
        matches,
    }
}

impl Case {
    /// Whether `other` reads as this case does once neither forces its
    /// hooks: the same pattern, column and keep.
    pub(super) fn reads_as(&self, other: &Case) -> bool {
        (self.pattern, self.column, self.keep) == (other.pattern, other.column, other.keep)
    }

    const fn gap_rows(mut self, rows: u64) -> Case {
        self.hooks.gap_rows = Some(rows);
        self
    }

    const fn lookup_rows(mut self, rows: u64) -> Case {
        self.hooks.lookup_rows = Some(rows);
        self
    }

    const fn listing_rows(mut self, rows: (u64, u64)) -> Case {
        self.hooks.listing_rows = Some(rows);
        self
    }
}

use KeepOf::{
    FeatureRange, FeatureRanges, Features, OfferRanges, ProductRange, ProductRanges, Products,
};
use QuadColumn::{O, P, S};
use Shape::{FeaturesInG1, OffersInG1, Typed, TypedAs};

/// The cases. The rules' sides, for this store:
///
/// - a located run declines a set for the general match to look up when the
///   lookups cost fewer rows than the run's test of its 8,000 rows: at 1,000
///   rows a lookup, 7 subjects do and 8 do not;
/// - `?p?g`'s run, sorted by `o` and its graph checked row by row, declines
///   a set on `o` when 2,048 rows, 64 a code and 3 a row its searches find
///   (20 a feature) cost fewer rows than its test of the rows the set spans:
///   3 features spanning 2,020 rows cost 2,420, and the first and last,
///   spanning the run's 8,000, cost 2,296;
/// - a view locates a set's subjects when, at 128 rows each, they cost no
///   more than its 8,000 rows and 8,192 more: 127 subjects cost more;
/// - a located run lists a set on a slot it does not order from that slot's
///   own index when the codes, at 64 rows of the test each, and the rows
///   they list, at 2 each, cost fewer than the rows a count tests: of
///   `?p??`'s reference run of 8,000 rows, 76 features (1,520 rows) do, 77
///   (1,540 rows) do not, unless listing is free; of the catalog's 4,200
///   rows, 3 offers do, 2,100 do not; a range lists from a reference index
///   as its slice, two searches and the rows between them: of `?p??`'s run,
///   196 features (3,920 rows) do for a count, 197 (3,940 rows) do not; of
///   `?p?g`'s run of 8,000 rows, 100 features (2,000 rows) do for a count,
///   not for a window, whose test reads at least its first block of 4,096
///   rows, and 200 features (4,000 rows) do not;
/// - a window that passes up a listing a read of every row would take
///   searches it again once its test has read more rows than the searches
///   cost, unless it found a range's slice, which it keeps, and lists it
///   once it has read more than the whole listing costs: with the rows
///   they list at 50 each, a window passes up the listing of 5 features,
///   their 100 rows costing 5,320 rows against the 5,120 its test reads,
///   which a count takes; past its first block of 4,096 rows, which holds
///   52 of the 64 rows it takes, it searches them again, at 320 rows, and
///   tests on once 4 searches list rows costing 4,320, more than the
///   rest's 3,904; the slice of a range of 100 features it does not search
///   again, and fills before the 4,128 rows its 2,000 rows' listing costs;
/// - in memory, a set searched in the subject-sorted base pays when its
///   searches, 14 probe reads a code, cost fewer than a pending compare's
///   read of its 16,200 rows (1,012 reads): 72 subjects do, 73 do not;
/// - a located run tests a keep it neither searches nor declines only while
///   it holds no more rows than the gap: at a gap of 7,999 rows `?p??`'s
///   reference run of 8,000 rows declines a range on `o`, and `?p?g`'s run
///   of 8,000 rows, its graph checked row by row, leaves the probe to the
///   general match; at a gap of 8,000 rows the reference index's run tests
///   a range on `o`, whose slice costs more;
/// - a range on `s` is searched in the subject-sorted base, whose rows of
///   it are one run: a reference run is cut to the positions listing them,
///   asking nothing, and a copy index's run that does not order `s`
///   (`?p?g`'s, sorted by `o`) moves to them when, at 6 rows of its test
///   each and 512 more, they cost less than its test, as the 200 products'
///   1,200 rows do against its 8,000 and the 250 products' 1,500 do not;
/// - a set of consecutive codes is searched as the range it fills where
///   its slot orders the rows it keeps: the no-index file's subject-sorted
///   base locates 6 adjacent products as their range, asking nothing;
/// - a probe binds a free slot to the one code of a set on it, the set
///   dropped, and reads the pattern so bound, asking nothing, where the
///   store has no copy index or its base is sorted by subject (a copy
///   index's store binding `p` only beside `s` or `o`): `??o?`'s set of
///   `rdf:type` alone reads `?po?`'s run, and with `rdfs:label` beside it
///   is listed from `p`'s own index, or tested, as any set;
/// - a view whose run's rows are pending checks the rows a lookup finds
///   there alone when, at a row of the run's check each in memory and three
///   on file and 48 more a run, they cost fewer rows than the run: of
///   `?p?g`'s 8,000 rows, 100 features' 2,000 do, 200 features' 4,000 do in
///   memory but not on file, and 399 features' 7,980 do not;
/// - a view reads a located keep's rows when, at 3 rows each, they cost no
///   more than its rows and 8,192 more: the catalog's 4,200 offers cost
///   more;
/// - a view lists a set on `p` or `o` from that slot's own index when its
///   codes, at 256 rows each, and the rows they list, at 12 each, cost no
///   more than its rows and 8,192 more: of the catalog's offers, 3 do and
///   2,100 do not, where an in-memory view, its rows ordered by object,
///   has not searched them first;
/// - several ranges in one keep are searched as two codes a range where a
///   set is searched code by code, and listed a slice each: on the slot a
///   located run sorts, the run is narrowed to their span, from the first
///   range's first code to the last one's end, and tests them there unless
///   the general match's searches, at 64 rows each, cost fewer rows than
///   the span, as two ranges' 256 do against the 3,860 rows of 193 features
///   and do not against the 160 of 8; a reference run declines two ranges
///   of subjects for the general match's searches in the base, as it does
///   a set, where a copy index's run tests them and its view passes.
pub(super) const CASES: [Case; 38] = [
    // `?p??`: the copy index's run is sorted by `o`, then `s`; the
    // reference index's is in base order, by subject.
    case(
        "?p?? o-set of 3",
        Shape::Features,
        O,
        Features(spread(10, 3, 37)),
        60,
    ),
    case(
        "?p?? o-range of 40 features at a gap of 7,999 rows; reference: its run declines it",
        Shape::Features,
        O,
        FeatureRange(100, 140),
        800,
    )
    .gap_rows(7_999),
    case(
        "?p?? s-set of 127; indexed views: passed, locating its subjects costs more",
        Shape::Features,
        S,
        Products(spread(3, 127, 15)),
        508,
    ),
    case(
        "?p?? p-set of its own predicate",
        Shape::Features,
        P,
        KeepOf::Predicate(Predicate::Feature),
        8_000,
    ),
    case(
        "?p?? s-set of 7; indexed probes: the run declines it, its lookups cost less than the test",
        Shape::Features,
        S,
        Products(spread(1, 7, 97)),
        28,
    )
    .lookup_rows(1_000),
    case(
        "?p?? s-set of 8; indexed probes: the run tests it, the test costs less than its lookups",
        Shape::Features,
        S,
        Products(spread(1, 8, 97)),
        32,
    )
    .lookup_rows(1_000),
    case(
        "?p?? o-set of 76; reference: listed for a count",
        Shape::Features,
        O,
        Features(spread(0, 76, 5)),
        1_520,
    ),
    case(
        "?p?? o-set of 77; reference: tested, listing costs more",
        Shape::Features,
        O,
        Features(spread(0, 77, 5)),
        1_540,
    ),
    case(
        "?p?? o-set of 77, listing free; reference: listed",
        Shape::Features,
        O,
        Features(spread(0, 77, 5)),
        1_540,
    )
    .listing_rows((0, 0)),
    case(
        "?p?? o-set of 5, a row listed 50; reference: searched again past a window's first block",
        Shape::Features,
        O,
        Features(spread(0, 5, 5)),
        100,
    )
    .listing_rows((64, 50)),
    case(
        "?p?? o-range of 196 features; reference: listed as its slice",
        Shape::Features,
        O,
        FeatureRange(0, 196),
        3_920,
    ),
    case(
        "?p?? o-range of 197 features; reference: tested, its slice costs more",
        Shape::Features,
        O,
        FeatureRange(0, 197),
        3_940,
    ),
    // `?po?`: the copy index's run is sorted by `s`; a reference index's is
    // in base order, its other bound slot checked row by row.
    case(
        "?po? s-set of 10",
        TypedAs(3),
        S,
        Products(spread(3, 10, 14)),
        10,
    ),
    case("?po? s-range", TypedAs(3), S, ProductRange(500, 900), 58),
    // `??o?`: the copy index's run is sorted by `s`, then `p`; the
    // reference index's is in base order; with no index, the base compares
    // every row.
    case(
        "??o? s-set of 10, 2 of them of the type",
        Typed(3),
        S,
        Products(spread(0, 10, 3)),
        2,
    ),
    case("??o? s-range", Typed(3), S, ProductRange(1_000, 1_400), 57),
    case(
        "??o? p-set of rdf:type",
        Typed(3),
        P,
        KeepOf::Predicate(Predicate::Type),
        286,
    ),
    case(
        "??o? p-set of rdfs:label: none",
        Typed(3),
        P,
        KeepOf::Predicate(Predicate::Label),
        0,
    ),
    case(
        "??o? p-set of rdf:type and rdfs:label",
        Typed(3),
        P,
        KeepOf::Predicates(Predicate::Type, Predicate::Label),
        286,
    ),
    case(
        "??o? s-set of 99; no-index in memory: searched, cheaper than the compare",
        Typed(3),
        S,
        Products(spread(3, 99, 7)),
        99,
    ),
    case(
        "??o? s-set of 100; no-index in memory: compared, cheaper than the searches",
        Typed(3),
        S,
        Products(spread(3, 100, 7)),
        100,
    ),
    // `?p?g`: the predicate's run, its graph checked row by row.
    case(
        "?p?g s-range at a gap of 8,000 rows; copy: its run moves to the base",
        FeaturesInG1,
        S,
        ProductRange(200, 400),
        400,
    )
    .gap_rows(8_000),
    case(
        "?p?g wider s-range at a gap of 8,000 rows; copy: its run tests it",
        FeaturesInG1,
        S,
        ProductRange(200, 450),
        500,
    )
    .gap_rows(8_000),
    case(
        "?p?g s-range at a gap of 7,999 rows; copy: its run declines it",
        FeaturesInG1,
        S,
        ProductRange(200, 400),
        400,
    )
    .gap_rows(7_999),
    case(
        "?p?g o-range at a gap of 8,000 rows; reference: its run tests it",
        FeaturesInG1,
        O,
        FeatureRange(0, 200),
        2_000,
    )
    .gap_rows(8_000),
    case(
        "?p?g o-range at a gap of 7,999 rows; reference: its run declines it",
        FeaturesInG1,
        O,
        FeatureRange(0, 200),
        2_000,
    )
    .gap_rows(7_999),
    case(
        "?p?g o-range of 100 features; reference: listed for a count, its slice searched once",
        FeaturesInG1,
        O,
        FeatureRange(0, 100),
        1_000,
    ),
    case(
        "?p?g o-set of 3; copy probes: tested, the run's test of their span costing less",
        FeaturesInG1,
        O,
        Features(spread(20, 3, 50)),
        30,
    ),
    case(
        "?p?g o-set of the first and last features; copy probes: declined, their span the run",
        FeaturesInG1,
        O,
        Features(spread(0, 2, 399)),
        20,
    ),
    case(
        "?p?g o-range of 399 features; copy views: checked whole, the rows found costing more",
        FeaturesInG1,
        O,
        FeatureRange(0, 399),
        3_990,
    ),
    case(
        "?p?g s-set of 6 adjacent products, 3 of them in g1; no-index on file: located as a range",
        FeaturesInG1,
        S,
        Products(spread(100, 6, 1)),
        12,
    ),
    case(
        "?p?g s-set of the catalog; indexed views: tested, reading its rows costs more",
        OffersInG1,
        S,
        KeepOf::Catalog,
        2_100,
    ),
    // `s???`: the catalog's run in the base, sorted by `p` alone as far as
    // its key goes: a set on `o` is listed from `o`'s own index, or tested.
    case(
        "s??? o-set of 3 offers; indexed probes and file views: listed",
        Shape::Catalog,
        O,
        KeepOf::Offers(spread(100, 3, 1_000)),
        3,
    ),
    case(
        "s??? o-set of 2,100 offers; listing costs more",
        Shape::Catalog,
        O,
        KeepOf::Offers(spread(0, 2_100, 2)),
        2_100,
    ),
    // Several ranges in one keep.
    case(
        "?p?? o-ranges of 3 features each, 193 end to end; copy probes: declined, their searches cost less",
        Shape::Features,
        O,
        FeatureRanges([(10, 13), (200, 203)]),
        120,
    ),
    case(
        "?p?? o-ranges of 3 features each, 8 end to end; copy probes: tested on their span",
        Shape::Features,
        O,
        FeatureRanges([(10, 13), (15, 18)]),
        120,
    ),
    case(
        "?p?? s-ranges of 5 products each; reference probes: declined; copy: tested, or passed",
        Shape::Features,
        S,
        ProductRanges([(100, 105), (1_500, 1_505)]),
        40,
    ),
    case(
        "s??? o-ranges of 3 offers each; indexed probes and file views: listed, a slice each",
        Shape::Catalog,
        O,
        OfferRanges([(100, 103), (2_000, 2_003)]),
        6,
    ),
];

/// A case resolved in one store's dictionary.
pub(super) struct Resolved {
    case: Case,
    terms: Terms,
    /// The pattern's codes, `(s, p, o, g)`.
    codes: [Option<TermCode>; 4],
    keep: Keep,
}

impl Case {
    /// This case, its terms coded in `dictionary`.
    pub(super) fn resolve(self, dictionary: &Dictionary) -> Resolved {
        let terms = self.pattern.terms();
        let codes = [
            terms.subject.as_ref().map(|s| dictionary.code(s)),
            terms.predicate.as_ref().map(|p| dictionary.code(p)),
            terms.object.as_ref().map(|o| dictionary.code(o)),
            terms.graph.as_ref().map(|g| dictionary.code(g)),
        ];
        let code = |node: NamedNode| dictionary.code(node);
        // Two ranges of codes, each from its first node's to its second's.
        let several = |ranges: [(NamedNode, NamedNode); 2]| {
            let keep = Keep::ranges(ranges.map(|(from, to)| code(from)..code(to)));
            assert!(matches!(keep, Keep::Ranges(_)), "{keep:?}");
            keep
        };
        let keep = match self.keep {
            Products(spread) => Keep::set(spread.numbers().map(|i| code(product(i)))),
            Features(spread) => Keep::set(spread.numbers().map(|j| code(feature(j)))),
            KeepOf::Predicate(predicate) => Keep::set([code(predicate.node())]),
            KeepOf::Predicates(first, second) => {
                Keep::set([code(first.node()), code(second.node())])
            }
            KeepOf::Catalog => Keep::set([code(catalog())]),
            KeepOf::Offers(spread) => Keep::set(spread.numbers().map(|k| code(offer(k)))),
            ProductRange(from, to) => Keep::range(code(product(from))..code(product(to))),
            FeatureRange(from, to) => Keep::range(code(feature(from))..code(feature(to))),
            ProductRanges(ranges) => several(ranges.map(|(from, to)| (product(from), product(to)))),
            FeatureRanges(ranges) => several(ranges.map(|(from, to)| (feature(from), feature(to)))),
            OfferRanges(ranges) => several(ranges.map(|(from, to)| (offer(from), offer(to)))),
        };
        Resolved {
            case: self,
            terms,
            codes,
            keep,
        }
    }
}

impl Resolved {
    /// The case's hooks, forced while the guards live.
    pub(super) fn force_hooks(&self) -> HookGuards {
        self.case.hooks.force()
    }

    /// Whether `row` matches the pattern and the keep admits it.
    pub(super) fn admits(&self, row: &[TermCode; 4]) -> bool {
        let matched = self
            .codes
            .iter()
            .zip(row)
            .all(|(bound, code)| bound.is_none_or(|bound| bound == *code));
        matched && self.keep.admits(row[self.case.column.index()])
    }

    /// The probe of the pattern's codes, kept.
    pub(super) fn probe(&self) -> Probe {
        let [s, p, o, g] = self.codes;
        Probe::from(CodePattern::new(s, p, o, g)).keep(self.case.column, self.keep.clone())
    }

    /// The pattern's view, matched by its terms, kept by `keep` or by
    /// `keep_many`.
    pub(super) async fn kept(&self, store: &VortexRdfStore, many: bool) -> Result<VortexRdfStore> {
        let Terms {
            subject,
            predicate,
            object,
            graph,
        } = &self.terms;
        let view = store
            .match_pattern(
                subject.as_ref(),
                predicate.as_ref(),
                object.as_ref(),
                graph.as_ref(),
            )
            .await?;
        if many {
            view.keep_many(&[(self.case.column, self.keep.clone())])
                .await
        } else {
            view.keep(self.case.column, &self.keep).await
        }
    }
}
