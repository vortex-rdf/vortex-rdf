//! The key a dictionary's terms are sorted by: a term's class, its section
//! (a language tag or a datatype), whether it has a value, the value, and
//! its spelling. The key is read off the spelling alone, so both builds and
//! every lookup compute the same one.

use std::borrow::Cow;
use std::cmp::Ordering;

use serde::{Deserialize, Serialize};

use crate::common::vocab::{XSD, XSD_STRING};
use crate::store::array::trusted_str;
use crate::store::layouts::dictionary::predicates::{
    Kind, LiteralView, Moment, NumericType, NumericValue, Reading, TemporalType, numeric_type,
    numeric_value, read_temporal, spelled_number, temporal_type,
};

use super::sections::{OrderedBy, ValueColumn};

/// The classes of a dictionary's terms, in code order. A class holds one
/// section, or one per language tag or datatype.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
#[non_exhaustive]
#[repr(u8)]
pub enum TermClass {
    /// The default graph's empty spelling.
    DefaultGraph = 0,
    /// Plain literals and `xsd:string` ones, by lexical form.
    String = 1,
    /// Language-tagged literals, a section per tag as spelled, by lexical
    /// form.
    LangString = 2,
    /// `xsd:boolean`, by value.
    Boolean = 3,
    /// The XSD numeric datatypes, a section each, by value.
    Numeric = 4,
    /// `xsd:date` and `xsd:dateTime` without a timezone, a section each, a
    /// date by its day and a dateTime by its local time; and the literals
    /// of the two that have no value and are not in the tail of a
    /// [`TemporalZoned`](Self::TemporalZoned) section.
    Temporal = 5,
    /// `xsd:date` and `xsd:dateTime` with a timezone, a section each, a
    /// date by its first moment and a dateTime by its instant, the timezone
    /// apart: the spellings of one moment are in spelling order. In the
    /// tail, the allowed forms with a timezone that the columns do not hold.
    TemporalZoned = 6,
    /// Every other datatype, a section each, by the number its text spells.
    Datatype = 7,
    /// A literal that does not split into a lexical form and a suffix.
    Malformed = 8,
    /// IRIs, by the text between the brackets.
    Iri = 9,
    /// Blank nodes (`_:`), by label.
    Blank = 10,
    /// Any other spelling, which no dictionary this crate builds holds: a
    /// `_` with no colon is one.
    Foreign = 11,
}

impl TermClass {
    /// Every class, in code order.
    pub const ALL: [TermClass; 12] = [
        TermClass::DefaultGraph,
        TermClass::String,
        TermClass::LangString,
        TermClass::Boolean,
        TermClass::Numeric,
        TermClass::Temporal,
        TermClass::TemporalZoned,
        TermClass::Datatype,
        TermClass::Malformed,
        TermClass::Iri,
        TermClass::Blank,
        TermClass::Foreign,
    ];

    /// The class's name, as a file's type section map spells it.
    pub fn name(self) -> &'static str {
        match self {
            TermClass::DefaultGraph => "default-graph",
            TermClass::String => "string",
            TermClass::LangString => "lang-string",
            TermClass::Boolean => "boolean",
            TermClass::Numeric => "numeric",
            TermClass::Temporal => "temporal",
            TermClass::TemporalZoned => "temporal-zoned",
            TermClass::Datatype => "datatype",
            TermClass::Malformed => "malformed",
            TermClass::Iri => "iri",
            TermClass::Blank => "blank",
            TermClass::Foreign => "foreign",
        }
    }

    /// The class `name` spells, `None` for any other text.
    pub fn from_name(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|class| class.name() == name)
    }

    /// The kind of the spellings of this class: a literal's by its quote,
    /// an IRI's by its bracket, a blank node's by `_:`.
    pub(crate) fn kind(self) -> Kind {
        match self {
            TermClass::String
            | TermClass::LangString
            | TermClass::Boolean
            | TermClass::Numeric
            | TermClass::Temporal
            | TermClass::TemporalZoned
            | TermClass::Datatype
            | TermClass::Malformed => Kind::Literal,
            TermClass::Iri => Kind::Iri,
            TermClass::Blank => Kind::Blank,
            TermClass::DefaultGraph | TermClass::Foreign => Kind::Other,
        }
    }
}

/// A valued term's value, or what a value column holds for the term: the
/// value, or the timezone beside it.
#[derive(Clone, Copy, Debug, PartialEq)]
#[non_exhaustive]
pub enum TermValue {
    /// An `xsd:boolean`.
    Boolean(bool),
    /// A value of one of the 13 XSD integer types, within 64 bits.
    Int(i64),
    /// An `xsd:decimal` in units of 10^-18, below 10^38 in magnitude.
    Decimal(i128),
    /// An `xsd:float`, finite.
    Float(f32),
    /// An `xsd:double`, finite.
    Double(f64),
    /// The finite number the text of a literal of another datatype spells.
    Number(f64),
    /// An `xsd:dateTime`, in microseconds from 1970-01-01T00:00:00: of UTC
    /// with a timezone, of its local time without one.
    Datetime(i64),
    /// An `xsd:date` without a timezone, in days from 1970-01-01; and what
    /// the `date` column holds for a [`ZonedDate`](Self::ZonedDate), its day
    /// as written.
    Date(i32),
    /// An `xsd:date` with a timezone. It orders by its first moment, which
    /// takes both numbers, and two columns hold it: the `date` column its
    /// day and the `tz_offset` column its offset.
    ZonedDate {
        /// The day as written, in days from 1970-01-01.
        day: i32,
        /// The timezone, in minutes east of UTC.
        tz_offset: i16,
    },
    /// The timezone of an `xsd:date` or an `xsd:dateTime` that has one, in
    /// minutes east of UTC: held beside the term's value or its day, and no
    /// term's value itself.
    TzOffset(i16),
}

impl TermValue {
    /// The scale of a [`Decimal`](Self::Decimal)'s units: 10^-18.
    pub(crate) const DECIMAL_SCALE: u8 = 18;

    /// The column that holds a value of this type: for a
    /// [`ZonedDate`](Self::ZonedDate), the one that holds its day.
    pub(crate) fn column(self) -> ValueColumn {
        match self {
            TermValue::Boolean(_) => ValueColumn::Boolean,
            TermValue::Int(_) => ValueColumn::Int,
            TermValue::Decimal(_) => ValueColumn::Decimal,
            TermValue::Float(_) => ValueColumn::Float,
            TermValue::Double(_) => ValueColumn::Double,
            TermValue::Number(_) => ValueColumn::Number,
            TermValue::Datetime(_) => ValueColumn::Datetime,
            TermValue::Date(_) | TermValue::ZonedDate { .. } => ValueColumn::Date,
            TermValue::TzOffset(_) => ValueColumn::TzOffset,
        }
    }

    /// What the valued terms of this value's section ascend by.
    pub(crate) fn ordered_by(self) -> OrderedBy {
        match self {
            TermValue::ZonedDate { .. } => OrderedBy::ZonedDates,
            TermValue::Boolean(_)
            | TermValue::Int(_)
            | TermValue::Decimal(_)
            | TermValue::Float(_)
            | TermValue::Double(_)
            | TermValue::Number(_)
            | TermValue::Datetime(_)
            | TermValue::Date(_)
            | TermValue::TzOffset(_) => OrderedBy::Column(self.column()),
        }
    }

    /// Bits that order as the values of one type do, `-0.0` as the `0.0` it
    /// equals and a date with a timezone as its first moment.
    pub(crate) fn order_bits(self) -> u128 {
        const SIGN_64: u64 = 1 << 63;
        let double = |value: f64| {
            let bits = (value + 0.0).to_bits();
            u128::from(if bits & SIGN_64 == 0 {
                bits | SIGN_64
            } else {
                !bits
            })
        };
        let int = |value: i64| u128::from(value as u64 ^ SIGN_64);
        match self {
            TermValue::Boolean(value) => u128::from(value),
            TermValue::Int(value) | TermValue::Datetime(value) => int(value),
            TermValue::Date(day) => int(day.into()),
            TermValue::ZonedDate { day, tz_offset } => {
                let tz_offset = Some(tz_offset);
                int(Moment::Date { day, tz_offset }.order())
            }
            TermValue::TzOffset(value) => u128::from(value as u16 ^ (1 << 15)),
            TermValue::Decimal(value) => value as u128 ^ (1 << 127),
            // A float widens to a double exactly, and in order.
            TermValue::Float(value) => double(f64::from(value)),
            TermValue::Double(value) | TermValue::Number(value) => double(value),
        }
    }
}

/// The value column of the section of `class` and `label`: the one that
/// holds the values of its valued terms, if its class has one.
pub(super) fn column_of(class: TermClass, label: &str) -> Option<ValueColumn> {
    match class {
        TermClass::Boolean => Some(ValueColumn::Boolean),
        TermClass::Numeric => numeric_type(label).map(|ty| match ty {
            NumericType::Int => ValueColumn::Int,
            NumericType::Decimal => ValueColumn::Decimal,
            NumericType::Float => ValueColumn::Float,
            NumericType::Double => ValueColumn::Double,
        }),
        TermClass::Temporal | TermClass::TemporalZoned => match temporal_type(label) {
            Some(TemporalType::Datetime) => Some(ValueColumn::Datetime),
            Some(TemporalType::Date) => Some(ValueColumn::Date),
            None => None,
        },
        TermClass::Datatype => Some(ValueColumn::Number),
        _ => None,
    }
}

/// Where a term stands in its section.
#[derive(Debug)]
pub(super) enum Rank<'a> {
    /// In the valued part of a section sorted by value. The timezone, in
    /// minutes east of UTC where the class has one, takes no part in the
    /// order but through a [`ZonedDate`](TermValue::ZonedDate), which holds
    /// it too.
    Value {
        value: TermValue,
        tz_offset: Option<i16>,
    },
    /// In the valued part of a section sorted by text: `raw` as spelled,
    /// from the spelling's second byte, and `text` with its escapes decoded.
    Text { raw: &'a str, text: Cow<'a, str> },
    /// In the tail, sorted by spelling.
    Tail,
}

/// The class of `lit`, a literal of `ty`, and its place in its section. One
/// the columns hold has a value, and an allowed one they do not hold is in
/// the tail of the class its timezone names; every other literal is in the
/// [`Temporal`](TermClass::Temporal) tail.
fn temporal_place(ty: TemporalType, lit: &LiteralView<'_>) -> (TermClass, Rank<'static>) {
    let class_of = |zoned: bool| {
        if zoned {
            TermClass::TemporalZoned
        } else {
            TermClass::Temporal
        }
    };
    let without_value = (TermClass::Temporal, Rank::Tail);
    let Some(lexical) = lit.lexical() else {
        return without_value;
    };
    match read_temporal(ty, &lexical) {
        Reading::Held(moment) => {
            let value = match moment {
                Moment::Datetime { micros, .. } => TermValue::Datetime(micros),
                Moment::Date { day, tz_offset } => match tz_offset {
                    Some(tz_offset) => TermValue::ZonedDate { day, tz_offset },
                    None => TermValue::Date(day),
                },
            };
            let tz_offset = moment.tz_offset();
            (
                class_of(tz_offset.is_some()),
                Rank::Value { value, tz_offset },
            )
        }
        Reading::Finer(moment) => (class_of(moment.tz_offset().is_some()), Rank::Tail),
        Reading::Unheld { zoned } => (class_of(zoned), Rank::Tail),
        Reading::IllTyped => without_value,
    }
}

/// A term's place in the order, read off its spelling.
#[derive(Debug)]
pub(crate) struct TermKey<'a> {
    class: TermClass,
    /// The language tag or the datatype IRI that names the term's section,
    /// empty in a class of one section.
    label: &'a str,
    rank: Rank<'a>,
    spelling: &'a str,
}

impl<'a> TermKey<'a> {
    /// The key of `spelling`.
    pub(crate) fn of(spelling: &'a str) -> Self {
        let of = |class, rank| Self {
            class,
            label: "",
            rank,
            spelling,
        };
        // The text of an IRI or a blank node starts at the second byte, as
        // a literal's lexical form does.
        let text = |raw: &'a str| Rank::Text {
            raw,
            text: Cow::Borrowed(raw),
        };
        match spelling.as_bytes().first() {
            None => of(TermClass::DefaultGraph, Rank::Tail),
            Some(b'"') => Self::of_literal(spelling),
            Some(b'<') => {
                let inside = &spelling[1..];
                of(
                    TermClass::Iri,
                    text(inside.strip_suffix('>').unwrap_or(inside)),
                )
            }
            // `_:label`: past the underscore, labels order as the texts do.
            Some(b'_') if spelling.as_bytes().get(1) == Some(&b':') => {
                of(TermClass::Blank, text(&spelling[1..]))
            }
            Some(_) => of(TermClass::Foreign, Rank::Tail),
        }
    }

    /// The key of a spelling that starts with a quote.
    fn of_literal(spelling: &'a str) -> Self {
        let of = |class, label, rank| Self {
            class,
            label,
            rank,
            spelling,
        };
        let Some(lit) = LiteralView::parse(spelling) else {
            return of(TermClass::Malformed, "", Rank::Tail);
        };
        let text = |lit: &LiteralView<'a>| match lit.lexical() {
            Some(text) => Rank::Text {
                raw: lit.raw_lexical,
                text,
            },
            None => Rank::Tail,
        };
        let value = |value: Option<TermValue>| match value {
            Some(value) => Rank::Value {
                value,
                tz_offset: None,
            },
            None => Rank::Tail,
        };
        let datatype = match (lit.lang, lit.datatype) {
            (Some(tag), _) => return of(TermClass::LangString, tag, text(&lit)),
            (None, None) => return of(TermClass::String, "", text(&lit)),
            (None, Some(datatype)) if datatype == XSD_STRING => {
                return of(TermClass::String, "", text(&lit));
            }
            (None, Some(datatype)) => datatype,
        };
        if numeric_type(datatype).is_some() {
            let held = numeric_value(&lit).map(|held| match held {
                NumericValue::Int(v) => TermValue::Int(v),
                NumericValue::Decimal(v) => TermValue::Decimal(v),
                NumericValue::Float(v) => TermValue::Float(v),
                NumericValue::Double(v) => TermValue::Double(v),
            });
            return of(TermClass::Numeric, datatype, value(held));
        }
        if let Some(ty) = temporal_type(datatype) {
            let (class, rank) = temporal_place(ty, &lit);
            return of(class, datatype, rank);
        }
        match datatype.strip_prefix(XSD) {
            Some("boolean") => {
                let truth = match lit.lexical().as_deref() {
                    Some("true" | "1") => Some(true),
                    Some("false" | "0") => Some(false),
                    _ => None,
                };
                of(
                    TermClass::Boolean,
                    datatype,
                    value(truth.map(TermValue::Boolean)),
                )
            }
            _ => {
                let number = lit.lexical().and_then(|text| spelled_number(&text));
                of(
                    TermClass::Datatype,
                    datatype,
                    value(number.map(TermValue::Number)),
                )
            }
        }
    }

    /// The term's class.
    pub(crate) fn class(&self) -> TermClass {
        self.class
    }

    /// The language tag or the datatype IRI that names the term's section,
    /// as spelled; empty in a class of one section.
    pub(crate) fn label(&self) -> &'a str {
        self.label
    }

    /// The value column of the term's section, whether or not the term has
    /// a value in it.
    pub(crate) fn column(&self) -> Option<ValueColumn> {
        column_of(self.class, self.label)
    }

    /// Where the term stands in its section.
    pub(super) fn rank(&self) -> &Rank<'a> {
        &self.rank
    }

    /// Whether the term is in its section's valued part, not in its tail.
    pub(crate) fn valued(&self) -> bool {
        !matches!(self.rank, Rank::Tail)
    }

    /// The term's value; `None` in a tail and in a section sorted by text.
    pub(crate) fn value(&self) -> Option<TermValue> {
        match self.rank {
            Rank::Value { value, .. } => Some(value),
            Rank::Text { .. } | Rank::Tail => None,
        }
    }

    /// The timezone of a valued term that has one, in minutes east of UTC.
    pub(crate) fn tz_offset(&self) -> Option<i16> {
        match self.rank {
            Rank::Value { tz_offset, .. } => tz_offset,
            Rank::Text { .. } | Rank::Tail => None,
        }
    }

    /// What each column the term fills holds for it: its value, a date's
    /// being its day alone, then its offset.
    pub(crate) fn cells(&self) -> impl Iterator<Item = TermValue> {
        let value = self.value().map(|value| match value {
            TermValue::ZonedDate { day, .. } => TermValue::Date(day),
            TermValue::Boolean(_)
            | TermValue::Int(_)
            | TermValue::Decimal(_)
            | TermValue::Float(_)
            | TermValue::Double(_)
            | TermValue::Number(_)
            | TermValue::Datetime(_)
            | TermValue::Date(_)
            | TermValue::TzOffset(_) => value,
        });
        let tz_offset = self.tz_offset().map(TermValue::TzOffset);
        value.into_iter().chain(tz_offset)
    }

    /// Whether `other` is of this key's part of its section: of its class
    /// and label, and valued or not as it is.
    pub(crate) fn same_part(&self, other: &Self) -> bool {
        self.class == other.class
            && self.valued() == other.valued()
            && self.label.len() == other.label.len()
            // A class of one section has no labels to compare.
            && (self.label.is_empty() || self.label == other.label)
    }

    /// The bytes that order the keys of one part of a section before
    /// anything else of them does: the text, in a part sorted by text, and
    /// the spelling in a tail. None where values order the part.
    pub(crate) fn part_text(&self) -> &[u8] {
        match &self.rank {
            Rank::Value { .. } => &[],
            Rank::Text { text, .. } => text.as_bytes(),
            Rank::Tail => self.spelling.as_bytes(),
        }
    }

    /// How the terms of this key's part of its section compare with it
    /// ([`PartOrder`]): read once for a lookup's searches.
    #[inline]
    pub(crate) fn part_order(&self) -> PartOrder<'_> {
        match (&self.rank, self.class) {
            (Rank::Text { raw, .. }, TermClass::Iri) => PartOrder::Iri {
                text: raw.as_bytes(),
                spelled: self.spelling.len(),
            },
            // A blank node's text is its spelling past the underscore.
            (Rank::Tail, _) | (Rank::Text { .. }, TermClass::Blank) => {
                PartOrder::Spelling(self.spelling.as_bytes())
            }
            _ => PartOrder::Key(self),
        }
    }

    /// How the literals of this key's part compare with it, in a part they
    /// stand in by their texts ([`TextOrder`]); `None` in any other.
    #[inline]
    pub(crate) fn text_order(&self) -> Option<TextOrder<'_>> {
        let (Rank::Text { text, .. }, TermClass::String | TermClass::LangString) =
            (&self.rank, self.class)
        else {
            return None;
        };
        Some(TextOrder {
            spelled: &self.spelling.as_bytes()[1..],
            // The text is a copy if an escape is in its spelling.
            escaped: matches!(text, Cow::Owned(_)),
            key: self,
        })
    }

    /// `term` against the key, its own key read: what a [`PartOrder`]
    /// falls to where a term's bytes do not tell the order, kept out of
    /// its line.
    #[inline(never)]
    fn term_cmp(&self, term: &[u8]) -> Ordering {
        TermKey::of(trusted_str(term)).cmp(self)
    }
}

/// How the terms of one part of a section compare with a key of that part
/// ([`TermKey::part_order`]): as their own keys do
/// ([`TermKey::of`]`(term).cmp(key)`), with no key read where a term's
/// bytes tell the order.
#[derive(Clone, Copy, Debug)]
pub(crate) enum PartOrder<'k> {
    /// A part of IRIs: a term's text, the spelling between its brackets
    /// ([`spelled_text`]), against the key's `text`. Two IRIs of one text
    /// differ by the closing bracket alone, so by their lengths, the
    /// key's being `spelled` bytes.
    Iri { text: &'k [u8], spelled: usize },
    /// A part in spelling order, a tail or the blank nodes: a term's bytes
    /// against the key's spelling.
    Spelling(&'k [u8]),
    /// Any other part: a term's key against the key.
    Key(&'k TermKey<'k>),
}

impl PartOrder<'_> {
    /// `term`, a term of the part, against the key. Terms are read as
    /// UTF-8 unchecked, as every read of a dictionary's terms.
    #[inline(always)]
    pub(crate) fn cmp(self, term: &[u8]) -> Ordering {
        match self {
            PartOrder::Iri { text, spelled } => {
                let term_text = match term {
                    [_, text @ .., b'>'] | [_, text @ ..] => text,
                    [] => term,
                };
                match term_text.cmp(text) {
                    Ordering::Equal => term.len().cmp(&spelled),
                    unequal => unequal,
                }
            }
            PartOrder::Spelling(spelling) => term.cmp(spelling),
            PartOrder::Key(key) => key.term_cmp(term),
        }
    }
}

/// How the literals of a part in text order compare with a key of that part
/// ([`TermKey::text_order`]): as their own keys do, but told by the first
/// byte at which the two are spelled unlike, with no key read and no byte
/// past it, unless that byte is of an escape.
#[derive(Clone, Copy, Debug)]
pub(crate) struct TextOrder<'k> {
    /// The key's spelling from its text on.
    spelled: &'k [u8],
    /// Whether an escape is in the text's spelling.
    escaped: bool,
    key: &'k TermKey<'k>,
}

impl TextOrder<'_> {
    /// `term`, a term of the part, against the key.
    pub(crate) fn cmp(self, term: &[u8]) -> Ordering {
        match self.cmp_start(term) {
            Some(order) => order,
            None if term == self.key.spelling.as_bytes() => Ordering::Equal,
            None => self.key.term_cmp(term),
        }
    }

    /// The term of the part that starts with the bytes `start` against the
    /// key; `None` where those do not tell. Two spellings that are alike so
    /// far have the same escapes so far, and outside an escape a text is
    /// spelled as it is, so the first byte they differ at orders them as it
    /// orders the texts, but where one is the quote that closes its text:
    /// then the other goes on, and is above.
    pub(crate) fn cmp_start(self, start: &[u8]) -> Option<Ordering> {
        let spelled = start.get(1..)?;
        let at = common_prefix(spelled, self.spelled);
        let (term, key) = (*spelled.get(at)?, *self.spelled.get(at)?);
        if self.escaped && self.in_escape(at) {
            return None;
        }
        match (term, key) {
            (b'"', _) => Some(Ordering::Less),
            (_, b'"') => Some(Ordering::Greater),
            // An escape, of a character that may sort anywhere.
            (b'\\', _) | (_, b'\\') => None,
            _ => Some(term.cmp(&key)),
        }
    }

    /// Whether byte `at` of the key's spelling is of an escape that starts
    /// before it. An escape is ten bytes at most and starts with a
    /// backslash, the only one in it but in an escaped backslash, so the
    /// last backslash before the byte tells.
    fn in_escape(self, at: usize) -> bool {
        let near = at.saturating_sub(9);
        let backslash = |&byte: &u8| byte == b'\\';
        let Some(last) = self.spelled[near..at].iter().rposition(backslash) else {
            return false;
        };
        let last = near + last;
        let width = match self.spelled[last + 1] {
            b'u' => 6,
            b'U' => 10,
            _ => 2,
        };
        // Right after an odd number of others, it is an escaped one.
        let others = self.spelled[..last].iter().rev();
        last + width > at && others.take_while(|&byte| backslash(byte)).count() % 2 == 0
    }
}

/// How many bytes `a` and `b` have in common before they first differ, read
/// eight at a time.
#[inline]
fn common_prefix(a: &[u8], b: &[u8]) -> usize {
    let len = a.len().min(b.len());
    let (a_words, a_tail) = a[..len].as_chunks::<8>();
    let (b_words, b_tail) = b[..len].as_chunks::<8>();
    for (i, (a, b)) in a_words.iter().zip(b_words).enumerate() {
        let differ = u64::from_le_bytes(*a) ^ u64::from_le_bytes(*b);
        if differ != 0 {
            return i * 8 + differ.trailing_zeros() as usize / 8;
        }
    }
    let tail = a_tail.iter().zip(b_tail);
    a_words.len() * 8 + tail.take_while(|(a, b)| a == b).count()
}

/// The text an IRI or a blank node sorts by, read off its spelling `term`:
/// an IRI's between its brackets, a blank node's past its underscore, as
/// [`TermKey::of`] reads them. `None` for a term of any other class, which
/// sorts by its value, its decoded lexical form or its spelling.
#[inline]
pub(crate) fn spelled_text(class: TermClass, term: &[u8]) -> Option<&[u8]> {
    let inside = term.get(1..).unwrap_or_default();
    match class {
        TermClass::Iri => Some(inside.strip_suffix(b">").unwrap_or(inside)),
        TermClass::Blank => Some(inside),
        _ => None,
    }
}

impl Rank<'_> {
    /// The order inside one section: its valued terms by value or by text,
    /// then its tail. A section's valued terms are all of one variant.
    #[inline]
    fn cmp(&self, other: &Self) -> Ordering {
        match (self, other) {
            (Rank::Value { value: a, .. }, Rank::Value { value: b, .. }) => {
                a.order_bits().cmp(&b.order_bits())
            }
            (Rank::Text { text: a, .. }, Rank::Text { text: b, .. }) => {
                a.as_bytes().cmp(b.as_bytes())
            }
            (Rank::Tail, Rank::Tail) => Ordering::Equal,
            (Rank::Tail, _) => Ordering::Greater,
            (_, Rank::Tail) => Ordering::Less,
            (Rank::Value { .. }, Rank::Text { .. }) => Ordering::Less,
            (Rank::Text { .. }, Rank::Value { .. }) => Ordering::Greater,
        }
    }
}

impl Ord for TermKey<'_> {
    #[inline]
    fn cmp(&self, other: &Self) -> Ordering {
        match self.class.cmp(&other.class) {
            Ordering::Equal => {}
            unequal => return unequal,
        }
        // A class of one section has no labels to compare.
        if !(self.label.is_empty() && other.label.is_empty()) {
            match self.label.as_bytes().cmp(other.label.as_bytes()) {
                Ordering::Equal => {}
                unequal => return unequal,
            }
        }
        match self.rank.cmp(&other.rank) {
            Ordering::Equal => self.spelling.as_bytes().cmp(other.spelling.as_bytes()),
            unequal => unequal,
        }
    }
}

impl PartialOrd for TermKey<'_> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for TermKey<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for TermKey<'_> {}

/// `a` against `b` in the order. Each call reads both keys: a sort keeps a
/// key per term instead.
pub(crate) fn cmp_terms(a: &str, b: &str) -> Ordering {
    TermKey::of(a).cmp(&TermKey::of(b))
}

#[cfg(test)]
mod tests;
