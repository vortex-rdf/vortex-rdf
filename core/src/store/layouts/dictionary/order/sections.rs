//! The type section map: a dictionary's sections in code order, a section
//! being the terms of one class and one language tag or datatype. With the
//! value columns' headers it says what each code is without its term being
//! read: its class, its tag or datatype, whether it has a value, and the
//! column holding it. Code order is the order of (class, label), so every
//! lookup is a binary search of the one array.

use std::ops::Range;

use serde::{Deserialize, Serialize};

use crate::error::{Result, VortexRdfError};
use crate::store::layouts::dictionary::predicates::{
    Kind, KindRanges, Verdict, decimal_has_long_fraction, lang_matches,
};
use crate::store::schema::TermCode;

use super::key::{TermClass, TermKey, TermValue, column_of};

/// A value column of the dictionary child: the native values of the valued
/// terms of the sections that name it, null at every other code.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
#[non_exhaustive]
pub enum ValueColumn {
    /// `xsd:boolean` values.
    Boolean,
    /// The values of the 13 XSD integer types, as `i64`.
    Int,
    /// `xsd:decimal` values, as a decimal of the precision and scale the
    /// column's header gives.
    Decimal,
    /// `xsd:float` values, as `f32`.
    Float,
    /// `xsd:double` values, as `f64`.
    Double,
    /// The number the text of a literal of any other datatype spells, as
    /// `f64`.
    Number,
    /// `xsd:dateTime` values, as `i64` microseconds from
    /// 1970-01-01T00:00:00: of UTC with a timezone, of the local time
    /// without one.
    Datetime,
    /// The days of the `xsd:date` values, as written, as `i32` days from
    /// 1970-01-01. They may descend among the dates with a timezone, which
    /// sort by their first moments.
    Date,
    /// The timezones of the values that have one, as `i16` minutes east of
    /// UTC. No section's own column: the terms of a
    /// [`TemporalZoned`](TermClass::TemporalZoned) section fill it beside
    /// theirs.
    TzOffset,
}

impl ValueColumn {
    /// Every column, in the order of their fields in the dictionary child.
    pub(crate) const ALL: [ValueColumn; 9] = [
        ValueColumn::Boolean,
        ValueColumn::Int,
        ValueColumn::Decimal,
        ValueColumn::Float,
        ValueColumn::Double,
        ValueColumn::Number,
        ValueColumn::Datetime,
        ValueColumn::Date,
        ValueColumn::TzOffset,
    ];

    /// The column's field name in the dictionary child.
    pub fn name(self) -> &'static str {
        match self {
            ValueColumn::Boolean => "boolean",
            ValueColumn::Int => "int",
            ValueColumn::Decimal => "decimal",
            ValueColumn::Float => "float",
            ValueColumn::Double => "double",
            ValueColumn::Number => "number",
            ValueColumn::Datetime => "datetime",
            ValueColumn::Date => "date",
            ValueColumn::TzOffset => "tz_offset",
        }
    }

    /// The column `name` spells, `None` for any other text.
    pub fn from_name(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|column| column.name() == name)
    }

    /// The rule the column's values follow, as its field's header names it:
    /// which terms have a value in the column and what that value is. A
    /// reader that does not know a field's rule does not read the field.
    pub fn rule(self) -> &'static str {
        match self {
            ValueColumn::Boolean => "xsd-boolean",
            ValueColumn::Int => "xsd-integer",
            ValueColumn::Decimal => "xsd-decimal",
            ValueColumn::Float => "xsd-float",
            ValueColumn::Double => "xsd-double",
            ValueColumn::Number => "spelled-number",
            ValueColumn::Datetime => "xsd-datetime-micros",
            ValueColumn::Date => "xsd-date",
            ValueColumn::TzOffset => "xsd-timezone",
        }
    }

    /// The column's position in [`ALL`](Self::ALL).
    pub(crate) fn index(self) -> usize {
        self as usize
    }
}

/// What the valued terms of a section ascend by.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum OrderedBy {
    /// Their values in this column.
    Column(ValueColumn),
    /// The first moments of zoned dates: a day of `date` and its offset of
    /// `tz_offset`.
    ZonedDates,
}

/// Flag of a decimal section: a valued term has a fraction of more than 15
/// significant digits, which no double holds exactly.
const LONG_FRACTIONS: u8 = 1;

/// The number of classes.
const CLASSES: usize = TermClass::ALL.len();

/// A dictionary's sections, in code order, as flat arrays.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TypeSectionMap {
    /// Each section's first code, then the end of the code space.
    first: Vec<TermCode>,
    /// Where each section's tail begins.
    tail_start: Vec<TermCode>,
    class: Vec<TermClass>,
    column: Vec<Option<ValueColumn>>,
    flags: Vec<u8>,
    /// The labels, end to end.
    labels: String,
    /// Where each label starts in `labels`, then their length.
    label_starts: Vec<usize>,
    /// Class `c`'s sections are `class_runs[c]..class_runs[c + 1]`.
    class_runs: [usize; CLASSES + 1],
    /// Whether every language tag is of lower-case ASCII letters, digits
    /// and hyphens, so that a language range's tags are adjacent.
    lower_case_tags: bool,
}

/// One section of a [`TypeSectionMap`].
#[derive(Clone, Copy, Debug)]
pub struct TypeSection<'a> {
    map: &'a TypeSectionMap,
    index: usize,
}

impl<'a> TypeSection<'a> {
    /// The section's position in the map.
    pub fn index(&self) -> usize {
        self.index
    }

    /// The class of the section's terms.
    pub fn class(&self) -> TermClass {
        self.map.class[self.index]
    }

    /// The language tag or the datatype IRI of the section's terms, as
    /// spelled; empty in a class of one section.
    pub fn label(&self) -> &'a str {
        self.map.label(self.index)
    }

    /// The column holding the values of the section's valued terms: of the
    /// dates with a timezone, their days.
    pub fn column(&self) -> Option<ValueColumn> {
        self.map.column[self.index]
    }

    /// Every column the section's valued terms fill, [`column`](Self::column)
    /// first.
    pub fn columns(&self) -> impl Iterator<Item = ValueColumn> {
        let tz_offset = ValueColumn::TzOffset;
        self.column()
            .into_iter()
            .chain(self.holds(tz_offset).then_some(tz_offset))
    }

    /// Whether the section's valued terms fill `column`.
    pub(crate) fn holds(&self, column: ValueColumn) -> bool {
        match column {
            // Told by the class: the stored map names the values' column
            // alone.
            ValueColumn::TzOffset => {
                self.class() == TermClass::TemporalZoned && self.column().is_some()
            }
            ValueColumn::Boolean
            | ValueColumn::Int
            | ValueColumn::Decimal
            | ValueColumn::Float
            | ValueColumn::Double
            | ValueColumn::Number
            | ValueColumn::Datetime
            | ValueColumn::Date => self.column() == Some(column),
        }
    }

    /// What the section's valued terms ascend by; `None` for a section with
    /// no column.
    pub(crate) fn ordered_by(&self) -> Option<OrderedBy> {
        self.column().map(|column| match column {
            // Told by the class, as the offsets are.
            ValueColumn::Date if self.class() == TermClass::TemporalZoned => OrderedBy::ZonedDates,
            ValueColumn::Boolean
            | ValueColumn::Int
            | ValueColumn::Decimal
            | ValueColumn::Float
            | ValueColumn::Double
            | ValueColumn::Number
            | ValueColumn::Datetime
            | ValueColumn::Date
            | ValueColumn::TzOffset => OrderedBy::Column(column),
        })
    }

    /// The section's codes.
    pub fn codes(&self) -> Range<TermCode> {
        self.map.first[self.index]..self.map.first[self.index + 1]
    }

    /// The codes of the section's valued terms, in value order, equal
    /// values in spelling order.
    pub fn valued(&self) -> Range<TermCode> {
        self.map.first[self.index]..self.map.tail_start[self.index]
    }

    /// The codes of the section's tail, in spelling order: the terms with
    /// no value the section's column holds.
    pub fn tail(&self) -> Range<TermCode> {
        self.map.tail_start[self.index]..self.map.first[self.index + 1]
    }

    /// Whether a valued term of this `xsd:decimal` section has a fraction
    /// of more than 15 significant digits.
    pub fn has_long_fractions(&self) -> bool {
        self.map.flags[self.index] & LONG_FRACTIONS != 0
    }
}

/// The sections a language range matches, as runs of section positions.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LangRangeSections {
    /// The sections whose tag the range matches.
    pub passed: Vec<Range<usize>>,
    /// The sections `langMatches` leaves undecided: a tag, or the range,
    /// outside ASCII letters, digits and hyphens.
    pub undecided: Vec<Range<usize>>,
}

/// `at` added to `runs`, joined to the last run when it follows it.
fn push_section(runs: &mut Vec<Range<usize>>, at: usize) {
    match runs.last_mut() {
        Some(last) if last.end == at => last.end = at + 1,
        _ => runs.push(at..at + 1),
    }
}

impl TypeSectionMap {
    /// The map of a dictionary of no terms, whose codes would start at
    /// `base`.
    pub(crate) fn empty(base: TermCode) -> Self {
        Self {
            first: vec![base],
            tail_start: Vec::new(),
            class: Vec::new(),
            column: Vec::new(),
            flags: Vec::new(),
            labels: String::new(),
            label_starts: vec![0],
            class_runs: [0; CLASSES + 1],
            lower_case_tags: true,
        }
    }

    /// The number of sections.
    pub fn len(&self) -> usize {
        self.class.len()
    }

    /// Whether the dictionary holds no term.
    pub fn is_empty(&self) -> bool {
        self.class.is_empty()
    }

    /// The dictionary's first code.
    pub fn code_start(&self) -> TermCode {
        self.first[0]
    }

    /// One past the dictionary's last code.
    pub fn code_end(&self) -> TermCode {
        self.first[self.len()]
    }

    /// Section `index`. Panics past [`len`](Self::len).
    pub fn section(&self, index: usize) -> TypeSection<'_> {
        assert!(index < self.len(), "section {index} of {}", self.len());
        TypeSection { map: self, index }
    }

    /// The sections, in code order.
    pub fn iter(&self) -> impl ExactSizeIterator<Item = TypeSection<'_>> {
        (0..self.len()).map(|index| TypeSection { map: self, index })
    }

    fn label(&self, index: usize) -> &str {
        &self.labels[self.label_starts[index]..self.label_starts[index + 1]]
    }

    /// The position of the section holding `code`; `None` for a code no
    /// term has.
    pub fn section_of_code(&self, code: TermCode) -> Option<usize> {
        if code < self.code_start() || code >= self.code_end() {
            return None;
        }
        Some(self.first.partition_point(|&first| first <= code) - 1)
    }

    /// The positions of `class`'s sections: an empty run, where they would
    /// stand, for a class no term has.
    pub fn sections_of_class(&self, class: TermClass) -> Range<usize> {
        self.class_runs[class as usize]..self.class_runs[class as usize + 1]
    }

    /// The position of the section of `class` labelled `label`: a language
    /// tag or a datatype IRI as spelled, or the empty label of a class of
    /// one section.
    pub fn find(&self, class: TermClass, label: &str) -> Option<usize> {
        let sections = self.sections_of_class(class);
        let at = self.label_lower_bound(sections.clone(), label);
        (at < sections.end && self.label(at) == label).then_some(at)
    }

    /// The codes among which the term of `key` is, if the dictionary holds
    /// it: the valued part or the tail of the section of its class and
    /// label. With no such section, no code, where the section would stand.
    pub(crate) fn part_of(&self, key: &TermKey<'_>) -> Range<TermCode> {
        let sections = self.sections_of_class(key.class());
        let at = self.label_lower_bound(sections.clone(), key.label());
        if at < sections.end && self.label(at) == key.label() {
            let section = TypeSection {
                map: self,
                index: at,
            };
            if key.valued() {
                section.valued()
            } else {
                section.tail()
            }
        } else {
            self.first[at]..self.first[at]
        }
    }

    /// The number of terms the sections hold.
    pub fn term_count(&self) -> u64 {
        self.code_end() - self.code_start()
    }

    /// The map with its first section starting at `base`.
    pub(crate) fn rebased(mut self, base: TermCode) -> Result<Self> {
        let from = self.code_start();
        if base.checked_add(self.term_count()).is_none() {
            return Err(VortexRdfError::Deserialization(
                "the type sections hold more terms than there are codes".into(),
            ));
        }
        for code in self.first.iter_mut().chain(&mut self.tail_start) {
            *code = *code - from + base;
        }
        Ok(self)
    }

    /// The map of `terms`, which are in code order, the first at `base`.
    #[cfg(test)]
    pub(crate) fn of_terms<'a>(
        terms: impl IntoIterator<Item = &'a str>,
        base: TermCode,
    ) -> Result<Self> {
        let mut builder = TypeSectionsBuilder::default();
        for term in terms {
            builder.push(&TermKey::of(term));
        }
        builder.finish(base)
    }

    /// The first of `sections`, of one class, whose label is not below
    /// `label`.
    fn label_lower_bound(&self, sections: Range<usize>, label: &str) -> usize {
        let (mut lo, mut hi) = (sections.start, sections.end);
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            if self.label(mid).as_bytes() < label.as_bytes() {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        lo
    }

    /// The sections of the tags `langMatches` matches against `range`, and
    /// those it leaves undecided. Lower-case tags sort a range's own tag
    /// and its `-` subtags together, so their sections are one run found by
    /// two searches; if the map holds any other tag, each tag is tested.
    pub fn lang_range(&self, range: &str) -> LangRangeSections {
        let tagged = self.sections_of_class(TermClass::LangString);
        let plain = |s: &str| s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-');
        let mut matched = LangRangeSections::default();
        if self.lower_case_tags && (range == "*" || plain(range)) {
            let run = if range == "*" {
                // Every tag but the empty one, which sorts first.
                self.label_lower_bound(tagged.clone(), "\0")..tagged.end
            } else {
                // The tag itself and what follows it with a hyphen: `.` is
                // the byte after `-`, which no tag holds.
                let mut tag = range.to_ascii_lowercase();
                let start = self.label_lower_bound(tagged.clone(), &tag);
                tag.push('.');
                start..self.label_lower_bound(tagged.clone(), &tag)
            };
            if !run.is_empty() {
                matched.passed.push(run);
            }
            return matched;
        }
        for at in tagged {
            match lang_matches(self.label(at), range) {
                Verdict::True => push_section(&mut matched.passed, at),
                Verdict::Unknown => push_section(&mut matched.undecided, at),
                Verdict::False => {}
            }
        }
        matched
    }

    /// The codes of `class`'s sections: no code, where they would stand,
    /// for a class no term has.
    pub fn codes_of_class(&self, class: TermClass) -> Range<TermCode> {
        let sections = self.sections_of_class(class);
        self.first[sections.start]..self.first[sections.end]
    }

    /// The codes of the sections of the classes of `kind`: one range, the
    /// classes of a kind being adjacent in code order.
    fn kind_codes(&self, kind: Kind) -> Range<TermCode> {
        let mut codes = TermClass::ALL
            .into_iter()
            .filter(|class| class.kind() == kind)
            .map(|class| self.codes_of_class(class));
        let Some(first) = codes.next() else {
            return self.code_end()..self.code_end();
        };
        first.start..codes.next_back().map_or(first.end, |last| last.end)
    }

    /// The code ranges of the term kinds: the literals' classes, the IRIs
    /// and the blank nodes are one range each, in that order, after the
    /// default graph's code.
    pub fn kind_ranges(&self) -> KindRanges {
        KindRanges::new(
            self.code_start(),
            !self.sections_of_class(TermClass::DefaultGraph).is_empty(),
            self.kind_codes(Kind::Literal),
            self.kind_codes(Kind::Iri),
            self.kind_codes(Kind::Blank),
            self.code_end(),
        )
    }

    /// The map of sections given in code order: for each its class, its
    /// column, its label, its size, its tail's size and its flags. The
    /// first section starts at `base`.
    fn from_sections(base: TermCode, sections: Sections) -> Result<Self> {
        let invalid = |what: String| VortexRdfError::Deserialization(what);
        let n = sections.class.len();
        let mut first = Vec::with_capacity(n + 1);
        let mut tail_start = Vec::with_capacity(n);
        let mut at = base;
        for (&size, &tail) in sections.sizes.iter().zip(&sections.tails) {
            if size == 0 || tail > size {
                return Err(invalid(format!(
                    "a type section of {size} terms with a tail of {tail}"
                )));
            }
            let end = at.checked_add(size).ok_or_else(|| {
                invalid("the type sections hold more terms than there are codes".into())
            })?;
            first.push(at);
            tail_start.push(end - tail);
            at = end;
        }
        first.push(at);

        let mut class_runs = [n; CLASSES + 1];
        let mut next_class = 0;
        for (index, &class) in sections.class.iter().enumerate() {
            let label =
                |i: usize| &sections.labels[sections.label_starts[i]..sections.label_starts[i + 1]];
            // A lookup reads a needle's column off its class and label.
            let (named, given) = (sections.column[index], column_of(class, label(index)));
            if named != given {
                let name = |column: Option<ValueColumn>| column.map_or("none", ValueColumn::name);
                return Err(invalid(format!(
                    "type section {index} ({class:?} {:?}) names the column {}, where this \
                     version of vortex-rdf reads its terms' values in {}",
                    label(index),
                    name(named),
                    name(given)
                )));
            }
            if index > 0 {
                let before = sections.class[index - 1];
                let ordered = before < class
                    || (before == class && label(index - 1).as_bytes() < label(index).as_bytes());
                if !ordered {
                    return Err(invalid(format!(
                        "type section {index} ({class:?} {:?}) is not above the one before it",
                        label(index)
                    )));
                }
            }
            while next_class <= class as usize {
                class_runs[next_class] = index;
                next_class += 1;
            }
        }
        let lower_case_tags = (class_runs[TermClass::LangString as usize]
            ..class_runs[TermClass::LangString as usize + 1])
            .all(|at| {
                sections.labels[sections.label_starts[at]..sections.label_starts[at + 1]]
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
            });
        Ok(Self {
            first,
            tail_start,
            class: sections.class,
            column: sections.column,
            flags: sections.flags,
            labels: sections.labels,
            label_starts: sections.label_starts,
            class_runs,
            lower_case_tags,
        })
    }

    /// The map as the dictionary's descriptor stores it.
    pub(crate) fn to_wire(&self) -> WireTypeSections {
        let mut runs: Vec<WireRun> = Vec::new();
        for (&class, &column) in self.class.iter().zip(&self.column) {
            match runs.last_mut() {
                Some(run) if run.class == class && run.column == column => run.count += 1,
                _ => runs.push(WireRun {
                    class,
                    column,
                    count: 1,
                }),
            }
        }
        WireTypeSections {
            runs,
            labels: (0..self.len())
                .map(|at| self.label(at).to_owned())
                .collect(),
            sizes: self.first.windows(2).map(|w| w[1] - w[0]).collect(),
            tails: self
                .tail_start
                .iter()
                .zip(&self.first[1..])
                .map(|(tail, end)| end - tail)
                .collect(),
            long_fractions: (0..self.len() as u64)
                .filter(|&at| self.flags[at as usize] & LONG_FRACTIONS != 0)
                .collect(),
        }
    }

    /// The map a descriptor stores, its first section starting at `base`. A
    /// form whose arrays disagree, or whose sections are empty or out of
    /// order, is a `Deserialization` error.
    pub(crate) fn from_wire(wire: &WireTypeSections, base: TermCode) -> Result<Self> {
        let invalid =
            |what: &str| VortexRdfError::Deserialization(format!("type sections: {what}"));
        let n = wire.labels.len();
        if wire.sizes.len() != n || wire.tails.len() != n {
            return Err(invalid("the labels, sizes and tails differ in length"));
        }
        let mut sections = Sections::with_capacity(n);
        for run in &wire.runs {
            if run.count == 0 {
                return Err(invalid("an empty run of sections"));
            }
            for _ in 0..run.count {
                let Some(label) = wire.labels.get(sections.class.len()) else {
                    return Err(invalid("the runs hold more sections than there are labels"));
                };
                sections.push(run.class, run.column, label);
            }
        }
        if sections.class.len() != n {
            return Err(invalid(
                "the runs hold fewer sections than there are labels",
            ));
        }
        sections.sizes.clone_from(&wire.sizes);
        sections.tails.clone_from(&wire.tails);
        for &at in &wire.long_fractions {
            let flags = usize::try_from(at)
                .ok()
                .and_then(|at| sections.flags.get_mut(at))
                .ok_or_else(|| invalid("a flag on a section past the last"))?;
            *flags |= LONG_FRACTIONS;
        }
        Self::from_sections(base, sections)
    }
}

/// Sections in code order, as parallel arrays: what a [`TypeSectionMap`] is
/// made from.
#[derive(Default)]
struct Sections {
    class: Vec<TermClass>,
    column: Vec<Option<ValueColumn>>,
    sizes: Vec<u64>,
    tails: Vec<u64>,
    flags: Vec<u8>,
    labels: String,
    /// Where each label starts, then the labels' length.
    label_starts: Vec<usize>,
}

impl Sections {
    fn with_capacity(n: usize) -> Self {
        let mut sections = Self {
            class: Vec::with_capacity(n),
            column: Vec::with_capacity(n),
            sizes: Vec::with_capacity(n),
            tails: Vec::with_capacity(n),
            flags: Vec::with_capacity(n),
            labels: String::new(),
            label_starts: Vec::with_capacity(n + 1),
        };
        sections.label_starts.push(0);
        sections
    }

    /// A new, empty section after the others.
    fn push(&mut self, class: TermClass, column: Option<ValueColumn>, label: &str) {
        if self.label_starts.is_empty() {
            self.label_starts.push(0);
        }
        self.class.push(class);
        self.column.push(column);
        self.sizes.push(0);
        self.tails.push(0);
        self.flags.push(0);
        self.labels.push_str(label);
        self.label_starts.push(self.labels.len());
    }

    fn last_label(&self) -> &str {
        let n = self.class.len();
        &self.labels[self.label_starts[n - 1]..self.label_starts[n]]
    }
}

/// Builds a [`TypeSectionMap`] from a dictionary's terms, pushed in code
/// order.
#[derive(Default)]
pub(crate) struct TypeSectionsBuilder {
    sections: Sections,
}

impl TypeSectionsBuilder {
    /// The next term, by its key.
    pub(crate) fn push(&mut self, key: &TermKey<'_>) {
        let sections = &mut self.sections;
        let same =
            sections.class.last() == Some(&key.class()) && sections.last_label() == key.label();
        if !same {
            sections.push(key.class(), key.column(), key.label());
        }
        let last = sections.class.len() - 1;
        sections.sizes[last] += 1;
        if key.valued() {
            debug_assert_eq!(sections.tails[last], 0, "a valued term after a tail's");
        } else {
            sections.tails[last] += 1;
        }
        if let Some(TermValue::Decimal(units)) = key.value()
            && decimal_has_long_fraction(units)
        {
            sections.flags[last] |= LONG_FRACTIONS;
        }
    }

    /// The map of the terms pushed, the first of them at code `base`; a
    /// `Deserialization` error if their sections did not come in order.
    pub(crate) fn finish(mut self, base: TermCode) -> Result<TypeSectionMap> {
        if self.sections.label_starts.is_empty() {
            self.sections.label_starts.push(0);
        }
        TypeSectionMap::from_sections(base, self.sections)
    }
}

/// A run of sections sharing a class and a column, as stored.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct WireRun {
    class: TermClass,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    column: Option<ValueColumn>,
    count: u64,
}

/// The type section map as the dictionary's descriptor stores it: parallel
/// arrays, a section's first code being the sum of the sizes before it, so
/// sections cannot overlap or come out of order.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct WireTypeSections {
    /// The runs of sections sharing a class and a column, in code order.
    runs: Vec<WireRun>,
    /// Each section's language tag or datatype IRI.
    labels: Vec<String>,
    /// Each section's number of terms.
    sizes: Vec<u64>,
    /// Each section's number of terms in its tail.
    tails: Vec<u64>,
    /// The positions of the decimal sections holding a fraction of more
    /// than 15 significant digits.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    long_fractions: Vec<u64>,
}

#[cfg(test)]
mod tests;
