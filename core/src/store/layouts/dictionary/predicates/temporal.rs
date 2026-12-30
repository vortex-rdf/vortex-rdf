//! The date and dateTime value model behind the `date_*` and `datetime_*`
//! predicates.
//!
//! A lexical form of XSD 1.1's `xsd:date` or `xsd:dateTime` is read
//! ([`read_temporal`]) into a [`Moment`]: a dateTime as microseconds and a
//! date as a day, each beside its timezone. Two moments that both have a
//! timezone, or both have none, compare by [`Moment::order`]. One with a
//! timezone against one without is left to the engine, whose implicit
//! timezone decides it, and so is a value a moment cannot hold. The
//! dictionary's order reads a date and a dateTime by the same model.
//! [`Temporal`] is a predicate's parsed constant.

use std::cmp::Ordering;

use crate::common::vocab::XSD;

use super::super::order::{TermClass, TermValue};
use super::literal::LiteralView;
use super::numeric::{Standing, no_value};
use super::{NumOp, PartVerdict, Verdict};

const MINUTES_PER_DAY: i64 = 24 * 60;
const MICROS_PER_SECOND: i64 = 1_000_000;
const MICROS_PER_MINUTE: i64 = 60 * MICROS_PER_SECOND;
const MICROS_PER_DAY: i64 = MINUTES_PER_DAY * MICROS_PER_MINUTE;

/// The fractional digits of a second a moment holds.
const FRACTION_DIGITS: usize = 6;

/// An `xsd:date` or `xsd:dateTime` constant: the payload of
/// [`TermPredicate::Temporal`](super::TermPredicate::Temporal), built by
/// [`TermPredicate::parse_with`](super::TermPredicate::parse_with). Two are
/// equal when their lexical forms are.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Temporal {
    ty: TemporalType,
    /// The lexical form as written, one the type allows.
    lexical: String,
    /// The constant's moment, `None` out of the columns' range.
    moment: Option<Moment>,
    /// Whether the constant is between two microseconds, `moment` being the
    /// one below it.
    finer: bool,
}

/// The two datatypes of the model.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum TemporalType {
    Date,
    Datetime,
}

impl TemporalType {
    /// Every type.
    pub(super) const ALL: [TemporalType; 2] = [TemporalType::Date, TemporalType::Datetime];

    /// The local name of the XSD datatype.
    pub(super) fn local(self) -> &'static str {
        match self {
            TemporalType::Date => "date",
            TemporalType::Datetime => "dateTime",
        }
    }

    /// The predicate kind that compares this type under `op`.
    pub(super) fn kind(self, op: NumOp) -> &'static str {
        match (self, op) {
            (TemporalType::Date, NumOp::Lt) => "date_lt",
            (TemporalType::Date, NumOp::Le) => "date_le",
            (TemporalType::Date, NumOp::Gt) => "date_gt",
            (TemporalType::Date, NumOp::Ge) => "date_ge",
            (TemporalType::Date, NumOp::Eq) => "date_eq",
            (TemporalType::Date, NumOp::Ne) => "date_ne",
            (TemporalType::Datetime, NumOp::Lt) => "datetime_lt",
            (TemporalType::Datetime, NumOp::Le) => "datetime_le",
            (TemporalType::Datetime, NumOp::Gt) => "datetime_gt",
            (TemporalType::Datetime, NumOp::Ge) => "datetime_ge",
            (TemporalType::Datetime, NumOp::Eq) => "datetime_eq",
            (TemporalType::Datetime, NumOp::Ne) => "datetime_ne",
        }
    }
}

/// The type of the datatype IRI `datatype`, or `None` for any other IRI.
pub(crate) fn temporal_type(datatype: &str) -> Option<TemporalType> {
    let local = datatype.strip_prefix(XSD)?;
    TemporalType::ALL.into_iter().find(|ty| ty.local() == local)
}

/// A value the columns hold.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum Moment {
    /// Microseconds from 1970-01-01T00:00:00, in UTC when the value has a
    /// timezone and in local time when it has none.
    Datetime { micros: i64, tz_offset: Option<i16> },
    /// The day as written, in days from 1970-01-01.
    Date { day: i32, tz_offset: Option<i16> },
}

impl Moment {
    /// The timezone, in minutes east of UTC; `None` for a value without one.
    pub(crate) fn tz_offset(self) -> Option<i16> {
        match self {
            Moment::Datetime { tz_offset, .. } | Moment::Date { tz_offset, .. } => tz_offset,
        }
    }

    /// The number that orders the moments of one type that all have a
    /// timezone, or all have none: a dateTime's microseconds, or the
    /// minutes to a date's [first moment](first_moment).
    pub(crate) fn order(self) -> i64 {
        match self {
            Moment::Datetime { micros, .. } => micros,
            Moment::Date { day, tz_offset } => first_moment(day, tz_offset.unwrap_or(0)),
        }
    }
}

/// The minutes from 1970-01-01T00:00 to the first moment of the date `day`
/// days after it, at `tz_offset` minutes east of UTC (0 for a date without
/// a timezone).
pub(crate) fn first_moment(day: i32, tz_offset: i16) -> i64 {
    i64::from(day) * MINUTES_PER_DAY - i64::from(tz_offset)
}

/// What a lexical form is to its datatype.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Reading {
    /// A value the columns hold.
    Held(Moment),
    /// An allowed dateTime with a non-zero digit past the sixth of its
    /// fraction, cut to the microsecond at or below it, which is in range.
    Finer(Moment),
    /// An allowed form out of the columns' range, and whether it has a
    /// timezone.
    Unheld { zoned: bool },
    /// A form the datatype does not allow: the literal has no value.
    IllTyped,
}

/// Read a lexical form of `ty`, its escapes decoded, after XSD 1.1: a year
/// of four digits or more, 0000 being 1 BCE, in the proleptic Gregorian
/// calendar; `24:00:00` as the next day's first moment; a timezone up to 14
/// hours either way, `-00:00` as `Z`; and no surrounding whitespace.
pub(crate) fn read_temporal(ty: TemporalType, lexical: &str) -> Reading {
    let Some(form) = Form::parse(ty, lexical) else {
        return Reading::IllTyped;
    };
    match form.moment(ty) {
        Some(moment) if form.finer => Reading::Finer(moment),
        Some(moment) => Reading::Held(moment),
        None => Reading::Unheld {
            zoned: form.tz_offset.is_some(),
        },
    }
}

/// An allowed lexical form, taken apart.
struct Form {
    /// Days from 1970-01-01, as written; `None` for a year past 32 bits,
    /// which neither column holds.
    day: Option<i64>,
    /// Microseconds from the day's midnight to the time, cut to the
    /// microsecond: a whole day for `24:00:00`, and 0 for a date.
    micros: i64,
    /// Whether the cut dropped a non-zero digit.
    finer: bool,
    tz_offset: Option<i16>,
}

impl Form {
    /// The parts of `lexical`, or `None` for a form `ty` does not allow.
    fn parse(ty: TemporalType, lexical: &str) -> Option<Self> {
        let mut rest = Cursor(lexical.as_bytes());
        let day = rest.day()?;
        let (micros, finer) = match ty {
            TemporalType::Date => (0, false),
            TemporalType::Datetime => rest.time()?,
        };
        let tz_offset = rest.timezone()?;
        Some(Self {
            day,
            micros,
            finer,
            tz_offset,
        })
    }

    /// The moment the form spells, cut to the microsecond; `None` out of
    /// the range of `ty`'s column.
    fn moment(&self, ty: TemporalType) -> Option<Moment> {
        let (day, tz_offset) = (self.day?, self.tz_offset);
        Some(match ty {
            TemporalType::Date => Moment::Date {
                day: day.try_into().ok()?,
                tz_offset,
            },
            TemporalType::Datetime => {
                // In 128 bits: a local time past 64 may be within them in
                // UTC.
                let local = i128::from(day) * i128::from(MICROS_PER_DAY) + i128::from(self.micros);
                let offset = i64::from(tz_offset.unwrap_or(0)) * MICROS_PER_MINUTE;
                Moment::Datetime {
                    micros: (local - i128::from(offset)).try_into().ok()?,
                    tz_offset,
                }
            }
        })
    }
}

/// The bytes of a lexical form not read yet. Each part is read off the
/// front, and is `None` where the form has none that is allowed.
struct Cursor<'a>(&'a [u8]);

impl<'a> Cursor<'a> {
    /// The byte `byte`.
    fn eat(&mut self, byte: u8) -> Option<()> {
        self.0 = self.0.strip_prefix(&[byte])?;
        Some(())
    }

    /// The digits up to the first byte that is none.
    fn digits(&mut self) -> &'a [u8] {
        let len = self.0.iter().take_while(|b| b.is_ascii_digit()).count();
        let (digits, rest) = self.0.split_at(len);
        self.0 = rest;
        digits
    }

    /// Two digits, as a number of at most `most`.
    fn two(&mut self, most: i64) -> Option<i64> {
        let (&[tens, ones], rest) = self.0.split_first_chunk()?;
        if !tens.is_ascii_digit() || !ones.is_ascii_digit() {
            return None;
        }
        self.0 = rest;
        let value = i64::from(tens - b'0') * 10 + i64::from(ones - b'0');
        (value <= most).then_some(value)
    }

    /// A year, a month and a day of the month, as days from 1970-01-01;
    /// `Some(None)` for an allowed date whose year is past 32 bits.
    fn day(&mut self) -> Option<Option<i64>> {
        let before_zero = self.eat(b'-').is_some();
        let year = self.digits();
        // Zeros only pad a year to four digits.
        if year.len() < 4 || (year.len() > 4 && year[0] == b'0') {
            return None;
        }
        self.eat(b'-')?;
        let month = self.two(12)?;
        self.eat(b'-')?;
        // The calendar repeats every 400 years, on either side of year 0,
        // so a year's last four digits tell whether it is a leap year.
        let in_cycle = number(&year[year.len() - 4..])?;
        let of_month = self.two(days_in_month(in_cycle, month)?)?;
        if of_month == 0 {
            return None;
        }
        Some(number(year).map(|year| {
            let year = if before_zero { -year } else { year };
            days_from_epoch(year, month, of_month)
        }))
    }

    /// `T` and a time of day, as the microseconds from midnight, and
    /// whether its fraction has a non-zero digit past the microseconds.
    fn time(&mut self) -> Option<(i64, bool)> {
        self.eat(b'T')?;
        let hour = self.two(24)?;
        self.eat(b':')?;
        let minute = self.two(59)?;
        self.eat(b':')?;
        let second = self.two(59)?;
        let mut fraction: &[u8] = &[];
        if self.eat(b'.').is_some() {
            fraction = self.digits();
            if fraction.is_empty() {
                return None;
            }
        }
        let of_second = (0..FRACTION_DIGITS).fold(0, |micros, at| {
            micros * 10 + fraction.get(at).map_or(0, |digit| i64::from(digit - b'0'))
        });
        let finer = fraction
            .iter()
            .skip(FRACTION_DIGITS)
            .any(|&digit| digit != b'0');
        let micros =
            (hour * 60 + minute) * MICROS_PER_MINUTE + second * MICROS_PER_SECOND + of_second;
        // Hour 24 is the day's end and nothing past it.
        (micros < MICROS_PER_DAY || (micros == MICROS_PER_DAY && !finer)).then_some((micros, finer))
    }

    /// The form's end, or a timezone and then its end: minutes east of UTC,
    /// `Some(None)` without one.
    fn timezone(&mut self) -> Option<Option<i16>> {
        if self.0.is_empty() {
            return Some(None);
        }
        let offset = if self.eat(b'Z').is_some() {
            0
        } else {
            let west = self.eat(b'-').is_some();
            if !west {
                self.eat(b'+')?;
            }
            let hours = self.two(14)?;
            self.eat(b':')?;
            let minutes = hours * 60 + self.two(59)?;
            if minutes > 14 * 60 {
                return None;
            }
            i16::try_from(if west { -minutes } else { minutes }).ok()?
        };
        self.0.is_empty().then_some(Some(offset))
    }
}

/// The number ASCII `digits` spell, within 32 bits.
fn number(digits: &[u8]) -> Option<i64> {
    let value = digits.iter().try_fold(0i32, |value, digit| {
        value.checked_mul(10)?.checked_add(i32::from(digit - b'0'))
    });
    value.map(i64::from)
}

/// The days of `month` in `year`; `None` for a month 0 or past 12.
fn days_in_month(year: i64, month: i64) -> Option<i64> {
    Some(match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if year % 4 == 0 && (year % 100 != 0 || year % 400 == 0) => 29,
        2 => 28,
        _ => return None,
    })
}

/// The days from 1970-01-01 to a date of the proleptic Gregorian calendar.
/// They are counted in years that start in March, whose leap day is their
/// last, and in the calendar's cycles of 400 years, 146 097 days each.
fn days_from_epoch(year: i64, month: i64, of_month: i64) -> i64 {
    let (year, months) = if month > 2 {
        (year, month - 3)
    } else {
        (year - 1, month + 9)
    };
    let of_cycle = year.rem_euclid(400);
    // March to July, and August to December, last 153 days each.
    let of_year = (153 * months + 2) / 5 + of_month - 1;
    let days = of_cycle * 365 + of_cycle / 4 - of_cycle / 100 + of_year;
    // The cycle of year 0 starts on 0000-03-01, 719 468 days before 1970.
    year.div_euclid(400) * 146_097 + days - 719_468
}

impl Temporal {
    /// Parse a constant of `ty`: an N-Triples literal of its datatype, or a
    /// bare lexical form. `None` for a form the datatype does not allow and
    /// for a literal of any other datatype.
    pub(super) fn parse(ty: TemporalType, arg: &str) -> Option<Self> {
        let lexical = if arg.starts_with('"') {
            let lit = LiteralView::parse(arg)?;
            if temporal_type(lit.datatype?)? != ty {
                return None;
            }
            lit.lexical()?.into_owned()
        } else {
            arg.to_owned()
        };
        let (moment, finer) = match read_temporal(ty, &lexical) {
            Reading::Held(moment) => (Some(moment), false),
            Reading::Finer(moment) => (Some(moment), true),
            Reading::Unheld { .. } => (None, false),
            Reading::IllTyped => return None,
        };
        Some(Self {
            ty,
            lexical,
            moment,
            finer,
        })
    }

    /// The constant as an N-Triples literal, its lexical form as written,
    /// which parses back to it.
    pub(super) fn canonical(&self) -> String {
        format!("\"{}\"^^<{XSD}{}>", self.lexical, self.ty.local())
    }

    /// The predicate kind that compares with this constant under `op`.
    pub(super) fn kind(&self, op: NumOp) -> &'static str {
        self.ty.kind(op)
    }

    /// Whether `datatype` is the constant's own: the one datatype whose
    /// literals it is compared with.
    pub(super) fn is_of(&self, datatype: &str) -> bool {
        temporal_type(datatype) == Some(self.ty)
    }

    /// `lit <op> self`.
    pub(super) fn compare(&self, op: NumOp, lit: &LiteralView<'_>) -> Verdict {
        let datatype = lit.effective_datatype();
        if !self.is_of(datatype) {
            return self.without_value(op, datatype);
        }
        let Some(lexical) = lit.lexical() else {
            // Readers spell the lexical form apart.
            return Verdict::Unknown;
        };
        match read_temporal(self.ty, &lexical) {
            Reading::Held(moment) if self.compares_with(moment.tz_offset().is_some()) => self
                .orderings(moment.order())
                .map_or(Verdict::Unknown, |orderings| {
                    Standing::of(orderings).verdict(op)
                }),
            Reading::Held(_) | Reading::Finer(_) | Reading::Unheld { .. } => Verdict::Unknown,
            Reading::IllTyped => no_value(op),
        }
    }

    /// Whether the constant is in the columns' range and has a timezone
    /// (`zoned`) or has none: whether it is compared with the values that
    /// have one, or with those that have none.
    fn compares_with(&self, zoned: bool) -> bool {
        self.moment
            .is_some_and(|own| own.tz_offset().is_some() == zoned)
    }

    /// The orderings a held value of the constant's type, [zoned as it
    /// is](Self::compares_with) and in the order at `order`
    /// ([`Moment::order`]), may take against the constant: one, twice, but
    /// beside a constant between two microseconds, which a reader that keeps
    /// microseconds takes for either of the two. `None` for a constant out of
    /// the columns' range.
    fn orderings(&self, order: i64) -> Option<[Ordering; 2]> {
        let below = self.moment?.order();
        if !self.finer {
            return Some([order.cmp(&below); 2]);
        }
        Some(match order.cmp(&below) {
            Ordering::Less => [Ordering::Less, Ordering::Less],
            Ordering::Equal => [Ordering::Less, Ordering::Equal],
            Ordering::Greater if below.checked_add(1) == Some(order) => {
                [Ordering::Equal, Ordering::Greater]
            }
            Ordering::Greater => [Ordering::Greater, Ordering::Greater],
        })
    }

    /// Where `value`, as the value columns hold it, stands against the
    /// constant, for a value that has a timezone where the constant has one
    /// and none where it has none
    /// ([`part_verdict`](Self::part_verdict) is [`PartVerdict::ByValue`] for
    /// no other). The standings do not descend as the values of a section
    /// ascend. `None` for a value of another type than the constant's, and
    /// for a constant out of the columns' range.
    pub(crate) fn standing(&self, value: TermValue) -> Option<Standing> {
        let order = match (self.ty, value) {
            (TemporalType::Datetime, TermValue::Datetime(micros)) => micros,
            (TemporalType::Date, TermValue::Date(day)) => first_moment(day, 0),
            (TemporalType::Date, TermValue::ZonedDate { day, tz_offset }) => {
                first_moment(day, tz_offset)
            }
            (TemporalType::Datetime, TermValue::Date(_) | TermValue::ZonedDate { .. })
            | (TemporalType::Date, TermValue::Datetime(_))
            | (
                TemporalType::Date | TemporalType::Datetime,
                TermValue::Boolean(_)
                | TermValue::Int(_)
                | TermValue::Decimal(_)
                | TermValue::Float(_)
                | TermValue::Double(_)
                | TermValue::Number(_)
                | TermValue::TzOffset(_),
            ) => return None,
        };
        self.orderings(order).map(Standing::of)
    }

    /// What a comparison with the constant decides for the valued part
    /// (`valued`) or the tail of a section of the constant's own datatype,
    /// `class` being [`TermClass::Temporal`] or
    /// [`TermClass::TemporalZoned`]: the verdict of every term of it, or
    /// what decides a term there.
    pub(super) fn part_verdict(&self, class: TermClass, valued: bool) -> PartVerdict {
        let zoned = class == TermClass::TemporalZoned;
        match (valued, zoned) {
            (true, _) if self.compares_with(zoned) => PartVerdict::ByValue,
            // Only one of the two has a timezone, or the constant is out of
            // range.
            (true, _) => PartVerdict::All(Verdict::Unknown),
            // Allowed forms, none of them held.
            (false, true) => PartVerdict::All(Verdict::Unknown),
            // Among such forms, ones the datatype does not allow.
            (false, false) => PartVerdict::ByText,
        }
    }

    /// `lit <op> self` for every literal typed `datatype`, another than the
    /// constant's: the verdict [`compare`](Self::compare) gives each.
    pub(super) fn without_value(&self, op: NumOp, datatype: &str) -> Verdict {
        // An IRI spelled with escapes may name the constant's datatype once
        // decoded, and an `xsd:dateTimeStamp` is a dateTime to an engine
        // that knows the type derived from it.
        let stamp = self.ty == TemporalType::Datetime
            && datatype.strip_prefix(XSD) == Some("dateTimeStamp");
        if stamp || datatype.contains('\\') {
            Verdict::Unknown
        } else {
            no_value(op)
        }
    }
}

#[cfg(test)]
pub(super) mod tests;
