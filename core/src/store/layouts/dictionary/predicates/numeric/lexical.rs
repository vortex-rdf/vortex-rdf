//! The numeric XSD datatypes' kinds, and how a literal of one is read into
//! the model: its datatype IRI ([`numeric_kind`]), its lexical form
//! ([`parse_number`]), and a numeral's spelling, read in 64 bits
//! ([`fixed_numeral`]).

use crate::common::vocab::XSD;

use super::{MAX_DECIDED_SCALE, Num, POW10};

#[derive(Debug, Clone, Copy, PartialEq)]
pub(super) enum NumKind {
    /// An integer type, with its inclusive bounds (`None` = unbounded), by
    /// reference: a kind is small enough to pass in registers.
    Int(&'static (Option<i128>, Option<i128>)),
    Decimal,
    Float,
    Double,
}

impl NumKind {
    /// Whether `value` is within the kind's bounds, which only an integer
    /// type has.
    fn holds(self, value: i128) -> bool {
        match self {
            NumKind::Int(&(lo, hi)) => {
                lo.is_none_or(|lo| lo <= value) && hi.is_none_or(|hi| value <= hi)
            }
            NumKind::Decimal | NumKind::Float | NumKind::Double => true,
        }
    }
}

/// `xsd:integer`'s kind: unbounded.
pub(super) const INTEGER: NumKind = NumKind::Int(&(None, None));

/// `iri` without the local name of the numeric XSD datatype it ends with,
/// and that datatype's kind, or `None` if it ends with none. `iri` is read
/// from its end only, so it may be a datatype IRI or a longer spelling that
/// ends with one; the caller checks that [`XSD`] comes before the name.
/// The name's last two bytes pick the names it may be: an IRI that ends with
/// no numeric name is declined at once, and the one or two names a numeric
/// one may end with (five for the `Integer`s) are compared whole. No name
/// ends another, so the first that matches is the local name. `long` and
/// `unsignedLong` are bounded too, by `i64` and `u64`.
fn strip_numeric_local(iri: &str) -> Option<(&str, NumKind)> {
    use NumKind::{Decimal, Double, Float, Int};
    let named = |name: &str, kind| Some((iri.strip_suffix(name)?, kind));
    match iri.as_bytes().last_chunk()? {
        b"er" => named("integer", INTEGER)
            .or_else(|| named("nonPositiveInteger", Int(&(None, Some(0)))))
            .or_else(|| named("negativeInteger", Int(&(None, Some(-1)))))
            .or_else(|| named("nonNegativeInteger", Int(&(Some(0), None))))
            .or_else(|| named("positiveInteger", Int(&(Some(1), None)))),
        b"ng" => named(
            "long",
            Int(&(Some(i64::MIN as i128), Some(i64::MAX as i128))),
        )
        .or_else(|| named("unsignedLong", Int(&(Some(0), Some(u64::MAX as i128))))),
        b"nt" => named(
            "int",
            Int(&(Some(i32::MIN as i128), Some(i32::MAX as i128))),
        )
        .or_else(|| named("unsignedInt", Int(&(Some(0), Some(u32::MAX as i128))))),
        b"rt" => named(
            "short",
            Int(&(Some(i16::MIN as i128), Some(i16::MAX as i128))),
        )
        .or_else(|| named("unsignedShort", Int(&(Some(0), Some(u16::MAX as i128))))),
        b"te" => named("byte", Int(&(Some(i8::MIN as i128), Some(i8::MAX as i128))))
            .or_else(|| named("unsignedByte", Int(&(Some(0), Some(u8::MAX as i128))))),
        b"al" => named("decimal", Decimal),
        b"at" => named("float", Float),
        b"le" => named("double", Double),
        _ => None,
    }
}

/// The numeric kind of a datatype IRI, or `None` for a non-numeric one.
pub(super) fn numeric_kind(datatype: &str) -> Option<NumKind> {
    let (namespace, kind) = strip_numeric_local(datatype)?;
    (namespace == XSD).then_some(kind)
}

/// A lexical form read under a numeric datatype.
pub(super) enum Parsed {
    /// A value of the model.
    Value(Num),
    /// No value of the model, though an engine may give it one: an integer
    /// past `i128` or outside its type's bounds (Oxigraph reads every
    /// integer type as `xsd:integer`), a decimal whose mantissa is past
    /// `i128`, a float past its type's range, or a special value (`INF`,
    /// `-INF`, `NaN`, or a spelling of one that Rust's float parser, which
    /// Oxigraph reads floats with, takes, such as `inf` or `-nan`).
    Unheld,
    /// Outside the datatype's grammar: the literal is ill-typed, with no
    /// value.
    IllTyped,
}

/// Read an XSD numeric lexical form of `kind` into the model.
pub(super) fn parse_number(lexical: &str, kind: NumKind) -> Parsed {
    match kind {
        NumKind::Int(..) => match parse_integer(lexical) {
            Parsed::Value(Num::Int(v)) if !kind.holds(v) => Parsed::Unheld,
            parsed => parsed,
        },
        NumKind::Decimal => parse_decimal(lexical),
        NumKind::Float => parse_float(lexical, |s| s.parse().ok().map(Num::Float)),
        NumKind::Double => parse_float(lexical, |s| s.parse().ok().map(Num::Double)),
    }
}

/// XSD `integer`: `[+-]?[0-9]+`.
fn parse_integer(lexical: &str) -> Parsed {
    let (neg, digits) = split_sign(lexical);
    if digits.is_empty() || !all_digits(digits) {
        return Parsed::IllTyped;
    }
    match digits_value(digits.bytes()) {
        Some(v) => Parsed::Value(Num::Int(if neg { -v } else { v })),
        None => Parsed::Unheld,
    }
}

/// XSD `decimal`: `[+-]?([0-9]+(\.[0-9]*)?|\.[0-9]+)`, held as a scaled
/// mantissa without the trailing fractional zeros, which do not change the
/// value.
fn parse_decimal(lexical: &str) -> Parsed {
    let (neg, body) = split_sign(lexical);
    let Some((int_part, frac_part)) = split_decimal(body) else {
        return Parsed::IllTyped;
    };
    let frac_part = frac_part.trim_end_matches('0');
    let mantissa = digits_value(int_part.bytes().chain(frac_part.bytes()));
    match (mantissa, u32::try_from(frac_part.len())) {
        (Some(mantissa), Ok(scale)) => Parsed::Value(Num::Dec {
            mantissa: if neg { -mantissa } else { mantissa },
            scale,
        }),
        _ => Parsed::Unheld,
    }
}

/// XSD `float`/`double`: the special values, or
/// `[+-]?([0-9]+(\.[0-9]*)?|\.[0-9]+)([eE][+-]?[0-9]+)?` rounded once to
/// the nearest value of the type, by `parse`.
fn parse_float(lexical: &str, parse: impl FnOnce(&str) -> Option<Num>) -> Parsed {
    let (_, body) = split_sign(lexical);
    if ["inf", "infinity", "nan"]
        .iter()
        .any(|special| body.eq_ignore_ascii_case(special))
    {
        return Parsed::Unheld;
    }
    let (mantissa, exponent) = match body.find(['e', 'E']) {
        Some(i) => (&body[..i], Some(&body[i + 1..])),
        None => (body, None),
    };
    let exponent_ok = exponent.is_none_or(|exp| {
        let (_, digits) = split_sign(exp);
        !digits.is_empty() && all_digits(digits)
    });
    if split_decimal(mantissa).is_none() || !exponent_ok {
        return Parsed::IllTyped;
    }
    // The grammar above is a subset of what Rust's parser accepts, and it
    // rounds to nearest; a value past the type's range parses to infinity,
    // which the model excludes.
    match parse(lexical) {
        Some(value @ (Num::Float(_) | Num::Double(_))) if value.is_finite() => Parsed::Value(value),
        _ => Parsed::Unheld,
    }
}

/// The optional leading sign of a lexical form (`true` for `-`) and the
/// rest.
fn split_sign(lexical: &str) -> (bool, &str) {
    if let Some(rest) = lexical.strip_prefix('-') {
        (true, rest)
    } else {
        (false, lexical.strip_prefix('+').unwrap_or(lexical))
    }
}

/// The `(integer, fraction)` digits of an unsigned decimal body
/// (`[0-9]+(\.[0-9]*)?|\.[0-9]+`), or `None` when the grammar rejects it.
fn split_decimal(body: &str) -> Option<(&str, &str)> {
    let (int_part, frac_part) = body.split_once('.').unwrap_or((body, ""));
    let accepted = !(int_part.is_empty() && frac_part.is_empty())
        && all_digits(int_part)
        && all_digits(frac_part);
    accepted.then_some((int_part, frac_part))
}

fn all_digits(s: &str) -> bool {
    s.bytes().all(|b| b.is_ascii_digit())
}

/// The value of ASCII decimal `digits`, most significant first, or `None`
/// on an overflow.
fn digits_value(mut digits: impl Iterator<Item = u8>) -> Option<i128> {
    digits.try_fold(0i128, |v, digit| {
        v.checked_mul(10)?.checked_add(i128::from(digit - b'0'))
    })
}

/// The spelling of an XSD numeric literal, `"LEX"^^<xsd:T>`, split from its
/// end: `LEX` as written, escapes undecoded, and `T`'s kind. The datatype is
/// read in a step or two, however long `LEX` is: `xsd:integer`, the datatype
/// of a bare integer in Turtle and SPARQL, by its whole local name first, and
/// any other by [`strip_numeric_local`]. `None` for any other spelling: a
/// literal without a datatype, another datatype, or one spelled with escapes.
pub(super) fn split_numeric(spelling: &str) -> Option<(&str, NumKind)> {
    let body = spelling.strip_prefix('"')?.strip_suffix('>')?;
    let (namespaced, kind) = match body.strip_suffix("integer") {
        Some(namespaced) => (namespaced, INTEGER),
        None => strip_numeric_local(body)?,
    };
    let lexical = namespaced.strip_suffix(XSD)?.strip_suffix("\"^^<")?;
    Some((lexical, kind))
}

/// The [fixed](Num::fixed) form of an integer type's or `xsd:decimal`'s
/// lexical form, read in 64 bits: an integer type's `[+-]?[0-9]+` within the
/// type's bounds, or a decimal's `[+-]?([0-9]+(\.[0-9]*)?|\.[0-9]+)`, of 1
/// to [`FAST_DIGITS`] digits. Every such value is decided. `None` for any
/// other lexical form or kind, which [`parse_number`] reads.
pub(super) fn fixed_numeral(lexical: &str, kind: NumKind) -> Option<i128> {
    let point_allowed = match kind {
        NumKind::Int(..) => false,
        NumKind::Decimal => true,
        NumKind::Float | NumKind::Double => return None,
    };
    let (neg, body) = split_sign(lexical);
    if body.len() > FAST_DIGITS + usize::from(point_allowed) {
        return None;
    }
    let mut magnitude = 0i64;
    let mut point = None;
    for (at, &byte) in body.as_bytes().iter().enumerate() {
        let digit = i64::from(byte) - i64::from(b'0');
        if (0..10).contains(&digit) {
            // A decimal's 19th digit, without a point, wraps: it is refused
            // below.
            magnitude = magnitude.wrapping_mul(10).wrapping_add(digit);
        } else if byte == b'.' && point_allowed && point.is_none() {
            point = Some(at);
        } else {
            return None;
        }
    }
    let digits = body.len() - usize::from(point.is_some());
    if !(1..=FAST_DIGITS).contains(&digits) {
        return None;
    }
    let value = if neg { -magnitude } else { magnitude };
    if !kind.holds(value.into()) {
        return None;
    }
    // A numeral without a point is an integer, in units of 1.
    let unit = match point {
        None => POW10[MAX_DECIDED_SCALE as usize],
        Some(at) => POW10[MAX_DECIDED_SCALE as usize - (body.len() - at - 1)],
    };
    Some(i128::from(value) * i128::from(unit))
}

/// The most digits [`fixed_numeral`] reads: 18 are within 64 bits
/// (10^18 < 2^63), and a scale of at most 18 is one a decided decimal has
/// ([`MAX_DECIDED_SCALE`]).
pub(super) const FAST_DIGITS: usize = 18;
