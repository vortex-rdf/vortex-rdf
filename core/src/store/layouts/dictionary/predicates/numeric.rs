//! The numeric value model behind the `num_*` predicates, after SPARQL 1.1.
//! Its §17.3 maps `<`, `<=`, `>`, `>=`, `=` and `!=` between numbers to
//! XPath's `op:numeric-*` operators, which first promote both operands to
//! one type: an integer or a decimal meets a float (single precision) as a
//! float and a double as a double, and a float meets a double as a double.
//! An integer and a decimal compare exactly.
//!
//! A literal's lexical form is read into the model ([`parse_number`], in
//! [`lexical`](mod@lexical)) and classified ([`Operand`]): a number the
//! model decides, no numeric value at all (ordering it against a number, or
//! testing the two with `=`, fails), or a value an engine may hold apart
//! from the spec, which the caller's engine decides.
//! A definite verdict is one the spec gives and Oxigraph, which passes the
//! W3C SPARQL test suite, gives too; where they can part, the verdict is
//! `Unknown`. [`Number`] is a predicate's parsed constant.

use std::borrow::Cow;
use std::cmp::Ordering;

use crate::common::vocab::XSD;

use super::super::order::TermValue;
use super::literal::LiteralView;
use super::{NumOp, Verdict};

mod lexical;

use lexical::{INTEGER, NumKind, Parsed, fixed_numeral, numeric_kind, parse_number, split_numeric};

/// A numeric constant, as a parsed XSD numeric literal: the payload of
/// [`TermPredicate::Num`](super::TermPredicate::Num), built by
/// [`TermPredicate::parse_with`](super::TermPredicate::parse_with).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Number {
    value: Num,
    /// `value`'s [fixed](Num::fixed) form, which
    /// [`compare_spelling`](Self::compare_spelling) compares a numeral's
    /// against: `None` for a float, a double, or a value past the decided
    /// range.
    fixed: Option<i128>,
}

/// A value of the model: an integer of any integer type as an `i128`, a
/// decimal as a scaled `i128` mantissa, an `xsd:float` as a finite `f32`
/// and an `xsd:double` as a finite `f64`. What an XSD grammar accepts but
/// the model cannot hold (an integer or a mantissa past `i128`, a float
/// past its type's range, `INF`, `NaN`) is outside it.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Num {
    Int(i128),
    /// `mantissa / 10^scale`, without trailing fractional zeros: `mantissa`
    /// is no multiple of 10 when `scale` is above 0.
    Dec {
        mantissa: i128,
        scale: u32,
    },
    Float(f32),
    Double(f64),
}

// Floats have no `Eq`/`Hash`: a parsed constant is always finite (never NaN),
// so the derived `PartialEq` is reflexive, and a float hashes by its bit
// pattern, `-0.0` as the `0.0` it equals.
impl Eq for Num {}

impl std::hash::Hash for Num {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        match *self {
            Num::Int(i) => (0u8, i).hash(state),
            Num::Dec { mantissa, scale } => (1u8, mantissa, scale).hash(state),
            Num::Float(f) => (2u8, if f == 0.0 { 0.0 } else { f }.to_bits()).hash(state),
            Num::Double(f) => (3u8, if f == 0.0 { 0.0 } else { f }.to_bits()).hash(state),
        }
    }
}

/// The magnitude below which every integer is an exact double.
const F64_EXACT_INT: u128 = 1 << 53;

/// The bound below which a decimal's mantissa, at most 15 significant
/// digits, is an exact double.
const F64_EXACT_MANTISSA: u128 = 10u128.pow(15);

/// The most fractional digits a decided decimal has: Oxigraph holds a
/// decimal as an `i128` multiple of 10^-18.
const MAX_DECIDED_SCALE: u32 = 18;

/// 10^0 to 10^18, each an exact double.
const POW10_F64: [f64; MAX_DECIDED_SCALE as usize + 1] = [
    1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11, 1e12, 1e13, 1e14, 1e15, 1e16,
    1e17, 1e18,
];

/// 10^0 to 10^18, each within 64 bits.
const POW10: [i64; MAX_DECIDED_SCALE as usize + 1] = {
    let mut pow = [1; MAX_DECIDED_SCALE as usize + 1];
    let mut i = 1;
    while i < pow.len() {
        pow[i] = pow[i - 1] * 10;
        i += 1;
    }
    pow
};

impl Num {
    fn is_finite(self) -> bool {
        match self {
            Num::Float(f) => f.is_finite(),
            Num::Double(f) => f.is_finite(),
            Num::Int(_) | Num::Dec { .. } => true,
        }
    }

    /// Whether Oxigraph holds this value as the spec does: an integer
    /// within 64 bits, a decimal of at most 18 fractional digits whose
    /// multiple of 10^-18 is within `i128` (a magnitude below about
    /// 1.7 × 10^20), or a float. These are Oxigraph's own models: past them
    /// it raises an error, and XSD lets an engine support no more (its
    /// minimum is 16 digits).
    fn decided(self) -> bool {
        match self {
            Num::Int(i) => i64::try_from(i).is_ok(),
            Num::Dec { mantissa, scale } => {
                scale <= MAX_DECIDED_SCALE
                    && mantissa
                        .checked_mul(10i128.pow(MAX_DECIDED_SCALE - scale))
                        .is_some()
            }
            Num::Float(_) | Num::Double(_) => true,
        }
    }

    /// A decided integer or decimal as Oxigraph holds a decimal, an `i128`
    /// multiple of 10^-18, in which any two compare exactly; `None` for a
    /// float, and past the decided range. The decided integers and decimals
    /// are exactly those with this form.
    fn fixed(self) -> Option<i128> {
        let (mantissa, scale) = match self {
            Num::Int(i) => (i128::from(i64::try_from(i).ok()?), 0),
            Num::Dec { mantissa, scale } => (mantissa, scale),
            Num::Float(_) | Num::Double(_) => return None,
        };
        let unit = POW10.get(MAX_DECIDED_SCALE.checked_sub(scale)? as usize)?;
        mantissa.checked_mul(i128::from(*unit))
    }

    /// Whether the value is below zero.
    fn is_negative(self) -> bool {
        match self {
            Num::Int(i) => i < 0,
            Num::Dec { mantissa, .. } => mantissa < 0,
            Num::Float(f) => f < 0.0,
            Num::Double(f) => f < 0.0,
        }
    }

    /// The decimal of `units` of 10^-18, as a lexical form of it parses:
    /// without trailing fractional zeros.
    fn of_units(units: i128) -> Self {
        let (mut mantissa, mut scale) = (units, MAX_DECIDED_SCALE);
        while scale > 0 && mantissa % 10 == 0 {
            mantissa /= 10;
            scale -= 1;
        }
        Num::Dec { mantissa, scale }
    }

    /// An integer or a decimal as `(mantissa, scale)`.
    fn scaled(self) -> Option<(i128, u32)> {
        match self {
            Num::Int(i) => Some((i, 0)),
            Num::Dec { mantissa, scale } => Some((mantissa, scale)),
            Num::Float(_) | Num::Double(_) => None,
        }
    }
}

/// The orderings `a` may take against `b` once XPath has promoted both:
/// two where engines may round a promoted value to two different floats,
/// the one ordering twice otherwise. `None` where the model leaves the
/// comparison to the engine.
fn compare_nums(a: Num, b: Num) -> Option<[Ordering; 2]> {
    if !a.decided() || !b.decided() {
        return None;
    }
    let once = |ord: Ordering| [ord, ord];
    match (a, b) {
        (Num::Float(x), Num::Float(y)) => x.partial_cmp(&y).map(once),
        (Num::Double(x), Num::Double(y)) => x.partial_cmp(&y).map(once),
        // A float widens to a double exactly.
        (Num::Float(x), Num::Double(y)) => f64::from(x).partial_cmp(&y).map(once),
        (Num::Double(x), Num::Float(y)) => x.partial_cmp(&f64::from(y)).map(once),
        (Num::Int(_) | Num::Dec { .. }, Num::Float(y)) => {
            let [p, q] = promote_to_float(a)?;
            Some([p.partial_cmp(&y)?, q.partial_cmp(&y)?])
        }
        (Num::Int(_) | Num::Dec { .. }, Num::Double(y)) => {
            promote_to_double(a)?.partial_cmp(&y).map(once)
        }
        (Num::Float(_) | Num::Double(_), Num::Int(_) | Num::Dec { .. }) => {
            compare_nums(b, a).map(|[p, q]| [p.reverse(), q.reverse()])
        }
        (Num::Int(_) | Num::Dec { .. }, Num::Int(_) | Num::Dec { .. }) => {
            compare_exact(a, b).map(once)
        }
    }
}

/// An integer or a decimal against another, exactly, at the larger scale;
/// `None` on an overflow, which the decided range rules out.
fn compare_exact(a: Num, b: Num) -> Option<Ordering> {
    let (ma, sa) = a.scaled()?;
    let (mb, sb) = b.scaled()?;
    let scale = sa.max(sb);
    let xa = ma.checked_mul(10i128.checked_pow(scale - sa)?)?;
    let xb = mb.checked_mul(10i128.checked_pow(scale - sb)?)?;
    Some(xa.cmp(&xb))
}

/// The double an integer or a decimal promotes to, where the spec and
/// Oxigraph compute the same one: an integer below 2^53, an exact double, or a
/// decimal of at most 15 significant digits, whose mantissa and power of
/// ten are exact doubles, so that dividing one by the other rounds their
/// quotient once, to the nearest double, as the spec does. Oxigraph
/// divides a longer mantissa the same way, which rounds twice. `None` past
/// those bounds, and for a float.
fn promote_to_double(n: Num) -> Option<f64> {
    match n {
        Num::Int(i) => (i.unsigned_abs() < F64_EXACT_INT).then_some(i as f64),
        Num::Dec { mantissa, scale: 0 } => promote_to_double(Num::Int(mantissa)),
        Num::Dec { mantissa, scale } => {
            let pow = POW10_F64.get(scale as usize)?;
            (mantissa.unsigned_abs() < F64_EXACT_MANTISSA).then(|| mantissa as f64 / pow)
        }
        Num::Float(_) | Num::Double(_) => None,
    }
}

/// The floats an integer or a decimal may promote to. The spec rounds the
/// value once, to the nearest float; Oxigraph rounds the double of
/// [`promote_to_double`] to the nearest float, which lands elsewhere only
/// when that double, being no exact value, is the midpoint of two floats.
/// Both floats are given then, and the one float twice otherwise. An
/// integer's double is exact, so its float is rounded once either way.
fn promote_to_float(n: Num) -> Option<[f32; 2]> {
    let double = promote_to_double(n)?;
    let twice = double as f32;
    match n {
        Num::Dec { mantissa, scale } if scale > 0 && halfway_between_floats(double) => {
            let once: f32 = format!("{mantissa}e-{scale}").parse().ok()?;
            Some([once, twice])
        }
        _ => Some([twice, twice]),
    }
}

/// Whether `x` lies exactly halfway between two adjacent floats.
fn halfway_between_floats(x: f64) -> bool {
    let near = x as f32;
    let far = if f64::from(near) < x {
        near.next_up()
    } else {
        near.next_down()
    };
    // Two adjacent floats sum exactly as doubles, and halving is exact.
    f64::from(near) != x && (f64::from(near) + f64::from(far)) / 2.0 == x
}

/// Where a number stands against a constant: the orderings it may take
/// once XPath has promoted both ([`compare_nums`]), which give each
/// operator's verdict, and a rank that does not descend as the values of
/// one numeric column ascend ([`Number::standings_ascend`]), the same for
/// the values of one column only where the orderings are.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Standing {
    /// 0 and 6 for a number left to the engine, below and above the ones
    /// the model orders; between them, 1 where both orderings are `Less`
    /// up to 5 where both are `Greater`. Both orderings ascend with the
    /// number, so two numbers of one rank have the same two.
    rank: u8,
    orderings: Option<[Ordering; 2]>,
}

impl Standing {
    /// The standing of a value the model orders: the two orderings it may
    /// take against the constant.
    pub(super) fn of([p, q]: [Ordering; 2]) -> Self {
        Self {
            rank: (1 + p as i8 + 1 + q as i8 + 1) as u8,
            orderings: Some([p, q]),
        }
    }

    /// The rank, which orders the standings of one column's values.
    pub(crate) fn rank(self) -> u8 {
        self.rank
    }

    /// The verdict of `number <op> constant`: where the engines' roundings
    /// part, a verdict both give.
    pub(crate) fn verdict(self, op: NumOp) -> Verdict {
        match self.orderings {
            Some([p, q]) if op.apply(p) == op.apply(q) => op.apply(p),
            _ => Verdict::Unknown,
        }
    }
}

/// The verdict of `lit <op> constant` for a literal with no value to compare
/// with the constant's: ordering the two is a type error, and `=`'s term
/// equality is a type error for the spec and false or an error for Oxigraph,
/// so each fails. `!=` falls back to RDF term inequality, which the spec
/// makes a type error between two literals that are not the same term, while
/// Oxigraph, knowing both datatypes, answers that the terms differ: the
/// engine decides.
pub(super) fn no_value(op: NumOp) -> Verdict {
    match op {
        NumOp::Ne => Verdict::Unknown,
        NumOp::Lt | NumOp::Le | NumOp::Gt | NumOp::Ge | NumOp::Eq => Verdict::False,
    }
}

/// What a literal is to a numeric comparison.
enum Operand {
    /// A number of the model, in the range the spec and Oxigraph decide
    /// alike.
    Number(Num),
    /// No numeric value: a literal of a non-numeric datatype (a string, a
    /// language-tagged literal, a boolean, a datatype outside XSD), or one
    /// whose lexical form its numeric datatype's grammar rejects. Ordering
    /// it against a number is a type error, and so is testing it with `=`,
    /// which Oxigraph answers false: both fail.
    NoValue,
    /// A value an engine may hold apart from the spec or the model cannot
    /// hold ([`Parsed::Unheld`], past [`Num::decided`]), a lexical form
    /// whose escapes do not decode, which readers spell apart, or a
    /// datatype IRI spelled with escapes.
    Undecided,
}

/// What `lit` is to a numeric comparison.
fn operand(lit: &LiteralView<'_>) -> Operand {
    let Some(datatype) = lit.datatype else {
        // A plain or a language-tagged literal.
        return Operand::NoValue;
    };
    if datatype.contains('\\') {
        // An IRI spelled with escapes, as only a foreign writer's file holds
        // one, may name a numeric datatype once decoded.
        return Operand::Undecided;
    }
    let Some(kind) = numeric_kind(datatype) else {
        return Operand::NoValue;
    };
    let Some(lexical) = lit.lexical() else {
        return Operand::Undecided;
    };
    parse_number(&lexical, kind).into()
}

/// The value type an XSD numeric datatype's values are held in: the 13
/// integer types in one, `xsd:decimal`, `xsd:float` and `xsd:double` in one
/// each.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum NumericType {
    Int,
    Decimal,
    Float,
    Double,
}

/// The value type of the numeric datatype `datatype` names, or `None` for
/// any other IRI.
pub(crate) fn numeric_type(datatype: &str) -> Option<NumericType> {
    numeric_kind(datatype).map(|kind| match kind {
        NumKind::Int(..) => NumericType::Int,
        NumKind::Decimal => NumericType::Decimal,
        NumKind::Float => NumericType::Float,
        NumKind::Double => NumericType::Double,
    })
}

/// A numeric literal's value as a value column holds it.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum NumericValue {
    Int(i64),
    /// In units of 10^-18, below 10^38 in magnitude: what a decimal of
    /// precision 38 and scale 18 holds.
    Decimal(i128),
    Float(f32),
    Double(f64),
}

/// The bound a decimal's units of 10^-18 stay below in a column of
/// precision 38.
const DECIMAL_COLUMN_BOUND: u128 = 10u128.pow(38);

/// The value `lit` has in its datatype's value column: the number a numeric
/// comparison reads from it ([`Operand::Number`]), where the column holds
/// that number. `None` for a literal of another datatype, one without a
/// number of the model, and a decimal of 10^20 or more in magnitude.
pub(crate) fn numeric_value(lit: &LiteralView<'_>) -> Option<NumericValue> {
    let Operand::Number(value) = operand(lit) else {
        return None;
    };
    match value {
        Num::Int(i) => i64::try_from(i).ok().map(NumericValue::Int),
        Num::Dec { .. } => value
            .fixed()
            .filter(|fixed| fixed.unsigned_abs() < DECIMAL_COLUMN_BOUND)
            .map(NumericValue::Decimal),
        Num::Float(f) => Some(NumericValue::Float(f)),
        Num::Double(f) => Some(NumericValue::Double(f)),
    }
}

/// Whether a decimal of `units` of 10^-18 has a fraction of more than 15
/// significant digits: a mantissa no double holds exactly, which
/// [`promote_to_double`] leaves to the engine. An integer of any length is
/// not one.
pub(crate) fn decimal_has_long_fraction(units: i128) -> bool {
    matches!(
        Num::of_units(units),
        Num::Dec { mantissa, scale }
            if scale > 0 && mantissa.unsigned_abs() >= F64_EXACT_MANTISSA
    )
}

/// The finite number `lexical` spells in `xsd:double`'s grammar, which is
/// what `xsd:double(xsd:string(?x))` reads from a literal of any datatype.
/// `None` for any other text, and for `INF`, `NaN` and a number past a
/// double's range.
pub(crate) fn spelled_number(lexical: &str) -> Option<f64> {
    match parse_number(lexical, NumKind::Double) {
        Parsed::Value(Num::Double(value)) => Some(value),
        _ => None,
    }
}

impl From<Parsed> for Operand {
    fn from(parsed: Parsed) -> Self {
        match parsed {
            Parsed::Value(value) if value.decided() => Operand::Number(value),
            Parsed::Value(_) | Parsed::Unheld => Operand::Undecided,
            Parsed::IllTyped => Operand::NoValue,
        }
    }
}

impl Number {
    /// Parse a numeric constant: an N-Triples numeric literal, or a bare
    /// number typed by its syntax (integer, decimal, or double). `None` for
    /// anything but a value of the model.
    pub(super) fn parse(arg: &str) -> Option<Self> {
        let arg = arg.trim();
        let (lexical, kind) = if arg.starts_with('"') {
            let lit = LiteralView::parse(arg)?;
            let kind = numeric_kind(lit.datatype?)?;
            (lit.lexical()?, kind)
        } else if arg.contains(['e', 'E']) {
            (Cow::Borrowed(arg), NumKind::Double)
        } else if arg.contains('.') {
            (Cow::Borrowed(arg), NumKind::Decimal)
        } else {
            (Cow::Borrowed(arg), INTEGER)
        };
        match parse_number(&lexical, kind) {
            Parsed::Value(value) => Some(Self {
                value,
                fixed: value.fixed(),
            }),
            Parsed::Unheld | Parsed::IllTyped => None,
        }
    }

    /// The constant as an N-Triples literal of its model's datatype
    /// (normalized), which parses back to it.
    pub(super) fn canonical(&self) -> String {
        let (lexical, local) = match self.value {
            Num::Int(i) => (i.to_string(), "integer"),
            Num::Dec { mantissa, scale } => {
                let digits = mantissa.unsigned_abs().to_string();
                let sign = if mantissa < 0 { "-" } else { "" };
                let scale = scale as usize;
                let lexical = if scale == 0 {
                    format!("{sign}{digits}")
                } else if digits.len() > scale {
                    let (int_part, frac_part) = digits.split_at(digits.len() - scale);
                    format!("{sign}{int_part}.{frac_part}")
                } else {
                    format!("{sign}0.{:0>width$}", digits, width = scale)
                };
                (lexical, "decimal")
            }
            Num::Float(f) => (format!("{f:?}"), "float"),
            Num::Double(f) => (format!("{f:?}"), "double"),
        };
        format!("\"{lexical}\"^^<{XSD}{local}>")
    }

    /// `lit <op> self` under SPARQL 1.1.
    pub(super) fn compare(&self, op: NumOp, lit: &LiteralView<'_>) -> Verdict {
        self.verdict(op, operand(lit))
    }

    /// [`compare`](Self::compare) on the spelling of an XSD numeric literal,
    /// `"LEX"^^<xsd:T>`, read without the literal parser: the datatype once,
    /// from the spelling's end ([`split_numeric`]). An integer type's or
    /// `xsd:decimal`'s numeral of up to [`FAST_DIGITS`] digits meets a
    /// constant with a [fixed](Num::fixed) form exactly, in 64 bits
    /// ([`fixed_numeral`]); any other lexical form is parsed and compared as
    /// `compare` does. `None` for any other spelling, and for a lexical form
    /// outside `T`'s grammar, which an escape may decode into one: `compare`
    /// reads both.
    ///
    /// [`FAST_DIGITS`]: lexical::FAST_DIGITS
    pub(super) fn compare_spelling(&self, op: NumOp, spelling: &str) -> Option<Verdict> {
        let (lexical, kind) = split_numeric(spelling)?;
        if let Some(constant) = self.fixed
            && let Some(value) = fixed_numeral(lexical, kind)
        {
            return Some(op.apply(value.cmp(&constant)));
        }
        match parse_number(lexical, kind) {
            Parsed::IllTyped => None,
            // Within the grammar, `LEX` holds no escape: it is the lexical
            // form `compare` reads.
            parsed => Some(self.verdict(op, parsed.into())),
        }
    }

    /// Whether the model decides a comparison with this constant
    /// ([`Num::decided`]): past that range every number is left to the
    /// engine.
    pub(super) fn is_decided(&self) -> bool {
        self.value.decided()
    }

    /// `value <op> self` for a numeric literal's value as its value column
    /// holds it ([`numeric_value`]): the verdict [`compare`](Self::compare)
    /// gives the literal. `None` for a value of no numeric column.
    pub(super) fn compare_value(&self, op: NumOp, value: TermValue) -> Option<Verdict> {
        Some(self.standing(value)?.verdict(op))
    }

    /// Where `value`, a numeric literal's as its value column holds it,
    /// stands against the constant. `None` for a value of no numeric
    /// column.
    pub(crate) fn standing(&self, value: TermValue) -> Option<Standing> {
        let value = match value {
            TermValue::Int(value) => Num::Int(value.into()),
            TermValue::Decimal(units) => Num::of_units(units),
            TermValue::Float(value) => Num::Float(value),
            TermValue::Double(value) => Num::Double(value),
            TermValue::Boolean(_)
            | TermValue::Number(_)
            | TermValue::Datetime(_)
            | TermValue::Date(_)
            | TermValue::ZonedDate { .. }
            | TermValue::TzOffset(_) => return None,
        };
        Some(self.against(value))
    }

    /// Whether the [standings](Self::standing) of a numeric column's values
    /// do not descend as the values ascend, so that the values of one
    /// standing are one run of the column. They do not, but against a float
    /// or a double in a decimal column that holds a fraction of more than
    /// 15 significant digits (`long_fractions`): no double holds such a
    /// decimal exactly, so the model leaves it to the engine, between two
    /// neighbours it decides.
    pub(crate) fn standings_ascend(&self, long_fractions: bool) -> bool {
        !long_fractions || matches!(self.value, Num::Int(_) | Num::Dec { .. })
    }

    /// Where `value` stands against the constant.
    fn against(&self, value: Num) -> Standing {
        match compare_nums(value, self.value) {
            Some(orderings) => Standing::of(orderings),
            // Left to the engine: a value too wide to promote, at the
            // column's end its sign names, or every value of the column.
            None => Standing {
                rank: if value.is_negative() { 0 } else { 6 },
                orderings: None,
            },
        }
    }

    /// `lit <op> self` for every literal typed `datatype`, no numeric
    /// datatype: the verdict [`compare`](Self::compare) gives each, none
    /// having a numeric value.
    pub(super) fn without_value(&self, op: NumOp, datatype: &str) -> Verdict {
        let operand = if datatype.contains('\\') {
            Operand::Undecided
        } else {
            Operand::NoValue
        };
        self.verdict(op, operand)
    }

    /// `operand <op> self` under SPARQL 1.1.
    fn verdict(&self, op: NumOp, operand: Operand) -> Verdict {
        match operand {
            Operand::Number(value) => self.against(value).verdict(op),
            Operand::NoValue => no_value(op),
            Operand::Undecided => Verdict::Unknown,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{
        INTEGER, LiteralView, Num, NumKind, NumOp, Number, NumericValue, TermValue, XSD,
        halfway_between_floats, numeric_kind, numeric_value,
    };

    /// The value `lexical` has in the column of the XSD datatype `local`.
    fn column_value(lexical: &str, local: &str) -> TermValue {
        let spelling = format!("\"{lexical}\"^^<{XSD}{local}>");
        let lit = LiteralView::parse(&spelling).unwrap();
        match numeric_value(&lit).unwrap_or_else(|| panic!("{spelling} has a value")) {
            NumericValue::Int(value) => TermValue::Int(value),
            NumericValue::Decimal(value) => TermValue::Decimal(value),
            NumericValue::Float(value) => TermValue::Float(value),
            NumericValue::Double(value) => TermValue::Double(value),
        }
    }

    /// The values of `lexicals` in the column of `local`, ascending.
    fn column(lexicals: &[&str], local: &str) -> Vec<TermValue> {
        let mut values: Vec<TermValue> = lexicals
            .iter()
            .map(|lexical| column_value(lexical, local))
            .collect();
        values.sort_by_key(|value| value.order_bits());
        values
    }

    const INTEGERS: &[&str] = &[
        "-9223372036854775808",
        "-9007199254740993",
        "-9007199254740992",
        "-9007199254740991",
        "-16777217",
        "-16777216",
        "-1000",
        "-9",
        "-1",
        "0",
        "1",
        "4",
        "5",
        "6",
        "8",
        "9",
        "1000",
        "16777215",
        "16777216",
        "16777217",
        "16777218",
        "9007199254740991",
        "9007199254740992",
        "9007199254740993",
        "9223372036854775807",
    ];

    /// Decimals of at most 15 significant digits where they have a
    /// fraction.
    const SHORT_DECIMALS: &[&str] = &[
        "-99999999999999999999",
        "-9007199254740993",
        "-9007199254740992",
        "-1000.5",
        "-4.5",
        "-0.1",
        "0",
        "0.1",
        "0.5",
        "1",
        "4.5",
        "5",
        "5.000000000001",
        "8.533622",
        "8.53362226486206",
        "8.5336223",
        "999.999999999999",
        "1000",
        "1000.5",
        "16777216",
        "16777217",
        "12345678901234.5",
        "9007199254740992",
        "9007199254740993",
        "99999999999999999999",
    ];

    /// Decimals whose fraction makes more than 15 significant digits.
    const LONG_DECIMALS: &[&str] = &[
        "-1.0000000000000001",
        "0.100000000000000005",
        "0.100000000000000055",
        "1.0000000000000001",
        "4.50000000000000001",
        "8.533622264862061",
        "1234567890123456.7",
    ];

    const FLOATS: &[&str] = &[
        "-1e38",
        "-1000",
        "-4.5",
        "-0.1",
        "-0",
        "0",
        "1e-45",
        "0.1",
        "1",
        "4.5",
        "5",
        "8.533622",
        "1e3",
        "16777216",
        "9007199254740992",
        "1e38",
    ];

    const DOUBLES: &[&str] = &[
        "-1e300",
        "-9007199254740993",
        "-1000",
        "-4.5",
        "-0.1",
        "-0",
        "0",
        "5e-324",
        "0.1",
        "1",
        "1.0000000000000002",
        "4.5",
        "5",
        "8.53362226486206",
        "1e3",
        "16777216",
        "9007199254740992",
        "9007199254740994",
        "1e20",
        "1e300",
    ];

    /// Constants of every type of the model, exact ones and ones a
    /// comparison promotes, rounds or leaves to the engine.
    fn constants() -> Vec<Number> {
        let typed = |lexical: &str, local: &str| format!("\"{lexical}\"^^<{XSD}{local}>");
        [
            "5".to_owned(),
            "-1".to_owned(),
            "0".to_owned(),
            "4.5".to_owned(),
            "0.1".to_owned(),
            "1000".to_owned(),
            "1e3".to_owned(),
            "-0.0e0".to_owned(),
            "9007199254740992".to_owned(),
            "9007199254740993".to_owned(),
            "-9007199254740993".to_owned(),
            "99999999999999999999".to_owned(),
            "99999999999999999999.5".to_owned(),
            "1.0000000000000001".to_owned(),
            "8.53362226486206".to_owned(),
            "16777217".to_owned(),
            typed("0.1", "float"),
            typed("8.533622", "float"),
            typed("16777216", "float"),
            typed("-1000", "float"),
            typed("1.5", "double"),
            typed("0.1", "double"),
            typed("9007199254740992", "double"),
            typed("-9007199254740992", "double"),
            typed("1e300", "double"),
        ]
        .iter()
        .map(|arg| Number::parse(arg).unwrap_or_else(|| panic!("{arg} is a constant")))
        .collect()
    }

    const OPS: [NumOp; 6] = [
        NumOp::Lt,
        NumOp::Le,
        NumOp::Gt,
        NumOp::Ge,
        NumOp::Eq,
        NumOp::Ne,
    ];

    /// As a column's values ascend, their standings against a constant do
    /// not descend, and the values of one standing get one verdict from
    /// each operator, the one the comparison gives each: so a verdict's
    /// values are runs of the column, which two searches bound.
    #[test]
    fn standings_ascend_with_a_columns_values() {
        let short_and_long: Vec<&str> = [SHORT_DECIMALS, LONG_DECIMALS].concat();
        let columns = [
            ("integer", column(INTEGERS, "integer"), false),
            ("decimal", column(SHORT_DECIMALS, "decimal"), false),
            ("decimal", column(&short_and_long, "decimal"), true),
            ("float", column(FLOATS, "float"), false),
            ("double", column(DOUBLES, "double"), false),
        ];
        let mut runs = 0;
        for constant in constants() {
            for (name, values, long_fractions) in &columns {
                let standings: Vec<_> = values
                    .iter()
                    .map(|&value| constant.standing(value).unwrap())
                    .collect();
                for (value, standing) in values.iter().zip(&standings) {
                    for op in OPS {
                        assert_eq!(
                            Some(standing.verdict(op)),
                            constant.compare_value(op, *value),
                            "{value:?} {op:?} {constant:?}"
                        );
                    }
                }
                if !constant.standings_ascend(*long_fractions) {
                    continue;
                }
                runs += 1;
                for (at, pair) in standings.windows(2).enumerate() {
                    assert!(
                        pair[0].rank() <= pair[1].rank(),
                        "{name}: {:?} then {:?} against {constant:?}",
                        values[at],
                        values[at + 1]
                    );
                    if pair[0].rank() == pair[1].rank() {
                        for op in OPS {
                            assert_eq!(
                                pair[0].verdict(op),
                                pair[1].verdict(op),
                                "{name}: {:?} and {:?} {op:?} {constant:?}",
                                values[at],
                                values[at + 1]
                            );
                        }
                    }
                }
            }
        }
        // Only a float or a double against the long fractions is left out.
        assert!(runs > 100, "{runs} columns checked");
    }

    /// Against a float or a double, a decimal column's long fractions stand
    /// apart from their neighbours: the standings do not ascend, and no
    /// other column's fail to.
    #[test]
    fn long_fractions_stand_apart_only_against_floats() {
        let all: Vec<&str> = [SHORT_DECIMALS, LONG_DECIMALS].concat();
        let values = column(&all, "decimal");
        let descends = |constant: &Number| {
            let ranks: Vec<u8> = values
                .iter()
                .map(|&value| constant.standing(value).unwrap().rank())
                .collect();
            ranks.windows(2).any(|pair| pair[0] > pair[1])
        };
        let double = Number::parse("1e3").unwrap();
        let float = Number::parse(&format!("\"0.1\"^^<{XSD}float>")).unwrap();
        let exact = Number::parse("4.5").unwrap();
        assert!(descends(&double) && !double.standings_ascend(true));
        assert!(descends(&float) && !float.standings_ascend(true));
        assert!(!descends(&exact) && exact.standings_ascend(true));
        assert!(double.standings_ascend(false));
    }

    /// A value of no numeric column has no standing.
    #[test]
    fn only_a_numeric_columns_value_has_a_standing() {
        let five = Number::parse("5").unwrap();
        assert!(five.standing(TermValue::Boolean(true)).is_none());
        assert!(five.standing(TermValue::Number(5.0)).is_none());
        assert!(five.standing(TermValue::Int(5)).is_some());
    }

    /// Each numeric XSD datatype is read from its whole IRI, and no other
    /// IRI is: not its local name in another namespace, within a longer local
    /// name or capitalized, and no other XSD datatype.
    #[test]
    fn numeric_kinds_are_read_from_the_whole_iri() {
        use NumKind::{Decimal, Double, Float, Int};
        let kinds = [
            ("integer", INTEGER),
            ("nonPositiveInteger", Int(&(None, Some(0)))),
            ("negativeInteger", Int(&(None, Some(-1)))),
            ("nonNegativeInteger", Int(&(Some(0), None))),
            ("positiveInteger", Int(&(Some(1), None))),
            (
                "long",
                Int(&(
                    Some(-9_223_372_036_854_775_808),
                    Some(9_223_372_036_854_775_807),
                )),
            ),
            ("int", Int(&(Some(-2_147_483_648), Some(2_147_483_647)))),
            ("short", Int(&(Some(-32_768), Some(32_767)))),
            ("byte", Int(&(Some(-128), Some(127)))),
            (
                "unsignedLong",
                Int(&(Some(0), Some(18_446_744_073_709_551_615))),
            ),
            ("unsignedInt", Int(&(Some(0), Some(4_294_967_295)))),
            ("unsignedShort", Int(&(Some(0), Some(65_535)))),
            ("unsignedByte", Int(&(Some(0), Some(255)))),
            ("decimal", Decimal),
            ("float", Float),
            ("double", Double),
        ];
        for (local, kind) in kinds {
            assert_eq!(
                numeric_kind(&format!("{XSD}{local}")),
                Some(kind),
                "{local}"
            );
            let capitalized = local[..1].to_uppercase() + &local[1..];
            for other in [
                format!("http://example.org/ns#{local}"),
                format!("{XSD}x{local}"),
                format!("{XSD}{local}s"),
                format!("{XSD}{capitalized}"),
                local.to_owned(),
            ] {
                assert_eq!(numeric_kind(&other), None, "{other}");
            }
        }
        for local in [
            "", "dateTime", "date", "string", "boolean", "gYear", "anyURI",
        ] {
            assert_eq!(numeric_kind(&format!("{XSD}{local}")), None, "{local}");
        }
        assert_eq!(numeric_kind(""), None);
    }

    /// The integers within 64 bits and the decimals in units of 10^-18 within
    /// `i128` have a fixed form, as `decided` has them, and no others.
    #[test]
    fn fixed_forms_are_the_decided_integers_and_decimals() {
        let e18 = 10i128.pow(18);
        let widest = i128::MAX / e18;
        for (value, fixed) in [
            (Num::Int(-3), Some(-3 * e18)),
            (Num::Int(i64::MAX.into()), Some(i128::from(i64::MAX) * e18)),
            (Num::Int(i64::MIN.into()), Some(i128::from(i64::MIN) * e18)),
            (Num::Int(i128::from(i64::MAX) + 1), None),
            (Num::Int(i128::from(i64::MIN) - 1), None),
            (
                Num::Dec {
                    mantissa: 15,
                    scale: 1,
                },
                Some(15 * e18 / 10),
            ),
            (
                Num::Dec {
                    mantissa: -1,
                    scale: 18,
                },
                Some(-1),
            ),
            (
                Num::Dec {
                    mantissa: 1,
                    scale: 19,
                },
                None,
            ),
            (
                Num::Dec {
                    mantissa: widest,
                    scale: 0,
                },
                Some(widest * e18),
            ),
            (
                Num::Dec {
                    mantissa: -widest - 1,
                    scale: 0,
                },
                None,
            ),
            (
                Num::Dec {
                    mantissa: (widest + 1) * 10 - 1,
                    scale: 1,
                },
                None,
            ),
            (Num::Double(1.5), None),
            (Num::Float(1.5), None),
        ] {
            assert_eq!(value.fixed(), fixed, "{value:?}");
            if let Num::Int(_) | Num::Dec { .. } = value {
                assert_eq!(fixed.is_some(), value.decided(), "{value:?}");
            }
        }
    }

    /// A double halfway between two adjacent floats is one on either side of
    /// a binade's edge, where the gap between floats halves, and of zero; a
    /// float, or a double off a midpoint, is none.
    #[test]
    fn halfway_between_floats_at_a_binade_edge() {
        // 1 + 2^-24 is halfway between 1 and the float above it, 2^-23 away;
        // 1 - 2^-25 halfway between 1 and the float below it, 2^-24 away.
        // The double nearest 8.53362226486206 is a tie the predicate tests
        // round both ways.
        for x in [1.0 + 2f64.powi(-24), 1.0 - 2f64.powi(-25), 8.53362226486206] {
            assert!(halfway_between_floats(x), "{x}");
            assert!(halfway_between_floats(-x), "{}", -x);
        }
        for x in [0.0, 1.0, 1.0 + 2f64.powi(-25), 1.0 - 2f64.powi(-26), 8.5] {
            assert!(!halfway_between_floats(x), "{x}");
            assert!(!halfway_between_floats(-x), "{}", -x);
        }
    }
}
