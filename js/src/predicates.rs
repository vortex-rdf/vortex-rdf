//! The predicate of `TermDict.filterRanges` from JS values, and its verdicts
//! as JS values. A predicate is a plain object, api.d.ts's `TermPredicate`,
//! read as strictly as a probe is: nothing in it is coerced, and a value of
//! the wrong type, an unknown key or a predicate core refuses throws a
//! `TypeError`.

use std::ops::Range;

use js_sys::{Array, Object, Reflect};
use vortex_rdf_core::{CaseMap, FilterRanges, TermCode, TermPredicate, TextOptions};
use wasm_bindgen::prelude::*;

use crate::codes::range_object;
use crate::error::{core_err, js_type_err};
use crate::probes::{Fields, shape_of};

/// The keys of a predicate object.
const PREDICATE_KEYS: [&str; 5] = ["kind", "arg", "flags", "case", "asStr"];

/// The predicate `spec` spells: an object is one, and an array of them their
/// conjunction, of at least one.
pub(crate) fn parse_predicate(spec: &JsValue) -> Result<TermPredicate, JsValue> {
    if !Array::is_array(spec) {
        return parse_member(spec);
    }
    let members = spec
        .unchecked_ref::<Array>()
        .iter()
        .map(|member| parse_member(&member))
        .collect::<Result<Vec<_>, _>>()?;
    if members.is_empty() {
        return Err(js_type_err("filterRanges needs at least one predicate"));
    }
    Ok(TermPredicate::All(members))
}

/// One predicate object: `kind` and `arg` are required, and an option that
/// is absent keeps core's default.
fn parse_member(spec: &JsValue) -> Result<TermPredicate, JsValue> {
    let mut fields = Fields::read(Some(spec), "a predicate", "predicate key", &PREDICATE_KEYS)?;
    let kind = string("kind", &fields.take("kind").unwrap_or_default())?;
    let arg = string("arg", &fields.take("arg").unwrap_or_default())?;
    let mut options = TextOptions::default();
    if let Some(flags) = fields.take("flags") {
        options.flags = string("flags", &flags)?;
    }
    if let Some(case) = fields.take("case") {
        options.case = Some(case_map(&case)?);
    }
    if let Some(as_str) = fields.take("asStr") {
        options.as_str = as_str.as_bool().ok_or_else(|| {
            js_type_err(format!(
                "a predicate's asStr is a boolean, got {}",
                shape_of(&as_str)
            ))
        })?;
    }
    TermPredicate::parse_with(&kind, &arg, &options).map_err(core_err)
}

/// The string at a predicate's `key`.
fn string(key: &str, value: &JsValue) -> Result<String, JsValue> {
    value.as_string().ok_or_else(|| {
        js_type_err(format!(
            "a predicate's {key} is a string, got {}",
            shape_of(value)
        ))
    })
}

/// The case a predicate's `case` names.
fn case_map(value: &JsValue) -> Result<CaseMap, JsValue> {
    let name = value.as_string();
    match name.as_deref() {
        Some("lower") => Ok(CaseMap::Lower),
        Some("upper") => Ok(CaseMap::Upper),
        _ => {
            let got = name.map_or_else(|| shape_of(value), |name| format!("{name:?}"));
            Err(js_type_err(format!(
                "a predicate's case is 'lower' or 'upper', got {got}"
            )))
        }
    }
}

/// A predicate's verdicts over the dictionary as a `FilterRanges` object.
pub(crate) fn filter_ranges_object(ranges: &FilterRanges) -> Result<JsValue, JsValue> {
    let array = |ranges: &[Range<TermCode>]| -> Result<Array, JsValue> {
        ranges.iter().map(range_object).collect()
    };
    split_object(array(&ranges.passed)?, array(&ranges.undecided)?)
}

/// `{ passed, undecided }`: what a condition passes and what it leaves to
/// the caller to decide.
pub(crate) fn split_object(passed: Array, undecided: Array) -> Result<JsValue, JsValue> {
    let object = Object::new();
    Reflect::set(&object, &"passed".into(), &passed)?;
    Reflect::set(&object, &"undecided".into(), &undecided)?;
    Ok(object.into())
}
