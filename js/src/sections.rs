//! The dictionary's type sections (core's [`TypeSectionMap`]) as JS values:
//! a section is a plain object, api.d.ts's `TypeSection`, which holds no wasm
//! handle and so needs no freeing. A term class crosses by core's name, and
//! so does a value column.

use js_sys::{Array, Object, Reflect};
use vortex_rdf_core::{LangRangeSections, TermClass, TypeSection, TypeSectionMap, ValueColumn};
use wasm_bindgen::JsValue;

use crate::codes::range_object;
use crate::error::js_type_err;
use crate::predicates::split_object;
use crate::probes::{one_of, string_arg};

/// The class `name` spells; a `TypeError` for a value that is no string, and
/// one listing core's names for any other text.
pub(crate) fn parse_class(name: &JsValue) -> Result<TermClass, JsValue> {
    let name = string_arg(name, "a term class")?;
    TermClass::from_name(&name).ok_or_else(|| {
        js_type_err(format!(
            "unknown term class {name:?}: expected {}",
            one_of(&TermClass::ALL.map(TermClass::name))
        ))
    })
}

/// One section as a `TypeSection` object.
pub(crate) fn section_object(section: TypeSection<'_>) -> Result<JsValue, JsValue> {
    let column = |column: ValueColumn| JsValue::from_str(column.name());
    let columns: Array = section.columns().map(column).collect();
    let object = Object::new();
    for (key, value) in [
        ("index", JsValue::from_f64(section.index() as f64)),
        ("termClass", section.class().name().into()),
        ("label", section.label().into()),
        ("column", section.column().map_or(JsValue::NULL, column)),
        ("columns", columns.into()),
        ("codes", range_object(&section.codes())?),
        ("valued", range_object(&section.valued())?),
        ("tail", range_object(&section.tail())?),
        ("hasLongFractions", section.has_long_fractions().into()),
    ] {
        Reflect::set(&object, &key.into(), &value)?;
    }
    Ok(object.into())
}

/// The sections at the positions `indexes`, in their order, as an array of
/// `TypeSection` objects.
pub(crate) fn section_array(
    sections: &TypeSectionMap,
    indexes: impl IntoIterator<Item = usize>,
) -> Result<Array, JsValue> {
    indexes
        .into_iter()
        .map(|index| section_object(sections.section(index)))
        .collect()
}

/// The sections a language range matches and those it leaves undecided, as a
/// `LangSections` object.
pub(crate) fn lang_sections(
    sections: &TypeSectionMap,
    matched: LangRangeSections,
) -> Result<JsValue, JsValue> {
    split_object(
        section_array(sections, matched.passed.into_iter().flatten())?,
        section_array(sections, matched.undecided.into_iter().flatten())?,
    )
}
