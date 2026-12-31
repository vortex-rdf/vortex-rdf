//! A dictionary's type sections (core's [`TypeSectionMap`]) as `TypeSections.java` reads them, and the term class a
//! lookup of it names. Classes and value columns cross by core's names, which `TermClass.java` and `ValueColumn.java`
//! spell.

use std::ops::Range;

use jni::Env;
use jni::objects::{JLongArray, JObject, JObjectArray};
use jni::sys::jint;
use vortex_rdf_core::{LangRangeSections, TermClass, TypeSectionMap, ValueColumn};

use crate::Failure;
use crate::convert::{java_longs, java_ranges, java_strings};

/// The refusal of a class name `TermClass.java` never sends: a fault of the binding, not of the caller.
const MALFORMED: &str = "an unknown term class";

/// `{String[], String[], long[]}` of `sections`, in code order: each section's class and label; the names of the
/// columns its valued terms fill, section after section; and five longs a section, its first code, the end of its
/// valued codes, its end, whether it has long fractions (0 or 1) and its number of columns.
pub(crate) fn java_sections<'local>(
    env: &mut Env<'local>,
    sections: &TypeSectionMap,
) -> Result<JObjectArray<'local, JObject<'local>>, Failure> {
    let (mut texts, mut columns, mut longs) = (Vec::new(), Vec::new(), Vec::new());
    for section in sections.iter() {
        texts.extend([section.class().name(), section.label()]);
        let before = columns.len();
        columns.extend(section.columns().map(ValueColumn::name));
        let codes = section.codes();
        longs.extend([
            codes.start as i64,
            section.valued().end as i64,
            codes.end as i64,
            i64::from(section.has_long_fractions()),
            (columns.len() - before) as i64,
        ]);
    }
    let answer = JObjectArray::<JObject>::new(env, 3, JObject::null())?;
    for (slot, strings) in [(0, texts), (1, columns)] {
        let strings = java_strings(env, strings.into_iter().map(Some))?;
        answer.set_element(env, slot, &strings)?;
    }
    let longs = java_longs(env, &longs)?;
    answer.set_element(env, 2, &longs)?;
    Ok(answer)
}

/// A section's position as an `int`, `-1` for none.
pub(crate) fn position(section: Option<usize>) -> jint {
    section.map_or(-1, |index| index as jint)
}

/// The class `name` spells.
pub(crate) fn class(name: &str) -> Result<TermClass, Failure> {
    TermClass::from_name(name).ok_or_else(|| MALFORMED.into())
}

/// `{first, end}` of the positions of the sections of the class `name` spells, equal for a class no term has.
pub(crate) fn java_class<'local>(
    env: &mut Env<'local>,
    sections: &TypeSectionMap,
    name: &str,
) -> Result<JLongArray<'local>, Failure> {
    let run = sections.sections_of_class(class(name)?);
    java_longs(env, &[run.start as i64, run.end as i64])
}

/// The runs of positions a language range matches and those it leaves undecided, as [`java_ranges`] gives them.
pub(crate) fn java_lang_range<'local>(
    env: &mut Env<'local>,
    matched: LangRangeSections,
) -> Result<JObjectArray<'local, JObject<'local>>, Failure> {
    let positions = |runs: Vec<Range<usize>>| -> Vec<_> {
        runs.iter()
            .map(|run| run.start as u64..run.end as u64)
            .collect()
    };
    java_ranges(
        env,
        &positions(matched.passed),
        &positions(matched.undecided),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The spellings a Java enum's source gives its constants, in declaration order: of each line `NAME("spelling")`
    /// ended by a comma or a semicolon.
    fn spellings(source: &str) -> Vec<&str> {
        source
            .lines()
            .filter_map(|line| {
                let (name, rest) = line.trim().split_once("(\"")?;
                let (spelling, end) = rest.split_once("\")")?;
                let constant = name.chars().all(|c| c.is_ascii_uppercase() || c == '_');
                (constant && matches!(end, "," | ";")).then_some(spelling)
            })
            .collect()
    }

    /// The Java enums have a constant for every class and every column core has, in core's order and by core's names.
    #[test]
    fn the_java_enums_spell_what_core_names() {
        let classes = include_str!("main/java/org/vortexrdf/TermClass.java");
        assert_eq!(spellings(classes), TermClass::ALL.map(TermClass::name));
        let columns = include_str!("main/java/org/vortexrdf/ValueColumn.java");
        assert_eq!(spellings(columns), ValueColumn::ALL.map(ValueColumn::name));
    }

    /// A name no class has is a fault of the binding.
    #[test]
    fn a_class_the_java_side_never_sends_is_malformed() {
        assert_eq!(class("temporal-zoned").unwrap(), TermClass::TemporalZoned);
        let failure = class("TEMPORAL_ZONED").unwrap_err();
        assert_eq!(failure.to_string(), MALFORMED);
    }
}
