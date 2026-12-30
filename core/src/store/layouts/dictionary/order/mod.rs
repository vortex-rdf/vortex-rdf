//! The order of a dictionary's terms: by type, then by value. [`key`] reads
//! a spelling's place in it, and [`sections`] is the map of the sections the
//! order gives a dictionary.

pub(crate) mod key;
pub(crate) mod sections;
pub(crate) mod sort;
#[cfg(test)]
pub(crate) mod testing;

pub(crate) use self::key::TermKey;
#[cfg(any(feature = "file-io", test))]
pub(crate) use self::key::cmp_terms;
pub use self::key::{TermClass, TermValue};
pub(crate) use self::sections::OrderedBy;
pub use self::sections::{LangRangeSections, TypeSection, TypeSectionMap, ValueColumn};
pub(crate) use self::sections::{TypeSectionsBuilder, WireTypeSections};
