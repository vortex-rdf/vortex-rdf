//! The term dictionary of [`LayoutStrategy::Dictionary`]: s/p/o/g stored as
//! codes into one dictionary of N-Triples spellings sorted by type and then
//! by value, a term's code being its rank in that order. [`order`] is the
//! order and the type section map that says which codes hold which type,
//! [`values`] the native columns of the terms' values, and [`bounds`] the
//! windows' first and last terms, written beside the child. [`codec`]
//! encodes and
//! decodes chunks, [`ingest`] collects and interns terms at build time,
//! [`storage`] holds a resident dictionary's terms and reads and writes the
//! `dictionary` child, [`term_dict`] is the frozen dictionary,
//! [`file_backed`] reads the terms from the file on demand (without
//! `file-io`, `absent` stands in for it),
//! [`window_search`] is the term lookup both residencies run, [`handles`]
//! is the residency seam and the public handles, [`predicates`] evaluates
//! term predicates on spellings, and [`sharing`] finds a run of codes'
//! distinct ones for a binding's decode. [`decode_terms`] reads codes as the
//! oxrdf terms their spellings name, on either handle.
//!
//! [`LayoutStrategy::Dictionary`]: super::LayoutStrategy::Dictionary

#[cfg(not(feature = "file-io"))]
mod absent;
pub(crate) mod bounds;
mod codec;
mod decode_terms;
#[cfg(feature = "file-io")]
pub(crate) mod file_backed;
mod handles;
pub(crate) mod ingest;
pub(crate) mod order;
pub mod predicates;
#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
pub(crate) mod sample;
mod sharing;
#[cfg(not(all(target_arch = "wasm32", target_os = "unknown")))]
pub(crate) mod spilled;
pub(crate) mod storage;
pub(crate) mod term_dict;
pub(crate) mod values;
mod verdicts;
mod window_search;
pub(crate) mod windows;

#[cfg(not(feature = "file-io"))]
pub(crate) use self::absent::FileBackedDict;
#[cfg(feature = "file-io")]
pub(crate) use self::codec::file::{decode_file_backed, decode_file_backed_codes};
pub(crate) use self::codec::{
    DecodeRows, QuadCodes, build_code_chunk, decode_resident, decode_resident_codes, encode_quads,
};
#[cfg(feature = "file-io")]
pub(crate) use self::file_backed::FileBackedDict;
pub(crate) use self::handles::DictAccess;
pub use self::handles::{DictReader, DictSnapshot};
pub use self::ingest::DictionaryQuadSink;
pub use self::order::{
    LangRangeSections, TermClass, TermValue, TypeSection, TypeSectionMap, ValueColumn,
};
pub use self::predicates::{
    CaseMap, KindRanges, NumOp, Number, Temporal, TermPredicate, TextOptions, TextPredicate,
    Verdict,
};
pub use self::sharing::distinct_codes;
pub(crate) use self::term_dict::TermDictionary;
pub use self::values::{CodeValues, ValueBuffer};
pub use self::verdicts::FilterRanges;
