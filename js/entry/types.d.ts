// Types shared by the Node and browser entry points: both expose the same
// public surface as the generated wasm bindings, minus the low-level
// `init`/`initSync` (each entry calls init for the caller). Kept in sync with
// the re-exports in entry/node.js and entry/browser.js.
export {
    TermDict,
    VortexRdfStore,
    serializeRdf,
    deserializeRdf,
    groupIds,
    foldByGroup,
    sumSelections,
} from '../pkg/web/vortex_rdf.js';
export type {
    BuildOptions,
    LayoutStrategy,
    IndexType,
    RdfFormatName,
    CodeKeep,
    CodeRange,
    CodeSelection,
    PatternTerm,
    ReadOptions,
    ChunkOptions,
    CodeColumns,
    CodeChunk,
    Probe,
    TermClass,
    ValueColumn,
    ValueArrays,
    CodeValues,
    FoldValues,
    FoldSums,
    GroupFold,
    SelectionSums,
    TypeSection,
    TermPredicate,
    FilterRanges,
    LangSections,
} from '../pkg/web/vortex_rdf.js';
