//! The store's zone statistics, each part of them owned here:
//! - [`codes`]: the codes a zone check admits, and the rules that settle
//!   them on exact bounds and recorded values;
//! - [`value_counts`]: the `vortexrdf.value_counts` zone aggregate, each
//!   zone's distinct values with their row counts, and its state's format;
//! - [`zone_map`]: the exact zone maps a store file carries, written beside
//!   its code columns and read back ([`ColumnZones`](zone_map::ColumnZones)),
//!   and the footer's whole-column bounds;
//! - [`strings`]: a string column's zone map, the bounds Vortex's writer
//!   records for it, and the rule that settles `x = v` on them;
//! - [`zone_set`]: one table's zone checks against those maps, which every
//!   zone walk asks;
//! - [`quad_zones`]: an in-memory table's zone maps (the base's and each
//!   index component's), built in the pass that compresses its columns, or
//!   read from a file's zone tables;
//! - [`file_maps`]: a store file's zone maps by table and slot, and of the
//!   quad table's other columns by name, read on first use and kept with
//!   the file;
//! - [`rules`]: the falsifier Vortex's own pruning applies from the recorded
//!   values, and the switch that turns the store's zone decisions off
//!   (`VORTEX_RDF_ZONES=0`).

pub(crate) mod codes;
#[cfg(feature = "file-io")]
pub(crate) mod file_maps;
pub(crate) mod quad_zones;
pub(crate) mod rules;
pub(crate) mod strings;
pub(crate) mod value_counts;
pub(crate) mod zone_map;
pub(crate) mod zone_set;
