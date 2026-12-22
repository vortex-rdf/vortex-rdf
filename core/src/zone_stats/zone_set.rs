//! The zone checks of one table ([`ZoneSet`]): how each zone stands against
//! a set of checks, each `x ∈ codes` read off a code column's zone map
//! ([`ColumnZones::holds`]) or `x = v` off a string column's
//! ([`StringZones::holds`]). Every zone walk asks it: a file's located
//! runs, the in-memory residual, an index component's graph check, the file
//! filter's every-row step and the keep passes. Another set may veto a
//! set's zones ([`ZoneSet::vetoed_by`]): a keep's checks rule zones out of
//! the residual compare it narrows.

use std::ops::Range;
use std::sync::Arc;

use vortex_array::scalar::Scalar;

use crate::store::array::unsigned_value;
use crate::zone_stats::codes::ZoneCodes;
use crate::zone_stats::strings::StringZones;
use crate::zone_stats::zone_map::ColumnZones;

/// How a zone stands against a set's checks.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ZoneClass {
    /// No row of the zone passes every check.
    None,
    /// Every row of the zone passes every check.
    All,
    /// Neither: `unsettled` has the bit of each check the zone leaves to
    /// its rows, those the zone maps do not settle and those no zone map
    /// speaks for.
    Mixed { unsettled: u32 },
}

/// A check against a column's zone map, named by `bit` in a class's
/// `unsettled` bits (a located run's slot, a residual equality's place, a
/// keep's): `x ∈ codes` against a code column's map, or `x = v` against a
/// string column's.
#[derive(Clone)]
pub(crate) struct ZoneCheck {
    pub(crate) bit: u32,
    map: CheckedMap,
}

/// What a [`ZoneCheck`] checks, against which kind of zone map.
#[derive(Clone)]
enum CheckedMap {
    /// `x ∈ codes`, on a code column's exact bounds and recorded values.
    Codes {
        codes: ZoneCodes,
        zones: Arc<ColumnZones>,
    },
    /// `x = value`, on a string column's bounds.
    Term {
        value: Arc<[u8]>,
        zones: Arc<StringZones>,
    },
}

impl ZoneCheck {
    /// The check of `x = code`.
    pub(crate) fn eq(bit: u32, code: u64, zones: Arc<ColumnZones>) -> Self {
        Self::codes(bit, ZoneCodes::One(code), zones)
    }

    /// The check of `x ∈ codes` against a code column's zone map.
    pub(crate) fn codes(bit: u32, codes: ZoneCodes, zones: Arc<ColumnZones>) -> Self {
        Self {
            bit,
            map: CheckedMap::Codes { codes, zones },
        }
    }

    /// The check of `x = value` against a string column's zone map.
    pub(crate) fn term(bit: u32, value: &[u8], zones: Arc<StringZones>) -> Self {
        Self {
            bit,
            map: CheckedMap::Term {
                value: Arc::from(value),
                zones,
            },
        }
    }

    /// How the check stands on its column's whole bounds, which its zone
    /// map keeps: a code check by the bounds' rule
    /// ([`ZoneCodes::on_bounds`]) on the column's exact bounds, a term
    /// check by the string rule on the zones' folded bounds
    /// ([`StringZones::on_column`]). A residual asks it before the zones.
    pub(crate) fn on_column_bounds(&self) -> Option<bool> {
        match &self.map {
            CheckedMap::Codes { codes, zones } => zones
                .column_bounds()
                .and_then(|(min, max)| codes.on_bounds(min, max)),
            CheckedMap::Term { value, zones } => zones.on_column(value),
        }
    }

    /// How zone `zone` stands against the check: `Some(false)` where no
    /// row passes it, `Some(true)` where every row does
    /// ([`ColumnZones::holds`], [`StringZones::holds`]).
    fn holds(&self, zone: u64) -> Option<bool> {
        match &self.map {
            CheckedMap::Codes { codes, zones } => zones.holds(zone, codes),
            CheckedMap::Term { value, zones } => zones.holds(zone, value),
        }
    }

    /// Whether zone `zone`'s bounds alone rule the check out: a string
    /// zone's bounds are all it records.
    fn ruled_out_by_bounds(&self, zone: u64) -> bool {
        match &self.map {
            CheckedMap::Codes { codes, zones } => {
                let (min, max) = zones.zone_bounds(zone);
                codes.on_bounds(min, max) == Some(false)
            }
            CheckedMap::Term { value, zones } => zones.holds(zone, value) == Some(false),
        }
    }

    /// Whether the check's column records its zones' values, so that a
    /// count may take a mixed zone from a record: a code column's map that
    /// records them, never a string column's.
    #[cfg(any(test, feature = "file-io"))]
    pub(crate) fn records(&self) -> bool {
        match &self.map {
            CheckedMap::Codes { zones, .. } => zones.recorded().is_some(),
            CheckedMap::Term { .. } => false,
        }
    }

    /// The rows of zone `zone` holding the check's codes, as its column's
    /// zone recorded them: `None` where it recorded none, and for a term.
    fn recorded_rows(&self, zone: u64) -> Option<u64> {
        match &self.map {
            CheckedMap::Codes { codes, zones } => zones.recorded_rows(zone, codes),
            CheckedMap::Term { .. } => None,
        }
    }

    /// The zone geometry of the check's map.
    fn geometry(&self) -> Geometry {
        let (zone_len, zones, rows) = match &self.map {
            CheckedMap::Codes { zones, .. } => (zones.zone_len(), zones.zones(), zones.row_count()),
            CheckedMap::Term { zones, .. } => (zones.zone_len(), zones.zones(), zones.row_count()),
        };
        Geometry {
            zone_len,
            zones,
            rows,
        }
    }
}

/// A column's zone map, of either kind a [`ZoneCheck`] reads: a code
/// column's exact bounds (with `g`'s recorded graphs), or a string column's
/// bounds.
#[derive(Clone)]
pub(crate) enum ColumnMap {
    /// An unsigned integer column's: a code column's, or the typed object's
    /// kind.
    Codes(Arc<ColumnZones>),
    /// A string column's.
    Terms(Arc<StringZones>),
}

impl ColumnMap {
    /// The check of `x = value` against this map, named by `bit`: an
    /// unsigned value against a code map, a Utf8 value against a string
    /// map; `None` for a value of the other kind, or a null.
    pub(crate) fn eq_check(&self, bit: u32, value: &Scalar) -> Option<ZoneCheck> {
        match self {
            ColumnMap::Codes(zones) => Some(ZoneCheck::eq(
                bit,
                unsigned_value(value)?,
                Arc::clone(zones),
            )),
            ColumnMap::Terms(zones) => {
                let term = value.as_utf8_opt()?.value()?;
                Some(ZoneCheck::term(bit, term.as_bytes(), Arc::clone(zones)))
            }
        }
    }
}

/// The zone geometry a set's checks share: rows per zone, zones and rows.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Geometry {
    zone_len: u64,
    zones: u64,
    rows: u64,
}

/// A range of a table's rows cut by the classes of the zones it touches
/// ([`ZoneSet::class_runs`]): each class's runs, in order, adjacent parts
/// of one class joined.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct ClassRuns {
    pub(crate) none: Vec<Range<u64>>,
    pub(crate) all: Vec<Range<u64>>,
    pub(crate) mixed: Vec<Range<u64>>,
}

/// A table's rows within one zone: zone `zone`'s rows of a range.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ZonePart {
    pub(crate) zone: u64,
    pub(crate) rows: Range<u64>,
}

/// The checks of one table whose columns have zone maps, of one geometry
/// (checked once, [`new`](Self::new)), and the bits of those no zone map
/// speaks for: the classes of the table's zones against all of them
/// ([`class`](Self::class)), a range of its rows cut at its zones
/// ([`parts`](Self::parts)), and a zone's recorded rows of a check's code
/// ([`recorded_in`](Self::recorded_in)).
#[derive(Clone)]
pub(crate) struct ZoneSet {
    checks: Vec<ZoneCheck>,
    /// The bits of the checks no zone map speaks for, unsettled in every
    /// zone.
    unzoned: u32,
    /// Whether classes read the bounds alone ([`bounds_only`](Self::bounds_only)).
    bounds_only: bool,
    /// Sets that only rule zones out ([`vetoed_by`](Self::vetoed_by)).
    vetoes: Vec<ZoneSet>,
    /// The zone geometry every check's map shares.
    geometry: Geometry,
}

impl ZoneSet {
    /// The set of `checks`, `unzoned` naming the checks without a zone map;
    /// `None` without checks, for maps of different zone lengths, zone
    /// counts or row counts, or for a bit of 32 or more.
    pub(crate) fn new(checks: Vec<ZoneCheck>, unzoned: u32) -> Option<Self> {
        let geometry = checks.first()?.geometry();
        checks
            .iter()
            .all(|check| check.bit < u32::BITS && check.geometry() == geometry)
            .then_some(Self {
                checks,
                unzoned,
                bounds_only: false,
                vetoes: Vec::new(),
                geometry,
            })
    }

    /// This set with `vetoes` ruling zones out beside its checks: a zone any
    /// of them classes [`ZoneClass::None`] is none, and every other zone is
    /// classed by this set's checks alone, so a veto takes no zone whole and
    /// leaves no check unsettled. A veto over zones of another geometry is
    /// dropped. A keep's checks veto the zones of a compare left pending,
    /// which then compares only the zones they leave.
    pub(crate) fn vetoed_by(mut self, vetoes: impl IntoIterator<Item = ZoneSet>) -> Self {
        let own = self.geometry;
        self.vetoes
            .extend(vetoes.into_iter().filter(|veto| veto.geometry == own));
        self
    }

    /// This set classing by the bounds alone: [`ZoneClass::None`] where a
    /// check's bounds rule its codes out, else [`ZoneClass::Mixed`] on every
    /// check, so no zone is taken whole and no record is read. The route
    /// with zones off (`VORTEX_RDF_ZONES=0`).
    pub(crate) fn bounds_only(self) -> Self {
        Self {
            bounds_only: true,
            ..self
        }
    }

    /// The bits of every check the set classes, those of the checks no zone
    /// map speaks for included.
    pub(crate) fn bits(&self) -> u32 {
        self.checks
            .iter()
            .fold(self.unzoned, |bits, check| bits | 1 << check.bit)
    }

    /// Rows per zone, the last zone's excepted.
    pub(crate) fn zone_len(&self) -> u64 {
        self.geometry.zone_len
    }

    /// How many zones the table has.
    #[cfg(test)]
    pub(crate) fn zones(&self) -> u64 {
        self.geometry.zones
    }

    /// The table's rows in zone `zone`: [`zone_len`](Self::zone_len) of
    /// them from its first, or to the table's end.
    pub(crate) fn zone_rows(&self, zone: u64) -> Range<u64> {
        let Geometry { zone_len, rows, .. } = self.geometry;
        zone * zone_len..((zone + 1) * zone_len).min(rows)
    }

    /// The class of zone `zone` against every check
    /// ([`ColumnZones::holds`], [`StringZones::holds`]): [`ZoneClass::None`]
    /// where any check's zone holds its codes in no row, or a veto classes it
    /// none, [`ZoneClass::All`] where every check's holds them in every row
    /// and no check is unzoned, [`ZoneClass::Mixed`] otherwise.
    pub(crate) fn class(&self, zone: u64) -> ZoneClass {
        if self
            .vetoes
            .iter()
            .any(|veto| veto.class(zone) == ZoneClass::None)
        {
            return ZoneClass::None;
        }
        if self.bounds_only {
            let ruled_out = self
                .checks
                .iter()
                .any(|check| check.ruled_out_by_bounds(zone));
            return match ruled_out {
                true => ZoneClass::None,
                false => ZoneClass::Mixed {
                    unsettled: self.bits(),
                },
            };
        }
        let mut unsettled = self.unzoned;
        for check in &self.checks {
            match check.holds(zone) {
                Some(false) => return ZoneClass::None,
                Some(true) => {}
                None => unsettled |= 1 << check.bit,
            }
        }
        match unsettled {
            0 => ZoneClass::All,
            _ => ZoneClass::Mixed { unsettled },
        }
    }

    /// The zones `rows` touches, in order, each with its rows within `rows`
    /// and the table's: none for an empty range.
    pub(crate) fn parts(&self, rows: Range<u64>) -> impl Iterator<Item = ZonePart> + '_ {
        let rows = rows.start..rows.end.min(self.geometry.rows);
        let zone_len = self.zone_len();
        let zones = match rows.is_empty() {
            true => 0..0,
            false => rows.start / zone_len..(rows.end - 1) / zone_len + 1,
        };
        zones.map(move |zone| {
            let whole = self.zone_rows(zone);
            ZonePart {
                zone,
                rows: whole.start.max(rows.start)..whole.end.min(rows.end),
            }
        })
    }

    /// The rows of `part` holding the codes of the check `bit`, as its
    /// column's zone recorded them: only for a part that is its whole zone,
    /// as a record counts the zone's every row; `None` too where the zone
    /// records none, or no check has the bit.
    pub(crate) fn recorded_in(&self, bit: u32, part: &ZonePart) -> Option<u64> {
        if part.rows != self.zone_rows(part.zone) {
            return None;
        }
        let check = self.checks.iter().find(|check| check.bit == bit)?;
        check.recorded_rows(part.zone)
    }

    /// The parts of `rows` ([`parts`](Self::parts)) with their zones'
    /// classes ([`class`](Self::class)), in order, a part joined to the one
    /// before it where both are of one class, the checks a mixed zone leaves
    /// unsettled included: each run of zones to read at once, where
    /// [`class_runs`](Self::class_runs) joins mixed zones whatever they
    /// leave unsettled.
    pub(crate) fn runs_in_order(&self, rows: Range<u64>) -> Vec<(ZoneClass, Range<u64>)> {
        let mut runs: Vec<(ZoneClass, Range<u64>)> = Vec::new();
        for ZonePart { zone, rows } in self.parts(rows) {
            let class = self.class(zone);
            match runs.last_mut() {
                Some((last, joined)) if *last == class && joined.end == rows.start => {
                    joined.end = rows.end
                }
                _ => runs.push((class, rows)),
            }
        }
        runs
    }

    /// The parts of `rows` ([`parts`](Self::parts)) by their zones'
    /// classes ([`class`](Self::class)), a part joined to the run before it
    /// where that run is of its class and ends where the part starts.
    pub(crate) fn class_runs(&self, rows: Range<u64>) -> ClassRuns {
        let mut runs = ClassRuns::default();
        for part in self.parts(rows) {
            let class = match self.class(part.zone) {
                ZoneClass::None => &mut runs.none,
                ZoneClass::All => &mut runs.all,
                ZoneClass::Mixed { .. } => &mut runs.mixed,
            };
            match class.last_mut() {
                Some(run) if run.end == part.rows.start => run.end = part.rows.end,
                _ => class.push(part.rows),
            }
        }
        runs
    }

    /// Whether this set rules out a zone `rows` touches: one of class
    /// [`ZoneClass::None`], however few of its rows `rows` holds.
    pub(crate) fn rules_out(&self, rows: Range<u64>) -> bool {
        self.parts(rows)
            .any(|part| self.class(part.zone) == ZoneClass::None)
    }

    /// The first row of `rows` in a zone no set of `sets` rules out (of
    /// class [`ZoneClass::None`]), found zone by zone from the first, so no
    /// zone past it is classed: `None` where the sets rule out every zone
    /// `rows` touches.
    pub(crate) fn first_left(sets: &[ZoneSet], rows: Range<u64>) -> Option<u64> {
        let mut at = rows.start;
        loop {
            let from = at;
            for set in sets {
                let left = set
                    .parts(at..rows.end)
                    .find(|part| set.class(part.zone) != ZoneClass::None)?;
                at = left.rows.start;
            }
            if at == from {
                return (at < rows.end).then_some(at);
            }
        }
    }
}

#[cfg(test)]
mod tests;
