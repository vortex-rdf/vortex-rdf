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
mod tests {
    use super::*;

    const Z: u64 = 8_192;

    /// The zone map of a column of `rows` rows whose zones hold `bounds`.
    fn zones(bounds: &[(u64, u64)], rows: u64) -> Arc<ColumnZones> {
        Arc::new(
            ColumnZones::from_bounds(
                bounds.iter().map(|b| b.0).collect(),
                bounds.iter().map(|b| b.1).collect(),
                Z,
                rows,
            )
            .unwrap(),
        )
    }

    /// A check of `code` under bit `bit` over zones of these bounds, full.
    fn check(bit: u32, code: u64, bounds: &[(u64, u64)]) -> ZoneCheck {
        ZoneCheck::eq(bit, code, zones(bounds, Z * bounds.len() as u64))
    }

    /// A check of `codes` under bit `bit` over zones of these bounds, full.
    fn codes_check(bit: u32, codes: ZoneCodes, bounds: &[(u64, u64)]) -> ZoneCheck {
        ZoneCheck::codes(bit, codes, zones(bounds, Z * bounds.len() as u64))
    }

    /// One check: all where its bounds are the code alone, none where they
    /// leave it out, mixed where they hold it among others, their ends
    /// included.
    #[test]
    fn one_check_classes() {
        let set = ZoneSet::new(
            vec![check(3, 5, &[(5, 5), (1, 4), (6, 9), (5, 6), (4, 5)])],
            0,
        )
        .unwrap();
        let mixed = ZoneClass::Mixed { unsettled: 1 << 3 };
        assert_eq!(
            (0..5).map(|zone| set.class(zone)).collect::<Vec<_>>(),
            [
                ZoneClass::All,
                ZoneClass::None,
                ZoneClass::None,
                mixed,
                mixed
            ]
        );
        assert_eq!((set.zone_len(), set.zones()), (Z, 5));
    }

    /// Two checks: none where either says none, all where both say all,
    /// and a mixed zone names the checks still unsettled in it.
    #[test]
    fn checks_combine() {
        let o = check(2, 7, &[(7, 7), (7, 7), (1, 9), (8, 9), (6, 8), (7, 7)]);
        let g = check(3, 5, &[(5, 5), (1, 4), (6, 9), (5, 6), (4, 6), (5, 6)]);
        let set = ZoneSet::new(vec![o, g], 0).unwrap();
        assert_eq!(
            (0..6).map(|zone| set.class(zone)).collect::<Vec<_>>(),
            [
                ZoneClass::All,
                ZoneClass::None,
                ZoneClass::None,
                ZoneClass::None,
                ZoneClass::Mixed {
                    unsettled: 1 << 2 | 1 << 3
                },
                ZoneClass::Mixed { unsettled: 1 << 3 },
            ]
        );
    }

    /// Checks no zone map speaks for leave every zone they reach unsettled:
    /// an all zone is mixed on them, a none zone stays none, and a mixed
    /// zone adds them.
    #[test]
    fn unzoned_bits_leave_every_zone_mixed() {
        let set = ZoneSet::new(vec![check(0, 5, &[(5, 5), (1, 4), (4, 6)])], 1 << 5).unwrap();
        assert_eq!(
            (0..3).map(|zone| set.class(zone)).collect::<Vec<_>>(),
            [
                ZoneClass::Mixed { unsettled: 1 << 5 },
                ZoneClass::None,
                ZoneClass::Mixed {
                    unsettled: 1 | 1 << 5
                },
            ]
        );
    }

    /// Exact bounds settle a zone before its recorded values do: a zone
    /// whose bounds are the code alone is all though its record lacks the
    /// code (a record no store writes, contradicting the bounds); a zone
    /// whose bounds hold the code among others is none where its record
    /// lacks it.
    #[test]
    fn bounds_settle_before_records() {
        let recorded = ColumnZones::from_bounds(
            vortex_buffer::buffer![5u64, 4],
            vortex_buffer::buffer![5u64, 6],
            Z,
            2 * Z,
        )
        .unwrap()
        .with_records(vec![
            Some(vec![(6, Z as u32)].into()),
            Some(vec![(4, 8_000), (6, 192)].into()),
        ])
        .unwrap();
        let set = ZoneSet::new(vec![ZoneCheck::eq(3, 5, Arc::new(recorded))], 0).unwrap();
        assert_eq!(
            [set.class(0), set.class(1)],
            [ZoneClass::All, ZoneClass::None]
        );
    }

    /// By the bounds alone, a zone is none where they rule the code out and
    /// mixed on every check otherwise: a zone of the code alone, and one
    /// whose record lacks the code, are both compared.
    #[test]
    fn bounds_only_skips_by_bounds_alone() {
        let recorded = ColumnZones::from_bounds(
            vortex_buffer::buffer![5u64, 1, 4],
            vortex_buffer::buffer![5u64, 4, 6],
            Z,
            3 * Z,
        )
        .unwrap()
        .with_records(vec![
            Some(vec![(5, Z as u32)].into()),
            Some(vec![(1, Z as u32)].into()),
            Some(vec![(4, 8_000), (6, 192)].into()),
        ])
        .unwrap();
        let set = ZoneSet::new(vec![ZoneCheck::eq(1, 5, Arc::new(recorded))], 1 << 4)
            .unwrap()
            .bounds_only();
        let every = ZoneClass::Mixed {
            unsettled: 1 << 1 | 1 << 4,
        };
        assert_eq!(
            (0..3).map(|zone| set.class(zone)).collect::<Vec<_>>(),
            [every, ZoneClass::None, every]
        );
    }

    /// No set without checks, over maps of other zone lengths, zone counts
    /// or row counts, or with a bit past `u32`'s.
    #[test]
    fn geometry_is_checked_once() {
        let five = |rows: u64| ZoneCheck::eq(0, 5, zones(&[(5, 5), (5, 5), (5, 5)], rows));
        assert!(ZoneSet::new(Vec::new(), 0).is_none());
        let half = ZoneCheck::eq(
            1,
            5,
            Arc::new(
                ColumnZones::from_bounds(
                    vortex_buffer::buffer![5u64; 6],
                    vortex_buffer::buffer![5u64; 6],
                    Z / 2,
                    3 * Z,
                )
                .unwrap(),
            ),
        );
        assert!(
            ZoneSet::new(vec![five(3 * Z), half], 0).is_none(),
            "zone length"
        );
        let two = check(1, 5, &[(5, 5), (5, 5)]);
        assert!(ZoneSet::new(vec![five(3 * Z), two], 0).is_none(), "zones");
        assert!(
            ZoneSet::new(
                vec![
                    five(3 * Z),
                    ZoneCheck {
                        bit: 1,
                        ..five(3 * Z - 7)
                    }
                ],
                0
            )
            .is_none(),
            "rows"
        );
        assert!(
            ZoneSet::new(
                vec![ZoneCheck {
                    bit: 32,
                    ..five(3 * Z)
                }],
                0
            )
            .is_none()
        );
        assert!(ZoneSet::new(vec![five(3 * Z)], 1 << 31).is_some());
    }

    /// A range of rows cut at the zones it touches, each part clipped to the
    /// range and to the table's rows; an empty range touches none.
    #[test]
    fn parts_clip_rows_to_zones() {
        let set = ZoneSet::new(
            vec![ZoneCheck::eq(
                0,
                5,
                zones(&[(5, 5), (5, 5), (5, 5)], 20_000),
            )],
            0,
        )
        .unwrap();
        let parts = |rows: std::ops::Range<u64>| {
            set.parts(rows)
                .map(|part| (part.zone, part.rows))
                .collect::<Vec<_>>()
        };
        assert_eq!(
            parts(100..20_000),
            [(0, 100..8_192), (1, 8_192..16_384), (2, 16_384..20_000)]
        );
        assert_eq!(parts(9_000..9_001), [(1, 9_000..9_001)]);
        assert!(parts(5..5).is_empty());
        assert_eq!(set.zone_rows(2), 16_384..20_000);
    }

    /// A check's recorded rows of its code count a part only when the part
    /// is its whole zone, the last short zone included.
    #[test]
    fn records_count_whole_zones_only() {
        let recorded = ColumnZones::from_bounds(
            vortex_buffer::buffer![5u64, 5, 6],
            vortex_buffer::buffer![5u64, 6, 6],
            Z,
            2 * Z + 3_616,
        )
        .unwrap()
        .with_records(vec![
            Some(vec![(5, 8_192)].into()),
            Some(vec![(5, 100), (6, 8_092)].into()),
            Some(vec![(6, 3_616)].into()),
        ])
        .unwrap();
        let set = ZoneSet::new(vec![ZoneCheck::eq(2, 5, Arc::new(recorded))], 0).unwrap();
        let part = |zone: u64, rows: std::ops::Range<u64>| ZonePart { zone, rows };
        assert_eq!(set.recorded_in(2, &part(0, 0..Z)), Some(8_192));
        assert_eq!(set.recorded_in(2, &part(0, 5..Z)), None, "part of a zone");
        assert_eq!(set.recorded_in(2, &part(1, Z..2 * Z)), Some(100));
        assert_eq!(set.recorded_in(2, &part(2, 2 * Z..2 * Z + 3_616)), Some(0));
        assert_eq!(set.recorded_in(1, &part(0, 0..Z)), None, "no such check");
    }

    /// A set check: none where the bounds hold none of its codes, all where
    /// every code of the bounds is one of them, mixed where they hold some;
    /// by the bounds alone, the all zone is mixed too.
    #[test]
    fn a_set_check_classes_zones() {
        let bounds = [(0, 1), (2, 3), (4, 5)];
        let set = |only: bool| {
            let check = codes_check(
                0,
                ZoneCodes::Set([2u64, 3, 4].into_iter().collect()),
                &bounds,
            );
            let set = ZoneSet::new(vec![check], 0).unwrap();
            match only {
                true => set.bounds_only(),
                false => set,
            }
        };
        let classes = |set: ZoneSet| (0..3).map(|zone| set.class(zone)).collect::<Vec<_>>();
        let mixed = ZoneClass::Mixed { unsettled: 1 };
        assert_eq!(
            classes(set(false)),
            [ZoneClass::None, ZoneClass::All, mixed]
        );
        assert_eq!(classes(set(true)), [ZoneClass::None, mixed, mixed]);
    }

    /// A range check: none where the bounds miss it, all where they are
    /// within it, mixed where they cross an end.
    #[test]
    fn a_range_check_classes_zones() {
        let check = codes_check(0, ZoneCodes::Range(2..5), &[(0, 1), (2, 3), (4, 5)]);
        let set = ZoneSet::new(vec![check], 0).unwrap();
        assert_eq!(
            (0..3).map(|zone| set.class(zone)).collect::<Vec<_>>(),
            [
                ZoneClass::None,
                ZoneClass::All,
                ZoneClass::Mixed { unsettled: 1 }
            ]
        );
    }

    /// A range of rows cut by class: adjacent zones of one class make one
    /// run, the first and last clipped to the range.
    #[test]
    fn class_runs_join_adjacent_zones_of_a_class() {
        let check = codes_check(
            0,
            ZoneCodes::Set([1u64].into_iter().collect()),
            &[(0, 0), (1, 1), (1, 1), (9, 9), (1, 1)],
        );
        let set = ZoneSet::new(vec![check], 0).unwrap();
        assert_eq!(
            set.class_runs(100..5 * Z - 7),
            ClassRuns {
                none: vec![100..Z, 3 * Z..4 * Z],
                all: vec![Z..3 * Z, 4 * Z..5 * Z - 7],
                mixed: vec![],
            }
        );
        assert_eq!(set.class_runs(7..7), ClassRuns::default());
    }

    /// Whether a set rules out a zone of a range of rows: a zone of class
    /// none the range touches, however few of its rows.
    #[test]
    fn a_set_rules_out_the_zones_its_codes_miss() {
        // Rules out zones 1 and 4.
        let set = check(0, 5, &[(5, 5), (1, 4), (4, 6), (5, 6), (6, 9), (3, 7)]);
        let set = ZoneSet::new(vec![set], 0).unwrap();
        assert!(set.rules_out(0..6 * Z));
        assert!(set.rules_out(2 * Z - 1..2 * Z));
        assert!(set.rules_out(4 * Z..4 * Z + 1));
        assert!(!set.rules_out(2 * Z..4 * Z));
        assert!(!set.rules_out(5 * Z..6 * Z));
        assert!(!set.rules_out(Z + 7..Z + 7));
    }

    /// The first row of a range in a zone no set rules out, found zone by
    /// zone: the range's own first row where its zone is left, else the
    /// first row of the first zone every set leaves; `None` where the sets
    /// rule out every zone the range touches.
    #[test]
    fn the_first_row_left_is_in_a_zone_every_set_leaves() {
        // `a` rules out zones 1 and 2, `b` zones 0, 2 and 4.
        let a = check(0, 5, &[(5, 5), (1, 4), (6, 9), (5, 6), (4, 5), (5, 5)]);
        let b = check(0, 7, &[(1, 2), (7, 8), (1, 2), (6, 9), (8, 9), (0, 9)]);
        let (a, b) = (
            ZoneSet::new(vec![a], 0).unwrap(),
            ZoneSet::new(vec![b], 0).unwrap(),
        );
        let one = std::slice::from_ref;
        assert_eq!(ZoneSet::first_left(one(&a), 100..6 * Z), Some(100));
        assert_eq!(ZoneSet::first_left(one(&b), 100..6 * Z), Some(Z));
        assert_eq!(
            ZoneSet::first_left(&[a.clone(), b.clone()], 100..6 * Z),
            Some(3 * Z)
        );
        assert_eq!(
            ZoneSet::first_left(&[b.clone(), a.clone()], 100..6 * Z),
            Some(3 * Z)
        );
        assert_eq!(
            ZoneSet::first_left(&[a.clone(), b.clone()], 3 * Z + 5..6 * Z),
            Some(3 * Z + 5)
        );
        assert_eq!(ZoneSet::first_left(&[a.clone(), b.clone()], 0..3 * Z), None);
        assert_eq!(ZoneSet::first_left(&[a, b], 4 * Z + 1..5 * Z), None);
        assert_eq!(ZoneSet::first_left(&[], 100..6 * Z), Some(100));
    }

    /// A set vetoed by another classes each zone the other rules out as
    /// none and every other zone by its own checks alone, and so does its
    /// bounds-only twin: the veto takes no zone whole and leaves no check
    /// unsettled. A veto over zones of another geometry is dropped.
    #[test]
    fn a_veto_rules_out_zones_and_settles_nothing_else() {
        // The set's own check: all, none, mixed, mixed, all, mixed.
        let own = check(2, 5, &[(5, 5), (1, 4), (4, 6), (5, 6), (5, 5), (3, 7)]);
        // The veto's: all, mixed, none, mixed, none, mixed.
        let veto = check(0, 7, &[(7, 7), (6, 8), (1, 2), (7, 9), (8, 9), (0, 9)]);
        let set = ZoneSet::new(vec![own], 0).unwrap();
        let veto = ZoneSet::new(vec![veto], 0).unwrap();
        let classes = |set: &ZoneSet| (0..6).map(|zone| set.class(zone)).collect::<Vec<_>>();
        let (none, all) = (ZoneClass::None, ZoneClass::All);
        let mixed = ZoneClass::Mixed { unsettled: 1 << 2 };
        assert_eq!(
            classes(&set.clone().vetoed_by([veto.clone()])),
            [all, none, none, mixed, none, mixed]
        );
        assert_eq!(
            classes(
                &set.clone()
                    .bounds_only()
                    .vetoed_by([veto.clone().bounds_only()])
            ),
            [mixed, none, none, mixed, none, mixed]
        );
        let other = ZoneSet::new(vec![check(0, 7, &[(1, 2), (1, 2)])], 0).unwrap();
        assert_eq!(classes(&set.clone().vetoed_by([other])), classes(&set));
    }

    /// The zone map of a string column whose zone `z` holds `values[z]`
    /// in turn, [`Z`] rows a zone.
    fn strings(values: &[&[&str]]) -> Arc<StringZones> {
        use vortex_array::IntoArray as _;
        use vortex_array::arrays::VarBinViewArray;

        let rows = values
            .iter()
            .flat_map(|zone| (0..Z as usize).map(move |i| zone[i % zone.len()]));
        let column = VarBinViewArray::from_iter_str(rows).into_array();
        Arc::new(StringZones::of_column(&column).unwrap())
    }

    /// A term check classes each zone as its string zone map holds the
    /// term: all where the zone's bounds are the term alone, none where
    /// they leave it out, mixed between.
    #[test]
    fn term_checks_class_as_their_zones_hold() {
        let zones = strings(&[&["b"], &["a", "c"], &["c"]]);
        let set = ZoneSet::new(vec![ZoneCheck::term(2, b"b", zones)], 0).unwrap();
        assert_eq!(
            (0..3).map(|zone| set.class(zone)).collect::<Vec<_>>(),
            [
                ZoneClass::All,
                ZoneClass::Mixed { unsettled: 1 << 2 },
                ZoneClass::None
            ]
        );
        assert_eq!((set.zone_len(), set.zones()), (Z, 3));
        assert_eq!(set.zone_rows(2), 2 * Z..3 * Z);
    }

    /// A code check and a term check of one geometry class zones together:
    /// none where either says none, all only where both say all.
    #[test]
    fn code_and_term_checks_class_together() {
        let code = check(0, 5, &[(5, 5), (5, 5), (1, 9), (6, 9)]);
        let term = ZoneCheck::term(1, b"b", strings(&[&["b"], &["a", "c"], &["b"], &["b"]]));
        let set = ZoneSet::new(vec![code, term], 0).unwrap();
        assert_eq!(
            (0..4).map(|zone| set.class(zone)).collect::<Vec<_>>(),
            [
                ZoneClass::All,
                ZoneClass::Mixed { unsettled: 1 << 1 },
                ZoneClass::Mixed { unsettled: 1 },
                ZoneClass::None
            ]
        );
        assert_eq!(set.bits(), 0b11);
        let part = ZonePart {
            zone: 1,
            rows: Z..2 * Z,
        };
        assert_eq!(set.recorded_in(1, &part), None, "a term records nothing");
    }

    /// By the bounds alone a term check rules out the zones whose bounds
    /// leave the term out and takes none whole.
    #[test]
    fn bounds_only_term_checks_rule_out_alone() {
        let zones = strings(&[&["b"], &["a", "c"], &["c"]]);
        let set = ZoneSet::new(vec![ZoneCheck::term(0, b"b", zones)], 0)
            .unwrap()
            .bounds_only();
        let mixed = ZoneClass::Mixed { unsettled: 1 };
        assert_eq!(
            (0..3).map(|zone| set.class(zone)).collect::<Vec<_>>(),
            [mixed, mixed, ZoneClass::None]
        );
    }

    /// A code map and a string map of different zone counts make no set.
    #[test]
    fn maps_of_other_geometries_make_no_set() {
        let code = check(0, 5, &[(5, 5), (5, 5)]);
        let term = ZoneCheck::term(1, b"b", strings(&[&["b"], &["b"], &["b"]]));
        assert!(ZoneSet::new(vec![code, term], 0).is_none());
    }

    /// A check settles on its column's whole bounds by its map's rule: a
    /// code's exact bounds, a term's folded string bounds.
    #[test]
    fn checks_settle_on_their_whole_columns() {
        let code = |code| check(0, code, &[(5, 5), (5, 6)]).on_column_bounds();
        assert_eq!(
            (code(4), code(5), code(7)),
            (Some(false), None, Some(false))
        );
        let one = strings(&[&["b"], &["b"]]);
        let term = |value: &[u8]| ZoneCheck::term(0, value, Arc::clone(&one)).on_column_bounds();
        assert_eq!(
            (term(b"a"), term(b"b"), term(b"c")),
            (Some(false), Some(true), Some(false))
        );
    }

    /// A column's map checks the values of its kind: a code against a code
    /// map, a string against a string map; a value of the other kind makes
    /// no check.
    #[test]
    fn column_maps_check_values_of_their_kind() {
        use vortex_array::scalar::Scalar;

        let codes = ColumnMap::Codes(zones(&[(5, 5)], Z));
        let terms = ColumnMap::Terms(strings(&[&["b"]]));
        let all = |check: Option<ZoneCheck>| {
            let set = ZoneSet::new(vec![check.expect("a check")], 0).unwrap();
            set.class(0)
        };
        assert_eq!(all(codes.eq_check(0, &Scalar::from(5u64))), ZoneClass::All);
        assert_eq!(all(terms.eq_check(0, &Scalar::from("b"))), ZoneClass::All);
        assert!(codes.eq_check(0, &Scalar::from("b")).is_none());
        assert!(terms.eq_check(0, &Scalar::from(5u64)).is_none());
    }
}
