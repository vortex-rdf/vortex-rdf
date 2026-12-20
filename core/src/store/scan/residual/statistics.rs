//! What the statistics settle of a residual before its rows are compared
//! ([`ask_statistics`]): the equalities' columns' whole bounds, then the
//! zones the selection touches, classed against their zone maps
//! ([`Classes`]); and the gate below which a residual asks none
//! ([`asks_statistics`]).

use vortex_array::scalar::Scalar;

use super::{every_eq, span};
use crate::error::Result;
use crate::observe::observe;
use crate::store::MemoryBase;
use crate::store::view::selection::RowSelection;
use crate::zone_stats::quad_zones::QuadZones;
use crate::zone_stats::zone_map::ZONE_ROWS;
use crate::zone_stats::zone_set::{ZoneCheck, ZoneSet};

/// Whether a residual over a selection of `rows` rows asks the statistics
/// before it compares: past one zone's rows, as below them the compare
/// costs less than the statistics' answer. A file filter of a string
/// layout's terms takes the same gate.
pub(crate) fn asks_statistics(rows: usize) -> bool {
    rows > ZONE_ROWS
}

/// What the statistics settle of a residual before its rows are compared
/// ([`ask_statistics`]): the columns' whole bounds, then their zones.
pub(crate) enum Asked {
    /// No base row holds an equality's code: the columns' bounds.
    Nothing,
    /// Every equality holds on every base row: the columns' bounds.
    Everything,
    /// The equalities the columns' bounds leave, in order, and how the
    /// zones the selection touches are classed against them ([`Classes`]).
    Open {
        eqs: Vec<(&'static str, Scalar)>,
        classes: Classes,
    },
}

/// The statistics a residual over `selection` (of `memory`'s base) asks
/// once, each equality of `eqs` by its column's rule, the bounds' rule of
/// `x = code` on a code column ([`ZoneCodes::on_bounds`]) or Vortex's rule
/// of `x = v` on a string column ([`StringZones::holds`]): first against
/// its column's whole bounds, which its zone map keeps
/// ([`ZoneCheck::on_column_bounds`]), then the equalities left against
/// their columns' zones and `g`'s recorded graphs ([`Classes::Zoned`]);
/// where those decline, the pieces of a residual whose statistics are not
/// asked ([`unasked_classes`]). A column without a zone map has neither
/// level.
///
/// [`StringZones::holds`]: crate::zone_stats::strings::StringZones::holds
/// [`ZoneCodes::on_bounds`]: crate::zone_stats::codes::ZoneCodes::on_bounds
pub(crate) fn ask_statistics(
    memory: &MemoryBase,
    selection: &RowSelection,
    eqs: Vec<(&'static str, Scalar)>,
) -> Result<Asked> {
    let mut open = Vec::with_capacity(eqs.len());
    let mut zoned = Vec::new();
    for (field, value) in eqs {
        if let Some(check) = zone_check(&memory.zones, open.len(), field, &value) {
            match check.on_column_bounds() {
                Some(false) => return Ok(Asked::Nothing),
                Some(true) => continue,
                None => zoned.push(check),
            }
        }
        open.push((field, value));
    }
    if open.is_empty() {
        return Ok(Asked::Everything);
    }
    let classes = Classes::zoned(zoned, open.len(), selection, memory.base.len())
        .unwrap_or_else(|| unasked_classes(memory, &open));
    Ok(Asked::Open { eqs: open, classes })
}

/// The classes of a residual over `memory`'s base whose statistics are not
/// asked (zones off, or a selection of no more than a zone's rows): growing
/// pieces, whose compares skip the zones the bounds of `eqs`' columns rule
/// out where the base keeps their zone maps ([`ZoneSet::bounds_only`]).
pub(crate) fn unasked_classes(memory: &MemoryBase, eqs: &[(&'static str, Scalar)]) -> Classes {
    let checks: Vec<ZoneCheck> = eqs
        .iter()
        .enumerate()
        .filter_map(|(at, (field, value))| zone_check(&memory.zones, at, field, value))
        .collect();
    let unzoned = unzoned(eqs.len(), &checks);
    Classes::Pieces {
        bounds: ZoneSet::new(checks, unzoned).map(ZoneSet::bounds_only),
    }
}

/// The zone check of the equality `field = value`, the `bit`th of a
/// residual's, against the zone map `zones` keeps of its column, a code
/// column's or a string column's ([`QuadZones::eq_check`]): `None` for a
/// column without one, a value of the other kind, or a bit past a
/// [`ZoneClass`]'s 32.
///
/// [`ZoneClass`]: crate::zone_stats::zone_set::ZoneClass
fn zone_check(zones: &QuadZones, bit: usize, field: &str, value: &Scalar) -> Option<ZoneCheck> {
    let bit = u32::try_from(bit).ok().filter(|&bit| bit < u32::BITS)?;
    zones.eq_check(bit, field, value)
}

/// The bits of the `eqs` equalities no check of `checks` speaks for.
fn unzoned(eqs: usize, checks: &[ZoneCheck]) -> u32 {
    checks
        .iter()
        .fold(every_eq(eqs), |bits, check| bits & !(1 << check.bit))
}

/// How a residual's selection is walked ([`ask_statistics`],
/// [`unasked_classes`]).
#[derive(Clone)]
pub(crate) enum Classes {
    /// Zone by zone: each equality whose column has a zone map is a check,
    /// named by its place among the residual's equalities, the rest
    /// unzoned, so a zone's class ([`ZoneClass`]) is how its selected rows
    /// are read: skipped ("none", a column's zone cannot hold its code),
    /// taken uncompared ("all", every column's zone holds only its code),
    /// or compared on the equalities it leaves unsettled.
    ///
    /// [`ZoneClass`]: crate::zone_stats::zone_set::ZoneClass
    Zoned(ZoneSet),
    /// In growing pieces of the selection ([`growing_pieces`]), each
    /// compared on every equality, none counted unread: zones off, or no
    /// equality's column with a zone map. Where `bounds` holds the
    /// equalities' checks by their bounds alone, a piece past a zone's rows
    /// skips the zones they rule out, or a keep's checks veto
    /// ([`Classes::vetoed_by`]).
    ///
    /// [`growing_pieces`]: crate::store::scan::pieces::growing_pieces
    Pieces { bounds: Option<ZoneSet> },
}

impl Classes {
    /// These classes with the zones `vetoes` rule out skipped as well
    /// ([`ZoneSet::vetoed_by`]): zone by zone, or by the bounds a piece past
    /// a zone's rows reads; pieces whose equalities' columns have no zone
    /// map read no veto.
    pub(crate) fn vetoed_by(&self, vetoes: &[ZoneSet]) -> Self {
        let vetoed = |set: &ZoneSet| set.clone().vetoed_by(vetoes.iter().cloned());
        match self {
            Classes::Zoned(set) => Classes::Zoned(vetoed(set)),
            Classes::Pieces { bounds } => Classes::Pieces {
                bounds: bounds.as_ref().map(vetoed),
            },
        }
    }

    /// The checks `zoned` of a residual's `eqs` equalities, over the zones
    /// `selection` (of a base of `base_len` rows) touches. `None` without a
    /// zoned equality, for zone maps of different geometries, for a
    /// selection of no row, or past 32 equalities.
    fn zoned(
        zoned: Vec<ZoneCheck>,
        eqs: usize,
        selection: &RowSelection,
        base_len: usize,
    ) -> Option<Self> {
        let _span = span(&selection.as_rows(base_len))?;
        if eqs > u32::BITS as usize {
            return None;
        }
        let unzoned = unzoned(eqs, &zoned);
        let set = ZoneSet::new(zoned, unzoned)?;
        observe!(ZonesClassed(
            _span.end.div_ceil(set.zone_len()).min(set.zones()) - _span.start / set.zone_len()
        ));
        Some(Self::Zoned(set))
    }
}
