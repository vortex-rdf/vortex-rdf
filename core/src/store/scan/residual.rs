//! The residual compare over an in-memory table ([`ResidualCompare`]): the
//! equalities of a pattern no prefix search or index answered, over a
//! selection of a table's rows, the base's or an index component's. The
//! statistics settle what they can first ([`ask_statistics`]): the columns'
//! whole bounds, then the zones the selection touches, classed against their
//! zone maps ([`Classes`]). One walk then counts the matches
//! ([`count`](ResidualCompare::count)), takes a window of them
//! ([`window`](ResidualCompare::window)) or finds every one
//! ([`rows`](ResidualCompare::rows)):
//! - by zones where the zones are classed: "none" zones skipped, "all"
//!   zones taken and mixed ones compared, a count's mixed zones counted
//!   unread from a record or the column's encoding where they can be, as
//!   are the zones a window skips; a window or a walk reads the zones in
//!   runs that grow in the rows they read ([`growing_runs`]);
//! - in growing pieces where they are not (zones off, or no zone map), each
//!   piece compared, skipping the zones whose bounds rule a value out.
//!
//! A compare is the typed fast path or the mask scan over the base, and the
//! graph column's encoding over a component (a string graph column compared
//! as the base's). Nothing here holds store state:
//! the match narrows a selection with these, and a residual left pending
//! ([`PendingResidual`](crate::store::view::pending::PendingResidual)) and an
//! index run's graph check
//! ([`GraphCheck`](crate::store::indexes::graph_check::GraphCheck)) walk only
//! as far as they need.

use std::convert::Infallible;
use std::ops::Range;
use std::sync::Arc;

use vortex_array::arrays::constant::ConstantArray;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{PrimitiveArray, StructArray};
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::builtin::operators::{BooleanOperator, CompareMode, CompareOperator};
use vortex_array::{ArrayRef, IntoArray, VortexSessionExecute};
use vortex_buffer::Buffer;
use web_time::Instant;

use crate::debug;
use crate::error::Result;
use crate::observe::observe;
use crate::session::VORTEX_SESSION;
use crate::store::MemoryBase;
use crate::store::array::{bool_array_to_mask, into_struct_array, unsigned_value};
use crate::store::probes::StructProbes;
use crate::store::read::window_cursor::WindowCursor;
use crate::store::scan::pieces::{FIRST_PIECE_ROWS, growing_pieces, growing_runs};
use crate::store::scan::typed_eq::typed_residual_ids_reading;
use crate::store::schema::RowId;
use crate::store::view::selection::{RowSelection, SelectedRows};
use crate::zone_stats::quad_zones::QuadZones;
use crate::zone_stats::zone_map::ZONE_ROWS;
use crate::zone_stats::zone_set::{ZoneCheck, ZoneClass, ZonePart, ZoneSet};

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
    Zoned(ZoneSet),
    /// In growing pieces of the selection ([`growing_pieces`]), each
    /// compared on every equality, none counted unread: zones off, or no
    /// equality's column with a zone map. Where `bounds` holds the
    /// equalities' checks by their bounds alone, a piece past a zone's rows
    /// skips the zones they rule out, or a keep's checks veto
    /// ([`Classes::vetoed_by`]).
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

/// The table a residual compares: its rows, a struct of columns (the
/// base's, or an index component's), and the encoded-search probes over
/// them, resolved for those rows ([`StructProbes`]).
#[derive(Clone, Copy)]
pub(crate) struct ResidualTable<'a> {
    pub(crate) rows: &'a ArrayRef,
    pub(crate) probes: &'a StructProbes,
    /// Whether the rows are an index component's: compared on their one
    /// column's encoding ([`component_compared`]) and observed apart from
    /// the base's.
    pub(crate) component: bool,
}

impl<'a> ResidualTable<'a> {
    /// `memory`'s base.
    pub(crate) fn base(memory: &'a MemoryBase) -> Self {
        Self {
            rows: &memory.base,
            probes: &memory.probes,
            component: false,
        }
    }
}

/// A residual compare: the rows of `selection` (of `table`'s) where every
/// equality of `eqs` holds, walked as `classes` say.
pub(crate) struct ResidualCompare<'a> {
    pub(crate) table: ResidualTable<'a>,
    pub(crate) selection: &'a RowSelection,
    pub(crate) eqs: &'a [(&'static str, Scalar)],
    pub(crate) classes: &'a Classes,
    /// The match's timer, for its debug steps.
    pub(crate) t: Option<Instant>,
}

/// A part of a residual's selection read as one, by a walk that may stop
/// short ([`ResidualCompare::parts`], [`ResidualCompare::reads`]).
enum Part<'a> {
    /// A zone's selected rows, with the zone's class against `set`.
    Zone {
        set: &'a ZoneSet,
        zone: ZonePart,
        selected: RowSelection,
        class: ZoneClass,
    },
    /// The selected rows of a run of zones, read by their classes against
    /// `set` ([`ResidualCompare::rows_by`]).
    Zones {
        set: &'a ZoneSet,
        selected: RowSelection,
    },
    /// A piece's selected rows, compared on every equality
    /// ([`ResidualCompare::pieces_compared`]).
    Piece {
        bounds: &'a Option<ZoneSet>,
        selected: RowSelection,
    },
}

/// One step of a walk over a residual's whole selection
/// ([`ResidualCompare::steps`]): the selected rows of adjacent zones read
/// as one. `C` is how a mixed zone is counted unread: [`Unread`] in a
/// count, never in a walk for the rows ([`Infallible`]).
enum Step<C> {
    /// No row matches: skipped.
    Skip,
    /// Every row matches: taken uncompared.
    Take,
    /// A mixed zone's matches counted unread.
    Unread(C),
    /// Compared on the equalities `bits` names.
    Compare(u32),
}

impl<C> Step<C> {
    /// Whether this step and `next`, of the zone after it, are one step:
    /// both skip, both take, or both compare on the same equalities.
    fn joins(&self, next: &Self) -> bool {
        match (self, next) {
            (Step::Skip, Step::Skip) | (Step::Take, Step::Take) => true,
            (Step::Compare(bits), Step::Compare(other)) => bits == other,
            _ => false,
        }
    }
}

impl ResidualCompare<'_> {
    /// The table's rows.
    fn len(&self) -> usize {
        self.table.rows.len()
    }

    /// The selection's rows, as a run or ascending ids.
    fn selected_rows(&self) -> SelectedRows<'_> {
        self.selection.as_rows(self.len())
    }

    /// How many rows the selection holds: the residual's work, which picks
    /// whether a compare decodes its columns ([`typed_residual_ids_reading`]).
    fn work(&self) -> usize {
        self.selection.len(self.len())
    }

    /// The parts of the selection's `span` a count takes, in table order:
    /// its zones' rows with their classes, or growing pieces of it, a zone's
    /// rows first and four times as many each after, or every row when no
    /// more than `want` are selected, as no count or window of `want` rows
    /// could stop short of them.
    fn parts(&self, span: Range<u64>, want: usize) -> Box<dyn Iterator<Item = Part<'_>> + '_> {
        let rows = self.selected_rows();
        let len = self.len();
        match self.classes {
            Classes::Zoned(set) => Box::new(set.parts(span).filter_map(move |zone| {
                let selected = part_of(&rows, zone.rows.clone());
                (!selected.is_empty(len)).then(|| Part::Zone {
                    set,
                    class: set.class(zone.zone),
                    zone,
                    selected,
                })
            })),
            Classes::Pieces { bounds } => {
                let total = self.work();
                let first = if total <= want {
                    total
                } else {
                    FIRST_PIECE_ROWS
                };
                Box::new(
                    growing_pieces(std::iter::once(0..total as u64), first as u64).map(
                        move |(_, piece)| Part::Piece {
                            bounds,
                            selected: rows_at(&rows, piece.start as usize..piece.end as usize),
                        },
                    ),
                )
            }
        }
    }

    /// The parts a read of the selection's `span` takes, in table order,
    /// each read whole: its zones in runs, each reading a zone's rows first
    /// and four times as many each after ([`growing_runs`]), where a zone no
    /// row of which can match reads none and starts or ends no run; or the
    /// pieces a count takes ([`parts`](Self::parts)), cut from the
    /// selection's first row.
    fn reads(&self, span: Range<u64>, want: usize) -> Box<dyn Iterator<Item = Part<'_>> + '_> {
        let Classes::Zoned(set) = self.classes else {
            return self.parts(span, want);
        };
        let (rows, len) = (self.selected_rows(), self.len());
        let zones = set.parts(span).map(move |zone| {
            let read = match set.class(zone.zone) {
                ZoneClass::None => 0,
                _ => part_of(&rows, zone.rows.clone()).len(len) as u64,
            };
            (zone.rows, read)
        });
        let rows = self.selected_rows();
        Box::new(
            growing_runs(zones, FIRST_PIECE_ROWS as u64).map(move |run| Part::Zones {
                set,
                selected: part_of(&rows, run),
            }),
        )
    }

    /// The walk over the selected rows `rows` within `span`, zone by zone
    /// of `set`, in table order: a zone with no selected row is skipped, and
    /// any other is a step by its class ([`Step`]), a mixed zone's chosen by
    /// `mixed` from the zone, its selected rows and its unsettled bits.
    /// Adjacent zones of one step are joined, across zones with no selected
    /// row, so a run of zones compared on the same equalities is compared
    /// once.
    fn steps<C>(
        &self,
        set: &ZoneSet,
        rows: &SelectedRows<'_>,
        span: Range<u64>,
        mut mixed: impl FnMut(&ZonePart, &RowSelection, u32) -> Step<C>,
    ) -> Vec<(Range<u64>, Step<C>)> {
        let len = self.len();
        let mut steps: Vec<(Range<u64>, Step<C>)> = Vec::new();
        for zone in set.parts(span) {
            let selected = part_of(rows, zone.rows.clone());
            if selected.is_empty(len) {
                if let Some((run, _)) = steps.last_mut() {
                    run.end = zone.rows.end;
                }
                continue;
            }
            let step = match set.class(zone.zone) {
                ZoneClass::None => Step::Skip,
                ZoneClass::All => Step::Take,
                ZoneClass::Mixed { unsettled } => mixed(&zone, &selected, unsettled),
            };
            match steps.last_mut() {
                Some((run, last)) if run.end == zone.rows.start && last.joins(&step) => {
                    run.end = zone.rows.end;
                }
                _ => steps.push((zone.rows, step)),
            }
        }
        steps
    }

    /// How many rows match, stopping once `cap` are counted (`None`:
    /// every one, [`full_count`](Self::full_count)): the count, or at least
    /// `cap` and never more than the count. A capped count goes part by
    /// part, each counted unread where it can be ([`unread`](Self::unread))
    /// and compared otherwise, as it may stop at its first.
    pub(crate) fn count(&self, cap: Option<usize>) -> Result<usize> {
        let Some(cap) = cap else {
            return Ok(self.full_count()?.0);
        };
        let Some(span) = span(&self.selected_rows()) else {
            return Ok(0);
        };
        let mut count = 0;
        for part in self.parts(span, cap) {
            if count >= cap {
                break;
            }
            count += match self.unread(&part) {
                Some(matches) => matches,
                None => self.matched(&part)?.len(self.len()),
            };
        }
        Ok(count)
    }

    /// How many rows match, beside every match where the count compared the
    /// whole selection once to find them, for a caller that keeps them: in
    /// pieces always; by zones, which plan every zone first
    /// ([`zone_count`](Self::zone_count)), where their compares would hold
    /// enough of it ([`compares_whole`](Self::compares_whole)). The matches
    /// are [`rows`](Self::rows)'.
    pub(crate) fn full_count(&self) -> Result<(usize, Option<RowSelection>)> {
        let Some(span) = span(&self.selected_rows()) else {
            return Ok((0, None));
        };
        match self.classes {
            Classes::Zoned(set) => self.zone_count(set, span),
            Classes::Pieces { .. } => {
                let matches = self.rows()?;
                Ok((matches.len(self.len()), Some(matches)))
            }
        }
    }

    /// [`full_count`](Self::full_count) by zones: the walk's steps
    /// ([`steps`](Self::steps)), a mixed zone counted unread where it can be
    /// ([`unread_plan`](Self::unread_plan)), summed; or the whole selection
    /// compared once instead ([`compares_whole`](Self::compares_whole)),
    /// its matches handed back. Where this compares whole, so does
    /// [`rows_by`](Self::rows_by), its steps comparing every mixed zone.
    fn zone_count(&self, set: &ZoneSet, span: Range<u64>) -> Result<(usize, Option<RowSelection>)> {
        let rows = self.selected_rows();
        let steps = self.steps(set, &rows, span, |zone, selected, bits| {
            match self.unread_plan(set, zone, selected, bits) {
                Some(plan) => Step::Unread(plan),
                None => Step::Compare(bits),
            }
        });
        if self.compares_whole(&rows, &steps, self.work()) {
            let every = every_eq(self.eqs.len());
            let matches = self.compare(self.selection.clone(), every)?;
            return Ok((matches.len(self.len()), Some(matches)));
        }
        let mut count = 0;
        for (run, step) in steps {
            count += match step {
                Step::Skip => 0,
                Step::Take => {
                    let part = part_of(&rows, run);
                    self.observe_taken(&part);
                    part.len(self.len())
                }
                Step::Unread(plan) => unread_count(plan),
                Step::Compare(bits) => self.compare(part_of(&rows, run), bits)?.len(self.len()),
            };
        }
        Ok((count, None))
    }

    /// The matches `offset..offset + limit`, in table order: the zones
    /// whose matches all lie before the window skipped by their counts
    /// ([`skipped`](Self::skipped)), then the matches read from the zone
    /// holding its first on, a part at a time ([`reads`](Self::reads)),
    /// until the window is full. A part read is counted by its compare
    /// alone, which finds its matches, or none, for about a count's cost. A
    /// window of no rows reads nothing.
    pub(crate) fn window(&self, offset: usize, limit: usize) -> Result<Buffer<RowId>> {
        let Some(span) = span(&self.selected_rows()) else {
            return Ok(Buffer::empty());
        };
        let want = offset.saturating_add(limit);
        let mut cursor = WindowCursor::new(offset, Some(limit));
        let from = self.skipped(span.clone(), want, &mut cursor);
        for part in self.reads(from..span.end, want) {
            if cursor.is_full() {
                break;
            }
            cursor.take(&selected_ids(&self.matched(&part)?, self.len()));
        }
        Ok(Buffer::from(cursor.into_rows()))
    }

    /// The first row of `span` a window walking through `cursor` reads:
    /// past the zones whose matches all lie before the window's first, each
    /// counted unread ([`unread`](Self::unread)) only while matches are
    /// left to skip, so a window from the first match counts none. The
    /// span's first row where no zone is skipped, as with pieces, which no
    /// count settles.
    fn skipped(&self, span: Range<u64>, want: usize, cursor: &mut WindowCursor<RowId>) -> u64 {
        let mut from = span.start;
        for part in self.parts(span, want) {
            let Part::Zone { zone, .. } = &part else {
                break;
            };
            if cursor.is_full() || !cursor.skipping() {
                break;
            }
            match self.unread(&part) {
                Some(matches) if cursor.skips(matches) => from = zone.rows.end,
                _ => break,
            }
        }
        from
    }

    /// The matches part by part, in table order, each handed to `take`
    /// until it answers `false`: the parts a read of `want` rows takes
    /// ([`reads`](Self::reads)), each read whole. A part with no match is
    /// handed on all the same, for `take` to decide.
    pub(crate) fn walk(
        &self,
        want: usize,
        mut take: impl FnMut(RowSelection) -> Result<bool>,
    ) -> Result<()> {
        let Some(span) = span(&self.selected_rows()) else {
            return Ok(());
        };
        for part in self.reads(span, want) {
            if !take(self.matched(&part)?)? {
                break;
            }
        }
        Ok(())
    }

    /// Every match, in table order: zone by zone
    /// ([`rows_by`](Self::rows_by)), or in pieces the whole selection
    /// compared once, skipping the zones its bounds rule out where it may.
    pub(crate) fn rows(&self) -> Result<RowSelection> {
        match self.classes {
            Classes::Zoned(set) => self.rows_by(set, self.selection.clone()),
            Classes::Pieces { bounds } => self.pieces_compared(bounds, self.selection.clone()),
        }
    }

    /// A part's matches counted unread, where a zone's can be: none in a
    /// "none" zone, the rows of an "all" zone, a mixed zone's from its
    /// record or its column's encoding ([`unread_plan`](Self::unread_plan)).
    /// `None` for a zone that must be compared, and for every run of zones
    /// and piece.
    fn unread(&self, part: &Part<'_>) -> Option<usize> {
        let Part::Zone {
            set,
            zone,
            selected,
            class,
        } = part
        else {
            return None;
        };
        match *class {
            ZoneClass::None => Some(0),
            ZoneClass::All => {
                self.observe_taken(selected);
                Some(selected.len(self.len()))
            }
            ZoneClass::Mixed { unsettled } => self
                .unread_plan(set, zone, selected, unsettled)
                .map(unread_count),
        }
    }

    /// How a mixed zone's selected rows `part` are counted unread, where its
    /// one equality left to compare (`bits`) allows: the zone's recorded
    /// count of the code when the selection holds the whole zone
    /// ([`ZoneSet::recorded_in`]), else the column's encoding counted over
    /// the selected rows when they are contiguous (`count_eq`). `None` when
    /// neither applies.
    fn unread_plan(
        &self,
        set: &ZoneSet,
        zone: &ZonePart,
        part: &RowSelection,
        bits: u32,
    ) -> Option<Unread> {
        let len = self.len();
        if bits.count_ones() != 1 {
            return None;
        }
        let eq = bits.trailing_zeros();
        let (field, value) = &self.eqs[eq as usize];
        let code = unsigned_value(value)?;
        let whole = set.zone_rows(zone.zone);
        let rows = whole.end - whole.start;
        if part.len(len) as u64 == rows
            && let Some(matches) = set.recorded_in(
                eq,
                &ZonePart {
                    zone: zone.zone,
                    rows: whole,
                },
            )
        {
            return Some(Unread::Recorded { rows, matches });
        }
        let SelectedRows::Run(run) = part.as_rows(len) else {
            return None;
        };
        let column = Arc::clone(
            self.table
                .probes
                .by_name(self.table.rows, field)
                .flatten()?,
        );
        Some(Unread::Encoded { column, code, run })
    }

    /// A part's matches, read: none, every row, or those the compare keeps.
    fn matched(&self, part: &Part<'_>) -> Result<RowSelection> {
        match part {
            Part::Zone {
                class: ZoneClass::None,
                ..
            } => Ok(RowSelection::empty()),
            Part::Zone {
                class: ZoneClass::All,
                selected,
                ..
            } => Ok(selected.clone()),
            Part::Zone {
                class: ZoneClass::Mixed { unsettled },
                selected,
                ..
            } => self.compare(selected.clone(), *unsettled),
            Part::Zones { set, selected } => self.rows_by(set, selected.clone()),
            Part::Piece { bounds, selected } => {
                observe!(ResidualPiece(selected.len(self.len())));
                self.pieces_compared(bounds, selected.clone())
            }
        }
    }

    /// The matches of `selection` (a piece, or the whole selection) on every
    /// equality: by the zones `bounds` leaves past a zone's rows, else
    /// compared whole.
    fn pieces_compared(
        &self,
        bounds: &Option<ZoneSet>,
        selection: RowSelection,
    ) -> Result<RowSelection> {
        match bounds {
            Some(set) if asks_statistics(selection.len(self.len())) => self.rows_by(set, selection),
            _ => self.compare(selection, every_eq(self.eqs.len())),
        }
    }

    /// The matches of `selection`, zone by zone by `set`'s classes: the
    /// walk's steps ([`steps`](Self::steps)), "none" zones skipped, "all"
    /// zones taken uncompared and the rest compared on the equalities they
    /// leave unsettled; or the whole selection compared once instead
    /// ([`compares_whole`](Self::compares_whole)).
    fn rows_by(&self, set: &ZoneSet, selection: RowSelection) -> Result<RowSelection> {
        let len = self.len();
        let rows = selection.as_rows(len);
        let Some(span) = span(&rows) else {
            return Ok(selection);
        };
        let steps = self.steps(set, &rows, span, |_, _, bits| {
            Step::<Infallible>::Compare(bits)
        });
        if steps.iter().all(|(_, step)| matches!(step, Step::Take)) {
            self.observe_taken(&selection);
            if !self.table.component {
                debug::step!(
                    self.t,
                    "[match_pattern] In-memory residual: every zone taken"
                );
            }
            return Ok(selection);
        }
        if self.compares_whole(&rows, &steps, selection.len(len)) {
            return self.compare(selection, every_eq(self.eqs.len()));
        }
        if !self.table.component && steps.iter().any(|(_, step)| matches!(step, Step::Skip)) {
            observe!(ZoneNarrowed);
            debug::step!(self.t, "[match_pattern] In-memory narrowed by zone classes");
        }
        let mut ids: Vec<RowId> = Vec::new();
        for (run, step) in steps {
            let part = part_of(&rows, run);
            match step {
                Step::Skip => {}
                Step::Take => {
                    self.observe_taken(&part);
                    extend_rows(&mut ids, &part, len);
                }
                Step::Unread(never) => match never {},
                Step::Compare(bits) => extend_rows(&mut ids, &self.compare(part, bits)?, len),
            }
        }
        Ok(RowSelection::from_ids(Buffer::from(ids)))
    }

    /// The rows of `selection` where the equalities `bits` names hold,
    /// compared: on a component's column encoding, else by the base's typed
    /// fast path or mask scan.
    fn compare(&self, selection: RowSelection, bits: u32) -> Result<RowSelection> {
        let eqs = picked(self.eqs, bits);
        if self.table.component {
            return component_compared(self.table, selection, &eqs);
        }
        compared(self.table, selection, &eqs, self.work(), self.t)
    }

    /// The test event of a part taken uncompared, of the base's rows.
    fn observe_taken(&self, _part: &RowSelection) {
        if !self.table.component {
            observe!(ResidualZoneTaken(_part.len(self.len()) as u64));
        }
    }

    /// Whether the compares among `steps`, over the `selected` rows of
    /// `rows`, are one compare of the whole selection instead, where they
    /// hold more than half of it: if they are several, as comparing every
    /// row once costs less than comparing such runs apart, or if the
    /// selection is every row of the base, as Vortex compares the whole base
    /// on its encodings but decodes the bit-packed chunks of a run, a slice
    /// of it, before comparing them. One run of a narrower selection, a
    /// slice either way, or of a component, compared on its encoding either
    /// way, is compared alone.
    fn compares_whole<C>(
        &self,
        rows: &SelectedRows<'_>,
        steps: &[(Range<u64>, Step<C>)],
        selected: usize,
    ) -> bool {
        let compares: Vec<usize> = steps
            .iter()
            .filter(|(_, step)| matches!(step, Step::Compare(_)))
            .map(|(run, _)| part_of(rows, run.clone()).len(self.len()))
            .collect();
        let whole_base = !self.table.component && selected == self.len();
        (compares.len() > 1 || whole_base)
            && compares.iter().sum::<usize>().saturating_mul(2) > selected
    }
}

/// How a mixed zone's matches are counted without reading them
/// ([`ResidualCompare::unread`]).
enum Unread {
    /// The zone's recorded count of the code, for a zone of `rows` rows.
    Recorded { rows: u64, matches: u64 },
    /// The column's encoding, through the table's probe of it, counted over
    /// the contiguous selected rows `run` for `code`.
    Encoded {
        column: Arc<vortex_rdf_encoded_search::OwnedSortedProbe>,
        code: u64,
        run: Range<usize>,
    },
}

/// The matches `plan` counts.
fn unread_count(plan: Unread) -> usize {
    match plan {
        Unread::Recorded { rows, matches } => {
            // The zone's rows feed the test event alone.
            let _ = rows;
            observe!(ZoneRecorded(rows));
            matches as usize
        }
        Unread::Encoded { column, code, run } => {
            observe!(ZoneCounted(run.len() as u64));
            column.probe().count_eq(run.start, run.len(), code)
        }
    }
}

/// The equalities of `eqs` whose bits `bits` sets, in order; an equality
/// past the 32 bits, which no zone settles, is always picked.
fn picked(eqs: &[(&'static str, Scalar)], bits: u32) -> Vec<(&'static str, Scalar)> {
    eqs.iter()
        .enumerate()
        .filter(|(i, _)| {
            1u32.checked_shl(*i as u32)
                .is_none_or(|bit| bits & bit != 0)
        })
        .map(|(_, eq)| eq.clone())
        .collect()
}

/// `selection`'s rows, in order.
fn selected_ids(selection: &RowSelection, base_len: usize) -> Vec<RowId> {
    let mut ids = Vec::with_capacity(selection.len(base_len));
    extend_rows(&mut ids, selection, base_len);
    ids
}

/// One bit for each of `eqs` equalities.
fn every_eq(eqs: usize) -> u32 {
    if eqs >= 32 { u32::MAX } else { (1 << eqs) - 1 }
}

/// The base rows from a selection's first to its last, `None` for a
/// selection of no row.
fn span(rows: &SelectedRows<'_>) -> Option<Range<u64>> {
    rows.span()
}

/// The selected rows within `run`, as a selection of their own.
fn part_of(rows: &SelectedRows<'_>, run: Range<u64>) -> RowSelection {
    match rows {
        SelectedRows::Run(_) => RowSelection::Range(run),
        SelectedRows::Ids(ids) => {
            let start = ids.partition_point(|&id| id < run.start);
            let end = ids.partition_point(|&id| id < run.end);
            RowSelection::Ids(ids.slice(start..end))
        }
    }
}

/// The selected rows at `positions`, their places in the selection's order,
/// as a selection of their own.
fn rows_at(rows: &SelectedRows<'_>, positions: Range<usize>) -> RowSelection {
    match rows {
        SelectedRows::Run(run) => RowSelection::Range(
            (run.start + positions.start) as u64..(run.start + positions.end) as u64,
        ),
        SelectedRows::Ids(ids) => RowSelection::Ids(ids.slice(positions)),
    }
}

/// Append `selection`'s rows to `ids`, in order.
pub(crate) fn extend_rows(ids: &mut Vec<RowId>, selection: &RowSelection, base_len: usize) {
    match selection.as_rows(base_len) {
        SelectedRows::Run(run) => ids.extend(run.start as RowId..run.end as RowId),
        SelectedRows::Ids(rows) => ids.extend_from_slice(rows),
    }
}

/// The rows of `selection` (of `table`'s base) where every equality of `eqs`
/// holds, compared: the typed fast path, else the mask scan. `selection` is
/// part of a residual reading `work` rows in all, which decides whether the
/// compare decodes its columns ([`typed_residual_ids_reading`]).
fn compared(
    table: ResidualTable<'_>,
    selection: RowSelection,
    eqs: &[(&'static str, Scalar)],
    work: usize,
    t: Option<Instant>,
) -> Result<RowSelection> {
    observe!(ResidualCompared(selection.len(table.rows.len()) as u64));
    compared_unobserved(table, selection, eqs, work, t)
}

/// [`compared`], observed by its caller: a component's run checked on its
/// string graph column ([`component_compared`]) is observed as a
/// component's check, not as the base's compare.
fn compared_unobserved(
    table: ResidualTable<'_>,
    selection: RowSelection,
    eqs: &[(&'static str, Scalar)],
    work: usize,
    t: Option<Instant>,
) -> Result<RowSelection> {
    let len = table.rows.len();
    let struct_arr = into_struct_array(table.rows.clone())?;
    // Typed fast path: residual equalities over canonical code columns
    // (Dictionary layout) become slice loops yielding exact base ids,
    // with no slice/compare/mask pipeline, and a probe-bound column reads
    // through the store's own probe. Only the selection's rows are
    // tested, so the ids are already the intersection.
    Ok(
        match typed_residual_ids_reading(
            &struct_arr,
            &selection,
            len,
            eqs,
            Some((table.rows, table.probes)),
            work,
        ) {
            Some(ids) => {
                debug::step!(
                    t,
                    "[match_pattern] In-memory narrowed by typed residual scan"
                );
                RowSelection::Ids(ids)
            }
            None => {
                let mask = mask_for(&selection.apply(table.rows)?, eqs)?;
                let narrowed = selection.refine(&bool_array_to_mask(mask)?);
                debug::step!(t, "[match_pattern] In-memory narrowed by mask scan");
                narrowed
            }
        },
    )
}

/// The rows of `selection` (of an index component's `table`) holding the one
/// equality of `eqs`, ascending: found on its column's encoding through the
/// component's probe (`eq_offsets`, a dictionary's codes against the code),
/// or decoded and compared, a string graph column's compared as the base's
/// are. A run bound to a graph checks its rows this way, contiguous inside
/// the component; any other shape takes the base's compare.
fn component_compared(
    table: ResidualTable<'_>,
    selection: RowSelection,
    eqs: &[(&'static str, Scalar)],
) -> Result<RowSelection> {
    let len = table.rows.len();
    let (SelectedRows::Run(run), [(field, value)]) = (selection.as_rows(len), eqs) else {
        return compared(table, selection, eqs, len, None);
    };
    observe!(ComponentChecked(run.len() as u64));
    let Some(code) = unsigned_value(value) else {
        // A string graph column: the run's graphs compared, read in the
        // component as a code column's are.
        return compared_unobserved(table, selection, eqs, len, None);
    };
    let mut offsets = Vec::new();
    match table.probes.by_name(table.rows, field).flatten() {
        Some(probe) => probe
            .probe()
            .eq_offsets(run.start, run.len(), code, &mut offsets),
        None => {
            let mut ctx = VORTEX_SESSION.create_execution_ctx();
            let values = into_struct_array(table.rows.clone())?
                .unmasked_field_by_name(field)?
                .slice(run.clone())?
                .execute::<PrimitiveArray>(&mut ctx)?;
            offsets.extend(
                values
                    .as_slice::<u64>()
                    .iter()
                    .enumerate()
                    .filter(|&(_, &value)| value == code)
                    .map(|(at, _)| at),
            );
        }
    }
    Ok(RowSelection::from_ids(
        offsets
            .into_iter()
            .map(|at| (run.start + at) as RowId)
            .collect(),
    ))
}

/// A boolean mask, one bit per row of `array` in its own order, of the
/// rows that satisfy `eqs`: the per-column equalities a pattern compiled
/// to under the layout of `array`'s rows. The mask is positional, so a
/// caller holding a view maps it back to base row ids
/// with [`RowSelection::refine`]. The fallback of the typed comparison
/// paths: callers pass in the constraints they compiled to try those.
pub(crate) fn mask_for(array: &ArrayRef, eqs: &[(&'static str, Scalar)]) -> Result<ArrayRef> {
    let mut ctx = VORTEX_SESSION.create_execution_ctx();
    let struct_arr = array.clone().execute::<StructArray>(&mut ctx)?;

    // One equality comparison per constrained column, ANDed.
    let mut mask: Option<ArrayRef> = None;
    for (field, value) in eqs {
        let col = struct_arr.unmasked_field_by_name(field)?;
        // Cast to the column's dtype, so a numeric column such as
        // `o_kind` compares against a scalar of its type and nullability.
        let scalar = value.cast(col.dtype())?;
        let rhs = ConstantArray::new(scalar, col.len()).into_array();
        let m = col.compare(rhs, CompareOperator::Eq, CompareMode::TOTAL_ORDER)?;
        mask = Some(match mask.take() {
            Some(prev) => prev.boolean(m, BooleanOperator::And)?,
            None => m,
        });
    }
    Ok(match mask {
        Some(mask) => mask,
        // An unconstrained pattern matches every row. Both callers gate on
        // a non-empty constraint set, so the fold always starts.
        None => ConstantArray::new(Scalar::from(true), struct_arr.len()).into_array(),
    })
}
