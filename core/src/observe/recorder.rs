//! A test's recorder of the events its thread reaches ([`Recorder`]):
//! while one lives, [`recording`] says an event is kept and [`note`] keeps
//! it in the thread's log, which the recorder reads from where it started.

use std::cell::RefCell;
use std::collections::BTreeSet;

use super::Event;
use crate::store::query::planner::Pick;

/// Whether a [`Recorder`] lives on this thread, so an event is kept.
pub(crate) fn recording() -> bool {
    LOG.with_borrow(|log| log.recorders > 0)
}

/// Records `event` on this thread; what [`observe!`] calls while
/// [`recording`].
///
/// [`observe!`]: super::observe!
pub(crate) fn note(event: Event) {
    LOG.with_borrow_mut(|log| log.events.push(event));
}

thread_local! {
    static LOG: RefCell<Log> = const {
        RefCell::new(Log {
            recorders: 0,
            events: Vec::new(),
        })
    };
}

/// This thread's events, kept while a recorder lives.
struct Log {
    recorders: usize,
    events: Vec<Event>,
}

/// While alive, this thread's events are recorded; the recorder reads the
/// ones since it started, or since its last [`take`](Self::take).
pub(crate) struct Recorder {
    from: usize,
}

impl Recorder {
    /// Records this thread's events from now on. Panics on a multi-thread
    /// runtime, whose workers record nothing here.
    pub(crate) fn start() -> Self {
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            assert_eq!(
                runtime.runtime_flavor(),
                tokio::runtime::RuntimeFlavor::CurrentThread,
                "probes record on the test's thread: run the test on a current-thread runtime"
            );
        }
        LOG.with_borrow_mut(|log| {
            log.recorders += 1;
            Self {
                from: log.events.len(),
            }
        })
    }

    /// The events since this recorder started or last took.
    pub(crate) fn events(&self) -> Vec<Event> {
        LOG.with_borrow(|log| log.events[self.from..].to_vec())
    }

    /// The events since this recorder started or last took, after which it
    /// reads only later ones.
    pub(crate) fn take(&mut self) -> Vec<Event> {
        let events = self.events();
        self.from += events.len();
        events
    }

    /// How many of [`events`](Self::events) `event` is.
    pub(crate) fn count(&self, event: &Event) -> usize {
        self.count_where(|e| e == event)
    }

    /// How many of [`events`](Self::events) `matches`.
    pub(crate) fn count_where(&self, matches: impl Fn(&Event) -> bool) -> usize {
        LOG.with_borrow(|log| {
            log.events[self.from..]
                .iter()
                .filter(|e| matches(e))
                .count()
        })
    }

    /// What `pick` reads off each of [`events`](Self::events) it picks, in
    /// order.
    pub(crate) fn picked<T>(&self, pick: impl Fn(&Event) -> Option<T>) -> Vec<T> {
        LOG.with_borrow(|log| log.events[self.from..].iter().filter_map(pick).collect())
    }

    /// The questions the planner answered among [`events`](Self::events),
    /// each kind with each pick it got, once.
    pub(crate) fn planned(&self) -> BTreeSet<(&'static str, Pick)> {
        let planned = self.picked(|event| match event {
            Event::Planned { question, pick } => Some((question.kind(), *pick)),
            _ => None,
        });
        planned.into_iter().collect()
    }

    /// What `pick` reads off each of [`events`](Self::events) it picks,
    /// summed: the rows a kind of event recorded, in the pick's own type.
    pub(crate) fn rows<T: std::iter::Sum>(&self, pick: impl Fn(&Event) -> Option<T>) -> T {
        LOG.with_borrow(|log| log.events[self.from..].iter().filter_map(pick).sum())
    }

    /// How many of the events since the last take `event` is, after which
    /// the recorder reads only later ones.
    pub(crate) fn take_count(&mut self, event: &Event) -> usize {
        self.take().iter().filter(|e| *e == event).count()
    }

    /// What `pick` reads off each event since the last take it picks, in
    /// order, after which the recorder reads only later ones.
    pub(crate) fn take_picked<T>(&mut self, pick: impl Fn(&Event) -> Option<T>) -> Vec<T> {
        self.take().iter().filter_map(pick).collect()
    }
}

impl Drop for Recorder {
    fn drop(&mut self) {
        LOG.with_borrow_mut(|log| {
            log.recorders -= 1;
            if log.recorders == 0 {
                log.events.clear();
            }
        });
    }
}
