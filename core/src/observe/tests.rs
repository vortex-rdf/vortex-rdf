use super::*;

/// `rows` sums what its pick reads off the events since the recorder
/// started, in the pick's own type.
#[test]
fn rows_sums_what_pick_reads() {
    let _earlier = Recorder::start();
    note(Event::CheckRead(100));
    let rec = Recorder::start();
    for event in [
        Event::CheckRead(3),
        Event::ZoneCounted(5),
        Event::CheckRead(4),
        Event::RidsDecoded(2),
    ] {
        note(event);
    }
    let checked: u64 = rec.rows(|e| match e {
        Event::CheckRead(rows) => Some(*rows),
        _ => None,
    });
    assert_eq!(checked, 7, "only the events since start");
    let read: u64 = rec.rows(|e| match e {
        Event::CheckRead(rows) | Event::ZoneCounted(rows) => Some(*rows),
        _ => None,
    });
    assert_eq!(read, 12);
    let decoded: usize = rec.rows(|e| match e {
        Event::RidsDecoded(rows) => Some(*rows),
        _ => None,
    });
    assert_eq!(decoded, 2);
}
