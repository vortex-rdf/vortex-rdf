use super::*;
use crate::bitpacked::{PackedNode, unpacked_by};
use crate::words::Words;

/// `chunks` FastLanes chunks of values `i % 100`, packed at 7 bits into
/// `u32` words: 224 words a chunk.
fn packed_values(chunks: usize) -> Vec<u32> {
    use fastlanes::BitPacking;
    let values: Vec<u32> = (0..(chunks * FL_CHUNK) as u32).map(|i| i % 100).collect();
    let mut words = vec![0u32; chunks * 224];
    for (chunk, out) in values
        .as_chunks::<1_024>()
        .0
        .iter()
        .zip(words.as_chunks_mut::<224>().0)
    {
        u32::pack::<7, 224>(chunk, out);
    }
    words
}

/// A read whose codes spread over too many values to decode their range
/// into one buffer (more than [`DICT_TABLE_ROWS`] per row) reads the
/// dictionary's values a FastLanes chunk at a time: each chunk its codes
/// touch once, as a whole where many codes land in it and only at its
/// codes where few do, whatever order the codes come in, for a range of
/// rows and for rows at positions alike.
#[test]
fn wide_reads_take_each_touched_chunk_of_values_once() {
    const CHUNKS: usize = 40;
    let words = packed_values(CHUNKS);
    let values = || {
        Node::BitPacked(
            PackedNode::new(Words::U32(&words), 7, 0, CHUNKS * FL_CHUNK, None)
                .expect("a packed node"),
        )
    };
    // The chunks the codes touch, each with its number of codes: three
    // with many, two with few.
    let touched = [(1, 300), (5, 3), (9, 200), (20, 1), (39, 150)];
    let ascending: Vec<u16> = touched
        .iter()
        .flat_map(|&(chunk, hits)| {
            (0..hits).map(move |k| u16::try_from(chunk * FL_CHUNK + k * FL_CHUNK / hits).unwrap())
        })
        .collect();
    let mut scattered = ascending.clone();
    scattered.sort_by_key(|&code| {
        u64::from(code)
            .wrapping_mul(0x9E37_79B9_7F4A_7C15)
            .rotate_left(29)
    });
    let rows = ascending.len();
    let span = usize::from(ascending[rows - 1] - ascending[0]) + 1;
    assert!(
        span > DICT_TABLE_ROWS * rows,
        "a wide read: {span} values for {rows} rows"
    );
    let many = [1, 9, 39];
    let want_unpacked: usize = touched
        .iter()
        .map(|&(chunk, hits)| {
            if many.contains(&chunk) {
                FL_CHUNK
            } else {
                hits
            }
        })
        .sum();
    for (order, codes) in [("ascending", &ascending), ("in no order", &scattered)] {
        let dict = Node::Dict(DictNode::new(Node::Primitive(Words::U16(codes)), values()));
        let want: Vec<u64> = codes.iter().map(|&code| u64::from(code % 100)).collect();
        let mut out = vec![0; rows];
        let unpacked = unpacked_by(|| dict.read_into(0, &mut out));
        assert_eq!(out, want, "{order}: read_into");
        assert_eq!(unpacked, want_unpacked, "{order}: read_into unpacks");
        let positions: Vec<usize> = (0..rows).collect();
        let mut out = vec![0; rows];
        let unpacked = unpacked_by(|| dict.read_indices_into(&positions, 0, &mut out));
        assert_eq!(out, want, "{order}: read_indices_into");
        assert_eq!(
            unpacked, want_unpacked,
            "{order}: read_indices_into unpacks"
        );
    }
}

/// A read whose codes ascend, in one piece or in a few (a read across a
/// few runs of a sorted index), decodes only the values each piece's
/// codes span in each FastLanes chunk of values: thirty values a chunk
/// here, read at their positions, where unpacking each chunk whole would
/// take 1,024.
#[test]
fn ascending_pieces_read_only_the_values_they_span() {
    const CHUNKS: usize = 40;
    let words = packed_values(CHUNKS);
    let values = || {
        Node::BitPacked(
            PackedNode::new(Words::U32(&words), 7, 0, CHUNKS * FL_CHUNK, None)
                .expect("a packed node"),
        )
    };
    // Three pieces of 300 ascending codes, each over 30 values from the
    // middle of its own chunk.
    let piece = |chunk: usize| {
        (0..300).map(move |k| u16::try_from(chunk * FL_CHUNK + 500 + k / 10).unwrap())
    };
    let in_pieces: Vec<u16> = [2, 30, 10].into_iter().flat_map(piece).collect();
    let mut ascending = in_pieces.clone();
    ascending.sort_unstable();
    for (order, codes) in [("ascending", &ascending), ("in three pieces", &in_pieces)] {
        let dict = Node::Dict(DictNode::new(Node::Primitive(Words::U16(codes)), values()));
        let want: Vec<u64> = codes.iter().map(|&code| u64::from(code % 100)).collect();
        let mut out = vec![0; codes.len()];
        let unpacked = unpacked_by(|| dict.read_into(0, &mut out));
        assert_eq!(out, want, "{order}");
        assert_eq!(unpacked, 3 * 30, "{order}: unpacks");
    }
}

/// A read whose codes ascend in runs averaging at least [`DICT_RUN_ROWS`]
/// rows for each value their range spans, as a sorted index column's do
/// across a set's or a range's runs, reads one value a run and fills the
/// run with it: for a range of rows, rows at positions and a window that
/// cuts runs alike. A row fewer, and the read decodes the codes' range.
#[test]
fn ascending_runs_read_one_value_a_run() {
    let words = packed_values(1);
    let values = || {
        Node::BitPacked(
            PackedNode::new(Words::U32(&words), 7, 0, FL_CHUNK, None).expect("a packed node"),
        )
    };
    let runs = |runs: &[(u16, usize)]| -> Vec<u16> {
        runs.iter()
            .flat_map(|&(code, rows)| std::iter::repeat_n(code, rows))
            .collect()
    };
    let resolved =
        |codes: &[u16]| -> Vec<u64> { codes.iter().map(|&code| u64::from(code % 100)).collect() };
    // Three runs over 200 values (codes 0 to 199), `DICT_RUN_ROWS` rows a
    // value.
    let (short, long) = (50 * DICT_RUN_ROWS, 75 * DICT_RUN_ROWS);
    let codes = runs(&[(0, short), (100, long), (199, long)]);
    assert_eq!(codes.len(), 200 * DICT_RUN_ROWS);
    let dict = Node::Dict(DictNode::new(Node::Primitive(Words::U16(&codes)), values()));
    let mut out = vec![0; codes.len()];
    let unpacked = unpacked_by(|| dict.read_into(0, &mut out));
    assert_eq!(out, resolved(&codes), "read_into");
    assert_eq!(unpacked, 3, "read_into: one value a run");
    let positions: Vec<usize> = (0..codes.len()).collect();
    let mut out = vec![0; codes.len()];
    let unpacked = unpacked_by(|| dict.read_indices_into(&positions, 0, &mut out));
    assert_eq!(out, resolved(&codes), "read_indices_into");
    assert_eq!(unpacked, 3, "read_indices_into: one value a run");
    // A window of 900 rows that cuts the first and the last of four runs
    // over 8 values (codes 5 to 12).
    const { assert!(900 >= 8 * DICT_RUN_ROWS) };
    let codes = runs(&[(5, 300), (6, 300), (9, 300), (12, 300)]);
    let dict = Node::Dict(DictNode::new(Node::Primitive(Words::U16(&codes)), values()));
    let mut out = vec![0; 900];
    let unpacked = unpacked_by(|| dict.read_into(150, &mut out));
    assert_eq!(out, resolved(&codes[150..1_050]), "a window");
    assert_eq!(unpacked, 4, "a window: one value a run");
    // A row fewer: the range's 200 values decoded.
    let codes = runs(&[(0, short), (100, long - 1), (199, long)]);
    let dict = Node::Dict(DictNode::new(Node::Primitive(Words::U16(&codes)), values()));
    let mut out = vec![0; codes.len()];
    let unpacked = unpacked_by(|| dict.read_into(0, &mut out));
    assert_eq!(out, resolved(&codes), "a row fewer");
    assert!(unpacked >= 200, "a row fewer: {unpacked} values unpacked");
}

/// A run's length is found by galloping from its start: one row, a run
/// that ends just before, at and just after a stride, and one that holds
/// every row.
#[test]
fn run_len_finds_where_a_run_ends() {
    for (len, rows) in [
        (1, 1),
        (1, 9),
        (2, 9),
        (3, 9),
        (4, 9),
        (5, 9),
        (8, 9),
        (9, 9),
        (1_000, 1_500),
    ] {
        let codes: Vec<u64> = (0..rows).map(|row| if row < len { 7 } else { 8 }).collect();
        assert_eq!(run_len(&codes, 7), len, "a run of {len} in {rows} rows");
    }
}

/// Values under a frame of reference read their runs as plain values do:
/// one value unpacked a run, and the reference added to every row once.
#[test]
fn ascending_runs_over_a_frame_of_reference() {
    let words = packed_values(1);
    let values = Node::FoR {
        reference: 1_000,
        child: Box::new(Node::BitPacked(
            PackedNode::new(Words::U32(&words), 7, 0, FL_CHUNK, None).expect("a packed node"),
        )),
    };
    let (short, long) = (50 * DICT_RUN_ROWS, 75 * DICT_RUN_ROWS);
    let codes: Vec<u16> = [(0, short), (100, long), (199, long)]
        .into_iter()
        .flat_map(|(code, rows)| std::iter::repeat_n(code, rows))
        .collect();
    let dict = Node::Dict(DictNode::new(Node::Primitive(Words::U16(&codes)), values));
    let mut out = vec![0; codes.len()];
    let unpacked = unpacked_by(|| dict.read_into(0, &mut out));
    let want: Vec<u64> = (codes.iter())
        .map(|&code| 1_000 + u64::from(code % 100))
        .collect();
    assert_eq!(out, want, "each row its value plus the reference");
    assert_eq!(unpacked, 3, "one value a run");
}

/// A dictionary whose values are a sequence, as a run of consecutive codes is
/// stored, gives each row its code's value, whatever order the codes come in
/// and however far they spread.
#[test]
fn a_dictionary_over_a_sequence_reads_each_codes_value() {
    let ascending: Vec<u16> = (0..9_000).map(|row| (row * 5 / 6) as u16).collect();
    let mut pieces = ascending.clone();
    pieces.rotate_left(4_000);
    let scattered: Vec<u16> = (0..9_000u32)
        .map(|row| (row.wrapping_mul(2_654_435_761) >> 16) as u16)
        .collect();
    for (base, multiplier) in [(299_869, 1), (7, 1_000), (u64::from(u32::MAX), 3)] {
        for (order, codes) in [
            ("ascending", &ascending),
            ("in two pieces", &pieces),
            ("in no order", &scattered),
        ] {
            let values = Node::Sequence {
                base,
                multiplier,
                len: 65_536,
            };
            let dict = Node::Dict(DictNode::new(Node::Primitive(Words::U16(codes)), values));
            let want: Vec<u64> = (codes[100..].iter())
                .map(|&code| base + multiplier * u64::from(code))
                .collect();
            let mut read = vec![0; want.len()];
            dict.read_into(100, &mut read);
            assert_eq!(read, want, "{order}: read_into");
            let mut appended = Vec::new();
            dict.extend_into(100, want.len(), &mut appended);
            assert_eq!(appended, want, "{order}: extend_into");
        }
    }
}

#[test]
fn dict_bounds_through_permuted_values() {
    // codes [1, 1, 3, 3, 0, 2, 2] over values [5, 1, 7, 2]
    // -> logical [1, 1, 2, 2, 5, 7, 7] (sorted; values are not)
    let codes = Node::Primitive(Words::U8(&[1, 1, 3, 3, 0, 2, 2]));
    let values = Node::Primitive(Words::U32(&[5, 1, 7, 2]));
    let n = Node::Dict(DictNode::new(codes, values));
    assert_eq!(n.len(), 7);
    assert_eq!((n.lower_bound(0), n.upper_bound(0)), (0, 0));
    assert_eq!((n.lower_bound(1), n.upper_bound(1)), (0, 2));
    assert_eq!((n.lower_bound(2), n.upper_bound(2)), (2, 4));
    assert_eq!((n.lower_bound(3), n.upper_bound(3)), (4, 4));
    assert_eq!((n.lower_bound(5), n.upper_bound(5)), (4, 5));
    assert_eq!((n.lower_bound(7), n.upper_bound(7)), (5, 7));
    assert_eq!((n.lower_bound(8), n.upper_bound(8)), (7, 7));
    assert_eq!(n.value_at(4), 5);
    assert_eq!(n.value_at(6), 7);
}

/// A dictionary whose codes are stored as runs is searched run by run,
/// each run's value read through the dictionary, for both bounds or one,
/// whole or within a window: a bisection of the composed values would
/// search the codes' run ends again at each of its steps. The
/// dictionary's values need not ascend, only the values the codes name in
/// order.
#[test]
fn a_dictionary_over_run_codes_searches_its_runs() {
    use crate::bitpacked::packed_16;
    use crate::runend::RunEndNode;
    // 2,048 runs of three rows, run `r` naming the value `10 * r` in a
    // dictionary that holds its values out of order: code `c` names
    // `10 * (7c mod 2,048)`, so run `r` takes the code `1,463r mod 2,048`
    // (1,463 is 7's inverse mod 2,048).
    let runs = 2_048u64;
    let ends: Vec<u32> = (1..=runs as u32).map(|run| 3 * run).collect();
    let codes: Vec<u64> = (0..runs).map(|run| run * 1_463 % runs).collect();
    let dictionary: Vec<u64> = (0..runs).map(|code| 10 * (7 * code % runs)).collect();
    let mut words = Vec::new();
    let probe = crate::SortedProbe {
        root: Node::Dict(DictNode::new(
            Node::RunEnd(RunEndNode::new(
                Node::BitPacked(packed_16(&ends, &mut words)),
                Node::Primitive(Words::U64(&codes)),
                0,
                3 * runs as usize,
            )),
            Node::Primitive(Words::U64(&dictionary)),
        )),
    };
    // A search of the ends reads at most 12 of them (2,048 runs), and
    // each bound one more.
    let most = 2 * 12 + 2;
    let whole = 0..3 * runs as usize;
    for (window, needle, want) in [
        (whole.clone(), 0, (0, 3)),
        (whole.clone(), 5_000, (1_500, 1_503)),
        (whole.clone(), 5_001, (1_503, 1_503)),
        (whole.clone(), 20_470, (6_141, 6_144)),
        (whole.clone(), 20_471, (6_144, 6_144)),
        (1_000..4_000, 5_000, (1_500, 1_503)),
        (1_000..4_000, 3_330, (1_000, 1_002)),
        (1_000..4_000, 0, (1_000, 1_000)),
        (1_000..4_000, 20_000, (4_000, 4_000)),
    ] {
        let reads = unpacked_by(|| {
            assert_eq!(
                probe.bounds_in(window.clone(), needle),
                want,
                "window {window:?}, needle {needle}"
            );
        });
        assert!(
            reads <= most,
            "window {window:?}, needle {needle}: {reads} reads of the ends"
        );
        if window == whole {
            let reads = unpacked_by(|| assert_eq!(probe.bounds(needle), want, "{needle}"));
            assert!(reads <= most, "needle {needle}: {reads} reads of the ends");
            // The runs found, one bound reads one end: the end of the run
            // before the bound's.
            let reads = unpacked_by(|| {
                assert_eq!(probe.lower_bound(needle), want.0, "{needle}");
                assert_eq!(probe.upper_bound(needle), want.1, "{needle}");
            });
            assert!(reads <= 2, "needle {needle}: {reads} reads of the ends");
        }
    }
}

/// A dictionary whose codes are a window of runs, as a chunk of a column
/// read into memory holds its share of the file's run codes, is searched
/// among the window's runs only, for both bounds or one.
#[test]
fn a_dictionary_over_a_window_of_run_codes_searches_the_windows_runs() {
    use crate::bitpacked::packed_16;
    use crate::runend::RunEndNode;
    // The runs of `a_dictionary_over_run_codes_searches_its_runs`, run `r`
    // naming `10 * r` in rows `3r..3r + 3`, seen through rows
    // 1,000..4,000: the window starts and ends inside a run.
    let runs = 2_048u64;
    let ends: Vec<u32> = (1..=runs as u32).map(|run| 3 * run).collect();
    let codes: Vec<u64> = (0..runs).map(|run| run * 1_463 % runs).collect();
    let dictionary: Vec<u64> = (0..runs).map(|code| 10 * (7 * code % runs)).collect();
    let mut words = Vec::new();
    let (offset, len) = (1_000, 3_000);
    let probe = crate::SortedProbe {
        root: Node::Dict(DictNode::new(
            Node::RunEnd(RunEndNode::new(
                Node::BitPacked(packed_16(&ends, &mut words)),
                Node::Primitive(Words::U64(&codes)),
                offset,
                len,
            )),
            Node::Primitive(Words::U64(&dictionary)),
        )),
    };
    let column: Vec<u64> = (offset..offset + len)
        .map(|row| 10 * (row / 3) as u64)
        .collect();
    // Below the window; its first value, whose run starts before it; one
    // inside it; one absent; its last value, whose run ends past it; and
    // one past it.
    for needle in [0, 3_330, 5_000, 5_001, 13_330, 20_000] {
        let want = (
            column.partition_point(|&v| v < needle),
            column.partition_point(|&v| v <= needle),
        );
        assert_eq!(probe.bounds(needle), want, "{needle}");
        // The window's runs found, one bound reads one end: the end of
        // the run before the bound's.
        let reads = unpacked_by(|| {
            assert_eq!(probe.lower_bound(needle), want.0, "{needle}");
            assert_eq!(probe.upper_bound(needle), want.1, "{needle}");
        });
        assert!(reads <= 2, "needle {needle}: {reads} reads of the ends");
    }
}

/// A code past the dictionary's values, as only a corrupt or crafted file
/// holds (Vortex checks no code against the values when it loads one),
/// panics at the bounds check of the values' bit-packed words rather than
/// reading past them.
#[test]
#[should_panic(expected = "bit-packed read past its words")]
fn a_code_past_the_values_panics_rather_than_read_past_their_words() {
    let words = packed_values(1);
    let values = PackedNode::new(Words::U32(&words), 7, 0, 100, None).unwrap();
    // Code 2,048 lies in chunk 2, where the values' words hold chunk 0 only.
    let codes = [0u16, 2 * FL_CHUNK as u16];
    let dict = Node::Dict(DictNode::new(
        Node::Primitive(Words::U16(&codes)),
        Node::BitPacked(values),
    ));
    let _ = dict.value_at(1);
}

/// A count and a list of offsets look for their needle's code where a
/// window has as many rows as the dictionary has values, and read a shorter
/// one through the dictionary.
#[test]
fn a_count_looks_for_its_needles_code_among_no_more_values_than_rows() {
    use crate::bitpacked::packed_16;
    const VALUES: usize = 2 * FL_CHUNK;
    let values: Vec<u32> = (0..VALUES as u32).collect();
    // Each code on a hundred rows running, so a read unpacks few values.
    let codes: Vec<u16> = (0..3_000).map(|i| i / 100).collect();
    let words = &mut Vec::new();
    let root = Node::Dict(DictNode::new(
        Node::Primitive(Words::U16(&codes)),
        Node::BitPacked(packed_16(&values, words)),
    ));
    let probe = crate::SortedProbe { root };
    for (len, looks) in [(VALUES - 1, false), (VALUES, true)] {
        let mut offsets = Vec::new();
        let counted = unpacked_by(|| assert_eq!(probe.count_eq(0, len, 7), 100));
        let listed = unpacked_by(|| probe.eq_offsets(0, len, 7, &mut offsets));
        assert_eq!(offsets, Vec::from_iter(700..800), "{len} rows");
        let every_value = [counted, listed].map(|unpacked| unpacked >= VALUES);
        assert_eq!(every_value, [looks; 2], "{len} rows: {counted}, {listed}");
    }
}

/// Searches `probe` for `needle` in each window `(start, len, unpacks)` in
/// turn, all with one search: it finds the values a plain scan does, and
/// unpacks a number of packed values within `unpacks`.
fn assert_searches(
    probe: &crate::SortedProbe<'_>,
    needle: u64,
    windows: &[(usize, usize, std::ops::RangeInclusive<usize>)],
) {
    let mut search = probe.eq_search(needle);
    for (start, len, unpacks) in windows.iter().cloned() {
        let mut bits = vec![0; len.div_ceil(64)];
        let unpacked = unpacked_by(|| search.set_bits(start, len, &mut bits));
        let set = |k: usize| bits[k / 64] >> (k % 64) & 1 == 1;
        let found: Vec<usize> = (0..len).filter(|&k| set(k)).collect();
        let want: Vec<usize> = (0..len)
            .filter(|k| probe.value_at(start + k) == needle)
            .collect();
        assert_eq!(found, want, "{needle} in {start}..+{len}");
        assert!(
            unpacks.contains(&unpacked),
            "{needle} in {start}..+{len}: {unpacked} values, not {unpacks:?}"
        );
    }
}

/// A search looks for its needle's code among a dictionary's values once: at
/// the first window with a row for every [`CODE_SEARCH_VALUES`] of them. A
/// shorter one before it is read through the dictionary, and every later one,
/// however short, searches the codes alone.
#[test]
fn a_search_looks_for_its_needles_code_once() {
    use crate::bitpacked::packed_16;
    use crate::search::CODE_SEARCH_VALUES;
    const VALUES: usize = 20 * FL_CHUNK;
    // Every value once, in no order, one of them held by every 97th row.
    let values: Vec<u32> = (0..VALUES as u32).map(|c| c * 7 % VALUES as u32).collect();
    let codes: Vec<u16> = (0..9_000)
        .map(|i| if i % 97 == 5 { 5_000 } else { i * 7 % 1_000 })
        .collect();
    let words = &mut Vec::new();
    let root = Node::Dict(DictNode::new(
        Node::Primitive(Words::U16(&codes)),
        Node::BitPacked(packed_16(&values, words)),
    ));
    let probe = crate::SortedProbe { root };
    let enough = VALUES / CODE_SEARCH_VALUES;
    for needle in [values[5_000], VALUES as u32] {
        let windows = [
            (0, enough - 1, 1..=VALUES - 1),
            (enough - 1, enough, VALUES..=VALUES),
            (1_000, 1, 0..=0),
            (1_001, enough - 1, 0..=0),
            (2_000, 7_000, 0..=0),
        ];
        assert_searches(&probe, u64::from(needle), &windows);
    }
}

/// A search keeps the code each dictionary of a column of several holds its
/// needle under, whatever order the column's chunks are searched in: here
/// one code, another, none, and two, where the rows are read instead, the
/// dictionary not looked through again.
#[test]
fn a_search_keeps_the_code_of_every_chunks_dictionary() {
    use crate::bitpacked::packed_16;
    const VALUES: usize = 4 * FL_CHUNK;
    let held: [&[usize]; 4] = [&[100], &[200], &[], &[100, 300]];
    let values = held.map(|held| {
        let value = |code| {
            if held.contains(&code) {
                9_999
            } else {
                code as u32
            }
        };
        (0..VALUES).map(value).collect::<Vec<_>>()
    });
    let codes: Vec<u16> = (0..2_000).map(|i| 100 * (i % 4)).collect();
    let mut words = [const { Vec::new() }; 4];
    let chunks = values.iter().zip(&mut words).enumerate();
    let root = Node::Chunked {
        chunks: chunks
            .map(|(chunk, (values, words))| {
                let codes = Node::Primitive(Words::U16(&codes));
                let values = Node::BitPacked(packed_16(values, words));
                Chunk::new(2_000 * chunk, Node::Dict(DictNode::new(codes, values)))
            })
            .collect(),
        len: 8_000,
    };
    let probe = crate::SortedProbe { root };
    let windows = [
        (4_000, 1_000, VALUES..=VALUES),
        (0, 1_000, VALUES..=VALUES),
        (1_500, 1_000, VALUES..=VALUES),
        (3_000, 2_000, 0..=0),
        (0, 2_000, 0..=0),
        (6_000, 500, VALUES + 1..=2 * VALUES - 1),
        (6_500, 1_500, 1..=VALUES - 1),
    ];
    assert_searches(&probe, 9_999, &windows);
}

/// A search keeps the codes of a dictionary and of the one its codes are
/// stored through.
#[test]
fn a_search_keeps_the_codes_of_a_dictionary_within_another() {
    use crate::bitpacked::packed_16;
    const VALUES: usize = 4 * FL_CHUNK;
    let apart = |by: usize| -> Vec<u32> {
        (0..VALUES)
            .map(|code| ((code + by) % VALUES) as u32)
            .collect()
    };
    let codes: Vec<u16> = (0..2_000).map(|i| 100 * (i % 4)).collect();
    let (inner, outer) = (&mut Vec::new(), &mut Vec::new());
    let codes = Node::Dict(DictNode::new(
        Node::Primitive(Words::U16(&codes)),
        Node::BitPacked(packed_16(&apart(1_000), inner)),
    ));
    let values = Node::BitPacked(packed_16(&apart(50), outer));
    let root = Node::Dict(DictNode::new(codes, values));
    let probe = crate::SortedProbe { root };
    let windows = [
        (0, 1_000, 2 * VALUES..=2 * VALUES),
        (1_000, 1_000, 0..=0),
        (500, 10, 0..=0),
    ];
    assert_searches(&probe, probe.value_at(2), &windows);
}
