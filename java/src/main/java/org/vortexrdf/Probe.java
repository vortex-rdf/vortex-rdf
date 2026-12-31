package org.vortexrdf;

import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.stream.Collectors;

/**
 * A read of a store: a pattern of four positions, {@code (s, p, o, g)}, each free, bound to a term or bound to a term
 * code, and what to keep of its match. Every read of {@link VortexRdfStore} takes one: {@link VortexRdfStore#count},
 * {@link VortexRdfStore#countMany}, {@link VortexRdfStore#quads}, {@link VortexRdfStore#iterateQuads},
 * {@link VortexRdfStore#matchCodes}, {@link VortexRdfStore#matchCodeChunks}, {@link VortexRdfStore#matchCodeBounds},
 * {@link VortexRdfStore#matchValueCounts} and {@link VortexRdfStore#viewStatistics}.
 *
 * <p>A term is an N-Triples spelling, as in {@link VortexRdfStore}; the default graph is {@code ""}. A malformed term
 * raises {@link IllegalArgumentException} naming its position when the probe is read, and one with an unpaired
 * surrogate, which UTF-8 cannot spell and so no store holds, matches nothing. A code is the store's own
 * ({@link TermDictionary}): it skips the lookup of a term the caller has already resolved. {@link VortexRdfStore#ABSENT},
 * what {@link TermDictionary#encode} answers for a term the store lacks, matches nothing, as does a code no quad holds
 * at that position. A code needs a store with a term dictionary; terms read every layout. In a pattern a negative
 * code, such as {@link VortexRdfStore#NONE}, frees its position, as a {@code null} term does; a keep's codes are the
 * codes it keeps, so none may be negative.
 *
 * <p>The match is narrowed by its keeps ({@link #keep}, {@link #keepRange}, {@link #keepRanges}), each keeping the rows
 * whose code at a position is among the codes given (a keep, too, needs a store with a term dictionary), run subject
 * first, then predicate, object and graph, whatever order they were added in (two at one position in the order added),
 * then by its window: {@link #offset} rows skipped, then at most {@link #limit} rows taken.
 * {@code count(probe.limit(1))} tells whether any quad matches, reading at most one row.
 *
 * <p>Immutable: each method answers a new probe and leaves this one as it was, so one probe can be shared and
 * reused. Two probes built alike are equal ({@link #equals}).
 */
public final class Probe {
	/** A position of a pattern, in the order of a quad's terms. */
	public enum Position {
		/** The subject: a named or blank node. */
		SUBJECT,
		/** The predicate: a named node. */
		PREDICATE,
		/** The object: any term. */
		OBJECT,
		/** The graph: a named or blank node, or the default graph, {@code ""}. */
		GRAPH
	}

	/** A spec's kind of keep: a set of codes. */
	private static final long SET = 0;

	/** A spec's kind of keep: the half-open range of codes from its first to its second. */
	private static final long RANGE = 1;

	/** A spec's kind of keep: the half-open ranges its codes give in pairs, each its first code then its end. */
	private static final long RANGES = 2;

	/** A spec's limit for none. */
	private static final long NO_LIMIT = -1;

	/** A narrowing's numbers before its keeps: the offset, the limit and the number of keeps. */
	private static final int NARROWING_HEADER = 3;

	/** A keep's numbers before its codes: its position, its kind and its number of codes. */
	private static final int KEEP_HEADER = 3;

	private static final String[] NAMES = { "s", "p", "o", "g" };

	/** The keeps of a probe that has none. */
	private static final long[] NO_KEEPS = {};

	/**
	 * Each position's term, {@code null} unless the position binds a term; {@code null} itself when no position binds
	 * one, so a probe of codes sends no array ({@link #terms()}).
	 */
	private final String[] terms;
	/**
	 * {@link #terms} as they cross: the same array, or a copy without those no store can hold, of a probe that so
	 * matches nothing ({@link #rows()}).
	 */
	private final String[] crossing;
	/** Each position's code; {@link VortexRdfStore#NONE} unless the position binds a code. */
	private final long[] codes;
	/** The keeps, in the order added, as their spec: each its position, kind, number of codes and codes. */
	private final long[] keeps;
	private final int keepCount;
	private final long offset;
	/** The most rows to take; {@link #NO_LIMIT} for every row after the offset. */
	private final long limit;

	private Probe(String[] terms, long[] codes, long[] keeps, int keepCount, long offset, long limit) {
		this.terms = terms;
		this.crossing = crossing(terms);
		this.codes = codes;
		this.keeps = keeps;
		this.keepCount = keepCount;
		this.offset = offset;
		this.limit = limit;
	}

	/**
	 * {@return the probe of a pattern of terms, with no keep and no window}
	 *
	 * @param s the subject, or {@code null} for any
	 * @param p the predicate, or {@code null} for any
	 * @param o the object, or {@code null} for any
	 * @param g the graph, {@code ""} for the default graph, or {@code null} for any
	 */
	public static Probe of(String s, String p, String o, String g) {
		long none = VortexRdfStore.NONE;
		return new Probe(bound(new String[] { s, p, o, g }), new long[] { none, none, none, none }, NO_KEEPS, 0, 0,
				NO_LIMIT);
	}

	/**
	 * {@return the probe of a pattern of codes, with no keep and no window}
	 *
	 * @param s the subject's code, or negative (such as {@link VortexRdfStore#NONE}) for any
	 * @param p the predicate's code, or negative for any
	 * @param o the object's code, or negative for any
	 * @param g the graph's code, or negative for any
	 */
	public static Probe ofCodes(long s, long p, long o, long g) {
		return new Probe(null, new long[] { orNone(s), orNone(p), orNone(o), orNone(g) }, NO_KEEPS, 0, 0, NO_LIMIT);
	}

	/** {@return {@code code}, or {@link VortexRdfStore#NONE}, a free position, for any negative one} */
	private static long orNone(long code) {
		return Math.max(code, VortexRdfStore.NONE);
	}

	/** {@return {@code terms}, or {@code null} when it binds no position: a probe's {@link #terms}} */
	private static String[] bound(String[] terms) {
		for (String term : terms) {
			if (term != null) {
				return terms;
			}
		}
		return null;
	}

	/** {@return {@code terms}, or a copy without those that have no UTF-8 form where any has none} */
	private static String[] crossing(String[] terms) {
		String[] crossing = terms;
		for (int i = 0; terms != null && i < terms.length; i++) {
			if (terms[i] != null && !TermDictionary.hasUtf8(terms[i])) {
				crossing = crossing == terms ? terms.clone() : crossing;
				crossing[i] = null;
			}
		}
		return crossing;
	}

	/** {@return the most rows a read takes: {@link #limit}, or none where a term did not cross ({@link #crossing})} */
	private long rows() {
		return crossing == terms ? limit : 0;
	}

	/**
	 * {@return this probe with {@code position} bound to a term}
	 *
	 * @param position the position to bind
	 * @param term the term's N-Triples spelling, or {@code null} to free the position
	 */
	public Probe with(Position position, String term) {
		return bind(position, term, VortexRdfStore.NONE);
	}

	/**
	 * {@return this probe with {@code position} bound to a code}
	 *
	 * @param position the position to bind
	 * @param code the term's code, or negative (such as {@link VortexRdfStore#NONE}) to free the position
	 */
	public Probe with(Position position, long code) {
		return bind(position, null, orNone(code));
	}

	/** {@return this probe with {@code position} bound to {@code term}, or else to {@code code}, or else free} */
	private Probe bind(Position position, String term, long code) {
		int i = position.ordinal();
		String[] terms = this.terms != null ? this.terms.clone() : new String[4];
		long[] codes = this.codes.clone();
		terms[i] = term;
		codes[i] = code;
		return new Probe(bound(terms), codes, keeps, keepCount, offset, limit);
	}

	/**
	 * {@return this probe keeping, of the rows its earlier keeps kept, those whose code at {@code position} is one of
	 * {@code codes}} The codes may come in any order and repeat; none keeps no row.
	 *
	 * @param position the position whose code is kept
	 * @param codes the codes to keep, copied; none negative
	 * @throws IllegalArgumentException if a code is negative
	 */
	public Probe keep(Position position, long... codes) {
		Objects.requireNonNull(position, "position");
		for (long code : codes) {
			if (code < 0) {
				throw new IllegalArgumentException("a keep's codes must not be negative: " + code);
			}
		}
		return withKeep(position, SET, codes);
	}

	/**
	 * {@return this probe keeping, of the rows its earlier keeps kept, those whose code at {@code position} is from
	 * {@code start} (inclusive) to {@code end} (exclusive)} Codes rank the dictionary's terms by type and then by value,
	 * the term kinds adjacent, so a term kind ({@link TermDictionary#ranges()}) is one such range. An {@code end} not
	 * past {@code start} keeps no row.
	 *
	 * @param position the position whose code is kept
	 * @param start the first code kept, not negative
	 * @param end one past the last code kept, not negative
	 * @throws IllegalArgumentException if {@code start} or {@code end} is negative
	 */
	public Probe keepRange(Position position, long start, long end) {
		Objects.requireNonNull(position, "position");
		if (start < 0 || end < 0) {
			throw new IllegalArgumentException("a keep range's codes must not be negative: " + start + ", " + end);
		}
		return withKeep(position, RANGE, start, end);
	}

	/**
	 * {@return this probe keeping, of the rows its earlier keeps kept, those whose code at {@code position} is in one of
	 * {@code ranges}} What a term predicate passes ({@link TermDictionary#filterRanges}) is such a list as it is. The
	 * ranges may come in any order and overlap; one whose end is not past its start holds no code, and no ranges keep no
	 * row.
	 *
	 * @param position the position whose code is kept
	 * @param ranges the ranges of codes to keep, copied; none null
	 */
	public Probe keepRanges(Position position, List<TermDictionary.CodeRange> ranges) {
		Objects.requireNonNull(position, "position");
		TermDictionary.CodeRange[] kept = ranges.toArray(new TermDictionary.CodeRange[0]);
		long[] codes = new long[2 * kept.length];
		for (int i = 0; i < kept.length; i++) {
			TermDictionary.CodeRange range = Objects.requireNonNull(kept[i], "ranges holds a null");
			codes[2 * i] = range.start();
			codes[2 * i + 1] = range.end();
		}
		return withKeep(position, RANGES, codes);
	}

	private Probe withKeep(Position position, long kind, long... codes) {
		long[] keeps = Arrays.copyOf(this.keeps, this.keeps.length + KEEP_HEADER + codes.length);
		int at = this.keeps.length;
		keeps[at] = position.ordinal();
		keeps[at + 1] = kind;
		keeps[at + 2] = codes.length;
		System.arraycopy(codes, 0, keeps, at + KEEP_HEADER, codes.length);
		return new Probe(terms, this.codes, keeps, keepCount + 1, offset, limit);
	}

	/**
	 * {@return this probe skipping the first {@code rows} rows of its kept match}
	 *
	 * @param rows the rows to skip, not negative; 0 skips none
	 * @throws IllegalArgumentException if {@code rows} is negative
	 */
	public Probe offset(long rows) {
		if (rows < 0) {
			throw new IllegalArgumentException("offset must not be negative: " + rows);
		}
		return new Probe(terms, codes, keeps, keepCount, rows, limit);
	}

	/**
	 * {@return this probe taking at most {@code rows} rows after its offset}
	 *
	 * @param rows the most rows to take, not negative
	 * @throws IllegalArgumentException if {@code rows} is negative
	 */
	public Probe limit(long rows) {
		if (rows < 0) {
			throw new IllegalArgumentException("limit must not be negative: " + rows);
		}
		return new Probe(terms, codes, keeps, keepCount, offset, rows);
	}

	/**
	 * {@return whether {@code other} is a probe built alike: each position bound to the same term or code, or free,
	 * the same keeps in the same order, each of the same codes in the same order, and the same window}
	 */
	@Override
	public boolean equals(Object other) {
		return other instanceof Probe probe && Arrays.equals(terms, probe.terms) && Arrays.equals(codes, probe.codes)
				&& Arrays.equals(keeps, probe.keeps) && offset == probe.offset && limit == probe.limit;
	}

	@Override
	public int hashCode() {
		int hash = Arrays.hashCode(terms);
		hash = 31 * hash + Arrays.hashCode(codes);
		hash = 31 * hash + Arrays.hashCode(keeps);
		hash = 31 * hash + Long.hashCode(offset);
		return 31 * hash + Long.hashCode(limit);
	}

	/** {@return the probe in brief: its bound positions (a code after {@code #}), keeps and window} */
	@Override
	public String toString() {
		StringBuilder text = new StringBuilder("Probe[");
		String separator = "";
		for (int i = 0; i < 4; i++) {
			String term = terms != null ? terms[i] : null;
			if (term != null || codes[i] >= 0) {
				text.append(separator).append(NAMES[i]).append('=');
				text.append(term != null ? term : "#" + codes[i]);
				separator = ", ";
			}
		}
		for (int at = 0; at < keeps.length; at += KEEP_HEADER + (int) keeps[at + 2]) {
			long[] kept = Arrays.copyOfRange(keeps, at + KEEP_HEADER, at + KEEP_HEADER + (int) keeps[at + 2]);
			text.append(separator).append("keep ").append(NAMES[(int) keeps[at]]).append(' ');
			if (keeps[at + 1] == SET) {
				text.append(Arrays.toString(kept));
			} else {
				String ranges = TermDictionary.CodeRange.listOf(kept).stream().map(Object::toString)
						.collect(Collectors.joining(", "));
				text.append(keeps[at + 1] == RANGE ? ranges : "{" + ranges + "}");
			}
			separator = ", ";
		}
		if (offset > 0) {
			text.append(separator).append("offset ").append(offset);
			separator = ", ";
		}
		if (limit != NO_LIMIT) {
			text.append(separator).append("limit ").append(limit);
		}
		return text.append(']').toString();
	}

	/**
	 * {@return the terms of {@code probes}, four per probe, in their order, or {@code null} when none binds a term:
	 * what {@link Native} reads them from} A probe binding no term has four {@code null}s.
	 */
	static String[] terms(List<Probe> probes) {
		String[] terms = null;
		for (int i = 0; i < probes.size(); i++) {
			String[] bound = probes.get(i).crossing;
			if (bound != null) {
				if (terms == null) {
					terms = new String[4 * probes.size()];
				}
				System.arraycopy(bound, 0, terms, 4 * i, 4);
			}
		}
		return terms;
	}

	/**
	 * {@return the specs of {@code probes}: their number, then each probe's spec in their order, what {@link Native}
	 * reads their codes, keeps and windows from} A probe's spec is its four codes ({@link VortexRdfStore#NONE} where it
	 * binds none), then its narrowing as {@link #narrowing()} gives it, there whether it narrows or not.
	 */
	static long[] specs(List<Probe> probes) {
		int length = 1;
		for (Probe probe : probes) {
			length += 4 + NARROWING_HEADER + probe.keeps.length;
		}
		long[] specs = new long[length];
		specs[0] = probes.size();
		int at = 1;
		for (Probe probe : probes) {
			System.arraycopy(probe.codes, 0, specs, at, 4);
			at = probe.putNarrowing(specs, at + 4);
		}
		return specs;
	}

	/**
	 * {@return this probe's four terms, as {@link #terms(List)} gives them, or {@code null} when it binds none: its own
	 * array, which no caller changes}
	 */
	String[] terms() {
		return crossing;
	}

	/** {@return this probe's code at {@code position} (0 to 3), {@link VortexRdfStore#NONE} unless it binds one} */
	long code(int position) {
		return codes[position];
	}

	/**
	 * {@return this probe's narrowing: its offset, its limit ({@code -1} for none) and its number of keeps, then each
	 * keep's position (0 to 3), kind (0 a set of codes, 1 a range, 2 several ranges), number of codes and codes (each
	 * range's start and end); {@code null} when it narrows nothing, with no offset, limit or keep}
	 */
	long[] narrowing() {
		if (offset == 0 && rows() == NO_LIMIT && keepCount == 0) {
			return null;
		}
		long[] narrowing = new long[NARROWING_HEADER + keeps.length];
		putNarrowing(narrowing, 0);
		return narrowing;
	}

	/** {@return the index past this probe's narrowing ({@link #narrowing()}), put into {@code spec} from {@code at}} */
	private int putNarrowing(long[] spec, int at) {
		spec[at] = offset;
		spec[at + 1] = rows();
		spec[at + 2] = keepCount;
		System.arraycopy(keeps, 0, spec, at + NARROWING_HEADER, keeps.length);
		return at + NARROWING_HEADER + keeps.length;
	}
}
