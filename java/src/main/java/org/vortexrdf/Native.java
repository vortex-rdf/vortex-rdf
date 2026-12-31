package org.vortexrdf;

import java.lang.ref.Cleaner;
import java.nio.ByteBuffer;

/**
 * The native methods of {@code libvortex_rdf_jni}, one JNI function each; the public classes check their
 * arguments and hold the handle. A handle is the address of a native store and is never used after close. A call
 * that takes a {@code token} races the {@link CancelToken} whose handle it is, or none for 0, and throws
 * {@link java.util.concurrent.CancellationException} once that is cancelled.
 * <p>
 * The library is found, in this order, at the path in the system property {@code vortexrdf.library}, at the path
 * in the environment variable {@code VORTEX_RDF_JNI_LIB}, as the copy the jar carries for this platform, or by
 * {@link System#loadLibrary} under the name {@code vortex_rdf_jni} (on {@code java.library.path}); see
 * {@link NativeLibrary}. On Java 24 and later loading it is a restricted method:
 * {@code --enable-native-access=ALL-UNNAMED} (or the jar's module) keeps the JVM from warning.
 */
final class Native {
	static {
		NativeLibrary.load();
		bindExceptions();
	}

	/** Frees the native objects whose Java owner became unreachable unclosed: streams and cancel tokens. */
	static final Cleaner CLEANER = Cleaner.create();

	private Native() {
	}

	private static native void bindExceptions();

	/**
	 * Writes the RDF file {@code input} as the store file {@code output}, in the layout and with the secondary indexes of
	 * these names. The input is of the format named, or of the one its extension names for null.
	 */
	static native void serializeRdf(String input, String output, String format, String layout, String[] indexes,
			long token);

	static native long open(String path, boolean inMemory);

	/**
	 * Builds a store in memory from the RDF document {@code data}, which is of the format named, in the layout and with
	 * the secondary indexes of these names. The array is read as the build goes, not copied first. Returns the store's
	 * handle, as {@link #open} does.
	 */
	static native long fromRdf(byte[] data, String format, String layout, String[] indexes, long token);

	static native void close(long handle);

	static native long size(long handle);

	static native String layout(long handle);

	static native String[] indexes(long handle);

	/**
	 * Each probe's count, in their order. Probes cross as {@link Probe#terms(java.util.List)} and
	 * {@link Probe#specs(java.util.List)} give them: four terms per probe (N-Triples spellings; null unless that
	 * position binds a term, "" the default graph), or no array when none binds one, beside the specs: the number of
	 * probes, then each probe's spec in turn. At most {@code lookahead} probes run at a time, the library's default
	 * for 0.
	 */
	static native long[] countMany(long handle, String[] terms, long[] specs, int lookahead, long token);

	/**
	 * One probe's count. A probe a read takes alone crosses as its four terms, as {@link #countMany} takes them (no
	 * array when it binds none), its four codes ({@code s}, {@code p}, {@code o}, {@code g}; negative where it binds
	 * none) and its narrowing ({@link Probe#narrowing}: offset, limit and keeps, each a set of codes, a range or
	 * several ranges; no array when it narrows nothing).
	 */
	static native long count(long handle, String[] terms, long s, long p, long o, long g, long[] narrowing,
			long token);

	/**
	 * One probe's view statistics, the probe crossing as {@link #count} takes it: ten longs, which
	 * {@link ViewStatistics#of} reads.
	 */
	static native long[] viewStatistics(long handle, String[] terms, long s, long p, long o, long g, long[] narrowing,
			long token);

	/**
	 * The least and the greatest code of the position numbered {@code position} ({@link Probe.Position#ordinal}) over one
	 * probe's rows, the probe crossing as {@link #count} takes it: two longs, least first, or none where it keeps no
	 * row, which {@link CodeBounds#of} reads.
	 */
	static native long[] matchCodeBounds(long handle, String[] terms, long s, long p, long o, long g, long[] narrowing,
			int position, long token);

	/** {codes, counts}: the distinct codes of a position over one probe's rows, as for {@link #matchCodeBounds}. */
	static native long[][] matchValueCounts(long handle, String[] terms, long s, long p, long o, long g,
			long[] narrowing, int position, long token);

	/** The native objects held by handle and not yet freed, in this process: term and code streams. */
	static native long openHandles();

	/**
	 * A read of the rows one probe ({@link #count}) keeps as a stream of chunks of at most {@code batchRows} rows, sent
	 * as packed chunks ({@link Payload}) of at most {@code chunkRows} rows and {@code chunkBytes} bytes of terms, terms
	 * over {@code largeTerm} bytes crossing on their own; its handle.
	 */
	static native long termStreamOpen(long handle, String[] terms, long s, long p, long o, long g, long[] narrowing,
			int batchRows, int chunkRows, int chunkBytes, int largeTerm, long token);

	/**
	 * The rows of {@link #termStreamOpen} read whole now, sent as it sends them, as their first chunk; its last slot is
	 * {@code {stream, rows}}: the term stream of the chunks left ({@link #termStreamNext}), {@code 0} when this one
	 * holds every row, and the read's rows ({@link Payload#stream}, {@link Payload#rows}).
	 */
	static native Object[] quadsOpen(long handle, String[] terms, long s, long p, long o, long g, long[] narrowing,
			int chunkRows, int chunkBytes, int largeTerm);

	/** A term stream's next chunk ({@link Payload}, its last slot null); null at the end. */
	static native Object[] termStreamNext(long stream);

	/**
	 * A read of the rows one probe ({@link #count}) keeps as a stream of their codes, {@code batchRows} at most at a
	 * time; its handle.
	 */
	static native long codeStreamOpen(long handle, String[] terms, long s, long p, long o, long g, long[] narrowing,
			int batchRows, long token);

	/** Writes a code stream's next rows, up to {@code maxRows}, as {@link #matchCodes} does; 0 at the end. */
	static native int codeStreamNext(long stream, ByteBuffer out, int maxRows);

	/** Frees a term or code stream; 0 is a no-op. */
	static native void streamClose(long stream);

	static native boolean hasDictionary(long handle);

	/** The number of terms of a store with a term dictionary. */
	static native long termCount(long handle);

	/** vortex-rdf's work counters, in {@link #engineCounterNames()} order. */
	static native long[] engineCounters();

	static native String[] engineCounterNames();

	/** {defaultGraph or ABSENT, literals start, end, iris start, end, blanks start, end}. */
	static native long[] ranges(long handle);

	/** The code of a term, given its UTF-8; {@link VortexRdfStore#ABSENT} when the dictionary lacks it. */
	static native long encode(long handle, byte[] term);

	/** A code's term, its UTF-8; null for a negative code or one outside the dictionary. */
	static native byte[] decode(long handle, long code);

	/** Each code's term, one string apiece (null for a negative code or one outside the dictionary). */
	static native String[] decodeStrings(long handle, long[] codes);

	/**
	 * The terms of {@code codes[from, from + count)} from the first, as one chunk ({@link Payload}) of at most
	 * {@code chunkBytes} bytes of terms and at least one code; a negative code and one outside the dictionary hold
	 * no term. The last slot is {@code {next}}, the codes the next slice should offer.
	 */
	static native Object[] decodeMany(long handle, long[] codes, int from, int count, int chunkBytes, int largeTerm);

	/**
	 * {passed, undecided}: the candidate codes a term predicate passes and those it leaves undecided, a long[] each. The
	 * predicate is its members, each as four strings, its kind, argument, flags and case (null, "lower" or "upper"),
	 * and its asStr; one member is tested bare, several as their conjunction.
	 */
	static native Object[] filterCodes(long handle, String[] texts, boolean[] asStr, long[] codes);

	/**
	 * {passed, undecided}: the code ranges a term predicate passes and those it leaves undecided, over the whole
	 * dictionary, a long[] each of every range's start then its end. The predicate crosses as {@link #filterCodes} takes
	 * it.
	 */
	static native Object[] filterRanges(long handle, String[] texts, boolean[] asStr);

	/**
	 * The dictionary's type sections, in code order, which {@link TypeSections#read} reads: {class and label per section
	 * (String[]), the names of the columns they fill, section after section (String[]), and five longs per section, its
	 * first code, the end of its valued codes, its end, whether it has long fractions (0 or 1) and its number of columns
	 * (long[])}.
	 */
	static native Object[] sections(long handle);

	/** The index of the section holding a code; -1 for none. */
	static native int sectionOfCode(long handle, long code);

	/** The index of the section of a class ({@link TermClass#spelling}) with a label; -1 for none. */
	static native int findSection(long handle, String termClass, String label);

	/** {first, end}: the indexes of a class's sections, the end exclusive; equal for none. */
	static native long[] sectionsOfClass(long handle, String termClass);

	/**
	 * {passed, undecided}: the indexes of the sections whose tag a language range matches and of those it leaves
	 * undecided, a long[] each of every run's start then its end.
	 */
	static native Object[] langRange(long handle, String range);

	/**
	 * The values a column ({@link ValueColumn#spelling}) holds for codes, a row a code in their order, which
	 * {@link CodeValues#read} reads: {the array of the column's type, two longs a row for a decimal, the low word first;
	 * which rows hold a value (boolean[]); the decimal column's {precision, scale} (int[]), null for another column}.
	 */
	static native Object[] valuesOfCodes(long handle, String column, long[] codes);

	/** {@link #valuesOfCodes} for the codes {@code start} to {@code end}, exclusive, neither negative. */
	static native Object[] valuesOfRange(long handle, String column, long start, long end);

	/** {ids, firstRows}: the group of each row of key columns, none of them null, and the first row of each group. */
	static native long[][] groupIds(long[][] columns);

	/**
	 * The partials of {@code groups} groups, not negative, which {@link GroupFold#read} reads: {counts, nulls, least,
	 * greatest (long[] each, -1 for no row); the sums, in the array of the values' type, two longs a sum for a decimal,
	 * the low word first, null for a type with none; which sums are wrapped (boolean[])}. The values cross as the array
	 * of their type beside its {@link CodeValues.Rows#kind}, a null validity saying that every row holds one.
	 */
	static native Object[] foldByGroup(Object values, int kind, boolean[] validity, long[] groupIds, int groups);

	/**
	 * The partials of row selections, which {@link SelectionSums#read} reads: {counts, nulls, the sums, which of them
	 * are wrapped}, the values and each column of the answer as in {@link #foldByGroup}.
	 */
	static native Object[] sumSelections(Object values, int kind, boolean[] validity, long[] rows, long[] offsets,
			boolean allBut);

	/**
	 * Writes the first {@code maxRows} rows one probe keeps, at most, as {@code (s, p, o, g)} codes in native byte order,
	 * from the start of the direct buffer; the rows written.
	 */
	static native int matchCodes(long handle, String[] terms, long s, long p, long o, long g, long[] narrowing,
			ByteBuffer out, int maxRows, long token);

	/** A new native cancel token; its handle, which {@link #tokenClose} frees once. */
	static native long tokenOpen();

	/** Cancels a token: the reads racing it stop at their next await, and a read given it later refuses to start. */
	static native void tokenCancel(long token);

	/** Whether a token was cancelled. */
	static native boolean tokenCancelled(long token);

	/** Frees a token's handle; the reads and streams that took the token keep it. */
	static native void tokenClose(long token);
}
