package org.vortexrdf;

import java.lang.ref.Reference;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.LongFunction;
import java.util.function.LongToIntFunction;
import java.util.function.LongUnaryOperator;

/**
 * A read-only <a href="https://github.com/vortex-rdf/vortex-rdf">Vortex-RDF</a> store, opened from a
 * {@code .vortex} file or built in memory, and queried in place by {@link Probe}s: patterns whose positions are free,
 * bound to <b>terms</b> (N-Triples spellings), for every layout, or bound to <b>term codes</b> (the store's own
 * integers), for a store with a term dictionary; each with what to keep of its match. Each read also takes a plain
 * pattern of four terms or four codes. {@link #serializeRdf} writes a {@code .vortex} file from an RDF file, and
 * {@link #fromRdf(byte[], String, List)} builds a store in memory from an RDF document.
 *
 * <p>A pattern has four positions, {@code (s, p, o, g)}; a {@code null} term is a free position. Terms are N-Triples
 * spellings ({@code <iri>}, {@code _:b0}, {@code "lit"@en}, {@code "3"^^<http://www.w3.org/2001/XMLSchema#integer>});
 * the default graph is the empty string {@code ""}, which is also how a pattern selects it.
 *
 * <p>A term code is a non-negative {@code long}; a negative one, such as {@link #NONE}, is a free position. A term the
 * store lacks has the code {@link #ABSENT}, which {@link TermDictionary#encode} answers and which matches nothing.
 * Codes are the ones the Python and JavaScript bindings call term codes. Which store has a dictionary is told by
 * {@link #dictionary()} ({@code dictionary} layout).
 *
 * <p>Failures are unchecked and typed by their cause: a malformed argument, a malformed term included (its message
 * names the position, as {@code pattern subject: ...}), raises {@link IllegalArgumentException}; a file that cannot be
 * opened, read or written raises {@link java.io.UncheckedIOException}; a call the store cannot serve, such as a code or
 * a keep on a store without a term dictionary, and any other failure of the native library raise
 * {@link VortexException}. A call given a {@link CancelToken} throws
 * {@link java.util.concurrent.CancellationException} once the token is cancelled.
 *
 * <p>Thread safe: any number of threads may query one store. {@link #close()} waits for the calls in progress and
 * later calls raise {@link IllegalStateException}. The native library is located as described in {@code Native}.
 */
public final class VortexRdfStore implements AutoCloseable {
	/** "No code": a free position of a pattern of codes ({@link Probe#ofCodes}), as is any negative code. */
	public static final long NONE = -1;

	/**
	 * The code of a term the store lacks: what {@link TermDictionary#encode} answers for one. Past every dictionary, so
	 * in a pattern or a keep it matches nothing.
	 */
	public static final long ABSENT = Long.MAX_VALUE;

	/** Bytes per row written by {@link #matchCodes(Probe, ByteBuffer, int)}: four longs. */
	public static final int ROW_BYTES = 32;

	/** The most rows {@link #iterateQuads} and {@link #matchCodeChunks} read at a time, unless told otherwise. */
	public static final int DEFAULT_BATCH_ROWS = 8_192;

	private final ReentrantReadWriteLock lock = new ReentrantReadWriteLock();
	/** The native store; 0 once {@link #close()} released it. Calls read it under {@link #lock}. */
	private volatile long handle;
	private final TermDictionary dictionary;
	/** The native streams of this store's open iterators, not the iterators, so a forgotten one can be collected. */
	private final Set<NativeStream> streams = ConcurrentHashMap.newKeySet();

	private VortexRdfStore(long handle) {
		this.handle = handle;
		this.dictionary = Native.hasDictionary(handle) ? new TermDictionary(this) : null;
	}

	/**
	 * Opens a store memory-mapped: the operating system's page cache holds what queries touch.
	 *
	 * @param file the {@code .vortex} file
	 * @return the open store
	 */
	public static VortexRdfStore open(Path file) {
		return open(file, false);
	}

	/**
	 * Opens a store; with {@code inMemory} the whole file is loaded and later queries do not read it again.
	 * A mapped file must not be modified while open: replace it by renaming a new file over it.
	 *
	 * @param file the {@code .vortex} file
	 * @param inMemory whether to load the whole file rather than map it
	 * @return the open store
	 */
	public static VortexRdfStore open(Path file, boolean inMemory) {
		Objects.requireNonNull(file, "file");
		return new VortexRdfStore(Native.open(file.toAbsolutePath().toString(), inMemory));
	}

	/**
	 * Builds a store in memory from an RDF document held in a string, in the {@code dictionary} layout. It is
	 * {@link #fromRdf(byte[], String, String, List, CancelToken)} of the string's UTF-8 with no cancel token, and fails
	 * as that does. Give the bytes where you have them: a string is encoded into an array of its own first.
	 *
	 * @param data the RDF document
	 * @param format its format, one of {@code "ntriples"}, {@code "nquads"}, {@code "turtle"}, {@code "trig"},
	 *            {@code "n3"}, {@code "rdfxml"} and {@code "jsonld"}
	 * @param indexes the secondary indexes to build, any of {@code "secondary-by-copy"} and
	 *            {@code "secondary-by-reference"}; none null
	 * @return the open store
	 * @throws IllegalArgumentException also if {@code data} has an unpaired surrogate, which UTF-8 cannot spell
	 */
	public static VortexRdfStore fromRdf(String data, String format, List<String> indexes) {
		Objects.requireNonNull(data, "data");
		if (!TermDictionary.hasUtf8(data)) {
			throw new IllegalArgumentException("data has an unpaired surrogate");
		}
		return fromRdf(data.getBytes(StandardCharsets.UTF_8), format, indexes);
	}

	/**
	 * Builds a store in memory from an RDF document, in the {@code dictionary} layout. It is
	 * {@link #fromRdf(byte[], String, String, List, CancelToken)} with no cancel token, and fails as that does.
	 *
	 * @param data the RDF document's bytes, in UTF-8
	 * @param format its format, one of {@code "ntriples"}, {@code "nquads"}, {@code "turtle"}, {@code "trig"},
	 *            {@code "n3"}, {@code "rdfxml"} and {@code "jsonld"}
	 * @param indexes the secondary indexes to build, any of {@code "secondary-by-copy"} and
	 *            {@code "secondary-by-reference"}; none null
	 * @return the open store
	 */
	public static VortexRdfStore fromRdf(byte[] data, String format, List<String> indexes) {
		return fromRdf(data, format, "dictionary", indexes, null);
	}

	/**
	 * Builds a store in memory from an RDF document, with no file in between. The store answers as the one
	 * {@link #open(Path, boolean)} loads whole from the file {@link #serializeRdf} writes of the same input, but for the
	 * labels of blank nodes the input leaves unnamed, and is closed the same way.
	 *
	 * <p>Build only from documents you trust: a few kilobytes of JSON-LD or RDF/XML made for it can end the JVM. An IRI
	 * must be absolute, or relative to a base the document names itself: any other is a parse error, but in JSON-LD, which
	 * leaves its statement out.
	 *
	 * <p>The build runs on the calling thread and reads {@code data} in place, so the array must not change until the call
	 * returns. It holds its memory outside the Java heap, within the budget {@link #serializeRdf} has. A document of up to
	 * a million quads or so leaves the disk alone, unless its terms outgrow the budget; what does not fit is sorted on
	 * disk, in the directory {@code VORTEX_RDF_SPILL_DIR} names or else the system's temporary one ({@code TMPDIR}, not
	 * {@code java.io.tmpdir}), and gone when the call returns.
	 *
	 * <p>The store stays outside the Java heap, and the budget does not bound it: under the {@code default} and
	 * {@code typed-object} layouts it holds its terms uncompressed, which reads faster and takes many times the memory of
	 * the same store loaded from its file.
	 *
	 * <p>A cancel stops the build at the next quad while it reads its input; a JSON-LD document that is one object gives
	 * its first quad once all of it is parsed. Then the build sorts what it read and lays the store out, and stops once
	 * that is done.
	 *
	 * @param data the RDF document's bytes, in UTF-8
	 * @param format its format, one of {@code "ntriples"}, {@code "nquads"}, {@code "turtle"}, {@code "trig"},
	 *            {@code "n3"}, {@code "rdfxml"} and {@code "jsonld"}
	 * @param layout the column layout, one of {@code "dictionary"}, {@code "default"} and {@code "typed-object"}
	 * @param indexes the secondary indexes to build, any of {@code "secondary-by-copy"} and
	 *            {@code "secondary-by-reference"}; none null
	 * @param cancel the token that stops the build, or {@code null} for none
	 * @return the open store
	 * @throws IllegalArgumentException if a name is unknown, or {@code VORTEX_RDF_BUILD_MEMORY} is no size or too small
	 *             for the build
	 * @throws java.io.UncheckedIOException if what does not fit in memory cannot be sorted on disk
	 * @throws VortexException if the input does not parse
	 * @throws java.util.concurrent.CancellationException if {@code cancel} is cancelled before the store is built
	 */
	public static VortexRdfStore fromRdf(byte[] data, String format, String layout, List<String> indexes,
			CancelToken cancel) {
		Objects.requireNonNull(data, "data");
		Objects.requireNonNull(format, "format");
		Objects.requireNonNull(layout, "layout");
		String[] names = List.copyOf(indexes).toArray(new String[0]);
		long token = CancelToken.handle(cancel);
		try {
			return new VortexRdfStore(Native.fromRdf(data, format, layout, names, token));
		} finally {
			Reference.reachabilityFence(cancel);
		}
	}

	/**
	 * Writes an RDF file as a {@code .vortex} file, which {@link #open(Path)} opens: of the {@code dictionary} layout,
	 * its input read in the format the file's extension names. It is
	 * {@link #serializeRdf(Path, Path, String, String, List, CancelToken)} with no format given and no cancel token,
	 * and fails as that does.
	 *
	 * @param input the RDF file
	 * @param output the {@code .vortex} file to write
	 * @param indexes the secondary indexes to write, any of {@code "secondary-by-copy"} and
	 *            {@code "secondary-by-reference"}; none null
	 */
	public static void serializeRdf(Path input, Path output, List<String> indexes) {
		serializeRdf(input, output, null, "dictionary", indexes, null);
	}

	/**
	 * Writes an RDF file as a {@code .vortex} file, which {@link #open(Path)} opens. The file is the one the command line
	 * and the Python bindings write of the same input and options, but for the labels of blank nodes the input leaves
	 * unnamed, which every parse draws anew.
	 *
	 * <p>The store is written beside {@code output} and renamed into place once it is whole, so a build that fails or is
	 * cancelled leaves no partial file, and a store already there as it was. The build runs on the calling thread and
	 * holds its memory outside the Java heap, within a budget of 1 GiB or what the environment variable
	 * {@code VORTEX_RDF_BUILD_MEMORY} sets; what does not fit is sorted on disk, beside {@code output} or in the
	 * directory {@code VORTEX_RDF_SPILL_DIR} names. A JSON-LD document that is one object, rather than an array of
	 * nodes, comes on top of the budget: the parser holds all of it before it gives the first quad.
	 *
	 * <p>A cancel stops the build at the next quad while it reads its input, and at the next wait while it writes the
	 * store. Between the two it sorts what it read, and stops once that is done.
	 *
	 * @param input the RDF file
	 * @param output the {@code .vortex} file to write
	 * @param format the input's format, one of {@code "ntriples"}, {@code "nquads"}, {@code "turtle"}, {@code "trig"},
	 *            {@code "n3"}, {@code "rdfxml"} and {@code "jsonld"}, or {@code null} for the one its extension names
	 * @param layout the column layout, one of {@code "dictionary"}, {@code "default"} and {@code "typed-object"}
	 * @param indexes the secondary indexes to write, any of {@code "secondary-by-copy"} and
	 *            {@code "secondary-by-reference"}; none null
	 * @param cancel the token that stops the build, or {@code null} for none
	 * @throws IllegalArgumentException if a name is unknown, no format is given and the extension names none, or
	 *             {@code VORTEX_RDF_BUILD_MEMORY} is no size or too small for the build
	 * @throws java.io.UncheckedIOException if a file cannot be read or written
	 * @throws VortexException if the input does not parse
	 * @throws java.util.concurrent.CancellationException if {@code cancel} is cancelled before the store is written
	 */
	public static void serializeRdf(Path input, Path output, String format, String layout, List<String> indexes,
			CancelToken cancel) {
		Objects.requireNonNull(input, "input");
		Objects.requireNonNull(output, "output");
		Objects.requireNonNull(layout, "layout");
		String[] names = List.copyOf(indexes).toArray(new String[0]);
		long token = CancelToken.handle(cancel);
		try {
			Native.serializeRdf(input.toAbsolutePath().toString(), output.toAbsolutePath().toString(), format, layout,
					names, token);
		} finally {
			Reference.reachabilityFence(cancel);
		}
	}

	/** {@code call}'s answer for the open store's handle, the store held open until it returns. */
	<T> T call(LongFunction<T> call) {
		long h = enter();
		try {
			return call.apply(h);
		} finally {
			lock.readLock().unlock();
		}
	}

	/** {@link #call} of a {@code long} answer. */
	long callLong(LongUnaryOperator call) {
		long h = enter();
		try {
			return call.applyAsLong(h);
		} finally {
			lock.readLock().unlock();
		}
	}

	/** {@link #call} of an {@code int} answer. */
	int callInt(LongToIntFunction call) {
		long h = enter();
		try {
			return call.applyAsInt(h);
		} finally {
			lock.readLock().unlock();
		}
	}

	/** The handle, read-locked: the caller unlocks. */
	private long enter() {
		lock.readLock().lock();
		if (handle == 0) {
			lock.readLock().unlock();
			throw new IllegalStateException("the store is closed");
		}
		return handle;
	}

	/**
	 * Closes the store, after the calls in progress, and frees its open iterators' native streams; closing twice is
	 * harmless.
	 */
	@Override
	public void close() {
		lock.writeLock().lock();
		try {
			if (handle != 0) {
				try {
					// Freeing a stream removes it from the set, which the iteration tolerates.
					for (NativeStream stream : streams) {
						stream.free();
					}
				} finally {
					// Cleared first, so a native close that fails is never retried on a store already released.
					long freed = handle;
					handle = 0;
					Native.close(freed);
				}
			}
		} finally {
			lock.writeLock().unlock();
		}
	}

	/** Whether {@link #close()} has released the store: an iterator that has not ended refuses to go on. */
	boolean isClosed() {
		return handle == 0;
	}

	/** The native stream {@code open} opens on the open store's handle, tracked for {@link #close()} to free. */
	private NativeStream openStream(LongUnaryOperator open) {
		return call(h -> {
			NativeStream stream = new NativeStream(this, open.applyAsLong(h));
			streams.add(stream);
			return stream;
		});
	}

	/** Stops tracking a freed native stream. */
	void forget(NativeStream stream) {
		streams.remove(stream);
	}

	/** {@return the number of quads} */
	public long size() {
		return callLong(Native::size);
	}

	/** {@return the column layout: {@code "dictionary"}, {@code "default"} or {@code "typed-object"}} */
	public String layout() {
		return call(Native::layout);
	}

	/**
	 * {@return the secondary indexes the store carries: {@code "secondary-by-copy"}, {@code "secondary-by-reference"}}
	 */
	public List<String> indexes() {
		return List.of(call(Native::indexes));
	}

	/**
	 * vortex-rdf's work counters by name, cumulative in this process: the encoded search's (the chunk leaves
	 * searched encoded or decoded, resident probes, gathers, shared canonical decodes and equality-scan binds), then a
	 * located run's zone decisions, each also by the number of values. They count only with
	 * {@code VORTEX_RDF_COUNTERS=1} set when the native library loads; otherwise every value is 0. Meant for
	 * measurements, not for applications.
	 *
	 * @return each counter's value by name, in an unmodifiable map
	 */
	public static Map<String, Long> engineCounters() {
		String[] names = Native.engineCounterNames();
		long[] values = Native.engineCounters();
		Map<String, Long> counters = new LinkedHashMap<>();
		for (int i = 0; i < names.length; i++) {
			counters.put(names[i], values[i]);
		}
		return Collections.unmodifiableMap(counters);
	}

	/** {@return the term dictionary, present for a store of the {@code dictionary} layout} */
	public Optional<TermDictionary> dictionary() {
		return Optional.ofNullable(dictionary);
	}

	// ---- reads ----

	/**
	 * {@return the number of rows a probe keeps of its match, within its window, counted without reading any term}
	 * {@code count(probe.limit(1))} tells whether any quad matches.
	 *
	 * @param probe the pattern and what to keep of its match
	 */
	public long count(Probe probe) {
		return count(probe, null);
	}

	/**
	 * {@return {@link #count(Probe)}, counted racing a cancel token}
	 *
	 * @param probe the pattern and what to keep of its match
	 * @param cancel the token the count races, or {@code null} for none
	 * @throws java.util.concurrent.CancellationException if {@code cancel} is cancelled before the count is
	 */
	public long count(Probe probe, CancelToken cancel) {
		String[] terms = probe.terms();
		long[] narrowing = probe.narrowing();
		long token = CancelToken.handle(cancel);
		try {
			return callLong(h -> Native.count(h, terms, probe.code(0), probe.code(1), probe.code(2), probe.code(3),
					narrowing, token));
		} finally {
			Reference.reachabilityFence(cancel);
		}
	}

	/**
	 * {@return what the store promises about a probe's view before reading it: a hint of the rows it keeps of its match,
	 * within its window, and of the distinct terms at each position} The view is the one {@link #count(Probe)} counts,
	 * built as Rust chains a match, its keeps and its window: its terms are looked up, and a keep that waits for a read,
	 * such as one only a scan over the rows answers, leaves the rows before it as the bound of the count, as a filter
	 * still to test them does; a window runs waiting keeps and filters only as far as its last row. Building the view is
	 * that chain's work, so a keep that runs, or a window over a keep or filter that waits, costs about what
	 * {@link #count(Probe)} does for the same probe. A position the store knows nothing of has no hint. A view whose
	 * match binds a predicate, on a Dictionary store with predicate counts (docs/file-format.md §3.2), as every one this
	 * version builds has, holds the hints of its subjects and objects: exact while its row count is exact and is every
	 * quad with that predicate, otherwise bounds, the lesser of the predicate's counts and the view's row bound.
	 *
	 * @param probe the pattern and what to keep of its match
	 */
	public ViewStatistics viewStatistics(Probe probe) {
		return viewStatistics(probe, null);
	}

	/**
	 * {@return {@link #viewStatistics(Probe)}, built racing a cancel token}
	 *
	 * @param probe the pattern and what to keep of its match
	 * @param cancel the token the call races, or {@code null} for none
	 * @throws java.util.concurrent.CancellationException if {@code cancel} is cancelled before the statistics are built
	 */
	public ViewStatistics viewStatistics(Probe probe, CancelToken cancel) {
		String[] terms = probe.terms();
		long[] narrowing = probe.narrowing();
		long token = CancelToken.handle(cancel);
		long[] longs;
		try {
			longs = call(h -> Native.viewStatistics(h, terms, probe.code(0), probe.code(1), probe.code(2), probe.code(3),
					narrowing, token));
		} finally {
			Reference.reachabilityFence(cancel);
		}
		return ViewStatistics.of(longs);
	}

	/**
	 * {@return each probe's {@link #count(Probe)}, in their order} Every probe is checked before any is counted. Each
	 * is then counted as a task of its own, so the probes spread over the library's threads and a file store overlaps
	 * their reads, with at most a lookahead of them running at a time: twice the machine's processors, and at least 64
	 * ({@link #countMany(List, int, CancelToken)} sets it). The first probe in their order whose count fails throws, and
	 * the probes after it are dropped.
	 *
	 * @param probes the probes; none null
	 */
	public long[] countMany(List<Probe> probes) {
		return countMany(probes, null);
	}

	/**
	 * {@return {@link #countMany(List)}, the batch counted as one read racing a cancel token}
	 *
	 * @param probes the probes; none null
	 * @param cancel the token the batch races, or {@code null} for none; a cancel drops every probe in flight
	 * @throws java.util.concurrent.CancellationException if {@code cancel} is cancelled before every probe is counted
	 */
	public long[] countMany(List<Probe> probes, CancelToken cancel) {
		return countBatch(probes, 0, cancel);
	}

	/**
	 * {@return {@link #countMany(List, CancelToken)} with at most {@code lookahead} probes running at a time} A probe's
	 * count waiting for an earlier one to be taken holds its place in that window, so at most that many probes are
	 * running or counted and not yet taken at once.
	 *
	 * @param probes the probes; none null
	 * @param lookahead the most probes running at a time, at least 1
	 * @param cancel the token the batch races, or {@code null} for none
	 * @throws java.util.concurrent.CancellationException if {@code cancel} is cancelled before every probe is counted
	 */
	public long[] countMany(List<Probe> probes, int lookahead, CancelToken cancel) {
		if (lookahead < 1) {
			throw new IllegalArgumentException(
					"lookahead must be at least 1: the probes a batch keeps in flight, and the answers it keeps waiting");
		}
		return countBatch(probes, lookahead, cancel);
	}

	/** {@link #countMany(List, int, CancelToken)} with the library's default lookahead for 0. */
	private long[] countBatch(List<Probe> probes, int lookahead, CancelToken cancel) {
		List<Probe> checked = List.copyOf(probes);
		String[] terms = Probe.terms(checked);
		long[] specs = Probe.specs(checked);
		long token = CancelToken.handle(cancel);
		long[] counts;
		try {
			counts = call(h -> Native.countMany(h, terms, specs, lookahead, token));
		} finally {
			Reference.reachabilityFence(cancel);
		}
		if (counts.length != checked.size()) {
			throw new VortexException(
					"countMany: " + counts.length + " counts answered for " + checked.size() + " probes");
		}
		return counts;
	}

	/**
	 * {@return the rows a probe keeps of its match, within its window, as {@code {s, p, o, g}} spellings, in the match's
	 * order: base row order ({@code (s, p, o, g)}) except on a pattern a {@code secondary-by-copy} index serves, read in
	 * that index's order, but where a set of subjects it keeps is located in the base, read in base order} The rows of
	 * {@link #iterateQuads(Probe)}, read in one go, which takes a short match faster than a read by chunks; read a long
	 * one with {@code iterateQuads}, which holds a chunk at a time.
	 *
	 * @param probe the pattern and what to keep of its match
	 */
	public List<String[]> quads(Probe probe) {
		return quads(probe, Payload.CHUNK_ROWS, Payload.CHUNK_BYTES, Payload.LARGE_TERM);
	}

	/**
	 * {@link #quads(Probe)} with the chunk limits the rows cross in, which tests set small to cut every chunk. The read's
	 * stream lives within this call: freed before it returns or throws.
	 */
	List<String[]> quads(Probe probe, int chunkRows, int chunkBytes, int largeTerm) {
		String[] terms = probe.terms();
		long[] narrowing = probe.narrowing();
		return call(h -> {
			Object[] first = Native.quadsOpen(h, terms, probe.code(0), probe.code(1), probe.code(2), probe.code(3),
					narrowing, chunkRows, chunkBytes, largeTerm);
			long stream = Payload.stream(first);
			try {
				List<String[]> rows = new ArrayList<>(Payload.rows(first));
				Payload.addQuads(first, rows);
				Object[] next;
				while (stream != 0 && (next = Native.termStreamNext(stream)) != null) {
					Payload.addQuads(next, rows);
				}
				return rows;
			} finally {
				if (stream != 0) {
					Native.streamClose(stream);
				}
			}
		});
	}

	/**
	 * {@link #iterateQuads(Probe, int)} {@link #DEFAULT_BATCH_ROWS} rows at a time.
	 *
	 * @param probe the pattern and what to keep of its match
	 * @return an iterator over the rows kept; close it, or drain it, when done
	 */
	public QuadIterator iterateQuads(Probe probe) {
		return iterateQuads(probe, DEFAULT_BATCH_ROWS);
	}

	/**
	 * The rows a probe keeps of its match, within its window, read at most {@code batchRows} rows at a time: the rows of
	 * {@link #quads(Probe)} in its order. The probe is checked and matched now; the rows are read as the iterator is
	 * pulled. Close the iterator, or drain it, when done.
	 *
	 * @param probe the pattern and what to keep of its match
	 * @param batchRows the most rows read at a time, at least 1
	 * @return an iterator over the rows kept
	 */
	public QuadIterator iterateQuads(Probe probe, int batchRows) {
		return iterateQuads(probe, batchRows, null);
	}

	/**
	 * {@link #iterateQuads(Probe, int)} racing a cancel token: the match, and the read of each chunk. Once the token is
	 * cancelled, the iterator's next read of a chunk throws, and the iteration ends there.
	 *
	 * @param probe the pattern and what to keep of its match
	 * @param batchRows the most rows read at a time, at least 1
	 * @param cancel the token the reads race, or {@code null} for none
	 * @return an iterator over the rows kept
	 * @throws java.util.concurrent.CancellationException if {@code cancel} is cancelled before the match is
	 */
	public QuadIterator iterateQuads(Probe probe, int batchRows, CancelToken cancel) {
		checkBatchRows(batchRows);
		String[] terms = probe.terms();
		long[] narrowing = probe.narrowing();
		long token = CancelToken.handle(cancel);
		try {
			return new QuadIterator(openStream(h -> Native.termStreamOpen(h, terms, probe.code(0), probe.code(1),
					probe.code(2), probe.code(3), narrowing, batchRows, Payload.CHUNK_ROWS, Payload.CHUNK_BYTES,
					Payload.LARGE_TERM, token)));
		} finally {
			Reference.reachabilityFence(cancel);
		}
	}

	/**
	 * {@link #matchCodeChunks(Probe, int)} {@link #DEFAULT_BATCH_ROWS} rows at a time.
	 *
	 * @param probe the pattern and what to keep of its match
	 * @return the codes of the rows kept, a chunk at a time; close them, or drain them, when done
	 */
	public CodeChunks matchCodeChunks(Probe probe) {
		return matchCodeChunks(probe, DEFAULT_BATCH_ROWS);
	}

	/**
	 * The rows a probe keeps of its match, within its window, as their codes, read at most {@code batchRows} rows at a
	 * time: the rows of {@link #matchCodes(Probe, ByteBuffer, int)} in its order, base row order except on a pattern a
	 * {@code secondary-by-copy} index serves, read in that index's order, but where a set of subjects it keeps is
	 * located in the base, read in base order. Each row is read once, the chunks holding their place in the match until
	 * they are closed: read a long match this way rather than paging {@code matchCodes} through it, whose every call
	 * finds its window anew. Needs a store with a term dictionary. Close the chunks, or drain them, when done.
	 *
	 * @param probe the pattern and what to keep of its match
	 * @param batchRows the most rows read at a time, at least 1
	 * @return the codes of the rows kept, a chunk at a time
	 */
	public CodeChunks matchCodeChunks(Probe probe, int batchRows) {
		return matchCodeChunks(probe, batchRows, null);
	}

	/**
	 * {@link #matchCodeChunks(Probe, int)} racing a cancel token: the match, and the read of each chunk. Once the token
	 * is cancelled, the chunks' next read of a chunk throws, and the read ends there.
	 *
	 * @param probe the pattern and what to keep of its match
	 * @param batchRows the most rows read at a time, at least 1
	 * @param cancel the token the reads race, or {@code null} for none
	 * @return the codes of the rows kept, a chunk at a time
	 * @throws java.util.concurrent.CancellationException if {@code cancel} is cancelled before the match is
	 */
	public CodeChunks matchCodeChunks(Probe probe, int batchRows, CancelToken cancel) {
		checkBatchRows(batchRows);
		String[] terms = probe.terms();
		long[] narrowing = probe.narrowing();
		long token = CancelToken.handle(cancel);
		try {
			return new CodeChunks(openStream(h -> Native.codeStreamOpen(h, terms, probe.code(0), probe.code(1),
					probe.code(2), probe.code(3), narrowing, batchRows, token)));
		} finally {
			Reference.reachabilityFence(cancel);
		}
	}

	/**
	 * Writes the rows a probe keeps of its match, within its window, at most {@code maxRows} of them, as
	 * {@code (s, p, o, g)} codes of eight bytes each ({@link #ROW_BYTES} per row), from the start of {@code out} (its
	 * position and limit are neither read nor changed), and returns the rows written. Needs a store with a term
	 * dictionary. Each call finds its window anew, reading the match's rows before it again (on a match whose rows are
	 * checked against a bound position, as a bound graph after a free one is, checking them): paging a long match this
	 * way reads it again for every page, where {@link #matchCodeChunks(Probe, int)} reads it once.
	 *
	 * @param probe the pattern and what to keep of its match
	 * @param out a writable direct buffer in native byte order
	 *            ({@code ByteBuffer.allocateDirect(n).order(ByteOrder.nativeOrder())}) of at least
	 *            {@code maxRows * ROW_BYTES} bytes; reuse one across calls
	 * @param maxRows the most rows to write, not negative
	 * @return the number of rows written
	 */
	public int matchCodes(Probe probe, ByteBuffer out, int maxRows) {
		return matchCodes(probe, out, maxRows, null);
	}

	/**
	 * {@link #matchCodes(Probe, ByteBuffer, int)} read racing a cancel token.
	 *
	 * @param probe the pattern and what to keep of its match
	 * @param out a writable direct buffer in native byte order of at least {@code maxRows * ROW_BYTES} bytes
	 * @param maxRows the most rows to write, not negative
	 * @param cancel the token the read races, or {@code null} for none
	 * @return the number of rows written
	 * @throws java.util.concurrent.CancellationException if {@code cancel} is cancelled before the read is done
	 */
	public int matchCodes(Probe probe, ByteBuffer out, int maxRows, CancelToken cancel) {
		checkCodeBuffer(out, maxRows);
		if (maxRows < 0) {
			throw new IllegalArgumentException("maxRows must not be negative");
		}
		String[] terms = probe.terms();
		long[] narrowing = probe.narrowing();
		long token = CancelToken.handle(cancel);
		try {
			return callInt(h -> Native.matchCodes(h, terms, probe.code(0), probe.code(1), probe.code(2), probe.code(3),
					narrowing, out, maxRows, token));
		} finally {
			Reference.reachabilityFence(cancel);
		}
	}

	private static void checkBatchRows(int batchRows) {
		if (batchRows < 1) {
			throw new IllegalArgumentException("batchRows must be at least 1");
		}
	}

	/**
	 * {@return the least and the greatest code a position holds over a probe's rows, those it keeps of its match, within
	 * its window; empty where it keeps none} They are those of the codes {@link #matchCodes} writes at that position. A
	 * position the pattern binds holds one code, so the probe is only counted, as far as its first row; a run found by
	 * binary search, with nothing left to check and ascending in the position, is read at its two ends; otherwise the
	 * position's codes are passed over. Needs a {@code dictionary} store.
	 *
	 * @param probe the pattern and what to keep of its match
	 * @param position the position whose codes to bound
	 * @throws VortexException on a store without a dictionary
	 */
	public Optional<CodeBounds> matchCodeBounds(Probe probe, Probe.Position position) {
		return matchCodeBounds(probe, position, null);
	}

	/**
	 * {@return {@link #matchCodeBounds(Probe, Probe.Position)}, read racing a cancel token}
	 *
	 * @param probe the pattern and what to keep of its match
	 * @param position the position whose codes to bound
	 * @param cancel the token the call races, or {@code null} for none
	 * @throws VortexException on a store without a dictionary
	 * @throws java.util.concurrent.CancellationException if {@code cancel} is cancelled before the call, while the call
	 * waits for data, or, on file, between blocks of 65,536 matching rows of a pass; on a store in memory the read runs
	 * in one step, so a cancel stops it only before it starts
	 */
	public Optional<CodeBounds> matchCodeBounds(Probe probe, Probe.Position position, CancelToken cancel) {
		int column = position.ordinal();
		String[] terms = probe.terms();
		long[] narrowing = probe.narrowing();
		long token = CancelToken.handle(cancel);
		long[] longs;
		try {
			longs = call(h -> Native.matchCodeBounds(h, terms, probe.code(0), probe.code(1), probe.code(2),
					probe.code(3), narrowing, column, token));
		} finally {
			Reference.reachabilityFence(cancel);
		}
		return CodeBounds.of(longs);
	}

	/**
	 * {@return the distinct codes a position holds over a probe's rows, ascending, each beside the number of rows holding
	 * it; none where the probe keeps no row} They count the codes {@link #matchCodes} writes at that position, so a sum
	 * over the position is each code's value times its count. A position the pattern binds holds one code, so the probe
	 * is only counted; a sorted run with nothing left to check that ascends in the position and holds many rows a code
	 * is searched for where each code ends; otherwise the position's codes are passed over, in memory that follows the
	 * distinct codes. Needs a {@code dictionary} store.
	 *
	 * @param probe the pattern and what to keep of its match
	 * @param position the position whose codes to count
	 * @throws VortexException on a store without a dictionary
	 */
	public ValueCounts matchValueCounts(Probe probe, Probe.Position position) {
		return matchValueCounts(probe, position, null);
	}

	/**
	 * {@return {@link #matchValueCounts(Probe, Probe.Position)}, read racing a cancel token}
	 *
	 * @param probe the pattern and what to keep of its match
	 * @param position the position whose codes to count
	 * @param cancel the token the call races, or {@code null} for none
	 * @throws VortexException on a store without a dictionary
	 * @throws java.util.concurrent.CancellationException if {@code cancel} is cancelled before the call, while the call
	 * waits for data, or, on file, between blocks of 65,536 matching rows of a pass, or of the codes whose searches
	 * cost as much; on a store in memory the read runs in one step, so a cancel stops it only before it starts
	 */
	public ValueCounts matchValueCounts(Probe probe, Probe.Position position, CancelToken cancel) {
		int column = position.ordinal();
		String[] terms = probe.terms();
		long[] narrowing = probe.narrowing();
		long token = CancelToken.handle(cancel);
		long[][] answer;
		try {
			answer = call(h -> Native.matchValueCounts(h, terms, probe.code(0), probe.code(1), probe.code(2),
					probe.code(3), narrowing, column, token));
		} finally {
			Reference.reachabilityFence(cancel);
		}
		return new ValueCounts(answer[0], answer[1]);
	}

	// ---- the same reads of a pattern: of terms, or of codes ----

	/**
	 * {@return {@link #count(Probe)} of {@link Probe#of}{@code (s, p, o, g)}}
	 *
	 * @param s the subject, or {@code null} for any
	 * @param p the predicate, or {@code null} for any
	 * @param o the object, or {@code null} for any
	 * @param g the graph, {@code ""} for the default graph, or {@code null} for any
	 */
	public long count(String s, String p, String o, String g) {
		return count(Probe.of(s, p, o, g));
	}

	/**
	 * {@return {@link #viewStatistics(Probe)} of {@link Probe#of}{@code (s, p, o, g)}}
	 *
	 * @param s the subject, or {@code null} for any
	 * @param p the predicate, or {@code null} for any
	 * @param o the object, or {@code null} for any
	 * @param g the graph, {@code ""} for the default graph, or {@code null} for any
	 */
	public ViewStatistics viewStatistics(String s, String p, String o, String g) {
		return viewStatistics(Probe.of(s, p, o, g));
	}

	/**
	 * {@return {@link #quads(Probe)} of {@link Probe#of}{@code (s, p, o, g)}}
	 *
	 * @param s the subject, or {@code null} for any
	 * @param p the predicate, or {@code null} for any
	 * @param o the object, or {@code null} for any
	 * @param g the graph, {@code ""} for the default graph, or {@code null} for any
	 */
	public List<String[]> quads(String s, String p, String o, String g) {
		return quads(Probe.of(s, p, o, g));
	}

	/**
	 * {@link #iterateQuads(Probe)} of {@link Probe#of}{@code (s, p, o, g)}.
	 *
	 * @param s the subject, or {@code null} for any
	 * @param p the predicate, or {@code null} for any
	 * @param o the object, or {@code null} for any
	 * @param g the graph, {@code ""} for the default graph, or {@code null} for any
	 * @return an iterator over the matching quads; close it, or drain it, when done
	 */
	public QuadIterator iterateQuads(String s, String p, String o, String g) {
		return iterateQuads(Probe.of(s, p, o, g));
	}

	/**
	 * {@link #iterateQuads(Probe, int)} of {@link Probe#of}{@code (s, p, o, g)}.
	 *
	 * @param s the subject, or {@code null} for any
	 * @param p the predicate, or {@code null} for any
	 * @param o the object, or {@code null} for any
	 * @param g the graph, {@code ""} for the default graph, or {@code null} for any
	 * @param batchRows the most rows read at a time, at least 1
	 * @return an iterator over the matching quads; close it, or drain it, when done
	 */
	public QuadIterator iterateQuads(String s, String p, String o, String g, int batchRows) {
		return iterateQuads(Probe.of(s, p, o, g), batchRows);
	}

	/**
	 * {@return {@link #count(Probe)} of {@link Probe#ofCodes}{@code (s, p, o, g)}} With every position free it is the
	 * store's size, on every layout.
	 *
	 * @param s the subject's code, or negative (such as {@link #NONE}) for any
	 * @param p the predicate's code, or negative for any
	 * @param o the object's code, or negative for any
	 * @param g the graph's code, or negative for any
	 */
	public long countCodes(long s, long p, long o, long g) {
		return count(Probe.ofCodes(s, p, o, g));
	}

	/**
	 * {@link #matchCodeChunks(Probe)} of {@link Probe#ofCodes}{@code (s, p, o, g)}.
	 *
	 * @param s the subject's code, or negative (such as {@link #NONE}) for any
	 * @param p the predicate's code, or negative for any
	 * @param o the object's code, or negative for any
	 * @param g the graph's code, or negative for any
	 * @return the matching quads' codes, a chunk at a time; close them, or drain them, when done
	 */
	public CodeChunks matchCodeChunks(long s, long p, long o, long g) {
		return matchCodeChunks(s, p, o, g, DEFAULT_BATCH_ROWS);
	}

	/**
	 * {@link #matchCodeChunks(Probe, int)} of {@link Probe#ofCodes}{@code (s, p, o, g)}.
	 *
	 * @param s the subject's code, or negative (such as {@link #NONE}) for any
	 * @param p the predicate's code, or negative for any
	 * @param o the object's code, or negative for any
	 * @param g the graph's code, or negative for any
	 * @param batchRows the most rows read at a time, at least 1
	 * @return the matching quads' codes, a chunk at a time; close them, or drain them, when done
	 */
	public CodeChunks matchCodeChunks(long s, long p, long o, long g, int batchRows) {
		return matchCodeChunks(Probe.ofCodes(s, p, o, g), batchRows);
	}

	/**
	 * {@link #matchCodes(Probe, ByteBuffer, int)} of {@link Probe#ofCodes}{@code (s, p, o, g)} after {@code offset}
	 * rows of its match.
	 *
	 * @param s the subject's code, or negative (such as {@link #NONE}) for any
	 * @param p the predicate's code, or negative for any
	 * @param o the object's code, or negative for any
	 * @param g the graph's code, or negative for any
	 * @param offset the rows of the match to skip, not negative
	 * @param out a writable direct buffer in native byte order of at least {@code maxRows * ROW_BYTES} bytes
	 * @param maxRows the most rows to write, not negative
	 * @return the number of rows written
	 */
	public int matchCodes(long s, long p, long o, long g, long offset, ByteBuffer out, int maxRows) {
		return matchCodes(Probe.ofCodes(s, p, o, g).offset(offset), out, maxRows);
	}

	/** Refuses a buffer codes cannot be written into: not writable, direct and native-order, or under maxRows rows. */
	static void checkCodeBuffer(ByteBuffer out, int maxRows) {
		Objects.requireNonNull(out, "out");
		if (!out.isDirect() || out.isReadOnly() || out.order() != ByteOrder.nativeOrder()
				|| out.capacity() < (long) maxRows * ROW_BYTES) {
			throw new IllegalArgumentException("out must be a writable, direct, native-order buffer of at least maxRows * "
					+ ROW_BYTES + " bytes");
		}
	}
}
