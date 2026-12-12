package org.vortexrdf;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CancellationException;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * Reads raced with a {@link CancelToken}: a cancelled token refuses a read before it reads, a cancel stops an
 * iteration at its next chunk and ends it, and a token never cancelled changes no answer.
 */
class CancelTokenTest {
	/** Room for every row of the fixtures' matches. */
	private static final int ROWS = 4096;

	private static final Probe ALL = Probe.of(null, null, null, null);

	@BeforeAll
	static void loadOracle() throws IOException {
		VortexRdfStoreTest.loadOracle();
	}

	private static ByteBuffer rowBuffer() {
		return ByteBuffer.allocateDirect(ROWS * VortexRdfStore.ROW_BYTES).order(ByteOrder.nativeOrder());
	}

	/** Every row an iterator yields, tab-joined, in its order. */
	private static List<String> drained(QuadIterator rows) {
		List<String> keys = new ArrayList<>();
		try (rows) {
			rows.forEachRemaining(row -> keys.add(VortexRdfStoreTest.key(row)));
		}
		return keys;
	}

	/** Every row of a read of codes, {@code rows} at a time, as its four codes, in its order. */
	private static List<String> drained(CodeChunks chunks, int rows) {
		ByteBuffer out = rowBuffer();
		List<String> codes = new ArrayList<>();
		try (chunks) {
			for (int n; (n = chunks.next(out, rows)) > 0;) {
				codes.addAll(written(out, n));
			}
		}
		return codes;
	}

	/** The first {@code n} rows written into {@code out}, each as its four codes. */
	private static List<String> written(ByteBuffer out, int n) {
		List<String> codes = new ArrayList<>();
		for (int row = 0; row < n; row++) {
			int at = row * VortexRdfStore.ROW_BYTES;
			codes.add(out.getLong(at) + " " + out.getLong(at + 8) + " " + out.getLong(at + 16) + " "
					+ out.getLong(at + 24));
		}
		return codes;
	}

	@Test
	void aTokenIsCancelledOnceAndForAll() {
		CancelToken token = new CancelToken();
		assertFalse(token.isCancelled());
		token.cancel();
		assertTrue(token.isCancelled());
		token.cancel();
		assertTrue(token.isCancelled());
	}

	@Test
	void aCancelledTokenRefusesEveryReadBeforeItReads() {
		CancelToken token = new CancelToken();
		token.cancel();
		for (boolean inMemory : new boolean[] { false, true }) {
			try (VortexRdfStore store = VortexRdfStoreTest.open("dictionary", inMemory)) {
				assertThrows(CancellationException.class, () -> store.count(ALL, token));
				assertThrows(CancellationException.class, () -> store.countMany(List.of(ALL, ALL), token));
				assertThrows(CancellationException.class, () -> store.countMany(List.of(ALL), 1, token));
				assertThrows(CancellationException.class, () -> store.iterateQuads(ALL, 1, token));
				assertThrows(CancellationException.class, () -> store.matchCodeChunks(ALL, 1, token));
				assertThrows(CancellationException.class, () -> store.matchCodes(ALL, rowBuffer(), ROWS, token));
			}
		}
		assertEquals(0, Native.openHandles());
	}

	@Test
	void aTokenNeverCancelledChangesNoAnswer() {
		String[] first = VortexRdfStoreTest.quads.get(0);
		Probe subject = Probe.of(first[0], null, null, null);
		List<Probe> probes = List.of(ALL, subject, ALL.limit(3), subject.offset(1), ALL.offset(1).limit(2));
		for (String name : new String[] { "dictionary", "copy", "reference" }) {
			for (boolean inMemory : new boolean[] { false, true }) {
				String tag = name + (inMemory ? " in memory" : " on file");
				try (VortexRdfStore store = VortexRdfStoreTest.open(name, inMemory)) {
					CancelToken token = new CancelToken();
					long[] counts = store.countMany(probes);
					assertArrayEquals(counts, store.countMany(probes, token), tag);
					assertArrayEquals(counts, store.countMany(probes, null), tag);
					for (int lookahead : new int[] { 1, 2, 64 }) {
						assertArrayEquals(counts, store.countMany(probes, lookahead, token), tag + " " + lookahead);
					}
					for (int i = 0; i < probes.size(); i++) {
						assertEquals(store.count(probes.get(i)), counts[i], tag + " probe " + i);
						assertEquals(counts[i], store.count(probes.get(i), token), tag + " probe " + i);
					}
					assertEquals(drained(store.iterateQuads(ALL, 7)), drained(store.iterateQuads(ALL, 7, token)), tag);
					assertEquals(drained(store.matchCodeChunks(ALL, 7), 5),
							drained(store.matchCodeChunks(ALL, 7, token), 5), tag);
					ByteBuffer plain = rowBuffer();
					ByteBuffer raced = rowBuffer();
					int n = store.matchCodes(subject, plain, ROWS);
					assertEquals(n, store.matchCodes(subject, raced, ROWS, token), tag);
					assertEquals(written(plain, n), written(raced, n), tag);
					assertFalse(token.isCancelled());
				}
			}
		}
		assertEquals(0, Native.openHandles());
	}

	@Test
	void aCancelEndsAnIterationAtItsNextChunk() {
		for (boolean inMemory : new boolean[] { false, true }) {
			try (VortexRdfStore store = VortexRdfStoreTest.open("dictionary", inMemory)) {
				CancelToken quadsToken = new CancelToken();
				QuadIterator rows = store.iterateQuads(ALL, 1, quadsToken);
				assertTrue(rows.hasNext());
				rows.next();
				quadsToken.cancel();
				assertThrows(CancellationException.class, rows::hasNext);
				assertEquals(0, Native.openHandles(), "the cancel freed the iteration's stream");
				assertFalse(rows.hasNext(), "a cancelled iteration has ended");

				CancelToken codesToken = new CancelToken();
				CodeChunks chunks = store.matchCodeChunks(ALL, 1, codesToken);
				ByteBuffer out = rowBuffer();
				assertEquals(1, chunks.next(out, ROWS));
				codesToken.cancel();
				assertThrows(CancellationException.class, () -> chunks.next(out, ROWS));
				assertEquals(0, Native.openHandles(), "the cancel freed the read's stream");
				store.close();
				assertEquals(0, chunks.next(out, ROWS), "a cancelled read of codes has ended, its store closed or not");
			}
		}
		assertEquals(0, Native.openHandles());
	}

	@Test
	void aBatchLooksAheadAtLeastOneProbe() {
		try (VortexRdfStore store = VortexRdfStoreTest.open("dictionary", false)) {
			assertThrows(IllegalArgumentException.class, () -> store.countMany(List.of(ALL), 0, null));
			assertThrows(IllegalArgumentException.class, () -> store.countMany(List.of(ALL), -1, null));
			assertArrayEquals(new long[0], store.countMany(List.of(), 1, null));
		}
	}
}
