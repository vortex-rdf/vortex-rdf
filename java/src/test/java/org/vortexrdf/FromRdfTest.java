package org.vortexrdf;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/**
 * {@link VortexRdfStore#fromRdf} through the native library: a document crosses whole, as bytes or as a string, the
 * store it gives answers as the one core wrote of the same quads, its failures arrive typed, and a cancel reaches a
 * build under way. The engine's own tests (tests/from_rdf.rs) cover every pattern shape, and where a cancel stops a
 * build.
 */
class FromRdfTest {
	private static final String BY_COPY = "secondary-by-copy";

	/** Two quads, in a document only a Turtle parser reads. */
	private static final String TURTLE = "@prefix ex: <http://example.org/> .\nex:s ex:p ex:o , \"v\" .\n";

	private static final String LINE = "<http://example.org/s> <http://example.org/p> \"o\" .\n";

	@BeforeAll
	static void loadOracle() throws IOException {
		VortexRdfStoreTest.loadOracle();
	}

	private static byte[] fixture(String name) throws IOException {
		Path fixtures = Paths.get(System.getProperty("vortexrdf.fixtures"));
		return Files.readAllBytes(fixtures.resolve(name));
	}

	/** The rows a pattern matches, tab-joined, in the store's order. */
	private static List<String> rows(VortexRdfStore store, String[] p) {
		return store.quads(p[0], p[1], p[2], p[3]).stream().map(VortexRdfStoreTest::key).toList();
	}

	/** That {@code built} answers as the fixture {@code name} does, which core wrote and is loaded whole. */
	private static void assertAnswersAs(String name, VortexRdfStore built) {
		try (VortexRdfStore loaded = VortexRdfStoreTest.open(name, true)) {
			assertEquals(loaded.size(), built.size(), name);
			assertEquals(loaded.layout(), built.layout(), name);
			assertEquals(loaded.indexes(), built.indexes(), name);
			assertEquals(loaded.dictionary().isPresent(), built.dictionary().isPresent(), name);
			for (String[] p : VortexRdfStoreTest.patterns()) {
				assertEquals(rows(loaded, p), rows(built, p), name + " " + Arrays.toString(p));
			}
		}
	}

	@Test
	void theShortCallsBuildADictionaryStore() throws IOException {
		byte[] quads = fixture("quads.nq");
		try (VortexRdfStore store = VortexRdfStore.fromRdf(quads, "nquads", List.of())) {
			assertAnswersAs("dictionary", store);
		}
		// The oracle's terms hold characters of one, two, three and four UTF-8 bytes.
		String text = new String(quads, StandardCharsets.UTF_8);
		try (VortexRdfStore store = VortexRdfStore.fromRdf(text, "nquads", List.of(BY_COPY))) {
			assertAnswersAs("copy", store);
		}
	}

	@ParameterizedTest
	@CsvSource({ "dictionary, dictionary,", "copy, dictionary, secondary-by-copy",
			"reference, dictionary, secondary-by-reference", "default, default,", "typed, typed-object," })
	void everyLayoutAndIndexNamedIsBuilt(String name, String layout, String index) throws IOException {
		List<String> indexes = index == null ? List.of() : List.of(index);
		try (VortexRdfStore store = VortexRdfStore.fromRdf(fixture("quads.nq"), "nquads", layout, indexes,
				new CancelToken())) {
			assertAnswersAs(name, store);
		}
	}

	/** The array crosses a window at a time: a document of many windows, its last one not full, arrives whole. */
	@Test
	void aLongDocumentCrossesWhole() {
		StringBuilder quads = new StringBuilder();
		for (int i = 0; i < 10_000; i++) {
			quads.append("<http://example.org/s").append(i).append("> <http://example.org/p> <http://example.org/o")
					.append(i).append("> .\n");
		}
		try (VortexRdfStore store = VortexRdfStore.fromRdf(quads.toString(), "ntriples", List.of());
				VortexRdfStore loaded = VortexRdfStoreTest.open("long", true)) {
			String[] all = new String[4];
			assertEquals(10_000, store.size());
			assertEquals(rows(loaded, all), rows(store, all));
		}
	}

	@Test
	void aDocumentIsReadInTheFormatNamed() {
		try (VortexRdfStore store = VortexRdfStore.fromRdf(TURTLE, "turtle", List.of())) {
			assertEquals(2, store.size());
		}
		assertThrows(VortexException.class, () -> VortexRdfStore.fromRdf(TURTLE, "ntriples", List.of()));
	}

	@Test
	void anEmptyDocumentGivesAnEmptyStore() {
		try (VortexRdfStore store = VortexRdfStore.fromRdf(new byte[0], "nquads", List.of(BY_COPY))) {
			assertEquals(0, store.size());
			assertEquals(List.of(), rows(store, new String[4]));
		}
	}

	@Test
	void aFailureIsTypedByItsCause() {
		byte[] data = TURTLE.getBytes(StandardCharsets.UTF_8);
		List<String> none = List.of();
		assertThrows(IllegalArgumentException.class, () -> VortexRdfStore.fromRdf(data, "nope", none));
		assertThrows(IllegalArgumentException.class,
				() -> VortexRdfStore.fromRdf(data, "turtle", "nope", none, null));
		assertThrows(IllegalArgumentException.class, () -> VortexRdfStore.fromRdf(data, "turtle", List.of("nope")));
		VortexException malformed = assertThrows(VortexException.class,
				() -> VortexRdfStore.fromRdf(TURTLE + "ex:s ex:p", "turtle", none));
		assertTrue(malformed.getMessage().contains("Parse error"), malformed.getMessage());
	}

	/** {@code getBytes} would put a question mark in the surrogate's place, and so another term in the store. */
	@Test
	void aStringWithNoUtf8IsRefused() {
		String half = "<http://example.org/s> <http://example.org/p> \"\ud83d\" .";
		assertThrows(IllegalArgumentException.class, () -> VortexRdfStore.fromRdf(half, "ntriples", List.of()));
	}

	@Test
	void aNullArgumentIsRefused() {
		byte[] data = TURTLE.getBytes(StandardCharsets.UTF_8);
		List<String> none = List.of();
		assertThrows(NullPointerException.class, () -> VortexRdfStore.fromRdf((byte[]) null, "turtle", none));
		assertThrows(NullPointerException.class, () -> VortexRdfStore.fromRdf((String) null, "turtle", none));
		assertThrows(NullPointerException.class, () -> VortexRdfStore.fromRdf(data, null, none));
		assertThrows(NullPointerException.class, () -> VortexRdfStore.fromRdf(data, "turtle", null));
		assertThrows(NullPointerException.class,
				() -> VortexRdfStore.fromRdf(data, "turtle", Arrays.asList(BY_COPY, null)));
		assertThrows(NullPointerException.class, () -> VortexRdfStore.fromRdf(data, "turtle", null, none, null));
	}

	@Test
	void aCancelledTokenRefusesABuild() {
		CancelToken token = new CancelToken();
		token.cancel();
		assertThrows(CancellationException.class,
				() -> VortexRdfStore.fromRdf(new byte[0], "ntriples", "dictionary", List.of(), token));
	}

	/**
	 * The document is one a build reads for half a second at the least, and the cancel comes a tenth of one after the
	 * call. The document's end does not parse: a build that read on to it would say so.
	 */
	@Test
	void aCancelStopsABuildUnderWay() throws InterruptedException {
		byte[] data = (LINE.repeat(1_000_000) + "no RDF").getBytes(StandardCharsets.UTF_8);
		CancelToken token = new CancelToken();
		Thread canceller = new Thread(() -> {
			try {
				TimeUnit.MILLISECONDS.sleep(100);
			} catch (InterruptedException e) {
				Thread.currentThread().interrupt();
			}
			token.cancel();
		});
		canceller.start();
		assertThrows(CancellationException.class,
				() -> VortexRdfStore.fromRdf(data, "ntriples", "dictionary", List.of(), token));
		canceller.join();
	}
}
