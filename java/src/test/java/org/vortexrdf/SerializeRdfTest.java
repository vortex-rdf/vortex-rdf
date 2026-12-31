package org.vortexrdf;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * {@link VortexRdfStore#serializeRdf} through the native library: its arguments cross as they are given, its failures
 * arrive typed, and a cancel reaches a build under way. The engine's own tests (tests/serialize.rs) cover every layout
 * and index set, what a failure leaves behind, and where a cancel stops a build.
 */
class SerializeRdfTest {
	private static final String BY_COPY = "secondary-by-copy";
	private static final String BY_REFERENCE = "secondary-by-reference";

	/** Two quads, in a document only a Turtle parser reads. */
	private static final String TURTLE = "@prefix ex: <http://example.org/> .\nex:s ex:p ex:o , \"v\" .\n";

	@TempDir
	Path dir;

	private static Path fixture(String name) {
		return Paths.get(System.getProperty("vortexrdf.fixtures")).resolve(name);
	}

	private Path file(String name, String text) throws IOException {
		return Files.write(dir.resolve(name), text.getBytes(StandardCharsets.UTF_8));
	}

	/** That {@code store} holds the bytes of the fixture {@code name}, which core wrote. */
	private static void assertWritten(String name, Path store) throws IOException {
		assertEquals(-1, Files.mismatch(fixture(name + ".vortex"), store), name + ": the first byte that differs");
	}

	@Test
	void aStoreIsWrittenAsCoreWritesIt() throws IOException {
		Path input = fixture("quads.nq");
		Path output = dir.resolve("out.vortex");
		VortexRdfStore.serializeRdf(input, output, List.of());
		assertWritten("dictionary", output);
		VortexRdfStore.serializeRdf(input, output, List.of(BY_COPY));
		assertWritten("copy", output);
		VortexRdfStore.serializeRdf(input, output, "nquads", "dictionary", List.of(BY_REFERENCE), new CancelToken());
		assertWritten("reference", output);
		VortexRdfStore.serializeRdf(input, output, null, "default", List.of(), null);
		assertWritten("default", output);
		VortexRdfStore.serializeRdf(input, output, null, "typed-object", List.of(), null);
		assertWritten("typed", output);
	}

	@Test
	void everyIndexNamedIsWritten() throws IOException {
		Path output = dir.resolve("out.vortex");
		VortexRdfStore.serializeRdf(file("data.ttl", TURTLE), output, List.of(BY_COPY, BY_REFERENCE));
		try (VortexRdfStore store = VortexRdfStore.open(output)) {
			assertEquals(List.of(BY_COPY, BY_REFERENCE), store.indexes());
			assertEquals(2, store.size());
		}
	}

	@Test
	void theFormatIsTheExtensionsUnlessOneIsGiven() throws IOException {
		Path output = dir.resolve("out.vortex");
		Path misnamed = file("data.nt", TURTLE);
		assertThrows(VortexException.class, () -> VortexRdfStore.serializeRdf(misnamed, output, List.of()));
		VortexRdfStore.serializeRdf(misnamed, output, "turtle", "dictionary", List.of(), null);
		try (VortexRdfStore store = VortexRdfStore.open(output)) {
			assertEquals(2, store.size());
		}
	}

	@Test
	void aFailureIsTypedByItsCause() throws IOException {
		Path input = file("data.ttl", TURTLE);
		Path unnamed = file("data", TURTLE);
		Path malformed = file("malformed.ttl", TURTLE + "ex:s ex:p");
		Path missing = dir.resolve("missing.ttl");
		Path output = dir.resolve("out.vortex");
		Path nowhere = dir.resolve("nowhere").resolve("out.vortex");
		List<String> none = List.of();

		assertThrows(IllegalArgumentException.class,
				() -> VortexRdfStore.serializeRdf(input, output, "nope", "dictionary", none, null));
		assertThrows(IllegalArgumentException.class,
				() -> VortexRdfStore.serializeRdf(input, output, null, "nope", none, null));
		assertThrows(IllegalArgumentException.class,
				() -> VortexRdfStore.serializeRdf(input, output, List.of("nope")));
		assertThrows(IllegalArgumentException.class, () -> VortexRdfStore.serializeRdf(unnamed, output, none));

		UncheckedIOException unread = assertThrows(UncheckedIOException.class,
				() -> VortexRdfStore.serializeRdf(missing, output, none));
		assertTrue(unread.getCause().getMessage().contains("missing.ttl"), unread.getMessage());
		UncheckedIOException unwritten = assertThrows(UncheckedIOException.class,
				() -> VortexRdfStore.serializeRdf(input, nowhere, none));
		assertTrue(unwritten.getCause().getMessage().contains("nowhere"), unwritten.getMessage());

		assertThrows(VortexException.class, () -> VortexRdfStore.serializeRdf(malformed, output, none));
		assertFalse(Files.exists(output));
	}

	@Test
	void aNullArgumentIsRefused() throws IOException {
		Path input = file("data.ttl", TURTLE);
		Path output = dir.resolve("out.vortex");
		List<String> none = List.of();
		assertThrows(NullPointerException.class, () -> VortexRdfStore.serializeRdf(null, output, none));
		assertThrows(NullPointerException.class, () -> VortexRdfStore.serializeRdf(input, null, none));
		assertThrows(NullPointerException.class, () -> VortexRdfStore.serializeRdf(input, output, null));
		assertThrows(NullPointerException.class,
				() -> VortexRdfStore.serializeRdf(input, output, Arrays.asList(BY_COPY, null)));
		assertThrows(NullPointerException.class,
				() -> VortexRdfStore.serializeRdf(input, output, null, null, none, null));
		assertFalse(Files.exists(output));
	}

	@Test
	void aCancelledTokenRefusesABuild() throws IOException {
		Path input = file("data.ttl", TURTLE);
		Path output = dir.resolve("out.vortex");
		CancelToken token = new CancelToken();
		token.cancel();
		assertThrows(CancellationException.class,
				() -> VortexRdfStore.serializeRdf(input, output, null, "dictionary", List.of(), token));
		assertFalse(Files.exists(output));
	}

	/**
	 * The input is a pipe that never ends, cancelled once the build is reading it: the build stops, which closes its end
	 * of the pipe, so the writer's next write fails. On a build that reads on, the writer gives up after 30 seconds.
	 */
	@Test
	void aCancelStopsABuildUnderWay() throws Exception {
		Path input = dir.resolve("input.nq");
		Path output = dir.resolve("out.vortex");
		assumeTrue(makePipe(input), "mkfifo is not available");
		CancelToken token = new CancelToken();
		AtomicBoolean stopped = new AtomicBoolean();
		byte[] quads = "<http://example.org/s> <http://example.org/p> \"o\" .\n".repeat(1_000)
				.getBytes(StandardCharsets.UTF_8);
		Thread writer = new Thread(() -> {
			long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
			try (OutputStream pipe = Files.newOutputStream(input)) {
				// More than a pipe holds, so the build has read some of it.
				for (int i = 0; i < 10; i++) {
					pipe.write(quads);
				}
				token.cancel();
				while (System.nanoTime() < end) {
					pipe.write(quads);
				}
			} catch (IOException closed) {
				stopped.set(true);
			}
		});
		writer.setDaemon(true);
		writer.start();
		assertThrows(CancellationException.class,
				() -> VortexRdfStore.serializeRdf(input, output, null, "dictionary", List.of(), token));
		writer.join();
		assertTrue(stopped.get(), "the build read on after the cancel");
		try (var left = Files.list(dir)) {
			assertEquals(List.of(input), left.toList());
		}
	}

	private static boolean makePipe(Path path) throws InterruptedException {
		try {
			return new ProcessBuilder("mkfifo", path.toString()).start().waitFor() == 0;
		} catch (IOException absent) {
			return false;
		}
	}
}
