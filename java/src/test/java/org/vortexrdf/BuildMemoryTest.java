package org.vortexrdf;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.io.IOException;
import java.lang.ProcessBuilder.Redirect;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

/**
 * A {@link VortexRdfStore#fromRdf} that outgrows its memory budget: what does not fit is sorted on disk, in the
 * directory {@code VORTEX_RDF_SPILL_DIR} names, and gone when the call ends, however it ends. The directory and the
 * budget are the environment's, which a JVM cannot change for itself, so each build has a JVM of its own
 * ({@link Build}).
 */
class BuildMemoryTest {
	/** Little over the least budget a dictionary build without indexes takes. */
	private static final String BUDGET = "160M";

	private static final int ROWS = 150_000;

	/** {@link #ROWS} quads of more terms than {@link #BUDGET} holds: two of each quad's three are its own. */
	private static String document;

	@TempDir
	Path dir;

	/** Builds the N-Triples file it is given, and prints the store's size or what the build threw. */
	static final class Build {
		public static void main(String[] args) throws IOException {
			byte[] document = Files.readAllBytes(Path.of(args[0]));
			try (VortexRdfStore store = VortexRdfStore.fromRdf(document, "ntriples", List.of())) {
				System.out.println(store.size());
			} catch (RuntimeException e) {
				System.out.println(e);
			}
		}
	}

	@BeforeAll
	static void writeDocument() {
		document = IntStream.range(0, ROWS)
				.mapToObj(i -> "<http://example.org/s" + i + "> <http://example.org/p> <http://example.org/o" + i + "> .\n")
				.collect(Collectors.joining());
	}

	/** What {@link Build} prints of {@code quads} under {@code budget}, sorting in {@code place} what does not fit. */
	private String build(String quads, String budget, Path place) throws Exception {
		Path input = Files.writeString(dir.resolve("in.nt"), quads);
		ProcessBuilder java = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
				"-cp", classesOf(VortexRdfStore.class) + File.pathSeparator + classesOf(Build.class),
				"-Dvortexrdf.library=" + System.getProperty("vortexrdf.library"), Build.class.getName(),
				input.toString());
		java.environment().put("VORTEX_RDF_BUILD_MEMORY", budget);
		java.environment().put("VORTEX_RDF_SPILL_DIR", place.toString());
		Process child = java.redirectError(Redirect.INHERIT).start();
		String printed = new String(child.getInputStream().readAllBytes(), StandardCharsets.UTF_8).strip();
		assertEquals(0, child.waitFor(), printed);
		return printed;
	}

	private static Path classesOf(Class<?> type) throws Exception {
		return Path.of(type.getProtectionDomain().getCodeSource().getLocation().toURI());
	}

	/** That a build sorted in {@code place}, which it makes only then, and left nothing there. */
	private static void assertSortedIn(Path place) throws IOException {
		try (var left = Files.list(place)) {
			assertEquals(List.of(), left.toList());
		}
	}

	@Test
	void whatDoesNotFitIsSortedOnDiskAndGoneAfterwards() throws Exception {
		Path place = dir.resolve("place");
		assertEquals(Integer.toString(ROWS), build(document, BUDGET, place));
		assertSortedIn(place);
	}

	@Test
	void aBuildThatFailsLeavesNothingBehind() throws Exception {
		Path place = dir.resolve("place");
		String thrown = build(document + "no RDF", BUDGET, place);
		assertTrue(thrown.startsWith(VortexException.class.getName() + ": "), thrown);
		assertSortedIn(place);
	}

	@Test
	void aPlaceThatCannotBeUsedIsAnIoErrorNamingIt() throws Exception {
		Path place = Files.createFile(dir.resolve("place"));
		String thrown = build(document, BUDGET, place);
		assertTrue(thrown.startsWith("java.io.UncheckedIOException: "), thrown);
		assertTrue(thrown.contains(place.toString()), thrown);
	}

	/** It is refused before the document is read, which does not parse. */
	@ParameterizedTest
	@CsvSource({ "lots, is not a byte count", "1M, below this build's minimum" })
	void aBudgetNoBuildCanKeepIsRefused(String budget, String message) throws Exception {
		String thrown = build("no RDF", budget, dir.resolve("place"));
		assertTrue(thrown.startsWith("java.lang.IllegalArgumentException: "), thrown);
		assertTrue(thrown.contains(message), thrown);
	}
}
