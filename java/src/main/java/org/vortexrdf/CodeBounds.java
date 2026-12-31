package org.vortexrdf;

import java.util.Optional;

/**
 * The least and the greatest term code a position holds over a probe's rows
 * ({@link VortexRdfStore#matchCodeBounds(Probe, Probe.Position)}). Codes rank the terms by type, then by value, so
 * within the valued codes of one of the dictionary's sections they are the least and the greatest value.
 *
 * @param least the least code of the rows
 * @param greatest the greatest code of the rows
 */
public record CodeBounds(long least, long greatest) {
	/** The bounds of the longs {@link Native#matchCodeBounds} answers: two, least first, or none where no row is kept. */
	static Optional<CodeBounds> of(long[] longs) {
		if (longs.length == 0) {
			return Optional.empty();
		}
		if (longs.length != 2) {
			throw new VortexException("matchCodeBounds: " + longs.length + " longs answered, not 2 or none");
		}
		return Optional.of(new CodeBounds(longs[0], longs[1]));
	}
}
