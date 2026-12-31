package org.vortexrdf;

/**
 * The distinct term codes a position holds over a probe's rows, ascending, each beside the number of rows holding it
 * ({@link VortexRdfStore#matchValueCounts(Probe, Probe.Position)}). Each array is the caller's: the answer keeps no
 * other copy.
 */
public final class ValueCounts {
	private final long[] codes;
	private final long[] counts;

	/** The counts of {@code codes}, {@code counts} holding the rows of each. */
	ValueCounts(long[] codes, long[] counts) {
		this.codes = codes;
		this.counts = counts;
	}

	/** {@return the distinct codes, ascending} */
	public long[] codes() {
		return codes;
	}

	/** {@return the number of rows holding each code, in the order of {@link #codes}} */
	public long[] counts() {
		return counts;
	}

	/** {@return the number of distinct codes} */
	public int length() {
		return codes.length;
	}
}
