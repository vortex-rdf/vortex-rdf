package org.vortexrdf;

import java.util.Arrays;
import java.util.Objects;

/**
 * What a store promises about a probe's view before reading it ({@link VortexRdfStore#viewStatistics(Probe)}): a hint
 * of its rows and, for each position ({@code s}, {@code p}, {@code o}, {@code g}), a hint of how many distinct terms
 * its rows hold there, or {@code null} where the store knows nothing without reading. They are the {@code rows} and
 * {@code distinct_counts} of core's {@code ViewStatistics} (docs/interfaces.md §3), which a join planner reads to cost
 * a pattern and to tell a key that repeats from one that does not.
 */
public final class ViewStatistics {
	/**
	 * A count, exact or bounded: the count is at most {@code upperBound}, and {@code exact} is the count where the store
	 * knows it, else {@code null}. A count past {@link Long#MAX_VALUE} reads as {@link Long#MAX_VALUE}.
	 *
	 * @param exact the count, or {@code null} where only its bound is known
	 * @param upperBound the most the count can be; the count itself where it is known
	 */
	public record CountHint(Long exact, long upperBound) {
		/**
		 * The hint of a count known to be {@code exact}, or only to be at most {@code upperBound} when {@code exact}
		 * is {@code null}.
		 *
		 * @param exact the count, or {@code null} where only its bound is known
		 * @param upperBound the most the count can be; the count itself where it is known
		 * @throws IllegalArgumentException if either count is negative, or {@code exact} is past {@code upperBound}
		 */
		public CountHint {
			if (upperBound < 0 || exact != null && exact < 0) {
				throw new IllegalArgumentException(
						"a count is never negative: exact " + exact + ", upper bound " + upperBound);
			}
			if (exact != null && exact > upperBound) {
				throw new IllegalArgumentException("exact count " + exact + " is past its upper bound " + upperBound);
			}
		}
	}

	private final CountHint rows;
	private final CountHint[] distinctCounts;

	/** Statistics of a view's row-count hint and the four positions' distinct-count hints, each {@code null} if none. */
	ViewStatistics(CountHint rows, CountHint[] distinctCounts) {
		this.rows = Objects.requireNonNull(rows, "rows");
		this.distinctCounts = distinctCounts.clone();
	}

	/**
	 * The statistics of the ten longs {@link Native#viewStatistics} answers: the rows' exact count ({@code -1} where only
	 * a bound is known) and bound, then each position's distinct-count hint the same way, {@code -1} twice where it has
	 * none.
	 */
	static ViewStatistics of(long[] longs) {
		if (longs.length != 10) {
			throw new VortexException("viewStatistics: " + longs.length + " longs answered, not 10");
		}
		CountHint[] distinctCounts = new CountHint[4];
		for (int i = 0; i < 4; i++) {
			distinctCounts[i] = longs[3 + 2 * i] < 0 ? null : hint(longs[2 + 2 * i], longs[3 + 2 * i]);
		}
		return new ViewStatistics(hint(longs[0], longs[1]), distinctCounts);
	}

	/** The hint of an exact count, {@code -1} where only {@code upperBound} is known. */
	private static CountHint hint(long exact, long upperBound) {
		return new CountHint(exact < 0 ? null : exact, upperBound);
	}

	/** {@return the hint of the view's rows: those its probe keeps of its match, within its window} */
	public CountHint rows() {
		return rows;
	}

	/**
	 * {@return the hints of the distinct terms the view's rows hold at {@code s}, {@code p}, {@code o} and {@code g}, in
	 * that order, each {@code null} where the store knows nothing without reading} The array is the caller's.
	 */
	public CountHint[] distinctCounts() {
		return distinctCounts.clone();
	}

	/** {@return whether {@code other} holds the same hints} */
	@Override
	public boolean equals(Object other) {
		return other instanceof ViewStatistics statistics && rows.equals(statistics.rows)
				&& Arrays.equals(distinctCounts, statistics.distinctCounts);
	}

	@Override
	public int hashCode() {
		return 31 * rows.hashCode() + Arrays.hashCode(distinctCounts);
	}

	/** {@return the hints, as a record would print them} */
	@Override
	public String toString() {
		return "ViewStatistics[rows=" + rows + ", distinctCounts=" + Arrays.toString(distinctCounts) + "]";
	}
}
