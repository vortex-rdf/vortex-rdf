package org.vortexrdf;

import java.util.Objects;

/**
 * The kernels of a grouped aggregate over columns of rows, run in native code: the group ids of key columns
 * ({@link #groupIds}), the fold of a value a row by them ({@link #foldByGroup(CodeValues, long[], int)}) and the sums
 * over selections of rows ({@link #sumSelections(CodeValues, long[], long[], boolean)}). They hold no store and read
 * none: the codes are those of any read, and the values those a dictionary answers for codes ({@link CodeValues}) or
 * computed ones in a {@code long[]}, a {@code float[]} or a {@code double[]}. Any number of threads may call them at
 * once, on arrays none of them writes.
 * <p>
 * A row is null where its validity is {@code false} or its value is NaN; it counts as a null and nowhere else. The
 * answers are partials: promoting one datatype to another, dividing an average, and what an unbound operand does to its
 * group stay with the caller.
 */
public final class Columns {
	private Columns() {
	}

	/**
	 * Numbers the rows of equally long key columns by group: two rows share a group where their codes are equal in
	 * every column, adjacent or not. Groups are numbered from 0 as first seen. With no column there is no row and no
	 * group.
	 *
	 * @param columns the key columns, a code a row each
	 * @return the group of each row and the first row of each group
	 * @throws IllegalArgumentException if the columns differ in length
	 * @throws NullPointerException if {@code columns}, or any of them, is {@code null}
	 */
	public static GroupIds groupIds(long[]... columns) {
		for (long[] column : columns) {
			Objects.requireNonNull(column, "column");
		}
		long[][] groups = Native.groupIds(columns);
		return new GroupIds(groups[0], groups[1]);
	}

	/**
	 * Folds the values a dictionary answered by group, their own validity marking the nulls: each group's count of
	 * values and of nulls, the rows of its least and its greatest value, and its sum. Every group has a row in the
	 * answer, those no row is in too. An integer sum wraps where it does not fit its type, which
	 * {@link GroupFold#overflowed} tells.
	 *
	 * @param values the values, one a row
	 * @param groupIds the group of each row, below {@code groups}, as {@link GroupIds#ids} numbers them
	 * @param groups the number of groups
	 * @return the partials of each group
	 * @throws IllegalArgumentException if there is not one group id a value, one is not below {@code groups},
	 * {@code groups} is negative, or the native library cannot reserve the memory it folds so many groups in
	 * @throws NullPointerException if {@code values} or {@code groupIds} is {@code null}
	 */
	public static GroupFold foldByGroup(CodeValues values, long[] groupIds, int groups) {
		Objects.requireNonNull(values, "values");
		return fold(values.rows(), values.array(), values.validity(), values.scaleOrZero(), groupIds, groups);
	}

	/**
	 * Folds 64-bit integers by group, as {@link #foldByGroup(CodeValues, long[], int)} folds values. The words of a
	 * decimal are folded only through the {@link CodeValues} that holds them: as a {@code long[]} they would be summed
	 * as integers.
	 *
	 * @param values the values, one a row
	 * @param validity which rows hold a value, one element a row; {@code null} where every row does
	 * @param groupIds the group of each row, below {@code groups}
	 * @param groups the number of groups
	 * @return the partials of each group
	 * @throws IllegalArgumentException if the validity or the group ids are not one a value, a group id is not below
	 * {@code groups}, {@code groups} is negative, or the native library cannot reserve the memory it folds so many
	 * groups in
	 * @throws NullPointerException if {@code values} or {@code groupIds} is {@code null}
	 */
	public static GroupFold foldByGroup(long[] values, boolean[] validity, long[] groupIds, int groups) {
		return fold(CodeValues.Rows.LONGS, values, validity, 0, groupIds, groups);
	}

	/**
	 * Folds 32-bit floats by group, summed in 32 bits, as {@link #foldByGroup(CodeValues, long[], int)} folds values.
	 *
	 * @param values the values, one a row
	 * @param validity which rows hold a value, one element a row; {@code null} where every row does
	 * @param groupIds the group of each row, below {@code groups}
	 * @param groups the number of groups
	 * @return the partials of each group
	 * @throws IllegalArgumentException if the validity or the group ids are not one a value, a group id is not below
	 * {@code groups}, {@code groups} is negative, or the native library cannot reserve the memory it folds so many
	 * groups in
	 * @throws NullPointerException if {@code values} or {@code groupIds} is {@code null}
	 */
	public static GroupFold foldByGroup(float[] values, boolean[] validity, long[] groupIds, int groups) {
		return fold(CodeValues.Rows.FLOATS, values, validity, 0, groupIds, groups);
	}

	/**
	 * Folds 64-bit floats by group, as {@link #foldByGroup(CodeValues, long[], int)} folds values.
	 *
	 * @param values the values, one a row
	 * @param validity which rows hold a value, one element a row; {@code null} where every row does
	 * @param groupIds the group of each row, below {@code groups}
	 * @param groups the number of groups
	 * @return the partials of each group
	 * @throws IllegalArgumentException if the validity or the group ids are not one a value, a group id is not below
	 * {@code groups}, {@code groups} is negative, or the native library cannot reserve the memory it folds so many
	 * groups in
	 * @throws NullPointerException if {@code values} or {@code groupIds} is {@code null}
	 */
	public static GroupFold foldByGroup(double[] values, boolean[] validity, long[] groupIds, int groups) {
		return fold(CodeValues.Rows.DOUBLES, values, validity, 0, groupIds, groups);
	}

	/**
	 * Sums the values a dictionary answered over selections of rows, which may overlap, their own validity marking the
	 * nulls. Selection {@code i} lists the rows {@code rows[offsets[i]]} to {@code rows[offsets[i + 1]]}, exclusive, so
	 * {@code n} selections have {@code n + 1} offsets, from 0 to the number of listed rows. It is those rows, in any
	 * order, each added as often as it is listed; or, with {@code allBut}, every row but those, which then strictly
	 * ascend within the list (each is above the one before it, so none is listed twice). An integer sum wraps where it
	 * does not fit its type, which {@link SelectionSums#overflowed} tells.
	 *
	 * @param values the values, one a row
	 * @param rows the listed rows, one selection's after another
	 * @param offsets where each selection's rows start in {@code rows}, then the number of listed rows
	 * @param allBut whether a selection is every row but those it lists
	 * @return the partials of each selection
	 * @throws IllegalArgumentException if the offsets do not cut {@code rows} into lists, a listed row is not one of
	 * {@code values}, a list does not strictly ascend with {@code allBut}, or the native library cannot reserve the
	 * memory it sums so many selections in
	 * @throws NullPointerException if {@code values}, {@code rows} or {@code offsets} is {@code null}
	 */
	public static SelectionSums sumSelections(CodeValues values, long[] rows, long[] offsets, boolean allBut) {
		Objects.requireNonNull(values, "values");
		return sum(values.rows(), values.array(), values.validity(), values.scaleOrZero(), rows, offsets, allBut);
	}

	/**
	 * Sums 64-bit integers over selections of rows, as {@link #sumSelections(CodeValues, long[], long[], boolean)} sums
	 * values. The words of a decimal are summed only through the {@link CodeValues} that holds them: as a
	 * {@code long[]} they would be summed as integers.
	 *
	 * @param values the values, one a row
	 * @param validity which rows hold a value, one element a row; {@code null} where every row does
	 * @param rows the listed rows, one selection's after another
	 * @param offsets where each selection's rows start in {@code rows}, then the number of listed rows
	 * @param allBut whether a selection is every row but those it lists
	 * @return the partials of each selection
	 * @throws IllegalArgumentException if the validity is not one a value, the offsets do not cut {@code rows} into
	 * lists, a listed row is not one of {@code values}, a list does not strictly ascend with {@code allBut}, or the
	 * native library cannot reserve the memory it sums so many selections in
	 * @throws NullPointerException if {@code values}, {@code rows} or {@code offsets} is {@code null}
	 */
	public static SelectionSums sumSelections(long[] values, boolean[] validity, long[] rows, long[] offsets,
			boolean allBut) {
		return sum(CodeValues.Rows.LONGS, values, validity, 0, rows, offsets, allBut);
	}

	/**
	 * Sums 32-bit floats over selections of rows, in 32 bits, as
	 * {@link #sumSelections(CodeValues, long[], long[], boolean)} sums values.
	 *
	 * @param values the values, one a row
	 * @param validity which rows hold a value, one element a row; {@code null} where every row does
	 * @param rows the listed rows, one selection's after another
	 * @param offsets where each selection's rows start in {@code rows}, then the number of listed rows
	 * @param allBut whether a selection is every row but those it lists
	 * @return the partials of each selection
	 * @throws IllegalArgumentException if the validity is not one a value, the offsets do not cut {@code rows} into
	 * lists, a listed row is not one of {@code values}, a list does not strictly ascend with {@code allBut}, or the
	 * native library cannot reserve the memory it sums so many selections in
	 * @throws NullPointerException if {@code values}, {@code rows} or {@code offsets} is {@code null}
	 */
	public static SelectionSums sumSelections(float[] values, boolean[] validity, long[] rows, long[] offsets,
			boolean allBut) {
		return sum(CodeValues.Rows.FLOATS, values, validity, 0, rows, offsets, allBut);
	}

	/**
	 * Sums 64-bit floats over selections of rows, as {@link #sumSelections(CodeValues, long[], long[], boolean)} sums
	 * values.
	 *
	 * @param values the values, one a row
	 * @param validity which rows hold a value, one element a row; {@code null} where every row does
	 * @param rows the listed rows, one selection's after another
	 * @param offsets where each selection's rows start in {@code rows}, then the number of listed rows
	 * @param allBut whether a selection is every row but those it lists
	 * @return the partials of each selection
	 * @throws IllegalArgumentException if the validity is not one a value, the offsets do not cut {@code rows} into
	 * lists, a listed row is not one of {@code values}, a list does not strictly ascend with {@code allBut}, or the
	 * native library cannot reserve the memory it sums so many selections in
	 * @throws NullPointerException if {@code values}, {@code rows} or {@code offsets} is {@code null}
	 */
	public static SelectionSums sumSelections(double[] values, boolean[] validity, long[] rows, long[] offsets,
			boolean allBut) {
		return sum(CodeValues.Rows.DOUBLES, values, validity, 0, rows, offsets, allBut);
	}

	/** {@link Native#foldByGroup} of values of type {@code type}, decimals of {@code scale}. */
	private static GroupFold fold(CodeValues.Rows type, Object values, boolean[] validity, int scale, long[] groupIds,
			int groups) {
		Objects.requireNonNull(values, "values");
		Objects.requireNonNull(groupIds, "groupIds");
		if (groups < 0) {
			throw new IllegalArgumentException("groups must not be negative: " + groups);
		}
		return GroupFold.read(type, scale, Native.foldByGroup(values, type.kind(), validity, groupIds, groups));
	}

	/** {@link Native#sumSelections} of values of type {@code type}, decimals of {@code scale}. */
	private static SelectionSums sum(CodeValues.Rows type, Object values, boolean[] validity, int scale, long[] rows,
			long[] offsets, boolean allBut) {
		Objects.requireNonNull(values, "values");
		Objects.requireNonNull(rows, "rows");
		Objects.requireNonNull(offsets, "offsets");
		return SelectionSums.read(type, scale,
				Native.sumSelections(values, type.kind(), validity, rows, offsets, allBut));
	}
}
