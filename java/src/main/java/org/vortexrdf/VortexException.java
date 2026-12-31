package org.vortexrdf;

/**
 * A failure of the native library that is neither the caller's argument ({@link IllegalArgumentException}) nor a file
 * that cannot be opened, read or written ({@link java.io.UncheckedIOException}): RDF that does not parse, a call the
 * store cannot serve, such as a code or a keep on a store without a term dictionary, a file that is not a valid store,
 * or a fault of the library itself. Unchecked, like the other exceptions of the same API. An answer the JVM has no
 * memory for is an {@link OutOfMemoryError} instead.
 */
public class VortexException extends RuntimeException {
	private static final long serialVersionUID = 1L;

	/**
	 * A failure described by {@code message}.
	 *
	 * @param message the description, which {@link #getMessage()} returns
	 */
	public VortexException(String message) {
		super(message);
	}
}
