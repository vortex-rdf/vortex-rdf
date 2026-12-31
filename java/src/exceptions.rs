//! How a native call's failure or panic reaches Java: [`call`] runs a native method's body under
//! [`ThrowJavaException`], which raises it as a Java exception typed by its cause and never lets it unwind
//! into the JVM. [`call_without_env`] does the same for a body that needs no [`Env`], and [`bind_exceptions`] binds
//! the classes a failed allocation is raised through, as the library loads.

use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};

use jni::errors::{Error, ErrorPolicy, JniError};
use jni::exceptions::{
    JArrayIndexOutOfBoundsException, JArrayStoreException, JClassCircularityError,
    JClassFormatError, JClassNotFoundException, JExceptionInInitializerError, JLinkageError,
    JNoClassDefFoundError, JNoSuchMethodError, JOutOfMemoryError, JSecurityException,
};
use jni::objects::{JString, JThrowable, JValue};
use jni::refs::{LoaderContext, Reference};
use jni::strings::{JNIStr, JNIString};
use jni::{Env, EnvUnowned, jni_sig, jni_str};
use vortex_rdf_core::VortexRdfError;

use crate::Failure;

/// Raises a failure or a panic as a Java exception typed by its cause and returns the default value: the caller's
/// argument (an `InvalidInput`, a malformed term among them) as an `IllegalArgumentException`; a file that cannot
/// be opened, read or written (`Io`) as an `UncheckedIOException` whose cause is an `IOException` of the same
/// message; a call its cancel token stopped ([`VortexRdfError::Cancelled`]) as a
/// `java.util.concurrent.CancellationException`; the JVM out of memory as an `OutOfMemoryError`; anything else, any
/// other failure of a JNI call among them, as an `org.vortexrdf.VortexException`.
///
/// Most calls of the `jni` crate catch what the JVM throws, clear it and return an error of their own, a failed
/// allocation as [`JniError::NoMemory`]. An exception still pending when the call returns is left as it is, whatever
/// the failure. Where the JVM has no memory left to raise an exception either, an `OutOfMemoryError` is raised in its
/// place.
pub(crate) struct ThrowJavaException;

/// The message of the `OutOfMemoryError` raised for the JVM out of memory.
const OUT_OF_MEMORY: &str = "the JVM could not allocate what the native call answers with";

/// What a native call's failure is, as [`ThrowJavaException`] types it.
enum Cause<'a> {
    /// The store's own error, a cancel included.
    Store(&'a VortexRdfError),
    /// The JVM out of memory, as a JNI call reports it.
    OutOfMemory,
    /// Anything else: any other failure of a JNI call, a fault of the binding, a panic.
    Other,
}

impl<'a> Cause<'a> {
    fn of(failure: &'a Failure) -> Self {
        if let Some(error) = failure.downcast_ref() {
            return Cause::Store(error);
        }
        match failure.downcast_ref() {
            Some(Error::JniCall(JniError::NoMemory)) => Cause::OutOfMemory,
            _ => Cause::Other,
        }
    }

    /// The Java class raised for the cause of a failure whose text is `text`, and its message: that text, but for the
    /// JVM out of memory, whose text ("JNI call failed") says nothing of it.
    fn raised(&self, text: String) -> (&'static JNIStr, String) {
        let class = match self {
            Cause::Store(VortexRdfError::InvalidInput(_)) => {
                jni_str!("java/lang/IllegalArgumentException")
            }
            Cause::Store(VortexRdfError::Io(_)) => jni_str!("java/io/UncheckedIOException"),
            Cause::Store(VortexRdfError::Cancelled) => {
                jni_str!("java/util/concurrent/CancellationException")
            }
            Cause::OutOfMemory => {
                return (
                    jni_str!("java/lang/OutOfMemoryError"),
                    OUT_OF_MEMORY.to_string(),
                );
            }
            Cause::Store(_) | Cause::Other => jni_str!("org/vortexrdf/VortexException"),
        };
        (class, text)
    }
}

impl ThrowJavaException {
    fn throw<T: Default>(
        env: &mut Env<'_>,
        cause: Cause<'_>,
        text: String,
    ) -> jni::errors::Result<T> {
        if !env.exception_check() {
            let (class, message) = cause.raised(text);
            let message = JNIString::from(message);
            let raised = match cause {
                Cause::Store(VortexRdfError::Io(_)) => throw_unchecked_io(env, class, message),
                _ => env.throw_new(class, message),
            };
            // Out of memory, and nothing raised. Any other `Err` is left alone: it reports the exception now pending,
            // or a class that could not be loaded, in which case the call answers its default value and raises nothing.
            if let Err(Error::JniCall(JniError::NoMemory)) = raised {
                let _ = throw_out_of_memory(env);
            }
        }
        Ok(T::default())
    }
}

/// Throws an `OutOfMemoryError` through the class the `jni` crate holds, where a heap too full to look a class up has
/// kept an exception from being raised by name. The JVM throws its own when it cannot allocate this one.
fn throw_out_of_memory(env: &mut Env<'_>) -> jni::errors::Result<()> {
    let class = JOutOfMemoryError::lookup_class(env, &LoaderContext::None)?;
    env.throw_new(&*class, JNIString::from(OUT_OF_MEMORY))
}

/// Throws an `UncheckedIOException` (`class`) caused by an `IOException`, both of `message`.
fn throw_unchecked_io(
    env: &mut Env<'_>,
    class: &'static JNIStr,
    message: JNIString,
) -> jni::errors::Result<()> {
    let message = JString::from_jni_str(env, &message)?;
    let cause = env.new_object(
        jni_str!("java/io/IOException"),
        jni_sig!("(Ljava/lang/String;)V"),
        &[JValue::from(&message)],
    )?;
    let error = env.new_object(
        class,
        jni_sig!("(Ljava/lang/String;Ljava/io/IOException;)V"),
        &[JValue::from(&message), JValue::from(&cause)],
    )?;
    let error = env.cast_local::<JThrowable>(error)?;
    env.throw(error)
}

impl<T: Default> ErrorPolicy<T, Failure> for ThrowJavaException {
    type Captures<'local: 'native_method, 'native_method> = ();

    fn on_error<'local: 'native_method, 'native_method>(
        env: &mut Env<'local>,
        _: &mut (),
        failure: Failure,
    ) -> jni::errors::Result<T> {
        Self::throw(env, Cause::of(&failure), failure.to_string())
    }

    fn on_panic<'local: 'native_method, 'native_method>(
        env: &mut Env<'local>,
        _: &mut (),
        payload: Box<dyn std::any::Any + Send + 'static>,
    ) -> jni::errors::Result<T> {
        let reason = payload
            .downcast_ref::<&str>()
            .copied()
            .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
            .unwrap_or("no message");
        let message = format!("panic in the vortex-rdf native library: {reason}");
        Self::throw(env, Cause::Other, message)
    }
}

/// Binds the exception classes the `jni` crate matches a caught exception against, and `Throwable`, which raising one
/// looks up. The crate binds a class at its first use, which allocates: with the heap full that throws again, inside
/// the match, and the crate recurses until the stack overflows and the JVM dies. Bound while the heap has room, they
/// let the first failed allocation be raised. Best effort: a class that cannot be bound is left to its first use, with
/// no exception pending and no panic. The binding itself allocates, so it does not help a library loaded with the heap
/// already full.
pub(crate) fn bind_exceptions(env: &mut EnvUnowned<'_>) {
    fn bind<T: Reference>(env: &mut Env<'_>) -> jni::errors::Result<()> {
        T::lookup_class(env, &LoaderContext::None).map(drop)
    }
    fn clear(env: &mut Env<'_>) -> jni::errors::Result<()> {
        env.exception_clear();
        Ok(())
    }
    for bind in [
        bind::<JSecurityException>,
        bind::<JOutOfMemoryError>,
        bind::<JClassNotFoundException>,
        bind::<JExceptionInInitializerError>,
        bind::<JLinkageError>,
        bind::<JNoClassDefFoundError>,
        bind::<JClassFormatError>,
        bind::<JClassCircularityError>,
        bind::<JNoSuchMethodError>,
        bind::<JArrayIndexOutOfBoundsException>,
        bind::<JArrayStoreException>,
        bind::<JThrowable>,
    ] {
        // `with_env` catches a panic, and an outcome that is not resolved raises nothing.
        let _ = env.with_env(bind).into_outcome();
        let _ = env.with_env(clear).into_outcome();
    }
}

/// Runs a native method's body with its [`Env`] under [`ThrowJavaException`].
pub(crate) fn call<'local, T: Default + 'local>(
    env: &mut EnvUnowned<'local>,
    body: impl FnOnce(&mut Env<'local>) -> Result<T, Failure>,
) -> T {
    env.with_env(body).resolve::<ThrowJavaException>()
}

/// [`call`] for the calls a query makes most, whose body asks nothing of the JVM but `convert`'s raw functions:
/// attaching an [`Env`] is a good part of what a small read costs, so only a failure or a panic attaches one, to be
/// raised.
pub(crate) fn call_without_env<'local, T: Default + 'local>(
    env: &mut EnvUnowned<'local>,
    body: impl FnOnce(&EnvUnowned<'local>) -> Result<T, Failure>,
) -> T {
    match catch_unwind(AssertUnwindSafe(|| body(env))) {
        Ok(Ok(value)) => value,
        Ok(Err(failure)) => call(env, |_| Err(failure)),
        Err(panic) => call(env, |_| resume_unwind(panic)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The Java class and message `failure` is raised with.
    fn raised(failure: impl Into<Failure>) -> (String, String) {
        let failure = failure.into();
        let (class, message) = Cause::of(&failure).raised(failure.to_string());
        (class.to_string(), message)
    }

    /// A JNI call's report that the JVM is out of memory is raised as the JVM's own error, saying what failed.
    #[test]
    fn the_jvm_out_of_memory_is_an_out_of_memory_error() {
        let (class, message) = raised(Error::JniCall(JniError::NoMemory));
        assert_eq!(class, "java/lang/OutOfMemoryError");
        assert_eq!(
            message,
            "the JVM could not allocate what the native call answers with"
        );
    }

    /// Any other failure of a JNI call, and a fault of the binding, is a `VortexException` of the failure's text.
    #[test]
    fn any_other_failure_is_a_vortex_exception() {
        let class = "org/vortexrdf/VortexException".to_string();
        for error in [
            Error::JniCall(JniError::Unknown),
            Error::NullPtr("x"),
            Error::JavaException,
        ] {
            let text = error.to_string();
            assert_eq!(raised(error), (class.clone(), text));
        }
        assert_eq!(raised("a fault"), (class, "a fault".to_string()));
    }

    /// Each of the store's errors is raised as the class of its kind, with its own text.
    #[test]
    fn a_store_error_is_typed_by_its_kind() {
        let io = std::io::Error::other("unreadable");
        for (error, class) in [
            (
                VortexRdfError::InvalidInput("malformed".into()),
                "java/lang/IllegalArgumentException",
            ),
            (
                VortexRdfError::Cancelled,
                "java/util/concurrent/CancellationException",
            ),
            (VortexRdfError::Io(io), "java/io/UncheckedIOException"),
            (
                VortexRdfError::Deserialization("not a store".into()),
                "org/vortexrdf/VortexException",
            ),
        ] {
            let text = error.to_string();
            assert_eq!(raised(error), (class.to_string(), text));
        }
    }
}
