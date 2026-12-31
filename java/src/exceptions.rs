//! How a native call's failure or panic reaches Java: [`call`] runs a native method's body under
//! [`ThrowJavaException`], which raises it as a Java exception typed by its cause and never lets it unwind
//! into the JVM. [`call_without_env`] does the same for a body that needs no [`Env`].

use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};

use jni::errors::ErrorPolicy;
use jni::objects::{JString, JThrowable, JValue};
use jni::strings::JNIString;
use jni::{Env, EnvUnowned, jni_sig, jni_str};
use vortex_rdf_core::VortexRdfError;

use crate::Failure;

/// Raises a failure or a panic as a Java exception typed by its cause and returns the default value: the caller's
/// argument (an `InvalidInput`, a malformed term among them) as an `IllegalArgumentException`; a file that cannot
/// be opened, read or written (`Io`) as an `UncheckedIOException` whose cause is an `IOException` of the same
/// message; a call its cancel token stopped ([`VortexRdfError::Cancelled`]) as a
/// `java.util.concurrent.CancellationException`; anything else as an `org.vortexrdf.VortexException`. An exception the
/// JVM raised itself (a failed allocation, say) is left pending instead.
pub(crate) struct ThrowJavaException;

/// What a native call's failure is, as [`ThrowJavaException`] types it.
enum Cause<'a> {
    /// The store's own error, a cancel included.
    Store(&'a VortexRdfError),
    /// Anything else: a JNI call's failure, a fault of the binding, a panic.
    Other,
}

impl<'a> Cause<'a> {
    fn of(failure: &'a Failure) -> Self {
        failure.downcast_ref().map_or(Cause::Other, Cause::Store)
    }
}

impl ThrowJavaException {
    fn throw<T: Default>(
        env: &mut Env<'_>,
        cause: Cause<'_>,
        message: String,
    ) -> jni::errors::Result<T> {
        if !env.exception_check() {
            let message = JNIString::from(message);
            // An `Err` here only reports the exception now pending, which is the point.
            let _ = match cause {
                Cause::Store(VortexRdfError::InvalidInput(_)) => {
                    env.throw_new(jni_str!("java/lang/IllegalArgumentException"), message)
                }
                Cause::Store(VortexRdfError::Io(_)) => throw_unchecked_io(env, message),
                Cause::Store(VortexRdfError::Cancelled) => env.throw_new(
                    jni_str!("java/util/concurrent/CancellationException"),
                    message,
                ),
                Cause::Store(_) | Cause::Other => {
                    env.throw_new(jni_str!("org/vortexrdf/VortexException"), message)
                }
            };
        }
        Ok(T::default())
    }
}

/// Throws an `UncheckedIOException` caused by an `IOException`, both of `message`.
fn throw_unchecked_io(env: &mut Env<'_>, message: JNIString) -> jni::errors::Result<()> {
    let message = JString::from_jni_str(env, &message)?;
    let cause = env.new_object(
        jni_str!("java/io/IOException"),
        jni_sig!("(Ljava/lang/String;)V"),
        &[JValue::from(&message)],
    )?;
    let error = env.new_object(
        jni_str!("java/io/UncheckedIOException"),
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
