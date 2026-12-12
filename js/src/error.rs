//! The one place a Rust error (or a binding's own message) becomes the
//! `JsValue` thrown across the wasm boundary, so a given operation reports the
//! same message shape wherever it is reached from, as the JS error type of
//! its fault: a `TypeError` for an argument of the wrong kind or shape, a
//! `RangeError` for a number outside its argument's range, and an `Error`
//! for what the store cannot do.

use std::fmt::Display;

use vortex_rdf_core::VortexRdfError;
use wasm_bindgen::JsValue;

/// A failure as the JS exception value: a `js_sys::Error` carrying the
/// message alone.
pub(crate) fn js_err(message: impl Display) -> JsValue {
    js_sys::Error::new(&message.to_string()).into()
}

/// An argument of the wrong type or shape as the JS exception value: a
/// `js_sys::TypeError` carrying the message alone.
pub(crate) fn js_type_err(message: impl Display) -> JsValue {
    js_sys::TypeError::new(&message.to_string()).into()
}

/// A number outside the range its argument takes as the JS exception value:
/// a `js_sys::RangeError` carrying the message alone.
pub(crate) fn js_range_err(message: impl Display) -> JsValue {
    js_sys::RangeError::new(&message.to_string()).into()
}

/// A core error as the JS exception value, carrying core's message: a
/// `TypeError` for an argument core refuses
/// ([`InvalidInput`](VortexRdfError::InvalidInput)), as for one the binding
/// refuses itself, and an `Error` for anything else.
pub(crate) fn core_err(error: VortexRdfError) -> JsValue {
    let message = error.to_string();
    typed(&error, message)
}

/// [`core_err`] labelled with the operation that failed:
/// `"{context}: {error}"`. Use it only where core's message alone would not
/// say which step failed.
pub(crate) fn core_err_ctx(context: &str, error: VortexRdfError) -> JsValue {
    let message = format!("{context}: {error}");
    typed(&error, message)
}

/// `message` as the JS error type of `error`'s fault.
fn typed(error: &VortexRdfError, message: String) -> JsValue {
    match error {
        VortexRdfError::InvalidInput(_) => js_type_err(message),
        _ => js_err(message),
    }
}
