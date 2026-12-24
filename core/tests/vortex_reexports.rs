//! A caller names the Vortex types core's public API takes and returns
//! through core's own re-exports: at the version core is built on, with no
//! Vortex dependency of its own.

use futures::stream;
use vortex_rdf_core::vortex_buffer::{Buffer, ByteBuffer, buffer};
use vortex_rdf_core::{
    LayoutStrategy, RawQuad, Result, SharedQuad, TermCode, VortexRdfError, VortexRdfStore,
    vortex_array, vortex_error, vortex_session,
};

fn quads() -> Vec<RawQuad> {
    (0..3)
        .map(|i| RawQuad {
            s: format!("<http://example.org/subject/{i}>"),
            p: "<http://example.org/predicate>".to_owned(),
            o: format!("\"value {i}\""),
            g: String::new(),
        })
        .collect()
}

#[tokio::test]
async fn a_store_opens_from_a_byte_buffer_and_reads_code_buffers() {
    let built = VortexRdfStore::from_quads(
        stream::iter(quads().into_iter().map(Ok)),
        LayoutStrategy::Dictionary,
        Vec::new(),
    )
    .await
    .unwrap();
    let bytes = ByteBuffer::from(built.to_bytes().await.unwrap());

    let store = VortexRdfStore::from_bytes_owned(bytes).await.unwrap();
    let columns: [Buffer<TermCode>; 4] = store.code_columns_gathered().await.unwrap();

    assert!(columns.iter().all(|column| column.len() == 3));
}

#[test]
fn a_code_buffer_goes_to_arrow_without_a_copy() {
    let codes: Buffer<TermCode> = buffer![0u64, 1, 2, 4_294_967_295];
    let start = codes.as_ptr();

    let arrow = codes.into_arrow_scalar_buffer();

    assert_eq!(arrow.as_ptr(), start);
    assert_eq!(&arrow[..], &[0, 1, 2, 4_294_967_295]);
}

#[test]
fn a_row_chunk_is_the_array_type_named_through_core() {
    let _decode: fn(&VortexRdfStore, &vortex_array::ArrayRef) -> Result<Vec<SharedQuad>> =
        VortexRdfStore::decode_row_chunk;
}

#[test]
fn the_session_and_a_vortex_error_are_named_through_core() {
    let _session: &vortex_session::VortexSession = vortex_rdf_core::vortex_session();

    let error: vortex_error::VortexError = vortex_error::vortex_err!("a failure inside Vortex");

    assert!(
        VortexRdfError::Vortex(error)
            .to_string()
            .contains("a failure inside Vortex")
    );
}
