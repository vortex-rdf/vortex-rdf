//! A caller uses Vortex through core's re-export of it: the types core's
//! public API takes and returns, vortex's own reader and its Arrow export, at
//! the version core is built on, with no Vortex dependency of its own.

use futures::{StreamExt as _, stream};
use vortex_rdf_core::io::quads_stream_to_vortex_writer;
use vortex_rdf_core::vortex::array::{ArrayRef, VortexSessionExecute as _};
use vortex_rdf_core::vortex::arrow::{ArrowSessionExt as _, ExecuteArrowExt as _};
use vortex_rdf_core::vortex::buffer::{Buffer, ByteBuffer, buffer};
use vortex_rdf_core::vortex::error::{VortexError, vortex_err};
use vortex_rdf_core::vortex::file::OpenOptionsSessionExt as _;
use vortex_rdf_core::vortex::io::VortexWrite;
use vortex_rdf_core::vortex::session::VortexSession;
use vortex_rdf_core::{
    LayoutStrategy, RawQuad, Result, TermCode, VortexRdfError, VortexRdfStore, columns,
    vortex_session,
};

fn quads() -> impl futures::Stream<Item = Result<RawQuad>> + Unpin + Send + 'static {
    stream::iter((0..3).map(|i| {
        Ok(RawQuad {
            s: format!("<http://example.org/subject/{i}>"),
            p: "<http://example.org/predicate>".to_owned(),
            o: format!("\"value {i}\""),
            g: String::new(),
        })
    }))
}

async fn store(layout: LayoutStrategy) -> VortexRdfStore {
    VortexRdfStore::from_quads(quads(), layout, Vec::new())
        .await
        .unwrap()
}

/// Writes the quads as a store file into a writer whose bound is named
/// through core.
async fn write_store(writer: impl VortexWrite + Unpin) -> Result<()> {
    quads_stream_to_vortex_writer(quads(), writer, LayoutStrategy::Dictionary, Vec::new()).await
}

#[tokio::test]
async fn a_store_file_written_through_core_opens_with_vortex_s_own_reader() {
    let mut bytes = Vec::new();
    write_store(&mut bytes).await.unwrap();

    let file = vortex_session()
        .open_options()
        .open_buffer(ByteBuffer::from(bytes))
        .unwrap();

    assert_eq!(file.row_count(), 3);
}

#[tokio::test]
async fn a_store_opens_from_a_byte_buffer_and_its_code_columns_go_to_arrow_without_a_copy() {
    let bytes = ByteBuffer::from(
        store(LayoutStrategy::Dictionary)
            .await
            .to_bytes()
            .await
            .unwrap(),
    );
    let store = VortexRdfStore::from_bytes_owned(bytes).await.unwrap();
    let [subjects, ..]: [Buffer<TermCode>; 4] = store.code_columns_gathered().await.unwrap();
    let (start, codes) = (subjects.as_ptr(), subjects.to_vec());

    let arrow = subjects.into_arrow_scalar_buffer();

    assert_eq!(codes.len(), 3);
    assert_eq!(arrow.as_ptr(), start);
    assert_eq!(&arrow[..], &codes[..]);
}

#[tokio::test]
async fn a_row_chunk_of_a_string_layout_is_a_vortex_array_core_decodes() {
    let store = store(LayoutStrategy::Default).await;
    let chunk: ArrayRef = store
        .row_chunks(1024)
        .unwrap()
        .next()
        .await
        .unwrap()
        .unwrap();

    assert_eq!(store.decode_row_chunk(&chunk).unwrap().len(), 3);
}

#[tokio::test]
async fn a_row_chunk_goes_to_arrow_through_core_s_session() {
    let chunk: ArrayRef = store(LayoutStrategy::Dictionary)
        .await
        .row_chunks(1024)
        .unwrap()
        .next()
        .await
        .unwrap()
        .unwrap();
    let schema = vortex_session()
        .arrow()
        .to_arrow_schema(chunk.dtype())
        .unwrap();
    let mut ctx = vortex_session().create_execution_ctx();

    let exported = chunk.execute_arrow(None, &mut ctx).unwrap();

    assert_eq!(exported.len(), 3);
    assert_eq!(schema.fields().len(), 4);
    assert!(schema.fields().iter().all(|field| {
        field.data_type().is_unsigned_integer() && field.data_type().primitive_width() == Some(8)
    }));
}

#[test]
fn the_session_and_a_vortex_error_are_named_through_core() {
    let _session: &VortexSession = vortex_session();

    let error: VortexError = vortex_err!("a failure inside Vortex");

    assert!(
        VortexRdfError::Vortex(error)
            .to_string()
            .contains("a failure inside Vortex")
    );
}

#[test]
fn a_code_buffer_built_with_vortex_s_macro_goes_through_core_s_kernels() {
    let codes: Buffer<TermCode> = buffer![7, 3, 7, 5];

    assert_eq!(&columns::distinct_first_seen(&codes)[..], &[7, 3, 5]);
}
