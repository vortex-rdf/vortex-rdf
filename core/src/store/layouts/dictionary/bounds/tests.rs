use vortex_array::dtype::Nullability;

use super::testing::rows_of;
use super::*;
use crate::io::container::{StoreComponentDescriptor, StoreComponentRole};

/// A window's two terms, owned.
fn row(first: &str, last: &str) -> (String, String) {
    (first.to_owned(), last.to_owned())
}

/// The component's rows are two strings, neither nullable.
#[test]
fn the_columns_are_the_two_terms() {
    let DType::Struct(fields, Nullability::NonNullable) = dtype() else {
        panic!("the component's rows are a struct");
    };
    let names: Vec<&str> = fields.names().iter().map(AsRef::as_ref).collect();
    assert_eq!(names, ["first", "last"]);
    for field in fields.fields() {
        assert_eq!(field, DType::Utf8(Nullability::NonNullable));
    }
}

/// The component holds a row a window, the window's first and last term,
/// under a descriptor that lets a reader skip it.
#[tokio::test]
async fn the_component_holds_a_row_a_window() {
    let write = to_write([("<a>", "<c>"), ("<d>", "_:b")]).unwrap();

    assert_eq!(
        write.descriptor,
        StoreComponentDescriptor {
            name: "dictionary:windows".into(),
            role: StoreComponentRole::Other,
            implementation: "window-bounds".into(),
            version: 1,
            required: false,
            sorted: true,
            bracketed_iris: false,
            sections: None,
            dtype: dtype(),
            rules: Default::default(),
        }
    );
    assert_eq!(
        rows_of(&write).await,
        [row("<a>", "<c>"), row("<d>", "_:b")]
    );
}

/// A dictionary of no terms has no window: the component holds no row.
#[tokio::test]
async fn no_window_is_no_row() {
    let write = to_write([]).unwrap();

    assert_eq!(write.source.dtype(), &dtype());
    assert_eq!(rows_of(&write).await, []);
}
