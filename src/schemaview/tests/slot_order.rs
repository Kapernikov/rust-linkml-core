//! `ClassView::slots()` comes back in the order Python's
//! `SchemaView.class_slots` gives, every time. The expected lists are what
//! linkml-runtime (Python) returns for `data/slot_order.yaml`, except that
//! linkml-runtime (Python) returns for `data/slot_order.yaml`, attributes
//! included: they keep their declaration order.

use linkml_schemaview::identifier::{converter_from_schema, Identifier};
use linkml_schemaview::io::from_yaml;
use linkml_schemaview::schemaview::SchemaView;
use std::path::PathBuf;

fn slot_names(class: &str) -> Vec<String> {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/data/slot_order.yaml");
    let schema = from_yaml(&path).unwrap();
    let mut sv = SchemaView::new();
    sv.add_schema(schema.clone()).unwrap();
    let conv = converter_from_schema(&schema);
    let cv = sv
        .get_class(&Identifier::new(class), &conv)
        .unwrap()
        .expect("class not found");
    cv.slots().iter().map(|s| s.name.clone()).collect()
}

#[test]
fn class_slots_follow_python_order() {
    let expected = [
        (
            "Child",
            vec![
                "s3", "s1", "s2", "zz", "aa", "m1", "p2", "p1", "pa", "n1", "g1", "ga",
            ],
        ),
        ("Parent", vec!["p2", "p1", "pa", "n1", "g1", "ga"]),
        ("GrandParent", vec!["g1", "ga"]),
        // Attributes declared z,a,m,q,b,x (not alphabetical) stay that way.
        ("Attrs", vec!["z", "a", "m", "q", "b", "x"]),
    ];
    // Repeat with fresh views: the order must not vary between runs.
    for _ in 0..8 {
        for (class, names) in &expected {
            assert_eq!(slot_names(class), *names, "{class}");
        }
    }
}
