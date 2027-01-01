use linkml_runtime::{
    diff, load_json_str, load_yaml_file, patch, DeltaOp, DiffOptions, LinkMLInstance,
    ValidationProblemType,
};
use linkml_schemaview::identifier::converter_from_schema;
use linkml_schemaview::io::from_yaml;
use linkml_schemaview::schemaview::{ClassView, SchemaView};
use linkml_schemaview::Converter;
use std::path::{Path, PathBuf};

fn data_path(name: &str) -> PathBuf {
    let mut p = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    p.push("tests");
    p.push("data");
    p.push(name);
    p
}

fn info_path(name: &str) -> PathBuf {
    let mut p = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    p.push("tests");
    p.push("data");
    p.push(name);
    p
}

fn class_in_schema(
    sv: &SchemaView,
    schema: &linkml_meta::SchemaDefinition,
    class_name: &str,
) -> ClassView {
    let schema_id = schema.id.as_str();
    sv.get_class_by_schema(schema_id, class_name)
        .unwrap()
        .expect("class not found")
}

fn load_instance(
    path: &Path,
    sv: &SchemaView,
    class: &ClassView,
    conv: &Converter,
) -> LinkMLInstance {
    load_yaml_file(path, sv, class, conv)
        .unwrap()
        .into_instance()
        .unwrap()
}

fn load_json_instance(
    text: &str,
    sv: &SchemaView,
    class: &ClassView,
    conv: &Converter,
) -> LinkMLInstance {
    load_json_str(text, sv, class, conv)
        .unwrap()
        .into_instance()
        .unwrap()
}

#[test]
fn diff_and_patch_person() {
    let schema = from_yaml(Path::new(&data_path("schema.yaml"))).unwrap();
    let mut sv = SchemaView::new();
    sv.add_schema(schema.clone()).unwrap();
    let conv = converter_from_schema(&schema);
    let class = class_in_schema(&sv, &schema, "Person");
    let src = load_instance(
        Path::new(&data_path("person_valid.yaml")),
        &sv,
        &class,
        &conv,
    );
    let tgt = load_instance(
        Path::new(&data_path("person_older.yaml")),
        &sv,
        &class,
        &conv,
    );

    let deltas = diff(&src, &tgt, DiffOptions::new(false));
    assert_eq!(deltas.len(), 1);
    // Ensure delta paths are navigable on respective values
    for d in &deltas {
        if d.old.is_some() {
            assert!(src.navigate_path(&d.path).is_some());
        }
        if d.new.is_some() {
            assert!(tgt.navigate_path(&d.path).is_some());
        }
    }

    let (patched, _trace) = patch(
        &src,
        &deltas,
        linkml_runtime::diff::PatchOptions {
            ignore_no_ops: true,
            treat_missing_as_null: false,
        },
    )
    .unwrap();
    let patched_json = patched.to_json();
    let target_json = tgt.to_json();
    let src_json = src.to_json();
    assert_ne!(patched_json, target_json);
    assert_eq!(patched_json.get("age"), target_json.get("age"));
    assert_eq!(patched_json.get("internal_id"), src_json.get("internal_id"));
}

#[test]
fn diff_ignore_missing_target() {
    let schema = from_yaml(Path::new(&data_path("schema.yaml"))).unwrap();
    let mut sv = SchemaView::new();
    sv.add_schema(schema.clone()).unwrap();
    let conv = converter_from_schema(&schema);
    let class = class_in_schema(&sv, &schema, "Person");
    let src = load_instance(
        Path::new(&data_path("person_valid.yaml")),
        &sv,
        &class,
        &conv,
    );
    let tgt = load_instance(
        Path::new(&data_path("person_partial.yaml")),
        &sv,
        &class,
        &conv,
    );

    let deltas = diff(&src, &tgt, DiffOptions::new(false));
    assert!(deltas.is_empty());
    let (patched, _trace) = patch(
        &src,
        &deltas,
        linkml_runtime::diff::PatchOptions {
            ignore_no_ops: true,
            treat_missing_as_null: false,
        },
    )
    .unwrap();
    let patched_json = patched.to_json();
    let src_json = src.to_json();
    assert_eq!(patched_json, src_json);
}

#[test]
fn diff_and_patch_personinfo() {
    let schema = from_yaml(Path::new(&info_path("personinfo.yaml"))).unwrap();
    let mut sv = SchemaView::new();
    sv.add_schema(schema.clone()).unwrap();
    let conv = converter_from_schema(&schema);
    let container = class_in_schema(&sv, &schema, "Container");
    let src = load_instance(
        Path::new(&info_path("example_personinfo_data.yaml")),
        &sv,
        &container,
        &conv,
    );
    let tgt = load_instance(
        Path::new(&info_path("example_personinfo_data_2.yaml")),
        &sv,
        &container,
        &conv,
    );

    let deltas = diff(&src, &tgt, DiffOptions::new(false));
    assert!(!deltas.is_empty());
    // Ensure delta paths are navigable on respective values, including mapping-list keys
    for d in &deltas {
        if d.old.is_some() {
            assert!(src.navigate_path(&d.path).is_some());
        }
        if d.new.is_some() {
            assert!(tgt.navigate_path(&d.path).is_some());
        }
    }
    let (patched, _trace) = patch(
        &src,
        &deltas,
        linkml_runtime::diff::PatchOptions {
            ignore_no_ops: true,
            treat_missing_as_null: false,
        },
    )
    .unwrap();
    assert_eq!(patched.to_json(), tgt.to_json());
}

#[test]
fn diff_null_and_missing_semantics() {
    use linkml_runtime::LinkMLInstance;
    let schema = from_yaml(Path::new(&data_path("schema.yaml"))).unwrap();
    let mut sv = SchemaView::new();
    sv.add_schema(schema.clone()).unwrap();
    let conv = converter_from_schema(&schema);
    let class = class_in_schema(&sv, &schema, "Person");

    let src = load_instance(
        Path::new(&data_path("person_valid.yaml")),
        &sv,
        &class,
        &conv,
    );

    // X -> null => update to null
    if let LinkMLInstance::Object { .. } = src.clone() {
        let mut tgt_json = src.to_json();
        if let serde_json::Value::Object(ref mut m) = tgt_json {
            m.insert("age".to_string(), serde_json::Value::Null);
        }
        let tgt = load_json_instance(
            &serde_json::to_string(&tgt_json).unwrap(),
            &sv,
            &class,
            &conv,
        );
        let deltas = diff(&src, &tgt, DiffOptions::new(false));
        assert!(deltas
            .iter()
            .any(|d| d.path == vec!["age".to_string()] && d.new == Some(serde_json::Value::Null)));
    }

    // null -> X => update from null
    if let LinkMLInstance::Object { .. } = src.clone() {
        let mut src_json = src.to_json();
        if let serde_json::Value::Object(ref mut m) = src_json {
            m.insert("age".to_string(), serde_json::Value::Null);
        }
        let src_with_null = load_json_instance(
            &serde_json::to_string(&src_json).unwrap(),
            &sv,
            &class,
            &conv,
        );
        let deltas = diff(&src_with_null, &src, DiffOptions::new(false));
        assert!(deltas.iter().any(|d| d.path == vec!["age".to_string()]
            && d.old == Some(serde_json::Value::Null)
            && d.new.is_some()));
    }

    // missing -> X => add
    if let LinkMLInstance::Object { .. } = src.clone() {
        let mut src_json = src.to_json();
        if let serde_json::Value::Object(ref mut m) = src_json {
            m.remove("age");
        }
        let src_missing = load_json_instance(
            &serde_json::to_string(&src_json).unwrap(),
            &sv,
            &class,
            &conv,
        );
        let deltas = diff(&src_missing, &src, DiffOptions::new(false));
        assert!(deltas
            .iter()
            .any(|d| d.path == vec!["age".to_string()] && d.old.is_none() && d.new.is_some()));
    }

    // X -> missing: ignored by default; produce update-to-null when treat_missing_as_null=true
    if let LinkMLInstance::Object { .. } = src.clone() {
        let mut tgt_json = src.to_json();
        if let serde_json::Value::Object(ref mut m) = tgt_json {
            m.remove("age");
        }
        let tgt_missing = load_json_instance(
            &serde_json::to_string(&tgt_json).unwrap(),
            &sv,
            &class,
            &conv,
        );
        let deltas = diff(&src, &tgt_missing, DiffOptions::new(false));
        assert!(deltas.iter().all(|d| d.path != vec!["age".to_string()]));
        let deltas2 = diff(&src, &tgt_missing, DiffOptions::new(true));
        assert!(deltas2
            .iter()
            .any(|d| d.path == vec!["age".to_string()] && d.new == Some(serde_json::Value::Null)))
    }
}

#[test]
fn personinfo_invalid_fails() {
    let schema = from_yaml(Path::new(&info_path("personinfo.yaml"))).unwrap();
    let mut sv = SchemaView::new();
    sv.add_schema(schema.clone()).unwrap();
    let conv = converter_from_schema(&schema);
    let class = class_in_schema(&sv, &schema, "Container");
    let outcome = load_yaml_file(
        Path::new(&info_path("example_personinfo_data_invalid.yaml")),
        &sv,
        &class,
        &conv,
    )
    .unwrap();
    let diags = outcome.validation_issues;
    assert!(diags.iter().any(
        |d| matches!(d.problem_type, ValidationProblemType::UndeclaredSlot)
            && d.subject.iter().any(|seg| seg == "unknown_attr")
    ));
}

#[test]
fn diff_and_patch_tolerate_validation_errors() {
    let schema = from_yaml(Path::new(&info_path("personinfo.yaml"))).unwrap();
    let mut sv = SchemaView::new();
    sv.add_schema(schema.clone()).unwrap();
    let conv = converter_from_schema(&schema);
    let container = class_in_schema(&sv, &schema, "Container");
    let invalid_result = load_yaml_file(
        Path::new(&info_path("container_person_bad_email.yaml")),
        &sv,
        &container,
        &conv,
    )
    .unwrap();
    assert!(invalid_result.has_errors());
    let invalid_instance = invalid_result
        .into_instance_tolerate_errors()
        .expect("instance should still be returned");
    let valid_instance = load_instance(
        Path::new(&info_path("example_personinfo_data.yaml")),
        &sv,
        &container,
        &conv,
    );
    let deltas = diff(&invalid_instance, &valid_instance, DiffOptions::new(false));
    assert!(!deltas.is_empty());
    let (patched, _trace) = patch(
        &invalid_instance,
        &deltas,
        linkml_runtime::diff::PatchOptions {
            ignore_no_ops: true,
            treat_missing_as_null: false,
        },
    )
    .unwrap();
    assert_eq!(patched.to_json(), valid_instance.to_json());
}

#[test]
fn diff_and_patch_invalid_target() {
    let schema = from_yaml(Path::new(&info_path("personinfo.yaml"))).unwrap();
    let mut sv = SchemaView::new();
    sv.add_schema(schema.clone()).unwrap();
    let conv = converter_from_schema(&schema);
    let container = class_in_schema(&sv, &schema, "Container");
    let valid_instance = load_instance(
        Path::new(&info_path("example_personinfo_data.yaml")),
        &sv,
        &container,
        &conv,
    );
    let invalid_result = load_yaml_file(
        Path::new(&info_path("container_person_bad_email.yaml")),
        &sv,
        &container,
        &conv,
    )
    .unwrap();
    assert!(invalid_result.has_errors());
    let invalid_instance = invalid_result
        .into_instance_tolerate_errors()
        .expect("instance should still be returned");
    let deltas = diff(&valid_instance, &invalid_instance, DiffOptions::new(false));
    assert!(!deltas.is_empty());
    let (patched, _trace) = patch(
        &valid_instance,
        &deltas,
        linkml_runtime::diff::PatchOptions {
            ignore_no_ops: true,
            treat_missing_as_null: false,
        },
    )
    .unwrap();
    assert_eq!(patched.to_json(), invalid_instance.to_json());
}

/// Regression: `treat_missing_as_null=false` must suppress `Remove` deltas for
/// mapping entries that are present in the source but absent in the target.
#[test]
fn diff_mapping_ignore_missing_target() {
    let schema = from_yaml(Path::new(&info_path("personinfo.yaml"))).unwrap();
    let mut sv = SchemaView::new();
    sv.add_schema(schema.clone()).unwrap();
    let conv = converter_from_schema(&schema);
    let person = class_in_schema(&sv, &schema, "Person");

    // Source has two familial relationships (mapping keyed by `role`).
    let source = load_json_instance(
        r#"{
            "id": "P:100",
            "name": "alice",
            "has_familial_relationships": {
                "brother": { "related_to": "P:001", "type": "SIBLING_OF" },
                "mother":  { "related_to": "P:002", "type": "PARENT_OF" }
            }
        }"#,
        &sv,
        &person,
        &conv,
    );

    // Target only has one — "mother" is absent.
    let target = load_json_instance(
        r#"{
            "id": "P:100",
            "name": "alice",
            "has_familial_relationships": {
                "brother": { "related_to": "P:001", "type": "SIBLING_OF" }
            }
        }"#,
        &sv,
        &person,
        &conv,
    );

    // Default: treat_missing_as_null=false → no Remove for "mother"
    let deltas = diff(&source, &target, DiffOptions::new(false));
    assert!(
        !deltas.iter().any(|d| d.op == DeltaOp::Remove),
        "expected no Remove deltas with treat_missing_as_null=false, got: {deltas:?}"
    );

    // With treat_missing_as_null=true → should produce a Remove for "mother"
    let deltas_strict = diff(&source, &target, DiffOptions::new(true));
    assert!(
        deltas_strict.iter().any(|d| d.op == DeltaOp::Remove
            && d.path
                .iter()
                .any(|seg| seg == "mother")),
        "expected a Remove delta for 'mother' with treat_missing_as_null=true, got: {deltas_strict:?}"
    );
}

/// Regression: removing an item from a list of inlined objects keyed by
/// identifier must produce a clean `Remove` delta addressed by id, not a
/// chain of shifted `Update` deltas. The bug is exposed when the removal is
/// from the middle of the list AND a trailing item also changes: positional
/// diff emits `Update(P:002→P:003')` + `Remove(P:003)`, and on patch the
/// label-resolver picks the just-updated P:003 for removal, silently
/// clobbering the trailing update.
#[test]
fn diff_and_patch_remove_from_keyed_list() {
    let schema = from_yaml(Path::new(&info_path("personinfo.yaml"))).unwrap();
    let mut sv = SchemaView::new();
    sv.add_schema(schema.clone()).unwrap();
    let conv = converter_from_schema(&schema);
    let container = class_in_schema(&sv, &schema, "Container");

    let src = load_json_instance(
        r#"{
            "objects": [
                {"id":"P:001","name":"a","objecttype":"https://w3id.org/linkml/examples/personinfo/Person"},
                {"id":"P:002","name":"b","objecttype":"https://w3id.org/linkml/examples/personinfo/Person"},
                {"id":"P:003","name":"c","objecttype":"https://w3id.org/linkml/examples/personinfo/Person"}
            ]
        }"#,
        &sv,
        &container,
        &conv,
    );
    let tgt = load_json_instance(
        r#"{
            "objects": [
                {"id":"P:001","name":"a","objecttype":"https://w3id.org/linkml/examples/personinfo/Person"},
                {"id":"P:003","name":"c-updated","objecttype":"https://w3id.org/linkml/examples/personinfo/Person"}
            ]
        }"#,
        &sv,
        &container,
        &conv,
    );

    let deltas = diff(&src, &tgt, DiffOptions::new(false));
    assert!(
        deltas.iter().any(|d| d.op == DeltaOp::Remove
            && d.path == vec!["objects".to_string(), "P:002".to_string()]),
        "expected Remove at objects/P:002 for the removed keyed item, got: {deltas:?}"
    );

    let (patched, trace) = patch(
        &src,
        &deltas,
        linkml_runtime::diff::PatchOptions {
            ignore_no_ops: true,
            treat_missing_as_null: false,
        },
    )
    .unwrap();
    assert!(
        trace.failed.is_empty(),
        "no delta should fail to apply, got failed: {:?}",
        trace.failed
    );
    assert_eq!(
        patched.to_json(),
        tgt.to_json(),
        "patched source should equal target after keyed-list remove"
    );
}

#[test]
fn diff_and_patch_multiple_removes_from_scalar_list() {
    // Regression: removing multiple items from an index-addressed list
    // must not shift indices so that later Removes target the wrong element.
    let schema = from_yaml(Path::new(&info_path("personinfo.yaml"))).unwrap();
    let mut sv = SchemaView::new();
    sv.add_schema(schema.clone()).unwrap();
    let conv = converter_from_schema(&schema);
    let class = class_in_schema(&sv, &schema, "Person");

    let src = load_json_instance(
        r#"{"id":"P:001","name":"fred","aliases":["a","b","c","d"]}"#,
        &sv,
        &class,
        &conv,
    );
    let tgt = load_json_instance(
        r#"{"id":"P:001","name":"fred","aliases":["a"]}"#,
        &sv,
        &class,
        &conv,
    );

    let deltas = diff(&src, &tgt, DiffOptions::new(false));
    let remove_count = deltas.iter().filter(|d| d.op == DeltaOp::Remove).count();
    assert_eq!(
        remove_count, 3,
        "expected 3 Remove deltas for b,c,d; got: {deltas:?}"
    );

    let (patched, trace) = patch(
        &src,
        &deltas,
        linkml_runtime::diff::PatchOptions {
            ignore_no_ops: true,
            treat_missing_as_null: false,
        },
    )
    .unwrap();
    assert!(
        trace.failed.is_empty(),
        "no delta should fail to apply, got failed: {:?}",
        trace.failed
    );
    assert_eq!(
        patched.to_json(),
        tgt.to_json(),
        "patched source should equal target after multi-remove"
    );
}

/// Regression: a `float`-ranged slot whose value is supplied as a JSON integer
/// (`114`) must box to the same representation as the equivalent float (`114.0`)
/// so the two compare equal and produce no spurious `Update` delta.
/// See design doc `57-int-float-spurious-delta`.
#[test]
fn diff_int_vs_float_no_spurious_delta_on_float_range() {
    use linkml_runtime::LinkMLInstance;
    let schema = from_yaml(Path::new(&info_path("personinfo.yaml"))).unwrap();
    let mut sv = SchemaView::new();
    sv.add_schema(schema.clone()).unwrap();
    let conv = converter_from_schema(&schema);
    let person = class_in_schema(&sv, &schema, "Person");

    // `duration` (range: float) supplied as a bare integer — mimics a value
    // round-tripped through a layer with no int/float distinction.
    let as_int = load_json_instance(
        r#"{
            "id": "P:1",
            "name": "Alice",
            "has_employment_history": [
                { "started_at_time": "2019-01-01", "duration": 114 }
            ]
        }"#,
        &sv,
        &person,
        &conv,
    );
    // The same value supplied as a float — mimics a server-authored value.
    let as_float = load_json_instance(
        r#"{
            "id": "P:1",
            "name": "Alice",
            "has_employment_history": [
                { "started_at_time": "2019-01-01", "duration": 114.0 }
            ]
        }"#,
        &sv,
        &person,
        &conv,
    );

    // Boxing must canonicalise the integer to a float.
    let duration = as_int
        .navigate_path(["has_employment_history", "0", "duration"])
        .unwrap();
    if let LinkMLInstance::Scalar { value, .. } = duration {
        assert!(
            value.is_f64(),
            "integer supplied for a float range should box as f64, got {value:?}"
        );
    } else {
        panic!("expected scalar duration");
    }

    // No spurious delta in either direction.
    assert!(
        diff(&as_int, &as_float, DiffOptions::new(false)).is_empty(),
        "int vs float of the same value must not diff"
    );
    assert!(
        diff(&as_float, &as_int, DiffOptions::new(false)).is_empty(),
        "float vs int of the same value must not diff"
    );

    // A genuine numeric change must still be detected.
    let changed = load_json_instance(
        r#"{
            "id": "P:1",
            "name": "Alice",
            "has_employment_history": [
                { "started_at_time": "2019-01-01", "duration": 116 }
            ]
        }"#,
        &sv,
        &person,
        &conv,
    );
    let deltas = diff(&as_int, &changed, DiffOptions::new(false));
    assert!(
        deltas
            .iter()
            .any(|d| d.op == DeltaOp::Update && d.path.iter().any(|seg| seg == "duration")),
        "a real change to a float field must still diff, got: {deltas:?}"
    );
}

/// Regression (symmetric direction): an `integer`-ranged slot whose value is
/// supplied as a whole float (`30.0`) must box to the same integer as `30`, so
/// the two compare equal and produce no spurious `Update` delta. A fractional
/// value (`30.5`) must NOT be coerced — it is left intact for validation.
/// See design doc `57-int-float-spurious-delta`.
#[test]
fn diff_float_vs_int_no_spurious_delta_on_integer_range() {
    use linkml_runtime::LinkMLInstance;
    let schema = from_yaml(Path::new(&info_path("personinfo.yaml"))).unwrap();
    let mut sv = SchemaView::new();
    sv.add_schema(schema.clone()).unwrap();
    let conv = converter_from_schema(&schema);
    let person = class_in_schema(&sv, &schema, "Person");

    // `age_in_years` (range: integer) supplied as a whole float.
    let as_float = load_json_instance(
        r#"{ "id": "P:1", "name": "Alice", "age_in_years": 30.0 }"#,
        &sv,
        &person,
        &conv,
    );
    let as_int = load_json_instance(
        r#"{ "id": "P:1", "name": "Alice", "age_in_years": 30 }"#,
        &sv,
        &person,
        &conv,
    );

    // Boxing must canonicalise the whole float to an integer.
    let age = as_float.navigate_path(["age_in_years"]).unwrap();
    if let LinkMLInstance::Scalar { value, .. } = age {
        assert!(
            value.is_i64() || value.is_u64(),
            "whole float supplied for an integer range should box as integer, got {value:?}"
        );
    } else {
        panic!("expected scalar age_in_years");
    }

    assert!(
        diff(&as_float, &as_int, DiffOptions::new(false)).is_empty(),
        "whole float vs int of the same value must not diff"
    );
    assert!(
        diff(&as_int, &as_float, DiffOptions::new(false)).is_empty(),
        "int vs whole float of the same value must not diff"
    );

    // A fractional value must be left intact (not coerced), so it is flagged
    // by validation and still differs from the integer.
    let loaded = load_json_str(
        r#"{ "id": "P:1", "name": "Alice", "age_in_years": 30.5 }"#,
        &sv,
        &person,
        &conv,
    )
    .unwrap();
    assert!(
        loaded.has_errors(),
        "a fractional value for an integer range must be a validation error"
    );
    let fractional = loaded.into_instance_tolerate_errors().unwrap();
    let frac_age = fractional.navigate_path(["age_in_years"]).unwrap();
    if let LinkMLInstance::Scalar { value, .. } = frac_age {
        assert!(
            value.is_f64(),
            "a fractional value must not be coerced to integer, got {value:?}"
        );
    } else {
        panic!("expected scalar age_in_years");
    }
    assert!(
        !diff(&as_int, &fractional, DiffOptions::new(false)).is_empty(),
        "30 vs 30.5 must still diff"
    );
}
