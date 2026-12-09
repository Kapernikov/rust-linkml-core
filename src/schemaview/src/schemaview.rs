use std::borrow::Cow;
use std::collections::HashMap;
use std::fmt;
use std::fs::File;
use std::io::{Read, Write};
use std::path::Path;
use std::sync::{Arc, RwLock, RwLockReadGuard, RwLockWriteGuard, Weak};

use crate::converter::Converter;
use crate::identifier::{
    converter_from_schema, converter_from_schemas_reporting, Identifier, IdentifierError,
    PrefixCollision, Uri,
};
use crate::snapshot::{
    ResolvedImport, SchemaEntry, SchemaViewSnapshot, SCHEMAVIEW_SNAPSHOT_VERSION,
};
use arc_swap::{ArcSwap, Guard};
use linkml_meta::{EnumDefinition, SchemaDefinition, TypeDefinition};

use crate::curie::curie2uri;
// re-export views from submodules
pub use crate::classview::ClassView;
pub use crate::enumview::EnumView;
pub use crate::slotview::{SlotContainerMode, SlotInlineMode, SlotView};

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct SlotKey {
    schema_uri: String,
    owner: Option<String>,
    name: String,
}

impl SlotKey {
    fn new(schema_uri: impl Into<String>, owner: Option<String>, name: impl Into<String>) -> Self {
        SlotKey {
            schema_uri: schema_uri.into(),
            owner,
            name: name.into(),
        }
    }

    fn scoped_identifier(&self) -> String {
        match &self.owner {
            Some(owner) => format!("{}::{}::{}", self.schema_uri, owner, self.name),
            None => format!("{}::{}", self.schema_uri, self.name),
        }
    }
}

#[derive(Debug)]
pub enum SchemaViewError {
    IdentifierError(IdentifierError),
    NoPrimarySchema(String),
    NotFound,
    NoConverterForSchema(String),
    AddSchemaError(String),
    SnapshotVersionMismatch { expected: u32, actual: u32 },
    Serialization(String),
    Deserialization(String),
    Io(String),
    SchemaViewMismatch,
}

impl fmt::Display for SchemaViewError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SchemaViewError::IdentifierError(err) => write!(f, "identifier error: {:?}", err),
            SchemaViewError::NoPrimarySchema(schema) => {
                write!(f, "no primary schema set (last seen: {schema})")
            }
            SchemaViewError::NotFound => write!(f, "item not found"),
            SchemaViewError::NoConverterForSchema(schema) => {
                write!(f, "no converter for schema {schema}")
            }
            SchemaViewError::AddSchemaError(msg) => write!(f, "failed to add schema: {msg}"),
            SchemaViewError::SnapshotVersionMismatch { expected, actual } => write!(
                f,
                "snapshot version mismatch (expected {expected}, got {actual})"
            ),
            SchemaViewError::Serialization(msg) => write!(f, "serialization error: {msg}"),
            SchemaViewError::Deserialization(msg) => write!(f, "deserialization error: {msg}"),
            SchemaViewError::Io(msg) => write!(f, "io error: {msg}"),
            SchemaViewError::SchemaViewMismatch => {
                write!(f, "class views originate from different schema views")
            }
        }
    }
}

impl std::error::Error for SchemaViewError {}

impl From<IdentifierError> for SchemaViewError {
    fn from(err: IdentifierError) -> Self {
        SchemaViewError::IdentifierError(err)
    }
}

#[derive(Clone)]
pub(crate) struct SchemaViewData {
    pub(crate) schema_definitions: HashMap<String, SchemaDefinition>,
    /**
     * A map of all resolved schema imports, having (schema ID where the import was, import name):  imported schema ID
     * So, if schema with ID X imported a schema using the uri ./y.yml that had schema ID Y, this would contain a tuple (X, ./y.yml): Y
     * we need to keep this because sometimes the ID of the imported schema is different from the URL the schema was refered to by the import
     */
    pub(crate) resolved_schema_imports: HashMap<(String, String), String>,
    pub(crate) primary_schema: Option<String>,
    pub(crate) converters: HashMap<String, Arc<Converter>>,
}

pub(crate) struct SchemaIndex {
    pub(crate) class_uri_index: HashMap<String, (String, String)>,
    pub(crate) class_name_index: HashMap<String, (String, String)>,
    pub(crate) slot_uri_index: HashMap<String, Vec<SlotKey>>,
    pub(crate) slot_name_index: HashMap<String, Vec<SlotKey>>,
    pub(crate) slot_entries: HashMap<SlotKey, SlotView>,
    pub(crate) clas_view_cache: HashMap<(String, String), ClassView>,
    pub(crate) enum_uri_index: HashMap<String, (String, String)>,
    pub(crate) enum_name_index: HashMap<String, (String, String)>,
    pub(crate) class_id_index: HashMap<(String, String), CanonicalIds>,
    pub(crate) slot_id_index: HashMap<SlotKey, CanonicalIds>,
    pub(crate) enum_id_index: HashMap<(String, String), CanonicalIds>,
}

impl SchemaIndex {
    pub fn new() -> Self {
        SchemaIndex {
            class_uri_index: HashMap::new(),
            class_name_index: HashMap::new(),
            slot_uri_index: HashMap::new(),
            clas_view_cache: HashMap::new(),
            slot_name_index: HashMap::new(),
            slot_entries: HashMap::new(),
            enum_uri_index: HashMap::new(),
            enum_name_index: HashMap::new(),
            class_id_index: HashMap::new(),
            slot_id_index: HashMap::new(),
            enum_id_index: HashMap::new(),
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct CanonicalIds {
    canonical_uri: Identifier,
    canonical_curie: Option<Identifier>,
    native_uri: Identifier,
    native_curie: Option<Identifier>,
}

impl CanonicalIds {
    fn new(
        canonical_uri: Identifier,
        canonical_curie: Option<Identifier>,
        native_uri: Identifier,
        native_curie: Option<Identifier>,
    ) -> Self {
        CanonicalIds {
            canonical_uri,
            canonical_curie,
            native_uri,
            native_curie,
        }
    }

    pub(crate) fn canonical_uri(&self) -> Identifier {
        self.canonical_uri.clone()
    }

    pub(crate) fn canonical_curie(&self) -> Option<Identifier> {
        self.canonical_curie.clone()
    }

    pub(crate) fn native_uri(&self) -> Identifier {
        self.native_uri.clone()
    }

    pub(crate) fn native_curie(&self) -> Option<Identifier> {
        self.native_curie.clone()
    }
}

fn fallback_uri(schema: &SchemaDefinition, local_name: &str) -> String {
    let base = schema.id.trim_end_matches('/');
    if base.is_empty() {
        local_name.to_string()
    } else {
        format!("{}/{}", base, local_name)
    }
}

fn to_uri_identifier(candidate: &str, conv: &Converter, fallback: &str) -> Identifier {
    let candidate_id = Identifier::new(candidate);
    match candidate_id.to_uri(conv) {
        Ok(uri) => Identifier::Uri(uri),
        Err(_) => {
            if candidate.contains("://") {
                Identifier::Uri(Uri(candidate.to_string()))
            } else {
                Identifier::Uri(Uri(fallback.to_string()))
            }
        }
    }
}

fn to_curie_identifier(candidate: &str, conv: &Converter) -> Option<Identifier> {
    let candidate_id = Identifier::new(candidate);
    match &candidate_id {
        Identifier::Curie(_) => Some(candidate_id),
        Identifier::Uri(_) => candidate_id.to_curie(conv).ok().map(Identifier::Curie),
        Identifier::Name(_) => None,
    }
}

/// LinkML's `camelcase` from `linkml_runtime.utils.formatutils`:
/// strip, drop commas, split on runs of underscores or whitespace,
/// capitalise each piece, concatenate.
/// Mirrors `SchemaView.get_uri` default for `ClassDefinition`.
fn linkml_camelcase(name: &str) -> String {
    let cleaned = name.trim().replace(',', "");
    let mut out = String::with_capacity(cleaned.len());
    for word in cleaned.split(|c: char| c == '_' || c.is_whitespace()) {
        if word.is_empty() {
            continue;
        }
        let mut chars = word.chars();
        if let Some(first) = chars.next() {
            for u in first.to_uppercase() {
                out.push(u);
            }
            out.push_str(chars.as_str());
        }
    }
    out
}

/// LinkML's `underscore` from `linkml_runtime.utils.formatutils`:
/// collapse whitespace runs into `_` and turn `-` into `_`.
/// Mirrors `SchemaView.get_uri` default for `SlotDefinition` / `TypeDefinition`.
fn linkml_underscore(name: &str) -> String {
    let cleaned = name.trim().replace(',', "").replace('-', "_");
    let mut out = String::with_capacity(cleaned.len());
    let mut in_ws = false;
    for c in cleaned.chars() {
        if c.is_whitespace() {
            if !in_ws {
                out.push('_');
                in_ws = true;
            }
        } else {
            out.push(c);
            in_ws = false;
        }
    }
    out
}

/// Default CURIE for a class without an explicit `class_uri`, per LinkML spec.
fn default_class_curie(default_prefix: &str, class_name: &str) -> String {
    format!("{}:{}", default_prefix, linkml_camelcase(class_name))
}

/// Default CURIE for a slot without an explicit `slot_uri`, per LinkML spec.
fn default_slot_curie(default_prefix: &str, slot_name: &str) -> String {
    format!("{}:{}", default_prefix, linkml_underscore(slot_name))
}

/// Default CURIE for an enum without an explicit `enum_uri`, per LinkML spec.
/// Enum names are not transformed.
fn default_enum_curie(default_prefix: &str, enum_name: &str) -> String {
    format!("{}:{}", default_prefix, enum_name)
}

fn compute_class_canonical_ids(
    schema: &SchemaDefinition,
    class_name: &str,
    class_def: &linkml_meta::ClassDefinition,
    conv: &Converter,
) -> CanonicalIds {
    let default_prefix = schema.default_prefix.as_deref().unwrap_or(&schema.name);
    let default_curie = if class_name.contains(':') && class_def.class_uri.is_none() {
        class_name.to_string()
    } else {
        default_class_curie(default_prefix, class_name)
    };
    let fallback = fallback_uri(schema, class_name);
    let canonical_source = class_def
        .class_uri
        .as_deref()
        .unwrap_or(default_curie.as_str());
    let canonical_uri = to_uri_identifier(canonical_source, conv, &fallback);
    let canonical_curie = to_curie_identifier(canonical_source, conv)
        .or_else(|| to_curie_identifier(&fallback, conv));
    let native_uri = to_uri_identifier(default_curie.as_str(), conv, &fallback);
    let native_curie = to_curie_identifier(default_curie.as_str(), conv);
    CanonicalIds::new(canonical_uri, canonical_curie, native_uri, native_curie)
}

fn compute_slot_canonical_ids_from_parts(
    schema: &SchemaDefinition,
    slot_name: &str,
    explicit_uri: Option<&str>,
    conv: &Converter,
) -> CanonicalIds {
    let default_prefix = schema.default_prefix.as_deref().unwrap_or(&schema.name);
    let default_curie = if slot_name.contains(':') && explicit_uri.is_none() {
        slot_name.to_string()
    } else {
        default_slot_curie(default_prefix, slot_name)
    };
    let fallback = fallback_uri(schema, slot_name);
    let canonical_source = explicit_uri.unwrap_or(default_curie.as_str());
    let canonical_uri = to_uri_identifier(canonical_source, conv, &fallback);
    let canonical_curie = to_curie_identifier(canonical_source, conv)
        .or_else(|| to_curie_identifier(&fallback, conv));
    let native_uri = to_uri_identifier(default_curie.as_str(), conv, &fallback);
    let native_curie = to_curie_identifier(default_curie.as_str(), conv);
    CanonicalIds::new(canonical_uri, canonical_curie, native_uri, native_curie)
}

fn compute_enum_canonical_ids(
    schema: &SchemaDefinition,
    enum_name: &str,
    enum_def: &EnumDefinition,
    conv: &Converter,
) -> CanonicalIds {
    let default_prefix = schema.default_prefix.as_deref().unwrap_or(&schema.name);
    let default_curie = if enum_name.contains(':') && enum_def.enum_uri.is_none() {
        enum_name.to_string()
    } else {
        default_enum_curie(default_prefix, enum_name)
    };
    let fallback = fallback_uri(schema, enum_name);
    let canonical_source = enum_def
        .enum_uri
        .as_deref()
        .unwrap_or(default_curie.as_str());
    let canonical_uri = to_uri_identifier(canonical_source, conv, &fallback);
    let canonical_curie = to_curie_identifier(canonical_source, conv)
        .or_else(|| to_curie_identifier(&fallback, conv));
    let native_uri = to_uri_identifier(default_curie.as_str(), conv, &fallback);
    let native_curie = to_curie_identifier(default_curie.as_str(), conv);
    CanonicalIds::new(canonical_uri, canonical_curie, native_uri, native_curie)
}

impl SchemaViewData {
    pub fn new() -> Self {
        SchemaViewData {
            schema_definitions: HashMap::new(),
            resolved_schema_imports: HashMap::new(),
            primary_schema: None,
            converters: HashMap::new(),
        }
    }
}

/// Central entry point for querying a collection of LinkML schemas.
///
/// A `SchemaView` holds one or more [`SchemaDefinition`]s (a primary schema
/// plus its imports) and provides lookup methods for classes, slots, enums,
/// and types across all loaded schemas. Prefix/URI resolution is handled
/// automatically via per-schema [`Converter`]s.
///
/// Cloning is cheap (shared `Arc` internals).
#[derive(Clone)]
pub struct SchemaView {
    pub(crate) data: Arc<ArcSwap<SchemaViewData>>,
    pub(crate) index: Arc<RwLock<SchemaIndex>>,
}

/// Non-owning counterpart of [`SchemaView`].
#[derive(Clone)]
pub(crate) struct WeakSchemaView {
    data: Weak<ArcSwap<SchemaViewData>>,
    index: Weak<RwLock<SchemaIndex>>,
}

impl WeakSchemaView {
    fn upgrade(&self) -> Option<SchemaView> {
        Some(SchemaView {
            data: self.data.upgrade()?,
            index: self.index.upgrade()?,
        })
    }
}

/// The back-reference a view keeps to the [`SchemaView`] it was resolved from.
///
/// The schema index caches views (`slot_entries`, `clas_view_cache`), and views
/// cache other views (a class's slots, a slot's range info). A strong
/// back-reference in any of those cached copies would form an `Arc` cycle
/// through `SchemaView::index`, and the schema would never be freed.
///
/// So the rule is: every view stored *inside* the index or inside another
/// view holds a [`SvRef::Weak`] (see the `downgrade` helpers on the views), and
/// every view handed out *by value* holds a [`SvRef::Strong`], so it keeps the
/// schema alive on its own. `Clone` enforces the second half: cloning a weak
/// reference yields a strong one, so a view cloned out of a cache (which is how
/// every lookup returns one) owns the schema.
///
/// A weak reference is only reachable by borrowing it out of a cache that a
/// strong reference (a `SchemaView` or a handed-out view) keeps alive, so
/// upgrading it always succeeds; a failure means that invariant was broken.
pub(crate) enum SvRef {
    Strong(SchemaView),
    Weak(WeakSchemaView),
}

impl SvRef {
    pub(crate) fn get(&self) -> Cow<'_, SchemaView> {
        match self {
            SvRef::Strong(sv) => Cow::Borrowed(sv),
            SvRef::Weak(weak) => Cow::Owned(weak.upgrade().expect(
                "schema view dropped while a view borrowed from it was in use; \
                 a cached view must only be reached through a live view",
            )),
        }
    }

    pub(crate) fn downgrade(&self) -> SvRef {
        match self {
            SvRef::Strong(sv) => SvRef::Weak(sv.downgrade()),
            SvRef::Weak(weak) => SvRef::Weak(weak.clone()),
        }
    }
}

impl Clone for SvRef {
    /// Always yields a strong reference; see the type docs.
    fn clone(&self) -> Self {
        SvRef::Strong(self.get().into_owned())
    }
}

impl From<&SchemaView> for SvRef {
    fn from(sv: &SchemaView) -> Self {
        SvRef::Strong(sv.clone())
    }
}

impl Default for SchemaView {
    fn default() -> Self {
        Self::new()
    }
}

impl SchemaView {
    pub fn new() -> Self {
        SchemaView {
            data: Arc::new(ArcSwap::from_pointee(SchemaViewData::new())),
            index: Arc::new(RwLock::new(SchemaIndex::new())),
        }
    }

    pub(crate) fn data(&self) -> Guard<Arc<SchemaViewData>> {
        self.data.load()
    }

    fn with_data<F, R>(&self, f: F) -> R
    where
        F: FnOnce(&SchemaViewData) -> R,
    {
        let guard = self.data();
        f(guard.as_ref())
    }

    fn update_data<F, R>(&self, mutator: F) -> R
    where
        F: FnOnce(&mut SchemaViewData) -> R,
    {
        let current = self.data.load_full();
        let mut cloned = (*current).clone();
        let result = mutator(&mut cloned);
        self.data.store(Arc::new(cloned));
        result
    }

    fn register_slot_view<I, J>(
        &self,
        key: SlotKey,
        slot_view: SlotView,
        names: I,
        uris: J,
        canonical_ids: CanonicalIds,
    ) where
        I: IntoIterator<Item = String>,
        J: IntoIterator<Item = String>,
    {
        let mut index = self.write_index();
        index
            .slot_entries
            .insert(key.clone(), slot_view.downgrade());
        index.slot_id_index.insert(key.clone(), canonical_ids);
        for name in names {
            let entry = index.slot_name_index.entry(name).or_default();
            if !entry.contains(&key) {
                entry.push(key.clone());
            }
        }
        for uri in uris {
            let entry = index.slot_uri_index.entry(uri).or_default();
            if !entry.contains(&key) {
                entry.push(key.clone());
            }
        }
        let scoped = key.scoped_identifier();
        let entry = index.slot_uri_index.entry(scoped).or_default();
        if !entry.contains(&key) {
            entry.push(key);
        }
    }

    pub(crate) fn downgrade(&self) -> WeakSchemaView {
        WeakSchemaView {
            data: Arc::downgrade(&self.data),
            index: Arc::downgrade(&self.index),
        }
    }

    /// Check whether two views reference the same underlying schema data.
    pub fn is_same(&self, other: &SchemaView) -> bool {
        Arc::ptr_eq(&self.data, &other.data)
    }

    /// Build a serializable snapshot of this `SchemaView`.
    ///
    /// The snapshot contains every schema definition, resolved import entry, and primary-schema
    /// pointer so the view can be reconstructed elsewhere without re-running import resolution.
    pub fn to_snapshot(&self) -> SchemaViewSnapshot {
        let data = self.data();
        let primary_schema = data.primary_schema.clone();
        let mut schemas: Vec<SchemaEntry> = data
            .schema_definitions
            .iter()
            .map(|(schema_id, definition)| SchemaEntry {
                schema_id: schema_id.clone(),
                definition: definition.clone(),
            })
            .collect();
        if let Some(primary) = &primary_schema {
            schemas.sort_by(|a, b| {
                let a_key = (
                    a.schema_id.as_str() != primary.as_str(),
                    a.schema_id.as_str(),
                );
                let b_key = (
                    b.schema_id.as_str() != primary.as_str(),
                    b.schema_id.as_str(),
                );
                a_key.cmp(&b_key)
            });
        } else {
            schemas.sort_by(|a, b| a.schema_id.cmp(&b.schema_id));
        }

        let mut resolved_imports: Vec<ResolvedImport> = data
            .resolved_schema_imports
            .iter()
            .map(
                |((importer_schema_id, import_reference), resolved_schema_id)| ResolvedImport {
                    importer_schema_id: importer_schema_id.clone(),
                    import_reference: import_reference.clone(),
                    resolved_schema_id: resolved_schema_id.clone(),
                },
            )
            .collect();
        resolved_imports.sort_by(|a, b| {
            let a_key = (
                a.importer_schema_id.as_str(),
                a.import_reference.as_str(),
                a.resolved_schema_id.as_str(),
            );
            let b_key = (
                b.importer_schema_id.as_str(),
                b.import_reference.as_str(),
                b.resolved_schema_id.as_str(),
            );
            a_key.cmp(&b_key)
        });

        SchemaViewSnapshot {
            format_version: SCHEMAVIEW_SNAPSHOT_VERSION,
            primary_schema,
            schemas,
            resolved_imports,
        }
    }

    /// Create a `SchemaView` from a previously serialized snapshot.
    ///
    /// The resulting view mirrors the original including class/slot indexes once lazily rebuilt.
    pub fn from_snapshot(snapshot: SchemaViewSnapshot) -> Result<Self, SchemaViewError> {
        if snapshot.format_version != SCHEMAVIEW_SNAPSHOT_VERSION {
            return Err(SchemaViewError::SnapshotVersionMismatch {
                expected: SCHEMAVIEW_SNAPSHOT_VERSION,
                actual: snapshot.format_version,
            });
        }
        let mut view = SchemaView::new();

        // Order entries primary-first so the index "first wins" tie-breaking
        // (class/enum name and uri indexes use `or_insert_with`) matches the
        // incremental `add_schema` path exactly.
        let mut entries = snapshot.schemas;
        let mut ordered: Vec<SchemaEntry> = Vec::with_capacity(entries.len());
        if let Some(primary) = &snapshot.primary_schema {
            if let Some(idx) = entries.iter().position(|entry| &entry.schema_id == primary) {
                ordered.push(entries.remove(idx));
            }
        }
        ordered.extend(entries);
        let ordered_ids: Vec<String> = ordered.iter().map(|e| e.schema_id.clone()).collect();

        // Build the entire `SchemaViewData` in a single pass and store it once.
        // Going through `add_schema` per entry would deep-clone the growing
        // `schema_definitions` map on every insert (O(n^2) over the schema set).
        let mut data = SchemaViewData::new();
        for entry in &ordered {
            let conv = converter_from_schema(&entry.definition);
            data.converters
                .insert(entry.schema_id.clone(), Arc::new(conv));
        }
        data.primary_schema = snapshot.primary_schema;
        data.resolved_schema_imports = snapshot
            .resolved_imports
            .into_iter()
            .map(|ri| {
                (
                    (ri.importer_schema_id, ri.import_reference),
                    ri.resolved_schema_id,
                )
            })
            .collect();
        for entry in ordered {
            data.schema_definitions
                .insert(entry.schema_id.clone(), entry.definition);
        }
        view.data.store(Arc::new(data));

        // Index every schema. Indexing only reads the per-schema converter and
        // definition (kept alive by the `Arc` we just stored), so it borrows
        // `&mut view` without touching `view.data` again.
        let stored = view.data.load_full();
        for schema_uri in &ordered_ids {
            let def = stored
                .schema_definitions
                .get(schema_uri)
                .expect("definition was just inserted");
            let conv = stored
                .converters
                .get(schema_uri)
                .expect("converter was just inserted");
            view.index_schema_classes(schema_uri, def, conv)
                .map_err(|e| SchemaViewError::AddSchemaError(format!("{:?}", e)))?;
            view.index_schema_slots(schema_uri, def, conv)
                .map_err(|e| SchemaViewError::AddSchemaError(format!("{:?}", e)))?;
            view.index_schema_enums(schema_uri, def, conv)
                .map_err(|e| SchemaViewError::AddSchemaError(format!("{:?}", e)))?;
        }

        Ok(view)
    }

    /// Serialize this view into a YAML snapshot string.
    pub fn to_snapshot_yaml(&self) -> Result<String, SchemaViewError> {
        yaml_serde::to_string(&self.to_snapshot())
            .map_err(|e| SchemaViewError::Serialization(e.to_string()))
    }

    /// Deserialize a `SchemaView` from a YAML snapshot string.
    pub fn from_snapshot_yaml(data: &str) -> Result<Self, SchemaViewError> {
        let snapshot: SchemaViewSnapshot = yaml_serde::from_str(data)
            .map_err(|e| SchemaViewError::Deserialization(e.to_string()))?;
        SchemaView::from_snapshot(snapshot)
    }

    /// Persist this view's snapshot to `path` in YAML format.
    pub fn to_snapshot_file<P: AsRef<Path>>(&self, path: P) -> Result<(), SchemaViewError> {
        let yaml = self.to_snapshot_yaml()?;
        let mut file = File::create(path).map_err(|e| SchemaViewError::Io(e.to_string()))?;
        file.write_all(yaml.as_bytes())
            .map_err(|e| SchemaViewError::Io(e.to_string()))
    }

    /// Load a `SchemaView` snapshot stored in YAML format on disk.
    pub fn from_snapshot_file<P: AsRef<Path>>(path: P) -> Result<Self, SchemaViewError> {
        let mut file = File::open(path).map_err(|e| SchemaViewError::Io(e.to_string()))?;
        let mut contents = String::new();
        file.read_to_string(&mut contents)
            .map_err(|e| SchemaViewError::Io(e.to_string()))?;
        SchemaView::from_snapshot_yaml(&contents)
    }

    pub fn _get_resolved_schema_imports(&self) -> HashMap<(String, String), String> {
        // this is a private method to get the resolved schema imports
        // it is used in tests and should not be used in production code
        self.data().resolved_schema_imports.clone()
    }

    fn index(&self) -> RwLockReadGuard<'_, SchemaIndex> {
        self.index
            .read()
            .unwrap_or_else(|poison| poison.into_inner())
    }

    fn write_index(&self) -> RwLockWriteGuard<'_, SchemaIndex> {
        self.index
            .write()
            .unwrap_or_else(|poison| poison.into_inner())
    }

    pub(crate) fn class_canonical_ids(
        &self,
        schema_uri: &str,
        class_name: &str,
    ) -> Option<CanonicalIds> {
        let key = (schema_uri.to_string(), class_name.to_string());
        self.index().class_id_index.get(&key).cloned()
    }

    pub(crate) fn slot_canonical_ids(
        &self,
        schema_uri: &str,
        owner: Option<&str>,
        slot_name: &str,
    ) -> Option<CanonicalIds> {
        let key = SlotKey::new(
            schema_uri.to_string(),
            owner.map(|s| s.to_string()),
            slot_name.to_string(),
        );
        self.index().slot_id_index.get(&key).cloned()
    }

    pub(crate) fn enum_canonical_ids(
        &self,
        schema_uri: &str,
        enum_name: &str,
    ) -> Option<CanonicalIds> {
        let key = (schema_uri.to_string(), enum_name.to_string());
        self.index().enum_id_index.get(&key).cloned()
    }

    /// Returns the tree root class: either the explicitly named class, or
    /// the class marked with `tree_root=True` in the primary schema.
    pub fn get_tree_root_or(&self, class_name: Option<&str>) -> Option<ClassView> {
        let converter = self.converter_for_primary_schema()?;
        // if there is a class_name then its simple!
        if let Some(name) = class_name {
            if let Ok(Some(cv)) = self.get_class(&Identifier::new(name), &converter) {
                return Some(cv);
            }
        } else {
            // find a class with tree_root set to true in the primary schema
            let data = self.data();
            if let Some(primary) = &data.primary_schema {
                if let Some(schema) = data.schema_definitions.get(primary) {
                    if let Some(classes) = &schema.classes {
                        for (name, class_def) in classes {
                            if class_def.tree_root.is_some_and(|x| x) {
                                if let Ok(Some(cv)) =
                                    self.get_class(&Identifier::new(name), &converter)
                                {
                                    return Some(cv);
                                }
                            }
                        }
                    }
                }
            }
        }
        None
        // only search in the primary schema for a class having an attribute `tree_root`
    }

    pub fn get_default_prefix_for_schema(&self, schema_id: &str, expand: bool) -> Option<String> {
        self.with_data(|data| {
            let not_expanded = data
                .schema_definitions
                .get(schema_id)
                .and_then(|s| s.default_prefix.clone());
            if !expand {
                return not_expanded;
            }
            let prefixes = data
                .schema_definitions
                .get(schema_id)
                .and_then(|s| s.prefixes.clone());
            match prefixes {
                Some(prefixes) => prefixes
                    .get(not_expanded.as_deref()?)
                    .map(|p| p.prefix_reference.clone()),
                None => not_expanded,
            }
        })
    }

    pub fn get_uri(&self, schema_id: &str, class_name: &str) -> Identifier {
        let res = if class_name.contains(':') {
            Identifier::new(class_name)
        } else {
            let s = self
                .get_default_prefix_for_schema(schema_id, true)
                .unwrap_or(schema_id.to_string());

            let base = format!("{}{}", s, class_name);
            Identifier::new(&base)
        };
        res
    }

    /// Adds a schema to the view. The first schema added becomes the primary schema.
    pub fn add_schema(&mut self, schema: SchemaDefinition) -> Result<bool, String> {
        self.add_schema_with_import_ref(schema, None)
    }

    /// Adds `schema` to the view and optionally records which unresolved import triggered it.
    ///
    /// # Arguments
    /// * `schema` - The parsed [`SchemaDefinition`] to merge into this view.
    /// * `import_reference` - When `Some`, identifies the importing schema (`schema_id`) and the
    ///   import target `uri` that yielded `schema`. This mirrors the tuples returned by
    ///   [`SchemaView::get_unresolved_schemas`].
    ///
    /// # Examples
    /// ```no_run
    /// use linkml_schemaview::schemaview::SchemaView;
    /// use linkml_meta::SchemaDefinition;
    ///
    /// let mut sv = SchemaView::new();
    /// let schema: SchemaDefinition = yaml_serde::from_str(
    ///     "id: https://example.org/schema\nname: ExampleSchema\n",
    /// )
    /// .unwrap();
    /// sv.add_schema_with_import_ref(schema, Some((
    ///     "personinfo".to_string(),
    ///     "https://example.org/personinfo.yaml".to_string(),
    /// ))).unwrap();
    /// ```
    pub fn add_schema_with_import_ref(
        &mut self,
        schema: SchemaDefinition,
        import_reference: Option<(String, String)>,
    ) -> Result<bool, String> {
        let schema_uri = schema.id.clone();
        let conv = converter_from_schema(&schema);

        // Indexing consumes only the passed converter and the schema itself
        // (SlotView/ClassView capture the live view lazily via a cheap clone), so
        // it is independent of what is currently stored in `data`. Running it
        // before the single copy-on-write store below lets us fold the converter,
        // import, and definition inserts into one `update_data` call instead of two
        // — each call deep-clones the whole `SchemaViewData`.
        self.index_schema_classes(&schema_uri, &schema, &conv)
            .map_err(|e| format!("{:?}", e))?;
        self.index_schema_slots(&schema_uri, &schema, &conv)
            .map_err(|e| format!("{:?}", e))?;
        self.index_schema_enums(&schema_uri, &schema, &conv)
            .map_err(|e| format!("{:?}", e))?;
        let conv_arc = Arc::new(conv);
        let schema_uri_for_converter = schema_uri.clone();
        let schema_uri_for_import = schema_uri.clone();
        let mut schema_opt = Some(schema);
        let added = self.update_data(move |d| {
            d.converters.insert(schema_uri_for_converter, conv_arc);
            if let Some((schema_id, import_ref)) = import_reference.as_ref() {
                d.resolved_schema_imports.insert(
                    (schema_id.clone(), import_ref.clone()),
                    schema_uri_for_import.clone(),
                );
            }
            if d.schema_definitions.contains_key(&schema_uri) {
                false
            } else {
                if let Some(schema_value) = schema_opt.take() {
                    d.schema_definitions
                        .insert(schema_uri.clone(), schema_value);
                } else {
                    // schema already consumed; treat as no-op to avoid panic
                    return false;
                }
                if d.primary_schema.is_none() {
                    d.primary_schema = Some(schema_uri.clone());
                }
                true
            }
        });
        if added {
            self.write_index().clas_view_cache.clear();
        }
        Ok(added)
    }

    /// Returns an owned `SchemaDefinition` for the given ID.
    ///
    /// Prefer [`with_schema_definition`] when you only need a borrow; it avoids cloning the
    /// entire schema and is therefore cheaper for large documents.
    pub fn get_schema(&self, id: &str) -> Option<SchemaDefinition> {
        self.with_data(|data| data.schema_definitions.get(id).cloned())
    }

    /// Applies `f` to the schema with the given ID, if present, borrowing the definition.
    pub fn with_schema_definition<R>(
        &self,
        id: &str,
        f: impl FnOnce(&SchemaDefinition) -> R,
    ) -> Option<R> {
        self.with_data(|data| data.schema_definitions.get(id).map(f))
    }

    /// Returns cloned schema definitions for every loaded schema.
    ///
    /// Prefer [`with_schema_definitions`] when you only need to inspect the data; this helper is
    /// kept for callers that require owned copies of every schema.
    pub fn iter_schemas(&self) -> Vec<(String, SchemaDefinition)> {
        self.with_data(|data| {
            data.schema_definitions
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect()
        })
    }

    /// Returns a converter built from every schema loaded into this view.
    ///
    /// Where two schemas bind the same prefix to different namespaces only one
    /// binding survives, and a CURIE using that prefix may expand to the wrong
    /// namespace without any error. Which one survives is deterministic (see
    /// [`converter_from_schemas`](crate::identifier::converter_from_schemas)) but it is still a guess: use
    /// [`SchemaView::converter_with_collisions`] to find out that it happened,
    /// or `converter_for_schema` with a specific schema URI to avoid the
    /// question entirely.
    pub fn converter(&self) -> Converter {
        self.converter_with_collisions().0
    }

    /// [`SchemaView::converter`], plus every prefix collision building it had to
    /// resolve — empty for any schema set whose prefixes are unambiguous.
    ///
    /// Note that the schema definitions are held in a `HashMap` and so are
    /// yielded in an arbitrary order; the converter build deliberately does not
    /// depend on that order.
    pub fn converter_with_collisions(&self) -> (Converter, Vec<PrefixCollision>) {
        self.with_data(|data| converter_from_schemas_reporting(data.schema_definitions.values()))
    }

    /// Returns the CURIE converter for a single schema, built from that
    /// schema's prefix declarations only.
    pub fn converter_for_schema(&self, schema_uri: &str) -> Option<Arc<Converter>> {
        self.with_data(|data| data.converters.get(schema_uri).cloned())
    }

    /// Returns the CURIE converter for the primary schema, or `None` if no
    /// primary schema has been set.
    pub fn converter_for_primary_schema(&self) -> Option<Arc<Converter>> {
        self.with_data(|data| {
            data.primary_schema
                .as_ref()
                .and_then(|uri| data.converters.get(uri))
                .cloned()
        })
    }

    pub fn get_enum_definition(
        &self,
        _identifier: &Identifier,
    ) -> Option<linkml_meta::EnumDefinition> {
        match _identifier {
            Identifier::Name(name) => {
                let candidates = vec![name.clone()];
                let data = self.data();
                for n in candidates {
                    if let Some((schema_uri, enum_name)) =
                        self.index().enum_name_index.get(&n).cloned()
                    {
                        if let Some(schema) = data.schema_definitions.get(&schema_uri) {
                            if let Some(enums) = &schema.enums {
                                if let Some(e) = enums.get(&enum_name) {
                                    return Some(e.clone());
                                }
                            }
                        }
                    }
                }
                None
            }
            Identifier::Curie(_) | Identifier::Uri(_) => {
                let conv = self.converter_for_primary_schema()?;
                let target_uri = _identifier.to_uri(&conv).ok()?;
                let data = self.data();
                if let Some((schema_uri, enum_name)) =
                    self.index().enum_uri_index.get(&target_uri.0).cloned()
                {
                    if let Some(schema) = data.schema_definitions.get(&schema_uri) {
                        if let Some(enums) = &schema.enums {
                            if let Some(e) = enums.get(&enum_name) {
                                return Some(e.clone());
                            }
                        }
                    }
                }
                None
            }
        }
    }

    fn index_schema_classes(
        &mut self,
        schema_uri: &str,
        schema: &SchemaDefinition,
        conv: &Converter,
    ) -> Result<(), IdentifierError> {
        let default_prefix = schema.default_prefix.as_deref().unwrap_or(&schema.name);
        if let Some(classes) = &schema.classes {
            for (class_name, class_def) in classes {
                let default_id = if class_name.contains(':') && class_def.class_uri.is_none() {
                    Identifier::new(class_name)
                } else {
                    Identifier::new(&default_class_curie(default_prefix, class_name))
                };
                let default_uri = default_id.to_uri(conv).map(|u| u.0).unwrap_or_else(|_| {
                    format!("{}/{}", schema.id.trim_end_matches('/'), class_name)
                });
                // Also remember the literal-name URI (`linkml:class_definition`) so
                // CURIE-form lookups that quote the source-level class name keep
                // working alongside the linkml-spec default (`linkml:ClassDefinition`).
                let literal_curie = format!("{}:{}", default_prefix, class_name);
                let literal_uri = Identifier::new(&literal_curie)
                    .to_uri(conv)
                    .map(|u| u.0)
                    .unwrap_or_else(|_| fallback_uri(schema, class_name));
                let canonical_ids =
                    compute_class_canonical_ids(schema, class_name, class_def, conv);
                {
                    let mut index = self.write_index();
                    index
                        .class_name_index
                        .entry(class_name.clone())
                        .or_insert_with(|| (schema_uri.to_string(), class_name.clone()));

                    let mut insert_uri = |uri: String| {
                        index
                            .class_uri_index
                            .entry(uri)
                            .or_insert_with(|| (schema_uri.to_string(), class_name.clone()));
                    };
                    if let Some(curi) = &class_def.class_uri {
                        let explicit_uri = Identifier::new(curi).to_uri(conv)?.0;
                        insert_uri(explicit_uri.clone());
                        if explicit_uri != default_uri {
                            insert_uri(default_uri.clone());
                        }
                    } else {
                        insert_uri(default_uri.clone());
                    }
                    if literal_uri != default_uri {
                        insert_uri(literal_uri);
                    }

                    index
                        .class_id_index
                        .insert((schema_uri.to_string(), class_name.clone()), canonical_ids);
                }

                self.index_class_attributes(schema_uri, schema, class_name, class_def, conv);
            }
        }
        Ok(())
    }

    /// Provides read-only access to all loaded schema definitions without cloning them.
    ///
    /// This is cheaper than `iter_schemas` because it keeps the internal snapshot borrowed
    /// rather than materializing owned copies of every schema.
    pub fn with_schema_definitions<R>(
        &self,
        f: impl FnOnce(&HashMap<String, SchemaDefinition>) -> R,
    ) -> R {
        self.with_data(|data| f(&data.schema_definitions))
    }

    fn index_schema_slots(
        &mut self,
        schema_uri: &str,
        schema: &SchemaDefinition,
        conv: &Converter,
    ) -> Result<(), IdentifierError> {
        let default_prefix = schema.default_prefix.as_deref().unwrap_or(&schema.name);
        if let Some(definitions) = &schema.slot_definitions {
            for (slot_name, slot_def) in definitions {
                let default_id = if slot_name.contains(':') && slot_def.slot_uri.is_none() {
                    Identifier::new(slot_name)
                } else {
                    Identifier::new(&default_slot_curie(default_prefix, slot_name))
                };
                let default_uri = default_id.to_uri(conv).map(|u| u.0).unwrap_or_else(|_| {
                    format!("{}/{}", schema.id.trim_end_matches('/'), slot_name)
                });
                // Mirror class indexing: also remember the literal-name URI so
                // CURIE-form lookups using the source slot name keep working
                // alongside the linkml-spec underscored default.
                let literal_curie = format!("{}:{}", default_prefix, slot_name);
                let literal_uri = Identifier::new(&literal_curie)
                    .to_uri(conv)
                    .map(|u| u.0)
                    .unwrap_or_else(|_| fallback_uri(schema, slot_name));

                let mut uris = Vec::new();
                uris.push(default_uri.clone());
                if literal_uri != default_uri {
                    uris.push(literal_uri);
                }
                if let Some(suri) = &slot_def.slot_uri {
                    let explicit_uri = Identifier::new(suri).to_uri(conv)?.0;
                    if !uris.contains(&explicit_uri) {
                        uris.push(explicit_uri);
                    }
                }

                let canonical_ids = compute_slot_canonical_ids_from_parts(
                    schema,
                    slot_name,
                    slot_def.slot_uri.as_deref(),
                    conv,
                );

                let slot_view =
                    SlotView::new(slot_name.clone(), vec![slot_def.clone()], &schema.id, self);
                let canonical_string = canonical_ids.canonical_uri().to_string();
                if !uris.iter().any(|u| u == &canonical_string) {
                    uris.push(canonical_string);
                }
                let key = SlotKey::new(schema_uri.to_string(), None, slot_name.clone());
                self.register_slot_view(
                    key,
                    slot_view,
                    vec![slot_name.clone()],
                    uris,
                    canonical_ids,
                );
            }
        }
        Ok(())
    }

    fn index_class_attributes(
        &mut self,
        schema_uri: &str,
        schema: &SchemaDefinition,
        class_name: &str,
        class_def: &linkml_meta::ClassDefinition,
        conv: &Converter,
    ) {
        if let Some(attributes) = &class_def.attributes {
            for (attr_name, attr_def) in attributes {
                let mut defs = vec![*attr_def.clone()];
                if let Some(slot_usage) = &class_def.slot_usage {
                    if let Some(usage) = slot_usage.get(attr_name) {
                        defs.push(*usage.clone());
                    }
                }

                for def in &mut defs {
                    def.owner = Some(class_name.to_string());
                    if def.from_schema.is_none() {
                        def.from_schema = Some(schema.id.clone());
                    }
                }

                let explicit_uri = defs
                    .iter()
                    .find_map(|d| d.slot_uri.as_deref())
                    .map(|s| s.to_string());
                let canonical_ids = compute_slot_canonical_ids_from_parts(
                    schema,
                    attr_name,
                    explicit_uri.as_deref(),
                    conv,
                );
                let slot_view = SlotView::new(attr_name.clone(), defs, schema_uri, self);
                let key = SlotKey::new(
                    schema_uri.to_string(),
                    Some(class_name.to_string()),
                    attr_name.clone(),
                );
                let mut uri_strings = Vec::new();
                let canonical = canonical_ids.canonical_uri().to_string();
                uri_strings.push(canonical);
                let native = canonical_ids.native_uri().to_string();
                if !uri_strings.contains(&native) {
                    uri_strings.push(native);
                }
                if let Some(explicit) = &explicit_uri {
                    if let Ok(explicit_uri) = Identifier::new(explicit).to_uri(conv) {
                        let explicit_uri = explicit_uri.0;
                        if !uri_strings.contains(&explicit_uri) {
                            uri_strings.push(explicit_uri);
                        }
                    }
                }
                self.register_slot_view(
                    key,
                    slot_view,
                    vec![attr_name.clone()],
                    uri_strings,
                    canonical_ids,
                );
            }
        }
    }

    fn index_schema_enums(
        &mut self,
        schema_uri: &str,
        schema: &SchemaDefinition,
        conv: &Converter,
    ) -> Result<(), IdentifierError> {
        let default_prefix = schema.default_prefix.as_deref().unwrap_or(&schema.name);
        if let Some(definitions) = &schema.enums {
            for (enum_name, enum_def) in definitions {
                let default_id = if enum_name.contains(':') && enum_def.enum_uri.is_none() {
                    Identifier::new(enum_name)
                } else {
                    Identifier::new(&default_enum_curie(default_prefix, enum_name))
                };
                let default_uri = default_id.to_uri(conv).map(|u| u.0).unwrap_or_else(|_| {
                    format!("{}/{}", schema.id.trim_end_matches('/'), enum_name)
                });
                let canonical_ids = compute_enum_canonical_ids(schema, enum_name, enum_def, conv);
                {
                    let mut index = self.write_index();
                    index
                        .enum_name_index
                        .entry(enum_name.clone())
                        .or_insert_with(|| (schema_uri.to_string(), enum_name.clone()));

                    if let Some(euri) = &enum_def.enum_uri {
                        let explicit_uri = Identifier::new(euri).to_uri(conv)?.0;
                        index
                            .enum_uri_index
                            .entry(explicit_uri.clone())
                            .or_insert_with(|| (schema_uri.to_string(), enum_name.clone()));
                        if explicit_uri != default_uri {
                            index
                                .enum_uri_index
                                .entry(default_uri.clone())
                                .or_insert_with(|| (schema_uri.to_string(), enum_name.clone()));
                        }
                    } else {
                        index
                            .enum_uri_index
                            .entry(default_uri)
                            .or_insert_with(|| (schema_uri.to_string(), enum_name.clone()));
                    }

                    index
                        .enum_id_index
                        .insert((schema_uri.to_string(), enum_name.clone()), canonical_ids);
                }
            }
        }
        Ok(())
    }

    pub fn get_enum(
        &self,
        id: &Identifier,
        conv: &Converter,
    ) -> Result<Option<EnumView>, IdentifierError> {
        let data = self.data();
        match id {
            Identifier::Name(name) => {
                if let Some((schema_uri, enum_name)) =
                    self.index().enum_name_index.get(name).cloned()
                {
                    if let Some(schema) = data.schema_definitions.get(&schema_uri) {
                        if let Some(enums) = &schema.enums {
                            if let Some(def) = enums.get(&enum_name) {
                                return Ok(Some(EnumView::new(def, self, &schema.id)));
                            }
                        }
                    }
                }
                Ok(None)
            }
            Identifier::Curie(_) | Identifier::Uri(_) => {
                let target_uri = id.to_uri(conv)?;
                if let Some((schema_uri, enum_name)) =
                    self.index().enum_uri_index.get(&target_uri.0).cloned()
                {
                    if let Some(schema) = data.schema_definitions.get(&schema_uri) {
                        if let Some(enums) = &schema.enums {
                            if let Some(def) = enums.get(&enum_name) {
                                return Ok(Some(EnumView::new(def, self, &schema.id)));
                            }
                        }
                    }
                }
                Ok(None)
            }
        }
    }

    /// Returns the import URI that was used to resolve the given schema, if
    /// it was added via [`add_schema_with_import_ref`](Self::add_schema_with_import_ref).
    pub fn get_resolution_uri_of_schema(&self, schema_id: &str) -> Option<String> {
        let data = self.data();
        data.resolved_schema_imports
            .iter()
            .find_map(|((_, uri), resolved_id)| {
                if resolved_id == schema_id {
                    Some(uri.clone())
                } else {
                    None
                }
            })
    }

    /// Returns `(importing_schema_id, import_uri)` pairs for imports that
    /// have not yet been satisfied by a call to [`add_schema_with_import_ref`](Self::add_schema_with_import_ref).
    pub fn get_unresolved_schemas(&self) -> Vec<(String, String)> {
        // every schemadefinition has imports. check if an import is not in our list
        let mut unresolved = Vec::new();
        let data = self.data();
        for schema in data.schema_definitions.values() {
            if let Some(imports) = &schema.imports {
                for import in imports {
                    let import_uri = curie2uri(import, schema.prefixes.as_ref());
                    match import_uri {
                        Some(uri) => {
                            if !data.schema_definitions.contains_key(&uri)
                                && !data
                                    .resolved_schema_imports
                                    .contains_key(&(schema.id.clone(), uri.clone()))
                            {
                                unresolved.push((schema.id.clone(), uri));
                            }
                        }
                        None => {
                            // if the import cannot be expanded to a URI, treat it as a
                            // potential local file path and attempt to resolve later
                            let path = import.to_string();
                            if !data.schema_definitions.contains_key(&path)
                                && !data
                                    .resolved_schema_imports
                                    .contains_key(&(schema.id.clone(), path.clone()))
                            {
                                unresolved.push((schema.id.clone(), path));
                            }
                        }
                    }
                }
            }
        }
        unresolved
    }

    /// Returns an owned `SchemaDefinition`; prefer [`with_schema_definition`] to borrow without
    /// cloning when possible.
    pub fn get_schema_definition(&self, id: &str) -> Option<SchemaDefinition> {
        self.with_data(|data| data.schema_definitions.get(id).cloned())
    }

    pub fn get_class_by_schema(
        &self,
        schema_uri: &str,
        class_name: &str,
    ) -> Result<Option<ClassView>, SchemaViewError> {
        let cache_key = (schema_uri.to_string(), class_name.to_string());
        if let Some(cv) = self.index().clas_view_cache.get(&cache_key) {
            return Ok(Some(cv.clone()));
        }

        let maybe_result = self.with_schema_definition(schema_uri, |schema_def| {
            let classes = schema_def.classes.as_ref()?;
            let class_def = classes.get(class_name)?;
            let converter = match self.converter_for_schema(schema_uri) {
                Some(conv) => conv,
                None => {
                    return Some(Err(SchemaViewError::NoConverterForSchema(
                        schema_uri.to_string(),
                    )))
                }
            };
            Some(ClassView::new(
                class_def, self, schema_uri, schema_def, &converter,
            ))
        });

        let class_view_result = match maybe_result {
            Some(Some(result)) => result,
            Some(None) | None => return Ok(None),
        };

        let class_view = class_view_result?;
        _ = class_view.get_descendants(true, false);
        self.write_index()
            .clas_view_cache
            .insert(cache_key, class_view.downgrade());
        Ok(Some(class_view))
    }

    pub fn identifier_equals(
        &self,
        id1: &Identifier,
        id2: &Identifier,
        conv: &Converter,
    ) -> Result<bool, IdentifierError> {
        let uri1 = id1.to_uri(conv)?;
        let uri2 = id2.to_uri(conv)?;
        Ok(uri1.0 == uri2.0)
    }

    pub fn exists_class(&self, id: &Identifier, conv: &Converter) -> Result<bool, SchemaViewError> {
        // avoid doing get_class here because this needs to be cheap
        match id {
            Identifier::Name(name) => {
                let lk = self.index().class_name_index.get(name).cloned();
                if lk.is_some() {
                    Ok(true)
                } else {
                    Ok(false)
                }
            }
            Identifier::Curie(_) | Identifier::Uri(_) => {
                let target_uri = id.to_uri(conv).map_err(SchemaViewError::IdentifierError)?;
                let lk = self
                    .index()
                    .class_uri_index
                    .get(target_uri.0.as_str())
                    .cloned();
                if lk.is_some() {
                    Ok(true)
                } else {
                    Ok(false)
                }
            }
        }
    }

    /// Returns the class definition and the URI of the schema where it is defined.
    ///
    /// # Returns
    /// - `Ok(Some((class_def, schema_uri)))` - The class definition and the schema URI
    ///   (e.g., `"https://example.com/myschema"`) where the class is defined. This is
    ///   important for resolving the correct default prefix when the class is inherited
    ///   across schemas with different default prefixes.
    /// - `Ok(None)` - Class not found
    /// - `Err(_)` - Error during lookup
    pub fn get_classdefinition(
        &self,
        id: &Identifier,
        conv: &Converter,
    ) -> Result<Option<(linkml_meta::ClassDefinition, String)>, SchemaViewError> {
        // avoid using get_class
        match id {
            Identifier::Name(name) => {
                let lk = self.index().class_name_index.get(name).cloned();
                if let Some((schema, class_name)) = lk {
                    let class_opt = self.with_data(|data| {
                        data.schema_definitions.get(&schema).and_then(|schema_def| {
                            schema_def
                                .classes
                                .as_ref()
                                .and_then(|classes| classes.get(&class_name).cloned())
                        })
                    });
                    return Ok(class_opt.map(|c| (c, schema)));
                }
                Ok(None)
            }
            Identifier::Curie(_) | Identifier::Uri(_) => {
                let target_uri = id.to_uri(conv).map_err(SchemaViewError::IdentifierError)?;
                let lk = self
                    .index()
                    .class_uri_index
                    .get(target_uri.0.as_str())
                    .cloned();
                if let Some((schema_uri, class_name)) = lk {
                    let class_opt = self.with_data(|data| {
                        data.schema_definitions
                            .get(&schema_uri)
                            .and_then(|schema_def| {
                                schema_def
                                    .classes
                                    .as_ref()
                                    .and_then(|classes| classes.get(&class_name).cloned())
                            })
                    });
                    return Ok(class_opt.map(|c| (c, schema_uri)));
                }
                Ok(None)
            }
        }
    }

    /// Looks up a class by name, CURIE, or URI and returns a fully resolved
    /// [`ClassView`] (with inherited slots).
    pub fn get_class(
        &self,
        id: &Identifier,
        conv: &Converter,
    ) -> Result<Option<ClassView>, SchemaViewError> {
        match id {
            Identifier::Name(name) => {
                let lk = self.index().class_name_index.get(name).cloned();
                if let Some((schema, class_name)) = lk {
                    return self.get_class_by_schema(&schema, &class_name);
                }
                Ok(None)
            }
            Identifier::Curie(_) | Identifier::Uri(_) => {
                let target_uri = id.to_uri(conv).map_err(SchemaViewError::IdentifierError)?;
                let lk = self
                    .index()
                    .class_uri_index
                    .get(target_uri.0.as_str())
                    .cloned();
                if let Some((schema_uri, class_name)) = lk {
                    return self.get_class_by_schema(&schema_uri, &class_name);
                }
                Ok(None)
            }
        }
    }

    pub fn get_class_ids(&self) -> Vec<String> {
        return self
            .index()
            .class_uri_index
            .keys()
            .cloned()
            .collect::<Vec<String>>();
    }

    /// Retrieve a [`ClassView`] by its expanded URI.
    pub fn get_class_by_uri(&self, uri: &str) -> Result<Option<ClassView>, SchemaViewError> {
        let location = {
            let cache = self.index();
            cache.class_uri_index.get(uri).cloned()
        };
        if let Some((schema_uri, class_name)) = location {
            return self.get_class_by_schema(&schema_uri, &class_name);
        }
        if uri.contains("://") {
            return Ok(None);
        }
        let conv = self.converter();
        if let Ok(expanded) = Identifier::new(uri).to_uri(&conv) {
            return self.get_class_by_uri(expanded.0.as_str());
        }
        Ok(None)
    }

    pub fn get_slot_ids(&self) -> Vec<String> {
        let mut ids: Vec<String> = self
            .index()
            .slot_entries
            .values()
            .map(|view| view.canonical_uri().to_string())
            .collect();
        ids.sort();
        ids.dedup();
        ids
    }

    /// Retrieve a [`SlotView`] by its expanded URI.
    pub fn get_slot_by_uri(&self, uri: &str) -> Result<Option<SlotView>, SchemaViewError> {
        let keys = {
            let cache = self.index();
            cache.slot_uri_index.get(uri).cloned()
        };
        if let Some(keys) = keys {
            let cache = self.index();
            let pairs: Vec<(SlotKey, SlotView)> = keys
                .into_iter()
                .filter_map(|key| {
                    cache
                        .slot_entries
                        .get(&key)
                        .cloned()
                        .map(|view| (key, view))
                })
                .collect();
            drop(cache);
            if let Some(preferred) = select_preferred_slot_view(&pairs) {
                return Ok(Some(preferred));
            }
            return Ok(pairs.into_iter().next().map(|(_, view)| view));
        }
        if uri.contains("://") {
            return Ok(None);
        }
        let conv = self.converter();
        if let Ok(expanded) = Identifier::new(uri).to_uri(&conv) {
            return self.get_slot_by_uri(expanded.0.as_str());
        }
        Ok(None)
    }

    /// Return all classes as [`ClassView`]s across every schema in the view.
    pub fn class_views(&self) -> Result<Vec<ClassView>, SchemaViewError> {
        let pairs: Vec<(String, String)> = self.with_data(|data| {
            let mut acc = Vec::new();
            for (schema_uri, schema) in &data.schema_definitions {
                if let Some(classes) = &schema.classes {
                    for class_name in classes.keys() {
                        acc.push((schema_uri.clone(), class_name.clone()));
                    }
                }
            }
            acc
        });
        let mut views = Vec::new();
        for (schema_uri, class_name) in pairs {
            if let Some(cv) = self.get_class_by_schema(&schema_uri, &class_name)? {
                views.push(cv);
            }
        }
        Ok(views)
    }

    /// Return all enums as [`EnumView`]s across every schema in the view.
    pub fn enum_views(&self) -> Result<Vec<EnumView>, SchemaViewError> {
        let enums_to_build: Vec<(String, EnumDefinition, String)> = self.with_data(|data| {
            let mut acc = Vec::new();
            for (schema_uri, schema) in &data.schema_definitions {
                if let Some(enums) = &schema.enums {
                    for enum_def in enums.values() {
                        acc.push((schema_uri.clone(), enum_def.clone(), schema.id.clone()));
                    }
                }
            }
            acc
        });
        let mut out = Vec::new();
        for (schema_uri, enum_def, schema_id) in enums_to_build {
            if self.converter_for_schema(&schema_uri).is_none() {
                return Err(SchemaViewError::NoConverterForSchema(schema_uri.clone()));
            }
            out.push(EnumView::new(&enum_def, self, &schema_id));
        }
        Ok(out)
    }

    /// Return all unique slots referenced by the schemas as [`SlotView`]s.
    pub fn slot_views(&self) -> Result<Vec<SlotView>, SchemaViewError> {
        Ok(self.index().slot_entries.values().cloned().collect())
    }

    /// Looks up a top-level slot by name, CURIE, or URI.
    pub fn get_slot(
        &self,
        id: &Identifier,
        conv: &Converter,
    ) -> Result<Option<SlotView>, IdentifierError> {
        match id {
            Identifier::Name(name) => {
                let cache = self.index();
                let mut pairs: Vec<(SlotKey, SlotView)> = Vec::new();
                if let Some(keys) = cache.slot_name_index.get(name) {
                    for key in keys {
                        if let Some(view) = cache.slot_entries.get(key) {
                            pairs.push((key.clone(), view.clone()));
                        }
                    }
                }
                drop(cache);
                if let Some(preferred) = select_preferred_slot_view(&pairs) {
                    Ok(Some(preferred))
                } else {
                    Ok(pairs.into_iter().next().map(|(_, view)| view))
                }
            }
            Identifier::Curie(_) | Identifier::Uri(_) => {
                let target_uri = id.to_uri(conv)?;
                let cache = self.index();
                let mut pairs: Vec<(SlotKey, SlotView)> = Vec::new();
                if let Some(keys) = cache.slot_uri_index.get(&target_uri.0) {
                    for key in keys {
                        if let Some(view) = cache.slot_entries.get(key) {
                            pairs.push((key.clone(), view.clone()));
                        }
                    }
                }
                drop(cache);
                if let Some(preferred) = select_preferred_slot_view(&pairs) {
                    Ok(Some(preferred))
                } else {
                    Ok(pairs.into_iter().next().map(|(_, view)| view))
                }
            }
        }
    }

    /// Walks the `typeof` chain for a LinkML type and returns all ancestors
    /// (the type itself first, then its parent, and so on up to the root).
    pub fn type_ancestors(
        &self,
        id: &Identifier,
        conv: &Converter,
    ) -> Result<Vec<Identifier>, IdentifierError> {
        fn get_type(
            sv: &SchemaView,
            id: &Identifier,
            conv: &Converter,
        ) -> Result<Option<TypeDefinition>, IdentifierError> {
            let data = sv.data();
            match id {
                Identifier::Name(n) => {
                    for schema in data.schema_definitions.values() {
                        if let Some(types) = &schema.types {
                            if let Some(t) = types.get(n) {
                                return Ok(Some(t.clone()));
                            }
                        }
                    }
                    Ok(None)
                }
                Identifier::Curie(_) | Identifier::Uri(_) => {
                    let target_uri = id.to_uri(conv)?;
                    for schema in data.schema_definitions.values() {
                        if let Some(types) = &schema.types {
                            for t in types.values() {
                                if let Some(turi) = &t.type_uri {
                                    if Identifier::new(turi).to_uri(conv)?.0 == target_uri.0 {
                                        return Ok(Some(t.clone()));
                                    }
                                }
                            }
                        }
                    }
                    Ok(None)
                }
            }
        }

        let mut out = Vec::new();
        let mut cur = get_type(self, id, conv)?;
        while let Some(ref t) = cur {
            out.push(Identifier::Name(t.name.clone()));
            if let Some(parent) = &t.typeof_ {
                cur = get_type(self, &Identifier::new(parent), conv)?;
            } else {
                break;
            }
        }
        if out.is_empty() {
            out.push(id.clone());
        }
        Ok(out)
    }

    /// Returns the primary schema (the first schema that was added to this view).
    pub fn primary_schema(&self) -> Option<SchemaDefinition> {
        self.with_data(|data| {
            data.primary_schema
                .as_ref()
                .and_then(|uri| data.schema_definitions.get(uri))
                .cloned()
        })
    }
}

fn select_preferred_slot_view(pairs: &[(SlotKey, SlotView)]) -> Option<SlotView> {
    pairs
        .iter()
        .min_by(|(a_key, _), (b_key, _)| {
            let a_order = (
                a_key.owner.is_some(),
                a_key.schema_uri.as_str(),
                a_key.owner.as_deref().unwrap_or(""),
                a_key.name.as_str(),
            );
            let b_order = (
                b_key.owner.is_some(),
                b_key.schema_uri.as_str(),
                b_key.owner.as_deref().unwrap_or(""),
                b_key.name.as_str(),
            );
            a_order.cmp(&b_order)
        })
        .map(|(_, view)| view.clone())
}

#[cfg(test)]
mod lifetime_tests {
    //! Views must not keep their `SchemaView` alive through the index (an `Arc`
    //! cycle leaks the whole schema), yet a view handed out must keep it alive
    //! on its own (issue #137).

    use super::*;
    use linkml_meta::SlotDefinition;

    /// A self-referential class (`knows`), an enum range, a subclass with a
    /// `slot_usage` override, an attribute and a top-level slot: between them
    /// every place a view gets cached inside another view or the index.
    const SCHEMA: &str = "\
id: https://example.org/lifetime
name: lifetime
default_prefix: lt
prefixes:
  lt: https://example.org/lifetime/
slots:
  nickname:
    range: string
enums:
  Status:
    permissible_values:
      ACTIVE: {}
      RETIRED: {}
classes:
  Person:
    slots:
      - nickname
    attributes:
      id:
        identifier: true
      knows:
        range: Person
        multivalued: true
      status:
        range: Status
  Employee:
    is_a: Person
    slot_usage:
      knows:
        range: Employee
";

    fn schema_view() -> SchemaView {
        let schema: SchemaDefinition = yaml_serde::from_str(SCHEMA).unwrap();
        let mut sv = SchemaView::new();
        sv.add_schema(schema).unwrap();
        sv
    }

    fn range_class_name(slot: &SlotView) -> Option<String> {
        slot.get_range_class().map(|cv| cv.name().to_string())
    }

    fn slot_named<'a>(cv: &'a ClassView, name: &str) -> &'a SlotView {
        cv.slots().iter().find(|s| s.name == name).unwrap()
    }

    /// Exercise every lookup and lazily filled cache, then drop everything:
    /// nothing may survive.
    #[test]
    fn schema_view_and_views_are_freed() {
        let sv = schema_view();
        let index = Arc::downgrade(&sv.index);
        let data = Arc::downgrade(&sv.data);
        let conv = sv.converter();

        let touch = |slot: &SlotView| {
            slot.get_range_info();
            slot.get_range_class();
            slot.get_range_enum();
            slot.determine_slot_container_mode();
            slot.canonical_uri();
        };
        for cv in sv.class_views().unwrap() {
            cv.slots().iter().for_each(touch);
            cv.parent_class().unwrap();
            cv.get_descendants(true, true).unwrap();
            cv.unique_keys();
            cv.identifier_slot();
        }
        sv.slot_views().unwrap().iter().for_each(touch);
        let person = sv.get_class(&Identifier::new("Person"), &conv).unwrap();
        let knows = sv.get_slot(&Identifier::new("knows"), &conv).unwrap();
        knows.iter().for_each(touch);
        let standalone = SlotView::new(
            "friend".to_string(),
            vec![yaml_serde::from_str::<SlotDefinition>("name: friend\nrange: Person").unwrap()],
            "https://example.org/lifetime",
            &sv,
        );
        assert_eq!(range_class_name(&standalone).as_deref(), Some("Person"));

        drop((sv, person, knows, standalone));
        assert!(index.upgrade().is_none(), "schema index leaked");
        assert!(data.upgrade().is_none(), "schema data leaked");
    }

    /// A view handed out keeps its schema alive, and so does a slot cloned
    /// out of it; the schema is freed once the last of them goes.
    #[test]
    fn views_outlive_their_schema_view() {
        let sv = schema_view();
        let index = Arc::downgrade(&sv.index);
        let conv = sv.converter();
        let employee = sv
            .get_class(&Identifier::new("Employee"), &conv)
            .unwrap()
            .unwrap();
        drop((sv, conv));

        assert_eq!(
            range_class_name(slot_named(&employee, "knows")).as_deref(),
            Some("Employee")
        );
        assert_eq!(
            slot_named(&employee, "status")
                .get_range_enum()
                .map(|e| e.name().to_string())
                .as_deref(),
            Some("Status")
        );
        let person = employee.parent_class().unwrap().unwrap();
        assert_eq!(person.name(), "Person");
        let descendants: Vec<String> = person
            .get_descendants(true, false)
            .unwrap()
            .iter()
            .map(|cv| cv.name().to_string())
            .collect();
        assert_eq!(descendants, vec!["Employee".to_string()]);
        assert_eq!(
            range_class_name(slot_named(&person, "knows")).as_deref(),
            Some("Person")
        );

        let knows = slot_named(&employee, "knows").clone();
        drop((employee, person));
        assert!(index.upgrade().is_some(), "a cloned slot keeps the schema");
        let target = knows.get_range_class().unwrap();
        assert_eq!(target.name(), "Employee");
        assert!(target.slots().iter().any(|s| s.name == "nickname"));

        drop((knows, target));
        assert!(index.upgrade().is_none(), "schema index leaked");
    }
}
