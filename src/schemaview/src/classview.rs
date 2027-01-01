use std::borrow::Cow;
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, OnceLock};

use crate::converter::Converter;
use linkml_meta::{ClassDefinition, SchemaDefinition, SlotDefinition, UniqueKey};

use crate::identifier::{Identifier, IdentifierError};
use crate::schemaview::{CanonicalIds, SchemaView, SchemaViewError, SvRef};
use crate::slotview::SlotView;

type DescendantsIndex = HashMap<(bool, bool), OnceLock<Vec<(String, String)>>>;

/// Name- and URI-keyed lookup over a class's effective slots, mirroring the
/// `class_name_index`/`class_uri_index` strategy used by `SchemaView::get_class`.
/// Values are indices into `ClassViewData::slots`. Built lazily on first use.
struct SlotLookup {
    by_name: HashMap<String, usize>,
    by_uri: HashMap<String, usize>,
}

pub struct ClassViewData {
    pub class: ClassDefinition,
    pub slots: Vec<SlotView>,
    pub schema_uri: String,
    descendants_index: DescendantsIndex,
    slot_lookup: OnceLock<SlotLookup>,
    /// Memoised [`ClassView::unique_keys`]; see that method for why.
    unique_keys: OnceLock<Vec<(String, UniqueKey)>>,
}

// NOTE: `class` and `slots` are cloned snapshots taken at construction time.
// If we add mutable schema updates in the future, consider sharing live
// state instead of storing copies here.

/// Lightweight view over a LinkML class definition.
///
/// Cloning this type is cheap because it only clones internal `Arc` handles.
///
/// A `ClassView` keeps its [`SchemaView`] alive, so it stays usable after the
/// `SchemaView` it came from is dropped. The [`SlotView`]s borrowed from it
/// (e.g. through [`slots`](Self::slots)) refer back to the schema weakly, which
/// is safe because the borrow keeps this view alive; cloning one of them yields
/// a slot view that keeps the schema alive on its own.
#[derive(Clone)]
pub struct ClassView {
    data: Arc<ClassViewData>,
    sv: SvRef,
}

impl ClassView {
    pub fn name(&self) -> &str {
        &self.data.class.name
    }

    pub fn schema_id(&self) -> &str {
        &self.data.schema_uri
    }

    /// The [`SchemaView`] this class was resolved from.
    pub fn sv(&self) -> Cow<'_, SchemaView> {
        self.sv.get()
    }

    /// A copy that refers to its schema weakly, for storing in a cache owned by
    /// that schema (storing a strong copy there would be an `Arc` cycle).
    pub(crate) fn downgrade(&self) -> ClassView {
        ClassView {
            data: self.data.clone(),
            sv: self.sv.downgrade(),
        }
    }
    pub fn new(
        class: &ClassDefinition,
        sv: &SchemaView,
        schema_uri: &str,
        _schema_definition: &SchemaDefinition,
        conv: &Converter,
    ) -> Result<Self, SchemaViewError> {
        fn gather(
            class_def: &ClassDefinition,
            schema_uri: &str,
            sv: &SchemaView,
            conv: &Converter,
            visited: &mut HashSet<String>,
            acc: &mut HashMap<String, SlotView>,
        ) -> Result<(), SchemaViewError> {
            if !visited.insert(class_def.name.clone()) {
                return Ok(());
            }

            if let Some(parent) = &class_def.is_a {
                if let Some((cv, parent_schema_uri)) =
                    sv.get_classdefinition(&Identifier::new(parent), conv)?
                {
                    gather(&cv, &parent_schema_uri, sv, conv, visited, acc)?;
                }
            }
            if let Some(mixins) = &class_def.mixins {
                for mixin in mixins {
                    if let Some((cv, mixin_schema_uri)) =
                        sv.get_classdefinition(&Identifier::new(mixin), conv)?
                    {
                        gather(&cv, &mixin_schema_uri, sv, conv, visited, acc)?;
                    }
                }
            }

            if let Some(slots) = &class_def.slots {
                for slot_ref in slots {
                    let mut slot_schema_uri = schema_uri.to_owned();
                    let mut defs: Vec<SlotDefinition> = Vec::new();
                    if let Some(base) = sv.get_slot(&Identifier::new(slot_ref), conv)? {
                        slot_schema_uri = base.schema_uri.to_owned();
                        defs.extend(base.definitions().iter().cloned());
                    }
                    for def in &mut defs {
                        if def.owner.is_none() {
                            def.owner = Some(class_def.name.clone());
                        }
                        if def.from_schema.is_none() {
                            def.from_schema = Some(schema_uri.to_string());
                        }
                    }
                    acc.insert(
                        slot_ref.clone(),
                        SlotView::new(slot_ref.clone(), defs, &slot_schema_uri, sv),
                    );
                }
            }

            if let Some(attribs) = &class_def.attributes {
                for (attr_name, attr_def) in attribs {
                    let mut defs = vec![*attr_def.clone()];
                    for def in &mut defs {
                        if def.owner.is_none() {
                            def.owner = Some(class_def.name.clone());
                        }
                        if def.from_schema.is_none() {
                            def.from_schema = Some(schema_uri.to_string());
                        }
                    }
                    acc.insert(
                        attr_name.clone(),
                        SlotView::new(attr_name.clone(), defs, schema_uri, sv),
                    );
                }
            }

            if let Some(slot_usage) = &class_def.slot_usage {
                for (slot_name, usage) in slot_usage {
                    let mut defs = if let Some(existing) = acc.get(slot_name) {
                        existing.definitions().clone()
                    } else {
                        Vec::new()
                    };
                    let mut usage_def = *usage.clone();
                    if usage_def.owner.is_none() {
                        usage_def.owner = Some(class_def.name.clone());
                    }
                    if usage_def.from_schema.is_none() {
                        usage_def.from_schema = Some(schema_uri.to_string());
                    }
                    defs.push(usage_def);
                    acc.insert(
                        slot_name.clone(),
                        SlotView::new(slot_name.clone(), defs, schema_uri, sv),
                    );
                }
            }
            Ok(())
        }

        /// Slot names in the order Python's `SchemaView.class_slots` gives
        /// them: for each ancestor (the class itself first, then the closure
        /// over mixins and `is_a`, depth first, as Python's `_closure` walks
        /// it), its `slots` and then its `attributes`, each name once.
        fn slot_order(
            class_def: &ClassDefinition,
            sv: &SchemaView,
            conv: &Converter,
        ) -> Result<Vec<String>, SchemaViewError> {
            fn parents(c: &ClassDefinition) -> Vec<String> {
                let mut out = c.mixins.clone().unwrap_or_default();
                out.extend(c.is_a.clone());
                out
            }
            let mut ancestors = vec![class_def.clone()];
            let mut seen = vec![class_def.name.clone()];
            let mut todo = vec![class_def.clone()];
            while let Some(current) = todo.pop() {
                for parent in parents(&current) {
                    if seen.contains(&parent) {
                        continue;
                    }
                    seen.push(parent.clone());
                    if let Some((def, _)) =
                        sv.get_classdefinition(&Identifier::new(&parent), conv)?
                    {
                        todo.push(def.clone());
                        ancestors.push(def);
                    }
                }
            }
            let mut order: Vec<String> = Vec::new();
            for ancestor in &ancestors {
                // `attributes` is a HashMap in linkml_meta, so their
                // declaration order is gone by now; sort them so the order
                // is at least the same every time.
                let mut attributes: Vec<&String> =
                    ancestor.attributes.iter().flat_map(|a| a.keys()).collect();
                attributes.sort();
                let names = ancestor.slots.iter().flatten().chain(attributes);
                for name in names {
                    if !order.contains(name) {
                        order.push(name.clone());
                    }
                }
            }
            Ok(order)
        }

        let mut visited = HashSet::new();
        let mut acc: HashMap<String, SlotView> = HashMap::new();
        gather(class, schema_uri, sv, conv, &mut visited, &mut acc)?;
        let order = slot_order(class, sv, conv)?;
        // A `slot_usage` entry for a slot the class does not otherwise have
        // still yields a slot; keep those after the ordered ones, by name.
        let mut rest: Vec<&String> = acc.keys().filter(|k| !order.contains(k)).collect();
        rest.sort();
        let slots: Vec<SlotView> = order
            .iter()
            .chain(rest)
            .filter_map(|name| acc.get(name))
            .map(SlotView::downgrade)
            .collect();
        let mut hm = HashMap::new();
        for a in [false, true] {
            for b in [false, true] {
                hm.insert((a, b), OnceLock::new());
            }
        }
        Ok(Self {
            data: Arc::new(ClassViewData {
                class: class.clone(),
                slots,
                schema_uri: schema_uri.to_owned(),
                descendants_index: hm,
                slot_lookup: OnceLock::new(),
                unique_keys: OnceLock::new(),
            }),
            sv: SvRef::from(sv),
        })
    }

    /// Returns the effective slots for this class, including slots inherited
    /// from `is_a` parents and mixins, with `slot_usage` overrides applied.
    pub fn slots(&self) -> &[SlotView] {
        &self.data.slots
    }

    /// Returns the effective [`SlotView`] for `id` within this class, or `None`.
    ///
    /// `id` may be a slot name, CURIE, or URI. CURIEs and URIs are resolved with
    /// this class's own schema converter — prefix maps can conflict across
    /// schemas, so there is no sound "global" converter to resolve against.
    /// Like every [`SlotView`], the result is the fully-merged slot; pairs with
    /// [`slots`](Self::slots).
    ///
    /// Lookup mirrors [`SchemaView::get_class`]: an O(1) name/URI index (built
    /// once per `ClassView`, which is itself cached) rather than a scan.
    pub fn slot(&self, id: &Identifier) -> Option<SlotView> {
        let lookup = self
            .data
            .slot_lookup
            .get_or_init(|| self.build_slot_lookup());
        let idx = match id {
            Identifier::Name(name) => lookup.by_name.get(name).copied(),
            Identifier::Curie(_) | Identifier::Uri(_) => {
                let conv = self.sv().converter_for_schema(&self.data.schema_uri)?;
                let target = id.to_uri(&conv).ok()?;
                lookup.by_uri.get(&target.0).copied()
            }
        }?;
        self.data.slots.get(idx).cloned()
    }

    fn build_slot_lookup(&self) -> SlotLookup {
        let mut by_name = HashMap::with_capacity(self.data.slots.len());
        let mut by_uri = HashMap::with_capacity(self.data.slots.len());
        for (i, s) in self.data.slots.iter().enumerate() {
            // First definition wins on collision, matching `get_class`'s
            // `or_insert_with` indexes.
            by_name.entry(s.name.clone()).or_insert(i);
            // Resolve each slot's canonical URI with its *own* schema converter
            // (slots may be inherited from a parent class in another schema).
            let canonical = match s.canonical_uri() {
                Identifier::Uri(u) => Some(u.0),
                other => self
                    .sv()
                    .converter_for_schema(&s.schema_uri)
                    .and_then(|conv| other.to_uri(&conv).ok())
                    .map(|u| u.0),
            };
            if let Some(uri) = canonical {
                by_uri.entry(uri).or_insert(i);
            }
        }
        SlotLookup { by_name, by_uri }
    }

    /// Returns the raw [`ClassDefinition`] for this class (without inheritance).
    pub fn def(&self) -> &ClassDefinition {
        &self.data.class
    }

    /// Returns a URI for this class, controlled by `native` and `expand`.
    ///
    /// - `native=true` uses the schema's default prefix; `native=false` prefers
    ///   an explicit `class_uri` when set.
    /// - `expand=true` returns a full URI; `expand=false` returns a CURIE.
    ///
    /// All four combinations are distinct for a class that declares a
    /// `class_uri`. In particular `(native: true, expand: true)` is the
    /// *schema-native* URI (`<default prefix expansion><ClassName>`) and not the
    /// `class_uri` — that is what `(native: false, expand: true)` returns.
    /// [`Self::get_accepted_type_designator_values`] depends on the difference:
    /// data that spells a designator with the schema-native URI of a class that
    /// also declares a `class_uri` still *means* that class.
    pub fn get_uri(
        &self,
        conv: &Converter,
        native: bool,
        expand: bool,
    ) -> Result<Identifier, IdentifierError> {
        if let Some(ids) = self
            .sv()
            .class_canonical_ids(&self.data.schema_uri, &self.data.class.name)
        {
            return self.cached_get_uri(ids, conv, native, expand);
        }

        self.compute_get_uri_fallback(conv, native, expand)
    }

    fn cached_get_uri(
        &self,
        ids: CanonicalIds,
        conv: &Converter,
        native: bool,
        expand: bool,
    ) -> Result<Identifier, IdentifierError> {
        match (native, expand) {
            (true, true) => Ok(ids.native_uri()),
            (true, false) => {
                if let Some(curie) = ids.native_curie() {
                    Ok(curie)
                } else {
                    let uri = ids.native_uri();
                    uri.to_curie(conv).map(Identifier::Curie)
                }
            }
            (false, true) => Ok(ids.canonical_uri()),
            (false, false) => {
                if let Some(curie) = ids.canonical_curie() {
                    Ok(curie)
                } else {
                    let uri = ids.canonical_uri();
                    uri.to_curie(conv).map(Identifier::Curie)
                }
            }
        }
    }

    fn compute_get_uri_fallback(
        &self,
        conv: &Converter,
        native: bool,
        expand: bool,
    ) -> Result<Identifier, IdentifierError> {
        let schema = self.sv().get_schema(&self.data.schema_uri).ok_or_else(|| {
            IdentifierError::NameNotResolvable(format!(
                "cannot find schema for {}",
                self.data.schema_uri
            ))
        })?;
        let default_prefix = schema.default_prefix.as_deref().unwrap_or(&schema.name);
        let base = if native || self.data.class.class_uri.is_none() {
            if self.data.class.name.contains(":") {
                self.data.class.name.clone()
            } else {
                format!("{}:{}", default_prefix, self.data.class.name)
            }
        } else {
            self.data.class.class_uri.clone().ok_or_else(|| {
                IdentifierError::NameNotResolvable(format!(
                    "class {} missing URI",
                    self.data.class.name
                ))
            })?
        };

        if expand {
            Ok(Identifier::Uri(Identifier::new(&base).to_uri(conv)?))
        } else {
            match Identifier::new(&base) {
                Identifier::Curie(c) => Ok(Identifier::Curie(c)),
                Identifier::Uri(_) => Ok(Identifier::Curie(Identifier::new(&base).to_curie(conv)?)),
                Identifier::Name(_) => {
                    Ok(Identifier::Curie(Identifier::new(&base).to_curie(conv)?))
                }
            }
        }
    }

    /// Returns the slot marked with `designates_type=True`, if any.
    ///
    /// This is the type designator slot used during polymorphic
    /// serialization/deserialization to indicate which subclass an instance
    /// belongs to.
    pub fn get_type_designator_slot(&self) -> Option<&SlotDefinition> {
        self.data.slots.iter().find_map(|s| {
            if s.definition().designates_type.unwrap_or(false) {
                Some(s.definition())
            } else {
                None
            }
        })
    }

    /// Returns the value this class writes into the type designator slot.
    ///
    /// The format depends on the slot's range type: a full URI for `uri`
    /// ranges, a CURIE for `uriorcurie`, or the plain class name for `string`.
    pub fn get_type_designator_value(
        &self,
        type_slot: &SlotDefinition,
        conv: &Converter,
    ) -> Result<Identifier, IdentifierError> {
        if let Some(range) = &type_slot.range {
            let slot_types = self.sv().type_ancestors(&Identifier::new(range), conv)?;
            if slot_types.iter().any(|t| t.to_string() == "uri") {
                return self.get_uri(conv, false, true);
            } else if slot_types.iter().any(|t| t.to_string() == "uriorcurie") {
                return self.get_uri(conv, false, false);
            } else if slot_types.iter().any(|t| t.to_string() == "string") {
                return Ok(Identifier::Name(self.data.class.name.clone()));
            }
        }
        self.get_uri(conv, false, false)
    }

    /// Returns all values that should be accepted as valid type designators
    /// for this class during deserialization.
    ///
    /// This includes the canonical URI, native URI, and CURIE forms so that
    /// data produced with different prefix settings can be round-tripped.
    pub fn get_accepted_type_designator_values(
        &self,
        type_slot: &SlotDefinition,
        conv: &Converter,
    ) -> Result<Vec<Identifier>, IdentifierError> {
        let mut vals = vec![
            self.get_uri(conv, true, true)?,
            self.get_uri(conv, false, true)?,
            self.get_uri(conv, true, false)?,
            self.get_uri(conv, false, false)?,
        ];
        let mut seen = std::collections::HashSet::new();
        vals.retain(|v| seen.insert(v.to_string()));

        if let Some(range) = &type_slot.range {
            let slot_types = self.sv().type_ancestors(&Identifier::new(range), conv)?;
            if slot_types
                .iter()
                .any(|t| t.to_string() == "uri" || t.to_string() == "uriorcurie")
            {
                return Ok(vals);
            } else if range == "string" {
                return Ok(vec![Identifier::Name(self.data.class.name.clone())]);
            }
        }
        Ok(vals)
    }

    /// Returns the canonical URI for this class, preferring explicit
    /// `class_uri` declarations when available.
    pub fn canonical_uri(&self) -> Identifier {
        if let Some(ids) = self
            .sv()
            .class_canonical_ids(&self.data.schema_uri, &self.data.class.name)
        {
            return ids.canonical_uri();
        }

        let fallback = self
            .sv()
            .get_uri(&self.data.schema_uri, &self.data.class.name);
        if let Some(conv) = self.sv().converter_for_schema(&self.data.schema_uri) {
            if let Ok(uri) = fallback.to_uri(&conv) {
                return Identifier::Uri(uri);
            }
        }
        fallback
    }

    /// If this class implements the JSON-LD language-tagged string pattern,
    /// returns `(language_slot, value_slot)`.
    ///
    /// A class is a "lang-tag class" when exactly one slot has
    /// `implements: [jsonld:language]` and exactly one has
    /// `implements: [jsonld:value]`.  During RDF serialization, instances of
    /// such classes are collapsed from nested objects into language-tagged
    /// literals (`"value"@lang`).
    pub fn lang_tag_slots(&self) -> Option<(SlotView, SlotView)> {
        let mut lang_slot = None;
        let mut value_slot = None;
        for slot in self.slots() {
            if let Some(impls) = &slot.definition().implements {
                for imp in impls {
                    if imp == "jsonld:language" {
                        lang_slot = Some(slot.clone());
                    } else if imp == "jsonld:value" {
                        value_slot = Some(slot.clone());
                    }
                }
            }
        }
        match (lang_slot, value_slot) {
            (Some(l), Some(v)) => Some((l, v)),
            _ => None,
        }
    }

    fn compute_descendant_identifiers(
        &self,
        recurse: bool,
        include_mixins: bool,
        schema_uri: &str,
        class_uri: &Identifier,
        class_name: &str,
        result: &mut Vec<(String, String)>,
    ) -> Result<(), SchemaViewError> {
        let conv = self
            .sv()
            .converter_for_schema(schema_uri)
            .ok_or(SchemaViewError::NotFound)?;
        self.sv()
            .with_schema_definitions(|schemas| -> Result<(), SchemaViewError> {
                for schema in schemas.values() {
                    if let Some(classes) = &schema.classes {
                        for (cls_name, cls_def) in classes {
                            let mut is_descendant = false;
                            if let Some(parent) = &cls_def.is_a {
                                if !(parent.contains(":") || parent.contains("/")) {
                                    if parent == class_name {
                                        is_descendant = true;
                                    }
                                } else if self.sv().identifier_equals(
                                    &self.sv().get_uri(&schema.id, parent),
                                    class_uri,
                                    &conv,
                                )? {
                                    is_descendant = true;
                                }
                            }
                            if !is_descendant && include_mixins {
                                if let Some(mixins) = &cls_def.mixins {
                                    for mixin in mixins {
                                        if self.sv().identifier_equals(
                                            &self.sv().get_uri(&schema.id, mixin),
                                            class_uri,
                                            &conv,
                                        )? {
                                            is_descendant = true;
                                            break;
                                        }
                                    }
                                }
                            }
                            if is_descendant {
                                let tpl = (schema.id.clone(), cls_name.clone());
                                if !result.contains(&tpl) {
                                    result.push(tpl);
                                    if recurse {
                                        self.compute_descendant_identifiers(
                                            recurse,
                                            include_mixins,
                                            &schema.id,
                                            &self.sv().get_uri(&schema.id, cls_name),
                                            cls_name,
                                            result,
                                        )?;
                                    }
                                }
                            }
                        }
                    }
                }
                Ok(())
            })?;
        Ok(())
    }

    /// Returns classes that inherit from this class.
    ///
    /// - `recurse` — when `true`, returns the full transitive closure of
    ///   descendants; when `false`, only direct children.
    /// - `include_mixins` — when `true`, also considers classes that use this
    ///   class as a mixin.
    pub fn get_descendants(
        &self,
        recurse: bool,
        include_mixins: bool,
    ) -> Result<Vec<ClassView>, SchemaViewError> {
        let idx_lock = self
            .data
            .descendants_index
            .get(&(recurse, include_mixins))
            .expect("descendants index is initialized for all recurse/include_mixins combinations");
        let idx = if let Some(existing) = idx_lock.get() {
            existing
        } else {
            let mut res = Vec::new();
            self.compute_descendant_identifiers(
                recurse,
                include_mixins,
                &self.data.schema_uri,
                &self.canonical_uri(),
                self.name(),
                &mut res,
            )?;
            if let Err(res) = idx_lock.set(res) {
                drop(res);
            }
            idx_lock
                .get()
                .expect("descendants index should be initialized after computation")
        };
        idx.iter()
            .map(|(schema_uri, class_name)| {
                self.sv()
                    .get_class_by_schema(schema_uri, class_name)
                    .and_then(|opt| opt.ok_or(SchemaViewError::NotFound))
            })
            .collect()
    }

    /// Returns the `is_a` parent class, or `None` if this is a root class.
    pub fn parent_class(&self) -> Result<Option<ClassView>, SchemaViewError> {
        let conv = match self.sv().converter_for_schema(&self.data.schema_uri) {
            Some(c) => c,
            None => return Err(SchemaViewError::NotFound),
        };
        match &self.data.class.is_a {
            Some(parent) => self.sv().get_class(&Identifier::new(parent), &conv),
            None => Ok(None),
        }
    }

    /// Returns the classes this class lists as `mixins`, in declaration order.
    ///
    /// A mixin name that does not resolve to a class in the view is skipped,
    /// the same way [`parent_class`](Self::parent_class) yields `None` for an
    /// unresolvable `is_a`.
    pub fn mixin_classes(&self) -> Result<Vec<ClassView>, SchemaViewError> {
        let Some(mixins) = &self.data.class.mixins else {
            return Ok(Vec::new());
        };
        let conv = self
            .sv()
            .converter_for_schema(&self.data.schema_uri)
            .ok_or(SchemaViewError::NotFound)?;
        let mut out = Vec::with_capacity(mixins.len());
        for mixin in mixins {
            if let Some(cv) = self.sv().get_class(&Identifier::new(mixin), &conv)? {
                out.push(cv);
            }
        }
        Ok(out)
    }

    /// Returns the slot marked as `key=True` or `identifier=True`, if any.
    ///
    /// This is the slot whose value uniquely identifies instances of this class.
    /// Unlike [`identifier_slot`](Self::identifier_slot), this also matches
    /// `key` slots (which are unique within a container but not globally).
    pub fn key_or_identifier_slot(&self) -> Option<&SlotView> {
        self.data.slots.iter().find(|s| {
            let d = s.definition();
            d.identifier.unwrap_or(false) || d.key.unwrap_or(false)
        })
    }

    /// Returns the slot marked as `identifier=True`, if any.
    ///
    /// An identifier slot provides a globally unique key for instances of this
    /// class (as opposed to `key`, which is unique only within a container).
    pub fn identifier_slot(&self) -> Option<&SlotView> {
        self.data
            .slots
            .iter()
            .find(|s| s.definition().identifier.unwrap_or(false))
    }

    /// Returns the class's `unique_keys`, merged across the inheritance chain
    /// (`is_a` parents and mixins), with the nearest declaration winning per name.
    ///
    /// The result is sorted by unique key name: declaration order is lost in the
    /// underlying map, and consumers (such as diff path segments) need a
    /// deterministic order.
    ///
    /// Memoised on the view. The merge walks the whole `is_a`/mixin graph and
    /// clones every entry it finds, and `linkml_runtime` asks for it per list
    /// *element* — deriving an element's identity label, resolving a path
    /// segment — so an unmemoised merge was paid once per element on both sides
    /// of every diff. The answer is fixed for the life of the view
    /// (`ClassViewData` is an immutable snapshot taken at construction), so it is
    /// computed once, alongside the existing `slot_lookup` and
    /// `descendants_index` caches.
    pub fn unique_keys(&self) -> &[(String, UniqueKey)] {
        self.data.unique_keys.get_or_init(|| {
            let mut merged: HashMap<String, UniqueKey> = HashMap::new();
            let mut queue: VecDeque<ClassView> = VecDeque::from([self.clone()]);
            let mut seen: HashSet<String> = HashSet::new();

            while let Some(cv) = queue.pop_front() {
                if !seen.insert(cv.canonical_uri().to_string()) {
                    continue;
                }
                if let Some(uks) = cv.def().unique_keys.as_ref() {
                    for (name, uk) in uks {
                        merged.entry(name.clone()).or_insert_with(|| (**uk).clone());
                    }
                }
                if let Ok(Some(parent)) = cv.parent_class() {
                    queue.push_back(parent);
                }
                if let Some(mixins) = &cv.data.class.mixins {
                    if let Some(conv) = cv.sv().converter_for_schema(&cv.data.schema_uri) {
                        for mixin in mixins {
                            if let Ok(Some(mixin_view)) =
                                cv.sv().get_class(&Identifier::new(mixin), &conv)
                            {
                                queue.push_back(mixin_view);
                            }
                        }
                    }
                }
            }

            let mut out: Vec<(String, UniqueKey)> = merged.into_iter().collect();
            out.sort_by(|a, b| a.0.cmp(&b.0));
            out
        })
    }

    /// Whether [`Self::unique_keys`] returns anything: the class offers a
    /// `unique_keys` identity, its own or inherited. `linkml_runtime`'s `diff`
    /// asks this of every list slot whose elements it is about to address.
    ///
    /// Counts an entry that names no slots, exactly as `unique_keys()` does.
    pub fn has_any_unique_key(&self) -> bool {
        !self.unique_keys().is_empty()
    }

    fn collect_ancestors_map(
        class_view: &ClassView,
        include_mixins: bool,
    ) -> Result<HashMap<String, (ClassView, usize)>, SchemaViewError> {
        fn collect_recursive(
            current: &ClassView,
            depth: usize,
            include_mixins: bool,
            acc: &mut HashMap<String, (ClassView, usize)>,
        ) -> Result<(), SchemaViewError> {
            let key = current.canonical_uri().to_string();
            let mut should_descend = false;
            match acc.get_mut(&key) {
                Some((_, existing_depth)) => {
                    if depth < *existing_depth {
                        *existing_depth = depth;
                        should_descend = true;
                    }
                }
                None => {
                    acc.insert(key.clone(), (current.clone(), depth));
                    should_descend = true;
                }
            }

            if !should_descend {
                return Ok(());
            }

            if let Some(parent) = current.parent_class()? {
                collect_recursive(&parent, depth + 1, include_mixins, acc)?;
            }

            if include_mixins {
                if let Some(mixins) = &current.data.class.mixins {
                    let conv = current
                        .sv()
                        .converter_for_schema(&current.data.schema_uri)
                        .ok_or_else(|| {
                            SchemaViewError::NoConverterForSchema(current.data.schema_uri.clone())
                        })?;
                    for mixin in mixins {
                        if let Some(mixin_view) =
                            current.sv().get_class(&Identifier::new(mixin), &conv)?
                        {
                            collect_recursive(&mixin_view, depth + 1, include_mixins, acc)?;
                        }
                    }
                }
            }

            Ok(())
        }

        let mut acc = HashMap::new();
        collect_recursive(class_view, 0, include_mixins, &mut acc)?;
        Ok(acc)
    }

    /// Determine the most specific common ancestor across one or more class views.
    pub fn most_specific_common_ancestor(
        class_views: &[ClassView],
        include_mixins: bool,
    ) -> Result<Option<ClassView>, SchemaViewError> {
        if class_views.is_empty() {
            return Ok(None);
        }

        let reference_sv = class_views[0].sv();
        for cv in class_views.iter().skip(1) {
            if !reference_sv.is_same(&cv.sv()) {
                return Err(SchemaViewError::SchemaViewMismatch);
            }
        }

        let mut iter = class_views.iter();
        let first = iter.next().expect("non-empty slice has a first element");

        struct AncestorAggregate {
            class_view: ClassView,
            max_depth: usize,
            total_depth: usize,
        }

        let mut common: HashMap<String, AncestorAggregate> =
            Self::collect_ancestors_map(first, include_mixins)?
                .into_iter()
                .map(|(key, (class_view, depth))| {
                    (
                        key,
                        AncestorAggregate {
                            class_view,
                            max_depth: depth,
                            total_depth: depth,
                        },
                    )
                })
                .collect();

        for other in iter {
            let candidates = Self::collect_ancestors_map(other, include_mixins)?;
            common.retain(|key, aggregate| {
                if let Some((_, depth)) = candidates.get(key) {
                    if *depth > aggregate.max_depth {
                        aggregate.max_depth = *depth;
                    }
                    aggregate.total_depth += *depth;
                    true
                } else {
                    false
                }
            });

            if common.is_empty() {
                return Ok(None);
            }
        }

        Ok(common
            .into_iter()
            .min_by(|(_, a), (_, b)| {
                a.max_depth
                    .cmp(&b.max_depth)
                    .then_with(|| a.total_depth.cmp(&b.total_depth))
                    .then_with(|| a.class_view.name().cmp(b.class_view.name()))
            })
            .map(|(_, aggregate)| aggregate.class_view))
    }
}
