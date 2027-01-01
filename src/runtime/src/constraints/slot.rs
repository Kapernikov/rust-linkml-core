use std::sync::Mutex;

use once_cell::sync::Lazy;

use crate::regex_support::Regex;
use crate::{InstancePath, ValidationProblemType, ValidationResultSink};
use linkml_meta::poly::SlotExpression;
use linkml_schemaview::schemaview::{ClassView, SlotView};
use serde_json::Value as JsonValue;

pub struct SlotConstraintContext<'a> {
    #[allow(dead_code)]
    pub class: Option<&'a ClassView>,
    pub slot: &'a SlotView,
    pub value: &'a JsonValue,
    pub path: InstancePath,
}

pub trait SlotConstraint: Send + Sync {
    fn applies(&self, ctx: &SlotConstraintContext) -> bool;
    fn evaluate(&self, ctx: &SlotConstraintContext, sink: &mut ValidationResultSink);
}

static SLOT_CONSTRAINTS: &[&dyn SlotConstraint] = &[
    &ScalarTypeConstraint,
    &EnumConstraint,
    &RegexConstraint,
    &RangeConstraint,
];

pub fn run_slot_constraints(
    class: Option<&ClassView>,
    slot: &SlotView,
    value: &JsonValue,
    path: InstancePath,
    sink: &mut ValidationResultSink,
) {
    let ctx = SlotConstraintContext {
        class,
        slot,
        value,
        path,
    };
    for constraint in SLOT_CONSTRAINTS {
        if constraint.applies(&ctx) {
            constraint.evaluate(&ctx, sink);
        }
    }
}

struct EnumConstraint;

impl SlotConstraint for EnumConstraint {
    fn applies(&self, ctx: &SlotConstraintContext) -> bool {
        ctx.slot.get_range_enum().is_some() && !ctx.value.is_null()
    }

    fn evaluate(&self, ctx: &SlotConstraintContext, sink: &mut ValidationResultSink) {
        let Some(enum_view) = ctx.slot.get_range_enum() else {
            return;
        };
        let JsonValue::String(s) = ctx.value else {
            sink.push_error(
                ValidationProblemType::SlotRangeViolation,
                ctx.path.clone(),
                format!(
                    "expected string for enum '{}' in slot '{}'",
                    enum_view.name(),
                    ctx.slot.name
                ),
            );
            return;
        };
        match enum_view.permissible_value_keys() {
            Ok(keys) => {
                if !keys.contains(s) {
                    sink.push_error(
                        ValidationProblemType::SlotRangeViolation,
                        ctx.path.clone(),
                        format!(
                            "invalid enum value '{}' for slot '{}' (allowed: {:?})",
                            s, ctx.slot.name, keys
                        ),
                    );
                }
            }
            Err(err) => sink.push_error(
                ValidationProblemType::SlotRangeViolation,
                ctx.path.clone(),
                format!("failed to resolve enum '{}': {:?}", enum_view.name(), err),
            ),
        }
    }
}

struct RegexConstraint;

static REGEX_CACHE: Lazy<Mutex<std::collections::HashMap<String, Regex>>> =
    Lazy::new(|| Mutex::new(std::collections::HashMap::new()));

fn cache_lock() -> std::sync::MutexGuard<'static, std::collections::HashMap<String, Regex>> {
    match REGEX_CACHE.lock() {
        Ok(guard) => guard,
        Err(poisoned) => poisoned.into_inner(),
    }
}

/// The value's JSON type must fit the slot's range type: a number for a
/// number type (a whole number for an integer type), `true`/`false` for
/// `boolean`, and a string for every other type, in ISO 8601 form for `date`,
/// `datetime` and `time`. This is what the Python validator checks through
/// JSON Schema (`type` and `format`).
///
/// Only type ranges are checked here: enums have [`EnumConstraint`], and class
/// ranges are checked when the value is parsed. A range with several
/// alternatives (`any_of`) passes if any type alternative accepts the value,
/// and is not checked at all if one of them is a class or an enum.
struct ScalarTypeConstraint;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ScalarKind {
    Integer,
    Number,
    Boolean,
    Date,
    DateTime,
    Time,
    String,
}

impl ScalarKind {
    const XSD: &'static str = "http://www.w3.org/2001/XMLSchema#";

    /// The kind a type range requires: the builtin type the range's `typeof`
    /// chain ends in, or the XSD datatype (`uri:`) of the root type in that
    /// chain. A slot without a range takes its schema's `default_range`.
    /// `None` -- nothing to check -- when there is no range, when the chain
    /// ends in a type this constraint does not know, or when the range is not
    /// a type at all.
    fn of(range: &linkml_schemaview::slotview::RangeInfo, slot: &SlotView) -> Option<Self> {
        if range.range_enum.is_some() || !range.is_range_scalar {
            return None;
        }
        let sv = slot.sv();
        let name = match range.e.range() {
            Some(name) => name.to_owned(),
            None => sv
                .with_schema_definition(slot.schema_id(), |schema| schema.default_range.clone())
                .flatten()?,
        };
        Self::of_type(&sv, name)
    }

    /// Walk the `typeof` chain from `name` to a builtin type name or an XSD
    /// `uri:`. Works whether or not `linkml:types` is loaded: the builtin names
    /// are recognised without their definitions.
    fn of_type(sv: &linkml_schemaview::schemaview::SchemaView, mut name: String) -> Option<Self> {
        for _ in 0..32 {
            if let Some(kind) = Self::from_name(&name) {
                return Some(kind);
            }
            let (parent, uri) = sv.with_schema_definitions(|schemas| {
                schemas.values().find_map(|schema| {
                    let t = schema.types.as_ref()?.get(&name)?;
                    Some((t.typeof_.clone(), t.type_uri.clone()))
                })
            })?;
            match (parent, uri) {
                (Some(parent), _) => name = parent,
                (None, Some(uri)) => {
                    let local = uri
                        .strip_prefix("xsd:")
                        .or_else(|| uri.strip_prefix(Self::XSD))?;
                    return Self::from_name(local);
                }
                (None, None) => return None,
            }
        }
        None
    }

    /// The kind of a builtin LinkML type or XSD datatype, by local name.
    fn from_name(name: &str) -> Option<Self> {
        Some(match name {
            "integer" | "int" | "long" | "short" | "byte" | "nonNegativeInteger"
            | "positiveInteger" | "nonPositiveInteger" | "negativeInteger" | "unsignedInt"
            | "unsignedLong" | "unsignedShort" | "unsignedByte" => Self::Integer,
            "float" | "double" | "decimal" => Self::Number,
            "boolean" => Self::Boolean,
            "date" => Self::Date,
            "dateTime" | "datetime" => Self::DateTime,
            "time" => Self::Time,
            "string" | "uri" | "uriorcurie" | "curie" | "ncname" | "anyURI"
            | "objectidentifier" | "nodeidentifier" | "jsonpointer" | "jsonpath" | "sparqlpath" => {
                Self::String
            }
            _ => return None,
        })
    }

    fn accepts(self, value: &JsonValue) -> bool {
        match (self, value) {
            (Self::Integer, JsonValue::Number(n)) => {
                n.is_i64() || n.is_u64() || n.as_f64().is_some_and(|f| f.fract() == 0.0)
            }
            (Self::Number, JsonValue::Number(_)) => true,
            (Self::Boolean, JsonValue::Bool(_)) => true,
            (Self::Date, JsonValue::String(s)) => is_iso_date(s),
            (Self::DateTime, JsonValue::String(s)) => is_iso_datetime(s),
            (Self::Time, JsonValue::String(s)) => is_iso_time(s),
            (Self::String, JsonValue::String(_)) => true,
            _ => false,
        }
    }

    fn describe(self) -> &'static str {
        match self {
            Self::Integer => "an integer",
            Self::Number => "a number",
            Self::Boolean => "a boolean",
            Self::Date => "an ISO 8601 date (YYYY-MM-DD)",
            Self::DateTime => "an ISO 8601 date and time (YYYY-MM-DDThh:mm:ss)",
            Self::Time => "an ISO 8601 time (hh:mm:ss)",
            Self::String => "a string",
        }
    }
}

impl SlotConstraint for ScalarTypeConstraint {
    fn applies(&self, ctx: &SlotConstraintContext) -> bool {
        !ctx.value.is_null() && !ctx.value.is_array() && !ctx.value.is_object()
    }

    fn evaluate(&self, ctx: &SlotConstraintContext, sink: &mut ValidationResultSink) {
        let mut required = None;
        for range in ctx.slot.get_range_info() {
            let Some(kind) = ScalarKind::of(range, ctx.slot) else {
                return;
            };
            if kind.accepts(ctx.value) {
                return;
            }
            required.get_or_insert(kind);
        }
        if let Some(kind) = required {
            sink.push_error(
                ValidationProblemType::SlotRangeViolation,
                ctx.path.clone(),
                format!(
                    "expected {} for slot '{}', found {}",
                    kind.describe(),
                    ctx.slot.name,
                    ctx.value
                ),
            );
        }
    }
}

/// `YYYY-MM-DD`, a real calendar day.
fn is_iso_date(s: &str) -> bool {
    let b = s.as_bytes();
    if b.len() != 10 || b[4] != b'-' || b[7] != b'-' {
        return false;
    }
    let (Some(y), Some(m), Some(d)) = (digits(&s[0..4]), digits(&s[5..7]), digits(&s[8..10]))
    else {
        return false;
    };
    let leap = (y % 4 == 0 && y % 100 != 0) || y % 400 == 0;
    let days = match m {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if leap => 29,
        2 => 28,
        _ => return false,
    };
    (1..=days).contains(&d)
}

/// `hh:mm:ss`, optionally with a fraction and a zone (`Z` or `±hh:mm`).
fn is_iso_time(s: &str) -> bool {
    let b = s.as_bytes();
    if b.len() < 8 || b[2] != b':' || b[5] != b':' {
        return false;
    }
    let (Some(h), Some(m), Some(sec)) = (digits(&s[0..2]), digits(&s[3..5]), digits(&s[6..8]))
    else {
        return false;
    };
    if h > 23 || m > 59 || sec > 60 {
        return false;
    }
    let mut rest = &s[8..];
    if let Some(frac) = rest.strip_prefix('.') {
        let n = frac.bytes().take_while(u8::is_ascii_digit).count();
        if n == 0 {
            return false;
        }
        rest = &frac[n..];
    }
    match rest {
        "" | "Z" => true,
        zone => {
            let z = zone.as_bytes();
            z.len() == 6
                && (z[0] == b'+' || z[0] == b'-')
                && z[3] == b':'
                && digits(&zone[1..3]).is_some_and(|h| h <= 23)
                && digits(&zone[4..6]).is_some_and(|m| m <= 59)
        }
    }
}

/// A date and a time joined by `T` (or a space), e.g. `2024-01-31T12:00:00Z`.
fn is_iso_datetime(s: &str) -> bool {
    s.len() > 11
        && s.is_char_boundary(10)
        && matches!(s.as_bytes()[10], b'T' | b't' | b' ')
        && is_iso_date(&s[..10])
        && is_iso_time(&s[11..])
}

fn digits(s: &str) -> Option<u32> {
    if s.bytes().all(|c| c.is_ascii_digit()) {
        s.parse().ok()
    } else {
        None
    }
}

struct RangeConstraint;

impl SlotConstraint for RangeConstraint {
    fn applies(&self, ctx: &SlotConstraintContext) -> bool {
        let def = ctx.slot.definition();
        (def.minimum_value.is_some() || def.maximum_value.is_some()) && !ctx.value.is_null()
    }

    fn evaluate(&self, ctx: &SlotConstraintContext, sink: &mut ValidationResultSink) {
        let value = match numeric_value(ctx.value) {
            Some(v) => v,
            None => return,
        };
        let def = ctx.slot.definition();
        if let Some(minimum) = def.minimum_value.as_ref().and_then(anything_to_f64) {
            if value < minimum {
                sink.push_error(
                    ValidationProblemType::SlotRangeViolation,
                    ctx.path.clone(),
                    format!(
                        "value {} is below minimum {} for slot '{}'",
                        value, minimum, ctx.slot.name
                    ),
                );
            }
        }
        if let Some(maximum) = def.maximum_value.as_ref().and_then(anything_to_f64) {
            if value > maximum {
                sink.push_error(
                    ValidationProblemType::SlotRangeViolation,
                    ctx.path.clone(),
                    format!(
                        "value {} exceeds maximum {} for slot '{}'",
                        value, maximum, ctx.slot.name
                    ),
                );
            }
        }
    }
}

fn numeric_value(value: &JsonValue) -> Option<f64> {
    match value {
        JsonValue::Number(n) => n.as_f64(),
        JsonValue::String(s) => s.parse::<f64>().ok(),
        _ => None,
    }
}

fn anything_to_f64(any: &linkml_meta::Anything) -> Option<f64> {
    serde_json::to_value(any).ok().and_then(|v| match v {
        JsonValue::Number(n) => n.as_f64(),
        JsonValue::String(s) => s.parse::<f64>().ok(),
        JsonValue::Bool(b) => Some(if b { 1.0 } else { 0.0 }),
        _ => None,
    })
}

fn compile_regex(pattern: &str) -> Option<Regex> {
    let mut cache = cache_lock();
    if let Some(existing) = cache.get(pattern) {
        return Some(existing.clone());
    }
    match Regex::new(pattern) {
        Ok(r) => {
            cache.insert(pattern.to_string(), r.clone());
            Some(r)
        }
        Err(_) => None,
    }
}

impl SlotConstraint for RegexConstraint {
    fn applies(&self, ctx: &SlotConstraintContext) -> bool {
        ctx.slot
            .definition()
            .pattern
            .as_ref()
            .map(|p| !p.is_empty())
            .unwrap_or(false)
            && !ctx.value.is_null()
    }

    fn evaluate(&self, ctx: &SlotConstraintContext, sink: &mut ValidationResultSink) {
        let Some(pattern) = ctx.slot.definition().pattern.as_ref() else {
            return;
        };
        let Some(regex) = compile_regex(pattern) else {
            sink.push_error(
                ValidationProblemType::ParsingError,
                ctx.path.clone(),
                format!("invalid regex '{}' for slot '{}'", pattern, ctx.slot.name),
            );
            return;
        };
        let JsonValue::String(s) = ctx.value else {
            sink.push_error(
                ValidationProblemType::SlotRangeViolation,
                ctx.path.clone(),
                format!(
                    "pattern '{}' requires string value in slot '{}'",
                    pattern, ctx.slot.name
                ),
            );
            return;
        };
        if !regex.is_match(s) {
            sink.push_error(
                ValidationProblemType::SlotRangeViolation,
                ctx.path.clone(),
                format!(
                    "value '{}' does not match pattern '{}' for slot '{}'",
                    s, pattern, ctx.slot.name
                ),
            );
        }
    }
}
