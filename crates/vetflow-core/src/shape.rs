//! Compares the JSON Schema a task declares for its output with the one a
//! later task declares for that input, before anything runs. It only finds
//! what cannot work. Lengths of text, ranges, formats and keywords it does not
//! know are taken as fine.

use std::collections::HashSet;

use serde_json::{Map, Value, json};

/// Why what is `returned` cannot be read as `read`, as text that follows
/// "which", or `None` when nothing rules it out. Each alternative in
/// `returned`, such as a null, has to be readable.
pub(crate) fn mismatch(returned: &Value, read: &Value) -> Option<String> {
    let mut comparison = Comparison {
        returned,
        read,
        seen: HashSet::new(),
    };
    let found = comparison.compare(returned, read, "")?;
    Some(match found.path.as_str() {
        "" => found.problem,
        path => format!("at `{path}` {}", found.problem),
    })
}

/// The schema of a list with elements like `schema`.
pub(crate) fn list_of(schema: Option<&Value>) -> Value {
    let any = json!({});
    let schema = schema.unwrap_or(&any);
    json!({ "$defs": schema["$defs"], "type": "array", "items": schema })
}

/// The schema of something like `schema` that can also be missing.
pub(crate) fn or_null(schema: &Value) -> Value {
    json!({ "$defs": schema["$defs"], "anyOf": [schema, { "type": "null" }] })
}

struct Mismatch {
    /// Where it is, as `[].station.id`.
    path: String,
    problem: String,
}

/// One of the things a schema allows.
#[derive(Clone, Copy)]
enum Alternative<'a> {
    Anything,
    Exactly(&'a Value),
    Typed(&'a str, &'a Map<String, Value>),
}

struct Comparison<'a> {
    /// The whole schemas, where references point to.
    returned: &'a Value,
    read: &'a Value,
    /// The pairs already being compared, so that recursive types end.
    seen: HashSet<(*const Value, *const Value)>,
}

impl<'a> Comparison<'a> {
    fn compare(&mut self, returned: &'a Value, read: &'a Value, path: &str) -> Option<Mismatch> {
        if !self.seen.insert((returned, read)) {
            return None;
        }
        let accepted = alternatives(read, self.read);
        alternatives(returned, self.returned)
            .into_iter()
            .find_map(|one| self.not_accepted(one, &accepted, path))
    }

    /// Why none of `accepted` can take `one`. A problem inside a list or an
    /// object says more than their types do, so it goes first.
    fn not_accepted(
        &mut self,
        one: Alternative<'a>,
        accepted: &[Alternative<'a>],
        path: &str,
    ) -> Option<Mismatch> {
        let mut inside = None;
        for &other in accepted {
            if !same_kind(one, other) {
                continue;
            }
            let (Alternative::Typed(kind, returned), Alternative::Typed(_, read)) = (one, other)
            else {
                return None;
            };
            let problem = match kind {
                "object" => self.compare_objects(returned, read, path),
                "array" => self.compare_lists(returned, read, path),
                _ => None,
            };
            inside = inside.or(Some(problem?));
        }
        inside.or_else(|| {
            let mut needed: Vec<String> = accepted.iter().map(|a| describe(*a)).collect();
            needed.dedup();
            Some(Mismatch {
                path: path.to_owned(),
                problem: format!(
                    "is {} where it needs {}",
                    describe(one),
                    needed.join(" or ")
                ),
            })
        })
    }

    fn compare_objects(
        &mut self,
        returned: &'a Map<String, Value>,
        read: &'a Map<String, Value>,
        path: &str,
    ) -> Option<Mismatch> {
        let by_pattern = |schema: &Map<String, Value>| schema.contains_key("patternProperties");
        if by_pattern(returned) || by_pattern(read) {
            return None;
        }
        let problem = |problem: String| {
            Some(Mismatch {
                path: path.to_owned(),
                problem,
            })
        };
        let (has, wants) = (properties(returned), properties(read));
        for name in required(read) {
            let others = returned.get("additionalProperties");
            let closed = others == Some(&Value::Bool(false)) || others.is_none() && has.is_some();
            if closed && !has.is_some_and(|has| has.contains_key(name)) {
                return problem(format!("has no `{name}`"));
            }
        }
        for (name, wanted) in wants.into_iter().flatten() {
            // A dictionary may well come without a field that is optional.
            let others = returned.get("additionalProperties");
            let others = others.filter(|_| required(read).any(|field| field == name));
            let given = has.and_then(|has| has.get(name)).or(others);
            if let Some(given) = given
                && let Some(found) = self.compare(given, wanted, &join(path, name))
            {
                return Some(found);
            }
        }
        let others = read.get("additionalProperties")?;
        for (name, given) in has.into_iter().flatten() {
            if wants.is_some_and(|wants| wants.contains_key(name)) {
                continue;
            }
            if others == &Value::Bool(false) && required(returned).any(|field| field == name) {
                return problem(format!("has `{name}`, which is not expected"));
            }
            if let Some(found) = self.compare(given, others, &join(path, name)) {
                return Some(found);
            }
        }
        let given = returned.get("additionalProperties")?;
        self.compare(given, others, &join(path, "*"))
    }

    fn compare_lists(
        &mut self,
        returned: &'a Map<String, Value>,
        read: &'a Map<String, Value>,
        path: &str,
    ) -> Option<Mismatch> {
        let limit = |schema: &Map<String, Value>, key: &str| schema.get(key)?.as_u64();
        let least = limit(returned, "minItems").unwrap_or(0);
        let most = limit(returned, "maxItems").unwrap_or(u64::MAX);
        let needs_least = limit(read, "minItems").unwrap_or(0);
        let needs_most = limit(read, "maxItems").unwrap_or(u64::MAX);
        if most < needs_least || least > needs_most {
            let count = if most < needs_least { most } else { least };
            return Some(Mismatch {
                path: path.to_owned(),
                problem: format!("has {count} elements, which is not the number it needs"),
            });
        }
        let first = |schema: &'a Map<String, Value>| {
            let first = schema.get("prefixItems").and_then(Value::as_array);
            first.map_or(&[][..], Vec::as_slice)
        };
        let (given, wanted) = (first(returned), first(read));
        for at in 0..given.len().max(wanted.len()) {
            let given = given.get(at).or_else(|| returned.get("items"));
            let wanted = wanted.get(at).or_else(|| read.get("items"));
            if let (Some(given), Some(wanted)) = (given, wanted)
                && let Some(found) = self.compare(given, wanted, &format!("{path}[{at}]"))
            {
                return Some(found);
            }
        }
        self.compare(
            returned.get("items")?,
            read.get("items")?,
            &format!("{path}[]"),
        )
    }
}

fn properties(schema: &Map<String, Value>) -> Option<&Map<String, Value>> {
    schema.get("properties")?.as_object()
}

fn required(schema: &Map<String, Value>) -> impl Iterator<Item = &str> {
    let names = schema.get("required").and_then(Value::as_array);
    names.into_iter().flatten().filter_map(Value::as_str)
}

fn join(path: &str, name: &str) -> String {
    if path.is_empty() {
        name.to_owned()
    } else {
        format!("{path}.{name}")
    }
}

/// Everything `schema` allows, with its references looked up in `root`.
fn alternatives<'a>(schema: &'a Value, root: &'a Value) -> Vec<Alternative<'a>> {
    let mut found = Vec::new();
    let mut pending = vec![schema];
    let mut seen = HashSet::new();
    while let Some(schema) = pending.pop() {
        if !seen.insert(std::ptr::from_ref(schema)) {
            continue;
        }
        let Some(keys) = schema.as_object() else {
            found.push(Alternative::Anything);
            continue;
        };
        if let Some(reference) = keys.get("$ref").and_then(Value::as_str) {
            // A list or a null may be wrapped around the schema by now, so a
            // reference to its root would point to the wrong place.
            let target = reference
                .strip_prefix("#/")
                .and_then(|path| root.pointer(&format!("/{path}")));
            match target {
                Some(target) => pending.push(target),
                None => found.push(Alternative::Anything),
            }
        } else if let Some(Value::Array(any)) = keys.get("anyOf").or_else(|| keys.get("oneOf")) {
            // The last one is taken first.
            pending.extend(any.iter().rev());
        } else if let Some(Value::Array(values)) = keys.get("enum") {
            found.extend(values.iter().map(Alternative::Exactly));
        } else if let Some(value) = keys.get("const") {
            found.push(Alternative::Exactly(value));
        } else {
            match keys.get("type") {
                Some(Value::String(kind)) => found.push(Alternative::Typed(kind, keys)),
                Some(Value::Array(kinds)) => {
                    let kinds = kinds.iter().filter_map(Value::as_str);
                    found.extend(kinds.map(|kind| Alternative::Typed(kind, keys)));
                }
                _ => found.push(Alternative::Anything),
            }
        }
    }
    found
}

/// Whether some value could be both, going only by its type.
fn same_kind(returned: Alternative, read: Alternative) -> bool {
    use Alternative::{Anything, Exactly, Typed};
    match (returned, read) {
        (Anything, _) | (_, Anything) => true,
        (Exactly(value), Exactly(wanted)) => value == wanted,
        (Exactly(value), Typed(wanted, _)) => fits(kind_of(value), wanted),
        (Typed(kind, _), Exactly(wanted)) => {
            fits(kind_of(wanted), kind) || fits(kind, kind_of(wanted))
        }
        (Typed(kind, _), Typed(wanted, _)) => fits(kind, wanted),
    }
}

fn fits(kind: &str, wanted: &str) -> bool {
    kind == wanted || (kind, wanted) == ("integer", "number")
}

fn kind_of(value: &Value) -> &'static str {
    match value {
        Value::Null => "null",
        Value::Bool(_) => "boolean",
        Value::Number(number) if number.is_f64() => "number",
        Value::Number(_) => "integer",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}

/// How a message calls it. A schema can say it with `$comment`, as Python does
/// for an integer that can also be read from text.
fn describe(alternative: Alternative) -> String {
    if let Alternative::Typed(_, schema) = alternative
        && let Some(name) = schema.get("$comment").and_then(Value::as_str)
    {
        return name.to_owned();
    }
    match alternative {
        Alternative::Anything => "anything".into(),
        Alternative::Exactly(value) => format!("`{value}`"),
        Alternative::Typed(kind, _) => match kind {
            "null" => "null".into(),
            "array" => "a list".into(),
            "integer" | "object" => format!("an {kind}"),
            _ => format!("a {kind}"),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(fields: Value, required: Value) -> Value {
        json!({ "type": "object", "properties": fields, "required": required })
    }

    #[test]
    fn finds_what_can_never_be_read() {
        let int = json!({"type": "integer"});
        let number = json!({"type": "number"});
        let text = json!({"type": "string"});
        let id = row(json!({"id": int}), json!(["id"]));
        let id_text = row(json!({"id": text}), json!(["id"]));
        let list = |items: &Value| json!({"type": "array", "items": items});
        let dict = |values: &Value| json!({"type": "object", "additionalProperties": values});
        let closed =
            json!({"type": "object", "properties": {"id": int}, "additionalProperties": false});
        let two = row(json!({"id": int, "name": text}), json!(["id", "name"]));
        let pair =
            json!({"type": "array", "prefixItems": [int, text], "minItems": 2, "maxItems": 2});
        let one = json!({"type": "array", "prefixItems": [int], "minItems": 1, "maxItems": 1});
        let cases = [
            (&text, &list(&int), "is a string where it needs a list"),
            (&number, &int, "is a number where it needs an integer"),
            (&or_null(&int), &int, "is null where it needs an integer"),
            (
                &text,
                &or_null(&int),
                "is a string where it needs an integer or null",
            ),
            (
                &list(&id_text),
                &list(&id),
                "at `[].id` is a string where it needs an integer",
            ),
            (&list(&id), &or_null(&list(&two)), "at `[]` has no `name`"),
            (&two, &closed, "has `name`, which is not expected"),
            (
                &dict(&text),
                &id,
                "at `id` is a string where it needs an integer",
            ),
            (
                &two,
                &dict(&int),
                "at `name` is a string where it needs an integer",
            ),
            (
                &dict(&text),
                &dict(&int),
                "at `*` is a string where it needs an integer",
            ),
            (
                &pair,
                &list(&int),
                "at `[1]` is a string where it needs an integer",
            ),
            (
                &list(&text),
                &pair,
                "at `[0]` is a string where it needs an integer",
            ),
            (
                &pair,
                &one,
                "has 2 elements, which is not the number it needs",
            ),
            (
                &one,
                &pair,
                "has 1 elements, which is not the number it needs",
            ),
            (
                &json!({"enum": ["a", "b"]}),
                &json!({"enum": ["a"]}),
                "is `\"b\"` where it needs `\"a\"`",
            ),
            (
                &json!({"const": 1}),
                &text,
                "is `1` where it needs a string",
            ),
            (
                &int,
                &json!({"enum": ["a"]}),
                "is an integer where it needs `\"a\"`",
            ),
        ];
        let lax = json!({"type": ["number", "string"], "$comment": "an integer"});
        let why = "is null where it needs an integer";
        assert_eq!(mismatch(&or_null(&int), &lax).as_deref(), Some(why));
        for (returned, read, why) in cases {
            let found = mismatch(returned, read);
            assert_eq!(found.as_deref(), Some(why), "{returned} as {read}");
        }
    }

    #[test]
    fn accepts_what_may_work() {
        let int = json!({"type": "integer"});
        let any = json!({});
        let two = row(json!({"id": int, "name": {"default": "x"}}), json!(["id"]));
        let id = row(json!({"id": {"type": "number"}}), json!(["id"]));
        let name = row(json!({"name": {"type": "string"}}), json!(["name"]));
        let two_optional = row(
            json!({"id": int, "name": {"type": "string"}}),
            json!(["id"]),
        );
        let open = json!({"type": "object", "properties": {}, "additionalProperties": true});
        let cases = [
            (&any, &int),
            (&int, &any),
            (&int, &or_null(&int)),
            (&int, &json!({"type": ["string", "number"]})),
            (
                &json!({"type": "object", "additionalProperties": int}),
                &two_optional,
            ),
            // Reading two fields of a larger object, or an optional one.
            (&two, &id),
            (&two, &name),
            (&json!({"type": "object"}), &id),
            (&open, &id),
            (&json!({"type": "string"}), &json!({"enum": ["a"]})),
            (&json!({"type": "number"}), &json!({"enum": [1]})),
            (&json!({"type": "array"}), &list_of(Some(&int))),
            (&list_of(None), &list_of(Some(&int))),
            (&json!({"$ref": "#"}), &int),
            (&json!({"$ref": "https://example.com/x"}), &int),
            (
                &json!({"type": "object", "patternProperties": {"^a": int}}),
                &name,
            ),
        ];
        for (returned, read) in cases {
            assert_eq!(mismatch(returned, read), None, "{returned} as {read}");
        }
    }

    /// A tree whose children are trees, and one whose leaves hold text.
    #[test]
    fn follows_references_and_ends_on_recursive_types() {
        let tree = |leaf: &str| {
            json!({
                "$defs": {"Tree": {
                    "type": "object",
                    "properties": {
                        "children": {"type": "array", "items": {"$ref": "#/$defs/Tree"}},
                        "leaf": {"type": leaf},
                    },
                    "required": ["children", "leaf"],
                }},
                "$ref": "#/$defs/Tree",
            })
        };
        assert_eq!(mismatch(&tree("string"), &tree("string")), None);
        let found = mismatch(
            &list_of(Some(&tree("string"))),
            &list_of(Some(&tree("integer"))),
        );
        let why = "at `[].children[].leaf` is a string where it needs an integer";
        assert_eq!(found.as_deref(), Some(why));
        let endless = json!({"$defs": {"A": {"$ref": "#/$defs/A"}}, "$ref": "#/$defs/A"});
        assert_eq!(mismatch(&endless, &endless), None);
    }
}
