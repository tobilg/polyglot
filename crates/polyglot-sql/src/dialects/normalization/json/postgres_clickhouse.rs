//! Keep PostgreSQL JSON documents as JSON text while inspecting them. A cast
//! to the ClickHouse JSON type would require an object and lose null fields.
use super::build_clickhouse_nullable_json_text_extract as extract_text;
use crate::expressions::*;

fn call(name: &str, args: Vec<Expression>) -> Expression {
    Expression::Function(Box::new(Function::new(name, args)))
}

fn text(e: &Expression) -> Option<&str> {
    if let Expression::Literal(l) = e {
        if let Literal::String(s) = l.as_ref() {
            return Some(s);
        }
    }
    None
}

fn document(e: &Expression) -> Expression {
    match e {
        Expression::Cast(c)
            if matches!(c.to, DataType::Json | DataType::JsonB)
                && (text(&c.this).is_some() || matches!(c.this, Expression::Null(_))) =>
        {
            c.this.clone()
        }
        Expression::ParseJson(f) if text(&f.this).is_some() => f.this.clone(),
        _ => e.clone(),
    }
}

pub(in crate::dialects::normalization) fn rewrite(e: &Expression) -> Option<Expression> {
    match e {
        Expression::JsonExtract(f) if f.arrow_syntax && !f.hash_arrow_syntax => {
            array_element(&f.this, &f.path)
        }
        Expression::JsonExtractScalar(f) if f.arrow_syntax || f.hash_arrow_syntax => {
            let doc = document(&f.this);
            if f.hash_arrow_syntax {
                let path = keys(text(&f.path)?)?;
                return Some(extract_text(doc, path));
            }
            if let Some(value) = array_element(&f.this, &f.path) {
                return Some(extract_text(value, vec![]));
            }
            Some(extract_text(doc, vec![Expression::string(text(&f.path)?)]))
        }
        Expression::JsonExtractPath(f) if f.paths.len() == 1 => {
            let path = keys(text(&f.paths[0])?)?;
            Some(extract_raw(document(&f.this), path))
        }
        Expression::JsonArrayLength(f) => Some(call("JSONLength", vec![document(&f.this)])),
        Expression::JSONBContains(f) if f.original_name.as_deref() == Some("?") => {
            if matches!(f.expression, Expression::Null(_)) {
                return Some(Expression::Null(Null));
            }
            Some(call("has", vec![top_keys(&f.this)?, f.expression.clone()]))
        }
        Expression::JSONBContainsAnyTopKeys(op) | Expression::JSONBContainsAllTopKeys(op) => {
            let Expression::ArrayFunc(a) = &op.right else {
                return None;
            };
            // NULL entries in a key list are ignored by both PostgreSQL operators.
            let mut a = a.clone();
            a.bracket_notation = true;
            a.expressions.retain(|v| !matches!(v, Expression::Null(_)));
            let name = if matches!(e, Expression::JSONBContainsAllTopKeys(_)) {
                "hasAll"
            } else {
                "hasAny"
            };
            Some(call(
                name,
                vec![top_keys(&op.left)?, Expression::ArrayFunc(a)],
            ))
        }
        Expression::ToJson(f) => serialize(&f.this),
        Expression::Function(f) => {
            match (f.name.to_ascii_uppercase().as_str(), f.args.as_slice()) {
                ("JSON_TYPEOF" | "JSONB_TYPEOF", [doc]) => Some(type_of(document(doc))),
                ("JSONB_ARRAY_LENGTH" | "JSON_ARRAY_LENGTH", [doc]) => {
                    Some(call("JSONLength", vec![document(doc)]))
                }
                ("TO_JSON" | "TO_JSONB", [arg]) => serialize(arg),
                ("JSONB_EXTRACT_PATH" | "JSONB_EXTRACT_PATH_TEXT", [doc, path @ ..])
                    if !path.is_empty() && path.iter().all(|p| text(p).is_some_and(is_key)) =>
                {
                    let extract = if f.name.to_ascii_uppercase().ends_with("_TEXT") {
                        extract_text
                    } else {
                        extract_raw
                    };
                    Some(extract(document(doc), path.to_vec()))
                }
                _ => None,
            }
        }
        _ => None,
    }
}

fn serialize(arg: &Expression) -> Option<Expression> {
    if let Expression::Literal(l) = arg {
        if let Literal::Timestamp(s) = l.as_ref() {
            return timestamp_json(s);
        }
    }
    // PostgreSQL composite values serialize as objects and timestamps use
    // ISO 8601. ClickHouse's tuple/DateTime output is not interchangeable.
    match arg {
        Expression::Tuple(_) | Expression::Interval(_) => None,
        Expression::Function(f) if f.name.eq_ignore_ascii_case("ROW") => None,
        Expression::Cast(c) if matches!(c.to, DataType::Json | DataType::JsonB) => {
            Some(document(arg))
        }
        Expression::Cast(c)
            if matches!(
                c.to,
                DataType::Timestamp {
                    precision: None,
                    timezone: false
                }
            ) =>
        {
            timestamp_json(text(&c.this)?)
        }
        Expression::Cast(c) if matches!(c.to, DataType::Timestamp { .. }) => None,
        // The bottom-up normalizer has already lowered TIMESTAMP '...' to
        // Nullable(DateTime). Read the original literal before precision is lost.
        Expression::Cast(c)
            if matches!(&c.to, DataType::Nullable { inner }
                if matches!(inner.as_ref(), DataType::Custom { name } if name == "DateTime")) =>
        {
            timestamp_json(text(&c.this)?)
        }
        _ => Some(call("toJSONString", vec![arg.clone()])),
    }
}

// A timestamp without a time zone is a wall-clock value. Use the same fixed
// zone at both ends to avoid local daylight-saving adjustments.
fn timestamp_json(s: &str) -> Option<Expression> {
    let year = s.get(..4)?.parse::<u16>().ok()?;
    let suffix = s.get(10..)?;
    if !(1900..=2299).contains(&year)
        || !suffix
            .bytes()
            .all(|b| b.is_ascii_digit() || matches!(b, b' ' | b'T' | b':' | b'.'))
        || suffix.split_once('.').is_some_and(|(_, f)| f.len() > 6)
    {
        return None;
    }
    let utc = Expression::string("UTC");
    let ts = call(
        "toDateTime64",
        vec![Expression::string(s), Expression::number(6), utc.clone()],
    );
    let iso = call(
        "formatDateTime",
        vec![ts, Expression::string("%Y-%m-%dT%H:%i:%S.%f"), utc],
    );
    // PostgreSQL omits insignificant trailing zeros, including the decimal
    // point for whole seconds. %f always supplies six digits on ClickHouse.
    let trimmed = call(
        "replaceRegexpOne",
        vec![iso, Expression::string("[.]?0+$"), Expression::string("")],
    );
    Some(call("toJSONString", vec![trimmed]))
}

fn type_of(doc: Expression) -> Expression {
    let labels = |names: &[&str]| {
        call(
            "array",
            names.iter().map(|s| Expression::string(*s)).collect(),
        )
    };
    // SQL NULL must stay NULL, while JSON null is the string 'null'.
    call(
        "transform",
        vec![
            call("toString", vec![call("JSONType", vec![doc])]),
            labels(&[
                "Int64", "UInt64", "Double", "Bool", "String", "Array", "Object", "Null",
            ]),
            labels(&[
                "number", "number", "number", "boolean", "string", "array", "object", "null",
            ]),
            Expression::Null(Null),
        ],
    )
}

fn array_element(doc: &Expression, path: &Expression) -> Option<Expression> {
    let n = match path {
        Expression::Neg(op) => &op.this,
        other => other,
    };
    let Expression::Literal(l) = n else {
        return None;
    };
    let Literal::Number(n) = l.as_ref() else {
        return None;
    };
    let mut index = n.parse::<i64>().ok()?;
    if matches!(path, Expression::Neg(_)) {
        index = index.checked_neg()?;
    }
    if index >= 0 {
        index = index.checked_add(1)?;
    }
    // PostgreSQL stores a top-level jsonb scalar as a single-element array.
    // Ordinary json has no such exception. Only infer the shape for literals.
    let jsonb = matches!(doc, Expression::Cast(c) if matches!(c.to, DataType::JsonB))
        || matches!(doc, Expression::ParseJson(f) if f.original_name.as_deref() == Some("JSONB"));
    let doc = document(doc);
    if jsonb
        && matches!(index, 1 | -1)
        && text(&doc).is_some_and(|s| !s.trim_start().starts_with(['[', '{']))
    {
        return Some(extract_raw(doc, vec![]));
    }
    // JSONExtractRaw(doc, 1) would also select an object's first member.
    Some(call(
        "arrayElementOrNull",
        vec![
            call("JSONExtractArrayRaw", vec![doc]),
            Expression::number(index),
        ],
    ))
}

fn extract_raw(doc: Expression, path: Vec<Expression>) -> Expression {
    let mut args = vec![doc];
    args.extend(path);
    call(
        "nullIf",
        vec![call("JSONExtractRaw", args), Expression::string("")],
    )
}

// Numeric path components depend on the runtime container type.
fn is_key(key: &str) -> bool {
    key.parse::<i64>().is_err()
}

fn keys(path: &str) -> Option<Vec<Expression>> {
    if path == "{}" {
        return Some(vec![]);
    }
    if path.contains(['"', '\\']) {
        return None;
    }
    let keys = super::parse_postgres_json_path_array_literal(path)?;
    if keys
        .iter()
        .any(|k| k.is_empty() || k.eq_ignore_ascii_case("null"))
    {
        return None;
    }
    if !keys.iter().all(|k| is_key(k)) {
        return None;
    }
    Some(keys.into_iter().map(Expression::string).collect())
}

// The JSONB existence operators search top-level keys and string elements.
// Do not coerce numbers or booleans to strings, or descend into children.
fn top_keys(e: &Expression) -> Option<Expression> {
    let doc = document(e);
    let object = || call("JSONExtractKeys", vec![doc.clone()]);
    let string = || call("array", vec![call("JSONExtractString", vec![doc.clone()])]);
    let strings = || {
        let lambda = |body| {
            Expression::Lambda(Box::new(LambdaExpr {
                parameters: vec![Identifier::new("x")],
                body,
                colon: false,
                parameter_types: vec![],
            }))
        };
        let predicate = call(
            "equals",
            vec![
                call("JSONType", vec![Expression::column("x")]),
                Expression::string("String"),
            ],
        );
        let items = call("JSONExtractArrayRaw", vec![doc.clone()]);
        call(
            "arrayMap",
            vec![
                lambda(call("JSONExtractString", vec![Expression::column("x")])),
                call("arrayFilter", vec![lambda(predicate), items]),
            ],
        )
    };
    if let Some(s) = text(&doc) {
        return Some(match s.trim_start().chars().next()? {
            '{' => object(),
            '"' => string(),
            _ => strings(),
        });
    }
    // Only duplicate a column reference, never a volatile expression.
    if !matches!(doc, Expression::Column(_)) {
        return None;
    }
    let kind = call("JSONType", vec![doc.clone()]);
    Some(call(
        "multiIf",
        vec![
            call("equals", vec![kind.clone(), Expression::string("Object")]),
            object(),
            call("equals", vec![kind, Expression::string("String")]),
            string(),
            strings(),
        ],
    ))
}
