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

fn as_text_document(doc: Expression) -> Expression {
    call("CAST", vec![doc, Expression::string("Nullable(String)")])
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
        Expression::Literal(_) | Expression::Null(_) => e.clone(),
        // JSONType and JSONExtract* read serialized text. Casts and
        // expressions such as COALESCE can return native JSON too.
        _ => as_text_document(e.clone()),
    }
}

pub(in crate::dialects::normalization) fn rewrite(e: &Expression) -> Option<Expression> {
    match e {
        Expression::JsonExtract(f) if f.arrow_syntax && !f.hash_arrow_syntax => {
            if null_path(&f.path) {
                return Some(Expression::Null(Null));
            }
            array_element(&f.this, &f.path)
        }
        Expression::JsonExtractScalar(f) if f.arrow_syntax || f.hash_arrow_syntax => {
            if null_path(&f.path) {
                return Some(Expression::Null(Null));
            }
            let doc = document(&f.this);
            if f.hash_arrow_syntax {
                return extract_path(doc, keys(&f.path)?, true);
            }
            if let Some(value) = array_element(&f.this, &f.path) {
                return Some(extract_text(value, vec![]));
            }
            Some(extract_text(doc, vec![Expression::string(text(&f.path)?)]))
        }
        Expression::JsonExtractPath(f) if f.paths.len() == 1 => {
            extract_path(document(&f.this), keys(&f.paths[0])?, false)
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
                (
                    "JSON_EXTRACT_PATH"
                    | "JSONB_EXTRACT_PATH"
                    | "JSON_EXTRACT_PATH_TEXT"
                    | "JSONB_EXTRACT_PATH_TEXT",
                    [doc, path @ ..],
                ) if !path.is_empty() => extract_path(
                    document(doc),
                    path.to_vec(),
                    f.name.to_ascii_uppercase().ends_with("_TEXT"),
                ),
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
        // PostgreSQL's default bytea_output is hex. Serializing the bytes
        // directly can turn binary data into invalid UTF-8 or JSON escapes.
        Expression::Cast(c) if matches!(c.to, DataType::VarBinary { .. }) => {
            if matches!(c.this, Expression::Null(_)) {
                return Some(Expression::Null(Null));
            }
            // Leave an undecoded bytea input literal on the existing text path.
            let value = if text(&c.this).is_some_and(|s| s.contains('\\')) {
                arg.clone()
            } else {
                let digits = call("lower", vec![call("hex", vec![arg.clone()])]);
                call("concat", vec![Expression::string(r"\x"), digits])
            };
            Some(call("toJSONString", vec![value]))
        }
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

fn null_path(path: &Expression) -> bool {
    matches!(path, Expression::Null(_))
        || matches!(path, Expression::Cast(c) if matches!(c.this, Expression::Null(_)))
}

fn keys(path: &Expression) -> Option<Vec<Expression>> {
    if null_path(path) {
        return Some(vec![Expression::Null(Null)]);
    }
    let path = match path {
        Expression::Cast(c) if matches!(&c.to, DataType::Array { .. }) => &c.this,
        _ => path,
    };
    if let Expression::ArrayFunc(a) = path {
        return Some(a.expressions.clone());
    }
    let path = text(path)?.trim();
    if path == "{}" {
        return Some(vec![]);
    }
    if path.contains(['"', '\\']) {
        return None;
    }
    let parts = super::parse_postgres_json_path_array_literal(path)?;
    if parts.iter().any(|k| k.is_empty() || k.contains(['{', '}'])) {
        return None;
    }
    Some(
        parts
            .into_iter()
            .map(|k| {
                if k.eq_ignore_ascii_case("null") {
                    Expression::Null(Null)
                } else {
                    Expression::string(k)
                }
            })
            .collect(),
    )
}

fn extract_path(doc: Expression, path: Vec<Expression>, as_text: bool) -> Option<Expression> {
    if path.iter().any(null_path) {
        return Some(Expression::Null(Null));
    }
    let indices = path
        .iter()
        .map(|part| {
            // Index zero is never a valid ClickHouse array element. Use it for
            // non-integer keys, which cannot select an element of a JSON array.
            let index = match text(part)?.trim_ascii_start().parse::<i32>() {
                Ok(n) if n >= 0 => i64::from(n) + 1,
                Ok(n) => i64::from(n),
                Err(_) => 0,
            };
            Some(index)
        })
        .collect::<Option<Vec<_>>>()?;
    if indices.iter().all(|&i| i == 0) {
        return Some(if as_text {
            extract_text(doc, path)
        } else {
            extract_raw(doc, path)
        });
    }
    // Each step consults the current container. JSONExtractRaw(doc, 1)
    // would otherwise also return the first member of an object. A fold
    // evaluates the input once and keeps SQL size linear in the path length.
    let current = Expression::column("d");
    let is_array = call(
        "equals",
        vec![
            call("JSONType", vec![current.clone()]),
            Expression::string("Array"),
        ],
    );
    let element = call(
        "arrayElementOrNull",
        vec![
            call("JSONExtractArrayRaw", vec![current.clone()]),
            Expression::column("i"),
        ],
    );
    let member = extract_raw(current, vec![Expression::column("k")]);
    let step = Expression::Lambda(Box::new(LambdaExpr {
        parameters: vec![
            Identifier::new("d"),
            Identifier::new("k"),
            Identifier::new("i"),
        ],
        body: call("if", vec![is_array, element, member]),
        colon: false,
        parameter_types: vec![],
    }));
    let raw = call(
        "arrayFold",
        vec![
            step,
            call("array", path),
            call(
                "array",
                indices.into_iter().map(Expression::number).collect(),
            ),
            if matches!(&doc, Expression::Function(f) if f.name == "CAST") {
                doc
            } else {
                as_text_document(doc)
            },
        ],
    );
    Some(if as_text {
        extract_text(raw, vec![])
    } else {
        raw
    })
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
    if !matches!(e, Expression::Column(_)) {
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
