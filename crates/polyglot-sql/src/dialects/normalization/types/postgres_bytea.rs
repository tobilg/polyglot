//! PostgreSQL bytea input syntax and conversion between binary and text.
use crate::expressions::*;
use std::fmt::Write;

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

// PostgreSQL accepts whitespace between bytes only. unhex also accepts odd
// digit counts and does not reject every invalid digit, so validate first.
fn hex(input: &str) -> Option<Expression> {
    let mut digits = String::new();
    for c in input.chars() {
        if c.is_ascii_hexdigit() {
            digits.push(c);
        } else if digits.len() % 2 != 0 || !matches!(c, ' ' | '\t' | '\r' | '\n') {
            return None;
        }
    }
    if digits.len() % 2 != 0 {
        return None;
    }
    Some(call("unhex", vec![Expression::string(digits)]))
}

// Use hex for the generated literal even when the bytes aren't valid UTF-8
// or contain embedded NULs. A bytea escape is either \\ or three octal digits.
fn escape(input: &str) -> Option<Expression> {
    let mut digits = String::new();
    let mut bytes = input.bytes();
    while let Some(mut b) = bytes.next() {
        if b == b'\\' {
            b = match bytes.next()? {
                b'\\' => b'\\',
                first @ b'0'..=b'3' => {
                    let second @ b'0'..=b'7' = bytes.next()? else {
                        return None;
                    };
                    let third @ b'0'..=b'7' = bytes.next()? else {
                        return None;
                    };
                    (first - b'0') * 64 + (second - b'0') * 8 + (third - b'0')
                }
                _ => return None,
            };
        }
        write!(digits, "{b:02x}").ok()?;
    }
    Some(call("unhex", vec![Expression::string(digits)]))
}

fn bytes(s: &str) -> Option<Expression> {
    if let Some(digits) = s.strip_prefix("\\x") {
        hex(digits)
    } else {
        escape(s)
    }
}

pub(in crate::dialects::normalization) fn rewrite(e: &Expression) -> Option<Expression> {
    match e {
        Expression::Cast(c) if matches!(c.to, DataType::VarBinary { length: None }) => {
            let input = text(&c.this)?;
            if !input.contains('\\') {
                return None;
            }
            let mut cast = c.clone();
            cast.this = bytes(input)?;
            Some(Expression::Cast(cast))
        }
        Expression::Function(f) => {
            let [value, format] = f.args.as_slice() else {
                return None;
            };
            if f.name.eq_ignore_ascii_case("encode") {
                let data = match value {
                    Expression::Null(_) => return Some(Expression::Null(Null)),
                    Expression::Literal(_) => bytes(text(value)?)?,
                    _ => value.clone(),
                };
                match text(format)?.to_ascii_lowercase().as_str() {
                    "hex" => Some(call("lower", vec![call("hex", vec![data])])),
                    // PostgreSQL emits a newline after each 57 complete input
                    // bytes, including the last group. Exclude '=' padding.
                    "base64" => Some(call(
                        "replaceRegexpAll",
                        vec![
                            call("base64Encode", vec![data]),
                            Expression::string("([A-Za-z0-9+/]{76})"),
                            Expression::string("\\1\n"),
                        ],
                    )),
                    _ => None,
                }
            } else if f.name.eq_ignore_ascii_case("decode") {
                if matches!(value, Expression::Null(_)) {
                    return Some(Expression::Null(Null));
                }
                match text(format)?.to_ascii_lowercase().as_str() {
                    "hex" => hex(text(value)?),
                    "escape" => escape(text(value)?),
                    "base64" => Some(call("base64Decode", vec![value.clone()])),
                    _ => None,
                }
            } else {
                None
            }
        }
        _ => None,
    }
}
