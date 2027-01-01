//! PostgreSQL counts UTF-8 characters in text, octets in bytea and individual
//! bits in bit strings. ClickHouse's ordinary String functions count bytes.
use crate::expressions::*;

fn call(name: &str, args: Vec<Expression>) -> Expression {
    Expression::Function(Box::new(Function::new(name, args)))
}

fn text(e: &Expression) -> bool {
    match e {
        Expression::Literal(l) => matches!(l.as_ref(), Literal::String(_)),
        Expression::Cast(c) => matches!(
            c.to,
            DataType::Text | DataType::VarChar { length: None, .. }
        ),
        Expression::Function(f) => matches!(
            f.name.as_str(),
            "leftUTF8" | "rightUTF8" | "reverseUTF8" | "substringUTF8"
        ),
        _ => false,
    }
}

// A ClickHouse B'...' literal represents packed bytes. Use one ASCII digit per
// bit inside length and search operations to retain leading zeroes and offsets.
fn bits(e: &Expression) -> Option<Expression> {
    let digits = match e {
        Expression::Literal(l) => match l.as_ref() {
            Literal::BitString(s) => s,
            Literal::HexString(s) => {
                let mut bits = String::new();
                for digit in s.chars() {
                    use std::fmt::Write;
                    write!(bits, "{:04b}", digit.to_digit(16)?).ok()?;
                }
                return Some(Expression::string(bits));
            }
            _ => return None,
        },
        Expression::Cast(c) if matches!(c.to, DataType::VarBit { length: None }) => match &c.this {
            Expression::Literal(l) => match l.as_ref() {
                Literal::String(s) => s,
                _ => return None,
            },
            Expression::Null(_) => return Some(Expression::Null(Null)),
            _ => return None,
        },
        _ => return None,
    };
    digits
        .bytes()
        .all(|b| matches!(b, b'0' | b'1'))
        .then(|| Expression::string(digits))
}

fn integer(e: &Expression) -> Option<i64> {
    let (x, sign) = match e {
        Expression::Neg(op) => (&op.this, -1),
        _ => (e, 1),
    };
    let Expression::Literal(l) = x else {
        return None;
    };
    let Literal::Number(s) = l.as_ref() else {
        return None;
    };
    Some(i64::from(s.parse::<i32>().ok()?) * sign)
}

fn substring(s: &SubstringFunc) -> Option<Expression> {
    let name = if text(&s.this) {
        "substringUTF8"
    } else if matches!(&s.this, Expression::Cast(c) if matches!(c.to, DataType::VarBinary { .. })) {
        "substring"
    } else {
        return None;
    };
    // PostgreSQL clips a slice starting before character one to the start
    // of the string. ClickHouse interprets negative offsets from the end.
    if s.length.is_none() && matches!(&s.start, Expression::Function(f) if f.name == "positionUTF8")
    {
        let start = call(
            "clamp",
            vec![
                s.start.clone(),
                Expression::number(1),
                Expression::number(i32::MAX as i64),
            ],
        );
        return Some(call(name, vec![s.this.clone(), start]));
    }
    let start = integer(&s.start)?;
    let mut args = vec![s.this.clone(), Expression::number(start.max(1))];
    if let Some(length) = &s.length {
        let count = integer(length)?;
        if count < 0 {
            return None;
        }
        args.push(Expression::number((count + (start - 1).min(0)).max(0)));
    }
    Some(call(name, args))
}

pub(super) fn rewrite(e: &Expression) -> Option<Expression> {
    match e {
        Expression::Length(f) if text(&f.this) => Some(call("lengthUTF8", vec![f.this.clone()])),
        Expression::Length(f) => Some(call("length", vec![bits(&f.this)?])),
        Expression::StrPosition(p) if p.position.is_none() && p.occurrence.is_none() => {
            let needle = p.substr.as_ref()?;
            if text(&p.this) && text(needle) {
                return Some(call("positionUTF8", vec![*p.this.clone(), *needle.clone()]));
            }
            let input = bits(&p.this)?;
            let needle = bits(needle)?;
            if matches!(input, Expression::Null(_)) || matches!(needle, Expression::Null(_)) {
                return Some(Expression::Null(Null));
            }
            if input == Expression::string("") {
                return Some(Expression::number(0));
            }
            Some(call("position", vec![input, needle]))
        }
        Expression::Substring(s) => substring(s),
        Expression::Function(f) => {
            match (f.name.to_ascii_uppercase().as_str(), f.args.as_slice()) {
                ("LEFT", [s, n]) => Some(call("leftUTF8", vec![s.clone(), n.clone()])),
                ("RIGHT", [s, n]) => Some(call("rightUTF8", vec![s.clone(), n.clone()])),
                ("REVERSE", [s]) => Some(call("reverseUTF8", vec![s.clone()])),
                ("BIT_LENGTH", [s]) => {
                    if let Some(digits) = bits(s) {
                        return Some(call("length", vec![digits]));
                    }
                    if text(s)
                        || matches!(s, Expression::Cast(c) if matches!(c.to, DataType::VarBinary { .. })
                            && !matches!(&c.this, Expression::Literal(l) if matches!(l.as_ref(), Literal::String(s) if s.contains('\\'))))
                    {
                        return Some(call(
                            "multiply",
                            vec![call("length", vec![s.clone()]), Expression::number(8)],
                        ));
                    }
                    None
                }
                ("OCTET_LENGTH", [s]) => Some(call(
                    "intDiv",
                    vec![
                        call(
                            "plus",
                            vec![call("length", vec![bits(s)?]), Expression::number(7)],
                        ),
                        Expression::number(8),
                    ],
                )),
                _ => None,
            }
        }
        _ => None,
    }
}
