//! PostgreSQL text functions on ClickHouse.
use crate::expressions::*;

fn call(name: &str, args: Vec<Expression>) -> Expression {
    Expression::Function(Box::new(Function::new(name, args)))
}

fn boolean_literal(e: &Expression) -> Option<bool> {
    match e {
        Expression::Boolean(b) => Some(b.value),
        Expression::Cast(c) if matches!(c.to, DataType::Boolean) => boolean_literal(&c.this),
        _ => None,
    }
}

fn concat_arg(e: &Expression) -> Expression {
    if let Some(b) = boolean_literal(e) {
        // CONCAT uses the PostgreSQL type output function, unlike CAST AS text.
        Expression::string(if b { "t" } else { "f" })
    } else if matches!(e,Expression::Literal(l) if l.is_string())
        || matches!(e, Expression::Null(_))
    {
        e.clone()
    } else {
        call("toString", vec![e.clone()])
    }
}

fn concat(args: &[Expression], sep: Option<&Expression>) -> Expression {
    // arrayStringConcat skips null elements before inserting delimiters.
    let array = Expression::ArrayFunc(Box::new(ArrayConstructor {
        expressions: args.iter().map(concat_arg).collect(),
        bracket_notation: true,
        use_list_keyword: false,
        inferred_type: None,
    }));
    let mut args = vec![array];
    args.extend(sep.cloned());
    call("arrayStringConcat", args)
}

pub(super) fn rewrite(e: &Expression) -> Option<Expression> {
    match e {
        Expression::Function(f) => {
            match (f.name.to_ascii_uppercase().as_str(), f.args.as_slice()) {
                ("MD5", [arg]) => {
                    // ClickHouse MD5 returns 16 bytes. PostgreSQL returns lowercase hex.
                    let digest = call("MD5", vec![arg.clone()]);
                    Some(call("lower", vec![call("hex", vec![digest])]))
                }
                ("BTRIM", [s]) => Some(call("trimBoth", vec![s.clone()])),
                ("CONCAT_WS", [sep, values @ ..])
                    if !values.is_empty()
                        && !values.iter().any(|v| matches!(v, Expression::Variadic(_)))
                        && matches!(sep,Expression::Literal(l) if l.is_string()) =>
                {
                    Some(concat(values, Some(sep)))
                }
                ("CONCAT", values) if values.iter().any(|v| boolean_literal(v).is_some()) => {
                    Some(concat(values, None))
                }
                _ => None,
            }
        }
        _ => None,
    }
}
