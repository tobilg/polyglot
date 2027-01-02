//! Blank-padded PostgreSQL comparisons on ClickHouse.
use crate::expressions::*;

fn call(name: &str, args: Vec<Expression>) -> Expression {
    Expression::Function(Box::new(Function::new(name, args)))
}

fn padded(e: &Expression) -> bool {
    matches!(e, Expression::Cast(c) if matches!(c.to, DataType::Char { .. })
        || matches!(&c.to, DataType::Custom { name } if name == "BPCHAR"))
}

fn compatible(e: &Expression) -> bool {
    padded(e) || matches!(e,Expression::Literal(l) if l.is_string())
}

fn trim(e: &Expression) -> Expression {
    // The generator maps CHAR to String. Apply the PostgreSQL width before
    // dropping trailing spaces, and count characters rather than bytes.
    let mut result = e.clone();
    if let Expression::Cast(c) = e {
        if let DataType::Char { length } = c.to {
            result = call(
                "substringUTF8",
                vec![
                    result,
                    Expression::number(1),
                    Expression::number(i64::from(length.unwrap_or(1))),
                ],
            );
        }
    }
    call("trimRight", vec![result])
}

pub(in crate::dialects::normalization) fn rewrite(e: &Expression) -> Option<Expression> {
    match e {
        // Only bpchar-to-bpchar comparisons ignore trailing spaces. An
        // untyped string literal takes the type of its comparison partner.
        Expression::Eq(op)
        | Expression::Neq(op)
        | Expression::Lt(op)
        | Expression::Lte(op)
        | Expression::Gt(op)
        | Expression::Gte(op)
            if (padded(&op.left) && compatible(&op.right))
                || (padded(&op.right) && compatible(&op.left)) =>
        {
            let mut op = op.clone();
            op.left = trim(&op.left);
            op.right = trim(&op.right);
            Some(match e {
                Expression::Eq(_) => Expression::Eq(op),
                Expression::Neq(_) => Expression::Neq(op),
                Expression::Lt(_) => Expression::Lt(op),
                Expression::Lte(_) => Expression::Lte(op),
                Expression::Gt(_) => Expression::Gt(op),
                _ => Expression::Gte(op),
            })
        }
        Expression::In(i)
            if padded(&i.this)
                && !i.expressions.is_empty()
                && i.expressions.iter().all(compatible) =>
        {
            let mut result = i.clone();
            result.this = trim(&i.this);
            result.expressions = i.expressions.iter().map(trim).collect();
            Some(Expression::In(result))
        }
        _ => None,
    }
}
