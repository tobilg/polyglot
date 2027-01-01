//! PostgreSQL array operations that need more than a function name change.
use crate::expressions::*;

fn call(name: &str, args: Vec<Expression>) -> Expression {
    Expression::Function(Box::new(Function::new(name, args)))
}

fn array(items: Vec<Expression>) -> Expression {
    Expression::ArrayFunc(Box::new(ArrayConstructor {
        expressions: items,
        bracket_notation: true,
        use_list_keyword: false,
        inferred_type: None,
    }))
}

fn null_array(e: &Expression) -> bool {
    matches!(e, Expression::Null(_))
        || matches!(e, Expression::Cast(c) if matches!(c.to, DataType::Array { .. }) && matches!(c.this, Expression::Null(_)))
}

fn is_array(e: &Expression) -> bool {
    match e {
        Expression::ArrayFunc(_) | Expression::Array(_) => true,
        Expression::Cast(c) => matches!(c.to, DataType::Array { .. }),
        Expression::Paren(p) => is_array(&p.this),
        Expression::Function(f) => matches!(
            f.name.as_str(),
            "arrayPushBack" | "arrayPushFront" | "arrayConcat"
        ),
        _ => false,
    }
}

fn scalar(e: &Expression) -> bool {
    match e {
        Expression::Literal(l) => matches!(l.as_ref(), Literal::Number(_)),
        Expression::Boolean(_) | Expression::Neg(_) => true,
        Expression::Cast(c) => !matches!(c.to, DataType::Array { .. }),
        _ => false,
    }
}

fn push(name: &str, a: &Expression, x: &Expression) -> Expression {
    if null_array(a) {
        return array(vec![x.clone()]);
    }
    call(name, vec![a.clone(), x.clone()])
}

fn concat(left: &Expression, right: &Expression) -> Expression {
    if null_array(left) {
        return if null_array(right) {
            Expression::Null(Null)
        } else {
            right.clone()
        };
    }
    if null_array(right) {
        return left.clone();
    }
    // PostgreSQL can concatenate a row and a matrix. In ClickHouse that
    // operation adds a single nested element to the matrix.
    if let (Expression::ArrayFunc(a), Expression::ArrayFunc(b)) = (left, right) {
        match (
            a.expressions.first().map(is_array),
            b.expressions.first().map(is_array),
        ) {
            (Some(false), Some(true)) => return push("arrayPushFront", right, left),
            (Some(true), Some(false)) => return push("arrayPushBack", left, right),
            _ => {}
        }
    }
    call("arrayConcat", vec![left.clone(), right.clone()])
}

pub(in crate::dialects::normalization) fn rewrite(e: &Expression) -> Option<Expression> {
    match e {
        Expression::ArrayAppend(f) => Some(push("arrayPushBack", &f.this, &f.expression)),
        Expression::ArrayPosition(f) if null_array(&f.this) => Some(Expression::Null(Null)),
        Expression::ArrayPosition(f) => Some(call(
            "array_position",
            vec![f.this.clone(), f.expression.clone()],
        )),
        Expression::Function(f) => {
            match (f.name.to_ascii_uppercase().as_str(), f.args.as_slice()) {
                // The PostgreSQL reader has already swapped element and array.
                ("ARRAY_PREPEND", [a, x]) => Some(push("arrayPushFront", a, x)),
                ("ARRAY_CAT", [a, b]) => Some(concat(a, b)),
                ("ARRAY_LENGTH", [a, dim]) if *dim == Expression::number(1) => Some(call(
                    "nullIf",
                    vec![call("length", vec![a.clone()]), Expression::number(0)],
                )),
                ("ARRAY_POSITIONS", [a, x]) => positions(a, x),
                ("ARRAY_REPLACE", [a, x, y]) => replace(a, x, y),
                _ => None,
            }
        }
        Expression::Concat(op) => {
            let (a, b) = (&op.left, &op.right);
            match (is_array(a), is_array(b)) {
                (true, true) => Some(concat(a, b)),
                (true, false) if scalar(b) => Some(push("arrayPushBack", a, b)),
                (false, true) if scalar(a) => Some(push("arrayPushFront", b, a)),
                // A bare string may be an array literal. Don't guess the type of a column either.
                (true, false) if null_array(b) => Some(a.clone()),
                (false, true) if null_array(a) => Some(b.clone()),
                _ => None,
            }
        }
        Expression::Cast(c) if matches!(c.to, DataType::Array { .. }) => {
            let DataType::Array { element_type, .. } = &c.to else {
                return None;
            };
            if matches!(
                element_type.as_ref(),
                DataType::Decimal { .. }
                    | DataType::Char { .. }
                    | DataType::VarChar {
                        length: Some(_),
                        ..
                    }
            ) {
                return None;
            }
            let Expression::Literal(l) = &c.this else {
                return None;
            };
            let Literal::String(input) = l.as_ref() else {
                return None;
            };
            let mut cast = c.clone();
            cast.this = parse_array(input)?;
            cast.double_colon_syntax = false;
            Some(Expression::Cast(cast))
        }
        Expression::Any(q) | Expression::All(q) => quantified(q, matches!(e, Expression::All(_))),
        _ => None,
    }
}

fn simple_value(e: &Expression) -> bool {
    match e {
        Expression::Literal(_) | Expression::Null(_) | Expression::Boolean(_) => true,
        Expression::Cast(c) => simple_value(&c.this),
        Expression::Column(c) => !matches!(c.name.name.as_str(), "_item" | "_pos"),
        _ => false,
    }
}

fn positions(a: &Expression, x: &Expression) -> Option<Expression> {
    if null_array(a) {
        return Some(Expression::Null(Null));
    }
    // arrayEnumerate needs a second reference to the input. Do not duplicate
    // calls or capture a column that collides with the lambda parameters.
    if !simple_value(x)
        || !matches!(a, Expression::Column(_))
            && !matches!(a, Expression::ArrayFunc(v) if v.expressions.iter().all(simple_value))
    {
        return None;
    }
    let lambda = Expression::Lambda(Box::new(LambdaExpr {
        parameters: vec![Identifier::new("_pos"), Identifier::new("_item")],
        body: call(
            "isNotDistinctFrom",
            vec![Expression::column("_item"), x.clone()],
        ),
        colon: false,
        parameter_types: vec![],
    }));
    Some(call(
        "arrayFilter",
        vec![lambda, call("arrayEnumerate", vec![a.clone()]), a.clone()],
    ))
}

fn replace(a: &Expression, x: &Expression, y: &Expression) -> Option<Expression> {
    if null_array(a) {
        return Some(Expression::Null(Null));
    }
    if !simple_value(x)
        || !simple_value(y)
        || matches!(a,Expression::ArrayFunc(v) if v.expressions.iter().any(is_array))
    {
        return None;
    }
    let equal = call(
        "isNotDistinctFrom",
        vec![Expression::column("_item"), x.clone()],
    );
    let lambda = Expression::Lambda(Box::new(LambdaExpr {
        parameters: vec![Identifier::new("_item")],
        body: call("if", vec![equal, y.clone(), Expression::column("_item")]),
        colon: false,
        parameter_types: vec![],
    }));
    Some(call("arrayMap", vec![lambda, a.clone()]))
}

// Restrict this conversion to one-dimensional literals without quoted or
// escaped elements. Let the explicit cast determine each element's type.
fn parse_array(input: &str) -> Option<Expression> {
    let inner = input.trim().strip_prefix('{')?.strip_suffix('}')?;
    if inner.contains(['{', '}', '"', '\\']) {
        return None;
    }
    if inner.trim().is_empty() {
        return Some(array(vec![]));
    }
    let mut items = Vec::new();
    for item in inner.split(',').map(str::trim) {
        if item.is_empty() {
            return None;
        }
        items.push(if item.eq_ignore_ascii_case("null") {
            Expression::Null(Null)
        } else {
            Expression::string(item)
        });
    }
    Some(array(items))
}

// arrayExists and arrayAll collapse NULL to false. Folding nullable OR/AND
// keeps UNKNOWN until a decisive comparison, including with an empty array.
fn quantified(q: &QuantifiedExpr, all: bool) -> Option<Expression> {
    let a = &q.subquery;
    if null_array(a) {
        return Some(Expression::Null(Null));
    }
    if !is_array(a) {
        return None;
    }
    // Only capture simple operands and keep the lambda parameters hygienic.
    match &q.this {
        Expression::Column(c) if !matches!(c.name.name.as_str(), "_acc" | "_item") => (),
        Expression::Literal(_) | Expression::Null(_) | Expression::Boolean(_) => (),
        _ => return None,
    }
    let op = Box::new(BinaryOp::new(q.this.clone(), Expression::column("_item")));
    let cmp = match q.op.as_ref()? {
        QuantifiedOp::Eq => Expression::Eq(op),
        QuantifiedOp::Neq => Expression::Neq(op),
        QuantifiedOp::Lt => Expression::Lt(op),
        QuantifiedOp::Lte => Expression::Lte(op),
        QuantifiedOp::Gt => Expression::Gt(op),
        QuantifiedOp::Gte => Expression::Gte(op),
    };
    let combine = Box::new(BinaryOp::new(Expression::column("_acc"), cmp));
    let lambda = Expression::Lambda(Box::new(LambdaExpr {
        parameters: vec![Identifier::new("_acc"), Identifier::new("_item")],
        body: if all {
            Expression::And(combine)
        } else {
            Expression::Or(combine)
        },
        colon: false,
        parameter_types: vec![],
    }));
    let initial = call(
        "toNullable",
        vec![call("toUInt8", vec![Expression::number(i64::from(all))])],
    );
    Some(call(
        "arrayFold",
        vec![lambda, call("arrayFlatten", vec![a.clone()]), initial],
    ))
}
