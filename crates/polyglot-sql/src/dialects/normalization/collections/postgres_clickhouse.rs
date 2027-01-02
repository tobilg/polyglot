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
        Expression::Eq(op)
        | Expression::Neq(op)
        | Expression::Lt(op)
        | Expression::Lte(op)
        | Expression::Gt(op)
        | Expression::Gte(op) => {
            let left = shape(&op.left, 0)?;
            let right = shape(&op.right, 0)?;
            if left == right || left.len().max(right.len()) <= 1 {
                return None;
            }
            let mut cmp = op.clone();
            cmp.left = comparison_key(cmp.left, left);
            cmp.right = comparison_key(cmp.right, right);
            Some(match e {
                Expression::Eq(_) => Expression::Eq(cmp),
                Expression::Neq(_) => Expression::Neq(cmp),
                Expression::Lt(_) => Expression::Lt(cmp),
                Expression::Lte(_) => Expression::Lte(cmp),
                Expression::Gt(_) => Expression::Gt(cmp),
                _ => Expression::Gte(cmp),
            })
        }
        Expression::Cardinality(f) if null_array(&f.this) => Some(Expression::Null(Null)),
        Expression::Cardinality(f) => Some(call(
            "length",
            vec![call("arrayFlatten", vec![f.this.clone()])],
        )),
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
                (name @ ("ARRAY_LENGTH" | "ARRAY_LOWER" | "ARRAY_UPPER"), [a, dim]) => {
                    bound(name, a, dim)
                }
                ("ARRAY_NDIMS", [a]) if null_array(a) => Some(Expression::Null(Null)),
                ("ARRAY_NDIMS", [a]) => {
                    let dims = shape(a, 0)?;
                    Some(if dims.is_empty() || dims.contains(&0) {
                        Expression::Null(Null)
                    } else {
                        Expression::number(dims.len() as i64)
                    })
                }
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
                DataType::Array { .. }
                    | DataType::Decimal { .. }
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
            let mut rest = input.as_str();
            cast.this = parse_array(&mut rest, 0)?;
            if !rest.trim_ascii().is_empty() {
                return None;
            }
            // PostgreSQL uses the same type for all ranks. ClickHouse needs one
            // Array wrapper per dimension, with Nullable on the leaves only.
            for _ in 1..shape(&cast.this, 0)?.len() {
                cast.to = DataType::Array {
                    element_type: Box::new(cast.to),
                    dimension: None,
                };
            }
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

// PostgreSQL supports up to six dimensions. Only infer rank from a
// rectangular constructor with scalar literals. A column can itself be an array.
const MAX_DIMS: usize = 6;

fn shape(e: &Expression, depth: usize) -> Option<Vec<usize>> {
    let a = match e {
        Expression::ArrayFunc(a) if depth < MAX_DIMS => a,
        Expression::Cast(c)
            if depth == 0
                && matches!(c.to, DataType::Array { .. })
                && matches!(c.this, Expression::ArrayFunc(_)) =>
        {
            return shape(&c.this, depth)
        }
        Expression::Literal(_) | Expression::Boolean(_) | Expression::Null(_) if depth > 0 => {
            return Some(Vec::new())
        }
        _ => return None,
    };
    let mut dims = vec![a.expressions.len()];
    if let Some((first, rest)) = a.expressions.split_first() {
        let inner = shape(first, depth + 1)?;
        for item in rest {
            if shape(item, depth + 1)? != inner {
                return None;
            }
        }
        dims.extend(inner);
    } else if depth != 0 {
        return None;
    }
    Some(dims)
}

// PostgreSQL compares elements in row-major order first. Only if the
// elements tie does it compare the number and sizes of the dimensions.
fn comparison_key(a: Expression, dimensions: Vec<usize>) -> Expression {
    let mut shape = vec![Expression::number(dimensions.len() as i64)];
    shape.extend(dimensions.into_iter().map(|d| Expression::number(d as i64)));
    call("tuple", vec![call("arrayFlatten", vec![a]), array(shape)])
}

fn bound(name: &str, a: &Expression, dim: &Expression) -> Option<Expression> {
    if null_array(a) || matches!(dim, Expression::Null(_)) {
        return Some(Expression::Null(Null));
    }
    let Expression::Literal(lit) = dim else {
        return None;
    };
    let Literal::Number(n) = lit.as_ref() else {
        return None;
    };
    let n = n.parse::<usize>().ok()?;
    let mut row = a.clone();
    if n != 1 {
        if n == 0 || n > shape(a, 0)?.len() {
            return Some(Expression::Null(Null));
        }
        for _ in 1..n {
            row = call("arrayElement", vec![row, Expression::number(1)]);
        }
    }
    Some(if name == "ARRAY_LOWER" {
        call(
            "if",
            vec![
                call("empty", vec![row]),
                Expression::Null(Null),
                Expression::number(1),
            ],
        )
    } else {
        call(
            "nullIf",
            vec![call("length", vec![row]), Expression::number(0)],
        )
    })
}

// Parse the comma-delimited subset of PostgreSQL's array input grammar.
// Explicit lower bounds and unquoted backslash escapes stay on the original path.
fn parse_array(rest: &mut &str, depth: usize) -> Option<Expression> {
    if depth >= MAX_DIMS {
        return None;
    }
    *rest = rest
        .trim_ascii_start()
        .strip_prefix('{')?
        .trim_ascii_start();
    let mut items = Vec::new();
    if let Some(end) = rest.strip_prefix('}') {
        *rest = end;
        return Some(array(items));
    }
    loop {
        let item = if rest.starts_with('{') {
            parse_array(rest, depth + 1)?
        } else if let Some(quoted) = rest.strip_prefix('"') {
            let mut chars = quoted.chars();
            let mut text = String::new();
            loop {
                match chars.next()? {
                    '"' => break,
                    '\\' => text.push(chars.next()?),
                    c => text.push(c),
                }
            }
            *rest = chars.as_str();
            Expression::string(text)
        } else {
            let (item, tail) = rest.split_at(rest.find([',', '}'])?);
            *rest = tail;
            let item = item.trim_ascii();
            if item.is_empty() || item.contains(['{', '"', '\\']) {
                return None;
            }
            if item.eq_ignore_ascii_case("null") {
                Expression::Null(Null)
            } else {
                Expression::string(item)
            }
        };
        items.push(item);
        *rest = rest.trim_ascii_start();
        if let Some(end) = rest.strip_prefix('}') {
            *rest = end;
            return Some(array(items));
        }
        *rest = rest.strip_prefix(',')?.trim_ascii_start();
    }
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
