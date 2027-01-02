//! Numeric literals and simple PostgreSQL numeric templates on ClickHouse.
use crate::expressions::*;

fn call(name: &str, args: Vec<Expression>) -> Expression {
    Expression::Function(Box::new(Function::new(name, args)))
}

pub(in crate::dialects::normalization) fn rewrite(e: &Expression) -> Option<Expression> {
    match e {
        Expression::Cast(c)
            if matches!(
                c.to,
                DataType::Decimal {
                    precision: None,
                    scale: None
                }
            ) =>
        {
            decimal(c)
        }
        Expression::Mod(op) => remainder(&op.left, &op.right),
        Expression::ModFunc(f) => remainder(&f.this, &f.expression),
        Expression::Function(f) if f.name.eq_ignore_ascii_case("MOD") => {
            let [a, b] = f.args.as_slice() else {
                return None;
            };
            remainder(a, b)
        }
        Expression::ToNumber(n)
            if n.nlsparam.is_none()
                && n.precision.is_none()
                && n.scale.is_none()
                && n.safe.is_none() =>
        {
            let Expression::Literal(l) = n.format.as_deref()? else {
                return None;
            };
            let Literal::String(fmt) = l.as_ref() else {
                return None;
            };
            to_number(&n.this, fmt)
        }
        Expression::Function(f) if f.name.eq_ignore_ascii_case("to_char") => {
            let [value, Expression::Literal(l)] = f.args.as_slice() else {
                return None;
            };
            let Literal::String(fmt) = l.as_ref() else {
                return None;
            };
            integer_format(value, fmt)
        }
        _ => None,
    }
}

// ClickHouse defaults bare Decimal to Decimal(10,0). Preserve the literal's
// fractional digits and allow room for a carry when rounding. Parsing the
// decimal text directly avoids an intermediate binary floating-point value.
fn decimal(c: &Cast) -> Option<Expression> {
    let Expression::Literal(l) = &c.this else {
        return None;
    };
    let (Literal::String(raw) | Literal::Number(raw)) = l.as_ref() else {
        return None;
    };
    let value = raw.trim();
    let digits = value.strip_prefix(['+', '-']).unwrap_or(value);
    let (whole, frac) = digits.split_once('.').unwrap_or((digits, ""));
    if whole.is_empty() && frac.is_empty()
        || !whole
            .bytes()
            .chain(frac.bytes())
            .all(|b| b.is_ascii_digit())
    {
        return None;
    }
    let scale = u32::try_from(frac.len()).ok()?;
    let width = u32::try_from(whole.trim_start_matches('0').len())
        .ok()?
        .checked_add(scale)?;
    if width > 76 || (scale == 0 && width <= 10 && raw == value) {
        return None;
    }
    let mut cast = c.clone();
    cast.to = DataType::Decimal {
        precision: Some((width + 1).clamp(18, 76)),
        scale: Some(scale),
    };
    cast.this = Expression::string(value);
    Some(Expression::Cast(Box::new(cast)))
}

// Accept ordinary decimal masks with an optional grouping separator. Do not
// treat signs, currencies, ordinals or scaling directives as literal digits.
fn to_number(value: &Expression, fmt: &str) -> Option<Expression> {
    let fmt = fmt.to_ascii_uppercase();
    // Fill mode changes how PostgreSQL consumes optional group separators.
    if fmt.starts_with("FM") && fmt.contains([',', 'G']) {
        return None;
    }
    let fmt = fmt.strip_prefix("FM").unwrap_or(&fmt);
    let mut fraction = false;
    let mut scale = 0;
    let mut width = 0;
    let mut grouping = false;
    for c in fmt.chars() {
        match c {
            '0' | '9' => {
                width += 1;
                if fraction {
                    scale += 1;
                }
            }
            '.' | 'D' if !fraction => fraction = true,
            ',' | 'G' if !fraction => grouping = true,
            _ => return None,
        }
    }
    if !(1..=38).contains(&width) || fmt.ends_with([',', 'G']) {
        return None;
    }
    // Do not consume digits beyond the template, which PostgreSQL can ignore.
    if let Expression::Literal(l) = value {
        let Literal::String(s) = l.as_ref() else {
            return None;
        };
        let (int, frac) = s.trim().split_once('.').unwrap_or((s.trim(), ""));
        if int.bytes().filter(u8::is_ascii_digit).count() > width - scale || frac.len() > scale {
            return None;
        }
    }
    let mut input = call("trimBoth", vec![value.clone()]);
    if grouping {
        input = call(
            "replaceAll",
            vec![input, Expression::string(","), Expression::string("")],
        );
    }
    Some(call(
        "toDecimal128",
        vec![input, Expression::number(scale as i64)],
    ))
}

fn integer(e: &Expression) -> bool {
    match e {
        Expression::Neg(op) => integer(&op.this),
        Expression::Paren(p) => integer(&p.this),
        Expression::Literal(l) => {
            matches!(l.as_ref(),Literal::Number(s) if s.parse::<i64>().is_ok())
        }
        Expression::Cast(c)
            if matches!(
                c.to,
                DataType::SmallInt { .. } | DataType::Int { .. } | DataType::BigInt { .. }
            ) =>
        {
            matches!(c.this, Expression::Column(_)) || integer(&c.this)
        }
        _ => false,
    }
}

// With a decimal and an integer, ClickHouse can take the remainder of
// the unscaled coefficients (2.5 % 2 becomes 0.1). Give both operands the
// same scale and leave room for every digit of a signed 64-bit integer.
fn remainder(a: &Expression, b: &Expression) -> Option<Expression> {
    fn scale(e: &Expression) -> Option<u32> {
        match e {
            Expression::Neg(n) => scale(&n.this),
            Expression::Paren(p) => scale(&p.this),
            Expression::Cast(c) => match c.to {
                DataType::Decimal { scale: Some(s), .. } if s > 0 => Some(s),
                _ => None,
            },
            _ => None,
        }
    }
    let (decimal, whole, reverse) = if integer(b) {
        (a, b, false)
    } else if integer(a) {
        (b, a, true)
    } else {
        return None;
    };
    let s = scale(decimal)?;
    let convert = match s {
        1..=19 => "toDecimal128",
        20..=57 => "toDecimal256",
        _ => return None,
    };
    let scaled = call(
        convert,
        vec![whole.clone(), Expression::number(i64::from(s))],
    );
    let args = if reverse {
        vec![scaled, decimal.clone()]
    } else {
        vec![decimal.clone(), scaled]
    };
    Some(call("modulo", args))
}

// Integer 9/0 masks reserve one sign position (unless FM is specified).
// PostgreSQL prints one '#' per digit on overflow instead of truncating.
fn integer_format(value: &Expression, fmt: &str) -> Option<Expression> {
    let fmt = fmt.to_ascii_uppercase();
    let (fill, digits) = if let Some(d) = fmt.strip_prefix("FM") {
        (true, d)
    } else {
        (false, fmt.as_str())
    };
    if digits.is_empty() || !digits.bytes().all(|b| matches!(b, b'9' | b'0')) || !integer(value) {
        return None;
    }
    let width = digits.len() as i64;
    let magnitude = call("toString", vec![call("abs", vec![value.clone()])]);
    let too_wide = call(
        "greater",
        vec![
            call("length", vec![magnitude.clone()]),
            Expression::number(width),
        ],
    );
    let mut body = magnitude;
    if let Some(pos) = digits.find('0') {
        let minimum = width - pos as i64;
        // leftPad truncates inputs that are already wider than the minimum.
        let size = call(
            "greatest",
            vec![
                call("length", vec![body.clone()]),
                Expression::number(minimum),
            ],
        );
        body = call("leftPad", vec![body, size, Expression::string("0")]);
    }
    let body = call(
        "if",
        vec![too_wide, Expression::string("#".repeat(digits.len())), body],
    );
    let sign = call(
        "if",
        vec![
            call("less", vec![value.clone(), Expression::number(0)]),
            Expression::string("-"),
            Expression::string(""),
        ],
    );
    let formatted = call("concat", vec![sign, body]);
    Some(if fill {
        formatted
    } else {
        call(
            "leftPad",
            vec![
                formatted,
                Expression::number(width + 1),
                Expression::string(" "),
            ],
        )
    })
}
