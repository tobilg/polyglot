//! PostgreSQL string splitting and regular expressions on ClickHouse.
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

pub(super) fn rewrite(f: &Function) -> Option<Expression> {
    let name = f.name.to_ascii_uppercase();
    match (name.as_str(), f.args.as_slice()) {
        ("SPLIT_PART", [s, sep, index]) => {
            if f.args.iter().any(|e| matches!(e, Expression::Null(_))) {
                return Some(Expression::Null(Null));
            }
            // PostgreSQL raises for zero. Avoid turning it into a valid empty field.
            let n = match index {
                Expression::Neg(op) => &op.this,
                e => e,
            };
            if !matches!(n, Expression::Literal(l) if matches!(l.as_ref(), Literal::Number(v) if v.parse::<i32>().is_ok_and(|i| i != 0)))
            {
                return None;
            }
            let parts = split(s, text(sep)?);
            let field = call("arrayElement", vec![parts, index.clone()]);
            // A nullable string becomes a non-nullable array in ClickHouse.
            Some(match s {
                Expression::Literal(_) => field,
                Expression::Column(_) => call(
                    "if",
                    vec![
                        call("isNull", vec![s.clone()]),
                        Expression::Null(Null),
                        field,
                    ],
                ),
                _ => return None,
            })
        }
        ("STRING_TO_ARRAY", [s, sep, rest @ ..]) if rest.len() <= 1 => {
            if matches!(s, Expression::Null(_)) {
                return Some(s.clone());
            }
            let parts = if matches!(sep, Expression::Null(_)) {
                characters(s)
            } else {
                // Unlike splitByString, string_to_array('', delim) returns no fields.
                let parts = split(s, text(sep)?);
                match s {
                    Expression::Literal(_) if text(s)?.is_empty() => {
                        call("emptyArrayString", vec![])
                    }
                    Expression::Literal(_) => parts,
                    Expression::Column(_) => call(
                        "if",
                        vec![
                            call("empty", vec![s.clone()]),
                            call("emptyArrayString", vec![]),
                            parts,
                        ],
                    ),
                    _ => return None,
                }
            };
            match rest {
                [] | [Expression::Null(_)] => Some(parts),
                [marker] => {
                    // Only capture literal markers, never a column with the lambda's name.
                    let body = call(
                        "nullIf",
                        vec![Expression::column("x"), Expression::string(text(marker)?)],
                    );
                    let map = Expression::Lambda(Box::new(LambdaExpr {
                        parameters: vec![Identifier::new("x")],
                        body,
                        colon: false,
                        parameter_types: vec![],
                    }));
                    Some(call("arrayMap", vec![map, parts]))
                }
                _ => None,
            }
        }
        ("REGEXP_SPLIT_TO_ARRAY", [s, pattern, flags @ ..]) if flags.len() <= 1 => {
            if f.args.iter().any(|e| matches!(e, Expression::Null(_))) {
                return Some(Expression::Null(Null));
            }
            let (pattern, _) = regexp(text(pattern)?, flags, false)?;
            if pattern.is_empty() || pattern == "(?:)" {
                // splitByRegexp('', s) splits UTF-8 into bytes. PostgreSQL keeps
                // code points intact, and returns one empty field for empty input.
                return Some(call("emptyArrayToSingle", vec![characters(s)]));
            }
            // PostgreSQL ignores zero-width boundary matches, and POSIX
            // alternation is leftmost-longest. RE2 makes different choices.
            if pattern.contains(['*', '|']) || pattern.ends_with('^') || pattern.ends_with('$') {
                return None;
            }
            Some(call(
                "splitByRegexp",
                vec![Expression::string(pattern), s.clone()],
            ))
        }
        ("REGEXP_REPLACE", [s, pattern, replacement, flags @ ..]) if flags.len() <= 1 => {
            let (pattern, global) = regexp(text(pattern)?, flags, true)?;
            let replacement = replacement_text(text(replacement)?)?;
            Some(call(
                if global {
                    "replaceRegexpAll"
                } else {
                    "replaceRegexpOne"
                },
                vec![
                    s.clone(),
                    Expression::string(pattern),
                    Expression::string(replacement),
                ],
            ))
        }
        _ => None,
    }
}

fn split(s: &Expression, sep: &str) -> Expression {
    if sep.is_empty() {
        call("array", vec![s.clone()])
    } else {
        call("splitByString", vec![Expression::string(sep), s.clone()])
    }
}

fn characters(s: &Expression) -> Expression {
    call("extractAll", vec![s.clone(), Expression::string("(?s).")])
}

// PostgreSQL's last case and newline flag wins. Both engines default to dot
// matching newlines. RE2's multiline anchors are independent of dot matching.
fn regexp(pattern: &str, flags: &[Expression], replace: bool) -> Option<(String, bool)> {
    let flags = match flags {
        [] => "",
        [flag] => text(flag)?,
        _ => return None,
    };
    let (mut insensitive, mut global, mut quoted) = (false, false, false);
    let mut newline = "";
    for flag in flags.chars() {
        match flag {
            'i' | 'c' => insensitive = flag == 'i',
            'g' if replace => global = true,
            'q' => quoted = true,
            's' => newline = "",
            'n' | 'm' => newline = "(?m-s)",
            'p' => newline = "(?-s)",
            'w' => newline = "(?m)",
            _ => return None,
        }
    }
    let mut pattern = pattern;
    if !quoted {
        if let Some(literal) = pattern.strip_prefix("***=") {
            quoted = true;
            pattern = literal;
        } else {
            pattern = pattern.strip_prefix("***:").unwrap_or(pattern);
            if let Some(sensitive) = pattern.strip_prefix("(?c)") {
                insensitive = false;
                pattern = sensitive;
            }
        }
    }
    if pattern.is_empty() {
        return Some((String::new(), global));
    }
    let mut result = String::new();
    if insensitive {
        result.push_str("(?i)");
    }
    if quoted {
        for c in pattern.chars() {
            if r"\.^$|?*+()[]{}".contains(c) {
                result.push('\\');
            }
            result.push(c);
        }
    } else {
        // PostgreSQL also excludes newlines from negated bracket classes.
        if newline.contains("-s") && pattern.contains("[^") {
            return None;
        }
        result.push_str(newline);
        result.push_str(pattern);
    }
    Some((result, global))
}

fn replacement_text(replacement: &str) -> Option<String> {
    let mut out = String::new();
    let mut chars = replacement.chars();
    while let Some(c) = chars.next() {
        out.push(c);
        if c == '\\' {
            out.push(match chars.next()? {
                '&' => '0',
                c @ ('1'..='9' | '\\') => c,
                _ => return None,
            });
        }
    }
    Some(out)
}
