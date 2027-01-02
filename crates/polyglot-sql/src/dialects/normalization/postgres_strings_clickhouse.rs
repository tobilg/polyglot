//! PostgreSQL string splitting and regular expressions on ClickHouse.
use crate::expressions::*;

fn call(name: &str, args: Vec<Expression>) -> Expression {
    Expression::Function(Box::new(Function::new(name, args)))
}

fn text(e: &Expression) -> Option<&str> {
    if let Expression::Literal(l) = e {
        match l.as_ref() {
            Literal::String(s) => return Some(s),
            Literal::DollarString(s) => {
                return Some(s.split_once('\0').map_or(s.as_str(), |(_, v)| v))
            }
            _ => (),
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
        ("REGEXP_COUNT", [s, pattern, args @ ..]) if args.len() <= 2 => {
            let (input, pattern) = search(s, pattern, args.first(), args.get(1))?;
            Some(call(
                "countMatches",
                vec![input, Expression::string(pattern)],
            ))
        }
        ("REGEXP_SUBSTR", [s, pattern, args @ ..]) if args.len() <= 4 => {
            let (input, pattern) = search(s, pattern, args.first(), args.get(2))?;
            let occurrence = index(args.get(1), 1)?;
            let group = index(args.get(3), 0)?;
            if occurrence == 0 {
                return None;
            }
            Some(extract(input, pattern, occurrence, group))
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
        ("REGEXP_REPLACE", [s, pat, repl, args @ ..])
            if !f.quoted
                && f.qualified_name.is_empty()
                && args.len() <= 3
                && !args.is_empty()
                && (args.len() > 1
                    || matches!(&args[0], Expression::Null(_))
                    || index(args.first(), 1).is_some()) =>
        {
            if f.args.iter().any(|e| matches!(e, Expression::Null(_))) {
                return Some(Expression::Null(Null));
            }
            replace_from(s, text(pat)?, text(repl)?, args)
        }
        ("REGEXP_REPLACE", [s, pattern, replacement, flags @ ..]) if flags.len() <= 1 => {
            let (pattern, global) = regexp(text(pattern)?, flags, true)?;
            let replacement = text(replacement)?;
            if pattern.is_empty() {
                // An empty match has no captures. Insert once before the
                // first character, or at every UTF-8 boundary including EOF.
                let mut literal = String::new();
                let mut chars = replacement.chars();
                while let Some(c) = chars.next() {
                    if c == '\\' {
                        match chars.next()? {
                            '&' | '1'..='9' => continue,
                            '\\' => (),
                            _ => return None,
                        }
                    }
                    literal.push(c);
                }
                let sep = Expression::string(literal);
                if !global {
                    return Some(call("concat", vec![sep, s.clone()]));
                }
                let parts = call("arrayPushBack", vec![characters(s), Expression::string("")]);
                let joined = call("arrayStringConcat", vec![parts, sep.clone()]);
                let result = call("concat", vec![sep, joined]);
                return match s {
                    Expression::Null(_) => Some(s.clone()),
                    Expression::Literal(_) => Some(result),
                    Expression::Column(_) => Some(call(
                        "if",
                        vec![
                            call("isNull", vec![s.clone()]),
                            Expression::Null(Null),
                            result,
                        ],
                    )),
                    _ => None,
                };
            }
            let replacement = replacement_text(replacement)?;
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

// PostgreSQL 15 added a one-based character start and an optional occurrence.
// An explicit occurrence overrides 'g', with zero meaning all matches.
fn replace_from(
    s: &Expression,
    raw: &str,
    replacement: &str,
    args: &[Expression],
) -> Option<Expression> {
    let start = index(args.first(), 1)?;
    let occurrence = index(args.get(1), 1)?;
    // Splitting the input must not move an anchor or introduce a new
    // zero-width match. Only repeat literal inputs or column references.
    if start == 0
        || raw.is_empty()
        || raw.contains(['^', '$', '?', '*', '{', '}', '\\'])
        || raw.contains("()")
        || !matches!(s, Expression::Literal(_) | Expression::Column(_))
    {
        return None;
    }
    let (pattern, _) = regexp(raw, args.get(2..).unwrap_or_default(), true)?;
    if pattern.is_empty() {
        return None;
    }
    let replacement = Expression::string(replacement_text(replacement)?);
    let n = Expression::number;
    let suffix = if start == 1 {
        s.clone()
    } else {
        call("substringUTF8", vec![s.clone(), n(start)])
    };
    let replace = |input| {
        call(
            if occurrence == 0 {
                "replaceRegexpAll"
            } else {
                "replaceRegexpOne"
            },
            vec![input, Expression::string(&pattern), replacement.clone()],
        )
    };
    let result = if occurrence <= 1 {
        replace(suffix)
    } else {
        // regexpPosition returns a byte index. Keep both slices in bytes,
        // and use the end of the string if the requested match is absent.
        // Unlike replaceRegexpOne, regexpPosition defaults to dot excluding LF.
        let pos = call(
            "regexpPosition",
            vec![
                suffix.clone(),
                Expression::string(format!("(?s){pattern}")),
                n(1),
                n(occurrence),
            ],
        );
        let end = call("plus", vec![call("length", vec![suffix.clone()]), n(1)]);
        let pos = call("ifNull", vec![call("nullIf", vec![pos, n(0)]), end]);
        let prefix = call(
            "substring",
            vec![suffix.clone(), n(1), call("minus", vec![pos.clone(), n(1)])],
        );
        let tail = call("substring", vec![suffix, pos]);
        call("concat", vec![prefix, replace(tail)])
    };
    if start == 1 {
        return Some(result);
    }
    let prefix = call("substringUTF8", vec![s.clone(), n(1), n(start - 1)]);
    Some(call("concat", vec![prefix, result]))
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
        // POSIX picks the longest match, RE2 the first. Reorder only
        // plain literals. Anchors have zero width and equal-length
        // captures can keep their order (and group numbers).
        if replace && pattern.contains('|') {
            let literal = |s: &str| !s.is_empty() && s.bytes().all(|c| c.is_ascii_alphanumeric());
            let mut parts: Vec<_> = pattern.split('|').collect();
            if parts.iter().all(|s| literal(s)) {
                parts.sort_by_key(|s| std::cmp::Reverse(s.len()));
                result.push_str(newline);
                result.push_str(&parts.join("|"));
                return Some((result, global));
            }
            let anchors = parts.iter().all(|s| matches!(*s, "^" | "$"));
            let captures = parts.iter().all(|s| {
                s.len() == parts[0].len()
                    && s.strip_prefix('(')
                        .and_then(|s| s.strip_suffix(')'))
                        .is_some_and(literal)
            });
            if !anchors && !captures {
                return None;
            }
        }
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

fn index(e: Option<&Expression>, default: i64) -> Option<i64> {
    let Some(e) = e else {
        return Some(default);
    };
    let Expression::Literal(lit) = e else {
        return None;
    };
    let Literal::Number(n) = lit.as_ref() else {
        return None;
    };
    n.parse::<i32>().ok().filter(|n| *n >= 0).map(i64::from)
}

// The occurrence functions advance differently on zero-width matches. Keep
// a consuming subset with no optional groups, alternation or assertions.
// Restrict escapes to literal punctuation: character classes such as \w
// depend on the PostgreSQL locale, and RE2 doesn't implement backreferences.
fn search(
    input: &Expression,
    pattern: &Expression,
    start: Option<&Expression>,
    flags: Option<&Expression>,
) -> Option<(Expression, String)> {
    let start = index(start, 1)?;
    let raw = text(pattern)?;
    if start == 0
        || raw.is_empty()
        || raw.contains(['*', '?', '{', '}', '|', '^', '$'])
        || raw.contains("()")
    {
        return None;
    }
    let mut chars = raw.chars();
    while let Some(c) = chars.next() {
        if c == '\\' && !chars.next()?.is_ascii_punctuation() {
            return None;
        }
    }
    if let Some(flag) = flags {
        if !text(flag)?.chars().all(|c| matches!(c, 'i' | 'c')) {
            return None;
        }
    }
    let (pattern, _) = regexp(
        raw,
        flags.map(std::slice::from_ref).unwrap_or_default(),
        false,
    )?;
    let input = if start == 1 {
        input.clone()
    } else {
        call(
            "substringUTF8",
            vec![input.clone(), Expression::number(start)],
        )
    };
    Some((input, pattern))
}

fn extract(input: Expression, pattern: String, occurrence: i64, group: i64) -> Expression {
    let occurrence = Expression::number(occurrence);
    if group <= 1 {
        // Both PostgreSQL group 1 and extractAll return the whole match
        // when the pattern contains no captures. Group 0 always needs it.
        let pattern = if group == 0 {
            format!("({pattern})")
        } else {
            pattern
        };
        let all = call("extractAll", vec![input, Expression::string(pattern)]);
        call("arrayElementOrNull", vec![all, occurrence])
    } else {
        // Supply a capture even when the user requests a group that does not exist.
        let rows = call(
            "extractAllGroupsVertical",
            vec![input, Expression::string(format!("({pattern})"))],
        );
        let row = call("arrayElement", vec![rows, occurrence]);
        call(
            "arrayElementOrNull",
            vec![row, Expression::number(group + 1)],
        )
    }
}

pub(super) fn substring(f: &SubstringFunc) -> Option<Expression> {
    if f.length.is_some() {
        return None;
    }
    let (input, pattern) = search(&f.this, &f.start, None, None)?;
    Some(extract(input, pattern, 1, 1))
}
