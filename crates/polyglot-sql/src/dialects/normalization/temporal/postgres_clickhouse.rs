//! PostgreSQL datetime templates with a direct ClickHouse equivalent.
use crate::expressions::*;

fn call(name: &str, args: Vec<Expression>) -> Expression {
    Expression::Function(Box::new(Function::new(name, args)))
}

pub(super) fn rewrite(f: &Function) -> Option<Expression> {
    let name = f.name.to_ascii_uppercase();
    if name == "TO_TIMESTAMP" && f.args.len() == 1 {
        // PostgreSQL takes seconds as a double, rounded to microseconds. Keep
        // the sign and fractional part, including before the Unix epoch.
        let seconds = call("toFloat64", vec![f.args[0].clone()]);
        let micros = call("multiply", vec![seconds, Expression::number(1_000_000)]);
        let rounded = call("toInt64", vec![call("roundBankers", vec![micros])]);
        return Some(call("fromUnixTimestamp64Micro", vec![rounded]));
    }
    if !matches!(name.as_str(), "TO_DATE" | "TO_TIMESTAMP" | "TO_CHAR") {
        return None;
    }
    let [value, Expression::Literal(mask)] = f.args.as_slice() else {
        return None;
    };
    let Literal::String(mask) = mask.as_ref() else {
        return None;
    };
    let formatting = name == "TO_CHAR";
    let mut template = convert(mask, formatting)?;
    let mut value = value.clone();
    if formatting {
        // The timestamp literal may already have become a second-precision
        // DateTime cast. Recover its input before %f would print six zeroes.
        if template.contains("%f") {
            if let Expression::Cast(c) = &value {
                let timestamp = matches!(
                    c.to,
                    DataType::Timestamp {
                        precision: None,
                        timezone: false
                    }
                ) || matches!(&c.to, DataType::Nullable { inner }
                        if matches!(inner.as_ref(), DataType::Custom { name } if name == "DateTime"));
                if timestamp {
                    value = call("toDateTime64", vec![c.this.clone(), Expression::number(6)]);
                }
            }
        }
        return Some(call(
            "formatDateTime",
            vec![value, Expression::string(template)],
        ));
    }
    // PostgreSQL accepts extra spaces between fields without the FX modifier.
    if template.contains(' ') && !mask.contains('"') {
        template = template
            .split_ascii_whitespace()
            .collect::<Vec<_>>()
            .join(" ");
        value = call(
            "replaceRegexpAll",
            vec![
                call("trimBoth", vec![value]),
                Expression::string(" +"),
                Expression::string(" "),
            ],
        );
    }
    let parsed = call("parseDateTime64", vec![value, Expression::string(template)]);
    Some(if name == "TO_DATE" {
        call("toDate32", vec![parsed])
    } else {
        parsed
    })
}

// Consume complete tokens, longest first. In particular MI is %i in ClickHouse,
// and adjacent tokens such as YYYYMMDD must not be interpreted as one word.
fn convert(mut mask: &str, formatting: bool) -> Option<String> {
    let mut result = String::new();
    let mut year = false;
    let mut field = false;
    let mut quoted = false;
    while !mask.is_empty() {
        let ch = mask.chars().next()?;
        if ch == '"' {
            quoted = !quoted;
            mask = &mask[1..];
            continue;
        }
        if ch == '\\' {
            return None;
        }
        if quoted || !ch.is_ascii_alphanumeric() {
            if ch == '%' {
                result.push('%');
            }
            result.push(ch);
            mask = &mask[ch.len_utf8()..];
            continue;
        }
        // SSSS and SSSSS mean seconds since midnight, not repeated SS.
        if mask
            .get(..4)
            .is_some_and(|s| s.eq_ignore_ascii_case("SSSS"))
        {
            return None;
        }
        let (token, spec) = [
            ("YYYY", "%Y"),
            ("HH24", "%H"),
            ("HH12", "%I"),
            ("IYYY", "%G"),
            ("DDD", "%j"),
            ("HH", "%I"),
            ("MM", "%m"),
            ("DD", "%d"),
            ("MI", "%i"),
            ("SS", "%S"),
            ("US", "%f"),
            ("MS", "%f"),
            ("AM", "%p"),
            ("PM", "%p"),
            ("YY", "%y"),
            ("IW", "%V"),
            ("ID", "%u"),
            ("Q", "%Q"),
        ]
        .into_iter()
        .find(|(token, _)| {
            mask.get(..token.len())
                .is_some_and(|s| s.eq_ignore_ascii_case(token))
        })?;
        // %f always writes six digits. The short-year pivots and ISO calendar
        // parsing rules differ, so only use these tokens in the safe direction.
        if (formatting && token == "MS")
            || (!formatting && matches!(token, "IYYY" | "ID" | "IW" | "YY" | "Q"))
            || (formatting && matches!(token, "AM" | "PM") && !mask.starts_with(token))
        {
            return None;
        }
        year |= token == "YYYY";
        field = true;
        result.push_str(spec);
        mask = &mask[token.len()..];
    }
    // Without a year the two engines use different default dates. A numeric
    // to_char template must also remain available to the numeric converter.
    (field && !quoted && (formatting || year)).then_some(result)
}
