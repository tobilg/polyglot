//! PostgreSQL datetime templates and time literals on ClickHouse.
use crate::expressions::*;

fn call(name: &str, args: Vec<Expression>) -> Expression {
    Expression::Function(Box::new(Function::new(name, args)))
}

pub(super) fn rewrite(f: &Function) -> Option<Expression> {
    let name = f.name.to_ascii_uppercase();
    if name == "DATE_PART" && !f.quoted && f.qualified_name.is_empty() {
        let [Expression::Literal(field), value] = f.args.as_slice() else {
            return None;
        };
        let Literal::String(field) = field.as_ref() else {
            return None;
        };
        let part = time_field(&DateTimeField::from_name(field), value)?;
        return Some(call("toFloat64", vec![part]));
    }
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

fn time_input(value: &Expression) -> Option<(&str, bool)> {
    Some(match value {
        Expression::Literal(lit) => match lit.as_ref() {
            Literal::Time(s) => (s, false),
            _ => return None,
        },
        Expression::Cast(c) => {
            let DataType::Time {
                precision: None,
                timezone,
            } = c.to
            else {
                return None;
            };
            let Expression::Literal(lit) = &c.this else {
                return None;
            };
            let Literal::String(s) = lit.as_ref() else {
                return None;
            };
            (s, timezone)
        }
        _ => return None,
    })
}

fn time_scale(e: &Expression) -> Option<&Expression> {
    let Expression::Function(f) = e else {
        return None;
    };
    if f.name != "toTime64" || f.quoted || !f.qualified_name.is_empty() || f.args.len() != 2 {
        return None;
    }
    Some(&f.args[1])
}

// TIME is a clock in PostgreSQL. Calendar fields have no effect, and the
// time portion wraps at midnight. ClickHouse Time64 can span multiple days.
fn shift_clock(clock: &Expression, interval: &Expression, subtract: bool) -> Option<Expression> {
    use super::{postgres_interval, DecomposeOutcome, MICROS_PER_DAY, MICROS_PER_SECOND};
    let scale = time_scale(clock)?;
    let DecomposeOutcome::Parsed(parts) = postgres_interval::decompose(interval) else {
        return None;
    };
    let delta = parts.value.micros % MICROS_PER_DAY;
    let delta = if subtract { -delta } else { delta }.rem_euclid(MICROS_PER_DAY);
    let n = Expression::number;
    let decimal = |v| call("toDecimal64", vec![v, n(6)]);
    let amount = format!(
        "{}.{:06}",
        delta / MICROS_PER_SECOND,
        delta % MICROS_PER_SECOND
    );
    let shifted = call(
        "plus",
        vec![decimal(clock.clone()), decimal(Expression::string(amount))],
    );
    let wrapped = call("positiveModulo", vec![shifted, decimal(n(86400))]);
    let scale = if delta % MICROS_PER_SECOND == 0 {
        scale.clone()
    } else {
        n(6)
    };
    Some(call("toTime64", vec![wrapped, scale]))
}

pub(super) fn local_time(value: &Expression) -> Option<Expression> {
    match value {
        Expression::Add(b) if matches!(b.left, Expression::Interval(_)) => {
            return shift_clock(&b.right, &b.left, false)
        }
        Expression::Add(b) => return shift_clock(&b.left, &b.right, false),
        Expression::Sub(b) => return shift_clock(&b.left, &b.right, true),
        _ => (),
    }
    let (s, false) = time_input(value)? else {
        return None;
    };
    let (clock, _) = time_literal(s.trim(), false)?;
    let scale = if clock.contains('.') { 6 } else { 0 };
    Some(call(
        "toTime64",
        vec![Expression::string(clock), Expression::number(scale)],
    ))
}

// PostgreSQL's TIME WITH TIME ZONE retains the wall clock and the numeric
// offset separately. Only EPOCH adjusts the clock, without wrapping at 24h.
pub(super) fn time_field(field: &DateTimeField, value: &Expression) -> Option<Expression> {
    use DateTimeField::*;
    let (time, offset) = match value {
        // A local time literal may already have been normalized by local_time.
        _ if time_scale(value).is_some() => (value.clone(), None),
        _ => {
            let (s, zoned) = time_input(value)?;
            let (clock, offset) = time_literal(s.trim(), zoned)?;
            let time = call(
                "toTime64",
                vec![Expression::string(clock), Expression::number(6)],
            );
            (time, zoned.then_some(offset))
        }
    };
    let field = match field {
        Custom(s) if s.eq_ignore_ascii_case("milliseconds") => &Millisecond,
        Custom(s) if s.eq_ignore_ascii_case("microseconds") => &Microsecond,
        other => other,
    };
    let n = Expression::number;
    let seconds = call("toDecimal64", vec![time, n(6)]);
    Some(match field {
        Timezone => n(offset?),
        TimezoneHour => n(offset? / 3600),
        TimezoneMinute => n(offset? / 60 % 60),
        Epoch if offset.unwrap_or(0) == 0 => seconds,
        Epoch => call("minus", vec![seconds, n(offset?)]),
        Hour => call("intDiv", vec![seconds, n(3600)]),
        Minute => call("modulo", vec![call("intDiv", vec![seconds, n(60)]), n(60)]),
        Second | Millisecond | Microsecond => {
            // Include the whole seconds in both fractional fields. The
            // operands of decimal modulo must have the same scale.
            let sec = call(
                "modulo",
                vec![seconds, call("toDecimal64", vec![n(60), n(6)])],
            );
            match field {
                Second => sec,
                Millisecond => call("multiply", vec![sec, n(1000)]),
                _ => call("multiply", vec![sec, n(1_000_000)]),
            }
        }
        _ => return None,
    })
}

fn time_literal(s: &str, zoned: bool) -> Option<(String, i64)> {
    fn pair(s: &str, limit: i64) -> Option<i64> {
        if s.len() != 2 || !s.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        s.parse().ok().filter(|n| *n <= limit)
    }
    // Ignore an optional ISO date only for fixed offsets. Validate it before
    // dropping it so that invalid dates cannot silently become valid times.
    let s = if s.as_bytes().get(4) == Some(&b'-') {
        let (date, time) = s.split_once(' ')?;
        let (year, md) = date.split_once('-')?;
        let (month, day) = md.split_once('-')?;
        if year.len() != 4 || !year.bytes().all(|c| c.is_ascii_digit()) || year == "0000" {
            return None;
        }
        let y = year.parse::<u32>().ok()?;
        let days = match pair(month, 12)? {
            0 => return None,
            2 if y % 400 == 0 || (y % 4 == 0 && y % 100 != 0) => 29,
            2 => 28,
            4 | 6 | 9 | 11 => 30,
            _ => 31,
        };
        if pair(day, days)? == 0 {
            return None;
        }
        time
    } else {
        s
    };
    // PostgreSQL ignores an explicit numeric offset on TIME WITHOUT TIME ZONE.
    let (clock, offset) = if let Some(i) = s.find(['+', '-']) {
        let (clock, zone) = s.split_at(i);
        let (hour, minute) = zone[1..].split_once(':').unwrap_or((&zone[1..], "00"));
        let sign = if zone.starts_with('-') { -1 } else { 1 };
        (
            clock.trim_end(),
            sign * (pair(hour, 15)? * 3600 + pair(minute, 59)? * 60),
        )
    } else if let Some(clock) = s.strip_suffix(" UTC") {
        (clock, 0)
    } else if !zoned {
        (s, 0)
    } else {
        return None;
    };
    let clock = clock.strip_prefix('T').unwrap_or(clock);
    // Also accept ISO basic HHMMSS[.ffffff].
    let expanded;
    let clock = if clock
        .as_bytes()
        .get(..6)
        .is_some_and(|b| b.iter().all(u8::is_ascii_digit))
    {
        expanded = format!("{}:{}:{}", &clock[..2], &clock[2..4], &clock[4..]);
        &expanded
    } else {
        clock
    };
    let (hour, rest) = clock.split_once(':')?;
    let (minute, sec) = rest.split_once(':').unwrap_or((rest, "00"));
    let (second, fraction) = sec.split_once('.').unwrap_or((sec, ""));
    let h = pair(hour, 24)?;
    let m = pair(minute, 59)?;
    let s = pair(second, 59)?;
    if sec.ends_with('.')
        || fraction.len() > 6
        || !fraction.bytes().all(|b| b.is_ascii_digit())
        || (h == 24 && (m != 0 || s != 0 || fraction.bytes().any(|b| b != b'0')))
    {
        return None;
    }
    // ClickHouse reads a two-part clock as MM:SS, PostgreSQL as HH:MM.
    Some((format!("{hour}:{minute}:{sec}"), offset))
}
