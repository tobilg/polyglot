use polyglot_sql::{transpile, DialectType};

fn pg(sql: &str) -> String {
    transpile(sql, DialectType::PostgreSQL, DialectType::ClickHouse)
        .unwrap()
        .join("; ")
}

#[test]
fn text_positions_and_lengths_count_code_points() {
    assert_eq!(
        pg("SELECT position('猫' IN '🐈猫'), length('café'), reverse('世界')"),
        "SELECT positionUTF8('🐈猫', '猫'), lengthUTF8('café'), reverseUTF8('世界')"
    );
    assert_eq!(
        pg("SELECT LEFT(s, -1), RIGHT(s, 1)"),
        "SELECT leftUTF8(s, -1), rightUTF8(s, 1)"
    );
    assert_eq!(
        pg("SELECT bit_length('🐈'), length(s)"),
        "SELECT multiply(length('🐈'), 8), LENGTH(s)"
    );
}

#[test]
fn bit_positions_keep_leading_zeroes() {
    assert_eq!(
        pg("SELECT position(B'10' IN B'00010'), position(B'' IN B'')"),
        "SELECT position('00010', '10'), 0"
    );
    assert_eq!(
        pg("SELECT length(B'001'), bit_length(X'0F'), length('01'::varbit)"),
        "SELECT length('001'), length('00001111'), length('01')"
    );
}

#[test]
fn clip_slices_to_the_start_instead_of_counting_backwards() {
    assert_eq!(
        pg("SELECT substr('世界', -1, 3), substring('abc' FROM 0), substr('xy', -9, 1)"),
        "SELECT substringUTF8('世界', 1, 1), substringUTF8('abc', 1), substringUTF8('xy', 1, 0)"
    );
    assert!(!pg(
        "SELECT substring('x'::bytea FROM 2), substring('test' FROM 't.+'), substring(s, i, n)"
    )
    .contains("substringUTF8"));
}

#[test]
fn a_character_position_is_also_a_character_offset() {
    assert_eq!(
        pg("SELECT substr('héllo', strpos('héllo', 'l'))"),
        "SELECT substringUTF8('héllo', clamp(positionUTF8('héllo', 'l'), 1, 2147483647))"
    );
}
