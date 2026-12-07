//! MySQL DATE_FORMAT patterns must be translated for PostgreSQL TO_CHAR.
use polyglot_sql::{transpile, DialectType};

fn mysql_to_postgres(sql: &str) -> String {
    transpile(sql, DialectType::MySQL, DialectType::PostgreSQL)
        .unwrap()
        .remove(0)
}

#[test]
fn mysql_date_format_to_postgres_to_char() {
    assert_eq!(
        mysql_to_postgres("SELECT DATE_FORMAT(created_at, '%Y-%m') FROM orders"),
        "SELECT TO_CHAR(created_at, 'YYYY-MM') FROM orders"
    );
    assert_eq!(
        mysql_to_postgres("SELECT DATE_FORMAT(created_at, '%Y-%m-%d %H:%i:%s') FROM orders"),
        "SELECT TO_CHAR(created_at, 'YYYY-MM-DD HH24:MI:SS') FROM orders"
    );
    assert_eq!(
        mysql_to_postgres("SELECT DATE_FORMAT(created_at, '%b %e, %Y') FROM orders"),
        "SELECT TO_CHAR(created_at, 'TMMon FMDD, YYYY') FROM orders"
    );
}

#[test]
fn target_templates_preserve_literal_text_and_directives() {
    for target in [
        DialectType::PostgreSQL,
        DialectType::Redshift,
        DialectType::Materialize,
    ] {
        let sql = "SELECT DATE_FORMAT(ts, 'Year %Y o''clock %% %r %x-%v %b %e') FROM t";
        let out = transpile(sql, DialectType::MySQL, target).unwrap();
        polyglot_sql::parse_one(&out[0], target).unwrap();
        let month = if target == DialectType::PostgreSQL {
            "TMMon"
        } else {
            "Mon"
        };
        assert!(
            out[0].contains(&format!(
                r#""Year" YYYY "o"''"clock" % HH12:MI:SS AM IYYY-IW {month} FMDD"#
            )),
            "{out:?}"
        );
        assert!(transpile(
            "SELECT DATE_FORMAT(ts, '%U') FROM t",
            DialectType::MySQL,
            target
        )
        .is_err());
    }
}
