use ldrs::error::{RunError, Shutdown};
use ldrs::ldrs_config::{execute_configs, infer_env_type, parse_tables};
use ldrs::results::Results;
use ldrs_postgres::create_connection;
use ldrs_test_fixtures::data_url;
use tokio_postgres::Client;

const PG_URL: &str = "postgres://postgres:postgres@localhost:5432/postgres?sslmode=disable";

/// Run a config against the test file source and Postgres.
async fn run(config: &str) -> Result<(), RunError> {
    let ldrs_env = vec![
        ("LDRS_SRC".to_string(), data_url()),
        ("LDRS_DEST".to_string(), PG_URL.to_string()),
    ];
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let ex = execute_configs(
        parse_tables(
            &serde_yaml::from_str(config).unwrap(),
            infer_env_type("LDRS_SRC", &ldrs_env),
        )
        .unwrap(),
        None,
        &ldrs_env,
        rt.handle(),
        &Results::default(),
        &Shutdown::default(),
    )
    .await;
    tokio::runtime::Handle::current().spawn_blocking(move || drop(rt));
    ex
}

async fn assert_no_staging(client: &Client, schema: &str, table: &str) {
    let staged: i64 = client
        .query_one(
            "SELECT count(*) FROM information_schema.tables \
             WHERE table_schema = $1 AND table_name ~ ('^' || $2 || '_[0-9a-f]{32}$')",
            &[&schema, &table],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(staged, 0, "staging table left behind in '{schema}'");
}

async fn count_rows(client: &Client, table: &str) -> i64 {
    client
        .query_one(&format!("SELECT count(*) FROM {table}"), &[])
        .await
        .unwrap()
        .get(0)
}

const TEST_CASES: &[&str] = &[
    "
src: file
destinations:
  - dest: pg.drop_replace
    connections: 1
    post_sql: create unique index if not exists unique_id_idx on {{ name }} (unique_id);

tables:
  - name: public_test.users
    filename: public.users/public.users.snappy.parquet
",
    // test the defaults
    "
src: file
src_defaults:
  filename: public.users/public.{{ table_of name }}.snappy.parquet
destinations:
  - dest: pg.drop_replace
    connections: 1
    post_sql: create unique index if not exists unique_id_idx on {{ name }} (unique_id);

tables:
- name: public_test.users
",
    // test without a top-level src or destinations to see if the defaults work
    "
tables:
  - name: public_test.users
    filename: public.users/public.users.snappy.parquet
    destinations:
      - dest: pg.drop_replace
        connections: 1
        post_sql: create unique index if not exists unique_id_idx on {{ name }} (unique_id);
",
    // now test truncate insert
    "
tables:
  - name: public_test.users
    filename: public.users/public.users.snappy.parquet
    destinations:
      - dest: pg.truncate_insert
        connections: 1
        post_sql: create unique index if not exists unique_id_idx on {{ name }} (unique_id);
",
    // delete_insert against a table-scoped param
    "
tables:
  - name: public_test.users
    filename: public.users/public.users.snappy.parquet
    destinations:
      - dest: pg.delete_insert
        connections: 1
        delete_keys: [created]
",
    // test the general LDRS_PARAM_<COL> fallback: `name` has no table-scoped var set,
    // only LDRS_PARAM_NAME, so resolution falls through to the general form.
    "
tables:
  - name: public_test.users
    filename: public.users/public.users.snappy.parquet
    destinations:
      - dest: pg.delete_insert
        connections: 1
        delete_keys: [name]
",
    "
tables:
  - name: public_test.users
    filename: public.users/public.users.snappy.parquet
    destinations:
      - dest: pg.merge
        connections: 1
        merge_keys: [unique_id]
",
];

#[tokio::test]
#[test_log::test]
async fn test_postgres_file_drop() {
    for connections in [1, 3] {
        file_drop(connections).await;
    }
}

async fn file_drop(connections: u16) {
    let file_url = data_url();
    let pg_role_url = "postgres://postgres:postgres@localhost:5432/postgres?sslmode=disable&options= -c role=test_role";
    let ldrs_env = vec![
        ("LDRS_SRC".to_string(), file_url.to_string()),
        ("LDRS_DEST".to_string(), pg_role_url.to_string()),
        (
            "LDRS_PARAM_PUBLIC_TEST_USERS_CREATED".to_string(),
            "2024-10-08T17:22:00".to_string(),
        ),
        ("LDRS_PARAM_NAME".to_string(), "John Doe".to_string()),
    ];

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();

    let pg_url = "postgres://postgres:postgres@localhost:5432/postgres?sslmode=disable";
    for config in TEST_CASES {
        let config = config.replace("connections: 1", &format!("connections: {connections}"));
        let client = create_connection(pg_url).await.unwrap();
        let _ = client
            .batch_execute("DROP SCHEMA IF EXISTS public_test CASCADE")
            .await;
        let ex = execute_configs(
            parse_tables(
                &serde_yaml::from_str(&config).unwrap(),
                infer_env_type("LDRS_SRC", &ldrs_env),
            )
            .unwrap(),
            None,
            &ldrs_env,
            rt.handle(),
            &Results::default(),
            &Shutdown::default(),
        )
        .await;
        assert_eq!(ex.is_ok(), true);

        let users = client
            .query("SELECT * FROM public_test.users", &[])
            .await
            .unwrap();
        assert_eq!(users.len(), 2);

        // ensure table is owned by test_role, which should be set from the url
        let owner_query = "
                   SELECT tableowner
                   FROM pg_tables
                   WHERE schemaname = 'public_test' AND tablename = 'users'
               ";
        let owner_row = client.query_one(owner_query, &[]).await.unwrap();
        let owner: String = owner_row.get(0);
        assert_eq!(owner, "test_role", "Table should be owned by test_role");
        assert_no_staging(&client, "public_test", "users").await;
    }
    tokio::runtime::Handle::current().spawn_blocking(move || drop(rt));
}

#[tokio::test]
async fn test_postgres_env_role() {
    let config = "
src: file
destinations:
  - dest: pg.drop_replace
tables:
  - name: public_test.users
    filename: public.users/public.users.snappy.parquet
      ";
    let file_url = data_url();
    let pg_url = "postgres://postgres:postgres@localhost:5432/postgres?sslmode=disable";
    let ldrs_env = vec![
        ("LDRS_SRC".to_string(), file_url.to_string()),
        ("LDRS_DEST".to_string(), pg_url.to_string()),
        (
            "LDRS_PARAM_DEL_P1_TIMESTAMP".to_string(),
            "2024-10-08T17:22:00".to_string(),
        ),
        ("LDRS_PG_ROLE".to_string(), "non_existent_role".to_string()),
    ];
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let ex = execute_configs(
        parse_tables(
            &serde_yaml::from_str(&config).unwrap(),
            infer_env_type("LDRS_SRC", &ldrs_env),
        )
        .unwrap(),
        None,
        &ldrs_env,
        rt.handle(),
        &Results::default(),
        &Shutdown::default(),
    )
    .await;
    let ex_err = ex.expect_err("an unknown role must fail the run");
    assert_eq!(ex_err.code(), 1, "got: {ex_err}");
    tokio::runtime::Handle::current().spawn_blocking(move || drop(rt));
}

#[tokio::test]
#[test_log::test]
async fn test_postgres_all_parquets() {
    for connections in [1, 3] {
        all_parquets(connections).await;
    }
}

async fn all_parquets(connections: u16) {
    let file_url = data_url();
    let pg_url = "postgres://postgres:postgres@localhost:5432/postgres?sslmode=disable";
    let ldrs_env = vec![
        ("LDRS_SRC".to_string(), file_url),
        ("LDRS_DEST".to_string(), pg_url.to_string()),
    ];

    let config = "
src: file
destinations:
  - dest: pg.drop_replace
    connections: 1

tables:
  - name: public_test_all.users
    filename: public.users/public.users.snappy.parquet
    destinations:
      - dest: pg.drop_replace
        connections: 1
        target: public_test_all.renamed
  - name: public_test_all.strings
    filename: public.string_values/public.strings.snappy.parquet
  - name: public_test_all.numbers
    filename: public.numbers/public.numbers.snappy.parquet
";

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();

    let client = create_connection(pg_url).await.unwrap();
    let _ = client
        .batch_execute("DROP SCHEMA IF EXISTS public_test_all CASCADE")
        .await;
    let _ = client.batch_execute("CREATE SCHEMA public_test_all").await;

    let ex = execute_configs(
        parse_tables(
            &serde_yaml::from_str(
                &config.replace("connections: 1", &format!("connections: {connections}")),
            )
            .unwrap(),
            infer_env_type("LDRS_SRC", &ldrs_env),
        )
        .unwrap(),
        None,
        &ldrs_env,
        rt.handle(),
        &Results::default(),
        &Shutdown::default(),
    )
    .await;
    assert!(ex.is_ok(), "ldrs exec should succeed: {:?}", ex.err());

    for table in ["strings", "numbers"] {
        let rows = client
            .query(&format!("SELECT * FROM public_test_all.{}", table), &[])
            .await
            .unwrap();
        assert!(
            !rows.is_empty(),
            "public_test_all.{} should have rows after load",
            table
        );
    }

    // `users` was given an explicit `target`, so it lands at `renamed`, not at its `name`.
    let renamed = client
        .query("SELECT * FROM public_test_all.renamed", &[])
        .await
        .unwrap();
    assert!(
        !renamed.is_empty(),
        "users data should land at its target table `renamed`"
    );
    let untargeted: bool = client
        .query_one(
            "SELECT EXISTS (SELECT 1 FROM information_schema.tables \
             WHERE table_schema = 'public_test_all' AND table_name = 'users')",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert!(
        !untargeted,
        "no table should be created at the un-targeted name `users`"
    );

    // JSONB round-trip value checks. PG operators (->>, jsonb_typeof) reject
    // malformed JSONB, so these double as wire-format validation.
    let empty_type: String = client
        .query_one(
            "SELECT jsonb_typeof(jsonb_value) FROM public_test_all.strings \
             WHERE varchar_value = 'a'",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(
        empty_type, "object",
        "empty jsonb '{{}}' should be an object"
    );

    let nested_value: String = client
        .query_one(
            "SELECT jsonb_value->>'key' FROM public_test_all.strings \
             WHERE varchar_value = 'b'",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(nested_value, "value", "jsonb key extraction round-trip");

    // Numeric round-trip value checks. Cast to text so assertions are type-neutral
    for (smallint, expected_decimal) in [
        (3i32, "3.000000000000000"),
        (0, "468797.177024568000000"),
        (32767, "507531.111989867000000"),
    ] {
        let actual: String = client
            .query_one(
                "SELECT decimal_value::text FROM public_test_all.numbers \
                 WHERE smallint_value = $1",
                &[&smallint],
            )
            .await
            .unwrap()
            .get(0);
        assert_eq!(
            actual, expected_decimal,
            "decimal round-trip for smallint_value={}",
            smallint
        );
    }

    tokio::runtime::Handle::current().spawn_blocking(move || drop(rt));
}

#[tokio::test]
#[test_log::test]
async fn test_postgres_numeric_edge_cases() {
    let file_url = data_url();
    let pg_url = "postgres://postgres:postgres@localhost:5432/postgres?sslmode=disable";
    let ldrs_env = vec![
        ("LDRS_SRC".to_string(), file_url),
        ("LDRS_DEST".to_string(), pg_url.to_string()),
    ];

    let config = "
src: file
destinations:
  - dest: pg.drop_replace

tables:
  - name: public_test_edge.numbers_edge
    filename: public.numbers_edge/numbers_edge.snappy.parquet
";

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();

    let client = create_connection(pg_url).await.unwrap();
    let _ = client
        .batch_execute("DROP SCHEMA IF EXISTS public_test_edge CASCADE")
        .await;
    let _ = client.batch_execute("CREATE SCHEMA public_test_edge").await;

    let ex = execute_configs(
        parse_tables(
            &serde_yaml::from_str(&config).unwrap(),
            infer_env_type("LDRS_SRC", &ldrs_env),
        )
        .unwrap(),
        None,
        &ldrs_env,
        rt.handle(),
        &Results::default(),
        &Shutdown::default(),
    )
    .await;
    assert!(ex.is_ok(), "ldrs exec should succeed: {:?}", ex.err());

    // Edge cases covering PgFixedNumeric branches not exercised by the main fixture:
    //   id=1 → zero (ndigits=0 fast path)
    //   id=2 → negative, multi-group fractional
    //   id=3 → value < 1 (negative weight)
    //   id=4 → negative AND value < 1
    for (id, expected) in [
        (1i32, "0.000000000000000"),
        (2, "-123.456789012345000"),
        (3, "0.000000000000005"),
        (4, "-0.123456789012345"),
    ] {
        let actual: String = client
            .query_one(
                "SELECT decimal_value::text FROM public_test_edge.numbers_edge \
                 WHERE id = $1",
                &[&id],
            )
            .await
            .unwrap()
            .get(0);
        assert_eq!(
            actual, expected,
            "decimal edge-case round-trip for id={}",
            id
        );
    }

    tokio::runtime::Handle::current().spawn_blocking(move || drop(rt));
}

#[tokio::test]
#[test_log::test]
async fn test_postgres_rollback_on_post_sql_failure() {
    let file_url = data_url();
    let pg_url = "postgres://postgres:postgres@localhost:5432/postgres?sslmode=disable";
    let ldrs_env = vec![
        ("LDRS_SRC".to_string(), file_url),
        ("LDRS_DEST".to_string(), pg_url.to_string()),
    ];

    let config = "
src: file

tables:
  - name: public_test_fail.users
    filename: public.users/public.users.snappy.parquet
    destinations:
      - dest: pg.drop_replace
        post_sql: this is not valid sql;
";

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();

    let client = create_connection(pg_url).await.unwrap();
    let _ = client
        .batch_execute("DROP SCHEMA IF EXISTS public_test_fail CASCADE")
        .await;

    let ex = execute_configs(
        parse_tables(
            &serde_yaml::from_str(&config).unwrap(),
            infer_env_type("LDRS_SRC", &ldrs_env),
        )
        .unwrap(),
        None,
        &ldrs_env,
        rt.handle(),
        &Results::default(),
        &Shutdown::default(),
    )
    .await;
    assert!(ex.is_err(), "load should fail on the invalid post_sql");

    let exists: bool = client
        .query_one(
            "SELECT EXISTS (SELECT 1 FROM information_schema.tables \
             WHERE table_schema = 'public_test_fail' AND table_name = 'users')",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert!(!exists, "table must not exist after rollback");
    assert_no_staging(&client, "public_test_fail", "users").await;

    tokio::runtime::Handle::current().spawn_blocking(move || drop(rt));
}

#[tokio::test]
#[test_log::test]
async fn test_postgres_templated_target() {
    // The per-tenant path: one config, a runtime `LDRS_TEMPL_TENANT`, and a `target` that weaves
    // it into the landing table via helpers. Renders to `public_test_tenant.acme_users`.
    let file_url = data_url();
    let pg_url = "postgres://postgres:postgres@localhost:5432/postgres?sslmode=disable";
    let ldrs_env = vec![
        ("LDRS_SRC".to_string(), file_url),
        ("LDRS_DEST".to_string(), pg_url.to_string()),
        ("LDRS_TEMPL_TENANT".to_string(), "acme".to_string()),
    ];

    let config = "
src: file

tables:
  - name: public_test_tenant.users
    filename: public.users/public.users.snappy.parquet
    destinations:
      - dest: pg.drop_replace
        target: \"public_test_tenant.{{ tenant }}_{{ table_of name }}\"
";

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();

    let client = create_connection(pg_url).await.unwrap();
    let _ = client
        .batch_execute("DROP SCHEMA IF EXISTS public_test_tenant CASCADE")
        .await;

    let ex = execute_configs(
        parse_tables(
            &serde_yaml::from_str(&config).unwrap(),
            infer_env_type("LDRS_SRC", &ldrs_env),
        )
        .unwrap(),
        None,
        &ldrs_env,
        rt.handle(),
        &Results::default(),
        &Shutdown::default(),
    )
    .await;
    assert!(ex.is_ok(), "ldrs exec should succeed: {:?}", ex.err());

    let rows = client
        .query("SELECT * FROM public_test_tenant.acme_users", &[])
        .await
        .unwrap();
    assert_eq!(
        rows.len(),
        2,
        "data should land at the templated target table"
    );

    tokio::runtime::Handle::current().spawn_blocking(move || drop(rt));
}

/// A startup-packet role survives `RecyclingMethod::Clean`: `SET SESSION AUTHORIZATION DEFAULT`
/// clears `role`, then `RESET ALL` restores it to the startup value.
#[tokio::test]
#[test_log::test]
async fn a_connection_level_role_survives_pool_recycling() {
    let url = "postgres://postgres:postgres@localhost:5432/postgres\
               ?sslmode=disable&options=-c%20role%3Dtest_role";
    let pool = ldrs_postgres::build_pg_pool(url, 1).unwrap();
    let role_now = |client: deadpool_postgres::Object| async move {
        let row = client
            .query_one("SELECT current_role::text", &[])
            .await
            .unwrap();
        row.get::<_, String>(0)
    };

    assert_eq!(
        role_now(pool.get().await.unwrap()).await,
        "test_role",
        "a fresh connection carries the startup-packet role"
    );
    assert_eq!(
        role_now(pool.get().await.unwrap()).await,
        "test_role",
        "and RESET ALL restores it on recycle"
    );
}

/// The supported spelling of the role: libpq's own `options=-c role=`, read off the URL and applied
/// with `SET LOCAL ROLE` per transaction. Ownership of the created table is what proves it applied.
#[tokio::test]
#[test_log::test]
async fn a_role_in_libpq_options_owns_what_the_load_creates() {
    let dest = "postgres://postgres:postgres@localhost:5432/postgres\
                ?sslmode=disable&options=-c%20role%3Dtest_role";
    let admin = "postgres://postgres:postgres@localhost:5432/postgres?sslmode=disable";
    let ldrs_env = vec![
        ("LDRS_SRC".to_string(), data_url()),
        ("LDRS_DEST".to_string(), dest.to_string()),
    ];
    let config = "
src: file
destinations:
  - dest: pg.drop_replace

tables:
  - name: public_test_role.users
    filename: public.users/public.users.snappy.parquet
";

    let client = create_connection(admin).await.unwrap();
    let _ = client
        .batch_execute("DROP SCHEMA IF EXISTS public_test_role CASCADE")
        .await;

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    execute_configs(
        parse_tables(
            &serde_yaml::from_str(config).unwrap(),
            infer_env_type("LDRS_SRC", &ldrs_env),
        )
        .unwrap(),
        None,
        &ldrs_env,
        rt.handle(),
        &Results::default(),
        &Shutdown::default(),
    )
    .await
    .unwrap();
    tokio::runtime::Handle::current().spawn_blocking(move || drop(rt));

    let owner: String = client
        .query_one(
            "SELECT tableowner FROM pg_tables WHERE schemaname = 'public_test_role' AND tablename = 'users'",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(
        owner, "test_role",
        "the load ran as the role from `options`"
    );

    let _ = client
        .batch_execute("DROP SCHEMA IF EXISTS public_test_role CASCADE")
        .await;
}

#[tokio::test]
#[test_log::test]
async fn date_and_small_int_columns_round_trip() {
    let pg_url = "postgres://postgres:postgres@localhost:5432/postgres?sslmode=disable";
    let ldrs_env = vec![("LDRS_DEST".to_string(), pg_url.to_string())];
    let config = "
src: duckdb.query
destinations:
  - dest: pg.drop_replace

tables:
  - name: public_test_dates.dated
    sql: |
      SELECT
        i::INTEGER AS id,
        CASE i WHEN 0 THEN DATE '2024-06-01' WHEN 1 THEN DATE '1969-12-31' END AS c_date,
        CASE i WHEN 0 THEN 32767::SMALLINT WHEN 1 THEN (-32768)::SMALLINT END AS c_smallint,
        CASE i WHEN 0 THEN 127::TINYINT WHEN 1 THEN (-128)::TINYINT END AS c_tinyint
      FROM range(3) t(i)
      ORDER BY i
";

    let client = create_connection(pg_url).await.unwrap();
    let _ = client
        .batch_execute("DROP SCHEMA IF EXISTS public_test_dates CASCADE")
        .await;
    let _ = client
        .batch_execute("CREATE SCHEMA public_test_dates")
        .await;

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let ex = execute_configs(
        parse_tables(
            &serde_yaml::from_str(config).unwrap(),
            infer_env_type("LDRS_SRC", &ldrs_env),
        )
        .unwrap(),
        None,
        &ldrs_env,
        rt.handle(),
        &Results::default(),
        &Shutdown::default(),
    )
    .await;
    tokio::runtime::Handle::current().spawn_blocking(move || drop(rt));
    assert!(ex.is_ok(), "ldrs exec should succeed: {:?}", ex.err());

    let rows = client
        .query(
            "SELECT c_date, c_smallint, c_tinyint FROM public_test_dates.dated ORDER BY id",
            &[],
        )
        .await
        .unwrap();
    let got: Vec<(Option<chrono::NaiveDate>, Option<i16>, Option<i16>)> = rows
        .iter()
        .map(|r| (r.get(0), r.get(1), r.get(2)))
        .collect();
    assert_eq!(
        got,
        vec![
            (
                chrono::NaiveDate::from_ymd_opt(2024, 6, 1),
                Some(32767),
                Some(127)
            ),
            (
                chrono::NaiveDate::from_ymd_opt(1969, 12, 31),
                Some(-32768),
                Some(-128)
            ),
            (None, None, None),
        ]
    );

    let _ = client
        .batch_execute("DROP SCHEMA IF EXISTS public_test_dates CASCADE")
        .await;
}

/// `drop_replace` with a `target` replaces the target and leaves the table at `name` alone
#[tokio::test]
#[test_log::test]
async fn drop_replace_with_a_target_never_touches_the_named_table() {
    let file_url = data_url();
    let pg_url = "postgres://postgres:postgres@localhost:5432/postgres?sslmode=disable";
    let ldrs_env = vec![
        ("LDRS_SRC".to_string(), file_url),
        ("LDRS_DEST".to_string(), pg_url.to_string()),
    ];

    let config = "
src: file

tables:
  - name: public_test_target_dr.users
    filename: public.users/public.users.snappy.parquet
    destinations:
      - dest: pg.drop_replace
        target: public_test_target_dr.renamed
";

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();

    let client = create_connection(pg_url).await.unwrap();
    client
        .batch_execute(
            "DROP SCHEMA IF EXISTS public_test_target_dr CASCADE;
             CREATE SCHEMA public_test_target_dr;
             CREATE TABLE public_test_target_dr.users (sentinel int);
             INSERT INTO public_test_target_dr.users VALUES (1);",
        )
        .await
        .unwrap();

    for run in 1..=2 {
        let ex = execute_configs(
            parse_tables(
                &serde_yaml::from_str(&config).unwrap(),
                infer_env_type("LDRS_SRC", &ldrs_env),
            )
            .unwrap(),
            None,
            &ldrs_env,
            rt.handle(),
            &Results::default(),
            &Shutdown::default(),
        )
        .await;
        assert!(ex.is_ok(), "run {run} should succeed: {:?}", ex.err());
    }

    let rows = client
        .query("SELECT * FROM public_test_target_dr.renamed", &[])
        .await
        .unwrap();
    assert_eq!(rows.len(), 2, "the target should hold one load's rows");
    let sentinel: i32 = client
        .query_one("SELECT sentinel FROM public_test_target_dr.users", &[])
        .await
        .unwrap()
        .get(0);
    assert_eq!(sentinel, 1, "the table at `name` should be untouched");

    let _ = client
        .batch_execute("DROP SCHEMA IF EXISTS public_test_target_dr CASCADE")
        .await;
    tokio::runtime::Handle::current().spawn_blocking(move || drop(rt));
}

/// `truncate_insert` with a `target` loads into the target and creates nothing at `name`.
#[tokio::test]
#[test_log::test]
async fn truncate_insert_with_a_target_loads_into_the_target() {
    let file_url = data_url();
    let pg_url = "postgres://postgres:postgres@localhost:5432/postgres?sslmode=disable";
    let ldrs_env = vec![
        ("LDRS_SRC".to_string(), file_url),
        ("LDRS_DEST".to_string(), pg_url.to_string()),
    ];

    let config = "
src: file

tables:
  - name: public_test_target_ti.users
    filename: public.users/public.users.snappy.parquet
    destinations:
      - dest: pg.truncate_insert
        target: public_test_target_ti.renamed
";

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();

    let client = create_connection(pg_url).await.unwrap();
    let _ = client
        .batch_execute("DROP SCHEMA IF EXISTS public_test_target_ti CASCADE")
        .await;

    let ex = execute_configs(
        parse_tables(
            &serde_yaml::from_str(&config).unwrap(),
            infer_env_type("LDRS_SRC", &ldrs_env),
        )
        .unwrap(),
        None,
        &ldrs_env,
        rt.handle(),
        &Results::default(),
        &Shutdown::default(),
    )
    .await;
    assert!(ex.is_ok(), "ldrs exec should succeed: {:?}", ex.err());

    let rows = client
        .query("SELECT * FROM public_test_target_ti.renamed", &[])
        .await
        .unwrap();
    assert_eq!(rows.len(), 2, "data should land at the target table");
    let named: bool = client
        .query_one(
            "SELECT EXISTS (SELECT 1 FROM information_schema.tables \
             WHERE table_schema = 'public_test_target_ti' AND table_name = 'users')",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert!(!named, "no table should be created at `name`");

    let _ = client
        .batch_execute("DROP SCHEMA IF EXISTS public_test_target_ti CASCADE")
        .await;
    tokio::runtime::Handle::current().spawn_blocking(move || drop(rt));
}

/// A delete key on a `date` column binds its param and deletes only that date's rows.
#[tokio::test]
#[test_log::test]
async fn delete_insert_on_a_date_key_replaces_that_date() {
    let pg_url = "postgres://postgres:postgres@localhost:5432/postgres?sslmode=disable";
    let ldrs_env = vec![
        ("LDRS_DEST".to_string(), pg_url.to_string()),
        ("LDRS_PARAM_LOAD_DATE".to_string(), "2024-06-01".to_string()),
    ];
    let config = "
src: duckdb.query

tables:
  - name: public_test_del_date.events
    sql: SELECT i::INTEGER AS id, DATE '2024-06-01' AS load_date FROM range(3) t(i)
    destinations:
      - dest: pg.delete_insert
        delete_keys: [load_date]
";

    let client = create_connection(pg_url).await.unwrap();
    let _ = client
        .batch_execute("DROP SCHEMA IF EXISTS public_test_del_date CASCADE")
        .await;

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    for run in 1..=2 {
        let ex = execute_configs(
            parse_tables(
                &serde_yaml::from_str(config).unwrap(),
                infer_env_type("LDRS_SRC", &ldrs_env),
            )
            .unwrap(),
            None,
            &ldrs_env,
            rt.handle(),
            &Results::default(),
            &Shutdown::default(),
        )
        .await;
        assert!(ex.is_ok(), "run {run} should succeed: {:?}", ex.err());
        if run == 1 {
            client
                .batch_execute(
                    "INSERT INTO public_test_del_date.events VALUES (99, DATE '2024-05-31')",
                )
                .await
                .unwrap();
        }
    }
    tokio::runtime::Handle::current().spawn_blocking(move || drop(rt));

    let rows = client
        .query(
            "SELECT load_date, count(*) FROM public_test_del_date.events \
             GROUP BY load_date ORDER BY load_date",
            &[],
        )
        .await
        .unwrap();
    let got: Vec<(chrono::NaiveDate, i64)> = rows.iter().map(|r| (r.get(0), r.get(1))).collect();
    assert_eq!(
        got,
        vec![
            (chrono::NaiveDate::from_ymd_opt(2024, 5, 31).unwrap(), 1),
            (chrono::NaiveDate::from_ymd_opt(2024, 6, 1).unwrap(), 3),
        ],
        "the second run replaces 2024-06-01 and keeps the other date"
    );

    let _ = client
        .batch_execute("DROP SCHEMA IF EXISTS public_test_del_date CASCADE")
        .await;
}

/// A `time_unit: Second` override truncates to the second and loads into postgres.
#[tokio::test]
#[test_log::test]
async fn second_precision_timestamps_load() {
    let pg_url = "postgres://postgres:postgres@localhost:5432/postgres?sslmode=disable";
    let ldrs_env = vec![("LDRS_DEST".to_string(), pg_url.to_string())];
    let config = "
src: duckdb.query
destinations:
  - dest: pg.drop_replace

tables:
  - name: public_test_seconds.stamps
    columns:
      - { name: c_ts, type: timestamp, time_unit: Second }
      - { name: c_tstz, type: timestamptz, time_unit: Second }
    sql: |
      SELECT
        TIMESTAMP '2024-06-01 12:34:56.789' AS c_ts,
        TIMESTAMPTZ '2024-06-01 12:34:56.789+00' AS c_tstz
";

    let client = create_connection(pg_url).await.unwrap();
    let _ = client
        .batch_execute("DROP SCHEMA IF EXISTS public_test_seconds CASCADE")
        .await;

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let ex = execute_configs(
        parse_tables(
            &serde_yaml::from_str(config).unwrap(),
            infer_env_type("LDRS_SRC", &ldrs_env),
        )
        .unwrap(),
        None,
        &ldrs_env,
        rt.handle(),
        &Results::default(),
        &Shutdown::default(),
    )
    .await;
    tokio::runtime::Handle::current().spawn_blocking(move || drop(rt));
    assert!(ex.is_ok(), "ldrs exec should succeed: {:?}", ex.err());

    let row = client
        .query_one("SELECT c_ts, c_tstz FROM public_test_seconds.stamps", &[])
        .await
        .unwrap();
    let expected = chrono::NaiveDate::from_ymd_opt(2024, 6, 1)
        .unwrap()
        .and_hms_opt(12, 34, 56)
        .unwrap();
    let c_ts: chrono::NaiveDateTime = row.get(0);
    let c_tstz: chrono::DateTime<chrono::Utc> = row.get(1);
    assert_eq!(c_ts, expected, "timestamp truncated to the second");
    assert_eq!(
        c_tstz,
        expected.and_utc(),
        "timestamptz truncated to the second"
    );

    let _ = client
        .batch_execute("DROP SCHEMA IF EXISTS public_test_seconds CASCADE")
        .await;
}

/// A failed publish rolls back the TRUNCATE and keeps the target's rows.
#[tokio::test]
async fn a_failed_publish_keeps_the_target() {
    let client = create_connection(PG_URL).await.unwrap();
    let _ = client
        .batch_execute("DROP SCHEMA IF EXISTS public_test_publish CASCADE")
        .await;
    let config = |post_sql: &str| {
        format!(
            "
tables:
  - name: public_test_publish.users
    filename: public.users/public.users.snappy.parquet
    destinations:
      - dest: pg.truncate_insert
        post_sql: {post_sql}
"
        )
    };

    run(&config("select 1;")).await.unwrap();
    let ex = run(&config("this is not valid sql;")).await;
    assert!(ex.is_err(), "load should fail on the invalid post_sql");

    assert_eq!(count_rows(&client, "public_test_publish.users").await, 2);
    assert_no_staging(&client, "public_test_publish", "users").await;
    let _ = client
        .batch_execute("DROP SCHEMA IF EXISTS public_test_publish CASCADE")
        .await;
}

/// A row Postgres rejects during the COPY fails the load and drops staging.
#[tokio::test]
async fn a_rejected_row_drops_staging() {
    for connections in [1, 3] {
        rejected_row(connections).await;
    }
}

async fn rejected_row(connections: u16) {
    let client = create_connection(PG_URL).await.unwrap();
    let _ = client
        .batch_execute("DROP SCHEMA IF EXISTS public_test_rejected CASCADE")
        .await;
    let config = |columns: &str| {
        format!(
            "
tables:
  - name: public_test_rejected.users
    filename: public.users/public.users.snappy.parquet
    columns: [{columns}]
    destinations:
      - dest: pg.truncate_insert
        connections: {connections}
"
        )
    };

    run(&config("")).await.unwrap();
    let ex = run(&config("{ name: name, type: varchar, length: 1 }")).await;
    assert!(
        ex.is_err(),
        "a value too long for varchar(1) must fail the load"
    );

    assert_eq!(count_rows(&client, "public_test_rejected.users").await, 2);
    assert_no_staging(&client, "public_test_rejected", "users").await;
    let _ = client
        .batch_execute("DROP SCHEMA IF EXISTS public_test_rejected CASCADE")
        .await;
}

/// A failed pre_sql rolls back the prepare step, so nothing is created.
#[tokio::test]
async fn a_failed_pre_sql_creates_nothing() {
    let client = create_connection(PG_URL).await.unwrap();
    let _ = client
        .batch_execute("DROP SCHEMA IF EXISTS public_test_pre_sql CASCADE")
        .await;
    let config = "
tables:
  - name: public_test_pre_sql.users
    filename: public.users/public.users.snappy.parquet
    destinations:
      - dest: pg.merge
        merge_keys: [unique_id]
        pre_sql: this is not valid sql;
";

    let ex = run(config).await;
    assert!(ex.is_err(), "load should fail on the invalid pre_sql");

    let schema: bool = client
        .query_one(
            "SELECT EXISTS (SELECT 1 FROM information_schema.schemata \
             WHERE schema_name = 'public_test_pre_sql')",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert!(!schema, "schema must not exist after a failed prepare");
}

/// One stream commits its slice while another is rejected; staging still goes and the target
/// keeps its rows.
#[tokio::test]
async fn a_partial_commit_drops_staging() {
    let client = create_connection(PG_URL).await.unwrap();
    let _ = client
        .batch_execute("DROP SCHEMA IF EXISTS public_test_partial CASCADE")
        .await;
    let config = |second: &str| {
        format!(
            "
src: duckdb.query
tables:
  - name: public_test_partial.codes
    columns:
      - {{ name: code, type: varchar, length: 1 }}
    sql: SELECT * FROM (VALUES ('c'), ('{second}')) AS t(code)
    destinations:
      - dest: pg.truncate_insert
        connections: 2
"
        )
    };

    run(&config("d")).await.unwrap();
    // two rows over two streams: the first commits 'c', the second rejects the long value
    let ex = run(&config("too long")).await;
    assert!(ex.is_err(), "the rejected stream must fail the load");

    let codes: Vec<String> = client
        .query(
            "SELECT code FROM public_test_partial.codes ORDER BY code",
            &[],
        )
        .await
        .unwrap()
        .iter()
        .map(|row| row.get(0))
        .collect();
    assert_eq!(codes, ["c", "d"], "the target keeps its rows");
    assert_no_staging(&client, "public_test_partial", "codes").await;
    let _ = client
        .batch_execute("DROP SCHEMA IF EXISTS public_test_partial CASCADE")
        .await;
}
