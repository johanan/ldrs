use std::num::NonZeroU16;

use crate::column_spec::ColumnSpec;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[derive(Debug, PartialEq, Eq, Clone, Deserialize, Serialize, JsonSchema)]
pub struct PgCommon {
    pub name: String,
    #[serde(default)]
    pub target: Option<String>,
    pub pre_sql: Option<String>,
    pub post_sql: Option<String>,
    #[schemars(description = "Parallel COPY streams into the load table. Defaults to 1.")]
    pub connections: Option<NonZeroU16>,
    #[serde(default)]
    #[schemars(schema_with = "crate::cli_schema::columns_schema")]
    pub columns: Vec<ColumnSpec>,
}

#[derive(Debug, PartialEq, Eq, Clone, Deserialize, Serialize, JsonSchema)]
pub struct PgDeleteInsert {
    pub name: String,
    #[serde(default)]
    pub target: Option<String>,
    pub pre_sql: Option<String>,
    pub post_sql: Option<String>,
    #[schemars(description = "Parallel COPY streams into the load table. Defaults to 1.")]
    pub connections: Option<NonZeroU16>,
    #[serde(default)]
    #[schemars(schema_with = "crate::cli_schema::columns_schema")]
    pub columns: Vec<ColumnSpec>,
    pub delete_keys: Vec<String>,
}

#[derive(Debug, PartialEq, Eq, Clone, Deserialize, Serialize, JsonSchema)]
pub struct PgMerge {
    pub name: String,
    #[serde(default)]
    pub target: Option<String>,
    pub pre_sql: Option<String>,
    pub post_sql: Option<String>,
    #[schemars(description = "Parallel COPY streams into the load table. Defaults to 1.")]
    pub connections: Option<NonZeroU16>,
    #[serde(default)]
    #[schemars(schema_with = "crate::cli_schema::columns_schema")]
    pub columns: Vec<ColumnSpec>,
    pub merge_keys: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PgPreparedStmt {
    pub stmt: String,
    /// The delete-key column names, in `$1..$n` order. Each resolves its bind value from the
    /// environment and its type from the load's columns.
    pub keys: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PgMergeConfig {
    pub target: String,
    pub source: String,
    pub keys: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PgInsertSelect {
    pub target: String,
    pub source: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PgDestCommand {
    CreateTable(String),
    CreateUnloggedTable(String),
    Merge(PgMergeConfig),
    Load(String),
    Prepared(PgPreparedStmt),
    Sql(String),
    InsertSelect(PgInsertSelect),
}

pub fn validate_execution_plan(commands: &[PgDestCommand]) -> Result<(), anyhow::Error> {
    let load_actions = commands.iter().filter_map(|cmd| match cmd {
        PgDestCommand::Load(action) => Some(action),
        _ => None,
    });

    if load_actions.count() != 1 {
        Err(anyhow::Error::msg(
            "Execution plan must contain exactly one Load",
        ))
    } else {
        Ok(())
    }
}

pub struct PgPlan {
    pub prepare: Vec<PgDestCommand>,
    pub load_table: String,
    pub publish: Vec<PgDestCommand>,
}

/// Split a command list around its single `Load`. Validates first, so the `Load` is
/// guaranteed present.
pub fn split_pg_plan(mut commands: Vec<PgDestCommand>) -> Result<PgPlan, anyhow::Error> {
    validate_execution_plan(&commands)?;
    let load_pos = commands
        .iter()
        .position(|c| matches!(c, PgDestCommand::Load(_)))
        .expect("validate_execution_plan ensures exactly one Load");
    let publish = commands.split_off(load_pos + 1);
    let load_table = match commands.pop() {
        Some(PgDestCommand::Load(table)) => table,
        _ => unreachable!("position matched a Load command"),
    };
    Ok(PgPlan {
        prepare: commands,
        load_table,
        publish,
    })
}

#[derive(Eq, PartialEq, Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "dest")]
#[schemars(
    description = "PostgreSQL destination. Writes rows to LDRS_DEST using the chosen sub-kind: merge / drop_replace / truncate_insert / delete_insert."
)]
pub enum PgDestination {
    #[serde(rename = "pg.drop_replace")]
    DropReplace(PgCommon),
    #[serde(rename = "pg.truncate_insert")]
    TruncateInsert(PgCommon),
    #[serde(rename = "pg.merge")]
    Merge(PgMerge),
    #[serde(rename = "pg.delete_insert")]
    DeleteInsert(PgDeleteInsert),
}

impl PgDestination {
    pub fn get_name(&self) -> &str {
        match self {
            PgDestination::DropReplace(common) => &common.name,
            PgDestination::TruncateInsert(common) => &common.name,
            PgDestination::Merge(merge) => &merge.name,
            PgDestination::DeleteInsert(delete_insert) => &delete_insert.name,
        }
    }

    /// The optional `target` template; falls back to `name` at render time when absent.
    pub fn get_target(&self) -> Option<&str> {
        match self {
            PgDestination::DropReplace(common) => common.target.as_deref(),
            PgDestination::TruncateInsert(common) => common.target.as_deref(),
            PgDestination::Merge(merge) => merge.target.as_deref(),
            PgDestination::DeleteInsert(delete_insert) => delete_insert.target.as_deref(),
        }
    }

    pub fn get_connections(&self) -> NonZeroU16 {
        match self {
            PgDestination::DropReplace(common) => common.connections,
            PgDestination::TruncateInsert(common) => common.connections,
            PgDestination::Merge(merge) => merge.connections,
            PgDestination::DeleteInsert(delete_insert) => delete_insert.connections,
        }
        .unwrap_or(NonZeroU16::MIN)
    }

    pub fn get_columns(self) -> Vec<ColumnSpec> {
        match self {
            PgDestination::DropReplace(common) => common.columns,
            PgDestination::TruncateInsert(common) => common.columns,
            PgDestination::Merge(merge) => merge.columns,
            PgDestination::DeleteInsert(delete_insert) => delete_insert.columns,
        }
    }
}

impl PgDestination {
    pub fn to_pg_commands(&self) -> Vec<PgDestCommand> {
        let pre_sql = match self {
            PgDestination::DropReplace(common) => common.pre_sql.as_ref(),
            PgDestination::TruncateInsert(common) => common.pre_sql.as_ref(),
            PgDestination::Merge(merge) => merge.pre_sql.as_ref(),
            PgDestination::DeleteInsert(delete_insert) => delete_insert.pre_sql.as_ref(),
        }
        .map(|sql| PgDestCommand::Sql(sql.clone()));

        let post_sql = match self {
            PgDestination::DropReplace(common) => common.post_sql.as_ref(),
            PgDestination::TruncateInsert(common) => common.post_sql.as_ref(),
            PgDestination::Merge(merge) => merge.post_sql.as_ref(),
            PgDestination::DeleteInsert(delete_insert) => delete_insert.post_sql.as_ref(),
        }
        .map(|sql| PgDestCommand::Sql(sql.clone()));

        let start = pre_sql.into_iter().chain([PgDestCommand::Sql(
            "CREATE SCHEMA IF NOT EXISTS {{ schema }};".to_string(),
        )]);

        match self {
            PgDestination::DropReplace(_) => start
                .chain([
                    PgDestCommand::CreateTable("{{ load_table }}".to_string()),
                    PgDestCommand::Load("{{ load_table }}".to_string()),
                    PgDestCommand::Sql(
                        r#"DROP TABLE IF EXISTS {{ target }};
                        SET search_path TO {{ schema }};
                        ALTER TABLE {{ load_table }} RENAME TO {{ table }};"#
                            .to_string(),
                    ),
                ])
                .chain(post_sql.into_iter())
                .collect::<Vec<PgDestCommand>>(),
            PgDestination::TruncateInsert(_) => start
                .chain([
                    PgDestCommand::CreateTable("{{ target }}".to_string()),
                    PgDestCommand::CreateUnloggedTable("{{ load_table }}".to_string()),
                    PgDestCommand::Load("{{ load_table }}".to_string()),
                    PgDestCommand::Sql("TRUNCATE TABLE {{ target }};".to_string()),
                    PgDestCommand::InsertSelect(PgInsertSelect {
                        target: "{{ target }}".to_string(),
                        source: "{{ load_table }}".to_string(),
                    }),
                ])
                .chain(post_sql.into_iter())
                .collect::<Vec<PgDestCommand>>(),
            PgDestination::DeleteInsert(del) => {
                let keys = del
                    .delete_keys
                    .iter()
                    .enumerate()
                    .map(|(i, k)| format!("{} = ${}", k, i + 1))
                    .collect::<Vec<String>>();

                let mut del_stmt = "DELETE FROM {{ target }} ".to_string();
                del_stmt.push_str(&format!("WHERE {}", keys.join(" AND ")));

                start
                    .chain([
                        PgDestCommand::CreateTable("{{ target }}".to_string()),
                        PgDestCommand::CreateUnloggedTable("{{ load_table }}".to_string()),
                        PgDestCommand::Load("{{ load_table }}".to_string()),
                        PgDestCommand::Prepared(PgPreparedStmt {
                            stmt: del_stmt,
                            keys: del.delete_keys.clone(),
                        }),
                        PgDestCommand::InsertSelect(PgInsertSelect {
                            target: "{{ target }}".to_string(),
                            source: "{{ load_table }}".to_string(),
                        }),
                    ])
                    .chain(post_sql.into_iter())
                    .collect::<Vec<PgDestCommand>>()
            }
            PgDestination::Merge(merge) => start
                .chain([
                    PgDestCommand::CreateTable("{{ target }}".to_string()),
                    PgDestCommand::CreateUnloggedTable("{{ load_table }}".to_string()),
                    PgDestCommand::Load("{{ load_table }}".to_string()),
                    PgDestCommand::Merge(PgMergeConfig {
                        target: "{{ target }}".to_string(),
                        source: "{{ load_table }}".to_string(),
                        keys: merge.merge_keys.clone(),
                    }),
                ])
                .chain(post_sql.into_iter())
                .collect::<Vec<PgDestCommand>>(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_pg_destination() {
        let yaml = r#"
dest: pg.drop_replace
name: my_table
pre_sql: CREATE TABLE IF NOT EXISTS my_table (id SERIAL PRIMARY KEY);
post_sql: DROP TABLE IF EXISTS my_table;
columns: []
"#;

        let pg_drop_replace: PgDestination = serde_yaml::from_str(yaml).unwrap();
        let expected = PgDestination::DropReplace(PgCommon {
            name: "my_table".to_string(),
            target: None,
            pre_sql: Some(
                "CREATE TABLE IF NOT EXISTS my_table (id SERIAL PRIMARY KEY);".to_string(),
            ),
            post_sql: Some("DROP TABLE IF EXISTS my_table;".to_string()),
            connections: None,
            columns: vec![],
        });

        assert_eq!(pg_drop_replace, expected);
    }

    #[test]
    fn test_pg_destination_truncate_insert() {
        let yaml = r#"
dest: pg.truncate_insert
name: my_table
pre_sql: CREATE TABLE IF NOT EXISTS my_table (id SERIAL PRIMARY KEY);
columns: []
"#;

        let pg_truncate_insert: PgDestination = serde_yaml::from_str(yaml).unwrap();
        let expected = PgDestination::TruncateInsert(PgCommon {
            name: "my_table".to_string(),
            target: None,
            pre_sql: Some(
                "CREATE TABLE IF NOT EXISTS my_table (id SERIAL PRIMARY KEY);".to_string(),
            ),
            post_sql: None,
            connections: None,
            columns: vec![],
        });

        assert_eq!(pg_truncate_insert, expected);
    }

    #[test]
    fn test_pg_delete_insert() {
        let yaml = r#"
dest: pg.delete_insert
name: my_table
pre_sql: CREATE TABLE IF NOT EXISTS my_table (id SERIAL PRIMARY KEY);
post_sql: DROP TABLE IF EXISTS my_table;
columns: []
delete_keys: [id]
"#;

        let pg_delete_insert: PgDestination = serde_yaml::from_str(yaml).unwrap();
        let expected = PgDestination::DeleteInsert(PgDeleteInsert {
            name: "my_table".to_string(),
            target: None,
            pre_sql: Some(
                "CREATE TABLE IF NOT EXISTS my_table (id SERIAL PRIMARY KEY);".to_string(),
            ),
            post_sql: Some("DROP TABLE IF EXISTS my_table;".to_string()),
            connections: None,
            columns: vec![],
            delete_keys: vec!["id".to_string()],
        });

        assert_eq!(pg_delete_insert, expected);
    }

    #[test]
    fn test_merge() {
        let yaml = r#"
dest: pg.merge
name: my_table
columns: []
merge_keys: [id]
"#;

        let pg_merge: PgDestination = serde_yaml::from_str(yaml).unwrap();
        let expected = PgDestination::Merge(PgMerge {
            name: "my_table".to_string(),
            target: None,
            pre_sql: None,
            post_sql: None,
            connections: None,
            columns: vec![],
            merge_keys: vec!["id".to_string()],
        });

        assert_eq!(pg_merge, expected);
    }

    #[test]
    fn a_bare_drop_replace_block_parses() {
        let parsed: PgDestination = serde_yaml::from_str(
            r#"
dest: pg.drop_replace
name: my_table
"#,
        )
        .unwrap();
        assert_eq!(
            parsed,
            PgDestination::DropReplace(PgCommon {
                name: "my_table".to_string(),
                target: None,
                pre_sql: None,
                post_sql: None,
                connections: None,
                columns: vec![],
            })
        );
    }

    #[test]
    fn a_stray_merge_keys_does_not_reshape_the_variant() {
        let parsed: PgDestination = serde_yaml::from_str(
            r#"
dest: pg.drop_replace
name: my_table
merge_keys: [id]
"#,
        )
        .unwrap();
        assert!(matches!(parsed, PgDestination::DropReplace(_)));
    }

    #[test]
    fn connections_default_to_one_and_reject_zero() {
        let parse = |extra: &str| {
            serde_yaml::from_str::<PgDestination>(&format!(
                "dest: pg.drop_replace\nname: s.t\n{extra}"
            ))
        };
        assert_eq!(parse("").unwrap().get_connections().get(), 1);
        assert_eq!(parse("connections: 3").unwrap().get_connections().get(), 3);
        assert!(parse("connections: 0").is_err());
    }
}
