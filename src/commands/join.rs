use crate::commands::test_table;
use datafusion::common::Column;
use datafusion::prelude::{DataFrame, Expr, JoinType, coalesce, col};
use nu_plugin::{EngineInterface, EvaluatedCall, PluginCommand};
use nu_protocol::{Example, LabeledError, PipelineData, Signature, SyntaxShape, Type, Value};

use crate::commands::category;
use crate::error::{from_datafusion, shell};
use crate::input::resolve_df;
use crate::plugin::DfPlugin;
use crate::values::{CustomValueSupport, NuDataFrame, NuDataFusionType};

pub struct Join;

impl PluginCommand for Join {
    type Plugin = DfPlugin;

    fn name(&self) -> &str {
        "df join"
    }

    fn description(&self) -> &str {
        "Join the piped dataframe with another handle or catalog table."
    }

    fn signature(&self) -> Signature {
        Signature::build(self.name())
            .required(
                "right",
                SyntaxShape::Any,
                "Right-hand dataframe handle or catalog table name",
            )
            .named(
                "on",
                SyntaxShape::List(Box::new(SyntaxShape::String)),
                "Join key(s) shared by both sides",
                Some('o'),
            )
            .named(
                "left-on",
                SyntaxShape::List(Box::new(SyntaxShape::String)),
                "Left join key(s)",
                None,
            )
            .named(
                "right-on",
                SyntaxShape::List(Box::new(SyntaxShape::String)),
                "Right join key(s)",
                None,
            )
            .named(
                "suffix",
                SyntaxShape::String,
                "Suffix for right-side columns whose names clash with the left (default _x)",
                Some('s'),
            )
            .named(
                "type",
                SyntaxShape::String,
                "inner, left, right, full, semi, anti (default inner)",
                Some('t'),
            )
            .input_output_type(
                NuDataFusionType::DataFrame.nu_type(),
                NuDataFusionType::DataFrame.nu_type(),
            )
            .input_output_type(Type::table(), NuDataFusionType::DataFrame.nu_type())
            .category(category())
    }

    fn examples(&self) -> Vec<Example<'_>> {
        vec![Example {
            example: r#"let r = ([[id n]; [1 x]] | df from-nu); [[id v]; [1 10]] | df join $r --on [id] | df collect"#,
            description: "Inner join two dataframes on id",
            result: Some(test_table(
                &["id", "v", "n"],
                vec![vec![
                    Value::test_int(1),
                    Value::test_int(10),
                    Value::test_string("x"),
                ]],
            )),
        }]
    }

    fn run(
        &self,
        plugin: &DfPlugin,
        engine: &EngineInterface,
        call: &EvaluatedCall,
        input: PipelineData,
    ) -> Result<PipelineData, LabeledError> {
        let span = call.head;
        let left = resolve_df(plugin, input, span)?;
        let right_val: Value = call.req(0)?;
        let right = match &right_val {
            Value::Custom { .. } => NuDataFrame::try_from_value(plugin, &right_val)?.into_df(),
            Value::String { val, .. } => plugin.block_on(plugin.ctx.table(val.as_str()), span)?,
            _ => {
                return Err(shell(
                    span,
                    "invalid right side",
                    "expected a dataframe handle or catalog table name",
                )
                .into());
            }
        };
        let join_type = parse_join_type(call.get_flag::<String>("type")?.as_deref(), span)?;
        let (left_on, right_on) = join_keys(call, span)?;
        let suffix = call
            .get_flag::<String>("suffix")?
            .unwrap_or_else(|| "_x".into());
        let out = join_dataframes(left, right, join_type, &left_on, &right_on, &suffix)
            .map_err(|e| from_datafusion(e, span))?;
        Ok(PipelineData::value(
            NuDataFrame::new(out).cache_and_to_value(plugin, engine, span)?,
            None,
        ))
    }
}

const LEFT: &str = "left";
const RIGHT: &str = "right";

/// Joins two dataframes and returns a result with unique column names.
///
/// Dataframes built in memory are all scanned under DataFusion's placeholder
/// table name, so each side gets its own alias. Otherwise a shared column such
/// as `id` becomes a duplicate qualified field and the join fails.
///
/// The output then follows the polars plugin's conventions:
/// * A right key with the same name as its left key is dropped. For right and
///   full joins, the remaining key is `coalesce(left, right)`, so rows that
///   exist only on the right keep their key.
/// * Other right columns that clash with a left column get `suffix`.
fn join_dataframes(
    left: DataFrame,
    right: DataFrame,
    join_type: JoinType,
    left_on: &[String],
    right_on: &[String],
    suffix: &str,
) -> datafusion::error::Result<DataFrame> {
    let left = left.alias(LEFT)?;
    let right = right.alias(RIGHT)?;

    let left_names: Vec<String> = left
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();
    let right_names: Vec<String> = right
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();

    let left_col = |name: &str| col(Column::new(Some(LEFT), name));
    let right_col = |name: &str| col(Column::new(Some(RIGHT), name));

    let on: Vec<Expr> = left_on
        .iter()
        .zip(right_on)
        .map(|(l, r)| left_col(l).eq(right_col(r)))
        .collect();
    let joined = left.join_on(right, join_type, on)?;

    // Semi and anti joins only produce left-side columns.
    if !matches!(
        join_type,
        JoinType::Inner | JoinType::Left | JoinType::Right | JoinType::Full
    ) {
        return Ok(joined);
    }

    let is_shared_key = |name: &str| {
        left_on
            .iter()
            .zip(right_on)
            .any(|(l, r)| l == name && r == name)
    };
    let coalesce_keys = matches!(join_type, JoinType::Right | JoinType::Full);

    let mut projection: Vec<Expr> = left_names
        .iter()
        .map(|name| {
            if coalesce_keys && is_shared_key(name) {
                coalesce(vec![left_col(name), right_col(name)]).alias(name)
            } else {
                left_col(name).alias(name)
            }
        })
        .collect();

    for name in &right_names {
        if is_shared_key(name) {
            continue;
        }
        let expr = right_col(name);
        projection.push(if left_names.contains(name) {
            expr.alias(format!("{name}{suffix}"))
        } else {
            expr.alias(name)
        });
    }

    joined.select(projection)
}

fn parse_join_type(
    name: Option<&str>,
    span: nu_protocol::Span,
) -> Result<JoinType, nu_protocol::ShellError> {
    Ok(
        match name.unwrap_or("inner").to_ascii_lowercase().as_str() {
            "inner" => JoinType::Inner,
            "left" => JoinType::Left,
            "right" => JoinType::Right,
            "full" | "outer" => JoinType::Full,
            "semi" | "leftsemi" | "left_semi" => JoinType::LeftSemi,
            "anti" | "leftanti" | "left_anti" => JoinType::LeftAnti,
            other => {
                return Err(shell(
                    span,
                    "unknown join type",
                    format!("'{other}' is not inner/left/right/full/semi/anti"),
                ));
            }
        },
    )
}

fn join_keys(
    call: &EvaluatedCall,
    span: nu_protocol::Span,
) -> Result<(Vec<String>, Vec<String>), nu_protocol::ShellError> {
    let on: Option<Vec<String>> = call.get_flag("on")?;
    let left_on: Option<Vec<String>> = call.get_flag("left-on")?;
    let right_on: Option<Vec<String>> = call.get_flag("right-on")?;
    match (on, left_on, right_on) {
        (Some(on), None, None) => Ok((on.clone(), on)),
        (None, Some(l), Some(r)) if l.len() == r.len() => Ok((l, r)),
        (None, Some(_), Some(_)) => Err(shell(
            span,
            "join key mismatch",
            "--left-on and --right-on must have the same number of columns",
        )),
        _ => Err(shell(
            span,
            "missing join keys",
            "pass --on [col ...] or both --left-on and --right-on",
        )),
    }
}

#[cfg(test)]
mod tests {
    use datafusion::arrow::array::{Int64Array, RecordBatch, StringArray};
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::prelude::SessionContext;
    use std::sync::Arc;

    use super::*;
    use crate::test::test_df_plugin_command;

    #[test]
    fn test_examples() -> Result<(), nu_protocol::ShellError> {
        test_df_plugin_command(&Join)
    }

    fn df(ctx: &SessionContext, xs: Vec<i64>, ys: Vec<&str>) -> DataFrame {
        let schema = Arc::new(Schema::new(vec![
            Field::new("x", DataType::Int64, false),
            Field::new("y", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(xs)),
                Arc::new(StringArray::from(ys)),
            ],
        )
        .expect("valid batch");
        ctx.read_batch(batch).expect("readable batch")
    }

    fn names(df: &DataFrame) -> Vec<String> {
        df.schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect()
    }

    async fn row_count(df: DataFrame) -> usize {
        df.collect()
            .await
            .expect("collects")
            .iter()
            .map(RecordBatch::num_rows)
            .sum()
    }

    fn keys(k: &str) -> Vec<String> {
        vec![k.to_string()]
    }

    #[tokio::test]
    async fn shared_column_names_do_not_conflict() {
        let ctx = SessionContext::new();
        let left = df(&ctx, vec![1, 2], vec!["a", "b"]);
        let right = df(&ctx, vec![1, 3], vec!["c", "d"]);
        let out = join_dataframes(left, right, JoinType::Inner, &keys("x"), &keys("x"), "_x")
            .expect("join plans");
        assert_eq!(names(&out), ["x", "y", "y_x"]);
        assert_eq!(row_count(out).await, 1);
    }

    #[tokio::test]
    async fn self_join() {
        let ctx = SessionContext::new();
        let a = df(&ctx, vec![1, 2], vec!["a", "b"]);
        let out = join_dataframes(a.clone(), a, JoinType::Inner, &keys("x"), &keys("x"), "_r")
            .expect("join plans");
        assert_eq!(names(&out), ["x", "y", "y_r"]);
        assert_eq!(row_count(out).await, 2);
    }

    #[tokio::test]
    async fn full_join_coalesces_shared_key() {
        let ctx = SessionContext::new();
        let left = df(&ctx, vec![1], vec!["a"]);
        let right = df(&ctx, vec![2], vec!["b"]);
        let out = join_dataframes(left, right, JoinType::Full, &keys("x"), &keys("x"), "_x")
            .expect("join plans");
        let batches = out.collect().await.expect("collects");
        let mut xs: Vec<i64> = batches
            .iter()
            .flat_map(|b| {
                b.column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("int column")
                    .iter()
                    .map(|v| v.expect("key is never null"))
                    .collect::<Vec<_>>()
            })
            .collect();
        xs.sort();
        assert_eq!(xs, [1, 2]);
    }
}
