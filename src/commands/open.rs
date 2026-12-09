use std::path::{Path, PathBuf};

use std::sync::Arc;

use datafusion::datasource::file_format::options::{ArrowReadOptions, ReadOptions};
use datafusion::datasource::listing::{ListingTable, ListingTableConfig, ListingTableUrl};
use datafusion::error::DataFusionError;
use datafusion::prelude::{
    CsvReadOptions, DataFrame, JsonReadOptions, ParquetReadOptions, SessionContext,
};
use nu_path::expand_path_with;
use nu_plugin::{EngineInterface, EvaluatedCall, PluginCommand};
use nu_protocol::{Example, LabeledError, PipelineData, Signature, Spanned, SyntaxShape, Type};

use crate::commands::category;
use crate::plugin::DfPlugin;
use crate::session::register_table;
use crate::values::{CustomValueSupport, NuDataFrame, NuDataFusionType};

pub struct Open;

impl PluginCommand for Open {
    type Plugin = DfPlugin;

    fn name(&self) -> &str {
        "df open"
    }

    fn description(&self) -> &str {
        "Lazily scan parquet, csv, ndjson, or arrow IPC. Directories and globs need --type unless the glob ends in a file extension."
    }

    fn extra_description(&self) -> &str {
        "Does not register a catalog table unless you pass --as. Does not collect rows."
    }

    fn signature(&self) -> Signature {
        Signature::build(self.name())
            .required("path", SyntaxShape::String, "File path, directory, or glob")
            .named(
                "type",
                SyntaxShape::String,
                "parquet, csv, tsv, ndjson, json, arrow (default: from extension)",
                Some('t'),
            )
            .named(
                "as",
                SyntaxShape::String,
                "Also register this scan as a catalog table",
                Some('a'),
            )
            .named("delimiter", SyntaxShape::String, "CSV delimiter", Some('d'))
            .switch("no-header", "CSV has no header row", None)
            .named(
                "infer-schema",
                SyntaxShape::Int,
                "CSV/JSON rows to infer schema (default 1000)",
                None,
            )
            .input_output_type(Type::Nothing, NuDataFusionType::DataFrame.nu_type())
            .category(category())
    }

    fn examples(&self) -> Vec<Example<'_>> {
        vec![Example {
            example: "df open sales.parquet | df schema",
            description: "Scan a parquet file",
            result: None,
        }]
    }

    fn run(
        &self,
        plugin: &DfPlugin,
        engine: &EngineInterface,
        call: &EvaluatedCall,
        _input: PipelineData,
    ) -> Result<PipelineData, LabeledError> {
        let span = call.head;
        let path: Spanned<PathBuf> = call.req(0)?;
        let cwd = engine.get_current_dir()?;
        let expanded_path = expand_path_with(&path.item, &cwd, true);
        let path_string = expanded_path
            .to_str()
            .ok_or(
                LabeledError::new(format!("Invalid path: {:?}", path.item))
                    .with_label("path", path.span),
            )?
            .to_string();
        let kind = file_kind(
            &expanded_path,
            call.get_flag::<String>("type")?.as_deref(),
            span,
            path.span,
        )?;
        let url = table_url(&path.item, Path::new(&cwd), path.span)?;
        let df = scan(plugin, url, &expanded_path, kind, call, span)?;
        if let Some(name) = call.get_flag::<String>("as")? {
            register_table(
                &plugin.ctx,
                &plugin.catalog,
                &name,
                df.clone(),
                Some(path_string),
                false,
                span,
            )?;
        }
        Ok(PipelineData::value(
            NuDataFrame::new(df).cache_and_to_value(plugin, engine, span)?,
            None,
        ))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum FileKind {
    Parquet,
    Csv,
    Tsv,
    Ndjson,
    Json,
    Arrow,
}

fn file_kind(
    path: &Path,
    override_ty: Option<&str>,
    span: nu_protocol::Span,
    path_span: nu_protocol::Span,
) -> Result<FileKind, LabeledError> {
    const TYPES: &str = "parquet|csv|tsv|ndjson|json|arrow";
    if let Some(t) = override_ty {
        return parse_kind(t, span);
    }
    if path.is_dir() {
        return Err(LabeledError::new("cannot infer file type of a directory")
            .with_label(format!("pass --type {TYPES}"), path_span));
    }
    let Some(ext) = path.extension().and_then(|e| e.to_str()) else {
        // Only the last component: parent directories (e.g. the working
        // directory) may legitimately contain glob characters.
        let is_glob = path
            .file_name()
            .and_then(|n| n.to_str())
            .is_some_and(|n| n.contains(['?', '*', '[']));
        let error = if is_glob {
            "cannot infer file type of a glob without a file extension"
        } else {
            "cannot infer file type of a path without a file extension"
        };
        return Err(LabeledError::new(error).with_label(format!("pass --type {TYPES}"), path_span));
    };
    match ext.to_ascii_lowercase().as_str() {
        "parquet" | "pq" => Ok(FileKind::Parquet),
        "csv" => Ok(FileKind::Csv),
        "tsv" => Ok(FileKind::Tsv),
        "jsonl" | "ndjson" => Ok(FileKind::Ndjson),
        "json" => Ok(FileKind::Json),
        "arrow" | "ipc" | "feather" => Ok(FileKind::Arrow),
        other => Err(
            LabeledError::new(format!("unknown file extension '.{other}'"))
                .with_label(format!("pass --type {TYPES}"), path_span),
        ),
    }
}

fn parse_kind(t: &str, span: nu_protocol::Span) -> Result<FileKind, LabeledError> {
    match t.to_ascii_lowercase().as_str() {
        "parquet" | "pq" => Ok(FileKind::Parquet),
        "csv" => Ok(FileKind::Csv),
        "tsv" => Ok(FileKind::Tsv),
        "ndjson" | "jsonl" => Ok(FileKind::Ndjson),
        "json" => Ok(FileKind::Json),
        "arrow" | "ipc" | "feather" => Ok(FileKind::Arrow),
        other => Err(LabeledError::new("unknown file type").with_label(
            format!("'{other}' is not parquet/csv/tsv/ndjson/json/arrow"),
            span,
        )),
    }
}

fn scan(
    plugin: &DfPlugin,
    url: ListingTableUrl,
    path: &Path,
    kind: FileKind,
    call: &EvaluatedCall,
    span: nu_protocol::Span,
) -> Result<DataFrame, LabeledError> {
    let ext = listing_extension(&url, path, kind);
    let ext = ext.as_str();
    match kind {
        FileKind::Parquet => {
            let opts = ParquetReadOptions::default().file_extension(ext);
            plugin.block_on(read_listing(&plugin.ctx, url, opts), span)
        }
        FileKind::Csv | FileKind::Tsv => {
            let mut opts = CsvReadOptions::new().file_extension(ext);
            if kind == FileKind::Tsv {
                opts = opts.delimiter(b'\t');
            }
            if let Some(d) = call.get_flag::<String>("delimiter")? {
                let b = d.as_bytes();
                if b.len() != 1 {
                    return Err(LabeledError::new("invalid delimiter")
                        .with_label("delimiter must be a single character", span));
                }
                opts = opts.delimiter(b[0]);
            }
            if call.has_flag("no-header")? {
                opts = opts.has_header(false);
            }
            if let Some(n) = call.get_flag::<i64>("infer-schema")? {
                opts = opts.schema_infer_max_records(n.max(0) as usize);
            }
            plugin.block_on(read_listing(&plugin.ctx, url, opts), span)
        }
        FileKind::Ndjson => {
            let mut opts = JsonReadOptions::default().file_extension(ext);

            if let Some(n) = call.get_flag::<i64>("infer-schema")? {
                opts.schema_infer_max_records = n.max(0) as usize;
            }
            plugin.block_on(read_listing(&plugin.ctx, url, opts), span)
        }
        FileKind::Json => {
            let mut opts = JsonReadOptions::default().file_extension(ext);
            if let Some(n) = call.get_flag::<i64>("infer-schema")? {
                opts.schema_infer_max_records = n.max(0) as usize;
            }
            plugin.block_on(read_listing(&plugin.ctx, url, opts), span)
        }
        FileKind::Arrow => {
            let opts = ArrowReadOptions {
                file_extension: ext,
                ..Default::default()
            };
            plugin.block_on(read_listing(&plugin.ctx, url, opts), span)
        }
    }
}

/// The file extension DataFusion should accept for this scan.
///
/// DataFusion rejects a single file, and skips files in a listing, whose
/// extension differs from the read options' `file_extension`. Its defaults
/// (`.parquet`, `.csv`, `.json`, ...) don't cover `.pq`, `.tsv`, `.ndjson` or
/// a file opened with an explicit `--type`, so take it from the path instead:
/// - a single file: its own extension, or none;
/// - a glob: the extension of its last component, if it has one;
/// - otherwise (a directory, or a glob like `data/*`): the type's usual one.
fn listing_extension(url: &ListingTableUrl, path: &Path, kind: FileKind) -> String {
    let own = path
        .extension()
        .and_then(|e| e.to_str())
        .map(|e| format!(".{e}"));
    let is_dir = url.is_collection() && url.get_glob().is_none();
    match own {
        Some(ext) if !is_dir => ext,
        None if !url.is_collection() => String::new(),
        _ => match kind {
            FileKind::Parquet => ".parquet",
            FileKind::Csv => ".csv",
            FileKind::Tsv => ".tsv",
            FileKind::Ndjson => ".jsonl",
            FileKind::Json => ".json",
            FileKind::Arrow => ".arrow",
        }
        .to_string(),
    }
}

/// Builds the [`ListingTableUrl`] for a path typed by the user.
///
/// DataFusion's string parsing treats `?`, `*` and `[` anywhere in the path as
/// glob syntax. Since relative paths are resolved against the shell's working
/// directory, a directory such as `~/work/[2026]-data` would be misread as a
/// glob. Only components the user typed may start a glob; everything before
/// them (including the working directory) is kept literal by building the URL
/// directly.
fn table_url(
    typed: &Path,
    cwd: &Path,
    span: nu_protocol::Span,
) -> Result<ListingTableUrl, LabeledError> {
    let invalid = |msg: String| LabeledError::new("invalid path").with_label(msg, span);
    let components: Vec<_> = typed.components().collect();
    let glob_start = components.iter().position(|c| {
        c.as_os_str()
            .to_str()
            .is_some_and(|s| s.contains(['?', '*', '[']))
    });

    let (literal, glob) = match glob_start {
        Some(i) => {
            let literal: PathBuf = components[..i].iter().collect();
            let glob = components[i..]
                .iter()
                .map(|c| {
                    c.as_os_str()
                        .to_str()
                        .ok_or_else(|| invalid(format!("{typed:?} is not valid UTF-8")))
                })
                .collect::<Result<Vec<_>, _>>()?
                .join("/");
            (literal, Some(glob))
        }
        None => (typed.to_path_buf(), None),
    };

    let base = expand_path_with(&literal, cwd, true);
    let url = if glob.is_some() || base.is_dir() {
        url::Url::from_directory_path(&base)
    } else {
        url::Url::from_file_path(&base)
    }
    .map_err(|_| invalid(format!("cannot convert {base:?} to a URL")))?;

    let to_shell = |e: DataFusionError| invalid(e.to_string());
    let table_url = ListingTableUrl::try_new(url, None).map_err(to_shell)?;
    match glob {
        Some(glob) => table_url.with_glob(&glob).map_err(to_shell),
        None => Ok(table_url),
    }
}

/// Same as `SessionContext::read_parquet`/`read_csv`/`read_json`, but takes an
/// already-built [`ListingTableUrl`] so the path is not re-parsed for globs.
async fn read_listing<'a>(
    ctx: &SessionContext,
    url: ListingTableUrl,
    options: impl ReadOptions<'a>,
) -> Result<DataFrame, DataFusionError> {
    let listing_options =
        options.to_listing_options(&ctx.copied_config(), ctx.copied_table_options());
    let extension = &listing_options.file_extension;
    if !url.as_str().ends_with(extension.as_str()) && !url.is_collection() {
        return Err(DataFusionError::Execution(format!(
            "File path '{}' does not match the expected extension '{extension}'",
            url.as_str()
        )));
    }
    let config = ListingTableConfig::new(url)
        .with_listing_options(listing_options)
        .infer_schema(&ctx.state())
        .await?;
    let provider = ListingTable::try_new(config)?
        .with_cache(ctx.runtime_env().cache_manager.get_file_statistic_cache());
    ctx.read_table(Arc::new(provider))
}

#[cfg(test)]
mod tests {
    use super::*;
    use nu_protocol::Span;

    /// A working directory whose name contains glob metacharacters.
    fn bracket_dir() -> (tempfile::TempDir, PathBuf) {
        let tmp = tempfile::tempdir().expect("tempdir");
        let dir = tmp.path().join("[2026]-data");
        std::fs::create_dir(&dir).expect("create dir");
        std::fs::write(dir.join("a.csv"), "x\n1\n2\n").expect("write a.csv");
        std::fs::write(dir.join("b.csv"), "x\n3\n").expect("write b.csv");
        (tmp, dir)
    }

    fn count_rows(url: ListingTableUrl) -> usize {
        let rt = tokio::runtime::Runtime::new().expect("runtime");
        let ctx = SessionContext::new();
        rt.block_on(async {
            let df = read_listing(&ctx, url, CsvReadOptions::new()).await?;
            df.count().await
        })
        .expect("read csv")
    }

    #[test]
    fn relative_file_in_bracketed_cwd() {
        let (_tmp, dir) = bracket_dir();
        let url = table_url(Path::new("a.csv"), &dir, Span::test_data()).expect("url");
        assert_eq!(count_rows(url), 2);
    }

    #[test]
    fn user_glob_in_bracketed_cwd() {
        let (_tmp, dir) = bracket_dir();
        let url = table_url(Path::new("*.csv"), &dir, Span::test_data()).expect("url");
        assert_eq!(count_rows(url), 3);
    }

    fn kind_error(path: &Path) -> String {
        match file_kind(path, None, Span::test_data(), Span::test_data()) {
            Ok(_) => panic!("expected an error for {path:?}"),
            Err(e) => e.to_string(),
        }
    }

    #[test]
    fn file_kind_errors_are_specific() {
        let (_tmp, dir) = bracket_dir();
        assert!(kind_error(&dir).contains("directory"));
        assert!(kind_error(&dir.join("*")).contains("glob without a file extension"));
        assert!(kind_error(&dir.join("README")).contains("path without a file extension"));
        assert!(kind_error(&dir.join("notes.txt")).contains("'.txt'"));
        assert!(file_kind(&dir, Some("csv"), Span::test_data(), Span::test_data()).is_ok());
    }

    /// Reads `typed` (relative to `cwd`) the way `scan` does, with default
    /// options apart from the file extension and the TSV delimiter.
    fn read_kind(cwd: &Path, typed: &str, kind: FileKind) -> usize {
        let typed = Path::new(typed);
        let url = table_url(typed, cwd, Span::test_data()).expect("url");
        let ext = listing_extension(&url, &cwd.join(typed), kind);
        let ext = ext.as_str();
        let ctx = SessionContext::new();
        let rt = tokio::runtime::Runtime::new().expect("runtime");
        rt.block_on(async {
            let df = match kind {
                FileKind::Parquet => {
                    let opts = ParquetReadOptions::default().file_extension(ext);
                    read_listing(&ctx, url, opts).await?
                }
                FileKind::Csv | FileKind::Tsv => {
                    let mut opts = CsvReadOptions::new().file_extension(ext);
                    if kind == FileKind::Tsv {
                        opts = opts.delimiter(b'\t');
                    }
                    read_listing(&ctx, url, opts).await?
                }
                FileKind::Ndjson | FileKind::Json => {
                    let opts = JsonReadOptions::default().file_extension(ext);
                    read_listing(&ctx, url, opts).await?
                }
                FileKind::Arrow => {
                    let opts = ArrowReadOptions {
                        file_extension: ext,
                        ..Default::default()
                    };
                    read_listing(&ctx, url, opts).await?
                }
            };
            df.count().await
        })
        .unwrap_or_else(|e| panic!("reading {typed:?} as {kind:?}: {e}"))
    }

    fn write_batch_files(dir: &Path) {
        use datafusion::arrow::array::Int64Array;
        use datafusion::arrow::datatypes::{DataType, Field, Schema};
        use datafusion::arrow::ipc::writer::FileWriter;
        use datafusion::arrow::record_batch::RecordBatch;

        let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));
        let batch =
            RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(vec![1, 2]))])
                .expect("batch");

        for name in ["x.arrow", "y.arrow"] {
            let file = std::fs::File::create(dir.join(name)).expect("create arrow");
            let mut writer = FileWriter::try_new(file, &schema).expect("arrow writer");
            writer.write(&batch).expect("write arrow");
            writer.finish().expect("finish arrow");
        }

        let file = std::fs::File::create(dir.join("x.pq")).expect("create parquet");
        let mut writer = datafusion::parquet::arrow::ArrowWriter::try_new(file, schema, None)
            .expect("parquet writer");
        writer.write(&batch).expect("write parquet");
        writer.close().expect("close parquet");
    }

    #[test]
    fn reads_extensions_datafusion_does_not_default_to() {
        let (_tmp, dir) = bracket_dir();
        std::fs::write(dir.join("a.tsv"), "x\ty\n1\t2\n3\t4\n").unwrap();
        std::fs::write(dir.join("b.tsv"), "x\ty\n5\t6\n").unwrap();
        std::fs::write(dir.join("a.ndjson"), "{\"x\":1}\n{\"x\":2}\n").unwrap();
        std::fs::write(dir.join("notes.txt"), "x\n1\n").unwrap();
        std::fs::write(dir.join("README"), "x\n1\n2\n3\n").unwrap();
        write_batch_files(&dir);

        assert_eq!(read_kind(&dir, "a.tsv", FileKind::Tsv), 2);
        assert_eq!(read_kind(&dir, "x.pq", FileKind::Parquet), 2);
        assert_eq!(read_kind(&dir, "a.ndjson", FileKind::Ndjson), 2);
        assert_eq!(read_kind(&dir, "notes.txt", FileKind::Csv), 1);
        assert_eq!(read_kind(&dir, "README", FileKind::Csv), 3);
        assert_eq!(read_kind(&dir, "*.tsv", FileKind::Tsv), 3);
        assert_eq!(read_kind(&dir, "*.pq", FileKind::Parquet), 2);
        // A directory picks files by the type's usual extension.
        assert_eq!(read_kind(&dir, ".", FileKind::Tsv), 3);
    }

    #[test]
    fn arrow_is_a_listing_scan() {
        let (_tmp, dir) = bracket_dir();
        write_batch_files(&dir);
        assert_eq!(read_kind(&dir, "x.arrow", FileKind::Arrow), 2);
        assert_eq!(read_kind(&dir, "*.arrow", FileKind::Arrow), 4);
        assert_eq!(read_kind(&dir, ".", FileKind::Arrow), 4);
    }
}
