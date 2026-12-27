use crate::{
    api::api::KVEngine,
    command::{
        FtsCommandEngine, Response, execute_command, execute_command_async, format_parse_error,
        parse_command,
    },
    error::DBError,
    sql::{
        QueryResult, RaftSqlDatabase, ScanAccess, SqlDatabase, SqlValue,
        parser::{SqlStatement, parse_sql_batch},
    },
};
use std::io::{self, BufRead, Write};

pub(crate) enum SqlTxStep {
    Ok(&'static str),
    Err(&'static str),
    ExecuteSingle,
    ExecuteCommit(Vec<String>),
}

pub(crate) fn trim_sql_line(line: &str) -> &str {
    line.trim().trim_end_matches(';').trim()
}

pub(crate) fn is_exit_command(trimmed: &str) -> bool {
    trimmed.eq_ignore_ascii_case("exit") || trimmed.eq_ignore_ascii_case("quit")
}

pub(crate) fn step_sql_tx(tx_buffer: &mut Option<Vec<String>>, trimmed: &str) -> SqlTxStep {
    let control = match parse_sql_batch(trimmed) {
        Ok(stmts) if stmts.len() == 1 => match stmts[0] {
            SqlStatement::Begin => Some(SqlStatement::Begin),
            SqlStatement::Commit => Some(SqlStatement::Commit),
            SqlStatement::Rollback => Some(SqlStatement::Rollback),
            _ => None,
        },
        _ => None,
    };

    match control {
        Some(SqlStatement::Begin) => {
            if tx_buffer.is_some() {
                SqlTxStep::Err("transaction already in progress")
            } else {
                *tx_buffer = Some(Vec::new());
                SqlTxStep::Ok("OK (BEGIN)")
            }
        }
        Some(SqlStatement::Rollback) => {
            if tx_buffer.take().is_some() {
                SqlTxStep::Ok("OK (ROLLBACK)")
            } else {
                SqlTxStep::Err("no transaction in progress")
            }
        }
        Some(SqlStatement::Commit) => match tx_buffer.take() {
            None => SqlTxStep::Err("no transaction in progress"),
            Some(stmts) if stmts.is_empty() => SqlTxStep::Ok("OK (COMMIT)"),
            Some(stmts) => SqlTxStep::ExecuteCommit(stmts),
        },
        _ => {
            if let Some(buffer) = tx_buffer.as_mut() {
                buffer.push(trimmed.to_string());
                SqlTxStep::Ok("QUEUED")
            } else {
                SqlTxStep::ExecuteSingle
            }
        }
    }
}

fn read_prompt_line(
    stdin: &mut io::StdinLock<'_>,
    stdout: &mut io::Stdout,
    prompt: &str,
    line: &mut String,
) -> io::Result<bool> {
    write!(stdout, "{prompt}")?;
    stdout.flush()?;
    line.clear();
    Ok(stdin.read_line(line)? > 0)
}

fn write_command_outcome(
    stdout: &mut io::Stdout,
    outcome: Result<Response, DBError>,
) -> io::Result<bool> {
    match outcome {
        Ok(response) => {
            writeln!(stdout, "{}", format_command_response(&response))?;
            Ok(response == Response::Bye)
        }
        Err(err) => {
            writeln!(stdout, "ERR {err}")?;
            Ok(false)
        }
    }
}

fn format_hits<T>(hits: &[T], fmt: impl Fn(&T) -> String) -> String {
    if hits.is_empty() {
        "(no results)".to_string()
    } else {
        hits.iter().map(fmt).collect::<Vec<_>>().join("\n")
    }
}

pub fn run_repl<E: KVEngine>(engine: &mut E) -> io::Result<()> {
    let stdin = io::stdin();
    let mut stdin_lock = stdin.lock();
    let mut stdout = io::stdout();
    let mut line = String::new();
    writeln!(
        stdout,
        "wasm-kv CLI REPL (SET/GET/DELETE/BATCH). Type EXIT to quit."
    )?;
    while read_prompt_line(&mut stdin_lock, &mut stdout, "> ", &mut line)? {
        match parse_command(&line) {
            Ok(command) => {
                if write_command_outcome(&mut stdout, execute_command(engine, command))? {
                    break;
                }
            }
            Err(err) => {
                if let Some(message) = format_parse_error(&err) {
                    writeln!(stdout, "ERR {message}")?;
                }
            }
        }
    }
    Ok(())
}

pub async fn run_repl_async<E: FtsCommandEngine>(engine: &mut E) -> io::Result<()> {
    let stdin = io::stdin();
    let mut stdin_lock = stdin.lock();
    let mut stdout = io::stdout();
    let mut line = String::new();
    writeln!(
        stdout,
        "wasm-kv CLI REPL (SET/GET/DELETE/BATCH/DOC/FTS). Type EXIT to quit."
    )?;
    while read_prompt_line(&mut stdin_lock, &mut stdout, "> ", &mut line)? {
        match parse_command(&line) {
            Ok(command) => {
                if write_command_outcome(&mut stdout, execute_command_async(engine, command).await)?
                {
                    break;
                }
            }
            Err(err) => {
                if let Some(message) = format_parse_error(&err) {
                    writeln!(stdout, "ERR {message}")?;
                }
            }
        }
    }
    Ok(())
}

fn format_sql_value(value: &SqlValue) -> String {
    match value {
        SqlValue::Null => "NULL".to_string(),
        SqlValue::Int(v) => v.to_string(),
        SqlValue::BigInt(v) => v.to_string(),
        SqlValue::Double(v) => v.to_string(),
        SqlValue::Boolean(v) => v.to_string(),
        SqlValue::Text(v) => v.clone(),
        SqlValue::Blob(bytes) => {
            let mut out = String::with_capacity(2 + bytes.len() * 2);
            out.push_str("\\x");
            for byte in bytes {
                out.push_str(&format!("{byte:02x}"));
            }
            out
        }
        SqlValue::Timestamp(micros) => micros.to_string(),
    }
}

pub(crate) fn format_command_response(response: &Response) -> String {
    match response {
        Response::Ok => "OK".to_string(),
        Response::Nil | Response::Document(None) => "(nil)".to_string(),
        Response::Bye => "bye".to_string(),
        Response::Value(value) => value.clone(),
        Response::Document(Some(document)) => {
            String::from_utf8_lossy(document).escape_default().to_string()
        }
        Response::SearchResults(hits) => format_hits(hits, |hit| {
            format!(
                "{}\t{}",
                hit.id.as_str().escape_default(),
                String::from_utf8_lossy(&hit.document).escape_default()
            )
        }),
        Response::RankedSearchResults(hits) => format_hits(hits, |hit| {
            format!(
                "{:.6}\t{}\t{}",
                hit.score,
                hit.id.as_str().escape_default(),
                String::from_utf8_lossy(&hit.document).escape_default()
            )
        }),
    }
}

pub(crate) fn format_sql_result(result: QueryResult) -> String {
    match result {
        QueryResult::DdlOk => "OK".to_string(),
        QueryResult::AffectedRows(count) => format!("OK ({count} rows)"),
        QueryResult::Rows { columns, rows } => {
            let mut lines = Vec::with_capacity(1 + rows.len());
            lines.push(columns.join("\t"));
            for row in rows {
                let rendered: Vec<String> = row.iter().map(format_sql_value).collect();
                lines.push(rendered.join("\t"));
            }
            lines.join("\n")
        }
        QueryResult::Explain(plan) => {
            let mut lines = Vec::with_capacity(2 + plan.scanned_partitions.len());
            lines.push(format!("TABLE {}", plan.table));
            for partition in plan.scanned_partitions {
                let access = match partition.access {
                    ScanAccess::IndexScan {
                        index_name,
                        index_file_id,
                        order_matches,
                        ..
                    } => format!(
                        "INDEX {index_name} (file_id={index_file_id}, ordered={order_matches})"
                    ),
                    other => format!("{other:?}"),
                };
                lines.push(format!(
                    "SCAN {} (file_id={}) {access}",
                    partition.partition_name, partition.file_id
                ));
            }
            if !plan.pruned_partitions.is_empty() {
                lines.push(format!("PRUNED {}", plan.pruned_partitions.join(", ")));
            }
            lines.join("\n")
        }
    }
}

pub(crate) fn format_sql_results(results: Vec<QueryResult>) -> String {
    results
        .into_iter()
        .map(format_sql_result)
        .collect::<Vec<_>>()
        .join("\n---\n")
}

pub fn run_sql_repl(db: &SqlDatabase) -> io::Result<()> {
    let stdin = io::stdin();
    let mut stdin_lock = stdin.lock();
    let mut stdout = io::stdout();
    let mut line = String::new();
    writeln!(stdout, "ceredb SQL REPL. Type EXIT to quit.")?;
    while read_prompt_line(&mut stdin_lock, &mut stdout, "sql> ", &mut line)? {
        let trimmed = trim_sql_line(&line);
        if trimmed.is_empty() {
            continue;
        }
        if is_exit_command(trimmed) {
            writeln!(stdout, "bye")?;
            break;
        }
        match db.execute(trimmed) {
            Ok(result) => writeln!(stdout, "{}", format_sql_result(result))?,
            Err(err) => writeln!(stdout, "ERR {err}")?,
        }
    }
    Ok(())
}

pub async fn run_raft_sql_repl(db: &RaftSqlDatabase) -> io::Result<()> {
    let stdin = io::stdin();
    let mut stdin_lock = stdin.lock();
    let mut stdout = io::stdout();
    let mut line = String::new();
    let mut tx_buffer: Option<Vec<String>> = None;
    writeln!(
        stdout,
        "ceredb Raft SQL REPL (BEGIN/COMMIT/ROLLBACK). Type EXIT to quit."
    )?;
    loop {
        let prompt = if tx_buffer.is_some() {
            "raft-sql*> "
        } else {
            "raft-sql> "
        };
        if !read_prompt_line(&mut stdin_lock, &mut stdout, prompt, &mut line)? {
            break;
        }
        let trimmed = trim_sql_line(&line);
        if trimmed.is_empty() {
            continue;
        }
        if is_exit_command(trimmed) {
            writeln!(stdout, "bye")?;
            break;
        }
        match step_sql_tx(&mut tx_buffer, trimmed) {
            SqlTxStep::Ok(message) => writeln!(stdout, "{message}")?,
            SqlTxStep::Err(message) => writeln!(stdout, "ERR {message}")?,
            SqlTxStep::ExecuteCommit(stmts) => {
                let refs: Vec<&str> = stmts.iter().map(String::as_str).collect();
                match db.execute_transaction_async(&refs).await {
                    Ok(results) => writeln!(stdout, "{}", format_sql_results(results))?,
                    Err(err) => writeln!(stdout, "ERR {err}")?,
                }
            }
            SqlTxStep::ExecuteSingle => match db.execute_async(trimmed).await {
                Ok(result) => writeln!(stdout, "{}", format_sql_result(result))?,
                Err(err) => writeln!(stdout, "ERR {err}")?,
            },
        }
    }
    Ok(())
}
