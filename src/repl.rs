use crate::{
    api::api::KVEngine,
    command::{
        FtsCommandEngine, ParseError, Response, execute_command, execute_command_async,
        parse_command,
    },
    sql::{
        QueryResult, RaftSqlDatabase, ScanAccess, SqlDatabase, SqlValue,
        parser::{SqlStatement, parse_sql_batch},
    },
};
use std::io::{self, BufRead, Write};

fn format_response(response: &Response) -> &'static str {
    match response {
        Response::Ok => "OK",
        Response::Nil => "(nil)",
        Response::Bye => "bye",
        Response::Value(_) => "",
        Response::Document(_) | Response::SearchResults(_) | Response::RankedSearchResults(_) => "",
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

    loop {
        write!(stdout, "> ")?;
        stdout.flush()?;

        line.clear();
        let bytes_read = stdin_lock.read_line(&mut line)?;
        if bytes_read == 0 {
            break;
        }

        match parse_command(&line) {
            Ok(command) => match execute_command(engine, command) {
                Ok(Response::Value(value)) => writeln!(stdout, "{value}")?,
                Ok(response) => {
                    writeln!(stdout, "{}", format_response(&response))?;
                    if response == Response::Bye {
                        break;
                    }
                }
                Err(err) => writeln!(stdout, "ERR {err}")?,
            },
            Err(ParseError::Empty) => continue,
            Err(ParseError::UnknownCommand(command)) => {
                writeln!(stdout, "ERR unknown command: {command}")?
            }
            Err(ParseError::InvalidArity { expected, .. }) => {
                writeln!(stdout, "ERR usage: {expected}")?
            }
            Err(ParseError::UnterminatedQuotedValue) => {
                writeln!(stdout, "ERR unterminated quoted value")?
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

    loop {
        write!(stdout, "> ")?;
        stdout.flush()?;

        line.clear();
        let bytes_read = stdin_lock.read_line(&mut line)?;
        if bytes_read == 0 {
            break;
        }

        match parse_command(&line) {
            Ok(command) => match execute_command_async(engine, command).await {
                Ok(response) => {
                    writeln!(stdout, "{}", format_command_response(&response))?;
                    if response == Response::Bye {
                        break;
                    }
                }
                Err(err) => writeln!(stdout, "ERR {err}")?,
            },
            Err(ParseError::Empty) => continue,
            Err(ParseError::UnknownCommand(command)) => {
                writeln!(stdout, "ERR unknown command: {command}")?
            }
            Err(ParseError::InvalidArity { expected, .. }) => {
                writeln!(stdout, "ERR usage: {expected}")?
            }
            Err(ParseError::UnterminatedQuotedValue) => {
                writeln!(stdout, "ERR unterminated quoted value")?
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
        Response::Value(value) => value.clone(),
        Response::Document(Some(document)) => {
            String::from_utf8_lossy(document).escape_default().to_string()
        }
        Response::Document(None) => "(nil)".to_string(),
        Response::SearchResults(hits) => {
            if hits.is_empty() {
                "(no results)".to_string()
            } else {
                hits.iter()
                    .map(|hit| {
                        format!(
                            "{}\t{}",
                            hit.id.as_str().escape_default(),
                            String::from_utf8_lossy(&hit.document).escape_default()
                        )
                    })
                    .collect::<Vec<_>>()
                    .join("\n")
            }
        }
        Response::RankedSearchResults(hits) => {
            if hits.is_empty() {
                "(no results)".to_string()
            } else {
                hits.iter()
                    .map(|hit| {
                        format!(
                            "{:.6}\t{}\t{}",
                            hit.score,
                            hit.id.as_str().escape_default(),
                            String::from_utf8_lossy(&hit.document).escape_default()
                        )
                    })
                    .collect::<Vec<_>>()
                    .join("\n")
            }
        }
        other => format_response(other).to_string(),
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

    loop {
        write!(stdout, "sql> ")?;
        stdout.flush()?;

        line.clear();
        let bytes_read = stdin_lock.read_line(&mut line)?;
        if bytes_read == 0 {
            break;
        }

        let trimmed = line.trim().trim_end_matches(';').trim();
        if trimmed.is_empty() {
            continue;
        }
        if trimmed.eq_ignore_ascii_case("exit") || trimmed.eq_ignore_ascii_case("quit") {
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
        if tx_buffer.is_some() {
            write!(stdout, "raft-sql*> ")?;
        } else {
            write!(stdout, "raft-sql> ")?;
        }
        stdout.flush()?;

        line.clear();
        let bytes_read = stdin_lock.read_line(&mut line)?;
        if bytes_read == 0 {
            break;
        }

        let trimmed = line.trim().trim_end_matches(';').trim();
        if trimmed.is_empty() {
            continue;
        }
        if trimmed.eq_ignore_ascii_case("exit") || trimmed.eq_ignore_ascii_case("quit") {
            writeln!(stdout, "bye")?;
            break;
        }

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
                    writeln!(stdout, "ERR transaction already in progress")?;
                } else {
                    tx_buffer = Some(Vec::new());
                    writeln!(stdout, "OK (BEGIN)")?;
                }
            }
            Some(SqlStatement::Rollback) => {
                if tx_buffer.take().is_some() {
                    writeln!(stdout, "OK (ROLLBACK)")?;
                } else {
                    writeln!(stdout, "ERR no transaction in progress")?;
                }
            }
            Some(SqlStatement::Commit) => {
                let Some(stmts) = tx_buffer.take() else {
                    writeln!(stdout, "ERR no transaction in progress")?;
                    continue;
                };
                if stmts.is_empty() {
                    writeln!(stdout, "OK (COMMIT)")?;
                    continue;
                }
                let refs: Vec<&str> = stmts.iter().map(String::as_str).collect();
                match db.execute_transaction_async(&refs).await {
                    Ok(results) => writeln!(stdout, "{}", format_sql_results(results))?,
                    Err(err) => writeln!(stdout, "ERR {err}")?,
                }
            }
            _ => {
                if let Some(buffer) = tx_buffer.as_mut() {
                    buffer.push(trimmed.to_string());
                    writeln!(stdout, "QUEUED")?;
                } else {
                    match db.execute_async(trimmed).await {
                        Ok(result) => writeln!(stdout, "{}", format_sql_result(result))?,
                        Err(err) => writeln!(stdout, "ERR {err}")?,
                    }
                }
            }
        }
    }

    Ok(())
}
