use crate::{
    api::api::KVEngine,
    command::{
        FtsCommandEngine, ParseError, Response, execute_command, execute_command_async,
        parse_command,
    },
    sql::{QueryResult, SqlDatabase, SqlValue},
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
                Ok(Response::Value(value)) => writeln!(stdout, "{value}")?,
                Ok(Response::Document(Some(document))) => writeln!(
                    stdout,
                    "{}",
                    String::from_utf8_lossy(&document).escape_default()
                )?,
                Ok(Response::Document(None)) => writeln!(stdout, "(nil)")?,
                Ok(Response::SearchResults(hits)) => {
                    if hits.is_empty() {
                        writeln!(stdout, "(no results)")?;
                    } else {
                        for hit in hits {
                            writeln!(
                                stdout,
                                "{}\t{}",
                                hit.id.as_str().escape_default(),
                                String::from_utf8_lossy(&hit.document).escape_default()
                            )?;
                        }
                    }
                }
                Ok(Response::RankedSearchResults(hits)) => {
                    if hits.is_empty() {
                        writeln!(stdout, "(no results)")?;
                    } else {
                        for hit in hits {
                            writeln!(
                                stdout,
                                "{:.6}\t{}\t{}",
                                hit.score,
                                hit.id.as_str().escape_default(),
                                String::from_utf8_lossy(&hit.document).escape_default()
                            )?;
                        }
                    }
                }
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
            Ok(QueryResult::DdlOk) => writeln!(stdout, "OK")?,
            Ok(QueryResult::AffectedRows(count)) => writeln!(stdout, "OK ({count} rows)")?,
            Ok(QueryResult::Rows { columns, rows }) => {
                writeln!(stdout, "{}", columns.join("\t"))?;
                for row in rows {
                    let rendered: Vec<String> = row.iter().map(format_sql_value).collect();
                    writeln!(stdout, "{}", rendered.join("\t"))?;
                }
            }
            Ok(QueryResult::Explain(plan)) => {
                writeln!(stdout, "TABLE {}", plan.table)?;
                for partition in plan.scanned_partitions {
                    writeln!(
                        stdout,
                        "SCAN {} (file_id={}) {:?}",
                        partition.partition_name, partition.file_id, partition.access
                    )?;
                }
                if !plan.pruned_partitions.is_empty() {
                    writeln!(stdout, "PRUNED {}", plan.pruned_partitions.join(", "))?;
                }
            }
            Err(err) => writeln!(stdout, "ERR {err}")?,
        }
    }

    Ok(())
}
