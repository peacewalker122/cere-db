use std::collections::BTreeMap;
use std::sync::Arc;

use ceredb::repl::{run_raft_sql_repl, run_repl_async, run_sql_repl};
use ceredb::storage::experimental::{StorageKind, classify_storage_root};
use ceredb::storage::kv2::RaftKV2;
use ceredb::{
    ClientEntrypoint, Config, ExperimentalEngine, FtsIndex, KV2, KvBackend, KvEntrypoint,
    MultiClientServer, RaftSqlDatabase, RaftSqlEntrypoint, ServerConfig, SqlDatabase,
    SqlEntrypoint, TcpTransport, TokioSpawner,
};
use clap::Parser;
use log::info;
use tokio_util::sync::CancellationToken;

async fn run_tcp_server<E: ClientEntrypoint>(
    server_config: ServerConfig,
    entrypoint: Arc<E>,
) -> Result<(), ceredb::error::DBError> {
    let transport =
        TcpTransport::bind(&server_config.listen_addr, server_config.max_line_bytes).await?;
    let addr = transport.local_addr()?;
    info!(
        "ceredb multi-client {} server listening on {addr}",
        entrypoint.name()
    );
    let server = MultiClientServer::new(server_config, entrypoint, Arc::new(TokioSpawner))?;
    let shutdown = CancellationToken::new();
    let signal_shutdown = shutdown.clone();
    tokio::spawn(async move {
        if tokio::signal::ctrl_c().await.is_ok() {
            signal_shutdown.cancel();
        }
    });
    let metrics = server.serve(transport, shutdown).await?;
    info!(
        "ceredb server stopped: accepted={}, peak_active={}, requests={}",
        metrics.accepted_clients, metrics.peak_active_clients, metrics.total_requests
    );
    Ok(())
}

#[tokio::main]
async fn main() {
    // Parse command line arguments
    let config = Config::parse();

    // Initialize logger
    config.init_logger();

    info!("Starting wasm-kv key-value store CLI");
    info!("Data directory: {}", config.data_dir);
    info!("Log level: {:?}", config.get_log_level());

    // Build storage configuration from CLI args
    let storage_config = match config.to_storage_config() {
        Ok(cfg) => cfg,
        Err(err) => {
            eprintln!("Invalid configuration: {err}");
            return;
        }
    };

    info!("Memtable size threshold: {} MB", config.memtable_size_mb);
    info!("SSTable block size: {} KB", config.block_size_kb);
    info!("Max Level-0 files: {}", config.max_level0_files);

    let server_config = match config.to_server_config() {
        Ok(cfg) => cfg,
        Err(err) => {
            eprintln!("Invalid configuration: {err}");
            return;
        }
    };

    if config.sql_mode && config.raft_mode {
        let raft_sql_config = match config.to_raft_sql_config() {
            Ok(cfg) => cfg,
            Err(err) => {
                eprintln!("Invalid configuration: {err}");
                return;
            }
        };
        let peers = match config.parse_raft_peers() {
            Ok(peers) => peers,
            Err(err) => {
                eprintln!("Invalid configuration: {err}");
                return;
            }
        };
        let db = match RaftSqlDatabase::open(&config.data_dir, raft_sql_config).await {
            Ok(db) => Arc::new(db),
            Err(err) => {
                eprintln!("Failed to initialize RaftSqlDatabase: {err}");
                return;
            }
        };
        if config.raft_init {
            let mut members = BTreeMap::new();
            members.insert(config.raft_node_id, db.http_addr().to_string());
            for (id, addr) in peers {
                members.insert(id, addr);
            }
            if let Err(err) = db.initialize_cluster(members).await {
                eprintln!("Failed to initialize Raft SQL cluster: {err}");
                let _ = db.shutdown().await;
                return;
            }
        }
        if server_config.enabled {
            let entrypoint = Arc::new(RaftSqlEntrypoint::new(Arc::clone(&db)));
            if let Err(err) = run_tcp_server(server_config, entrypoint).await {
                eprintln!("Raft SQL server error: {err}");
            }
        } else if let Err(err) = run_raft_sql_repl(&db).await {
            eprintln!("Raft SQL REPL error: {err}");
        }
        if let Err(err) = db.shutdown().await {
            eprintln!("RaftSqlDatabase shutdown error: {err}");
        }
        return;
    }

    if config.sql_mode {
        let sql_config = match config.to_sql_config() {
            Ok(sql_config) => sql_config,
            Err(err) => {
                eprintln!("Invalid configuration: {err}");
                return;
            }
        };
        let db = match SqlDatabase::open(&config.data_dir, sql_config) {
            Ok(db) => db,
            Err(err) => {
                eprintln!("Failed to initialize SqlDatabase: {err}");
                return;
            }
        };
        if server_config.enabled {
            let entrypoint = Arc::new(SqlEntrypoint::new(Arc::new(db)));
            if let Err(err) = run_tcp_server(server_config, entrypoint).await {
                eprintln!("SQL server error: {err}");
            }
        } else if let Err(err) = run_sql_repl(&db) {
            eprintln!("SQL REPL error: {err}");
        }
        return;
    }

    if config.raft_mode {
        info!("Raft mode: enabled");
        let raft_config = config
            .to_raft_node_config()
            .expect("raft config should be valid");
        info!("Raft node ID: {}", raft_config.node_id);
        info!("Raft peers: {:?}", raft_config.peers);
        info!("Raft HTTP bind: {}", raft_config.http_bind);

        let mut kv = match RaftKV2::open(&config.data_dir, storage_config, raft_config).await {
            Ok(engine) => engine,
            Err(err) => {
                eprintln!("Failed to initialize RaftKV2 engine: {err}");
                return;
            }
        };

        if server_config.enabled {
            let entrypoint = Arc::new(KvEntrypoint::new(KvBackend::Raft(kv)));
            if let Err(err) = run_tcp_server(server_config, Arc::clone(&entrypoint)).await {
                eprintln!("Raft server error: {err}");
            }
            if let Some(KvBackend::Raft(kv)) = entrypoint.take_backend().await {
                kv.raft_layer().shutdown().await;
            }
        } else {
            if let Err(err) = run_repl_async(&mut kv).await {
                eprintln!("REPL error: {err}");
            }
            kv.raft_layer().shutdown().await;
        }
    } else {
        info!("Raft mode: disabled (single-node storage mode)");

        let storage_kind = match classify_storage_root(&config.data_dir).await {
            Ok(kind) => kind,
            Err(err) => {
                eprintln!("Failed to select standalone storage engine: {err}");
                return;
            }
        };

        match storage_kind {
            StorageKind::Experimental => {
                let engine =
                    match ExperimentalEngine::open_with_config(&config.data_dir, storage_config)
                        .await
                    {
                        Ok(engine) => engine,
                        Err(err) => {
                            eprintln!("Failed to initialize ExperimentalEngine: {err}");
                            return;
                        }
                    };

                let mut index = match FtsIndex::open(engine).await {
                    Ok(index) => index,
                    Err(err) => {
                        eprintln!("Failed to initialize FTS index: {err}");
                        return;
                    }
                };

                if server_config.enabled {
                    let entrypoint = Arc::new(KvEntrypoint::new(KvBackend::Experimental(index)));
                    let server_result = run_tcp_server(server_config, Arc::clone(&entrypoint)).await;
                    let shutdown_result = match entrypoint.take_backend().await {
                        Some(KvBackend::Experimental(index)) => {
                            let mut engine = index.into_inner();
                            engine.shutdown().await
                        }
                        _ => Ok(()),
                    };
                    if let Err(err) = server_result {
                        eprintln!("Server error: {err}");
                    }
                    if let Err(err) = shutdown_result {
                        eprintln!("ExperimentalEngine shutdown error: {err}");
                    }
                } else {
                    let repl_result = run_repl_async(&mut index).await;
                    let mut engine = index.into_inner();
                    let shutdown_result = engine.shutdown().await;
                    if let Err(err) = repl_result {
                        eprintln!("REPL error: {err}");
                    }
                    if let Err(err) = shutdown_result {
                        eprintln!("ExperimentalEngine shutdown error: {err}");
                    }
                }
            }
            StorageKind::Kv2 => {
                let engine = match KV2::open(&config.data_dir, storage_config).await {
                    Ok(engine) => engine,
                    Err(err) => {
                        eprintln!("Failed to initialize KV2 engine: {err}");
                        return;
                    }
                };

                let mut index = match FtsIndex::open(engine).await {
                    Ok(index) => index,
                    Err(err) => {
                        eprintln!("Failed to initialize FTS index: {err}");
                        return;
                    }
                };

                if server_config.enabled {
                    let entrypoint = Arc::new(KvEntrypoint::new(KvBackend::Kv2(index)));
                    let server_result = run_tcp_server(server_config, Arc::clone(&entrypoint)).await;
                    let shutdown_result = match entrypoint.take_backend().await {
                        Some(KvBackend::Kv2(index)) => {
                            let mut engine = index.into_inner();
                            engine.shutdown().await
                        }
                        _ => Ok(()),
                    };
                    if let Err(err) = server_result {
                        eprintln!("Server error: {err}");
                    }
                    if let Err(err) = shutdown_result {
                        eprintln!("KV2 shutdown error: {err}");
                    }
                } else {
                    let repl_result = run_repl_async(&mut index).await;
                    let mut engine = index.into_inner();
                    let shutdown_result = engine.shutdown().await;
                    if let Err(err) = repl_result {
                        eprintln!("REPL error: {err}");
                    }
                    if let Err(err) = shutdown_result {
                        eprintln!("KV2 shutdown error: {err}");
                    }
                }
            }
        }
    }
}
