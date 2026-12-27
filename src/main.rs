use std::collections::BTreeMap;
use std::sync::Arc;

use ceredb::api::api::AsyncKVEngine;
use ceredb::error::DBError;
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

trait StandaloneEngine: AsyncKVEngine + Sized + 'static {
    const NAME: &'static str;

    fn into_backend(index: FtsIndex<Self>) -> KvBackend;
    fn take_from_backend(backend: KvBackend) -> Option<FtsIndex<Self>>;
    async fn shutdown_engine(&mut self) -> Result<(), DBError>;
}

impl StandaloneEngine for ExperimentalEngine {
    const NAME: &'static str = "ExperimentalEngine";

    fn into_backend(index: FtsIndex<Self>) -> KvBackend {
        KvBackend::Experimental(index)
    }

    fn take_from_backend(backend: KvBackend) -> Option<FtsIndex<Self>> {
        match backend {
            KvBackend::Experimental(index) => Some(index),
            _ => None,
        }
    }

    async fn shutdown_engine(&mut self) -> Result<(), DBError> {
        self.shutdown().await
    }
}

impl StandaloneEngine for KV2 {
    const NAME: &'static str = "KV2";

    fn into_backend(index: FtsIndex<Self>) -> KvBackend {
        KvBackend::Kv2(index)
    }

    fn take_from_backend(backend: KvBackend) -> Option<FtsIndex<Self>> {
        match backend {
            KvBackend::Kv2(index) => Some(index),
            _ => None,
        }
    }

    async fn shutdown_engine(&mut self) -> Result<(), DBError> {
        self.shutdown().await
    }
}

async fn run_standalone_fts<E: StandaloneEngine>(engine: E, server_config: ServerConfig) {
    let mut index = match FtsIndex::open(engine).await {
        Ok(index) => index,
        Err(err) => {
            eprintln!("Failed to initialize FTS index: {err}");
            return;
        }
    };
    let (io_label, io_result, shutdown_result) = if server_config.enabled {
        let entrypoint = Arc::new(KvEntrypoint::new(E::into_backend(index)));
        let server_result = run_tcp_server(server_config, Arc::clone(&entrypoint)).await;
        let shutdown_result = match entrypoint.take_backend().await.and_then(E::take_from_backend) {
            Some(index) => index.into_inner().shutdown_engine().await,
            None => Ok(()),
        };
        ("Server", server_result, shutdown_result)
    } else {
        let repl_result = run_repl_async(&mut index)
            .await
            .map_err(|err| DBError::StorageError(err.to_string()));
        let shutdown_result = index.into_inner().shutdown_engine().await;
        ("REPL", repl_result, shutdown_result)
    };
    if let Err(err) = io_result {
        eprintln!("{io_label} error: {err}");
    }
    if let Err(err) = shutdown_result {
        eprintln!("{} shutdown error: {err}", E::NAME);
    }
}

async fn run_tcp_server<E: ClientEntrypoint>(
    server_config: ServerConfig,
    entrypoint: Arc<E>,
) -> Result<(), DBError> {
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

async fn run() -> Result<(), String> {
    let config = Config::parse();
    config.init_logger();

    info!("Starting wasm-kv key-value store CLI");
    info!("Data directory: {}", config.data_dir);
    info!("Log level: {:?}", config.get_log_level());

    let storage_config = config
        .to_storage_config()
        .map_err(|err| format!("Invalid configuration: {err}"))?;

    info!("Memtable size threshold: {} MB", config.memtable_size_mb);
    info!("SSTable block size: {} KB", config.block_size_kb);
    info!("Max Level-0 files: {}", config.max_level0_files);

    let server_config = config
        .to_server_config()
        .map_err(|err| format!("Invalid configuration: {err}"))?;

    if config.sql_mode && config.raft_mode {
        let raft_sql_config = config
            .to_raft_sql_config()
            .map_err(|err| format!("Invalid configuration: {err}"))?;
        let peers = raft_sql_config.peers.clone();
        let db = Arc::new(
            RaftSqlDatabase::open(&config.data_dir, raft_sql_config)
                .await
                .map_err(|err| format!("Failed to initialize RaftSqlDatabase: {err}"))?,
        );
        if config.raft_init {
            let mut members = BTreeMap::from([(config.raft_node_id, db.http_addr().to_string())]);
            members.extend(peers);
            if let Err(err) = db.initialize_cluster(members).await {
                let _ = db.shutdown().await;
                return Err(format!("Failed to initialize Raft SQL cluster: {err}"));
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
        return Ok(());
    }

    if config.sql_mode {
        let sql_config = config
            .to_sql_config()
            .map_err(|err| format!("Invalid configuration: {err}"))?;
        let db = SqlDatabase::open(&config.data_dir, sql_config)
            .map_err(|err| format!("Failed to initialize SqlDatabase: {err}"))?;
        if server_config.enabled {
            let entrypoint = Arc::new(SqlEntrypoint::new(Arc::new(db)));
            if let Err(err) = run_tcp_server(server_config, entrypoint).await {
                eprintln!("SQL server error: {err}");
            }
        } else if let Err(err) = run_sql_repl(&db) {
            eprintln!("SQL REPL error: {err}");
        }
        return Ok(());
    }

    if config.raft_mode {
        info!("Raft mode: enabled");
        let raft_config = config
            .to_raft_node_config()
            .expect("raft config should be valid");
        info!("Raft node ID: {}", raft_config.node_id);
        info!("Raft peers: {:?}", raft_config.peers);
        info!("Raft HTTP bind: {}", raft_config.http_bind);

        let mut kv = RaftKV2::open(&config.data_dir, storage_config, raft_config)
            .await
            .map_err(|err| format!("Failed to initialize RaftKV2 engine: {err}"))?;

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
        return Ok(());
    }

    info!("Raft mode: disabled (single-node storage mode)");
    match classify_storage_root(&config.data_dir)
        .await
        .map_err(|err| format!("Failed to select standalone storage engine: {err}"))?
    {
        StorageKind::Experimental => {
            let engine = ExperimentalEngine::open_with_config(&config.data_dir, storage_config)
                .await
                .map_err(|err| format!("Failed to initialize ExperimentalEngine: {err}"))?;
            run_standalone_fts(engine, server_config).await;
        }
        StorageKind::Kv2 => {
            let engine = KV2::open(&config.data_dir, storage_config)
                .await
                .map_err(|err| format!("Failed to initialize KV2 engine: {err}"))?;
            run_standalone_fts(engine, server_config).await;
        }
    }
    Ok(())
}

#[tokio::main]
async fn main() {
    if let Err(err) = run().await {
        eprintln!("{err}");
    }
}
