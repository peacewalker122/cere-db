#[cfg(test)]
mod tests {
    use crate::storage::config::StorageConfig;
    use crate::storage::manifest_codec::ManifestManager;
    use crate::storage::raft::{RaftConsensusLayer, RaftNodeConfig};
    use crate::storage::recovermanager::wal::WALManager;
    use crate::storage::writemanager::write::WriteComponent;
    use std::sync::Arc;
    use std::time::Duration;
    use tokio::sync::RwLock;

    fn free_addr() -> std::net::SocketAddr {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.local_addr().unwrap()
    }

    async fn setup_write_component(dir: &tempfile::TempDir) -> Arc<RwLock<WriteComponent>> {
        let wal_dir = dir.path().join("wal");
        tokio::fs::create_dir_all(&wal_dir).await.unwrap();
        let dummy_wal = Arc::new(WALManager::new(wal_dir, 1024 * 1024).await.unwrap());
        let wc = WriteComponent::new(
            dir.path().join("sstable"),
            dummy_wal,
            Arc::new(
                ManifestManager::load_or_create(dir.path().join("MANIFEST"))
                    .await
                    .unwrap(),
            ),
            0,
            Arc::new(StorageConfig::default()),
        );
        Arc::new(RwLock::new(wc))
    }

    fn node_config(
        node_id: u64,
        peers: Vec<(u64, String)>,
        http_bind: std::net::SocketAddr,
        dir: &tempfile::TempDir,
    ) -> RaftNodeConfig {
        RaftNodeConfig {
            node_id,
            peers,
            http_bind,
            raft_dir: dir.path().join("raft"),
        }
    }

    async fn wait_for_leader(layers: &[&RaftConsensusLayer]) -> u64 {
        loop {
            for layer in layers {
                if layer.is_leader().await {
                    return layer.id();
                }
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    async fn shutdown_all(layers: &[&RaftConsensusLayer]) {
        for layer in layers {
            layer.shutdown().await;
        }
    }

    struct TestCluster {
        _dirs: Vec<tempfile::TempDir>,
        layers: Vec<RaftConsensusLayer>,
    }

    impl TestCluster {
        async fn start(node_count: usize) -> Self {
            let dirs: Vec<_> = (0..node_count)
                .map(|_| tempfile::tempdir().unwrap())
                .collect();
            let addrs: Vec<_> = (0..node_count).map(|_| free_addr()).collect();
            let mut layers = Vec::with_capacity(node_count);
            for i in 0..node_count {
                let id = (i + 1) as u64;
                let peers = addrs
                    .iter()
                    .enumerate()
                    .filter(|(j, _)| *j != i)
                    .map(|(j, addr)| ((j + 1) as u64, addr.to_string()))
                    .collect();
                let wc = setup_write_component(&dirs[i]).await;
                let layer = RaftConsensusLayer::start(node_config(id, peers, addrs[i], &dirs[i]), wc)
                    .await
                    .unwrap();
                layers.push(layer);
                if i == 0 && node_count > 1 {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }
            if node_count > 1 {
                tokio::task::yield_now().await;
            }
            Self { _dirs: dirs, layers }
        }

        async fn init_and_wait_leader(&self) -> u64 {
            let members: Vec<u64> = (1..=self.layers.len() as u64).collect();
            self.layers[0].initialize(&members).await.unwrap();
            let refs: Vec<_> = self.layers.iter().collect();
            wait_for_leader(&refs).await
        }

        async fn shutdown(&self) {
            let refs: Vec<_> = self.layers.iter().collect();
            shutdown_all(&refs).await;
        }
    }

    async fn start_single_leader() -> TestCluster {
        let cluster = TestCluster::start(1).await;
        assert!(!cluster.layers[0].is_leader().await);
        cluster.layers[0].initialize(&[1]).await.unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(cluster.layers[0].is_leader().await);
        cluster
    }

    #[tokio::test]
    async fn start_and_shutdown_single_node() {
        let cluster = start_single_leader().await;
        cluster.shutdown().await;
    }

    #[tokio::test]
    async fn single_node_propose_and_commit() {
        let cluster = start_single_leader().await;
        cluster.layers[0]
            .propose(b"hello raft".to_vec())
            .await
            .unwrap();
        cluster.shutdown().await;
    }

    #[tokio::test]
    async fn reject_proposals_to_follower() {
        let cluster = TestCluster::start(2).await;
        assert!(!cluster.layers[1].is_leader().await);
        let result = cluster.layers[1].propose(b"test".to_vec()).await;
        assert!(result.is_err(), "follower should reject proposals");
        cluster.layers[1].shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn three_node_elects_leader() {
        let cluster = TestCluster::start(3).await;
        let leader_id = cluster.init_and_wait_leader().await;
        assert!((1..=3).contains(&leader_id));

        for layer in &cluster.layers {
            if layer.id() != leader_id {
                assert!(layer.propose(b"reject-me".to_vec()).await.is_err());
            }
        }
        let leader = cluster.layers.iter().find(|l| l.id() == leader_id).unwrap();
        leader.propose(b"from-leader".to_vec()).await.unwrap();
        cluster.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn three_node_propose_from_leader() {
        let cluster = TestCluster::start(3).await;
        let leader_id = cluster.init_and_wait_leader().await;
        let leader = cluster.layers.iter().find(|l| l.id() == leader_id).unwrap();
        for i in 0..5 {
            leader.propose(format!("entry-{i}").into_bytes()).await.unwrap();
        }
        for layer in &cluster.layers {
            let rx = layer.raft.metrics();
            let metrics = rx.borrow().clone();
            assert!(
                metrics.last_applied.is_some(),
                "node {} has no applied entry",
                layer.id()
            );
        }
        cluster.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn leader_failover() {
        let cluster = TestCluster::start(3).await;
        let leader_id = cluster.init_and_wait_leader().await;
        let leader = cluster.layers.iter().find(|l| l.id() == leader_id).unwrap();
        leader.propose(b"before-crash".to_vec()).await.unwrap();
        leader.shutdown().await;

        let remaining: Vec<&RaftConsensusLayer> = cluster
            .layers
            .iter()
            .filter(|l| l.id() != leader_id)
            .collect();
        let new_leader_id = wait_for_leader(&remaining).await;
        assert_ne!(
            new_leader_id, leader_id,
            "new leader {} must differ from crashed leader {}",
            new_leader_id, leader_id
        );
        let new_leader = remaining.iter().find(|l| l.id() == new_leader_id).unwrap();
        new_leader.propose(b"after-crash".to_vec()).await.unwrap();
        shutdown_all(&remaining).await;
    }
}
