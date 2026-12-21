use std::net::TcpListener;
use std::path::PathBuf;
use std::process::{Command, Output};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use aws_sdk_s3::Client;
use tracing as log;

use super::admin::Admin;
use super::{s3, wait_until};

pub const ACCESS_KEY: &str = "sccache";
pub const SECRET_KEY: &str = "sccache-local";

#[derive(Clone, Default)]
pub struct Options {
    pub high: Option<String>,
    pub low: Option<String>,
    pub vacuum_threshold: Option<String>,
    pub volume_limit_mb: Option<u32>,
    pub batch: Option<usize>,
    pub interval: Option<String>,
}

pub struct Stack {
    project: String,
    root: PathBuf,
    env: Vec<(String, String)>,
    pub proxy_port: u16,
    pub admin_port: u16,
    pub seaweed_port: u16,
    pub filer_port: u16,
    pub master_port: u16,
}

fn free_ports(count: usize) -> Vec<u16> {
    let listeners: Vec<TcpListener> = (0..count)
        .map(|_| TcpListener::bind("127.0.0.1:0").expect("bind a free port"))
        .collect();
    listeners
        .iter()
        .map(|listener| listener.local_addr().expect("local addr").port())
        .collect()
}

impl Stack {
    pub async fn start(options: Options) -> Self {
        let ports = free_ports(5);
        let stamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock")
            .as_millis();
        let mut env = vec![
            ("PROXY_PORT".to_owned(), ports[0].to_string()),
            ("ADMIN_PORT".to_owned(), ports[1].to_string()),
            ("SEAWEED_S3_PORT".to_owned(), ports[2].to_string()),
            ("SEAWEED_FILER_PORT".to_owned(), ports[3].to_string()),
            ("SEAWEED_MASTER_PORT".to_owned(), ports[4].to_string()),
        ];
        let mut optional = |name: &str, value: Option<String>| {
            if let Some(value) = value {
                env.push((name.to_owned(), value));
            }
        };
        optional("LRU_HIGH", options.high);
        optional("LRU_LOW", options.low);
        optional("LRU_VACUUM_THRESHOLD", options.vacuum_threshold);
        optional(
            "VOLUME_SIZE_LIMIT_MB",
            options.volume_limit_mb.map(|value| value.to_string()),
        );
        optional("LRU_BATCH", options.batch.map(|value| value.to_string()));
        optional("LRU_INTERVAL", options.interval);

        let stack = Self {
            project: format!("slru{}-{stamp}", std::process::id()),
            root: PathBuf::from(env!("CARGO_MANIFEST_DIR")),
            env,
            proxy_port: ports[0],
            admin_port: ports[1],
            seaweed_port: ports[2],
            filer_port: ports[3],
            master_port: ports[4],
        };
        stack.compose(&["up", "-d", "--build", "--wait"]);
        stack.wait_proxy().await;

        let direct = stack.seaweed_s3();
        wait_until("bucket creation", Duration::from_secs(120), || async {
            direct
                .create_bucket()
                .bucket(s3::BUCKET)
                .send()
                .await
                .ok()
                .map(|_| ())
        })
        .await;
        stack
    }

    fn compose_raw(&self, globals: &[&str], args: &[&str]) -> Output {
        Command::new("docker")
            .arg("compose")
            .args(["-p", &self.project, "-f", "e2e/compose.yaml"])
            .args(globals)
            .args(args)
            .envs(
                self.env
                    .iter()
                    .map(|(name, value)| (name.as_str(), value.as_str())),
            )
            .current_dir(&self.root)
            .output()
            .expect("run docker")
    }

    /// Runs `docker compose <args>` and returns stdout. Panics with stderr on failure.
    pub fn compose(&self, args: &[&str]) -> String {
        let output = self.compose_raw(&[], args);
        assert!(
            output.status.success(),
            "docker compose {args:?} failed:\n{}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8_lossy(&output.stdout).into_owned()
    }

    pub fn admin(&self) -> Admin {
        Admin::new(self.admin_port)
    }

    pub fn proxy_s3(&self) -> Client {
        s3::client(
            &format!("http://127.0.0.1:{}", self.proxy_port),
            ACCESS_KEY,
            SECRET_KEY,
        )
    }

    pub fn seaweed_s3(&self) -> Client {
        s3::client(
            &format!("http://127.0.0.1:{}", self.seaweed_port),
            ACCESS_KEY,
            SECRET_KEY,
        )
    }

    pub fn proxy_client_with_secret(&self, secret: &str) -> Client {
        s3::client(
            &format!("http://127.0.0.1:{}", self.proxy_port),
            ACCESS_KEY,
            secret,
        )
    }

    pub fn proxy_url(&self) -> String {
        format!("http://127.0.0.1:{}", self.proxy_port)
    }

    pub fn filer_url(&self) -> String {
        format!("http://127.0.0.1:{}", self.filer_port)
    }

    async fn wait_proxy(&self) {
        let admin = self.admin();
        wait_until("proxy /healthz", Duration::from_secs(60), || async {
            admin.healthz().await.then_some(())
        })
        .await;
    }

    pub fn kill_proxy(&self) {
        self.compose(&["kill", "-s", "KILL", "proxy"]);
    }

    pub async fn start_proxy(&self) {
        self.compose(&["up", "-d", "--no-deps", "proxy"]);
        self.wait_proxy().await;
    }

    /// Graceful restart (SIGTERM, then start).
    pub async fn restart_proxy(&self) {
        self.compose(&["restart", "proxy"]);
        self.wait_proxy().await;
    }

    pub fn stop_seaweed(&self) {
        self.compose(&["stop", "seaweed"]);
    }

    pub async fn start_seaweed(&self) {
        self.compose(&["start", "seaweed"]);
        let direct = self.seaweed_s3();
        wait_until("seaweed S3", Duration::from_secs(120), || async {
            direct
                .list_objects_v2()
                .bucket(s3::BUCKET)
                .max_keys(1)
                .send()
                .await
                .ok()
                .map(|_| ())
        })
        .await;
    }

    /// Disk use of the SeaweedFS data directory, in KiB.
    pub fn seaweed_disk_kib(&self) -> u64 {
        let out = self.compose(&["exec", "-T", "seaweed", "du", "-sk", "/data"]);
        out.split_whitespace()
            .next()
            .and_then(|value| value.parse::<u64>().ok())
            .expect("du output")
    }

    /// Runs the real sccache client image against the proxy. Returns stdout.
    pub fn run_sccache(&self, args: &[&str]) -> String {
        let mut full = vec!["run", "--rm", "-T", "--build", "sccache-client"];
        full.extend_from_slice(args);
        let output = self.compose_raw(&["--profile", "client"], &full);
        assert!(
            output.status.success(),
            "sccache client {args:?} failed:\n{}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8_lossy(&output.stdout).into_owned()
    }
}

impl Drop for Stack {
    fn drop(&mut self) {
        if std::env::var_os("E2E_KEEP").is_some() {
            log::warn!("`E2E_KEEP` set: leaving project {} running", self.project);
            return;
        }
        _ = self.compose_raw(
            &["--profile", "client"],
            &["down", "-v", "--remove-orphans", "--timeout", "3"],
        );
    }
}
