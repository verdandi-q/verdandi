use std::net::TcpListener;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

fn executable(path: &Path) -> bool {
    std::fs::metadata(path).is_ok_and(|meta| meta.permissions().mode() & 0o111 != 0)
}

fn on_path(tool: &str) -> bool {
    std::env::var_os("PATH")
        .is_some_and(|dirs| std::env::split_paths(&dirs).any(|dir| executable(&dir.join(tool))))
}

fn free_port() -> u16 {
    TcpListener::bind(("127.0.0.1", 0))
        .expect("bind a free port")
        .local_addr()
        .expect("read the free port")
        .port()
}

#[test]
#[ignore]
fn five_minute_quickstart() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
    let kind_local = root.join("target/tools/kind");
    for tool in ["docker", "helm", "kubectl", "curl"] {
        if !on_path(tool) {
            eprintln!("NOT RUN - {tool} missing");
            return;
        }
    }
    if !executable(&kind_local) && !on_path("kind") {
        eprintln!("NOT RUN - kind missing");
        return;
    }
    let docker = Command::new("docker")
        .arg("info")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status();
    if !docker.is_ok_and(|status| status.success()) {
        eprintln!("NOT RUN - docker daemon unavailable");
        return;
    }

    let port = free_port().to_string();
    let name = format!("verdandi-qa-{}", std::process::id());
    let target = root.join("target");
    std::fs::create_dir_all(&target).expect("create target");
    let kubeconfig = target.join(format!("quickstart-kubeconfig-{}", std::process::id()));

    let output = Command::new("timeout")
        .arg("360")
        .arg(root.join("deploy/kind/quickstart.sh"))
        .env("QUICKSTART_NAME", &name)
        .env("QUICKSTART_PORT", &port)
        .env("KUBECONFIG", &kubeconfig)
        .output()
        .expect("run deploy/kind/quickstart.sh under timeout");
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    for line in stdout.lines().chain(stderr.lines()).filter(|line| {
        line.starts_with("quickstart: cluster=") || line.starts_with("quickstart: failed phase=")
    }) {
        eprintln!("{line}");
    }
    if output.status.code() == Some(3) {
        eprintln!("NOT RUN - missing tool");
        return;
    }
    if !output.status.success() {
        eprintln!("quickstart cluster: {name}");
        eprintln!("quickstart stdout:\n{stdout}");
        eprintln!("quickstart stderr:\n{stderr}");
        panic!("quickstart.sh failed: {}", output.status);
    }

    let line = stdout
        .lines()
        .find(|line| line.starts_with("QUICKSTART seconds="))
        .unwrap_or_else(|| panic!("no QUICKSTART line in stdout:\n{stdout}\nstderr:\n{stderr}"));
    eprintln!("{line}");
    let field = |prefix: &str| {
        line.split_whitespace()
            .find_map(|field| field.strip_prefix(prefix))
    };
    let seconds: u64 = field("seconds=")
        .and_then(|value| value.parse().ok())
        .unwrap_or_else(|| panic!("the QUICKSTART line has no seconds: {line}"));
    assert!(seconds < 300, "quickstart took {seconds} s, want under 300");
    assert_eq!(field("published="), Some("1"), "{line}");
    assert_eq!(field("taken="), Some("1"), "{line}");
    assert_eq!(field("workers="), Some("3"), "{line}");
    assert_eq!(field("nodes="), Some("4"), "{line}");
    let via = field("via=").unwrap_or_else(|| panic!("the QUICKSTART line has no via: {line}"));
    assert!(
        matches!(via, "host" | "node"),
        "unexpected via={via}: {line}"
    );

    std::fs::remove_file(&kubeconfig).ok();
}
