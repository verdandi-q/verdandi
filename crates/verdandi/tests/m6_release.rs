use std::path::{Path, PathBuf};
use std::process::{Command, Output};

fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .expect("the repository root")
}

fn script() -> PathBuf {
    repo_root().join("tools/release.sh")
}

fn run(args: &[&str]) -> Output {
    Command::new(script())
        .args(args)
        .output()
        .expect("run the release script")
}

fn sha256(path: &Path) -> String {
    let output = Command::new("sha256sum")
        .arg(path)
        .output()
        .expect("run sha256sum");
    assert!(output.status.success(), "sha256sum {}", path.display());
    String::from_utf8(output.stdout)
        .expect("sha256sum stdout")
        .split_whitespace()
        .next()
        .expect("a digest")
        .to_string()
}

#[test]
fn a_dry_run_names_the_build_the_sums_and_the_image() {
    let version = env!("CARGO_PKG_VERSION");
    let out = format!("target/dist/{version}");
    let output = run(&["--dry-run"]);
    assert!(
        output.status.success(),
        "exit {:?}\nstderr: {}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8(output.stdout).expect("stdout");
    let needles = [
        "build --profile release -p verdandi -p verdandi-ctl".to_string(),
        "cp target/release/verdandi".to_string(),
        "cp target/release/verdandictl".to_string(),
        "sha256sum verdandi verdandictl > SHA256SUMS".to_string(),
        "sha256sum -c SHA256SUMS".to_string(),
        "docker build -f deploy/Dockerfile".to_string(),
        format!("--build-arg VERSION={version}"),
        format!("-t verdandi:{version}"),
    ];
    let mut last = 0;
    for needle in &needles {
        let at = stdout
            .find(needle.as_str())
            .unwrap_or_else(|| panic!("missing {needle:?} in:\n{stdout}"));
        assert!(at >= last, "out of order: {needle:?} in:\n{stdout}");
        last = at;
    }
    let last = stdout.lines().last().expect("a summary line");
    assert_eq!(
        last,
        format!("release {version} release binaries={out} image=verdandi:{version}")
    );
}

#[test]
fn a_profile_without_a_value_exits_2() {
    let output = run(&["--profile"]);
    assert_eq!(
        output.status.code(),
        Some(2),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn an_unknown_flag_exits_2() {
    let output = run(&["--nope"]);
    assert_eq!(
        output.status.code(),
        Some(2),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn a_profile_other_than_release_or_dev_exits_2() {
    let output = run(&["--profile", "fast"]);
    assert_eq!(
        output.status.code(),
        Some(2),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
#[ignore]
fn the_release_script_checksums_real_binaries() {
    let root = repo_root();
    let version = env!("CARGO_PKG_VERSION");
    let tmp = tempfile::TempDir::new_in(root.join("target")).expect("a temp dir under target");
    let out = tmp.path().join("release");
    let out_arg = out.to_str().expect("a utf-8 out path");
    let output = Command::new(script())
        .args(["--profile", "dev", "--no-image", "--out", out_arg])
        .output()
        .expect("run the release script");
    assert!(
        output.status.success(),
        "exit {:?}\nstdout: {}\nstderr: {}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8(output.stdout).expect("stdout");
    let last = stdout.lines().last().expect("a summary line");
    assert_eq!(
        last,
        format!("release {version} dev binaries={out_arg} image=skipped")
    );

    let sums = std::fs::read_to_string(out.join("SHA256SUMS")).expect("SHA256SUMS");
    let listed: Vec<(String, String)> = sums
        .lines()
        .map(|line| {
            let mut parts = line.split_whitespace();
            let digest = parts.next().expect("a digest").to_string();
            let name = parts.next().expect("a file name").to_string();
            (name, digest)
        })
        .collect();
    assert_eq!(listed.len(), 2, "{sums}");
    assert!(
        listed.iter().any(|(name, _)| name == "verdandi"),
        "SHA256SUMS does not name verdandi:\n{sums}"
    );
    assert!(
        listed.iter().any(|(name, _)| name == "verdandictl"),
        "SHA256SUMS does not name verdandictl:\n{sums}"
    );

    let check = Command::new("sha256sum")
        .arg("-c")
        .arg("SHA256SUMS")
        .current_dir(&out)
        .output()
        .expect("sha256sum -c");
    assert!(
        check.status.success(),
        "{}",
        String::from_utf8_lossy(&check.stderr)
    );

    let copied = out.join("verdandi");
    let printed = Command::new(&copied)
        .arg("--version")
        .output()
        .expect("run the copied binary");
    assert!(printed.status.success(), "{:?}", printed.status);
    assert_eq!(
        String::from_utf8(printed.stdout).expect("stdout"),
        format!("verdandi {version}\n")
    );

    let built = sha256(&root.join("target/debug/verdandi"));
    assert_eq!(sha256(&copied), built);
    let recorded = listed
        .iter()
        .find(|(name, _)| name == "verdandi")
        .map(|(_, digest)| digest.clone())
        .expect("verdandi in SHA256SUMS");
    assert_eq!(
        recorded, built,
        "SHA256SUMS does not name the built verdandi"
    );
}
