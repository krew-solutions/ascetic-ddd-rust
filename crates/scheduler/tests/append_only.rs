//! K2b-7e-2b-3d-3b-4a and K2b-7e-6b-2c-1 of ADR-0047: the pins' file is
//! appended to, never edited, on every commit since a floor —
//! `vectors/append_only.py`, which `make all` and CI's `append-only` run,
//! each case in a repository of its own — and the walk wired where it runs.

use std::path::Path;
use std::process::Command;

const PINS: &str = "pins.jsonl";

/// `git` in `dir`, which must succeed: its output, trimmed.
fn git(dir: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .args([
            "-c",
            "user.name=t",
            "-c",
            "user.email=t@t",
            "-c",
            "commit.gpgsign=false",
        ])
        .args(args)
        .current_dir(dir)
        .output()
        .expect("git, which the library's gate requires");
    assert!(
        out.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_owned()
}

#[expect(
    clippy::disallowed_methods,
    reason = "a scratch repository's file (ADR-0047 K1e-3 refuses files to the machine, not its tests)"
)]
fn write(dir: &Path, name: &str, text: &str) {
    std::fs::write(dir.join(name), text).unwrap();
}

/// `pins` as the pins' file, committed: the new HEAD.
fn commit(dir: &Path, pins: &str) -> String {
    write(dir, PINS, pins);
    git(dir, &["add", "-A"]);
    git(dir, &["commit", "-q", "--allow-empty", "-m", "c"]);
    git(dir, &["rev-parse", "HEAD"])
}

/// A repository on `main`: a commit without the pins, then one with `pins`,
/// the floor.
fn repo(pins: &str) -> (tempfile::TempDir, String) {
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    git(d, &["init", "-q", "-b", "main"]);
    write(d, "other", "x\n");
    git(d, &["add", "other"]);
    git(d, &["commit", "-q", "-m", "base"]);
    let floor = commit(d, pins);
    (dir, floor)
}

/// Whether the walk of `path` from `floor` passes, the working tree as it is.
fn walks_path(dir: &Path, floor: &str, path: &str) -> bool {
    let script = concat!(env!("CARGO_MANIFEST_DIR"), "/vectors/append_only.py");
    Command::new("python3")
        .args(["-I", script, floor, path])
        .current_dir(dir)
        .output()
        .expect("python3, which the library's gate requires")
        .status
        .success()
}

fn walks(dir: &Path, floor: &str) -> bool {
    walks_path(dir, floor, PINS)
}

/// The working tree against HEAD: a line appended passes; a line edited,
/// removed or moved, an end removed, an empty line, the file removed fail.
#[test]
fn a_pinned_line_is_appended_to_never_edited() {
    let (dir, floor) = repo("a\n");
    let d = dir.path();
    let now = |text: &str| {
        write(d, PINS, text);
        walks(d, &floor)
    };
    assert!(now("a\n"), "nothing changed");
    assert!(now("a\nb\n"), "a line appended");
    commit(d, "a\nb\n");
    assert!(now("a\nb\n"), "a commit appended, nothing since");
    assert!(!now("A\nb\n"), "a line edited");
    assert!(!now("a\n"), "a line removed");
    assert!(!now("b\na\n"), "lines moved");
    assert!(!now("a\nb"), "the last line's end removed");
    assert!(!now("a\nb\nc"), "a line appended without its end");
    assert!(!now("a\nb\n\nc\n"), "an empty line");
    write(d, PINS, "a\nb\n");
    git(d, &["rm", "-q", PINS]);
    assert!(!walks(d, &floor), "the file removed from the working tree");
}

/// Every commit since the floor, not the ends alone; none before it.
#[test]
fn every_commit_since_the_floor_is_walked() {
    let (dir, floor) = repo("a\n");
    let d = dir.path();
    commit(d, "A\n");
    commit(d, "a\n");
    assert!(
        !walks(d, &floor),
        "a line edited, then restored by the next commit"
    );
    let (dir, _) = repo("x\n");
    let d = dir.path();
    let floor = commit(d, "y\n");
    commit(d, "y\nz\n");
    assert!(walks(d, &floor), "a rewrite before the floor");
}

/// A merge against each of its parents: two appenders interleaved pass in
/// either order; a merge dropping either parent's line fails — the one equal
/// to its first parent too, which a walk limited to the file's path skips.
#[test]
fn a_merge_keeps_both_parents_lines() {
    let (dir, floor) = repo("a\n");
    let d = dir.path();
    git(d, &["checkout", "-q", "-b", "side"]);
    commit(d, "a\nc\n");
    git(d, &["checkout", "-q", "main"]);
    commit(d, "a\nb\n");
    let merged = |text: &str| {
        git(
            d,
            &[
                "merge",
                "-q",
                "--no-ff",
                "--no-commit",
                "-s",
                "ours",
                "side",
            ],
        );
        write(d, PINS, text);
        git(d, &["commit", "-q", "-am", "merged"]);
        let walked = walks(d, &floor);
        git(d, &["reset", "-q", "--hard", "HEAD~1"]);
        walked
    };
    assert!(merged("a\nb\nc\n"), "two appenders interleaved");
    assert!(merged("a\nc\nb\n"), "in the other order");
    assert!(!merged("a\nb\n"), "the side's line dropped");
    assert!(!merged("a\nc\n"), "this side's line dropped");
}

/// A pinned file is never removed, nor walked from where it is not: moved,
/// its old path is absent at the commit, its new one at the floor.
#[test]
fn a_pinned_file_is_never_removed_nor_moved_away() {
    let (dir, floor) = repo("a\n");
    let d = dir.path();
    git(d, &["rm", "-q", PINS]);
    git(d, &["commit", "-q", "-m", "removed"]);
    assert!(!walks(d, &floor), "the file removed by a commit");
    let (dir, floor) = repo("a\n");
    let d = dir.path();
    git(d, &["mv", PINS, "moved.jsonl"]);
    git(d, &["commit", "-q", "-m", "moved"]);
    assert!(!walks(d, &floor), "its old path, absent at the commit");
    assert!(
        !walks_path(d, &floor, "moved.jsonl"),
        "its new path, absent at the floor"
    );
}

/// The floor is a commit HEAD descends from, holding the file.
#[test]
fn the_floor_is_a_commit_head_descends_from_holding_the_file() {
    let (dir, floor) = repo("a\n");
    let d = dir.path();
    assert!(walks(d, &floor));
    assert!(!walks(d, "nowhere"), "no such commit");
    assert!(!walks(d, ""), "no floor");
    let before = git(d, &["rev-parse", "HEAD~1"]);
    assert!(!walks(d, &before), "a floor before the file was");
    git(d, &["checkout", "-q", "-b", "side"]);
    let off = commit(d, "a\nb\n");
    git(d, &["checkout", "-q", "main"]);
    assert!(!walks(d, &off), "a floor HEAD does not descend from");
    // A history whose first commit holds the file: a floor named wrong is
    // no floor, not the first commit.
    let dir = tempfile::tempdir().unwrap();
    let d = dir.path();
    git(d, &["init", "-q", "-b", "main"]);
    commit(d, "a\n");
    commit(d, "a\nb\n");
    assert!(!walks(d, "nowhere"), "no such commit, the file at the root");
    assert!(!walks(d, ""), "no floor, the file at the root");
}

/// A slice that appended pins is reverted by its code, its lines kept: a
/// revert removing them fails.
#[test]
fn a_revert_keeps_the_lines_its_slice_appended() {
    let (dir, floor) = repo("a\n");
    let d = dir.path();
    commit(d, "a\nb\n");
    git(d, &["revert", "--no-edit", "HEAD"]);
    assert!(!walks(d, &floor), "the slice's lines reverted with it");
    git(d, &["reset", "-q", "--hard", "HEAD~1"]);
    write(d, "code", "reverted\n");
    git(d, &["add", "code"]);
    git(d, &["commit", "-q", "-m", "the code reverted"]);
    assert!(walks(d, &floor), "the code reverted, the lines kept");
}

/// The walk where it runs: `make all` runs `append-only`, which walks the
/// library's pins from the floor its tracked file names — a floor the ADR
/// names, so that a move of it is recorded there —; CI's `all` checks out
/// the history the walk needs, and the `append-only` workflow runs the walk
/// on every branch's push.
#[test]
#[expect(
    clippy::disallowed_methods,
    reason = "the repository's gates and record (ADR-0047 K1e-3 refuses files to the machine, not its tests)"
)]
fn the_walk_is_wired_where_it_runs() {
    let read = |p: &str| {
        std::fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/../../").to_owned() + p)
            .unwrap()
    };
    let make = read("Makefile");
    let all = make
        .lines()
        .find(|l| l.starts_with("all:"))
        .expect("an `all` target");
    let needs = all.split("##").next().unwrap_or("");
    assert!(
        needs.split_whitespace().any(|t| t == "append-only"),
        "{all}"
    );
    let recipe = make
        .split("\nappend-only:")
        .nth(1)
        .and_then(|t| t.lines().nth(1))
        .expect("an `append-only` recipe");
    assert!(
        recipe.contains("vectors/append_only.floor") && recipe.contains("golden/admissions.jsonl"),
        "{recipe}"
    );
    let floor = read("crates/scheduler/vectors/append_only.floor");
    let floor = floor.strip_suffix('\n').expect("one line");
    assert!(
        floor.len() == 40 && floor.bytes().all(|b| b.is_ascii_hexdigit()),
        "{floor:?}"
    );
    assert!(
        read("docs/src/adr/0047-a-planned-step-is-bound-when-it-is-read-and-released-no-earlier-than-its-plan.md")
            .contains(floor),
        "the floor {floor} unrecorded in ADR-0047"
    );
    let workflow = read(".github/workflows/append-only.yml");
    assert!(
        workflow.contains(r#"branches: ["**"]"#)
            && workflow.contains("fetch-depth: 0")
            && workflow.contains("run: make append-only"),
        "{workflow}"
    );
    let ci = read(".github/workflows/ci.yml");
    let job = ci
        .split("\n  all:")
        .nth(1)
        .and_then(|t| t.split("\n  traces:").next())
        .expect("CI's `all` job");
    assert!(
        job.contains("fetch-depth: 0") && job.contains("run: make all"),
        "{job}"
    );
}
