"""Gate the two failure modes bash -n cannot catch on GitHub runners.

CRLF line endings in a .sh fail the runner's syntax stage while Git Bash's
local `bash -n` passes (this reddened a repo's main for days); and workflow
YAML that no longer parses ships silently. The R scraper itself has no python
surface to test -- these gates cover what actually breaks.
"""
import shutil
import subprocess
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]
SCRIPTS = sorted((ROOT / "scripts").glob("*.sh"))
WORKFLOWS = sorted((ROOT / ".github" / "workflows").glob("*.yml"))


def test_scripts_exist():
    assert SCRIPTS, "scripts/ has no .sh files"


def test_no_crlf_in_shell_scripts():
    bad = [s.name for s in SCRIPTS if b"\r\n" in s.read_bytes()]
    assert not bad, f"CRLF line endings (runner bash rejects them): {bad}"


def test_bash_syntax():
    bash = shutil.which("bash")
    if bash is None:
        import pytest
        pytest.skip("bash not on PATH")
    for s in SCRIPTS:
        proc = subprocess.run([bash, "-n", str(s)], capture_output=True, text=True)
        assert proc.returncode == 0, f"{s.name}: {proc.stderr}"


def test_workflow_yaml_parses():
    assert WORKFLOWS, ".github/workflows has no .yml files"
    for w in WORKFLOWS:
        yaml.safe_load(w.read_text(encoding="utf-8"))


def _run_daily_scraper(tmp_path, rscript_rc, push_rc, stage_rc=0):
    """Run the real daily script in a scratch dir with Rscript and git stubbed out."""
    import os

    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    # `git diff --cached --quiet` must fail (= something staged) for the push to be tried.
    git = f'case "$1" in diff) exit 1;; push) exit {push_rc};; *) exit 0;; esac'
    for name, body in {"Rscript": f"exit {rscript_rc}", "git": git}.items():
        stub = bin_dir / name
        stub.write_text(f"#!/bin/bash\n{body}\n", newline="\n")
        stub.chmod(0o755)
    (tmp_path / "scripts").mkdir()
    (tmp_path / "scripts" / "pwhl_raw.sh").write_text(f'echo "stage $* $PWHL_RAW_ARGS"; exit {stage_rc}\n', newline="\n")
    env = {**os.environ, "PATH": f"{bin_dir}:{os.environ['PATH']}", "SDV_ROTATE_LOGS": "/nonexistent"}
    cmd = ["bash", str(ROOT / "scripts" / "daily_pwhl_scraper.sh"), "-s", "2027", "-e", "2027", "-r", "FALSE"]
    return subprocess.run(cmd, cwd=tmp_path, env=env, capture_output=True, text=True)


def test_daily_scraper_exit_code(tmp_path):
    """A crashed scraper or rejected push must be red; before 2026-12-21 both exited 0."""
    cases = (("good", 0, 0, 0), ("r_fail", 1, 0, 0), ("push_fail", 0, 1, 0), ("stage_fail", 0, 0, 1))
    for name, rscript_rc, push_rc, stage_rc in cases:
        ok = name == "good"
        case = tmp_path / name
        case.mkdir()
        proc = _run_daily_scraper(case, rscript_rc, push_rc, stage_rc)
        assert "stage 04 -s 2027 -e 2027" in proc.stdout
        assert (proc.returncode == 0) is ok, f"{name}: rc={proc.returncode}\n{proc.stdout}{proc.stderr}"
        if name in ("r_fail", "stage_fail"):
            assert "pushed: PWHL Raw Updated" in proc.stdout, "captured games must still be pushed"
