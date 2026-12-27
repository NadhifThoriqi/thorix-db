"""Contoh di examples/quickstart.py harus selalu jalan (mencegah contoh basi saat API berubah)."""

import os
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def test_quickstart_example_runs_end_to_end(tmp_path: Path) -> None:
    env = {
        **os.environ,
        "DATABASE_URL": f"sqlite:///{tmp_path / 'example.db'}",
        "PYTHONPATH": str(ROOT / "src"),
    }
    done = subprocess.run(
        [sys.executable, str(ROOT / "tests" / "example_smoke.py"), str(ROOT / "examples" / "quickstart.py")],
        env=env, capture_output=True, text=True, timeout=120, check=False,
    )
    assert done.returncode == 0 and "EXAMPLE-OK" in done.stdout, done.stdout + done.stderr
