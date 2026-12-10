"""Kill any existing server on port 8500, then start the FastAPI server.

Cross-platform: uses `lsof` on macOS/Linux and `netstat` + `taskkill` on
Windows, so `pixi run ui` works the same everywhere.
"""
import os
import signal
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
PORT = 8500


def _pids_on_port(port: int) -> list[int]:
    """PIDs listening on `port`, or [] when nothing is listening."""
    if os.name == "nt":
        result = subprocess.run(
            f'netstat -ano | findstr ":{port} " | findstr LISTENING',
            shell=True, capture_output=True, text=True,
        )
        pids = set()
        for line in result.stdout.splitlines():
            parts = line.split()
            if parts and parts[-1].isdigit():
                pids.add(int(parts[-1]))
        return sorted(pids)

    # macOS / Linux: lsof is present on both by default.
    result = subprocess.run(
        ["lsof", "-nP", f"-iTCP:{port}", "-sTCP:LISTEN", "-t"],
        capture_output=True, text=True,
    )
    return sorted({int(p) for p in result.stdout.split() if p.isdigit()})


def _kill(pid: int) -> None:
    if os.name == "nt":
        subprocess.run(["taskkill", "/F", "/PID", str(pid)], capture_output=True)
    else:
        try:
            os.kill(pid, signal.SIGTERM)
        except ProcessLookupError:
            pass


for _pid in _pids_on_port(PORT):
    _kill(_pid)
    print(f"Killed PID {_pid}")

# Start server (absolute path, so cwd does not matter)
sys.exit(subprocess.run([sys.executable, str(HERE / "api.py")]).returncode)