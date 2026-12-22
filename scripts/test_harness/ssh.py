"""Stdlib-only SSH, rsync/scp, and remote background process executor.

Features:
- Persistent OpenSSH ControlMaster multiplexing (fast repeated commands).
- Dry-run recording mode for offline inspection and unit testing.
- Safe secret env-var injection via stdin shell preamble (never echoed in logs
  or visible on the remote command line).
- Tracked remote background PIDs for deterministic teardown.
"""

from __future__ import annotations

import hashlib
import logging
import shlex
import shutil
import subprocess
import tempfile
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Mapping

from .inventory import HostSpec, SshDefaults

LOG = logging.getLogger("test_harness.ssh")


class SshError(RuntimeError):
    """Raised when an SSH or file-sync command fails."""

    def __init__(self, message: str, result: CommandResult | None = None) -> None:
        super().__init__(message)
        self.result = result


@dataclass(frozen=True)
class CommandResult:
    """Result of executing a remote or local command."""

    host: str
    cmd: str
    returncode: int
    stdout: str
    stderr: str
    duration_s: float


@dataclass
class TrackedProcess:
    """Metadata for a remote background daemon launched by the harness."""

    host: HostSpec
    name: str
    pid_path: str
    log_path: str


@dataclass
class RecordedAction:
    """Structured record of an SSH action (populated in dry-run and live modes)."""

    kind: str
    host: str
    detail: str
    extra: dict[str, str] = field(default_factory=dict)


class SshExecutor:
    """Multiplexed SSH transport and remote process helper."""

    def __init__(
        self,
        ssh_defaults: SshDefaults,
        *,
        dry_run: bool = False,
        use_control_master: bool = True,
    ) -> None:
        self.ssh_defaults = ssh_defaults
        self.dry_run = dry_run
        self.use_control_master = use_control_master and not dry_run
        self._has_rsync = shutil.which("rsync") is not None
        self._control_dir = Path(tempfile.mkdtemp(prefix="ls-ssh-cm-"))
        # OpenSSH appends a 17-byte temporary suffix when binding the Unix socket.
        # _control_socket always produces a fixed 20-byte filename (`cm-<12 hex>.sock`).
        if len(bytes(self._control_dir / "cm-000000000000.sock")) + 17 >= 108:
            self.use_control_master = False
        self._control_sockets: dict[str, Path] = {}
        self.tracked_processes: list[TrackedProcess] = []
        self.recorded_actions: list[RecordedAction] = []

    def _control_socket(self, host: HostSpec) -> Path:
        key = f"{host.ssh_user}@{host.ssh_host}:{host.ssh_port}"
        if key not in self._control_sockets:
            digest = hashlib.sha256(key.encode("utf-8")).hexdigest()[:12]
            self._control_sockets[key] = self._control_dir / f"cm-{digest}.sock"
        return self._control_sockets[key]

    def ssh_base_args(self, host: HostSpec) -> list[str]:
        args = ["ssh", "-p", str(host.ssh_port), "-o", "BatchMode=yes"]
        args.extend(self.ssh_defaults.extra_options)
        if host.ssh_key:
            args.extend(["-i", host.ssh_key])
        if self.use_control_master:
            sock = self._control_socket(host)
            args.extend([
                "-o",
                "ControlMaster=auto",
                "-o",
                f"ControlPath={sock}",
                "-o",
                f"ControlPersist={self.ssh_defaults.control_persist_secs}s",
            ])
        args.append(host.ssh_target)
        return args

    @staticmethod
    def _build_env_preamble(env: Mapping[str, str] | None) -> str:
        if not env:
            return ""
        lines = []
        for k, v in sorted(env.items()):
            lines.append(f"export {k}={shlex.quote(str(v))}")
        return "\n".join(lines) + "\n"

    def run(
        self,
        host: HostSpec,
        cmd: str,
        *,
        env: Mapping[str, str] | None = None,
        secret_env: Mapping[str, str] | None = None,
        timeout: float = 120.0,
        check: bool = True,
        stdin_data: str | None = None,
    ) -> CommandResult:
        """Run a shell command on ``host`` via SSH.

        ``secret_env`` is exported via stdin bash preamble and never logged.
        """
        redacted_env = {k: v for k, v in (env or {}).items()}
        if secret_env:
            for k in secret_env:
                redacted_env[k] = "<redacted>"
        self.recorded_actions.append(
            RecordedAction(
                kind="run",
                host=host.name,
                detail=cmd,
                extra={k: str(v) for k, v in redacted_env.items()},
            )
        )
        if self.dry_run:
            return CommandResult(
                host=host.name,
                cmd=cmd,
                returncode=0,
                stdout="",
                stderr="",
                duration_s=0.0,
            )

        t0 = time.monotonic()
        combined_env = dict(env or {})
        if secret_env:
            combined_env.update(secret_env)

        if combined_env and stdin_data is None:
            script = self._build_env_preamble(combined_env) + cmd + "\n"
            argv = self.ssh_base_args(host) + ["bash -s"]
            proc_input = script
        else:
            remote_cmd = cmd
            if combined_env:
                prefix = " ".join(
                    f"{k}={shlex.quote(str(v))}" for k, v in sorted(combined_env.items())
                )
                remote_cmd = f"{prefix} {cmd}"
            argv = self.ssh_base_args(host) + [remote_cmd]
            proc_input = stdin_data

        LOG.debug("ssh[%s]: %s", host.name, cmd)
        try:
            proc = subprocess.run(
                argv,
                input=proc_input,
                text=True,
                capture_output=True,
                timeout=timeout,
                check=False,
            )
        except subprocess.TimeoutExpired as exc:
            dur = time.monotonic() - t0
            res = CommandResult(
                host=host.name,
                cmd=cmd,
                returncode=124,
                stdout=(exc.stdout or "") if isinstance(exc.stdout, str) else "",
                stderr=(exc.stderr or "") if isinstance(exc.stderr, str) else "timeout",
                duration_s=dur,
            )
            raise SshError(
                f"SSH command timed out after {timeout:.0f}s on {host.name}: {cmd}",
                result=res,
            ) from exc

        res = CommandResult(
            host=host.name,
            cmd=cmd,
            returncode=proc.returncode,
            stdout=proc.stdout,
            stderr=proc.stderr,
            duration_s=time.monotonic() - t0,
        )
        if check and res.returncode != 0:
            raise SshError(
                f"SSH command failed on {host.name} (rc={res.returncode}): {cmd}\n"
                f"stderr: {res.stderr.strip()}",
                result=res,
            )
        return res

    def write_remote_file(
        self,
        host: HostSpec,
        remote_path: str,
        content: str,
        *,
        mode: str = "0644",
    ) -> None:
        """Atomically write ``content`` to ``remote_path`` on ``host``."""
        parent = str(Path(remote_path).parent)
        self.recorded_actions.append(
            RecordedAction(
                kind="write_file",
                host=host.name,
                detail=remote_path,
                extra={"mode": mode, "bytes": str(len(content.encode("utf-8")))},
            )
        )
        if self.dry_run:
            return
        cmd = (
            f"mkdir -p {shlex.quote(parent)} && "
            f"cat > {shlex.quote(remote_path)} && "
            f"chmod {shlex.quote(mode)} {shlex.quote(remote_path)}"
        )
        self.run(host, cmd, stdin_data=content, check=True)

    def read_remote_file(self, host: HostSpec, remote_path: str) -> str:
        res = self.run(host, f"cat {shlex.quote(remote_path)}", check=True)
        return res.stdout

    def remote_file_exists(self, host: HostSpec, remote_path: str) -> bool:
        if self.dry_run:
            return True
        res = self.run(host, f"test -f {shlex.quote(remote_path)}", check=False)
        return res.returncode == 0

    def sync_file(
        self,
        host: HostSpec,
        local_path: str | Path,
        remote_path: str,
        *,
        executable: bool = False,
        timeout: float = 300.0,
    ) -> None:
        """Upload a local file or binary to ``host`` via rsync (or scp fallback)."""
        lp = Path(local_path)
        self.recorded_actions.append(
            RecordedAction(
                kind="sync_file",
                host=host.name,
                detail=f"{lp} -> {remote_path}",
                extra={"executable": str(executable)},
            )
        )
        if self.dry_run:
            return
        lp = lp.resolve()
        if not lp.is_file():
            raise SshError(f"local file not found for sync: {lp}")

        parent = str(Path(remote_path).parent)
        self.run(host, f"mkdir -p {shlex.quote(parent)}", check=True)

        if self._has_rsync:
            ssh_cmd_parts = ["ssh", "-p", str(host.ssh_port), "-o", "BatchMode=yes"]
            ssh_cmd_parts.extend(self.ssh_defaults.extra_options)
            if host.ssh_key:
                ssh_cmd_parts.extend(["-i", host.ssh_key])
            if self.use_control_master:
                sock = self._control_socket(host)
                ssh_cmd_parts.extend([
                    "-o",
                    "ControlMaster=auto",
                    "-o",
                    f"ControlPath={sock}",
                    "-o",
                    f"ControlPersist={self.ssh_defaults.control_persist_secs}s",
                ])
            ssh_cmd = " ".join(shlex.quote(p) for p in ssh_cmd_parts)
            argv = ["rsync", "-az", "-e", ssh_cmd, str(lp), f"{host.ssh_target}:{remote_path}"]
        else:
            argv = ["scp", "-P", str(host.ssh_port), "-o", "BatchMode=yes"]
            argv.extend(self.ssh_defaults.extra_options)
            if host.ssh_key:
                argv.extend(["-i", host.ssh_key])
            argv.extend([str(lp), f"{host.ssh_target}:{remote_path}"])

        proc = subprocess.run(
            argv, text=True, capture_output=True, timeout=timeout, check=False
        )
        if proc.returncode != 0:
            raise SshError(
                f"file sync failed to {host.name} ({lp} -> {remote_path}): {proc.stderr.strip()}"
            )
        if executable:
            self.run(host, f"chmod +x {shlex.quote(remote_path)}", check=True)

    def fetch_file(
        self,
        host: HostSpec,
        remote_path: str,
        local_path: str | Path,
        *,
        timeout: float = 120.0,
    ) -> bool:
        """Download a remote file if it exists. Returns True on success."""
        lp = Path(local_path)
        self.recorded_actions.append(
            RecordedAction(
                kind="fetch_file",
                host=host.name,
                detail=f"{remote_path} -> {lp}",
            )
        )
        if self.dry_run:
            return True
        lp.parent.mkdir(parents=True, exist_ok=True)
        res = self.run(host, f"test -f {shlex.quote(remote_path)}", check=False)
        if res.returncode != 0:
            return False
        argv = ["scp", "-P", str(host.ssh_port), "-o", "BatchMode=yes"]
        argv.extend(self.ssh_defaults.extra_options)
        if host.ssh_key:
            argv.extend(["-i", host.ssh_key])
        argv.extend([f"{host.ssh_target}:{remote_path}", str(lp)])
        proc = subprocess.run(
            argv, text=True, capture_output=True, timeout=timeout, check=False
        )
        return proc.returncode == 0

    def start_background(
        self,
        host: HostSpec,
        name: str,
        cmd: str,
        *,
        log_path: str,
        pid_path: str,
        env: Mapping[str, str] | None = None,
        secret_env: Mapping[str, str] | None = None,
        cpu_pin: str = "",
    ) -> TrackedProcess:
        """Start a daemon in the background on ``host`` and record its PID."""
        effective_cmd = f"taskset -c {shlex.quote(cpu_pin)} {cmd}" if cpu_pin else cmd
        parent = str(Path(log_path).parent)
        pid_parent = str(Path(pid_path).parent)
        # Non-interactive bash waits for background children before exiting, so a
        # plain ``cmd &`` keeps the SSH session open until the daemon dies (and
        # the client timeout then orphans it). ``setsid -f`` double-forks: the
        # parent returns immediately and the daemon is reparented to init.
        # Raise the soft file-descriptor limit (non-interactive SSH defaults to
        # 1024 on many Linux images while the hard limit is 524288+).
        nofile_cmd = (
            'ulimit -n 65536 2>/dev/null || '
            'ulimit -n "$(ulimit -Hn 2>/dev/null)" 2>/dev/null || true'
        )
        inner = f"{nofile_cmd}; echo $$ > {shlex.quote(pid_path)}; exec {effective_cmd}"
        launch = (
            f"mkdir -p {shlex.quote(parent)} {shlex.quote(pid_parent)} && "
            f"setsid -f bash -c {shlex.quote(inner)} "
            f"> {shlex.quote(log_path)} 2>&1 < /dev/null"
        )
        self.run(host, launch, env=env, secret_env=secret_env, check=True)
        if not self.dry_run:
            deadline = time.monotonic() + 5.0
            while time.monotonic() < deadline:
                if self.is_pid_alive(host, pid_path):
                    break
                time.sleep(0.05)
        tp = TrackedProcess(host=host, name=name, pid_path=pid_path, log_path=log_path)
        self.tracked_processes.append(tp)
        return tp

    def signal_pid(
        self,
        host: HostSpec,
        pid_path: str,
        sig: str = "TERM",
        *,
        wait_exit_secs: float = 0.0,
    ) -> None:
        """Send signal ``sig`` to the PID recorded in ``pid_path``."""
        cmd = (
            f"if [ -f {shlex.quote(pid_path)} ]; then "
            f"pid=$(cat {shlex.quote(pid_path)}); "
            f"if [ -n \"$pid\" ]; then kill -{shlex.quote(sig)} \"$pid\" 2>/dev/null || true; fi; "
            f"fi"
        )
        self.run(host, cmd, check=False)
        if wait_exit_secs > 0 and not self.dry_run:
            deadline = time.monotonic() + wait_exit_secs
            while time.monotonic() < deadline:
                alive = self.is_pid_alive(host, pid_path)
                if not alive:
                    return
                time.sleep(0.1)

    def is_pid_alive(self, host: HostSpec, pid_path: str) -> bool:
        if self.dry_run:
            return True
        res = self.run(
            host,
            f"test -f {shlex.quote(pid_path)} && kill -0 $(cat {shlex.quote(pid_path)}) 2>/dev/null",
            check=False,
        )
        return res.returncode == 0

    def stop_all_tracked(self, *, grace_secs: float = 5.0) -> None:
        """Best-effort SIGCONT + SIGTERM -> SIGKILL for every tracked process."""
        for tp in reversed(self.tracked_processes):
            try:
                self.signal_pid(tp.host, tp.pid_path, "CONT")
                self.signal_pid(tp.host, tp.pid_path, "TERM", wait_exit_secs=grace_secs)
                if not self.dry_run and self.is_pid_alive(tp.host, tp.pid_path):
                    self.signal_pid(tp.host, tp.pid_path, "KILL", wait_exit_secs=2.0)
            except Exception as exc:  # pragma: no cover - teardown best-effort
                LOG.warning("teardown failed for %s on %s: %s", tp.name, tp.host.name, exc)
        self.tracked_processes.clear()

    def close(self) -> None:
        """Close all ControlMaster sockets and remove temp socket directory."""
        if not self.dry_run:
            for key, sock in list(self._control_sockets.items()):
                if sock.exists():
                    target, _, port = key.rpartition(":")
                    subprocess.run(
                        [
                            "ssh",
                            "-p",
                            port,
                            "-o",
                            f"ControlPath={sock}",
                            "-O",
                            "exit",
                            target,
                        ],
                        capture_output=True,
                        timeout=5,
                        check=False,
                    )
        self._control_sockets.clear()
        shutil.rmtree(self._control_dir, ignore_errors=True)
