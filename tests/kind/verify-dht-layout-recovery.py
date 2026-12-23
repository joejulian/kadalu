"""Exercise namespace operations after a brick returns to a warm client."""

import os
from pathlib import Path
import shutil
import socket
import subprocess
import tempfile
import time


def wait_for(predicate, description, timeout=60):
    """Bound waits on a concrete condition in this disposable fixture."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.2)
    raise RuntimeError(f"Timed out waiting for {description}")


def listening(port):
    """Check the fixture's own loopback listener without touching its data."""
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=0.2):
            return True
    except OSError:
        return False


def main():
    """Keep a parent cached across loss/recovery, then remove its child."""
    root = Path(tempfile.mkdtemp(prefix="dht-layout-regression-"))
    mount = root / "mount"
    mount.mkdir()
    processes = []
    logs = []
    gluster = shutil.which("glusterfs") or "/opt/sbin/glusterfs"
    server = shutil.which("glusterfsd") or "/opt/sbin/glusterfsd"

    def start_brick(index):
        log = root / f"brick-{index}.log"
        process = subprocess.Popen([
            server, "--no-daemon", "--volfile", str(root / f"brick-{index}.vol"),
            "--log-file", str(log), "--pid-file", str(root / f"brick-{index}.pid"),
        ])
        processes.append(process)
        logs.append(log)
        wait_for(lambda: listening(25001 + index), f"brick {index}")
        return process

    def start_client(label):
        log = root / f"client-{label}.log"
        process = subprocess.Popen([
            gluster, "--no-daemon", "--volfile", str(root / "client.vol"),
            "--log-file", str(log), "--log-level", "DEBUG",
            "--attribute-timeout", "3600", "--entry-timeout", "3600", str(mount),
        ])
        processes.append(process)
        logs.append(log)
        wait_for(lambda: os.path.ismount(mount), f"client {label} mount")
        return process, log

    def connected(log, index):
        if not log.exists():
            return False
        return any(
            "Connected, attached to remote volume" in line and f"client-{index}" in line
            for line in log.read_text(encoding="utf-8", errors="replace").splitlines()
        )

    def stop(process):
        process.terminate()
        try:
            process.wait(timeout=15)
        except subprocess.TimeoutExpired as error:
            raise RuntimeError("Fixture process did not terminate cleanly") from error

    try:
        for index in range(2):
            brick = root / f"brick-{index}"
            brick.mkdir()
            (root / f"brick-{index}.vol").write_text(f"""
volume data
    type storage/posix
    option directory {brick}
end-volume
volume locks
    type features/locks
    subvolumes data
end-volume
volume brick
    type debug/io-stats
    subvolumes locks
end-volume
volume server
    type protocol/server
    option transport-type tcp
    option transport.socket.listen-port {25001 + index}
    option auth.addr.brick.allow 127.0.0.1
    subvolumes brick
end-volume
""", encoding="utf-8")
        clients = ""
        for index in range(2):
            clients += f"""
volume client-{index}
    type protocol/client
    option transport-type tcp
    option remote-host 127.0.0.1
    option remote-port {25001 + index}
    option remote-subvolume brick
    option ping-timeout 3
end-volume
"""
        (root / "client.vol").write_text(clients + """
volume distribute
    type cluster/distribute
    subvolumes client-0 client-1
end-volume
""", encoding="utf-8")
        bricks = [start_brick(index) for index in range(2)]
        first, first_log = start_client("initial")
        parent = mount / "network-cache"
        wait_for(lambda: all(listening(25001 + index) for index in range(2)), "both bricks")
        wait_for(lambda: all(connected(first_log, index) for index in range(2)), "both initial connections")
        parent.mkdir()
        for index in range(32):
            (parent / f"cache-{index}.lock").mkdir()
        sentinel = parent / "sentinel"
        sentinel.write_text("preserved\n", encoding="utf-8")
        subprocess.run(["umount", str(mount)], check=True, timeout=20)
        first.wait(timeout=20)
        stop(bricks[0])
        _, log = start_client("recovery")
        # The parent directory exists on both DHT children. With one child
        # unavailable, this lookup caches only the surviving child's range.
        parent.stat()
        print("Cached parent while one DHT child was unavailable", flush=True)
        bricks[0] = start_brick(0)
        wait_for(
            lambda: connected(log, 0),
            "recovered child connection",
        )
        # Do not stat/list the parent here: that would refresh its layout and
        # conceal the failure being tested. Kernel entry timeouts are long.
        for index in range(32):
            (parent / f"cache-{index}.lock").rmdir()
        assert sentinel.read_text(encoding="utf-8") == "preserved\n"
        for index in range(8):
            source = parent / f"new-{index}.lock"
            destination = parent / f"renamed-{index}.lock"
            source.mkdir()
            source.rename(destination)
            destination.rmdir()
        print("Namespace removal, lock recreation and rename survived child recovery", flush=True)
    finally:
        if os.path.ismount(mount):
            subprocess.run(["umount", str(mount)], check=False, timeout=20)
        for process in reversed(processes):
            if process.poll() is None:
                stop(process)
        for log in logs:
            if log.exists():
                print(f"--- {log.name} ---", flush=True)
                print("\n".join(log.read_text(encoding="utf-8", errors="replace").splitlines()[-80:]), flush=True)
        shutil.rmtree(root)


if __name__ == "__main__":
    main()
