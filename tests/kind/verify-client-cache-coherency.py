"""Verify that a cached CSI reader observes writes through another client."""

import hashlib
import subprocess
import sys
import time


def kubectl(*args):
    """Run a command against the disposable integration cluster."""
    return subprocess.check_output(["kubectl", *args], text=True).strip()


def main():
    """Overwrite a cached file through the independent provisioner mount."""
    namespace, reader, claim, pool = sys.argv[1:]
    filename = "cache-coherency.fixture"
    reader_path = f"/vault/{filename}"
    kubectl(
        "exec", reader, "--", "sh", "-ec",
        'head -c 65536 /dev/zero | tr "\\000" A > "$1"; sync',
        "sh", reader_path,
    )
    original = hashlib.sha256(b"A" * 65536).hexdigest()
    expected = hashlib.sha256(b"B" * 65536).hexdigest()

    def read_hash():
        return kubectl(
            "exec", reader, "--", "sha256sum", reader_path,
        ).split()[0]

    if read_hash() != original:
        raise RuntimeError("Reader did not cache the initial fixture")

    pv = kubectl("get", "pvc", claim, "-o", "jsonpath={.spec.volumeName}")
    subpath = kubectl(
        "get", "pv", pv, "-o", "jsonpath={.spec.csi.volumeAttributes.path}",
    )
    writer_path = f"/mnt/{pool}/{subpath}/{filename}"
    kubectl(
        "exec", "-n", namespace, "kadalu-csi-provisioner-0",
        "-c", "kadalu-provisioner", "--", "python3", "-c",
        "import os,sys; f=os.open(sys.argv[1],os.O_WRONLY); "
        "os.write(f,b'B'*65536); os.fsync(f); os.close(f)",
        writer_path,
    )
    deadline = time.monotonic() + 15
    while read_hash() != expected:
        if time.monotonic() >= deadline:
            raise RuntimeError("CSI reader retained stale data after remote write")
        time.sleep(1)
    print("CSI reader observed the same-size overwrite from another client")


if __name__ == "__main__":
    main()
