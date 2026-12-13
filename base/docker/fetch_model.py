"""Populate an offline Hugging Face cache from the app's reviewed file list."""
import hashlib
import json
from pathlib import Path
import sys



def verify(path, digest):
    # Hub LFS objects have a SHA-256. Small files use Git blob object IDs.
    if len(digest) == 64:
        checksum = hashlib.sha256()
    else:
        checksum = hashlib.sha1(f"blob {path.stat().st_size}\0".encode())
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            checksum.update(block)
    if checksum.hexdigest() != digest:
        raise ValueError(f"Model checksum failed for {path}")


def main(manifest):
    from huggingface_hub import snapshot_download
    spec = json.loads(Path(manifest).read_text())
    snapshot = Path(snapshot_download(
        spec["repo"], revision=spec["revision"], allow_patterns=list(spec["files"])))
    if snapshot.name != spec["revision"]:
        raise ValueError(f"Unexpected model snapshot {snapshot}")
    for name, digest in spec["files"].items():
        verify(snapshot / name, digest)
    # Offline consumers that use just the model ID resolve this local reference.
    refs = snapshot.parent.parent / "refs"
    refs.mkdir(exist_ok=True)
    (refs / "main").write_text(spec["revision"])


if __name__ == "__main__":
    main(sys.argv[1])
