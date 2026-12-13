"""Stage the complete verified COCO or CelebA input before extraction."""
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import os
from pathlib import Path
import re
import sys
import tempfile
from urllib.parse import quote

import requests


def fetch(item):
    path, url, sha256 = item
    digest = hashlib.sha256()
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as stream:
        tmp = Path(stream.name)
        try:
            with requests.get(url, stream=True, timeout=(15, 120)) as response:
                response.raise_for_status()
                for chunk in response.iter_content(1024 * 1024):
                    digest.update(chunk)
                    stream.write(chunk)
            stream.close()
            if digest.hexdigest() != sha256:
                raise ValueError(f"Checksum mismatch for {path.name}")
            tmp.replace(path)
        finally:
            tmp.unlink(missing_ok=True)


def main(corpus):
    bucket = os.environ["WF_DATA_SOURCE_GCP_BUCKET"]
    if not re.fullmatch(r"[a-z0-9][a-z0-9._-]+", bucket):
        raise ValueError("Expected a GCS bucket name")
    manifest = json.loads(Path(__file__).with_name("datasets.json").read_text())
    files = manifest[corpus]
    dest = Path("/app/input") / corpus
    dest.mkdir(parents=True, exist_ok=True)
    inputs = []
    for name, spec in files.items():
        url = f"https://storage.googleapis.com/{bucket}/workflows/{corpus}/{quote(name)}"
        # A mirror can have different object generations but must match the data.
        if bucket == "ad-demos-datasets":
            url += "?generation=" + spec["generation"]
        inputs.append((dest / name, url, spec["sha256"]))
    with ThreadPoolExecutor(max_workers=4) as pool:
        list(pool.map(fetch, inputs))


if __name__ == "__main__":
    main(sys.argv[1])
