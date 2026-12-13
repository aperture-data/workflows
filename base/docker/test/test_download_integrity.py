"""Exercise the production verifiers without contacting either object store."""
import hashlib
import importlib.util
from pathlib import Path
from unittest.mock import MagicMock

import pytest


def load(path):
    spec = importlib.util.spec_from_file_location(path.stem, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_model_objects(tmp_path):
    model = load(Path("/workflows/base/docker/fetch_model.py"))
    path = tmp_path / "weight"
    path.write_bytes(b"abc")
    digests = [hashlib.sha256(b"abc").hexdigest(),
               hashlib.sha1(b"blob 3\0abc").hexdigest()]
    for digest in digests:
        model.verify(path, digest)
    path.write_bytes(b"abd")
    for digest in digests:
        with pytest.raises(ValueError, match="checksum"):
            model.verify(path, digest)


def test_verified_dataset_replacement(tmp_path, monkeypatch):
    dataset = load(Path("/workflows/apps/dataset-ingestion/app/fetch_dataset.py"))
    dest = tmp_path / "input.zip"
    dest.write_bytes(b"prior")
    response = MagicMock()
    monkeypatch.setattr(dataset.requests, "get", response)
    chunks = response.return_value.__enter__.return_value.iter_content
    item = (dest, "https://example.invalid/input.zip", hashlib.sha256(b"abc").hexdigest())
    chunks.return_value = [b"ab"]
    with pytest.raises(ValueError, match="Checksum"):
        dataset.fetch(item)
    assert dest.read_bytes() == b"prior"
    assert list(tmp_path.iterdir()) == [dest]
    chunks.return_value = [b"a", b"bc"]
    dataset.fetch(item)
    assert dest.read_bytes() == b"abc"
