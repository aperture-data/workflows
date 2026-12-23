"""Database access through the SQL workflow's local connection pool."""

import json
import base64
import uuid
from typing import List, Optional, Tuple, Dict
from .common import PROXY_SOCKET_PATH, UnixHTTPConnection
from .schema import native_classes


def _multipart(boundary: str, query: List[dict], blobs: Optional[List[bytes]]) -> bytes:
    sep = f"--{boundary}\r\n".encode()
    end = f"--{boundary}--\r\n".encode()
    body = bytearray()
    # query part
    body += sep
    body += b'Content-Disposition: form-data; name="query"\r\n'
    body += b'Content-Type: application/json\r\n\r\n'
    body += json.dumps(query).encode("utf-8") + b"\r\n"
    # blobs parts
    for i, b in enumerate(blobs or []):
        body += sep
        body += f'Content-Disposition: form-data; name="blobs"; filename="blob{i}.bin"\r\n'.encode(
        )
        body += b'Content-Type: application/octet-stream\r\n\r\n'
        body += b + b"\r\n"
    body += end
    return bytes(body)


def execute_query(
    json_query: List[dict],
    blobs: Optional[List[bytes]] = None,
    uds_path: str = PROXY_SOCKET_PATH,
) -> Tuple[List[dict], List[bytes]]:
    boundary = "----apdb-" + uuid.uuid4().hex
    body = _multipart(boundary, json_query, blobs)

    conn = UnixHTTPConnection(uds_path)
    try:
        conn.putrequest("POST", "/aperturedb")
        conn.putheader(
            "Content-Type", f"multipart/form-data; boundary={boundary}")
        conn.putheader("Content-Length", str(len(body)))
        conn.endheaders()
        conn.send(body)

        resp = conn.getresponse()
        resp_status = resp.status
        data = resp.read()
    finally:
        conn.close()

    if resp_status != 200:
        try:
            detail = json.loads(data)["detail"]
        except (ValueError, TypeError, KeyError):
            detail = "Invalid response from the query proxy."
        raise RuntimeError(f"ApertureDB query failed (HTTP {resp_status}): {detail}")
    parsed = json.loads(data)
    return parsed["json"], [base64.b64decode(s) for s in parsed["blobs"]]


_SCHEMA = None  # Global schema variable; see get_schema()
_INDEXES = None  # Index definitions for the same imported schema snapshot.


def get_schema() -> Dict:
    """Get the global schema. Lazy initialization."""
    global _SCHEMA
    if _SCHEMA is None:
        response, _ = execute_query([{"GetSchema": {}}])
        _SCHEMA = response[0]["GetSchema"]

    return _SCHEMA


def get_classes(field, schema=None):
    """Return native node categories or endpoint-scoped connection categories."""
    global _INDEXES
    if schema is None:
        schema = get_schema()
    if _INDEXES is None:
        response, _ = execute_query([{"GetIndexes": {}}])
        _INDEXES = response[0]["GetIndexes"].get("indexes", [])
    return native_classes(field, schema, _INDEXES)
