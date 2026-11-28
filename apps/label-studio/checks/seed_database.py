"""Create the ApertureDB objects referenced by the legacy project fixture."""
import json
import os
from io import BytesIO
from pathlib import Path

from aperturedb.Configuration import Configuration
from aperturedb.Connector import Connector
from PIL import Image


config = Configuration(name="test", host="database", port=55555, username="admin", password="admin",
                       use_ssl=True, verify_hostname=False, retry_max_attempts=45)
db = Connector(config=config)
image = BytesIO()
Image.new("RGB", (100, 80), color="tomato").save(image, format="PNG")
commands = [
    {"AddImage": {"class": "Images", "_ref": 1, "format": "png", "properties": {"fixture": "label-studio", "width": 100, "height": 80}}},
    {"AddBoundingBox": {"class": "BoundingBoxes", "image_ref": 1, "label": "Car", "rectangle": {"x": 2, "y": 4, "width": 8, "height": 16}}},
    {"AddEntity": {"_ref": 2, "class": "WorkflowSpec", "properties": {"workflow_name": "label-studio", "workflow_id": os.environ["WORKFLOW_SPEC_ID"]}}},
    {"AddEntity": {"class": "WorkflowRun", "properties": {"workflow_id": os.environ["WORKFLOW_RUN_ID"]}, "connect": {"ref": 2, "class": "HasRun"}}},
    {"FindImage": {"uniqueids": True, "blobs": False, "constraints": ["$fixture", "==", "label-studio"]}},
]
response, _ = db.query(commands, [image.getvalue()])
assert isinstance(response, list), response
assert all(next(iter(result.values()))["status"] == 0 for result in response), response
uid = response[-1]["FindImage"]["entities"][0]["_uniqueid"]
Path("/fixture/database.json").write_text(json.dumps({"uid": uid, "key": config.deflate()}))
