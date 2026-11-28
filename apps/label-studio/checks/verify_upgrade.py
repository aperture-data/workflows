"""Verify a migrated, saved project through Django's HTTP stack and a real ApertureDB."""
from io import BytesIO
import json
import os
from pathlib import Path

import django

django.setup()

from adb_label_studio.models import ApertureDBExportStorageLink, ApertureDBImportStorageLink
from aperturedb.Connector import Connector
from django.test import Client
from PIL import Image
from tasks.models import Task


database = json.loads(Path("/fixture/database.json").read_text())
saved = json.loads(Path("/fixture/project.json").read_text())
task = Task.objects.get(pk=saved["task"])
assert task.data["image"] == saved["url"]
source_link = ApertureDBImportStorageLink.objects.get(task=task)
assert source_link.key == database["uid"] and task.get_storage_filename() == database["uid"]
assert ApertureDBExportStorageLink.objects.get(annotation_id=saved["annotation"]).storage.title == "Saved target"

client = Client(HTTP_HOST="localhost")
assert client.get(saved["url"]).status_code in (403, 404)
def login_as(name):
    browser = Client(HTTP_HOST="localhost")
    login = browser.post("/user/login/", {"email": f"{name}@example.invalid", "password": "fixture-only-password"})
    assert login.status_code == 302, login.status_code
    return browser


client = login_as("outsider")
assert client.get(saved["url"]).status_code in (403, 404)
client = login_as("owner")
media = client.get(saved["url"])
assert media.status_code == 200 and media["Content-Type"].startswith("image/"), media.status_code
pixels = Image.open(BytesIO(b"".join(media.streaming_content) if media.streaming else media.content))
assert pixels.size == (100, 80) and pixels.convert("RGB").getpixel((0, 0)) == (255, 99, 71)

db = Connector(key=database["key"])

# Source Sync must accept a saved property filter, keep the old task and import a new prediction.
buffer = BytesIO()
pixels.save(buffer, format="PNG")
result, _ = db.query([
    {"AddImage": {"class": "Images", "_ref": 1, "format": "png",
                  "properties": {"fixture": "label-studio", "width": 100, "height": 80}}},
    {"AddBoundingBox": {"class": "BoundingBoxes", "image_ref": 1, "label": "Car",
                        "rectangle": {"x": 10, "y": 20, "width": 20, "height": 20}}},
], [buffer.getvalue()])
assert isinstance(result, list) and all(next(iter(command.values()))["status"] == 0 for command in result), result
source_link.storage.sync()
new_task = Task.objects.filter(project=task.project).exclude(pk=task.pk).get()
prediction = new_task.predictions.get().result[0]
assert prediction["value"]["rectanglelabels"] == ["Car"]
assert (prediction["value"]["x"], prediction["value"]["y"]) == (10, 25)
assert ApertureDBImportStorageLink.objects.filter(storage=source_link.storage).count() == 2

region = {
    "id": "saved-region", "from_name": "label", "to_name": "image", "type": "rectanglelabels",
    "original_width": 100, "original_height": 80, "image_rotation": 0,
    "value": {"x": 10, "y": 25, "width": 20, "height": 25, "rotation": 0, "rectanglelabels": ["Car"]},
}
endpoint = f'/api/annotations/{saved["annotation"]}/'


def saved_objects():
    response, _ = db.query([
        {"FindEntity": {"with_class": "LS_annotation", "constraints": ["$LS_id", "==", str(saved["annotation"])],
                        "results": {"list": ["LS_data", "workflow_id"]}}},
        {"FindBoundingBox": {"with_class": "BoundingBoxes", "constraints": ["$LS_id", "==", region["id"]],
                             "coordinates": True, "labels": True, "results": {"list": ["workflow_id"]}}},
        {"FindConnection": {"with_class": "WorkflowAdded", "results": {"count": True}}},
    ])
    assert isinstance(response, list) and all(next(iter(command.values()))["status"] == 0 for command in response), response
    return response[0]["FindEntity"], response[1]["FindBoundingBox"], response[2]["FindConnection"]


for x in (10, 40):
    region["value"]["x"] = x
    edited = client.patch(endpoint, {"result": [region]}, content_type="application/json")
    assert edited.status_code == 200, (edited.status_code, edited.content[:400])
    annotations, boxes, provenance = saved_objects()
    assert annotations["returned"] == 1 and boxes["returned"] == 1
    annotation = annotations["entities"][0]
    assert json.loads(annotation["LS_data"])["result"][0]["value"]["x"] == x
    box = boxes["entities"][0]
    assert box["_coordinates"] == {"x": x, "y": 20, "width": 20, "height": 20}, box
    assert box["_label"] == "Car" and box["workflow_id"] == os.environ["WORKFLOW_RUN_ID"]
    assert provenance["count"] == 2 and annotation["workflow_id"] == os.environ["WORKFLOW_RUN_ID"]

deleted = client.delete(endpoint)
assert deleted.status_code == 204, (deleted.status_code, deleted.content[:400])
annotations, boxes, provenance = saved_objects()
assert annotations["returned"] == boxes["returned"] == provenance["count"] == 0
print("Verified saved project, media permissions, source sync with a bounding-box prediction, and annotation edit/update/delete with provenance.")
