"""Run with the fork's Django models to create an authentic saved SQLite project."""
import json
from pathlib import Path

import django

django.setup()

from django.conf import settings
from django.contrib.auth import get_user_model
from io_storages.aperturedb.models import (
    ApertureDBExportStorage, ApertureDBExportStorageLink, ApertureDBImportStorage, ApertureDBImportStorageLink,
)
from organizations.models import Organization
from projects.models import Project
from tasks.models import Annotation, Task


def user_with_organization(name):
    user = get_user_model().objects.create_user(email=f"{name}@example.invalid", password="fixture-only-password")
    user.active_organization = Organization.create_organization(created_by=user, title=name)
    user.save(update_fields=["active_organization"])
    return user


fixture = json.loads(Path("/fixture/database.json").read_text())
owner = user_with_organization("owner")
user_with_organization("outsider")
project = Project.objects.create(
    title="Saved project", created_by=owner, organization=owner.active_organization,
    label_config='<View><Image name="image" value="$image"/><RectangleLabels name="label" toName="image"><Label value="Car"/></RectangleLabels></View>',
)
source = ApertureDBImportStorage.objects.create(
    project=project, title="Saved source", aperturedb_key=fixture["key"], predictions=True,
    constraints='{"fixture": ["==", "label-studio"]}',
)
# Keep the exact URL shape stored by the fork. get_data() also queries the old database protocol.
url = f'{settings.HOSTNAME}/data/aperturedb/?title={source.title}&key={fixture["uid"]}'
task = Task.objects.create(project=project, data={"image": url})
ApertureDBImportStorageLink.create(task, fixture["uid"], source)
annotation = Annotation.objects.create(task=task, project=project, result=[], completed_by=owner)
target = ApertureDBExportStorage(project=project, title="Saved target", aperturedb_key=fixture["key"])
ApertureDBExportStorage.objects.bulk_create([target])  # avoid automatic sync from the legacy SDK
ApertureDBExportStorageLink.create(annotation, target)
Path("/fixture/project.json").write_text(json.dumps({"task": task.id, "annotation": annotation.id, "url": url}))
