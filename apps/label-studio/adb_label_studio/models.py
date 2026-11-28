"""This file and its contents are licensed under the Apache License 2.0. Please see the included NOTICE for copyright information and LICENSE for a copy of the license."""

import json
import logging
import time
from functools import lru_cache, partial
from io import BytesIO
from urllib.parse import parse_qs, urlencode, urlsplit

from aperturedb.CommonLibrary import create_connector
from aperturedb.Configuration import Configuration
from aperturedb.ConnectionPool import ConnectionPool
from aperturedb.Constraints import predicate, to_expression
from core.redis import start_job_async_or_sync
from core.utils.io import resolve_host_for_ssrf
from django.conf import settings
from django.db import models
from django.db.models.signals import post_save, pre_delete
from django.dispatch import receiver
from django.utils.translation import gettext_lazy as _
from io_storages.base_models import (
    ExportStorage,
    ExportStorageLink,
    ImportStorage,
    ImportStorageLink,
    ProjectStorageMixin,
)
from io_storages.utils import StorageObject
from PIL import Image
from tasks.models import Annotation

from .extensions import (
    append_to_save_annotation,
    append_to_save_bbox,
    extension_iface,
    modify_annotation_add_props,
    modify_bbox_add_props,
)

logger = logging.getLogger(__name__)


def combine_constraints(*terms):
    filters = [term for term in terms if term]
    if len(filters) > 1:
        return ["all", *filters]
    return filters[0] if filters else None


def stored_constraints(value):
    return to_expression(json.loads(value)) if value else None


def image_dimensions():
    if not settings.APERTUREDB_UNTAGGED_IMAGES:
        return ["all", predicate("width", ">", 0), predicate("height", ">", 0)]


@lru_cache(maxsize=32)
def get_pool_by_key(key):
    return ConnectionPool(connection_factory=partial(create_connector, key=key))


def default_limit():
    return settings.APERTUREDB_DEFAULT_LIMIT


def default_predictions():
    return settings.APERTUREDB_DEFAULT_LOAD_PREDICTIONS


def can_access_project(project, user):
    return (
        user.is_authenticated
        and user.active_organization_id == project.organization_id
        and project.organization.has_permission(user)
        and project.has_permission(user)
    )


class ApertureDBStorageMixin(models.Model):
    hostname = models.TextField(_("hostname"), null=True, blank=True, help_text="ApertureDB host name")
    port = models.PositiveIntegerField(_("port"), null=True, blank=True, help_text="ApertureDB host port")
    username = models.TextField(_("username"), null=True, blank=True, help_text="ApertureDB user name")
    password = models.TextField(_("password"), null=True, blank=True, help_text="ApertureDB user password")
    token = models.TextField(_("token"), null=True, blank=True, help_text="ApertureDB user token")
    use_ssl = models.BooleanField(
        _("use_ssl"), default=True, help_text="Use SSL when communicating with ApertureDB"
    )

    aperturedb_key = models.TextField(
        _("aperturedb_key"), null=True, blank=True, help_text="ApertureDB Key for configuring Access"
    )

    secure_fields = ["password", "token", "aperturedb_key"]

    @staticmethod
    def _response_status(response):
        statuses = [result["status"] for command in response for result in command.values()]
        # A failed prerequisite must not be masked by a successful later command.
        return next((status for status in statuses if status < 0), max(statuses))

    def has_permission(self, user):
        return can_access_project(self.project, user)

    def pool(self):
        key = settings.APERTUREDB_KEY or self.aperturedb_key
        if not key:
            if not self.hostname:
                raise ValueError("Configure an ApertureDB key or storage hostname.")
            host = self.hostname
            if settings.SSRF_PROTECTION_ENABLED:
                host = resolve_host_for_ssrf(host, self.port or 55555)
            key = Configuration(
                name="label-studio",
                host=host,
                port=self.port or 55555,
                username=self.username or "",
                password=self.password or "",
                token=self.token or None,
                use_ssl=self.use_ssl,
            ).deflate()
        return get_pool_by_key(key)

    def validate_connection(self, client=None):
        with self.pool().get_connection() as db:
            response, _ = db.query([{"GetStatus": {}}])
        if self._response_status(response) != 0:
            raise ValueError("ApertureDB rejected the storage connection.")

    class Meta:
        abstract = True


class ApertureDBImportStorageBase(ApertureDBStorageMixin, ImportStorage):
    # Tasks contain authenticated HTTP media URLs. Upstream should not attempt
    # to parse the image IDs as JSON filenames during source storage sync.
    use_blob_urls = True

    def can_resolve_url(self, url):
        return False

    constraints = models.TextField(
        _("constraints"),
        blank=True,
        null=True,
        help_text="ApertureDB FindImage constraints (see https://docs.aperturedata.io/query_language/Reference/shared_command_parameters/constraints)",
    )

    predictions = models.BooleanField(
        _("predictions"),
        default=default_predictions,
        help_text="Load bounding box predictions from ApertureDB?",
    )

    pred_constraints = models.TextField(
        _("constraints"),
        blank=True,
        null=True,
        help_text="ApertureDB constraints on bounding box predictions (see https://docs.aperturedata.io/query_language/Reference/shared_command_parameters/constraints)",
    )

    limit = models.PositiveIntegerField(
        _("limit"), null=True, blank=True, help_text="Maximum number of tasks", default=default_limit
    )

    as_format_jpg = models.BooleanField(
        _("as_format_jpg"),
        default=False,
        help_text="Convert images to JPEG format when loading from ApertureDB",
    )

    def iter_objects(self):
        yield from self.iter_keys()

    def get_unified_metadata(self, key):
        return {"key": key, "last_modified": None, "size": None}

    def iter_keys(self):
        batch = 100

        offset = 0
        find_images = {"uniqueids": True, "blobs": False}
        constraints = combine_constraints(image_dimensions(), stored_constraints(self.constraints))
        if constraints:
            find_images["constraints"] = constraints

        while not self.limit or offset < self.limit:
            find_images["limit"] = min(batch, self.limit - offset) if self.limit else batch
            started = time.monotonic()
            with self.pool().get_connection() as db:
                find_images["offset"] = offset
                (res, _) = db.query([{"FindImage": find_images}])
            logger.debug("Fetched image IDs at offset %s in %.3fs", offset, time.monotonic() - started)
            if self._response_status(res) != 0:
                raise ValueError(f"Failed to query images: {db.get_last_response_str()}")
            fe_result = res[0]["FindImage"]
            if fe_result["returned"] == 0:
                return
            ids = [ent["_uniqueid"] for ent in fe_result["entities"]] if "entities" in fe_result else []
            self._last_iterkeys = set(ids)
            self._bbox_annotation_cache = {}
            yield from ids
            offset += len(ids)
            if not ids:
                break

    @staticmethod
    def _adb_to_rectanglelabels(img, bboxen):
        width = img["width"]
        height = img["height"]
        return (
            [
                {
                    "result": [
                        {
                            "from_name": "label",
                            "to_name": "image",
                            "id": str(bbx["LS_id"] if bbx.get("LS_id") is not None else bbx["_uniqueid"]),
                            "type": "rectanglelabels",
                            "original_width": width,
                            "original_height": height,
                            "image_rotation": 0,
                            "value": {
                                "rotation": 0,
                                "x": 100 * bbx["_coordinates"]["x"] / width,
                                "y": 100 * bbx["_coordinates"]["y"] / height,
                                "width": 100 * bbx["_coordinates"]["width"] / width,
                                "height": 100 * bbx["_coordinates"]["height"] / height,
                                "rectanglelabels": [bbx["_label"]],
                            },
                            "readonly": settings.APERTUREDB_PREDICTIONS_READONLY,
                        }
                        for bbx in bboxen
                    ]
                }
            ]
            if len(bboxen) > 0
            else []
        )

    def _get_bbox_annotations(self, key, project_id):
        """Get the bounding boxes and annotations for a single image

        For performance reasons, we cache the results for the last batch of images returned by iterkeys.

        Args:
            key: The image key
            project_id: The project id

        Returns:
            annotations
            predictions
        """
        if hasattr(self, "_bbox_annotation_cache") and key in self._bbox_annotation_cache:
            logger.debug(f"Using cached annotations for {key}")
            return self._bbox_annotation_cache[key]

        if hasattr(self, "_last_iterkeys") and key in self._last_iterkeys:
            logger.debug(f"Generating new annotation cache {len(self._last_iterkeys)} for {key}")
            # replace cache with new batch
            self._bbox_annotation_cache = {
                key: (anns, preds)
                for key, anns, preds in self._get_bbox_annotations_batch(self._last_iterkeys, project_id)
            }
            return self._bbox_annotation_cache[key]

        # Bypass cache and query for a single image
        logger.debug(f"Querying for single image {key}")
        return next(self._get_bbox_annotations_batch([key], project_id))[1:]

    def _get_bbox_annotations_batch(self, keys, project_id):
        logger.info(f"Getting annotations for {len(keys)} images")
        query = [
            {
                "FindImage": {
                    "blobs": False,
                    "_ref": 1,
                    "results": {"list": ["width", "height"]},
                    "uniqueids": True,
                    "constraints": combine_constraints(
                        image_dimensions(), predicate("_uniqueid", "in", list(keys))
                    ),
                }
            },
            {
                "FindEntity": {
                    "with_class": "LS_annotation",
                    "is_connected_to": {"ref": 1},
                    "constraints": predicate("LS_project_id", "==", project_id),
                    "results": {"list": ["LS_data"]},
                    "group_by_source": True,
                }
            },
        ]
        if self.predictions:
            if settings.APERTUREDB_UNTAGGED_IMAGES:
                query[0]["FindImage"]["blobs"] = True
            query.append(
                {
                    "FindBoundingBox": {
                        "image_ref": 1,
                        "blobs": False,
                        "coordinates": True,
                        "labels": True,
                        "uniqueids": True,
                        "results": {"list": ["LS_id"]},
                        "constraints": combine_constraints(
                            stored_constraints(self.pred_constraints), predicate("LS_id", "==", None)
                        ),
                        "group_by_source": True,
                    }
                }
            )

        with self.pool().get_connection() as db:
            res, blobs = db.query(query)
        status = self._response_status(res)
        if status != 0:
            raise ValueError(f"Error retrieving ApertureDB image data : {db.get_last_response_str()}")
        if "entities" in res[0]["FindImage"]:
            for img_idx, img in enumerate(res[0]["FindImage"]["entities"]):
                key = img["_uniqueid"]

                anns = (
                    res[1]["FindEntity"]["entities"].get(key, [])
                    if res[1]["FindEntity"]["returned"] > 0
                    else []
                )
                anns = [json.loads(ann["LS_data"]) for ann in anns]
                anns = [{"result": ann["result"]} for ann in anns]

                if self.predictions:
                    # if untagged supported, load width/height from the blob.
                    if settings.APERTUREDB_UNTAGGED_IMAGES:
                        pil_image = Image.open(BytesIO(blobs[img_idx]))

                        img["width"], img["height"] = pil_image.size
                    bboxen = (
                        res[2]["FindBoundingBox"]["entities"].get(key, [])
                        if res[2]["FindBoundingBox"]["returned"] > 0
                        else []
                    )
                    preds = self._adb_to_rectanglelabels(img, bboxen)
                else:
                    preds = []

                yield key, anns, preds

    def get_data(self, key):
        media_query = urlencode({"title": self.title or "none", "key": key})
        data = {"data": {settings.DATA_UNDEFINED_NAME: f"{settings.HOSTNAME}/data/aperturedb/?{media_query}"}}

        anns, preds = self._get_bbox_annotations(key, self.project.id)
        if len(anns) > 0:
            data["annotations"] = anns
        if len(preds) > 0:
            data["predictions"] = preds
        return [StorageObject(key=key, task_data=data)]

    def get_blob(self, uniqueid):
        started = time.monotonic()
        req = [
            {
                "FindImage": {
                    "blobs": True,
                    "constraints": predicate("_uniqueid", "==", uniqueid),
                }
            }
        ]
        if self.as_format_jpg:
            req[0]["FindImage"]["as_format"] = "jpg"
        with self.pool().get_connection() as db:
            res, blob = db.query(req)
        logger.debug("Fetched image %s in %.3fs", uniqueid, time.monotonic() - started)
        status = self._response_status(res)
        if status == 0:
            return blob[0] if blob else None
        if status == 1:  # empty
            return None
        raise ValueError(f"Error retrieving ApertureDB image data : {db.get_last_response_str()}")

    def scan_and_create_links(self):
        return self._scan_and_create_links(ApertureDBImportStorageLink)

    class Meta:
        abstract = True


class ApertureDBImportStorage(ApertureDBImportStorageBase, ProjectStorageMixin):
    class Meta:
        db_table = "io_storages_aperturedbimportstorage"


class AnnotationBBox:
    @staticmethod
    def _get(obj, key, description="rectangle annotation"):
        if not isinstance(obj, dict):
            raise ValueError(f"{description} must be a dict")
        if key not in obj:
            raise ValueError(f'{description} must include "{key}"')
        return obj[key]

    def __init__(self, ann):
        self.original_width = self._get(ann, "original_width")
        self.original_height = self._get(ann, "original_height")
        if self._get(ann, "image_rotation") != 0:
            raise ValueError("Annotation must have 0 image_rotation")
        val = self._get(ann, "value")
        self.rect = {
            "x": int(self._get(val, "x", "annotation value") * self.original_width / 100),
            "y": int(self._get(val, "y", "annotation value") * self.original_height / 100),
            "width": int(self._get(val, "width", "annotation value") * self.original_width / 100),
            "height": int(self._get(val, "height", "annotation value") * self.original_height / 100),
        }
        if self._get(val, "rotation", "annotation value") != 0:
            raise ValueError("annotation value must have 0 rotation")
        self.labels = val["rectanglelabels"] if "rectanglelabels" in val else []
        if len(self.labels) > 1:
            raise ValueError(f"rectangle annotation can have at most one label: {','.join(self.labels)}")
        self.text = val["text"] if "text" in val else []

    @staticmethod
    def _attr_must_match(a, b, attr):
        a_val = a[attr] if isinstance(a, dict) else getattr(a, attr)
        b_val = b[attr] if isinstance(b, dict) else getattr(b, attr)
        if a_val != b_val:
            raise ValueError(f"Annotations have mismatched {attr}: {a_val} != {b_val}")

    def merge(self, other):
        if not isinstance(other, AnnotationBBox):
            other = AnnotationBBox(other)
        self._attr_must_match(self, other, "original_width")
        self._attr_must_match(self, other, "original_height")
        self._attr_must_match(self.rect, other.rect, "x")
        self._attr_must_match(self.rect, other.rect, "y")
        self._attr_must_match(self.rect, other.rect, "width")
        self._attr_must_match(self.rect, other.rect, "height")
        self.labels.extend(other.labels)
        if len(self.labels) > 1:
            raise ValueError(f"rectangle annotation can have at most one label: {','.join(self.labels)}")
        self.text.extend(other.text)


class ApertureDBExportStorage(ApertureDBStorageMixin, ExportStorage):
    class Meta:
        db_table = "io_storages_aperturedbexportstorage"

    def save_annotation(self, annotation):
        logger.info(
            f"Creating new object on {self.__class__.__name__} Storage {self} for annotation {annotation}..."
        )
        # The upstream task-oriented export mode serializes all annotations in a
        # task. LS_annotation is one entity per annotation, with its own result.
        from core.utils.common import load_func

        serializer = load_func(settings.STORAGE_ANNOTATION_SERIALIZER)
        ser_annotation = serializer(annotation, context={"project": self.project}).data

        bbox_map = {}
        regions = annotation.result if isinstance(annotation.result, list) else [annotation.result]
        for ann in regions:
            if "type" not in ann:
                continue

            if ann["id"] in bbox_map:
                bbox_map[ann["id"]].merge(ann)
            elif ann["type"].startswith("rectangle"):
                bbox_map[ann["id"]] = AnnotationBBox(ann)

        img_id = annotation.task.get_storage_filename()
        if not img_id:
            for url in annotation.task.data.values():
                if isinstance(url, str) and urlsplit(url).path.endswith("/data/aperturedb/"):
                    img_id = parse_qs(urlsplit(url).query).get("key", [None])[0]
                    if img_id:
                        break
            if not img_id:
                raise ValueError("The annotation task has no ApertureDB source image.")

        ann_id = str(annotation.id)

        # Initial scan to see if bounding boxes already exist.
        # This is necessary because some existing bounding boxes don't have LS_id set.
        # Instead we rely on the LS id being the same as the _uniqueid.
        query = [
            {
                "FindImage": {
                    "blobs": False,
                    "constraints": predicate("_uniqueid", "==", img_id),
                    "_ref": 1,
                }
            },
            {
                "FindBoundingBox": {
                    "blobs": False,
                    "image_ref": 1,
                    "uniqueids": True,
                    "results": {"list": ["LS_id"]},
                }
            },
        ]
        with self.pool().get_connection() as db:
            res, _ = db.query(query)
        status = self._response_status(res)
        if status != 0:
            raise ValueError(f"Error saving annotation data to ApertureDB : {db.get_last_response_str()}")
        # Scan results to see if they exist or not, and which field to use as the id.
        bbox_id_fields = {}
        if "entities" in res[1]["FindBoundingBox"]:
            for bbx in res[1]["FindBoundingBox"]["entities"]:
                if bbx.get("LS_id") in bbox_map:
                    bbox_id_fields[bbx["LS_id"]] = "LS_id"
                elif bbx["_uniqueid"] in bbox_map:
                    bbox_id_fields[bbx["_uniqueid"]] = "_uniqueid"

        logger.info(f"{img_id=}, {ann_id=}, {bbox_id_fields=}")

        # TODO: Small race condition here. If a bounding box is added between the initial scan and the save, it will be missed.

        # Now save the annotation
        query = [
            {
                "FindImage": {
                    "blobs": False,
                    "constraints": predicate("_uniqueid", "==", img_id),
                    "results": {"count": True},
                    "_ref": 1,
                }
            },
            {
                "AddEntity": {
                    "class": "LS_annotation",
                    "if_not_found": predicate("LS_id", "==", ann_id),
                    "properties": {
                        "LS_id": ann_id,
                    },
                    "connect": {
                        "ref": 1,
                        "class": "LS_annotation_image",
                    },
                    "_ref": 2,
                }
            },
            {
                "UpdateEntity": {
                    "ref": 2,
                    "properties": {
                        "LS_created_at": {"_date": annotation.created_at.isoformat()},
                        "LS_project_title": annotation.project.title,
                        "LS_project_id": annotation.project.id,
                        "LS_completed_by": annotation.completed_by.email if annotation.completed_by else "",
                        "LS_updated_at": {"_date": annotation.updated_at.isoformat()},
                        "LS_updated_by": annotation.updated_by.email if annotation.updated_by else "",
                        "LS_data": json.dumps(ser_annotation),
                    },
                }
            },
        ]

        ctx = extension_iface(ref=2, object_ref=2, object_id=str(ann_id))
        query[1]["AddEntity"]["properties"] = modify_annotation_add_props(
            query[1]["AddEntity"]["properties"], ctx
        )
        query.extend(append_to_save_annotation(ctx))

        ref = ctx.ref + 1
        for id_, bbox in bbox_map.items():
            if id_ in bbox_id_fields:  # Updated existing bounding box
                id_field = bbox_id_fields[id_]
                query.extend(
                    [
                        {
                            "FindBoundingBox": {
                                "_ref": ref,
                                "image_ref": 1,
                                "constraints": predicate(id_field, "==", id_),
                            }
                        },
                        {
                            "UpdateBoundingBox": {
                                "ref": ref,
                                "rectangle": bbox.rect,
                                "label": bbox.labels[0] if len(bbox.labels) > 0 else "",
                                "properties": {
                                    "LS_text": json.dumps(bbox.text),
                                    "LS_annotation": ann_id,
                                    "LS_label": json.dumps(bbox.labels),
                                },
                            }
                        },
                    ]
                )
            else:
                bbox_query = [
                    {
                        "AddBoundingBox": {
                            "class": "BoundingBoxes",
                            "image_ref": 1,
                            "_ref": ref,
                            "rectangle": bbox.rect,
                            "label": bbox.labels[0] if len(bbox.labels) > 0 else "",
                            "properties": {
                                "LS_id": id_,
                                "LS_text": json.dumps(bbox.text),
                                "LS_annotation": ann_id,
                                "LS_label": json.dumps(bbox.labels),
                            },
                        }
                    },
                    {"AddConnection": {"class": "LS_annotation_region", "src": 2, "dst": ref}},
                ]
                bbox_query[0]["AddBoundingBox"]["properties"] = modify_bbox_add_props(
                    bbox_query[0]["AddBoundingBox"]["properties"], ctx
                )
                query.extend(bbox_query)

            ctx.ref = ref
            ctx.object_ref = ref
            ctx.object_id = str(ann_id) + "_" + str(id_)
            query.extend(append_to_save_bbox(ctx))
            ref = ctx.ref + 1

        with self.pool().get_connection() as db:
            res, _ = db.query(query)
        status = self._response_status(res)
        if status not in (0, 2):
            raise ValueError(f"Error saving annotation data to ApertureDB : {db.get_last_response_str()}")

        ApertureDBExportStorageLink.create(annotation, self)

    def delete_annotation(self, annotation):
        logger.info(
            f"Deleting object on {self.__class__.__name__} Storage {self} for annotation {annotation}..."
        )

        ann_id = str(annotation.id)
        query = [
            {
                "FindEntity": {
                    "with_class": "LS_annotation",
                    "constraints": predicate("LS_id", "==", ann_id),
                    "_ref": 1,
                }
            },
            {
                "FindBoundingBox": {
                    "is_connected_to": {"ref": 1, "connection_class": "LS_annotation_region"},
                    "_ref": 2,
                }
            },
            {"DeleteBoundingBox": {"ref": 2}},
            {"DeleteEntity": {"ref": 1}},
        ]

        with self.pool().get_connection() as db:
            res, _ = db.query(query)
        status = self._response_status(res)
        if status not in (0, 2):
            raise ValueError(f"Error deleting annotation data from ApertureDB : {db.get_last_response_str()}")


def async_aperturedb_annotation_operation(annotation, operation):
    project = annotation.project
    if hasattr(project, "adb_label_studio_aperturedbexportstorages"):
        for storage in project.adb_label_studio_aperturedbexportstorages.all():
            logger.info(f"{operation} {annotation} in ApertureDB storage {storage}")
            getattr(storage, operation)(annotation)


def enqueue_aperturedb_annotation_operation(annotation, operation):
    storages = getattr(annotation.project, "adb_label_studio_aperturedbexportstorages", None)
    if storages and storages.exists():  # avoid excess jobs in rq
        start_job_async_or_sync(async_aperturedb_annotation_operation, annotation, operation)


@receiver(post_save, sender=Annotation)
def export_annotation_to_aperturedb_storages(sender, instance, **kwargs):
    enqueue_aperturedb_annotation_operation(instance, "save_annotation")


@receiver(pre_delete, sender=Annotation)
def delete_annotation_from_aperturedb_storages(sender, instance, **kwargs):
    enqueue_aperturedb_annotation_operation(instance, "delete_annotation")


class ApertureDBImportStorageLink(ImportStorageLink):
    class Meta:
        db_table = "io_storages_aperturedbimportstoragelink"

    storage = models.ForeignKey(ApertureDBImportStorage, on_delete=models.CASCADE, related_name="links")


class ApertureDBExportStorageLink(ExportStorageLink):
    class Meta:
        db_table = "io_storages_aperturedbexportstoragelink"

    storage = models.ForeignKey(ApertureDBExportStorage, on_delete=models.CASCADE, related_name="links")
