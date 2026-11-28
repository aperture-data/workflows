from django.conf import settings
from io_storages.api import (
    ExportStorageDetailAPI,
    ExportStorageFormLayoutAPI,
    ExportStorageListAPI,
    ExportStorageSyncAPI,
    ExportStorageValidateAPI,
    ImportStorageDetailAPI,
    ImportStorageFormLayoutAPI,
    ImportStorageListAPI,
    ImportStorageSyncAPI,
    ImportStorageValidateAPI,
)
from io_storages.functions import get_storage_list as upstream_storages
from rest_framework.exceptions import PermissionDenied

from .models import ApertureDBExportStorage, ApertureDBImportStorage, can_access_project
from .serializers import ApertureDBExportStorageSerializer, ApertureDBImportStorageSerializer


class ProjectStorageList:
    def check_object_permissions(self, request, project):
        if not can_access_project(project, request.user):
            raise PermissionDenied()
        super().check_object_permissions(request, project)


class ImportList(ProjectStorageList, ImportStorageListAPI):
    queryset = ApertureDBImportStorage.objects.all()
    serializer_class = ApertureDBImportStorageSerializer


class ImportDetail(ImportStorageDetailAPI):
    queryset = ApertureDBImportStorage.objects.all()
    serializer_class = ApertureDBImportStorageSerializer


class ImportSync(ImportStorageSyncAPI):
    serializer_class = ApertureDBImportStorageSerializer


class ImportValidate(ImportStorageValidateAPI):
    serializer_class = ApertureDBImportStorageSerializer


class ExportList(ProjectStorageList, ExportStorageListAPI):
    queryset = ApertureDBExportStorage.objects.all()
    serializer_class = ApertureDBExportStorageSerializer


class ExportDetail(ExportStorageDetailAPI):
    queryset = ApertureDBExportStorage.objects.all()
    serializer_class = ApertureDBExportStorageSerializer


class ExportSync(ExportStorageSyncAPI):
    serializer_class = ApertureDBExportStorageSerializer


class ExportValidate(ExportStorageValidateAPI):
    serializer_class = ApertureDBExportStorageSerializer


class StorageForm:
    def post_process_form(self, form_layout):
        sections = form_layout[self.storage_type]
        if settings.APERTUREDB_KEY:
            sections[0]["fields"] = [f for f in sections[0]["fields"] if f["name"] == "title"]
            sections[0]["columnCount"] = 1
        if self.storage_type == "ImportStorage":
            defaults = {
                "limit": settings.APERTUREDB_DEFAULT_LIMIT,
                "predictions": settings.APERTUREDB_DEFAULT_LOAD_PREDICTIONS,
            }
            for field in sections[1]["fields"]:
                if field["name"] in defaults:
                    field["value"] = defaults[field["name"]]
        return form_layout


class ImportForm(StorageForm, ImportStorageFormLayoutAPI):
    pass


class ExportForm(StorageForm, ExportStorageFormLayoutAPI):
    pass


def get_storage_list():
    providers = [
        {"name": "aperturedb", "title": "ApertureDB", "import_list_api": ImportList, "export_list_api": ExportList},
        *upstream_storages(),
    ]
    if settings.CONFIGURED_STORAGE_BACKENDS:
        by_name = {p["name"]: p for p in providers}
        return [by_name[name] for name in settings.CONFIGURED_STORAGE_BACKENDS if name in by_name]
    return providers
