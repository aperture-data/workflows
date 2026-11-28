from django.conf import settings
from io_storages.serializers import ExportStorageSerializer, ImportStorageSerializer
from rest_framework import serializers
from rest_framework.exceptions import PermissionDenied

from .models import ApertureDBExportStorage, ApertureDBImportStorage, can_access_project


class ApertureDBStorageFields(serializers.ModelSerializer):
    type = serializers.ReadOnlyField(default="aperturedb")

    class Meta:
        # The encoded connection is supplied by the workflow or existing
        # database rows only. New API connections use validated host fields.
        exclude = ("aperturedb_key",)
        extra_kwargs = {
            "password": {"write_only": True},
            "token": {"write_only": True},
        }

    def validate(self, attrs):
        attrs = super().validate(attrs)
        project = attrs.get("project")
        request = self.context.get("request")
        if project and request and not can_access_project(project, request.user):
            raise PermissionDenied()
        if settings.APERTUREDB_KEY:
            # Hosted storage uses the instance connection. The database only
            # needs the storage configuration and never a copy of its secrets.
            for name in ("hostname", "port", "username", "password", "token", "aperturedb_key"):
                attrs.pop(name, None)
        return attrs


class ApertureDBImportStorageSerializer(ApertureDBStorageFields, ImportStorageSerializer):
    class Meta(ApertureDBStorageFields.Meta):
        model = ApertureDBImportStorage


class ApertureDBExportStorageSerializer(ApertureDBStorageFields, ExportStorageSerializer):
    class Meta(ApertureDBStorageFields.Meta):
        model = ApertureDBExportStorage
