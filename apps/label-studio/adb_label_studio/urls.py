from core.urls import urlpatterns as label_studio_urls
from django.urls import path, re_path

from . import api, views

urlpatterns = [
    path("data/aperturedb/", views.image_data, name="aperturedb_data"),
    path("user/login/", views.workflow_login),
    re_path(r"^api/storages/aperturedb/?$", api.ImportList.as_view()),
    path("api/storages/aperturedb/<int:pk>", api.ImportDetail.as_view()),
    path("api/storages/aperturedb/<int:pk>/sync", api.ImportSync.as_view()),
    path("api/storages/aperturedb/validate", api.ImportValidate.as_view()),
    path("api/storages/aperturedb/form", api.ImportForm.as_view()),
    re_path(r"^api/storages/export/aperturedb/?$", api.ExportList.as_view()),
    path("api/storages/export/aperturedb/<int:pk>", api.ExportDetail.as_view()),
    path("api/storages/export/aperturedb/<int:pk>/sync", api.ExportSync.as_view()),
    path("api/storages/export/aperturedb/validate", api.ExportValidate.as_view()),
    path("api/storages/export/aperturedb/form", api.ExportForm.as_view()),
    *label_studio_urls,
]
