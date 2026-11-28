import io
import os
from hmac import compare_digest

from core.utils.params import get_env
from django.db.models import Q
from django.http import Http404, HttpResponse, HttpResponseForbidden
from django.shortcuts import redirect
from django.urls import reverse
from django.utils.http import url_has_allowed_host_and_scheme
from django.views.decorators.cache import never_cache
from django.views.decorators.http import require_safe
from PIL import Image, UnidentifiedImageError
from rest_framework.authtoken.models import Token
from users.functions import login
from users.views import user_login

from .models import ApertureDBImportStorage


@require_safe
def image_data(request):
    """Serve the URL stored on tasks created by previous workflow images."""
    if not request.user.is_authenticated:
        return HttpResponseForbidden()
    title, key = request.GET.get("title"), request.GET.get("key")
    org = request.user.active_organization
    if not title or not key or org is None:
        raise Http404

    title_filter = Q(title=title)
    if title == "none":
        title_filter |= Q(title__isnull=True) | Q(title="")
    storages = ApertureDBImportStorage.objects.select_related("project__organization").filter(
        title_filter, project__organization=org, links__key=key
    ).distinct()
    for storage in storages:
        if storage.has_permission(request.user):
            blob = storage.get_blob(key)
            if blob:
                try:
                    with Image.open(io.BytesIO(blob)) as image:
                        content_type = Image.MIME.get(image.format, "application/octet-stream")
                except UnidentifiedImageError:
                    raise Http404
                return HttpResponse(blob, content_type=content_type)
    raise Http404


@never_cache
def workflow_login(request):
    """Exchange the configured workflow token for a browser session."""
    token = request.GET.get("token")
    if request.method != "GET" or not token:
        return user_login(request)
    configured = os.environ.get("LABEL_STUDIO_USER_TOKEN") or os.environ.get("WF_LABEL_STUDIO_TOKEN")
    username = get_env("USERNAME")
    if not username or not configured or not compare_digest(token.encode(), configured.encode()):
        return HttpResponseForbidden()
    credential = Token.objects.select_related("user__active_organization").filter(
        key=token, user__email=username, user__is_active=True
    ).first()
    if credential is None:
        return HttpResponseForbidden()
    user = credential.user
    org = user.active_organization
    if org is None or not org.has_permission(user) or not org.jwt.legacy_api_tokens_enabled:
        return HttpResponseForbidden()
    if request.user.is_authenticated and request.user.pk != user.pk:
        return HttpResponseForbidden()

    login(request, user, backend="django.contrib.auth.backends.ModelBackend")
    destination = request.GET.get("next")
    if not destination or not url_has_allowed_host_and_scheme(
        destination, allowed_hosts={request.get_host()}, require_https=request.is_secure()
    ):
        destination = reverse("projects:project-index")
    response = redirect(destination)
    response["Referrer-Policy"] = "no-referrer"
    return response
