from core.utils.params import get_env
from django.core.management.base import BaseCommand, CommandError
from django.db import transaction
from jwt_auth.models import JWTSettings
from projects.models import Project
from rest_framework.authtoken.models import Token
from users.models import User

from adb_label_studio.models import ApertureDBImportStorage


class Command(BaseCommand):
    help = "Configure the hosted user and optional default ApertureDB import storage."

    def add_arguments(self, parser):
        parser.add_argument("--project-title")
        parser.add_argument("--storage-title")

    @transaction.atomic
    def handle(self, *, project_title, storage_title, **options):
        if bool(project_title) != bool(storage_title):
            raise CommandError("Specify both the project title and storage title.")
        token = get_env("USER_TOKEN")
        if not token and not storage_title:
            return
        user = User.objects.filter(email=get_env("USERNAME"), is_active=True).first()
        if user is None or not user.active_organization or not user.active_organization.has_permission(user):
            raise CommandError("The workflow user must belong to an active Label Studio organization.")
        if token:
            # Upgraded projects have existing legacy tokens, but predate
            # upstream's per-organization token policy. Preserve an explicit
            # disablement and only initialize a missing policy for a matching
            # configured user/token.
            if Token.objects.filter(key=token, user=user).exists():
                JWTSettings.objects.get_or_create(
                    organization=user.active_organization, defaults={"legacy_api_tokens_enabled": True}
                )
            else:
                self.stderr.write(self.style.WARNING(
                    "Workflow token login is unavailable for the configured user. Password login is still available."
                ))
        if not storage_title:
            return
        try:
            project = Project.objects.select_for_update().get(title=project_title, organization=user.active_organization)
        except Project.DoesNotExist:
            raise CommandError("The workflow project has not been initialized.")
        except Project.MultipleObjectsReturned:
            self.stderr.write(self.style.WARNING(
                "Default storage setup skipped: multiple projects have the configured title. "
                "Set WF_LABEL_STUDIO_DEFAULT_PROJECT_NAME to a unique project title."
            ))
            return
        # Older workflow versions could create duplicates on restart. Keep
        # their original identities and links, and create only a missing row.
        if not ApertureDBImportStorage.objects.filter(project=project, title=storage_title).exists():
            ApertureDBImportStorage.objects.create(project=project, title=storage_title)
