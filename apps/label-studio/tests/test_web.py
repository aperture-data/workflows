import os
from io import StringIO
from unittest.mock import patch

from django.core.management import call_command
from django.test import TestCase, override_settings
from jwt_auth.models import JWTSettings
from organizations.models import Organization
from projects.models import Project
from rest_framework.authtoken.models import Token
from users.models import User

from adb_label_studio.models import ApertureDBImportStorage


class AdapterWebTests(TestCase):
    def setUp(self):
        self.user = User.objects.create_user(email="annotator@example.test")
        self.org = Organization.create_organization(created_by=self.user, legacy_api_tokens_enabled=True)
        self.user.active_organization = self.org
        self.user.save(update_fields=["active_organization"])
        self.project = Project.objects.create(title="Workflow", created_by=self.user, organization=self.org)

    def sign_in(self):
        credential, _ = Token.objects.get_or_create(user=self.user)
        with patch.dict(os.environ, {"LABEL_STUDIO_USERNAME": self.user.email, "LABEL_STUDIO_USER_TOKEN": credential.key}):
            login = self.client.get("/user/login/", {"token": credential.key})
        self.assertEqual(login.status_code, 302)

    @override_settings(HOSTNAME="https://farm.example.test/labelstudio", FORCE_SCRIPT_NAME="/labelstudio")
    def test_hosted_project_page_uses_one_static_prefix(self):
        self.sign_in()
        response = self.client.get("/projects/")
        self.assertContains(response, "https://farm.example.test/labelstudio/static/js/jquery.min")
        self.assertNotContains(response, "/labelstudio/labelstudio/")
        self.assertContains(response, 'sentry_environment: "aperturedb-workflows"')
        self.assertRegex(response.content.decode(), r'"fflag_feat_bros_193_new_cloud_storage_providers_short"\s*:\s*false')

    @override_settings(APERTUREDB_KEY="test-hosted-connection")
    def test_native_storage_discovery_and_forms(self):
        self.sign_in()
        for prefix in ("", "export/"):
            with self.subTest(direction=prefix):
                types = self.client.get(f"/api/storages/{prefix}types")
                self.assertEqual(types.status_code, 200)
                self.assertIn({"name": "aperturedb", "title": "ApertureDB"}, types.json())
                form = self.client.get(f"/api/storages/{prefix}aperturedb/form")
                self.assertEqual(form.status_code, 200)
                self.assertEqual([f["name"] for f in form.json()[0]["fields"]], ["title"])

    def test_provision_is_idempotent_and_preserves_existing_configuration(self):
        with patch.dict(os.environ, {"LABEL_STUDIO_USERNAME": self.user.email}):
            call_command("adb_workflow_setup", project_title="Workflow", storage_title="ApertureDB")
            storage = ApertureDBImportStorage.objects.get(project=self.project, title="ApertureDB")
            storage.limit = 47
            storage.save()
            call_command("adb_workflow_setup", project_title="Workflow", storage_title="ApertureDB")
        self.assertEqual(list(ApertureDBImportStorage.objects.values_list("id", "limit")), [(storage.pk, 47)])

    def test_setup_enrolls_legacy_project_only_when_its_token_policy_is_missing(self):
        credential, _ = Token.objects.get_or_create(user=self.user)
        policies = JWTSettings.objects.filter(organization=self.org)
        policies.delete()
        with patch.dict(os.environ, {"LABEL_STUDIO_USERNAME": self.user.email, "LABEL_STUDIO_USER_TOKEN": credential.key}):
            call_command("adb_workflow_setup")
            self.assertTrue(policies.get().legacy_api_tokens_enabled)
            policies.update(legacy_api_tokens_enabled=False)
            call_command("adb_workflow_setup")
            self.assertFalse(policies.get().legacy_api_tokens_enabled)

    def test_ambiguous_project_title_skips_default_storage(self):
        Project.objects.create(title=self.project.title, created_by=self.user, organization=self.org)
        warnings = StringIO()
        with patch.dict(os.environ, {"LABEL_STUDIO_USERNAME": self.user.email}):
            call_command("adb_workflow_setup", project_title=self.project.title, storage_title="ApertureDB", stderr=warnings)
        self.assertIn("WF_LABEL_STUDIO_DEFAULT_PROJECT_NAME", warnings.getvalue())
        self.assertFalse(ApertureDBImportStorage.objects.exists())

    def test_mismatched_hosted_token_preserves_credentials_and_project_setup(self):
        existing, _ = Token.objects.get_or_create(user=self.user)
        other = User.objects.create_user(email="other@example.test")
        other.active_organization = self.org
        other.save(update_fields=["active_organization"])
        self.org.add_user(other)
        other_token, _ = Token.objects.get_or_create(user=other)
        warnings = StringIO()
        with patch.dict(os.environ, {"LABEL_STUDIO_USERNAME": self.user.email, "LABEL_STUDIO_USER_TOKEN": other_token.key}):
            call_command("adb_workflow_setup", project_title="Workflow", storage_title="ApertureDB", stderr=warnings)
            self.assertEqual(self.client.get("/user/login/", {"token": other_token.key}).status_code, 403)
            self.assertEqual(self.client.get("/user/login/", {"token": existing.key}).status_code, 403)
        self.assertIn("token login is unavailable", warnings.getvalue())
        self.assertNotIn(other_token.key, warnings.getvalue())
        self.assertTrue(Token.objects.filter(user=self.user, key=existing.key).exists())
        self.assertTrue(ApertureDBImportStorage.objects.filter(project=self.project, title="ApertureDB").exists())

    def test_hosted_login_only_accepts_the_active_configured_token(self):
        credential, _ = Token.objects.get_or_create(user=self.user)
        with patch.dict(os.environ, {"LABEL_STUDIO_USERNAME": self.user.email, "LABEL_STUDIO_USER_TOKEN": credential.key}):
            self.assertEqual(self.client.get("/user/login/", {"token": "invalid"}).status_code, 403)
            response = self.client.get("/user/login/", {"token": credential.key, "next": "https://example.invalid"})
            self.assertEqual(response.status_code, 302)
            self.assertNotIn("example.invalid", response["Location"])
            self.assertEqual(self.client.session["_auth_user_id"], str(self.user.pk))
            self.client.logout()
            self.org.jwt.legacy_api_tokens_enabled = False
            self.org.jwt.save()
            self.assertEqual(self.client.get("/user/login/", {"token": credential.key}).status_code, 403)
