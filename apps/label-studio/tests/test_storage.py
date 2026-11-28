from contextlib import nullcontext
from unittest.mock import Mock, patch

from django.test import SimpleTestCase, override_settings
from adb_label_studio import extensions
from adb_label_studio.models import ApertureDBImportStorage


class LabelStudioStorageTest(SimpleTestCase):
    def test_annotation_extension_links_the_workflow_run_to_the_bounding_box(self):
        context = extensions.extension_iface(ref=1, object_ref=2, object_id="1.2.3", run_ref=1)
        [command] = extensions.append_to_save_bbox(context)
        connection = command["AddConnection"]

        self.assertEqual((connection["src"], connection["dst"]), (1, 2))
        self.assertEqual(
            connection["if_not_found"],
            ["$wf_sha1_hash", "==", connection["properties"]["wf_sha1_hash"]],
        )

    @override_settings(APERTUREDB_UNTAGGED_IMAGES=True)
    def test_saved_filter_generates_athena_expression(self):
        storage = ApertureDBImportStorage(limit=1, constraints='{"batch": ["==", "review"]}')
        db = Mock()
        db.query.return_value = ([{"FindImage": {"status": 0, "returned": 0}}], [])

        with patch.object(storage, "pool") as pool:
            pool.return_value.get_connection.return_value = nullcontext(db)
            self.assertEqual(list(storage.iter_keys()), [])

        commands = db.query.call_args.args[0]
        self.assertEqual(commands[0]["FindImage"]["constraints"], ["$batch", "==", "review"])
