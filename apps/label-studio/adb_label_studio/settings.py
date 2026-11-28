"""Label Studio Community settings for the ApertureDB workflow."""
import sys
from pathlib import Path

import label_studio

# Upstream's CLI installs its Django app namespace on sys.path. WSGI and
# django-admin also load this module, independent of the CLI or working directory.
upstream_apps = str(Path(label_studio.__file__).parent)
if upstream_apps not in sys.path:
    sys.path.append(upstream_apps)

# Community settings initializes Sentry through Django while it is importing.
from core.settings.base import *  # noqa: F403
from core.settings.label_studio import *  # noqa: F403
from core.utils.params import get_bool_env, get_env

INSTALLED_APPS = [*INSTALLED_APPS, "adb_label_studio.apps.ApertureDBConfig"]
ROOT_URLCONF = "adb_label_studio.urls"
GET_STORAGE_LIST = "adb_label_studio.api.get_storage_list"
IO_STORAGES_IMPORT_LINK_NAMES = [
    *IO_STORAGES_IMPORT_LINK_NAMES,
    "adb_label_studio_aperturedbimportstoragelink",
]

APERTUREDB_KEY = get_env("APERTUREDB_KEY")
APERTUREDB_DEFAULT_LIMIT = int(get_env("APERTUREDB_DEFAULT_LIMIT", 1000))
APERTUREDB_PREDICTIONS_READONLY = get_bool_env("APERTUREDB_RO_PREDS", True)
APERTUREDB_DEFAULT_LOAD_PREDICTIONS = get_bool_env("APERTUREDB_DEFAULT_LOAD_PREDS", False)
APERTUREDB_UNTAGGED_IMAGES = get_bool_env("APERTUREDB_UNTAGGED_IMAGES", False)
# Upstream templates prepend HOSTNAME (including its subpath) to STATIC_URL.
# Keep its /static/ default so hosted pages address the mount exactly once.
CONFIGURED_STORAGE_BACKENDS = get_env("CONFIGURED_STORAGE_BACKENDS", "").replace(",", " ").split()
if CONFIGURED_STORAGE_BACKENDS and "localfiles" not in CONFIGURED_STORAGE_BACKENDS:
    ENABLE_LOCAL_FILES_STORAGE = False
