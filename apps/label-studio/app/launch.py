"""Launch Label Studio with the workflow’s ApertureDB configuration."""
from dataclasses import replace
import logging
import sys
import os
from uuid import uuid4


from aperturedb.CommonLibrary import create_connector
from aperturedb_workflows.wf_argparse import ArgumentParser, validate_string
from aperturedb_workflows.status_tools import StatusUpdater, WorkflowStatus
from enum import Enum as PyEnum

from spec import WorkflowSpec


import subprocess
import re


logger = logging.getLogger(__name__)

class LabelStudioPhase(PyEnum):
    INITIALIZING = "initializing"
    PROCESSING = "processing"
    SETUP = "setup"
    SERVING = "serving"
    FINISHED = "finished"


def main(args):
    updater = StatusUpdater()
    processing = args.delete or args.delete_all or args.delete_all_ls_data
    if processing:
        updater.post_update(completed=50, phase="initializing",
                phases=["initializing","processing"],
                status=WorkflowStatus.RUNNING)
    else:
        updater.post_update(completed=50, phase="initializing",
                phases=["initializing","setup","serving"],
                status=WorkflowStatus.RUNNING)

    db = create_connector()

    def set_state(phase,completeness=None,wf_status=None):
        opts = {"phase": phase.value}
        if completeness is not None:
            opts["completed"] = completeness
        if wf_status is not None:
            opts["status"] = wf_status
        updater.post_update(**opts)

    if args.delete:
        set_state(LabelStudioPhase.PROCESSING,completeness=0)
        WorkflowSpec.delete_spec(db, "label-studio", args.spec_id )
        set_state(LabelStudioPhase.PROCESSING,completeness=100,wf_status=WorkflowStatus.STOPPING)
        sys.exit(0)
    elif args.delete_all:
        set_state(LabelStudioPhase.PROCESSING,completeness=0)
        WorkflowSpec.delete_all_data( db, "label-studio")
        set_state(LabelStudioPhase.FINISHED,completeness=100,wf_status=WorkflowStatus.STOPPING)
        sys.exit(0)
    elif args.delete_all_ls_data:
        # note we don't verify host/database - a host could not be available,
        # but data could have been loaded from it.
        set_state(LabelStudioPhase.PROCESSING,completeness=0)
        WorkflowSpec.delete_all_creator(db, "label-studio")
        set_state(LabelStudioPhase.FINISHED,completeness=100,wf_status=WorkflowStatus.STOPPING)
        sys.exit(0)



    set_state(LabelStudioPhase.SETUP,completeness=0)
    def add_common_vars( env ):

        env["LABEL_STUDIO_CONFIGURED_STORAGE_BACKENDS"]="aperturedb,gcs,s3"
        env["LABEL_STUDIO_DEBUG"]="FALSE"
        # SDK password connections can have an empty token. The serialized key
        # uses a null token to select username/password authentication.
        env["LABEL_STUDIO_APERTUREDB_KEY"] = os.environ.get("APERTUREDB_KEY") or replace(
            db.config, token=db.config.token or None
        ).deflate()
        env["LABEL_STUDIO_APERTUREDB_UNTAGGED_IMAGES"]= "TRUE" if args.label_studio_handle_untagged else "FALSE"
        env["LABEL_STUDIO_LOG_CONFIG_YAML"]="/app/workflows_logging.yaml"
        full_path = None
        if "DB_HOST_PUBLIC" in os.environ:
            from aperturedb_workflows.wf_argparse import validate
            db_host_public = validate("hostname", envar="DB_HOST_PUBLIC")
            # generate path for cloud
            full_path = "https://{}/labelstudio".format(db_host_public)
            logger.info(f"Set url from DB_HOST_PUBLIC: {full_path}")
        if args.label_studio_url_path is not None:
            if full_path is not None:
                logger.warning("Overriding full path with explicit workflow option")
            full_path = args.label_studio_url_path
            logger.info(f"Set url from workflow argument: {full_path}")

        if full_path:
            m = re.match("(https?)://([^/]*)(.*)",full_path)
            if m is None:
                raise Exception(f"Bad format for url path: {full_path}")

            proto,host,subpath = m.groups()
            # if host is farm\d+.*.*.aperturedata it's a long cloud name
            # we want to make it farm\d+.cloud.aperturedata
            if re.match(".*(farm\d+)\.[^.]*\.[^.]*\.aperturedata",host ):
                oldhost = host
                host = re.sub("(farm\d+)\.[^.]*\.[^.]*","\\1.cloud",host)
                logger.debug(f"Changed {oldhost} to {host}")
                full_path = "{}://{}{}".format(proto,host,subpath)
            logger.debug(f"Subpath = {subpath}")

            # strip trailing /
            if subpath[-1:] == '/':
                logger.debug("Subpath had trailing slash, stripped.")
                subpath = subpath[:-1]

            logger.debug(f"Path is {full_path} and {subpath}")

            env["LABEL_STUDIO_HOST"] = full_path
            env["LABEL_STUDIO_URL_BASE"] = "{}".format( subpath )
        if args.label_studio_default_storage_limit is not None:
            env["LABEL_STUDIO_APERTUREDB_DEFAULT_LIMIT"] = str(args.label_studio_default_storage_limit)
        env["LABEL_STUDIO_APERTUREDB_RO_PREDS"] = str(args.label_studio_storage_annotations_ro)
        env["LABEL_STUDIO_APERTUREDB_DEFAULT_LOAD_PREDS"] = str(args.label_studio_default_import_annotations)


    logger.info("Preparing for Label Studio configuration.")
    # do config for LS
    cfg_env = os.environ.copy()
    add_common_vars(cfg_env)
    cfg_env["LABEL_STUDIO_USERNAME"]=args.label_studio_user
    cfg_env["LABEL_STUDIO_PASSWORD"]=args.label_studio_password
    if args.label_studio_token:
        cfg_env["LABEL_STUDIO_USER_TOKEN"] = args.label_studio_token
        cfg_env["LABEL_STUDIO_ENABLE_LEGACY_API_TOKEN"] = "true"
    if args.label_studio_default_project_name != '':
        cfg_env["LABEL_STUDIO_CREATE_PROJ_TITLE"] = args.label_studio_default_project_name
    if args.label_studio_default_storage_name != '':
        cfg_env["LABEL_STUDIO_STORAGE_TITLE"] = args.label_studio_default_storage_name
    spec = WorkflowSpec( db, "label-studio", args.spec_id, clean=args.clean )
    set_state(LabelStudioPhase.SETUP,completeness=25)

    ret = subprocess.run(["bash", "/app/label_studio_init.sh"], env=cfg_env)
    set_state(LabelStudioPhase.SETUP,completeness=70)

    if ret.returncode != 0:
        logger.error("Label Studio configuration failed.")
        set_state(LabelStudioPhase.SETUP,wf_status=WorkflowStatus.FAILED)
        sys.exit(2)
    else:
        logger.info("Label Studio configuration succeeded.")


        run_id = str(uuid4())
        spec.add_run(run_id)
        spec.update_run(run_id, {
            "wf_linked_types" : ["LS_annotation", "_BoundingBox"],
            "wf_creator": "label-studio"
            })
        ls_env = os.environ.copy()
        add_common_vars(ls_env)
        if args.label_studio_token:
            ls_env["WF_LABEL_STUDIO_TOKEN"] = args.label_studio_token
            ls_env["LABEL_STUDIO_USERNAME"] = args.label_studio_user
        ls_env["WORKFLOW_NAME"]="label-studio"
        ls_env["WORKFLOW_SPEC_ID"]=args.spec_id
        ls_env["WORKFLOW_RUN_ID"] = run_id

        logger.info("Preparing to start Label Studio.")
        set_state(LabelStudioPhase.SERVING,completeness=70)
        server = subprocess.run(["uwsgi", "--ini", "/app/uwsgi.ini"], env=ls_env)
        if server.returncode:
            set_state(LabelStudioPhase.SERVING, wf_status=WorkflowStatus.FAILED)
            sys.exit(1)
        logger.info("Label Studio finished")



        spec.finish_run(run_id)
    set_state(LabelStudioPhase.FINISHED, completeness=100, wf_status=WorkflowStatus.STOPPING)
    spec.finish_spec()

def add_credential_argument(parser, name, help_text, *, required=False):
    # The workflow parser logs environment defaults during string validation.
    # Read these defaults directly and redact the final argument summary.
    dest = name.replace("-", "_")
    legacy_env = dest.upper()
    workflow_env = f"WF_{legacy_env}"
    default = os.environ.get(workflow_env, os.environ.get(legacy_env)) or None
    parser.envars_used.add(workflow_env)
    parser.hidden_args.add(dest)
    parser.parser.add_argument(
        f"--{name}", type=validate_string, default=default,
        required=required and default is None, help=help_text,
    )


def get_args():
    obj = ArgumentParser(support_legacy_envars=True)

    # configuration options
    obj.add_argument("--label-studio-default-project-name",type=str,default="ApertureDB Labeling",
            help="Name of a project to be created automatically (set to '' to disable")
    obj.add_argument("--label-studio-default-storage-name",type=str,default="ApertureDB",
            help="Name of the aperturedb storage to be created automatically (set to '' to disable")
    obj.add_argument("--label-studio-default-storage-limit",type=int,default=500,
            help="Value to be set as the default of images to be ingested on a sync in LS.")
    obj.add_argument("--label-studio-default-import-annotations",type=bool,default=True,
            help="Whether to by default import Bboxes as annotations")
    obj.add_argument("--label-studio-storage-annotations-ro",type=bool,default=False,
            help="If bbox annotations imported in LS are readonly ( default False )")
    # hosting options
    obj.add_argument("--label-studio-url-path",type=str,default=None,
            help="Path to host label studio on other than /. Supply full external path: eg. http://localhost:8888/labelstudio ")
    # login options
    add_credential_argument(obj, "label-studio-token", "User token for label studio")
    obj.add_argument("--label-studio-user",type=str,default=None,required=True, help="User for label studio")
    add_credential_argument(obj, "label-studio-password", "User password for label studio", required=True)
    obj.add_argument("--label-studio-handle-untagged",type=bool,default=False,
            help="Enables code to allow import of images without dimension properties")

    # workflow options
    obj.add_argument("--spec-id",type=str,default=None,
            help="Spec id for this workflow. Default is random uuid.")

    # cleaning options
    obj.add_argument("--clean",type=bool,default=False,
            help="Whether the workflow should clean previous data loaded from this workflow name")
    obj.add_argument("--delete",type=bool,default=False,
            help="Whether the workflow should clean data associated with provided spec_id, then stop.")
    obj.add_argument("--delete-all",type=bool,default=False,
            help="Whether the workflow should clean all data from this workflow, then stop.")
    obj.add_argument("--delete-all-ls-data",type=bool,default=False,
            help="Whether the workflow should clean all data created by label studio in the database")
    obj.add_argument('--log-level', type=str,
                 default='WARNING')


    params = obj.parse_args()
    logging.basicConfig(level=params.log_level.upper(), force=True)
    if not(params.delete or params.delete_all or params.delete_all_ls_data) and \
            (params.label_studio_user is None or params.label_studio_password is None):
        logger.error("configuration for label studio user and password are "\
                    "required for modes other than delete, delete-all and delete-all-ls-data.")
        raise ValueError("--label-studio-user and/or --label-studio-password missing")

    if params.label_studio_default_storage_name and not params.label_studio_default_project_name:
        raise ValueError("Default storage cannot be set when default project is unset.")

    params.spec_id_created = params.spec_id is None
    if params.spec_id_created:
        params.spec_id = str(uuid4())

    return params



if __name__ == '__main__':
    args = get_args()
    main(args)
