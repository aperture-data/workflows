import os

from aperturedb.CommonLibrary import execute_query
from aperturedb.Connector import Connector
from aperturedb.Constraints import predicate

db = Connector(host=os.environ["DB_HOST"], port=int(os.environ["DB_PORT"]),
               user=os.environ["DB_USER"], password=os.environ["DB_PASS"],
               ca_cert=os.environ["CA_CERT"])


def find(query):
    status, response, _ = execute_query(db, query)
    assert status == 0, response
    return response[-1][next(iter(query[-1]))]["entities"]


runs = find([{"FindEntity": {"with_class": "WorkflowRun", "results": {"list": ["workflow_id"]}}}])
assert len(runs) == 2, runs
for command, ext in (("FindImage", "png"), ("FindVideo", "mp4"), ("FindBlob", "pdf")):
    fields = ["wf_object_path", "wf_workflow_id"]
    if ext == "pdf":
        fields.append("_mime_type")
    paths = []
    for run in runs:
        run_id = run["workflow_id"]
        rows = find([
            {"FindEntity": {"with_class": "WorkflowRun", "_ref": 1,
                            "constraints": predicate("workflow_id", "==", run_id)}},
            {command: {"is_connected_to": {"ref": 1, "connection_class": "WorkflowAdded"},
                       "results": {"list": fields}}},
        ])
        assert len(rows) == 1 and rows[0]["wf_workflow_id"] == run_id, rows
        if ext == "pdf":
            assert rows[0]["_mime_type"] == "application/pdf", rows
        paths.append(rows[0]["wf_object_path"])
    assert sorted(paths) == [f"test-{provider}/folder/sample.{ext}" for provider in ("gs", "s3")], paths
    print(f"Verified {command} for S3 and GCS")
