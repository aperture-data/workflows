from aperturedb.CommonLibrary import create_connector, execute_query
from aperturedb.Constraints import predicate

db = create_connector()
query = [{"FindBlob": {"constraints": predicate(
    "_mime_type", "==", "application/pdf"), "results": {"all_properties": True}}}]
_, results, _ = execute_query(db, query, raise_on_error=True)
if results[0]["FindBlob"]["returned"] == 0:
    raise SystemExit("No PDFs")
print("PDFs:")
for entity in results[0]["FindBlob"]["entities"]:
    print(entity)
