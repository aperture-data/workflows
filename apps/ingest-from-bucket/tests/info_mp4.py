from aperturedb.CommonLibrary import create_connector, execute_query
from aperturedb.Constraints import predicate

db = create_connector()
query = [{"FindVideo": {"constraints": predicate(
    "adb_mime_type", "==", "video/mp4"), "results": {"all_properties": True}}}]
_, results, _ = execute_query(db, query, raise_on_error=True)
if results[0]["FindVideo"]["returned"] == 0:
    raise SystemExit("No Videos")
print("Videos:")
for entity in results[0]["FindVideo"]["entities"]:
    print(entity)
