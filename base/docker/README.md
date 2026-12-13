# Workflows base

`Dockerfile` builds `aperturedata/workflows-base`, the image the applications in
this repository build on. It adds the system tools to Ubuntu and installs the
SDK and `aperturedb-workflows` wheels, which the aperturedb-python repository
publishes as `aperturedata/aperturedb-python` and
`aperturedata/aperturedb-workflows`. The image runs `wf-start`.

Run `docker login` with pull access to the private
`aperturedata/aperturedb-workflows` wheel before building.

    bash build.sh

`build.sh` pulls both wheels with ORAS 1.3 and builds the image. `test.sh`
runs the checks in `test` against it.

## Model downloads

Captioning, Nexus and RAG keep the default model revision and file hashes in
each app's `model.json`. The image build downloads only those files, checks
Hub LFS SHA-256 digests and Git blob IDs, and loads the model without network
access. When changing a model, review the new snapshot and refresh its file
list and digests together. RAG can still use a user-selected model.
