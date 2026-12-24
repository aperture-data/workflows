# Server compatibility

These workflows use ApertureDB 1.0.0. Prebuilt workflow images include the
Python SDK and workflow runtime. To run ApertureDB locally, follow the
[Docker Compose guide](https://docs.aperturedata.io/administration/deployment/docker-compose).

Media ingestion uses explicit Images, Videos, Blobs, BoundingBoxes and Polygons
classes. Embedding search spaces are descriptor classes with native vector indexes;
model identity and fingerprints are stored in index metadata.

Extraction, OCR, captioning and face detection capture stable object IDs before
parallel processing, so completion updates cannot skip later batches. Text jobs
page fixed input selections with ordinary offset/limit queries.

# Workflows

ApertureDB Workflows make it easy to perform certain common tasks, like ingesting datasets and adding embeddings or bounding boxes.
The most convenient way to execute a workflow against an ApertureDB Cloud instance is via [the ApertureDB Cloud interface](https://cloud.aperturedata.io/).
See [the documentation](https://docs.aperturedata.io/workflows) for more information.

## About this repository

This repository contains the code used to implement various ApertureDB workflows and build them into Docker images.
This will allow you to do various things that you can't do via the UI:
* Execute workflows against non-Cloud ApertureDB instances.
* Access various advanced options.
* Find out details of what the code is doing in the database.
* Copy and adapt the underlying code.

## List of workflows

* [Dataset Ingestion](apps/dataset-ingestion/): Load various public datasets.
* [Embeddings Extraction](apps/embeddings-extraction/): Automatically generate embeddings for images.
* [Face Detection](apps/face-detection/): Find faces within images and generate bounding boxes. Optionally generate embeddings for the extracted faces.
* [Object Detection](apps/object-detection/): Detect objects within images and add labelled bounding boxes.
* [Jupyter Lab](apps/jupyterlab/): Run a Jupyter Notebook server that has access to your ApertureDB instance.
* [Crawl to RAG](apps/crawl-to-rag/): Retrieve data from a website and runs a chatbot which can use RAG to intelligently reference data from the website.
* [Crawl Website](apps/crawl-website/): Retrieve data from a website and store it in ApertureDB.
* [Ingest Croissant](apps/ingest-croissant/): Ingests data using a Crossiant file.
* [Ingest From Bucket](apps/ingest-from-bucket/): Ingests data from a GCP or S3 bucket.
* [Ingest From SQL](apps/ingest-from-sql/): Ingests data from a PostgreSQL server.
* [Label Studio](apps/ingest-croissant/): Hosts a Label Studio instance with automatic configuration for ApertureDB.
* [MCP Server](apps/ingest-croissant/): Hosts a MCP server which exposes ApertureDB as a resource for LLMs.
* [Aperture Nexus](apps/nexus/): Hosts shared long-term memory for AI agents, with an MCP endpoint and an admin portal for managing agents.
* [RAG](apps/ingest-croissant/): Host a Chatbot using pre-embedded text documents in ApertureDB.
* [SQL Server](apps/sql-server/): Host a SQL server which retreives information from ApertureDB.
* [Text Embeddings](apps/text-embedding/): Creates text embeddings from text segments.
* [Text Extraction](apps/text-extraction/): Creates text segments from raw documents.

## Docker

Updated permissions apply to subsequent operations
after a security change revokes a session and the client signs in again.

This is the general pattern for running a workflow.
Every workflow requires the host, user name, and password for your ApertureDB instance.
Workflows typically have additional parameters.

```
docker run \
           -e RUN_NAME=my_testing_run \
           -e DB_HOST=<HOSTNAME> \
           -e DB_USER=<USERNAME> \
           -e DB_PASS="<PASSWORD>" \
           aperturedata/workflows-<APP-DIR>
```

### Common parameters

Certain parameters are supported by all workflow images:
* **`RUN_NAME`**: A name for this run. May be used in internal logging or reporting.
* **`APERTUREDB_KEY`**: API key for access to an ApertureDB instance. This replaces all of the options below, which are still supported for back-wards compatibility.
* **`DB_HOST`**: Hostname of the ApertureDB instance
* **`DB_PORT`**: Port number for the ApertureDB instance. Defaults to `55555`.
* **`DB_USER`**: ApertureDB user name. Defaults to `admin`.
* **`DB_PASS`**: ApertureDB password.
* **`USE_SSL`**: Use SSL to protect the connection. Defaults to `true`. We recommend that you do not change this.
* **`USE_REST`**: Use the REST API instead of the TCP connection. Defaults to `false`. We recommend that you do not change this.

### Building Docker images

The workflows use protocol v3 and the Python SDK and workflow runtime from
SDK release 1.0.3. Building from source requires Docker Hub access to the private
`aperturedata/aperturedb-workflows` wheel. Run `docker login` before building.
ORAS reads the Docker credentials. GitHub Actions uses the repository's
`DOCKERHUB` secret in the version and base build jobs. Fork pull requests
without this secret cannot run the authenticated build.

The base build script pulls the SDK and workflows runtime wheels from the Docker
Hub artifacts `aperturedata/aperturedb-python:dev` and
`aperturedata/aperturedb-workflows:dev` using ORAS 1.3. The aperturedb-python
repository releases both under the SDK version. The runtime provides `wf-start`,
the status server and the shared modules that applications import from
`aperturedb_workflows`. CI resolves both tags and the CPU notebook
`aperturedata/aperturedb-notebook-cpu:dev`, which jupyterlab builds on, once per
run, and also runs when infra moves the SDK. Each app has its own input hash,
over the SDK and runtime wheels, the CPU notebook, the files outside `apps/`,
its own folder and the folders of the apps it builds `FROM`. A run builds,
tests and pushes only the apps whose published image lacks that hash.
Application tests use the same wheels stored in the base. The database runs
separately, so its version does not affect the image hash.

The root [`VERSION`](VERSION) file specifies the release version in `MAJOR.MINOR.PATCH` format (for example, `1.0.0`), with no prefix or leading zeros.
Update and commit this file for each release. A push to `main` publishes application images using that exact tag, for example `aperturedata/workflows-rag:1.0.11`. An SDK update from infra can rebuild affected images under the current release tag. Once the build and test jobs succeed, CI reports the version to infra.

Pull requests and manual CI runs build and test local images with temporary `pr-...` and `adhoc-...` tags. CI passes the shared base image to the app jobs through the private Docker Hub repository `aperturedata/workflows-base`, tagged `ci-<input hash>`, so a run with the same base inputs and version reuses it. To delete the `ci-` tags no run has pushed or pulled for a week, run `scripts/ci-base-image.sh sweep aperturedata/workflows-base 7` with a Docker Hub user token that can delete tags. To build the base locally, run `bash base/docker/build.sh`.

There is a `build.sh` script in the `/apps` directory that can be used to build any of the workflow images. Either invoke it with a workflow name as a parameter:
```
apps/build.sh rag
```
or invoke it from the workflow directory:
```
cd apps/rag
../build.sh
```

## Existing data and generated files

These applications target server 1.0. Updating code does not rename stored
application classes. Inspect `GetSchema` (`nodes` and `edges`) before reusing an
existing database: converted built-in categories have names such as `Image`,
`Video` and `Blob`, while these examples use explicit application classes. On a
dedicated application database, use the native `RenameClass` command to align
those categories with the configured names, or reingest through the updated
loaders. Shared databases need an application-specific export/reingestion plan.
Regenerate connection CSVs and cached identifiers against the native schema;
old `_Image@...`/`_Descriptor@...` headers do not identify native categories.
