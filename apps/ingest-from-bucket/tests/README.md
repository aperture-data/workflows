# Bucket ingestion tests

Run `./test.sh` from `apps/ingest-from-bucket`. CI runs the same script.
Compose starts ApertureDB, Lenz, Moto for S3 and fake-gcs-server for GCS.
The seed container creates a PNG, MP4, PDF and an unsupported text file in
each bucket. Two runs of the workflow ingest the files. The checker verifies
the object paths, PDF MIME type and links to the correct workflow run.

This suite uses local storage emulators. It requires no cloud credentials
and does not check AWS or Google Cloud permissions.

## Optional large cloud fixtures

The scripts under `tests/` prepare larger datasets for manual runs against
dedicated test buckets. The default image set has five directories of 1,500
images each for testing paginated listings. Video generation uses FFmpeg
and the generated images. PDF generation uses `lorem-text`, Vim and `ps2pdf`.

The upload scripts read credentials from the ignored files `tests/aws.keys`
or `tests/gs.key`. The first sets `AWS_ACCESS_KEY_ID` and
`AWS_SECRET_ACCESS_KEY`. The second sets `TOKEN_FILE` to the path of a
temporary service account JSON file. The GCS upload removes that file.

From a fixture directory such as `tests/images`, after generating the data,
run the command for your provider.

```bash
bash upload.sh -p s3 -b "$S3_TEST_BUCKET"
bash upload.sh -p gs -b "$GCS_TEST_BUCKET"
```
