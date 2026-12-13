from io import BytesIO
from pathlib import Path
from tempfile import TemporaryDirectory

import boto3
import cv2
import numpy as np
from google.cloud import storage
from PIL import Image


def fixtures():
    image = Image.new("RGB", (64, 64), "orange")
    for fmt in ("PNG", "PDF"):
        content = BytesIO()
        image.save(content, format=fmt)
        yield f"folder/sample.{fmt.lower()}", content.getvalue()

    with TemporaryDirectory() as directory:
        path = Path(directory) / "sample.mp4"
        video = cv2.VideoWriter(str(path), cv2.VideoWriter_fourcc(*"mp4v"), 5, image.size)
        assert video.isOpened()
        for _ in range(5):
            video.write(np.asarray(image))
        video.release()
        yield "folder/sample.mp4", path.read_bytes()
    yield "ignored.txt", b"unsupported file"


s3 = boto3.client("s3")
s3.create_bucket(Bucket="test-s3")
gcs = storage.Client().create_bucket("test-gs")
for name, data in fixtures():
    s3.put_object(Bucket="test-s3", Key=name, Body=data)
    gcs.blob(name).upload_from_string(data)
