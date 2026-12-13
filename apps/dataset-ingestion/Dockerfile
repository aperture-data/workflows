# Pull base image.
ARG VERSION=latest
FROM aperturedata/workflows-base:${VERSION}

ENV APP_NAME=workflows-dataset-ingestion

RUN apt update && apt-get -y install git bzip2


#Install CPU version of torch
RUN pip install torch torchvision --index-url https://download.pytorch.org/whl/cpu
RUN pip install facenet-pytorch --no-deps
RUN pip install pycocotools
RUN pip install git+https://github.com/openai/CLIP.git@d05afc436d78f1c48dc0dbf8e5980a9d471f35f6
COPY app/get_weights.py /app/get_weights.py
RUN python3 /app/get_weights.py

COPY app /app/
