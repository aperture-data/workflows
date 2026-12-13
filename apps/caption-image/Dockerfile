# Pull base image.
ARG VERSION=latest
FROM aperturedata/workflows-base:${VERSION}

ENV APP_NAME=workflows-caption-image

COPY requirements.txt /
RUN pip install -U pip
RUN pip install --no-cache-dir -r /requirements.txt

COPY model.json /opt/model.json
RUN python /usr/local/bin/fetch_model.py /opt/model.json
COPY warmup_validate.py /warmup_validate.py
ENV HF_HUB_OFFLINE=1
RUN --network=none python /warmup_validate.py

COPY app /app/
