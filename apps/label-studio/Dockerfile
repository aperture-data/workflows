# syntax=docker/dockerfile:1
ARG VERSION=latest
FROM aperturedata/workflows-base:${VERSION}

COPY requirements.txt /tmp/label-studio-requirements.txt
RUN pip install --no-cache-dir -r /tmp/label-studio-requirements.txt /opt/aperturedb-sdk/*.whl && \
    mkdir -p /label-studio/data && \
    chown -R 1001:0 /app /label-studio

# Keep the fork's data path and UID so existing project volumes can be reused.
ENV APP_NAME=workflows-label-studio \
    HOME=/label-studio \
    LABEL_STUDIO_BASE_DATA_DIR=/label-studio/data \
    DJANGO_SETTINGS_MODULE=adb_label_studio.settings \
    PYTHONPATH=/app

# The upstream frontend forces its built-in provider wizard in the default
# opensource environment. Use this deployment's environment so it honors the
# form flag and discovers providers and fields from Django.
ENV LABEL_STUDIO_FRONTEND_SENTRY_ENVIRONMENT=aperturedb-workflows \
    fflag_feat_bros_193_new_cloud_storage_providers_short=false

COPY app/ /app/
COPY adb_label_studio/ /app/adb_label_studio/
USER 1001:0
WORKDIR /app
EXPOSE 8000
ENTRYPOINT ["wf-start"]
