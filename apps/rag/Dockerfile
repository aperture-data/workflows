# Pull base image with Python and ApertureDB tools
ARG VERSION=latest
FROM aperturedata/workflows-base:${VERSION}

ENV APP_NAME=workflows-rag

# Install dependencies; git is required for CLIP
RUN apt-get update && apt-get install -y git && rm -rf /var/lib/apt/lists/*

# Install dependencies for embeddings
# Install CPU torch first so the embeddings extra does not pull the CUDA build.
RUN pip install --no-cache-dir --index-url https://download.pytorch.org/whl/cpu torch==2.14.1 torchvision==0.29.2
RUN pip install --no-cache-dir "aperturedb-workflows[embeddings]"

# Application requirements moved here so that CPU index is used.
COPY requirements.txt /
RUN pip install --no-cache-dir -r /requirements.txt


# We prefer to cache models in the docker image rather than load them
# at run time.
COPY model.json /opt/model.json
RUN python /usr/local/bin/fetch_model.py /opt/model.json
COPY app/llm.py /app/llm.py
RUN --network=none HF_HUB_OFFLINE=1 python3 /app/llm.py
EXPOSE 8000

# Copy the rest of the application code
COPY app /app/


