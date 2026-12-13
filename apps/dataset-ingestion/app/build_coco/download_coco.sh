#!/bin/bash
set -euo pipefail
corpus=${1:?Expected val or train}
python3 /app/fetch_dataset.py "$corpus"
cd "/app/input/$corpus"
unzip -oq "stuff_${corpus}2017_pixelmaps.zip"
unzip -oq "${corpus}2017.zip"
tar xf "${corpus}_clip_embeddings.tgz"
