#!/usr/bin/env bash
# Download the OTTO competition data into data/raw.
# Needs a Kaggle API token in ~/.kaggle/access_token (or KAGGLE_API_TOKEN) and the
# competition rules accepted on kaggle.com. The archive is about 4 GB.
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p data/raw
.venv/bin/kaggle competitions download -c otto-recommender-system -p data/raw
cd data/raw && unzip -n -q otto-recommender-system.zip && ls -la
