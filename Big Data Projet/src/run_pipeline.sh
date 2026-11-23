#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

bash src/01_ingestion.sh
python3 src/02_transformation.py
python3 src/03_verification.py
