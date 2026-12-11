#! /bin/bash
# Usage: start_app.sh [app.py relative to visualize/streamlit] [port]
# Default: the loans example on port 8501.

APP_DIR=/config/workspace/visualize/streamlit
APP=${1:-loans-example/loans.py}
PORT=${2:-8501}

uvx --with "snowflake-connector-python,snowflake-snowpark-python" streamlit run "$APP_DIR/$APP" --server.port "$PORT"
