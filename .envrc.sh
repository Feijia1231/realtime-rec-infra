# source this before working: `source .envrc.sh`
export JAVA_HOME=/opt/homebrew/opt/openjdk@17
export PATH="/opt/homebrew/bin:$JAVA_HOME/bin:$PWD/.venv/bin:$PATH"
export PYSPARK_PYTHON="$PWD/.venv/bin/python"
