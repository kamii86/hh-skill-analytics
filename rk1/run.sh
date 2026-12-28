#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

VENV="${RK1_VENV:-$HOME/.venvs/hh-rk1-spark4}"
if [[ -z "${JAVA_HOME:-}" ]]; then
  for jdk in /opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home /usr/local/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home; do
    if [[ -x "$jdk/bin/java" ]]; then
      export JAVA_HOME="$jdk"
      break
    fi
  done
fi
if [[ -z "${JAVA_HOME:-}" ]] && [[ "$(uname)" == Darwin ]]; then
  export JAVA_HOME="$(/usr/libexec/java_home -v 17)"
fi
if [[ -z "${JAVA_HOME:-}" ]]; then
  echo "Нужна Java 17. Укажите JAVA_HOME."
  exit 1
fi
"$JAVA_HOME/bin/java" -version

if [[ ! -x "$VENV/bin/python" ]]; then
  mkdir -p "$(dirname "$VENV")"
  uv venv --python 3.12 "$VENV"
fi
uv pip install --python "$VENV/bin/python" -r rk1/requirements.txt
"$VENV/bin/python" -m ipykernel install --prefix "$VENV" --name hh-rk1 --display-name "Python 3 (RK1 Spark 4)"
export PYSPARK_PYTHON="$VENV/bin/python"
export SPARK_LOCAL_IP=127.0.0.1

if [[ "${1:-}" == "--lab" ]]; then
  uv pip install --python "$VENV/bin/python" jupyterlab
  exec "$VENV/bin/python" -m jupyterlab rk1/rk1_spark_pairs.ipynb
fi

"$VENV/bin/python" -u rk1/execute.py
