#!/usr/bin/env bash
# the whole thing: pip + npm install into a temp dir, C/C++/Python/Node tests, both backends, bench
set -euo pipefail
ROOT=$(cd "$(dirname "$0")" && pwd)
command -v timeout >/dev/null || timeout() { shift; "$@"; }   # macOS has no `timeout` ¯\_(ツ)_/¯
WORK=$(mktemp -d); trap 'rm -rf "$WORK"' EXIT
for backend in native portable; do
  [ "$(uname)" = Linux ] || { [ $backend = portable ] && continue; }
  echo "=============== backend: $backend ==============="
  if [ $backend = portable ]; then export SHMIPC_PORTABLE=1; DEF=-DSHMIPC_PORTABLE; else unset SHMIPC_PORTABLE; DEF=; fi
  D=$WORK/$backend; mkdir -p $D
  cp -r "$ROOT"/{include,src,shmipc,scripts,tests,bench,setup.py,pyproject.toml,MANIFEST.in,package.json,index.js,index.d.ts} $D/
  python3 -m venv --system-site-packages $D/venv
  $D/venv/bin/pip install -q $D 2>&1 | grep -v notice || true
  (mkdir -p $D/app && cd $D/app && echo "{}" > package.json && npm install --silent --no-audit --no-fund --install-links $D)
  c++ -std=c++17 -O2 -fPIC -shared $DEF $D/src/c_api.cpp -o $D/libshmipc.so
  cc -O2 -Wall $D/tests/c_producer.c $D/libshmipc.so -Wl,-rpath,$D -o $D/c_producer
  c++ -std=c++17 -O1 -g -pthread $DEF -fsanitize=address,undefined $D/tests/stress_threads.cpp -o $D/stress
  timeout 120 $D/stress
  (export PATH=$D/venv/bin:$PATH SHMIPC_C_TEST=$D/c_producer SHMIPC_JS=$D/app/node_modules/shmipc
   cd $D/app
   timeout 200 python $D/tests/test_py.py
   timeout 200 node --expose-gc $D/tests/test_node.js)
  c++ -std=c++17 -O3 $DEF $D/bench/bench.cpp -o $D/bench.bin && timeout 200 $D/bench.bin
done
echo ALL TESTS PASSED
