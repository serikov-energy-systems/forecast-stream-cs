#!/usr/bin/env bash
# End to end on a running broker: clean file, injected defects, replay. Usage: tools/e2e.sh <clean.jsonl> <suffix>
set -euo pipefail
cli="dotnet src/ForecastStream.Cli/bin/Release/net8.0/ForecastStream.Cli.dll"
mkdir -p data
python tools/inject.py "$1" data/defects.jsonl
for name in clean defects; do
  file=$1; [ $name = defects ] && file=data/defects.jsonl
  id=$name-$2
  rm -f data/$id.duckdb
  $cli produce $file --topic in-$id
  $cli consume --db data/$id.duckdb --topic in-$id --rejected rej-$id --group g-$id --export data/$id.csv
  python tools/rejected.py rej-$id data/$id.reasons.json
  python tools/reference.py $file data/$id.csv data/$id.reasons.json
done
echo "== same group again"
$cli consume --db data/defects-$2.duckdb --topic in-defects-$2 --rejected rej-defects-$2 --group g-defects-$2 | tee data/replay1.txt
echo "== from the beginning with a new group"
$cli consume --db data/defects-$2.duckdb --topic in-defects-$2 --rejected rej-defects-$2 --group g2-$2 | tee data/replay2.txt
grep -q "read=0 " data/replay1.txt
grep -q " accepted=0 rejected=0 " data/replay2.txt
