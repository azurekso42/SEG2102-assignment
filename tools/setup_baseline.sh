#!/usr/bin/env bash
# Clone the base paper's code at the commit we reproduce, point it at the local InfluxDB and build the two jars
# used by experiments/run_all.sh:
#   bin/baseline-4d88ace-m4fix.jar  upstream + M4 fix only (E1 reproduction)
#   bin/extension.jar               upstream + M4 fix + L2 hooks + extension sources (E2-E6, security checks)
# The upstream repository has no license, so its code is cloned here and never committed.
set -euo pipefail
cd "$(dirname "$0")/.."
[ -d baseline ] || git clone https://github.com/athenarc/MinMaxCache baseline
git -C baseline checkout -- . && git -C baseline checkout 4d88ace   # last commit with the M4 and raw runners
set -a; source local.env; set +a
write_cfg() {  # the upstream config points at the authors' server; replace it with the local instance
  printf 'url=%s\norg=%s\nbucket=%s\ntoken=%s\n' "$INFLUX_URL" "$INFLUX_ORG" "$INFLUX_BUCKET" "$INFLUX_TOKEN" \
    > baseline/src/main/resources/influxDB.cfg
}
mkdir -p bin
git -C baseline apply --whitespace=nowarn ../patches/0001-m4-attach-results.patch
write_cfg
(cd baseline && mvn -q -DskipTests clean package) && cp baseline/target/experiments.jar bin/baseline-4d88ace-m4fix.jar
git -C baseline apply --whitespace=nowarn ../patches/0002-shared-l2-hooks.patch
(cd baseline && mvn -q -DskipTests clean package) && cp baseline/target/experiments.jar bin/extension.jar
ls -l bin/*.jar
