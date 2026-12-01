#!/usr/bin/env bash
# End-to-end run of the whole CDC lakehouse, from an empty stack to a verified report.
#   1. start every service (Postgres, Redpanda, Debezium, SeaweedFS, Iceberg REST, Trino, Dagster)
#   2. bootstrap: download Olist, load Postgres, register Debezium, wait for the initial snapshot
#   3. cdc_sync: Redpanda -> bronze Iceberg -> dbt build (silver, SCD2 snapshots, gold, tests)
#   4. simulate_changes: seeded inserts / updates / deletes / one contract violation in Postgres
#   5. cdc_sync again, then verify (reconciliation + SCD2 + contract checks)
#   6. cdc_sync with no new events + verify again (idempotency: nothing may change)
set -euo pipefail
cd "$(dirname "$0")/.."

COMPOSE=(docker compose)
BUILD_FLAG=(--build)
[[ "${E2E_NO_BUILD:-0}" == "1" ]] && BUILD_FLAG=(--no-build)

if [[ "${E2E_FRESH:-1}" == "1" ]]; then
  "${COMPOSE[@]}" down -v --remove-orphans >/dev/null 2>&1 || true
fi
mkdir -p reports
dump_logs() {
  echo "::group::service status and logs (failure)"
  "${COMPOSE[@]}" ps -a || true
  for svc in postgres redpanda connect seaweedfs iceberg-rest trino dagster; do
    echo "----- ${svc} -----"; "${COMPOSE[@]}" logs --no-color --tail 80 "${svc}" 2>&1 || true
  done
  echo "::endgroup::"
}
trap 'rc=$?; [[ $rc -ne 0 ]] && dump_logs; exit $rc' EXIT

"${COMPOSE[@]}" up -d "${BUILD_FLAG[@]}" --wait --wait-timeout 600

run_job() {
  local job="$1"; shift
  echo "::group::dagster job ${job}"
  local start=$SECONDS
  "${COMPOSE[@]}" exec -T dagster dagster job execute -m olist_cdc.definitions -j "${job}" "$@" 2>&1 \
    | grep -vE "BetaWarning|include_sources|DEBUG - .* - (STEP_WORKER|RESOURCE_INIT|LOGS_CAPTURED|ENGINE_EVENT|HANDLED_OUTPUT|LOADED_INPUT|STEP_INPUT|STEP_OUTPUT)"
  local rc=${PIPESTATUS[0]}
  echo "::endgroup::"
  echo "job ${job}: exit=${rc} duration=$((SECONDS - start))s"
  return "${rc}"
}

run_job bootstrap
run_job cdc_sync
run_job simulate_changes
run_job cdc_sync
run_job verify
cp reports/e2e_report.json reports/e2e_report_after_changes.json
run_job cdc_sync          # no new events: bronze, silver and snapshots must not change
run_job verify

python3 - <<'PY'
import json, sys
first = json.load(open("reports/e2e_report_after_changes.json"))
final = json.load(open("reports/e2e_report.json"))
problems = []
if not final["passed"]:
    problems.append(f"{final['n_failed']} checks failed")
if final["simulation_runs"] != 1:
    problems.append(f"expected 1 simulation run, found {final['simulation_runs']}")
for key in ("reconciliation", "bronze_events_by_op", "scd2"):
    if first[key] != final[key]:
        problems.append(f"idempotency: {key} changed after a sync with no new events")
print(json.dumps({k: final[k] for k in ("passed", "n_checks", "n_failed", "reconciliation", "scd2")}, indent=2))
if problems:
    print("E2E FAILED:", "; ".join(problems)); sys.exit(1)
print(f"E2E PASSED: {final['n_checks']} checks, idempotent re-sync confirmed")
PY
rm -f reports/e2e_report_after_changes.json
