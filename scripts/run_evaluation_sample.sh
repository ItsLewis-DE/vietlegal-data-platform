#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

# Lấy cả URI và hash từ cùng một attempt P2-04 đã thành công.
checkpoint=$(docker compose exec -T postgres psql -X -U postgres -d rag_office \
    -v ON_ERROR_STOP=1 -At -F $'\t' -c "
    SELECT checkpoint_ref, checkpoint_sha256
    FROM catalog.stage_attempts
    WHERE stage = 'RECONCILE_DOCUMENTS' AND status = 'SUCCEEDED'
      AND checkpoint_ref IS NOT NULL AND checkpoint_sha256 IS NOT NULL
    ORDER BY finished_at DESC, stage_attempt_id DESC
    LIMIT 1")

if [[ -z "$checkpoint" ]]; then
    echo 'Chưa có checkpoint P2-04 thành công. Hãy kiểm tra task reconcile_documents.' >&2
    exit 1
fi

IFS=$'\t' read -r ref sha256 <<< "$checkpoint"
printf 'Checkpoint P2-04 được chọn: %s\n' "$ref" >&2
exec .venv/bin/python -m scripts.select_evaluation_sample \
    --checkpoint-ref "$ref" --checkpoint-sha256 "$sha256" "$@"
