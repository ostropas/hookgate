#!/usr/bin/env bash
# AI review of a pull request with the Gemini API. Keeps one comment per PR and updates it on every push;
# the comment carries the reviewed commit and the open problems in a hidden base64 marker, so the next
# round sends only the new changes and reports which earlier problems were fixed.
#
# Required env: GEMINI_API_KEY, GH_TOKEN, REPO, PR_NUMBER, BASE_REF, HEAD_SHA
# Optional env: GEMINI_MODEL, GEMINI_FALLBACK_MODELS, GEMINI_RETRY_DELAYS, GEMINI_TIMEOUT,
#               AI_REVIEW_BLOCKING, MAX_DIFF_BYTES, WORK_DIR
set -Eeuo pipefail

fail() { echo "::error::$*"; exit 1; }
trap 'echo "::error::AI review failed at line ${LINENO}: ${BASH_COMMAND}"' ERR

if [ -z "${GEMINI_API_KEY:-}" ]; then
  fail "GEMINI_API_KEY secret is not set; add it in Settings > Secrets and variables > Actions."
fi

: "${REPO:?REPO is required}" "${PR_NUMBER:?PR_NUMBER is required}"
: "${BASE_REF:?BASE_REF is required}" "${HEAD_SHA:?HEAD_SHA is required}"
GEMINI_MODEL="${GEMINI_MODEL:-gemini-4-hydrogen}"
AI_REVIEW_BLOCKING="${AI_REVIEW_BLOCKING:-false}"
MAX_DIFF_BYTES="${MAX_DIFF_BYTES:-400000}"
GEMINI_FALLBACK_MODELS="${GEMINI_FALLBACK_MODELS:-}"
GEMINI_RETRY_DELAYS="${GEMINI_RETRY_DELAYS:-10 20 40 80 60}"
GEMINI_TIMEOUT="${GEMINI_TIMEOUT:-180}"
WORK_DIR="${WORK_DIR:-$(mktemp -d)}"
MARKER="<!-- ai-review -->"
BOT_LOGIN="github-actions[bot]"

DIFF_EXCLUDES=(-- . ':!**/bin/**' ':!**/obj/**' ':!**/TestResults/**' ':!**/Migrations/*.Designer.cs' ':!**/Migrations/*ModelSnapshot.cs' ':!*.lock')

warn() { echo "::warning::$*"; }

write_diff() { # from to limit out
  git diff "$1" "$2" "${DIFF_EXCLUDES[@]}" > "$4.full"
  if [ "$(wc -c < "$4.full")" -gt "$3" ]; then
    head -c "$3" "$4.full" > "$4"; echo true
  else
    mv "$4.full" "$4"; echo false
  fi
}

MERGE_BASE=$(git merge-base "origin/${BASE_REF}" "$HEAD_SHA")
FULL_TRUNCATED=$(write_diff "$MERGE_BASE" "$HEAD_SHA" "$MAX_DIFF_BYTES" "$WORK_DIR/full.diff")
if [ ! -s "$WORK_DIR/full.diff" ]; then
  echo "The pull request has no reviewable changes, skipping AI review."
  exit 0
fi

gh api "repos/${REPO}/issues/${PR_NUMBER}/comments" --paginate > "$WORK_DIR/comments.json"
jq -s --arg marker "$MARKER" --arg bot "$BOT_LOGIN" \
  '[add // [] | .[] | select(.user.login == $bot and (.body | contains($marker)))] | last // empty' \
  "$WORK_DIR/comments.json" > "$WORK_DIR/previous-comment.json"

PREV_COMMENT_ID=""
PREV_STATE='{"round":0,"head_sha":"","issues":[]}'
if [ -s "$WORK_DIR/previous-comment.json" ]; then
  PREV_COMMENT_ID=$(jq -r '.id' "$WORK_DIR/previous-comment.json")
  ENCODED=$(jq -r '.body' "$WORK_DIR/previous-comment.json" \
    | sed -n 's/.*<!-- ai-review-state:\([A-Za-z0-9+\/=]*\) -->.*/\1/p' | tail -n 1)
  if [ -n "$ENCODED" ] && DECODED=$(printf '%s' "$ENCODED" | base64 -d 2>/dev/null) \
     && jq -e '.round and (.issues | type == "array")' <<<"$DECODED" >/dev/null 2>&1; then
    PREV_STATE="$DECODED"
  else
    warn "Found the previous AI review comment but could not read its state; doing a full review."
  fi
fi
PREV_ROUND=$(jq -r '.round' <<<"$PREV_STATE")
PREV_SHA=$(jq -r '.head_sha' <<<"$PREV_STATE")
ROUND=$((PREV_ROUND + 1))

: > "$WORK_DIR/incremental.diff"
INCREMENTAL_NOTE="This is the first review of this pull request."
if [ "$PREV_ROUND" -gt 0 ]; then
  if [ "$PREV_SHA" = "$HEAD_SHA" ]; then
    INCREMENTAL_NOTE="No new commits since the previous review (re-run)."
  elif git cat-file -e "${PREV_SHA}^{commit}" 2>/dev/null; then
    INC_TRUNCATED=$(write_diff "$PREV_SHA" "$HEAD_SHA" $((MAX_DIFF_BYTES / 2)) "$WORK_DIR/incremental.diff")
    INCREMENTAL_NOTE="Changes since the previous review (commit ${PREV_SHA:0:7})."
    [ "$INC_TRUNCATED" = true ] && INCREMENTAL_NOTE="$INCREMENTAL_NOTE The diff was truncated."
  else
    INCREMENTAL_NOTE="The previously reviewed commit ${PREV_SHA:0:7} is no longer in the history (force-push); judge earlier problems from the full diff."
  fi
fi

cat > "$WORK_DIR/instructions.txt" <<'EOF'
You are a senior C# / .NET backend engineer reviewing a pull request.
The project is HookGate, an ASP.NET Core (.NET 10) webhook ingestion gateway: it verifies HMAC-signed
webhooks per tenant and provider, deduplicates them, stores each one with an outbox row in one
PostgreSQL transaction, publishes to Kafka and delivers to subscribers with retries and a dead-letter queue.

The project's own rules follow, taken from its CLAUDE.md. A change that breaks an invariant is at least major.
EOF
sed -n '/^## Invariants/,/^## Ask before changing/{/^## Ask before changing/!p;}' CLAUDE.md >> "$WORK_DIR/instructions.txt"
cat >> "$WORK_DIR/instructions.txt" <<'EOF'

Report only real problems introduced or touched by this pull request. Look in particular at:
- Security: signature checks over the raw body, constant-time comparison, replay window, leaked secrets,
  secrets or webhook bodies in logs, SQL injection, JWT validation
- Durability and idempotency: anything acknowledged before commit, dual writes, duplicate handling,
  outbox claiming with SKIP LOCKED, Kafka producer settings (acks, idempotence), offset commits
- Concurrency: races between replicas, shared mutable state, CancellationToken propagation
- EF Core and PostgreSQL: N+1 queries, missing AsNoTracking on reads, transactions, migrations
- Resource management: HttpClient lifetime, undisposed connections and streams, unbounded queues
- Tests: behaviour changes without tests, tests that cannot fail
Ignore formatting and style nitpicks.

Severity:
- critical: data loss or corruption, security problem or leaked secret, crash on a main path, broken build
- major: wrong behaviour in realistic cases, broken invariant, hidden failures, production-scale performance problems, resource leaks
- minor: maintainability or small improvements that are clearly worth doing

Fields:
- "summary": 2-4 sentences in English describing what the pull request changes.
- "issues": NEW problems only. Do not repeat a problem from the previous-review list; report its
  status in "previous_issues" instead. Use file paths from the diff and a line number in the new file when known.
- "previous_issues": one entry per problem from the previous-review list, with its id and status:
  "resolved" (fixed by the new changes), "partially_resolved" or "not_resolved", plus a short comment.
  Leave it empty when there is no previous review.
EOF

jq -n \
  --rawfile instructions "$WORK_DIR/instructions.txt" \
  --rawfile full "$WORK_DIR/full.diff" \
  --rawfile incremental "$WORK_DIR/incremental.diff" \
  --arg full_note "$([ "$FULL_TRUNCATED" = true ] && echo 'The diff was truncated; do not report problems in code you cannot see.' || echo '')" \
  --arg inc_note "$INCREMENTAL_NOTE" \
  --argjson previous "$(jq '.issues' <<<"$PREV_STATE")" \
  '{
    contents: [{ parts: [{ text: (
      $instructions
      + "\n\n## Previous review\n" + $inc_note + "\n"
      + (if ($previous | length) > 0 then "Open problems from the previous review:\n```json\n" + ($previous | tojson) + "\n```\n" else "" end)
      + (if $incremental != "" then "\n## Changes since the previous review\n```diff\n" + $incremental + "\n```\n" else "" end)
      + "\n## Full pull request diff\n" + $full_note + "\n```diff\n" + $full + "\n```"
    ) }] }],
    generationConfig: {
      responseMimeType: "application/json",
      responseSchema: {
        type: "OBJECT",
        properties: {
          summary: { type: "STRING" },
          issues: { type: "ARRAY", items: { type: "OBJECT", properties: {
            severity: { type: "STRING", enum: ["critical", "major", "minor"] },
            file: { type: "STRING" }, line: { type: "INTEGER" },
            title: { type: "STRING" }, details: { type: "STRING" }, suggestion: { type: "STRING" }
          }, required: ["severity", "file", "title", "details"] } },
          previous_issues: { type: "ARRAY", items: { type: "OBJECT", properties: {
            id: { type: "STRING" },
            status: { type: "STRING", enum: ["resolved", "partially_resolved", "not_resolved"] },
            comment: { type: "STRING" }
          }, required: ["id", "status"] } }
        },
        required: ["summary", "issues", "previous_issues"]
      }
    }
  }' > "$WORK_DIR/payload.json"

call_gemini() { # model -> prints HTTP status, body in response.json
  local status
  : > "$WORK_DIR/response.json"
  status=$(curl -sS --max-time "$GEMINI_TIMEOUT" -o "$WORK_DIR/response.json" -w '%{http_code}' -X POST \
    "https://generativelanguage.googleapis.com/v1beta/models/$1:generateContent" \
    -H "x-goog-api-key: ${GEMINI_API_KEY}" \
    -H "Content-Type: application/json" \
    --data-binary "@$WORK_DIR/payload.json") || status="000"
  printf '%s' "$status"
}

error_message() { jq -r '.error.message // empty' "$WORK_DIR/response.json" 2>/dev/null || true; }

# Seconds the API asks us to wait (429 responses carry RetryInfo, e.g. "27s"), or empty.
server_retry_delay() {
  jq -r '[.error.details[]? | select((."@type" // "") | endswith("RetryInfo")) | .retryDelay][0] // empty' \
    "$WORK_DIR/response.json" 2>/dev/null | grep -oE '^[0-9]+' || true
}

# 429 (rate limit / quota), 5xx (overloaded, "high demand") and 000 (network error, timeout)
# are usually temporary: retry with growing pauses. Other errors (400, 403, 404) are not.
is_transient() { case "$1" in 000|429|500|502|503|504) return 0;; *) return 1;; esac; }

read -r -a RETRY_DELAYS <<< "$GEMINI_RETRY_DELAYS"
IFS=', ' read -r -a MODELS <<< "${GEMINI_MODEL} ${GEMINI_FALLBACK_MODELS}"
HTTP_STATUS="000"
USED_MODEL=""
for model in "${MODELS[@]}"; do
  [ -n "$model" ] || continue
  attempt=0
  while :; do
    HTTP_STATUS=$(call_gemini "$model")
    [ "$HTTP_STATUS" = "200" ] && { USED_MODEL="$model"; break 2; }
    is_transient "$HTTP_STATUS" || break
    [ "$attempt" -lt "${#RETRY_DELAYS[@]}" ] || break
    delay="${RETRY_DELAYS[$attempt]}"
    hinted=$(server_retry_delay)
    if [ -n "$hinted" ] && [ "$hinted" -gt "$delay" ]; then delay=$(( hinted < 300 ? hinted : 300 )); fi
    attempt=$((attempt + 1))
    echo "Gemini ${model} returned HTTP ${HTTP_STATUS} ($(error_message)). Retry ${attempt}/${#RETRY_DELAYS[@]} in ${delay}s."
    sleep "$delay"
  done
  warn "Gemini API returned HTTP ${HTTP_STATUS} for model ${model}: $(error_message || true)"
done

if [ -z "$USED_MODEL" ]; then
  fail "No Gemini model answered (tried: ${MODELS[*]}, last HTTP ${HTTP_STATUS}). See the warnings above."
fi
GEMINI_MODEL="$USED_MODEL"

# Join all text parts, skipping "thought" parts, and strip a ```json fence if the model added one.
jq -r '[.candidates[0].content.parts[]? | select(.thought != true) | .text // empty] | join("")' \
  "$WORK_DIR/response.json" | sed -e '/^```/d' > "$WORK_DIR/review.json"
if ! jq -e '(.summary | type == "string") and (.issues | type == "array")' "$WORK_DIR/review.json" >/dev/null 2>&1; then
  REASON=$(jq -r '.candidates[0].finishReason // .promptFeedback.blockReason // "unknown"' "$WORK_DIR/response.json" 2>/dev/null || echo unknown)
  jq '{finishReason: .candidates[0].finishReason, promptFeedback, usageMetadata}' "$WORK_DIR/response.json" || true
  fail "Gemini returned no usable review (finish reason: ${REASON})."
fi

jq -n \
  --slurpfile review "$WORK_DIR/review.json" \
  --argjson prev "$PREV_STATE" \
  --argjson round "$ROUND" \
  --arg sha "$HEAD_SHA" '
  $review[0] as $r
  | ($r.previous_issues // [] | map({key: .id, value: .}) | from_entries) as $status
  | ($prev.issues | map(. + {
        status: ($status[.id].status // "not_resolved"),
        comment: ($status[.id].comment // "")
      })) as $previous
  | ($r.issues | to_entries | map(.value + {id: "R\($round)-\(.key + 1)", round: $round})) as $new
  | ($previous | map(select(.status != "resolved") | del(.status, .comment))) as $carried
  | ($carried + $new) as $open
  | {
      round: $round,
      head_sha: $sha,
      summary: $r.summary,
      previous: $previous,
      open: $open,
      verdict: (if any($open[]; .severity == "critical" or .severity == "major") then "changes_required"
                elif ($open | length) > 0 then "approve_with_suggestions"
                else "approve" end)
    }' > "$WORK_DIR/result.json"

VERDICT=$(jq -r '.verdict' "$WORK_DIR/result.json")

STATE=$(jq -c '{round, head_sha, issues: .open}' "$WORK_DIR/result.json" | base64 | tr -d '\n')
jq -r \
  --arg marker "$MARKER" --arg model "$GEMINI_MODEL" --arg prev_sha "$PREV_SHA" \
  --argjson prev_round "$PREV_ROUND" --arg state "$STATE" '
  def count(s): [.open[] | select(.severity == s)] | length;
  def location: "`\(.file)\(if .line then ":\(.line)" else "" end)`";
  def item: "- **\(.title)** \(location) <sub>\(.id)</sub>\n  \(.details | gsub("\n"; "\n  "))"
            + (if (.suggestion // "") != "" then "\n  > Suggestion: \(.suggestion | gsub("\n"; "\n  > "))" else "" end);
  def section(s; heading): [.open[] | select(.severity == s)] as $items
    | if ($items | length) > 0 then "#### \(heading) (\($items | length))\n\n" + ($items | map(item) | join("\n")) + "\n" else empty end;
  [
    $marker,
    "## AI Code Review (round \(.round))",
    "",
    "**Reviewed commit:** `\(.head_sha[0:7])` | **Model:** `\($model)`",
    "",
    "### Verdict: " + (
      if .verdict == "changes_required" then "Changes required"
      elif .verdict == "approve_with_suggestions" then "Can be merged, with minor suggestions"
      else "Can be merged" end),
    "",
    "Open problems: \(count("critical")) critical, \(count("major")) major, \(count("minor")) minor.",
    "",
    "### Summary",
    "",
    .summary,
    "",
    (if $prev_round > 0 then
      "### Since the previous review (round \($prev_round), `\($prev_sha[0:7])`)\n\n"
      + "| Problem | Severity | Status | Comment |\n|---|---|---|---|\n"
      + (.previous | map("| \(.title | gsub("\\|"; "\\|")) <sub>\(.id)</sub> | \(.severity) | "
          + ({resolved: "Resolved", partially_resolved: "Partially resolved", not_resolved: "Not resolved"}[.status])
          + " | \(.comment | gsub("\\|"; "\\|") | gsub("\n"; " ")) |") | join("\n"))
      + (if (.previous | length) == 0 then "| No open problems in the previous review | | | |" else "" end)
      + "\n"
     else empty end),
    "### Problems",
    "",
    (if (.open | length) == 0 then "No problems found." else empty end),
    section("critical"; "Critical"),
    section("major"; "Major"),
    section("minor"; "Minor"),
    "",
    "<sub>Automated review by Gemini. It can be wrong: treat it as a second opinion, not a gate.</sub>",
    "<!-- ai-review-state:\($state) -->"
  ] | join("\n")' "$WORK_DIR/result.json" > "$WORK_DIR/comment.md"

if [ -n "$PREV_COMMENT_ID" ]; then
  gh api -X PATCH "repos/${REPO}/issues/comments/${PREV_COMMENT_ID}" -F "body=@$WORK_DIR/comment.md" > /dev/null
  echo "Updated AI review comment ${PREV_COMMENT_ID} (round ${ROUND})."
else
  gh api -X POST "repos/${REPO}/issues/${PR_NUMBER}/comments" -F "body=@$WORK_DIR/comment.md" > /dev/null
  echo "Posted AI review comment (round ${ROUND})."
fi

if [ -n "${GITHUB_STEP_SUMMARY:-}" ]; then
  cat "$WORK_DIR/comment.md" >> "$GITHUB_STEP_SUMMARY"
fi

if [ "$VERDICT" = "changes_required" ] && [ "$AI_REVIEW_BLOCKING" = "true" ]; then
  echo "::error::AI review found critical or major problems."
  exit 1
fi
