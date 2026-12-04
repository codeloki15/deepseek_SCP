#!/bin/sh
# DeepSeek Harness with Comm_Chan inside it (README: DeepSeek Harness): dsh starts the exchange (unless one is already
# running at COMM_URL), joins the app "dsh" to it, and stops it on exit. The first time, this makes dsh's two keys in the
# exchange's .env and adds dsh's webhook runtime to dsh's web profile. Arguments go to `dsh web` (e.g. --no-open, --port 3090).
set -eu
here=$(cd "$(dirname "$0")" && pwd)
root=$(dirname "$here")
comm=${COMM_URL:-http://127.0.0.1:8030}
env_file=${COMM_ENV:-$root/.env}
port=${DSH_COMM_PORT:-3081}
work=${DSH_COMM_WORKSPACE:-$HOME/dsh-comm}
dsh=${DSH:-npx -y @deepseek-ai/dsh@0.2.2-rc.5}

key() { [ -f "$env_file" ] && sed -n "s/^$1=//p" "$env_file" | tail -1 || true; }
operator=${COMM_TOKEN:-$(key COMM_TOKEN)}

for k in DSH_CALLER_TOKEN DSH_DELIVERY_TOKEN; do
  [ -z "$(key $k)" ] || continue
  v=$(openssl rand -hex 32)
  # a running exchange learns the key at once through /secrets; a stopped one reads .env when dsh starts it
  if curl -fsS -o /dev/null "$comm/apps" 2>/dev/null; then
    curl -fsS -X PUT "$comm/secrets/$k" -H 'content-type: application/json' ${operator:+-H "Authorization: Bearer $operator"} \
      -d "{\"value\":\"$v\"}" >/dev/null
  else
    (umask 077; printf '%s=%s\n' "$k" "$v" >> "$env_file")
  fi
done
[ -d "${DSH_HOME:-$HOME/.dsh}/profiles/web/node_modules/@deepseek-ai/dsh-webhook" ] ||
  $dsh plugin --profile web add @deepseek-ai/dsh-webhook@0.2.2-rc.5

OPENROUTER_API_KEY=${OPENROUTER_API_KEY:-$(key OPENROUTER_API_KEY)} DSH_MODEL=${DSH_MODEL:-$(key DSH_MODEL)}
export OPENROUTER_API_KEY DSH_MODEL
[ -z "$OPENROUTER_API_KEY" ] || set -- --patch "$here/openrouter.yml" "$@" # DeepSeek through OpenRouter
[ -z "$operator" ] || export COMM_TOKEN="$operator" # the plugin joins "dsh" as the operator

mkdir -p "$work"
cd "$work" # dsh's sandbox lets the agent write under the folder it starts in, and nowhere else
DSH_CALLER_TOKEN=$(key DSH_CALLER_TOKEN) DSH_DELIVERY_TOKEN=$(key DSH_DELIVERY_TOKEN) DSH_COMM_PORT=$port COMM_URL=$comm \
  COMM_DIR=$root COMM_ENV=$env_file DSH_COMM_WORKSPACE=$work exec $dsh web --patch "$here/cordis.yml" "$@"
