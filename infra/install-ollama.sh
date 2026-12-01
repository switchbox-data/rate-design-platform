#!/usr/bin/env bash
# Install Ollama on the dev server and pull the local autocomplete model that
# Continue (in Positron) uses for Tab completion. Run as root; idempotent.
#   - first boot:       embedded into user-data.sh by Terraform
#   - existing server:  pushed over SSM by infra/dev-setup.sh
#
# The server has no GPU, so inference runs on CPU and shares cores with every
# user's simulations. The systemd override below keeps Ollama on loopback only
# and caps how much of the machine it can take.
#
# Environment:
#   OLLAMA_AUTOCOMPLETE_MODEL  model tag to pull (default: qwen2.5-coder:3b, or
#                              :7b when a GPU and 8+ GB of RAM are available)
#   OLLAMA_CPU_QUOTA           systemd CPUQuota for the service (default 400%,
#                              i.e. at most 4 cores)

set -euo pipefail

if [ "$(id -u)" -ne 0 ]; then
  echo "install-ollama.sh must run as root" >&2
  exit 1
fi

CPU_QUOTA="${OLLAMA_CPU_QUOTA:-400%}"
available_gb=$(awk '/MemAvailable/ {print int($2 / 1048576)}' /proc/meminfo)
# Tab completion has to feel instant. Measured on the 8-vCPU CPU-only dev box
# (warm, 48-token cap): 3b answers a short completion in ~0.4 s at ~19 tok/s,
# 7b takes ~1.8 s at ~8 tok/s. So 7b only when there is a GPU and the memory.
if [ "$available_gb" -ge 8 ] && command -v nvidia-smi >/dev/null 2>&1; then
  default_model="qwen2.5-coder:7b"
else
  default_model="qwen2.5-coder:3b"
fi
MODEL="${OLLAMA_AUTOCOMPLETE_MODEL:-$default_model}"

if ! command -v ollama >/dev/null 2>&1; then
  echo "Installing Ollama..."
  # The installer unpacks a .tar.zst
  if ! command -v zstd >/dev/null 2>&1; then
    apt-get update -qq && apt-get install -y -qq zstd
  fi
  curl -fsSL https://ollama.com/install.sh | sh
else
  echo "Ollama already installed: $(ollama --version 2>&1 | tail -1)"
fi

# Loopback only (the API has no auth), keep the model warm between keystrokes,
# and cap CPU and priority so autocomplete cannot starve CAIRO runs.
override_dir=/etc/systemd/system/ollama.service.d
override_file="$override_dir/override.conf"
mkdir -p "$override_dir"
desired="[Service]
Environment=\"OLLAMA_HOST=127.0.0.1:11434\"
Environment=\"OLLAMA_KEEP_ALIVE=30m\"
Environment=\"OLLAMA_MAX_LOADED_MODELS=1\"
CPUQuota=$CPU_QUOTA
Nice=10
"
if [ "$(cat "$override_file" 2>/dev/null)" != "$(printf '%s' "$desired")" ]; then
  printf '%s' "$desired" >"$override_file"
  systemctl daemon-reload
  systemctl enable ollama >/dev/null 2>&1 || true
  systemctl restart ollama
else
  systemctl enable --now ollama >/dev/null 2>&1 || true
fi

echo "Waiting for the Ollama API..."
for _ in $(seq 1 60); do
  if curl -fsS http://127.0.0.1:11434/api/tags >/dev/null 2>&1; then
    break
  fi
  sleep 1
done
curl -fsS http://127.0.0.1:11434/api/tags >/dev/null

if ollama list | awk 'NR > 1 {print $1}' | grep -qx "$MODEL"; then
  echo "Model $MODEL already pulled"
else
  echo "Pulling $MODEL (a few GB; this takes a few minutes)..."
  ollama pull "$MODEL"
fi

if curl -fsS http://127.0.0.1:11434/api/tags | grep -q "\"$MODEL\""; then
  echo "✅ Ollama ready on 127.0.0.1:11434 with $MODEL"
else
  echo "❌ $MODEL is not listed by the Ollama API" >&2
  exit 1
fi
