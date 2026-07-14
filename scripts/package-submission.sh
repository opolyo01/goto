#!/usr/bin/env bash
set -euo pipefail

usage() {
  echo "Usage: bash scripts/package-submission.sh <first-name> <last-name>"
}

slugify() {
  printf "%s" "$1" | tr '[:upper:]' '[:lower:]' | tr -cs '[:alnum:]' '-' | sed 's/^-//; s/-$//'
}

if ! command -v zip >/dev/null 2>&1; then
  echo "Error: zip is required but was not found on PATH."
  exit 1
fi

if [[ $# -eq 0 ]]; then
  read -r -p "First name: " first_name
  read -r -p "Last name: " last_name
elif [[ $# -eq 2 ]]; then
  first_name="$1"
  last_name="$2"
else
  usage
  exit 1
fi

first_name="$(slugify "$first_name")"
last_name="$(slugify "$last_name")"

if [[ -z "$first_name" || -z "$last_name" ]]; then
  echo "Error: first and last name are required."
  exit 1
fi

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo_dir="$(cd "$script_dir/.." && pwd)"
repo_name="$(basename "$repo_dir")"
parent_dir="$(dirname "$repo_dir")"
zip_name="${first_name}-${last_name}-order-pipeline-submission.zip"
zip_path="$parent_dir/$zip_name"

if [[ -f "$zip_path" ]]; then
  rm "$zip_path"
fi

(
  cd "$parent_dir"
  zip -r "$zip_path" "$repo_name" \
    -x "$repo_name/node_modules/*" \
    -x "$repo_name/*/node_modules/*" \
    -x "$repo_name/.next/*" \
    -x "$repo_name/*/.next/*" \
    -x "$repo_name/out/*" \
    -x "$repo_name/*/out/*" \
    -x "$repo_name/coverage/*" \
    -x "$repo_name/*/coverage/*" \
    -x "$repo_name/.turbo/*" \
    -x "$repo_name/*/.turbo/*" \
    -x "$repo_name/dist/*" \
    -x "$repo_name/*/dist/*" \
    -x "$repo_name/build/*" \
    -x "$repo_name/*/build/*" \
    -x "$repo_name/*.tsbuildinfo" \
    -x "$repo_name/*/*.tsbuildinfo" \
    -x "$repo_name/.env" \
    -x "$repo_name/.env.*" \
    -x "$repo_name/*/.env" \
    -x "$repo_name/*/.env.*" \
    -x "$repo_name/*.log" \
    -x "$repo_name/*/*.log" \
    -x "$repo_name/.venv/*" \
    -x "$repo_name/*/__pycache__/*" \
    -x "$repo_name/__pycache__/*" \
    -x "$repo_name/.git/*" \
    -x "$repo_name/.claude/*" \
    -x "$repo_name/.vscode/*" \
    -x "$repo_name/docs/*" \
    -x "$repo_name/SKILLS.md" \
    -x "$repo_name/*.DS_Store" \
    -x "$repo_name/*-order-pipeline-submission.zip"
)

echo "Created $zip_path"

if [[ ! -d "$repo_dir/.git" ]]; then
  echo "Warning: .git was not found in the repository directory."
fi
