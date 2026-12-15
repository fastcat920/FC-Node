#!/usr/bin/env bash
# Run against a full checkout. A retry after tagging must reuse the same version.
set -euo pipefail
latest=$(git tag --list --sort=-version:refname | awk '/^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$/ && !found {print; found=1}')
if [[ -z $latest ]]; then
  echo v0.0.1
elif [[ $(git rev-parse "$latest^{commit}") == "$(git rev-parse HEAD)" ]]; then
  echo "$latest"
else
  patch=${latest##*.}
  echo "${latest%.*}.$((patch + 1))"
fi
