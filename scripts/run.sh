#!/usr/bin/env bash
set -euo pipefail

project_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
export JAVA_HOME="${JAVA_HOME:-/usr/lib/jvm/java-21-openjdk-amd64}"
if [[ ! -x "$JAVA_HOME/bin/java" ]]; then
  echo "Java not found under JAVA_HOME=$JAVA_HOME" >&2
  exit 1
fi
export PATH="$JAVA_HOME/bin:$PATH"
cd "$project_dir"
maven_args=(-B)
if [[ -n "${MAVEN_SETTINGS:-}" ]]; then
  maven_args+=(-s "$MAVEN_SETTINGS" -gs "$MAVEN_SETTINGS")
fi
if [[ -n "${MAVEN_LOCAL_REPO:-}" ]]; then
  maven_args+=("-Dmaven.repo.local=$MAVEN_LOCAL_REPO")
fi
"${MAVEN_BIN:-mvn}" "${maven_args[@]}" package
exec "$JAVA_HOME/bin/java" -Xms128m -Xmx384m -jar target/app.jar "$@"
