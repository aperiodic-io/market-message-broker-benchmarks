#!/usr/bin/env bash
# Fetch the Aeron jar from Maven Central (once).
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
jar=$here/lib/aeron-all-1.44.1.jar
[ -f "$jar" ] || { mkdir -p "$here/lib"; curl -fsSL -o "$jar" https://repo1.maven.org/maven2/io/aeron/aeron-all/1.44.1/aeron-all-1.44.1.jar; }
