#!/bin/sh
# Download the jars in stream/jars.lock into a directory and verify every sha256.
# Used by the Spark image build and by the Spark unit tests (which only need some of them).
#   stream/fetch_jars.sh <dest-dir> [name-filter-regex]
set -eu
dest=$1
filter=${2:-.}
lock=$(dirname "$0")/jars.lock
repo=${MAVEN_REPO:-https://repo1.maven.org/maven2}
mkdir -p "$dest"
grep -v '^#' "$lock" | grep -E "$filter" | while read -r sha path; do
  [ -n "$sha" ] || continue
  jar="$dest/$(basename "$path")"
  if [ ! -f "$jar" ] || ! echo "$sha  $jar" | sha256sum -c - >/dev/null 2>&1; then
    curl -fsSL --retry 3 -o "$jar.part" "$repo/$path"
    echo "$sha  $jar.part" | sha256sum -c - >/dev/null || { echo "CHECKSUM MISMATCH: $path" >&2; rm -f "$jar.part"; exit 1; }
    mv "$jar.part" "$jar"
  fi
  echo "ok  $(basename "$path")"
done
