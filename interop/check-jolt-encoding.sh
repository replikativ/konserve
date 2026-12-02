#!/bin/sh
# zstd (compressor byte 2) and AES stores across Jolt, the JVM and Node: the
# JVM and Node read what Jolt wrote, and Jolt reads what they wrote. Jolt's
# zstd frames come from libzstd and differ in their bytes from zstd-java's, so
# nothing here diffs files. Node has no synchronous AEAD and checks zstd alone. Needs libzstd for Jolt, the
# Clojure CLI, Node and `npm ci`.
set -eu
cd "$(dirname "$0")/.."
out=$(mktemp -d)
trap 'rm -rf "$out"' EXIT
fixture='{:aliases {:fixture {:extra-paths ["test-jolt"]}}}'
jolt() { (cd test-jolt && "${JOLT:-jolt}" -M -m konserve.encoding-parity "$@"); }
jvm() { clojure -Sdeps "$fixture" -M:fixture -m konserve.encoding-parity "$@"; }

clojure -J-Xss32m -Sdeps "$fixture" -M:cljs:fixture -m shadow.cljs.devtools.cli compile encoding-parity
jolt write "$out" jolt
jvm write "$out" jvm
node out/encoding-parity.js write "$out" node
jvm read "$out" jolt
node out/encoding-parity.js read "$out" jolt
jolt read "$out" jvm
jolt read "$out" node zstd
echo 'The JVM and Node read Jolt'\''s zstd stores and Jolt theirs; Jolt and the JVM read each other'\''s AES stores.'
