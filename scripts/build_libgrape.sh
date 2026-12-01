#!/usr/bin/env bash
set -euo pipefail

repo_root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
grape_revision=beaa6e8a0a6dd909967042f5a4ab98c950a35a26
source_dir="$repo_root/build/deps-src/libgrape-lite-$grape_revision"
build_dir="${1:-$repo_root/build/libgrape-lite}"
install_dir="${2:-$repo_root/build/deps/libgrape-lite}"
jobs="${3:-$(nproc)}"

if [[ ! -d "$source_dir/.git" ]]; then
  git init --quiet --object-format=sha1 "$source_dir"
fi
if ! git -C "$source_dir" cat-file -e "$grape_revision^{commit}" 2>/dev/null; then
  git -C "$source_dir" fetch --depth=1 https://github.com/alibaba/libgrape-lite.git "$grape_revision"
fi
git -C "$source_dir" checkout --quiet --detach "$grape_revision"

cmake -S "$source_dir" -B "$build_dir" \
  -DCMAKE_BUILD_TYPE=Release \
  -DCMAKE_INSTALL_PREFIX="$install_dir" \
  -DBUILD_LIBGRAPELITE_TESTS=OFF \
  -DBUILD_LIBGRAPELITE_DOCS=OFF \
  -DBUILD_SHARED_LIBS=ON
cmake --build "$build_dir" -j"$jobs"
cmake --install "$build_dir"

echo "libgrape-lite installed in $install_dir"
