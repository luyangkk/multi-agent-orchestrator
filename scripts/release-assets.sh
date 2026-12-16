#!/usr/bin/env bash
# Usage: scripts/release-assets.sh VERSION [DIST_DIR]
# Run after building the wheel and sdist. DIST_DIR defaults to the repo's dist/.
# Requires GNU tar and coreutils. Set SOURCE_DATE_EPOCH to override the HEAD
# commit timestamp or to run from an unpacked sdist without a git checkout.
set -euo pipefail

if (( $# < 1 || $# > 2 )) || [[ ! ${1:-} =~ ^[[:alnum:]][[:alnum:].+_-]*$ ]]; then
    printf 'Usage: %s VERSION [DIST_DIR]\n' "$0" >&2
    exit 2
fi

export LC_ALL=C
version=$1
repo_root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
cd -- "${2:-$repo_root/dist}"

shopt -s nullglob
wheels=(mao_orchestrator-"$version"-*.whl)
sdists=(mao[-_]orchestrator-"$version".tar.gz)
if (( ${#wheels[@]} != 1 || ${#sdists[@]} != 1 )); then
    printf 'Expected one mao-orchestrator wheel and sdist for %s in %s\n' "$version" "$PWD" >&2
    exit 1
fi

epoch=${SOURCE_DATE_EPOCH:-$(git -C "$repo_root" log -1 --format=%ct)}
skill_archive="dispatch-local-agents-skill-$version.tar.gz"
temp_dir=$(mktemp -d .release-assets.XXXXXXXX)
trap 'rm -f -- "$temp_dir/$skill_archive" "$temp_dir/SHA256SUMS"; rmdir -- "$temp_dir"' EXIT

tar --sort=name --owner=0 --group=0 --numeric-owner --mtime="@$epoch" --mode='u=rwX,go=rX' \
    -C "$repo_root/skills" -cf - dispatch-local-agents |
    gzip -n > "$temp_dir/$skill_archive"

{
    sha256sum -- "${wheels[0]}" "${sdists[0]}"
    (cd -- "$temp_dir" && sha256sum -- "$skill_archive")
} > "$temp_dir/SHA256SUMS"

mv -fT -- "$temp_dir/$skill_archive" "$skill_archive"
mv -fT -- "$temp_dir/SHA256SUMS" SHA256SUMS
