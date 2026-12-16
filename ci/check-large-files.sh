#!/usr/bin/env bash
# Fail if a file stored directly in git (i.e. not as a Git LFS pointer) is
# larger than the limit.
#
# Usage:
#   ci/check-large-files.sh --staged        files staged for commit (pre-commit hook)
#   ci/check-large-files.sh <base> <head>   files added by commits in base..head (CI)
#   ci/check-large-files.sh "" <head>       every file in the history of head
#
# The limit in bytes can be changed with LARGE_FILE_LIMIT (default 5 MiB).
#
# This only looks at what git itself stores, so it does not need the LFS data.
# A file tracked by LFS is stored as a pointer of about 130 bytes, so any blob
# over the limit is a large file that is not tracked by LFS.
set -euo pipefail

limit=${LARGE_FILE_LIMIT:-5242880}

# Print "<oid> <path>" for each blob to check.
list_blobs() {
    if [ "$1" = "--staged" ]; then
        # Index versions of everything staged except deletions. The index holds
        # the LFS pointer for LFS-tracked files. Submodules (mode 160000) are
        # skipped since their objects are not in this repo.
        git diff --cached --raw --no-abbrev --diff-filter=d \
            | awk -F '\t' '{ split($1, f, " "); if (f[2] != "160000") print f[4], $2 }'
    elif [ -z "$1" ]; then
        git rev-list --objects "$2"
    elif ! git cat-file -e "$1^{commit}" 2>/dev/null; then
        # e.g. the old tip of a force-pushed branch, which is no longer fetched
        echo "warning: base $1 not found; checking the full history of $2" >&2
        git rev-list --objects "$2"
    else
        git rev-list --objects "$1..$2"
    fi
}

if [ "$#" -eq 1 ] && [ "$1" = "--staged" ]; then
    mode=staged
elif [ "$#" -eq 2 ]; then
    mode=range
else
    echo "usage: $0 --staged | $0 <base> <head>" >&2
    exit 2
fi

too_big=$(
    list_blobs "$@" \
        | git cat-file --batch-check='%(objecttype) %(objectsize) %(rest)' \
        | awk -v limit="$limit" '$1 == "blob" && $2 > limit {
              path = $0; sub(/^[^ ]+ [^ ]+ /, "", path)
              printf "  %8.1f MB  %s\n", $2 / 1e6, path
          }'
)

if [ -z "$too_big" ]; then
    exit 0
fi

cat >&2 <<EOF
Error: these files are over $((limit / 1048576)) MiB and are not tracked by Git LFS:

$too_big

Add a matching pattern to .gitattributes (e.g. git lfs track 'test-data/<dir>/*.nc'),
then re-add each file with git rm --cached <path> and git add <path>.
EOF
if [ "$mode" = range ]; then
    cat >&2 <<EOF
Because these files are in earlier commits of this branch, those commits must be
rewritten, e.g. with git lfs migrate import --include='<path>' --include-ref=<branch>,
or by squashing the branch.
EOF
fi
exit 1
