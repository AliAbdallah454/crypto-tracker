#!/bin/sh
# Prints the image's tag: a hash of every file that decides what the image does (README.md is
# copied in too, but only as package metadata).
# The same code always gets the same tag, so a merge that doesn't touch the code keeps the
# running image (no build, no restart), and reverting a commit brings its image back.
set -eu
cd "$(git rev-parse --show-toplevel)"
git ls-files --stage Dockerfile .dockerignore pyproject.toml uv.lock src |
  git hash-object --stdin | cut -c1-12
