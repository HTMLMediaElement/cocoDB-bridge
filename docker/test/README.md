# Disposable v2 test container

Run the unit suites and local fixture Canary:

```sh
bash docker/test/run-tests.sh --smoke
```

Before the 2B core is integrated into this worktree, point `V2_SRC` at the
root of its independent worktree:

```sh
V2_SRC=/home/cclt/soft/cocodb-worktrees/v2-slice-2b-core \
  bash docker/test/run-tests.sh --smoke
```

The runner checks for the 2B core files and tests. When they are present it
mounts `V2_SRC/v2` read-only, assembles it alongside this slice's advisor code
in ephemeral container storage, and runs both unit suites. Its Canary also
passes generated advisor comments through the core's actual admission/quote
routing function with in-memory events. Otherwise it prints
`2B integration PENDING` and runs the advisor suite and local fixture Canary.
Fixture mode does **not** assert that the core/controller, D2 real HAPI
reconciliation or D7 business Canary has passed.

The image uses standard-library Python and Git for the core's temporary
worktree tests. Like the existing repository Dockerfile, it takes Git and
its local-library closure from the cached `GIT_IMAGE` tool image in a
separate build stage. No persistent baseline or source-image container is
mounted. With the two base images cached, the build and tests are offline.
The Playwright protocol tests run with mocks; an optional real headless-browser smoke is documented in
`v2/advisor/README.md`.

Each invocation builds its own `cocodb_run=<run-id>` labelled image, then runs
a uniquely named container in the foreground with `--network none`, read-only
inputs and a temporary writable filesystem. No host home, GitHub/HAPI
credentials, Docker socket, or persistent baseline is mounted. On exit the
script removes its own image and any remaining container, and reports
run-label-scoped `docker ps -a` and `docker images` readback. It never prunes
unrelated resources or removes the cached base image.
