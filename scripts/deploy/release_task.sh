#!/usr/bin/env bash
#
# Runs ON the deploy droplet, fed to `bash -s -- <command...>` over ssh: it runs one
# release task (collectstatic, migrate, ...) in a throwaway container built from the
# image the server service is on.
#
# It deliberately does NOT `docker exec` into a running task. The project source is
# bind-mounted into the service ($PWD:/usr/src/app) but site-packages come from the
# image, so an exec into a task still on the OLD image pairs NEW code with OLD
# dependencies -- which is how `manage.py migrate` ended up reporting a missing
# dependency. Nor is there a "right" task to pick: the service publishes its port with
# `mode: host` and rolls `order: start-first`, so on a single server-labelled node
# swarm can never place the new task while the old one holds the port, and the old task
# survives indefinitely. A one-off container from the deployed image is the standard
# release-phase answer.
#
# The base image's entrypoint (ghcr.io/lascade-co/django) does `exec "$@"` for any argv
# that is not `run` or `celery`, so `python manage.py migrate` runs exactly that -- no
# collectstatic, no gunicorn.
#
# Image, environment and bind-mount source all come from the server service's own spec,
# so nothing project-specific lives in this repo. The environment is NOT redundant with the
# bind-mounted .env: values like POSTGRES_HOST=db and REDIS_HOST=redis exist only in the
# compose `environment:` block, and .env points at localhost instead.
#
# Optional env: STACK_NAME (default: the first stack).
set -euo pipefail

[ "$#" -gt 0 ] || { echo "::error::release-task: no command given"; exit 1; }

stack="${STACK_NAME:-}"
# `|| true` so a docker that fails here reaches the message below instead of dying
# silently under `set -e` with nothing in the log to say why the deploy stopped.
[ -n "$stack" ] || stack=$(docker stack ls --format '{{.Name}}' | awk 'NR==1' || true)
[ -n "$stack" ] || { echo "::error::release-task: no docker stack found"; exit 1; }

svc="${stack}_server"
docker service inspect "$svc" >/dev/null 2>&1 \
  || { echo "::error::release-task: service '$svc' not found"; exit 1; }

spec=$(docker service inspect "$svc" --format \
  '{{.Spec.TaskTemplate.ContainerSpec.Image}}|{{range .Spec.TaskTemplate.ContainerSpec.Mounts}}{{if eq .Target "/usr/src/app"}}{{.Source}}{{end}}{{end}}' || true)
IFS='|' read -r image src <<<"$spec" || true

[ -n "${image:-}" ] || { echo "::error::release-task: could not read the image of '$svc'"; exit 1; }
[ -n "${src:-}" ] || {
  echo "::error::release-task: '$svc' does not bind-mount the project at /usr/src/app"
  echo "The release task runs against the same project directory the service mounts; without"
  echo "that mount there is no source to run the command against."
  exit 1
}

# How the release container reaches `db` / `redis`.
#
# The clean path is to join the stack's own overlay directly, which only works if the
# overlay was created with `attachable: true`. Most stacks still vendor a compose file
# without it, and an existing overlay cannot be flipped in place, so a hard requirement
# here would break every deploy until each stack is recreated. Those fall back to the
# server task's network namespace.
#
# The fallback borrows ONLY the old container's network namespace -- the container we run
# is still the image from the service spec, with its own filesystem and its own
# site-packages. Nothing executes inside the old container. That is the whole point: this
# is not the `docker exec` pattern it resembles.
#
# The fallback does depend on that old container outliving the task. That holds wherever the
# host-mode port deadlock keeps it alive, which is every stack this runs on today. On a stack
# that CAN roll, swarm stops the old task once the new one is healthy, and a long migration
# would lose its database connection partway. Making the overlay attachable removes that
# dependency, which is the better end state.
net="${stack}_main"
attachable="$(docker network inspect "$net" --format '{{.Attachable}}' 2>/dev/null)" || attachable=""
if [ "$attachable" = "true" ]; then
  network="$net"
  echo "release-task: joining the attachable overlay '$net'"
else
  # `--network container:<id>` cannot be combined with any other network flag, so this is
  # strictly either/or. Resolve the container the way `shell.sh` does: a running task that
  # has a node, then that task's container, then a check that it is this node's container.
  cid=""
  while IFS='|' read -r task node; do
    [ -n "$task" ] && [ -n "$node" ] || continue
    candidate="$(docker inspect "$task" --format '{{.Status.ContainerStatus.ContainerID}}' 2>/dev/null)" || continue
    [ -n "$candidate" ] || continue
    running="$(docker inspect --type container "$candidate" --format '{{.State.Running}}' 2>/dev/null)" || continue
    [ "$running" = "true" ] || continue
    cid="$candidate"
    break
  done < <(docker service ps "$svc" --filter desired-state=running --no-trunc \
    --format '{{.ID}}|{{.Node}}' 2>/dev/null || true)
  if [ -z "$cid" ]; then
    echo "::error::release-task: overlay '$net' is not attachable and no running '$svc' container was found on this node, so the release container has no way to reach the stack's services"
    echo "Either add 'attachable: true' to the 'main' overlay in the stack's compose file and"
    echo "recreate the stack ('docker stack rm $stack', then redeploy) -- an existing overlay"
    echo "cannot be flipped in place -- or make sure a '$svc' task is running on this node."
    exit 1
  fi
  network="container:$cid"
  echo "release-task: overlay '$net' is not attachable; using the '$svc' container's network namespace ($cid)."
  echo "Add 'attachable: true' to the 'main' overlay and recreate the stack to use '$net' directly."
fi

# The service's environment carries secrets, so it goes to a 0600 temp file that is
# never printed and always removed.
umask 077
envfile=$(mktemp "${TMPDIR:-/tmp}/release-task-env.XXXXXX")
trap 'rm -f "$envfile"' EXIT
docker service inspect "$svc" --format \
  '{{range .Spec.TaskTemplate.ContainerSpec.Env}}{{println .}}{{end}}' > "$envfile"

# `--env-file` is line-based, so a value containing a newline arrives as extra lines, which
# docker reads as variable NAMES to import from this droplet's own environment: it either
# rejects the file or silently substitutes an unrelated value. A line with no '=' is exactly
# that case, and is worth naming here rather than leaving as a docker parse error.
if grep -qv '=' "$envfile"; then
  echo "::error::release-task: the environment of '$svc' has a multi-line value, which --env-file cannot carry"
  exit 1
fi

echo "release-task: running '$*' in a one-off container from $image"
# Last command, so its exit status is the script's: a failed migration fails the deploy.
docker run --rm --env-file "$envfile" --network "$network" -v "$src:/usr/src/app" \
  -w /usr/src/app "$image" "$@"
