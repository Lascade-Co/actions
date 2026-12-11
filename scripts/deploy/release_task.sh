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
# never printed and always removed. It is NUL-delimited because a value may contain
# newlines (a private key, a service-account JSON), which is also why `--env-file` is no
# use here: it is line-based, and those extra lines come back as variable NAMES docker
# imports from the droplet's own environment. The values are exported instead and passed
# by name -- `docker run --env NAME` reads each value from its own environment, so no
# secret reaches the command line. That makes it load-bearing that docker inherits this
# shell's environment: it must never be wrapped in `sudo` or anything else that scrubs it.
# The values travel through execve(), so one over ~128 KiB (MAX_ARG_STRLEN) cannot be passed
# this way and fails with "Argument list too long" rather than anything more helpful.
umask 077
envfile=$(mktemp "${TMPDIR:-/tmp}/release-task-env.XXXXXX")
trap 'rm -f "$envfile"' EXIT
docker service inspect "$svc" --format \
  '{{range .Spec.TaskTemplate.ContainerSpec.Env}}{{printf "%s\x00" .}}{{end}}' > "$envfile" \
  || { echo "::error::release-task: could not read the environment of '$svc'"; exit 1; }

env_args=()
while IFS= read -r -d '' _kv; do
  _name=${_kv%%=*}
  # A bare NAME with no '=' carries no value of its own -- it only asks docker to import
  # the droplet's value, which is never what the service meant. Skip it.
  if [ "$_name" = "$_kv" ]; then
    continue
  fi
  # Probe in a subshell: bash treats a failed assignment -- a readonly name (UID, EUID,
  # PPID, SHELLOPTS) or an invalid identifier -- as a fatal error that kills the shell on
  # the spot, which `!` cannot catch and the EXIT trap above then reports as exit 0. The
  # subshell absorbs it, so a name we cannot pass fails the deploy loudly instead of
  # skipping the release task silently. Keep the subshell if this loop is ever reworked.
  if ! ( export "$_kv" ) 2>/dev/null; then
    echo "::error::release-task: bash will not export '$_name' from the environment of '$svc'"
    exit 1
  fi
  env_args+=(--env "$_name")
done < "$envfile"

# Resolved before anything is exported, so a PATH in the service environment cannot
# decide which binary runs.
docker_bin=$(command -v docker) \
  || { echo "::error::release-task: docker is not on PATH"; exit 1; }
cmd=("$docker_bin" run --rm "${env_args[@]}" --network "$network" \
  -v "$src:/usr/src/app" -w /usr/src/app "$image" "$@")

echo "release-task: running '$*' in a one-off container from $image"
# `export` writes into the shell's one namespace, the same one this script's own variables
# live in, so an entry named `image`, `src`, `network` or `envfile` would otherwise redirect
# the run -- or the trap's `rm`. Export only here, in a subshell, with the whole command
# already in the positional parameters, which `export` cannot touch. Last command, so its
# exit status is the script's: a failed migration fails the deploy. The `*=*` test below has
# to stay the exact complement of the skip in the loop above: docker silently DROPS an
# `--env NAME` whose name it cannot find in its own environment, so a divergence would hand
# the container a missing setting rather than an error.
(
  set -- "${cmd[@]}"
  while IFS= read -r -d '' _kv; do
    case "$_kv" in
      *=*) export "$_kv" ;;
    esac
  done < "$envfile"
  exec "$@"
)
