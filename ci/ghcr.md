# Deploy job-scheduler from GitHub Container Registry

The **Publish scheduler images** workflow tests and builds three `linux/amd64`
images for the Intel Momo VM. It publishes the API, coordinator and worker to
`ghcr.io/tarashor/job-scheduler-{api,coordinator,worker}` under the full commit
SHA. Use the SHA of a successful workflow run for all three images.

In GitHub, verify that each package has **Private** visibility. Keep access
independent from the public source repository by clearing **Inherit access from
repository** if it is enabled. Under **Manage Actions access**, grant the source
repository **Write** so the workflow can publish using its `GITHUB_TOKEN`.

## First deployment on Ubuntu

Install Docker Engine and the Compose plugin (Compose 2.24.4 or newer).
Copy `docker-compose.yml`, `ci/compose.ghcr.yml` and
`docker/api-proxy.conf` from the published commit into a deployment directory
on Ubuntu, keeping their relative paths. Then run the following there in Bash.

Set `SCHEDULER_IMAGE_TAG` to the full commit SHA, and create the environment
file once. Keep the same database password on later deployments because
PostgreSQL initializes its credentials when the volume is first created.

```bash
umask 077
if [ ! -e deploy.env ]; then
  printf 'SCHEDULER_IMAGE_TAG=%s\nSCHEDULER_DB_PASSWORD=%s\n' \
    'REPLACE_WITH_PUBLISHED_COMMIT_SHA' "$(openssl rand -hex 32)" > deploy.env
fi
```

Sign in on Ubuntu using the GitHub account that has package read access and
a classic personal access token with only `read:packages`. Enter the token at
Docker's password prompt.

```bash
sudo docker login ghcr.io -u tarashor
sudo docker compose --env-file deploy.env -f docker-compose.yml -f ci/compose.ghcr.yml pull
sudo docker compose --env-file deploy.env -f docker-compose.yml -f ci/compose.ghcr.yml \
  up -d --no-build --pull never --wait --wait-timeout 120
curl -fsS --retry 20 --retry-delay 2 --retry-all-errors --max-time 5 http://127.0.0.1:8080/api/health
```

To update or roll back, change only `SCHEDULER_IMAGE_TAG` to a SHA from a
successful workflow run and repeat the pull, start and health check. The stack
starts one worker by default. To run a second, add `--profile extra-worker`
to the Compose commands.

The API binds to the Ubuntu loopback address. From the main Mac, open
`ssh -N -L 127.0.0.1:18080:127.0.0.1:8080 -p 2222 ubuntu@192.168.1.111` and
visit `http://127.0.0.1:18080/`. The dashboard supports task execution, so
access stays behind SSH until an authenticated proxy is configured.
