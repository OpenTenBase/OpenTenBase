# Docker Compose Quick Start

This directory contains a self-contained single-node OpenTenBase development
environment. It uses the official OpenTenBase `v5.0` x86_64 RPM and initializes a
centralized instance automatically.

> This environment is intended for local development and evaluation. It is not a
> highly available or production deployment.

The environment runs one container with one DN node. Centralized mode does not
start a separate GTM or coordinator, and all processes run on `127.0.0.1`, so it
does not require multiple machines or a multi-node runner.

## Prerequisites

- Docker Engine with Docker Compose v2
- An `x86_64` host or Docker Desktop with `linux/amd64` emulation
- At least 4 GB of memory available to Docker (8 GB recommended)
- About 10 GB of free disk space

## Start

From this directory, run one command:

```bash
docker compose up -d --build
```

The first build downloads the OpenTenBase RPM (about 147 MB), prepares the
container image, and initializes the cluster. Later starts reuse the image and
the `otb-install` / `otb-run` volumes.

Check readiness:

```bash
docker compose ps
docker compose logs -f opentenbase
```

The service is ready when its health status is `healthy`.

## Connect and test

Open `psql` inside the container:

```bash
docker compose exec opentenbase psql -h 127.0.0.1 -p 11000 -U opentenbase -d demo
```

Or connect from the host with a local PostgreSQL client:

```bash
psql -h 127.0.0.1 -p 11000 -U opentenbase -d demo
```

Run a basic check:

```sql
SELECT version();
SELECT * FROM quickstart_items;

CREATE TABLE quickstart_check (
    id integer PRIMARY KEY,
    value text
);
INSERT INTO quickstart_check VALUES (1, 'hello OpenTenBase');
SELECT * FROM quickstart_check;
DROP TABLE quickstart_check;
```

The sample `demo` database and `quickstart_items` table are created by
`entrypoint.sh` and `initdb/001_quickstart.sql` on the first start.

## Initialize your own database

Put additional `*.sql` files in `initdb/`. All scripts run once, in filename
order, against the `demo` database after the cluster becomes ready.

The scripts are skipped after the first successful run. To apply changed scripts
from scratch, remove the volumes and start again:

```bash
docker compose down -v
docker compose up -d --build
```

## Configuration

Copy `.env.example` to `.env` to change the defaults:

```bash
cp .env.example .env
```

| Variable | Default | Description |
| --- | --- | --- |
| `OTB_HOST_PORT` | `11000` | Host port mapped to the OpenTenBase node |
| `OPENTENBASE_VERSION` | `5.0` | OpenTenBase GitHub Release tag used by the image build |

If you change `OPENTENBASE_VERSION`, rebuild with `docker compose up -d --build`.

## How it works

`Dockerfile` downloads the official RPM from GitHub Releases, extracts it, and
creates the package archive expected by `opentenbase_ctl`. At container start,
`entrypoint.sh`:

1. starts a local SSH server required by `opentenbase_ctl`;
2. writes a centralized single-node `config.ini`;
3. runs `opentenbase_ctl install` and records success only after the command
   returns;
4. starts the node and waits for `pg_isready`;
5. creates the `demo` database, applies `initdb/*.sql`, and then marks the
   instance ready.

The `otb-run` volume keeps cluster data, while `otb-install` keeps the extracted
runtime. `docker compose down` preserves both volumes.

The health check requires both the readiness marker and a successful
`pg_isready` call, so `healthy` means initialization scripts have completed.
If `opentenbase_ctl install` fails, the entrypoint removes the partial
installation and exits instead of restarting with an invalid cluster.

The official v5.0 `opentenbase_ctl` still writes two legacy centralized-mode
GUCs that its own v5.0 server does not recognize. `scp-wrapper.sh` adapts the
generated `postgresql.conf.user` to the supported `is_centralized_mode` setting
before it is transferred during installation. It does not replace any database
binary or affect distributed deployments.

## Troubleshooting

**Port 11000 is already in use**

Set another host port and restart:

```bash
OTB_HOST_PORT=11001 docker compose up -d
```

**The image build cannot download the RPM**

Check access to `github.com` and the release URL shown in `Dockerfile`, then run
`docker compose build --no-cache`.

**The container is unhealthy**

Inspect initialization and database logs:

```bash
docker compose logs opentenbase
docker compose exec opentenbase tail -n 100 \
  /data/opentenbase/run/instance/opentenbase/dn0001/data/pg_ctl_start.log
```

**ARM64 hosts**

The published OpenTenBase RPM is `x86_64`. The Compose file requests
`linux/amd64`; Docker Desktop can emulate it on ARM64, but native ARM64 builds
are not supported by this example.
