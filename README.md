# OpenTenBase

English · [简体中文](README_ZH.md)　|　[Website](https://www.opentenbase.org/) · [Releases](https://github.com/OpenTenBase/OpenTenBase/releases) · [Discussions](https://github.com/OpenTenBase/OpenTenBase/discussions)

OpenTenBase is an open source database project built on PostgreSQL. The project focuses on query optimization, transaction management, and distributed execution for hybrid transactional and analytical processing (HTAP).

Core development on `master` tracks PostgreSQL 18. The distributed database is maintained on `v5.0-release`. This separation lets contributors test changes to the core without deploying a cluster.

## Branches

| Branch | Scope | Documentation |
| --- | --- | --- |
| [`master`](https://github.com/OpenTenBase/OpenTenBase/tree/master) | PostgreSQL 18 core, extensions, regression tests, and documentation | [Build from source](https://www.postgresql.org/docs/18/installation.html) · [Run tests](https://www.postgresql.org/docs/18/regress-run.html) |
| [`v5.0-release`](https://github.com/OpenTenBase/OpenTenBase/tree/v5.0-release) | OpenTenBase 5.0 distributed database, including coordinators, data nodes, the global transaction manager (GTM), and cluster utilities | [Build](https://github.com/OpenTenBase/OpenTenBase/blob/v5.0-release/README.md#building) · [Deploy a cluster](https://github.com/OpenTenBase/OpenTenBase/blob/v5.0-release/README.md#installation) |

## OpenTenBase 5.0 distributed database

The `v5.0-release` branch preserves the source and history of the former `master`. When following the cluster setup guide, use this command to clone the distributed database.

```sh
git clone --branch v5.0-release https://github.com/OpenTenBase/OpenTenBase.git
```

## Building the PostgreSQL 18 core

A default clone checks out `master`, based on [PostgreSQL 18.7](https://github.com/postgres/postgres/tree/REL_18_7). The branch uses the upstream build system and regression tests.

After installing the [build dependencies](https://www.postgresql.org/docs/18/install-requirements.html), run the following commands as a non-root user.

```sh
git clone https://github.com/OpenTenBase/OpenTenBase.git
cd OpenTenBase
./configure
make -j4
make check
```

## Contributing

Create a topic branch from the branch you intend to change and select the same branch as the base of your pull request. For example, a planner fix that reproduces on `master` belongs there. A fix for query execution across data nodes belongs on `v5.0-release`.

Include the affected branch and commit, a reproducible example, and relevant test results in your [issue](https://github.com/OpenTenBase/OpenTenBase/issues) or pull request. See the [contribution guide](.github/CONTRIBUTING.md) for details.

OpenTenBase reviews pull requests in this repository. To propose a change to PostgreSQL itself, follow the [PostgreSQL contribution process](https://www.postgresql.org/developer/).

## Acknowledgments and licensing

OpenTenBase builds on the work of the PostgreSQL and Postgres-XL communities. See the [upstream README](README.postgresql.md) and [COPYRIGHT](COPYRIGHT) for PostgreSQL, and the [OpenTenBase 5.0 license](https://github.com/OpenTenBase/OpenTenBase/blob/v5.0-release/LICENSE.txt) for the distributed branch.
