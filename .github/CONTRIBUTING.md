# Contributing to OpenTenBase

[中文](#中文)

## Choosing a base branch

Start your work from the branch that contains the affected code. Use that branch as the base of your pull request.

- **`master`** covers the PostgreSQL 18 core, extensions, tests, and documentation.
- **`v5.0-release`** covers the OpenTenBase 5.0 distributed database and cluster tools. If you started on the former `master`, continue your work against `v5.0-release`.

For changes that apply to both branches, describe how you tested each version and link the related pull requests.

## Reporting and testing changes

1. Search [existing issues](https://github.com/OpenTenBase/OpenTenBase/issues). For a new report, include the branch, commit, platform, and a minimal reproducer with expected and actual results. For distributed queries, include the cluster topology and data distribution.
2. In your pull request, explain the cause of the problem and the effect of the change. Include regression coverage for behavior changes. For performance work, provide the workload and comparable measurements before and after the change.
3. List the tests you ran and their results. See the [core build instructions](../README.md#building-the-postgresql-18-core) or the [distributed build guide](https://github.com/OpenTenBase/OpenTenBase/blob/v5.0-release/README.md#building).

To submit a patch upstream, follow the [PostgreSQL developer guide](https://www.postgresql.org/developer/).

## 中文

请从包含相关代码的分支开始开发，并将 Pull Request 提交至该分支。

- **`master`** 维护 PostgreSQL 18 内核、扩展、测试及文档。
- **`v5.0-release`** 维护 OpenTenBase 5.0 分布式数据库和集群工具。基于原 `master` 开始的分布式开发，请在该分支上继续。

若改动同时适用于两条分支，请说明各自的验证结果，并关联对应的 Pull Request。

1. 提交前请检索[已有 Issue](https://github.com/OpenTenBase/OpenTenBase/issues)。报告问题时，请提供分支、提交号、运行平台、最小复现用例、预期结果和实际结果。涉及分布式查询时，请补充集群拓扑和数据分布方式。
2. 在 Pull Request 中说明问题原因和改动影响。行为变更请补充回归用例，性能优化请给出测试负载和相同条件下的优化前后数据。
3. 列出已执行的测试和结果。构建步骤见[主线编译说明](../README_ZH.md#构建-postgresql-18-内核)或[分布式版本编译指南](https://github.com/OpenTenBase/OpenTenBase/blob/v5.0-release/README_ZH.md#构建)。

向 PostgreSQL 上游提交补丁时，请遵循 [PostgreSQL 开发者指南](https://www.postgresql.org/developer/)。
