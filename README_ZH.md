# OpenTenBase

[English](README.md) · 简体中文　|　[官网](https://www.opentenbase.org/) · [版本发布](https://github.com/OpenTenBase/OpenTenBase/releases) · [技术讨论](https://github.com/OpenTenBase/OpenTenBase/discussions)

OpenTenBase 是基于 PostgreSQL 的开源数据库项目，专注于混合事务与分析处理（HTAP）场景下的查询优化、事务管理和分布式执行。

`master` 以 PostgreSQL 18 为基础，沿用上游的代码组织、构建方式和回归测试体系。OpenTenBase 分布式数据库由 `v5.0-release` 分支独立维护。开发者可以直接在主线上复现和验证通用内核问题，无需部署分布式集群。

## 代码分支

| 分支 | 维护范围 | 技术文档 |
| --- | --- | --- |
| [`master`](https://github.com/OpenTenBase/OpenTenBase/tree/master) | PostgreSQL 18 内核、扩展、回归测试与文档 | [源码构建](https://www.postgresql.org/docs/18/installation.html) · [回归测试](https://www.postgresql.org/docs/18/regress-run.html) |
| [`v5.0-release`](https://github.com/OpenTenBase/OpenTenBase/tree/v5.0-release) | OpenTenBase 5.0 分布式数据库，包括协调节点、数据节点、全局事务管理器（GTM）及集群管理工具 | [编译](https://github.com/OpenTenBase/OpenTenBase/blob/v5.0-release/README_ZH.md#构建) · [集群部署](https://github.com/OpenTenBase/OpenTenBase/blob/v5.0-release/README_ZH.md#安装) |

## OpenTenBase 5.0 分布式数据库

`v5.0-release` 分支保留了原 `master` 的分布式代码和提交历史。按集群部署指南获取源码时，请使用以下命令。

```sh
git clone --branch v5.0-release https://github.com/OpenTenBase/OpenTenBase.git
```

## 构建 PostgreSQL 18 内核

仓库默认检出 `master`，该分支的初始基线为 [PostgreSQL 18.7](https://github.com/postgres/postgres/tree/REL_18_7)。安装[构建依赖](https://www.postgresql.org/docs/18/install-requirements.html)后，使用普通用户执行以下命令完成编译和回归测试。

```sh
git clone https://github.com/OpenTenBase/OpenTenBase.git
cd OpenTenBase
./configure
make -j4
make check
```

## 参与贡献

请从待修改的分支创建开发分支，并将 Pull Request 提交至同一目标分支。例如，通用查询优化器的修复提交至 `master`，跨数据节点执行的修复提交至 `v5.0-release`。

提交 [Issue](https://github.com/OpenTenBase/OpenTenBase/issues) 或 Pull Request 时，请注明受影响的分支和提交号，并附上复现步骤及相关测试结果。详见[贡献指南](.github/CONTRIBUTING.md#中文)。

本仓库的 Pull Request 由 OpenTenBase 社区评审。如需向 PostgreSQL 上游提交补丁，请参阅 [PostgreSQL 开发者指南](https://www.postgresql.org/developer/)。

## 致谢与许可

OpenTenBase 基于 PostgreSQL 和 Postgres-XL 社区的工作成果发展而来。PostgreSQL 的项目说明与许可条款见[上游 README](README.postgresql.md) 和 [COPYRIGHT](COPYRIGHT)。分布式版本的许可条款见 [OpenTenBase 5.0 许可证](https://github.com/OpenTenBase/OpenTenBase/blob/v5.0-release/LICENSE.txt)。
