# Docker Compose 快速部署

本目录提供一套自包含的 OpenTenBase 单机开发环境。镜像构建时使用官方
OpenTenBase `v5.0` x86_64 RPM，容器首次启动时会自动初始化一个集中式实例。

> 本环境面向本地开发与功能体验，不适用于高可用或生产部署。

该环境只有一个容器和一个 DN 节点。集中式模式不会启动独立的 GTM 或协调节点，
所有进程都运行在 `127.0.0.1`，因此不需要多台机器，也不要求多节点测试环境。

## 环境要求

- Docker Engine 与 Docker Compose v2
- `x86_64` 主机，或支持 `linux/amd64` 模拟的 Docker Desktop
- Docker 至少可用 4 GB 内存（推荐 8 GB）
- 约 10 GB 可用磁盘空间

## 启动

在本目录执行一条命令：

```bash
docker compose up -d --build
```

首次构建会下载 OpenTenBase RPM（约 147 MB）、生成镜像并初始化集群。后续启动
会复用镜像以及 `otb-install`、`otb-run` 数据卷。

查看状态：

```bash
docker compose ps
docker compose logs -f opentenbase
```

健康状态变为 `healthy` 后即可连接。

## 连接与测试

在容器内打开 `psql`：

```bash
docker compose exec opentenbase psql -h 127.0.0.1 -p 11000 -U opentenbase -d demo
```

也可以在宿主机使用 PostgreSQL 客户端连接：

```bash
psql -h 127.0.0.1 -p 11000 -U opentenbase -d demo
```

基础验证：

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

`demo` 数据库和 `quickstart_items` 示例表由 `entrypoint.sh` 与
`initdb/001_quickstart.sql` 在首次启动时创建。

## 初始化自己的数据库

将额外的 `*.sql` 文件放入 `initdb/`。集群就绪后，所有脚本会按文件名顺序
对 `demo` 数据库执行一次。

首次成功执行后不会重复运行。如需从零重新执行脚本，请删除数据卷后重启：

```bash
docker compose down -v
docker compose up -d --build
```

## 配置

复制 `.env.example` 为 `.env` 可修改默认值：

```bash
cp .env.example .env
```

| 变量 | 默认值 | 说明 |
| --- | --- | --- |
| `OTB_HOST_PORT` | `11000` | 宿主机映射到 OpenTenBase 节点的端口 |
| `OPENTENBASE_VERSION` | `5.0` | 镜像构建使用的 OpenTenBase GitHub Release 标签 |

修改 `OPENTENBASE_VERSION` 后需要重新构建：
`docker compose up -d --build`。

## 实现说明

`Dockerfile` 从 GitHub Releases 下载官方 RPM，解包后生成 `opentenbase_ctl`
所需的软件包归档。容器启动时，`entrypoint.sh` 会：

1. 启动 `opentenbase_ctl` 所需的本地 SSH 服务；
2. 生成集中式单节点 `config.ini`；
3. 执行 `opentenbase_ctl install`，仅在命令成功返回后记录安装完成；
4. 启动节点并等待 `pg_isready`；
5. 创建 `demo` 数据库，执行 `initdb/*.sql`，然后标记实例就绪。

`otb-run` 数据卷保存集群数据，`otb-install` 数据卷保存解压后的运行环境。
`docker compose down` 会保留这两个数据卷。

健康检查同时要求就绪标记存在且 `pg_isready` 成功，因此状态变为 `healthy`
表示初始化脚本已经执行完毕。如果 `opentenbase_ctl install` 失败，入口脚本会
清理半成品目录并退出，不会带着无效集群反复重启。

官方 v5.0 的 `opentenbase_ctl` 仍会写入两个旧版集中式 GUC，而 v5.0 服务端
并不识别它们。`scp-wrapper.sh` 只会在安装期间改写工具生成的
`postgresql.conf.user`，将其转换为受支持的 `is_centralized_mode` 配置；不会
替换数据库二进制，也不影响分布式部署。

## 常见问题

**11000 端口已被占用**

改用其他宿主机端口：

```bash
OTB_HOST_PORT=11001 docker compose up -d
```

**构建镜像时无法下载 RPM**

确认可以访问 `github.com` 及 `Dockerfile` 中的 Release 地址，然后执行
`docker compose build --no-cache`。

**容器健康状态异常**

查看初始化日志和数据库日志：

```bash
docker compose logs opentenbase
docker compose exec opentenbase tail -n 100 \
  /data/opentenbase/run/instance/opentenbase/dn0001/data/pg_ctl_start.log
```

**ARM64 主机**

官方 OpenTenBase RPM 为 `x86_64`。Compose 文件指定了 `linux/amd64`，
Docker Desktop 可在 ARM64 上模拟运行，但本示例不支持原生 ARM64 构建。
