# node3 Docker 部署

本目录在 SSH 别名 `node3` 上部署以下组件：

- Debezium Kafka Connect `3.6.1.Final`
- Confluent Elasticsearch Sink Connector `15.1.3`
- Elasticsearch `8.19.20`

现有 Kafka `4.3.1` 和 PostgreSQL `18.6` 继续由 node3 宿主机管理。脚本不会安装第二套 Kafka 或 PostgreSQL，也不会删除 Elasticsearch 数据卷。

Elasticsearch 9.x 不是当前 Sink Connector 明确验证的兼容路径。本部署选择最新 Elasticsearch 8.x 补丁版。Kibana 不参与 CDC，且 node3 的可用内存有限，因此本部署不启动 Kibana。

## 安全边界

- Elasticsearch 与 Kafka Connect 只绑定 `127.0.0.1`。
- Kafka Connect 使用独立 SCRAM 用户 `cdc-connect` 和前缀 ACL。
- Kafka 连接使用现有 `SASL_SSL` listener，并校验现有 CA 与 broker IP SAN。
- Debezium 使用现有 `replicator` 角色；脚本只授予六张目标表的 `SELECT` 权限。
- Elasticsearch Sink 使用独立 ES 用户 `cdc_sink`。
- 运行时密码只保存在 node3 的 `/home/docker/ecommerce-cdc/secrets/`。ES bootstrap 密码使用 `0400 1000:0`，Connect 只读文件使用 `0440 root:root`。上级目录仅允许 root 与 root 组访问，仓库忽略该目录。
- 脚本不会执行 `rm -rf` 清理数据目录，也不会使用 `chmod 777`。

## 部署

首次部署前，在 node3 创建应用数据库测试凭据。不要把密码写入仓库：

```bash
ssh node3 'install -d -m 0750 /home/docker/ecommerce-cdc/secrets && \
  umask 077 && printf "username=app\\npassword=%s\\n" "<APP_DB_PASSWORD>" \
  > /home/docker/ecommerce-cdc/secrets/app.properties'
```

随后从本仓库执行：

```bash
./deploy/docker-node3/deploy.sh
```

`deploy.sh` 将非敏感文件同步到 `/home/docker/ecommerce-cdc/`。远端 `install.sh` 随后执行以下操作：

1. 检查 Docker、内存、端口、Kafka CLI、CA 和 PostgreSQL。
2. 下载 Elasticsearch Sink 插件，并校验 SHA-512。
3. 生成 Kafka 与 Elasticsearch 专用密码。
4. 创建 Kafka SCRAM 用户、内部 Topic、业务 Topic 和 ACL。
5. 创建 PostgreSQL publication，并授予最小读取权限。
6. 启动 Elasticsearch 与 Kafka Connect。
7. 创建版本化索引、写 alias 和 ES Sink 用户。
8. 注册 Sink Connector，再注册 Debezium Source Connector。

## 验证

安装完成后运行：

```bash
ssh node3 '/home/docker/ecommerce-cdc/test.sh'
```

测试覆盖：

- 六张表的首次快照数量收敛；
- bigint 主键保持精确；
- INSERT 和 UPDATE 同步；
- 快速连续 UPDATE 后 DELETE 的最终顺序；
- PostgreSQL DELETE 删除 ES 文档；
- Connect 停机期间的事务在重启后从 replication slot 与 Kafka offsets 恢复；
- Source 和 Sink task 保持 `RUNNING`。

测试会短暂停止一次 Connect，并短暂写入 `products.sale_detail` 的保留大整数 ID。脚本在退出时恢复 Connect 并删除测试行。

## 运维

```bash
ssh node3 'cd /home/docker/ecommerce-cdc && docker compose ps'
ssh node3 'cd /home/docker/ecommerce-cdc && docker compose logs --tail=200 connect'
ssh node3 'cd /home/docker/ecommerce-cdc && docker compose logs --tail=200 elasticsearch'
ssh node3 'curl -fsS http://127.0.0.1:8083/connectors'
```

停止容器但保留数据：

```bash
ssh node3 'cd /home/docker/ecommerce-cdc && docker compose down'
```

不要执行 `docker compose down -v`。`-v` 会删除 Elasticsearch 数据卷。
