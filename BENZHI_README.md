# dbproxy

dbproxy 是一个数据库访问中间件：客户端会话接入后解析 SQL，按表的分库分表
规则把请求路由到后端数据源，连接池管理物理连接；写走主库、读按延迟策略走
只读实例；跨分片事务由协调者做两阶段提交。

## 构建

```bash
./build_benzhi_docker.sh dbproxy linux/amd64
./build_benzhi_docker.sh dbproxy linux/arm64
```

## 运行

```bash
go run ./cmd/dbproxy
```

默认监听 127.0.0.1:18080，管理控制台位于 /console，健康检查位于 /healthz。

## 容器内验证

```bash
go build -mod=vendor ./...
go test -mod=vendor ./...
go vet -mod=vendor ./...
go run ./cmd/dbproxy
```

## 功能

- SQL 解析与执行计划缓存
- 分库分表路由（显式映射 + 散列回退）
- 后端连接池（获取、归还、重建）
- 读写分离（写主库、读从库、延迟感知回退主库）
- 跨分片两阶段事务协调与决断恢复
- 表元数据与 DDL 同步
- 浏览器管理控制台
