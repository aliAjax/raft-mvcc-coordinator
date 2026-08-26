# Raft MVCC Coordinator

纯Go分布式协调数据库，面向服务发现、选主和配置协调。实现带校验和与分段的WAL、PreVote和多数派提交、revision化MVCC、比较事务、非阻塞watch、TTL租约/fencing token、成员联合配置模型以及可校验快照。REST数据面和gRPC数据面同时运行；`api/coordinator.proto`定义gRPC契约。

## 一致性边界

本实现只有经当前leader写入WAL并获得多数节点确认后才应用写入。单节点配置自动成为leader，适合开发；三节点配置通过HTTP Raft传输进行PreVote、投票、心跳和日志项复制。当前实现未包含完整冲突日志回退优化和生产级ReadIndex批处理，因此不会宣称等同成熟Raft实现。`GET`从本节点已应用revision读取；要求严格线性读的客户端应向`/v1/status`报告的leader发请求，并先确认`commit_index == last_applied`。

## 快速启动

需要Go 1.22或更高版本。主HTTP端口固定为`18331`。

```sh
go run ./cmd/server -config configs/local.yaml
curl http://127.0.0.1:18331/healthz
curl -H 'Authorization: Bearer development-token' -H 'Content-Type: application/json' \
  -d '{"key":"/services/api","value":"127.0.0.1:9000","idempotency_key":"example-1"}' \
  http://127.0.0.1:18331/v1/kv/put
```

gRPC默认监听`19331`，三节点依次使用19331、19332、19334。运行`go run ./cmd/grpc-smoke`可实际调用gRPC Put、Get和Status；gRPC同样要求Bearer元数据。运行时使用protobuf `Struct`承载字段，使服务无需提交生成代码，字段名称与`api/coordinator.proto`保持一致。

使用`scripts/start-local.sh`启动三个本地节点，节点端口为18331、18332和18334。`scripts/stop-local.sh`会关闭三个进程。Compose另外启动PostgreSQL保存运维审计、元数据镜像和幂等记录；Raft日志及MVCC状态不会写入PostgreSQL。

## API工作流

所有`/v1`端点要求`Authorization: Bearer development-token`。写请求必须带`idempotency_key`。范围读使用`POST /v1/kv/range`并提交`prefix`和可选历史`revision`。事务使用`if/then/else`，比较目标可为`value`或`revision`。watch为NDJSON流：

```sh
curl -N -H 'Authorization: Bearer development-token' \
  'http://127.0.0.1:18331/v1/watch?prefix=/services/&cursor=1'
```

watch订阅具有有界缓冲；慢消费者只会丢弃自身未消费事件，不阻塞Raft提交路径。客户端应保存最后revision并以cursor重连。租约由`/v1/lease/grant`创建，返回单调fencing token；put可带`lease_id`，过期或撤销时关联键被删除并发布watch事件。

## 快照与恢复

`POST /v1/snapshots`创建当前MVCC状态快照，`GET`列出元数据，`PUT`提交`{"id":"snapshot-..."}`安装。快照包含SHA-256和长度，文件先写临时路径再原子发布；校验失败文件移入`.corrupt`并记录原因。WAL记录使用CRC32C，启动时扫描所有段，损坏段同样隔离。

## 故障验收

1. 启动三节点，轮询三个`/v1/status`确定leader。
2. 向leader写入服务键并从其余节点范围读取，确认revision一致。
3. 停止leader，对剩余节点轮询直到新leader产生，再提交新写入。
4. 重启旧leader并确认WAL恢复。使用`POST /v1/fault`记录故障开关；网络分区可在本地用停止节点或容器网络断开复现。
5. 创建快照，写入后续键，再安装快照，确认revision和键空间恢复到快照版本。

当前故障端点只暴露受认证的节点故障状态，不会直接执行主机网络命令；验收脚本显式控制进程或Compose网络，避免服务取得危险宿主权限。

## 运维

`/healthz`只表示进程健康，`/readyz`要求本节点为leader或已发现leader，`/metrics`输出Prometheus文本。日志为`slog` JSON。配置接受简化YAML键值以及`COORD_NODE_ID`、`COORD_LISTEN`、`COORD_DATA_DIR`、`COORD_ADVERTISE_URL`、`COORD_PEERS`、`COORD_TOKEN`和`COORD_FSYNC`环境变量覆盖。

## 开发验证

```sh
gofmt -w .
go test ./...
go vet ./...
go build ./...
./scripts/smoke.sh
```

源码按consensus、logstore、mvcc、transaction、watch、lease、membership、snapshot、transport和platform领域拆分，核心依赖通过接口和构造函数注入。错误在基础设施边界使用`%w`包装，所有存储和传输操作传播`context.Context`。
