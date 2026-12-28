# Kafka 消息架构与切换

| 场景 | Kafka 主题 | 失败处理 |
| --- | --- | --- |
| 订单超时 | `homestay.order.timeout` | 消息未到期时保留消费位点，到期后重查订单状态。定时扫描继续补偿未送达或延迟消费的订单。 |
| 批量发券 | `homestay.coupon.batch` | 消费异常后间隔 60 秒重试，最多三次，耗尽转入死信主题。已存发券任务和明细继续用于进度查询和补发。 |
| 通知推送 | `homestay.notification.push` | 消费异常后间隔 60 秒重试，最多三次，耗尽转入死信主题。通知中心仍从数据库读取。 |

订单消息在业务事务提交后发布，包含订单 ID、期望状态和到期时间。Kafka 监听器用 `nack(Duration)` 等待到期，等待期间继续轮询以维持消费组会话。同分区中排在后面的消息可能一起等待，定时扫描仍独立运行。批量发券和通知采用 Spring Kafka 的非阻塞重试主题，重试消息可能晚于后续正常消息到达。

## 本地启动

`docker compose up -d kafka` 启动 Kafka 单节点开发环境。本机运行后端时使用 `localhost:9092`。两个 Compose 文件中的后端默认使用容器地址 `kafka:29092`。部署文件中的 Kafka 端口仅在容器网络内可用。

本地暂时没有 Kafka 时，把 `order.timeout.mq-enabled`、`coupon.batch.mq-enabled`、`notification.push.mq-enabled` 都设为 `false`。订单继续由定时扫描兜底，发券沿用本地执行路径，通知仍可在通知中心查询。

## 已有部署切换

安排维护窗口，停止接收新业务请求，并在旧版本仍运行时确认发券与通知队列已经处理完。尚未到期的旧订单消息留给新版本的数据库扫描。保留原 RabbitMQ 容器和数据卷用于回退，旧队列里的消息不会自动复制到 Kafka。

更新代码后执行 `docker compose -f docker-compose.prod.yml up -d --build`。等待 Kafka 和后端健康后，验证一笔超时订单、一个发券任务和一条用户通知。确认旧队列无需保留后，再单独下线旧 RabbitMQ。数据库和 Redis 的数据卷无需迁移。
