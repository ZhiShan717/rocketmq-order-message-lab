# RocketMQ 订单消息作业

源码仓库：https://github.com/ZhiShan717/rocketmq-order-message-lab

## 本次实测结果

2026 年 11 月 28 日在本机 WSL Ubuntu、JDK 21 和已有 RocketMQ 5.3.2 上完成真实验证。

- Maven 打包成功，10 项 JUnit 测试通过，失败和错误均为 0。
- 延迟级别 4 对应 30 秒。未支付订单在 30945ms 时由 UNPAID 改为 CANCELLED；已支付订单在 30400ms 收到延迟消息，仍为 PAID。两单在 10 秒时均未收到检查消息。
- 三个订单并发发送；A、B、C 分别进入队列 0、3、2，各单实际收到 CREATE、PAY、SHIP，offset 都为 0、1、2。原始日志中 A/B 交错但各自有序。
- `截图/题一延迟取消`、`截图/题二顺序消息`、`截图/编译与测试` 保存真实本地控制台原图，同名 TXT 是完整可复制文字。`截图文字汇总.txt` 汇总所有截图文字。
- `验证日志` 保留真实应用日志、两个验证脚本输出、结构化结果及 JUnit 汇总；整体 Word 报告和提交 ZIP 另作平台附件。

在本机复现时，若 Maven 的全局设置包含 Windows 路径，请使用所附设置文件覆盖用户与全局配置，避免 WSL 错用 Windows 本地仓库路径：

```bash
export MAVEN_BIN=/mnt/d/maven/apache-maven-3.9.9-bin/apache-maven-3.9.9/bin/mvn
export MAVEN_SETTINGS="$PWD/scripts/maven-settings.xml"
export MAVEN_LOCAL_REPO=/tmp/rocketmq-order-maven
bash scripts/run.sh
```

本次实测使用的独立 Topic 是 `OrderDelayLab20261128_R1` 和 `OrderSequenceLab20261128_R1`，运行 ID 为 `20261128_R1`。复现时请使用 README 后文命令生成新的 Topic、组和订单 ID。

实现两项练习：下单发送 30 秒级别的延迟消息，消费时仅取消未支付订单；按 orderId 发送创建、支付、发货消息，消费端使用 ORDERLY，并输出真实消费顺序。

项目使用 Java 21、Spring Boot 2.7.18、官方 `rocketmq-spring-boot-starter:2.3.4`、JdbcTemplate 与 H2。官方 Starter 2.3.4 的父 POM 使用 Boot 2.7.18 与 RocketMQ Client 5.3.2，本实验服务端为 RocketMQ 5.3.2。项目不修改之前的 RocketMQ Compose 部署。

## 实现对应

| 要求 | 实现位置 |
| --- | --- |
| 下单发送延迟消息 | `OrderService.create`、`DelayOrderProducer.send` |
| 消费后查订单、未支付才取消 | `DelayOrderConsumer.onMessage`、`OrderRepository.cancelIfUnpaid` |
| orderId 作为 hashKey | `OrderlyOrderProducer.sendDemo` 的 `syncSendOrderly(..., orderId, 5000)` |
| ORDERLY 消费 | `OrderlyOrderConsumer` 上的 `consumeMode = ConsumeMode.ORDERLY` |
| 实际到达顺序与队列证据 | `ORDERLY_RECEIVED` 日志、`SequenceTracker` 和查询接口 |

### 题目一：30 秒超时取消

下单先向真实 H2 表 `lab_order` 插入 `UNPAID` 订单，再调用：

```java
template.syncSend(topic, MessageBuilder.withPayload(payload).build(), 5000, 4);
```

最后一个参数是延迟级别，5000 是发送超时毫秒数。Broker 默认级别为 `1s 5s 10s 30s ...`，级别 4 对应 30 秒。本次环境也核对该 Broker 配置；若自定义过 `messageDelayLevel`，必须重新核对。30 秒是消息投递延迟级别，繁忙时实际收到可能更晚，以消费日志的 `elapsedMs` 为准。

消费者用 `MessageExt` 取得真实消息体、queueId 和 queueOffset，读取订单状态用于记录，再执行条件更新：

```sql
UPDATE lab_order
SET status = 'CANCELLED', updated_at = CURRENT_TIMESTAMP
WHERE order_id = ? AND status = 'UNPAID'
```

状态条件与取消操作在同一条 SQL 内原子执行。支付操作同样仅允许 `UNPAID → PAID`，所以即使支付与取消并发，也只有其中一次条件更新能成功。`PAID` 不会被延迟取消覆盖，重复取消不会再次修改状态，已取消订单不能再支付。

`DELAY_RECEIVED` 打印 orderId、实际经过毫秒数、before/after、是否取消及队列信息；HTTP 消费回执只在真实 MQ 消费发生后才存在。

### 题目二：同订单创建 → 支付 → 发货

每个演示请求在本线程依次同步发送 `CREATE(seq=1)`、`PAY(seq=2)`、`SHIP(seq=3)`，三次均把同一个 orderId 作为 hashKey，使同订单选择同一队列。多个不同订单的 HTTP 请求可以并发、相互交错。原子集合阻止当前进程重复发起相同 orderId 的演示。

`OrderlyOrderConsumer` 明确使用 `ConsumeMode.ORDERLY`。`SequenceTracker` 按订单保存独立列表，消息到达时检查下一个 seq、事件名称、相同 queueId 与递增 queueOffset，然后追加。它从不对列表按 seq、时间或 offset 排序。乱序会抛异常，不能通过排序变成成功结果。同一业务步骤的重复投递不会重复应用；每次实际接收仍打印 `ORDERLY_RECEIVED`，`accepted=false` 表示该步骤已记录。

顺序保证范围为同订单所在队列；不同订单之间没有全局先后要求。演示期间应保持 Topic 队列拓扑稳定。同一个 orderId 的发送步骤由一个请求按顺序发起，不能由多个互不协调的生产者任意并发发送后期待 MQ 推断业务顺序。

## 环境变量与隔离

| 变量 | 默认值 |
| --- | --- |
| `SERVER_PORT` | `18081` |
| `MQ_NAMESRV` | `172.30.82.11:9876` |
| `MQ_DELAY_TOPIC` | `OrderDelayLab20261128` |
| `MQ_SEQUENCE_TOPIC` | `OrderSequenceLab20261128` |
| `MQ_PRODUCER_GROUP` | `OrderProducer20261128_<随机 UUID>` |
| `MQ_DELAY_GROUP` | `OrderDelayConsumer20261128_<随机 UUID>` |
| `MQ_SEQUENCE_GROUP` | `OrderSequenceConsumer20261128_<随机 UUID>` |

默认端口避开旧 Dashboard 的 18080。运行环境必须能访问 NameServer 返回的 Broker 地址 `172.30.82.12:10911`，只连通 NameServer 仍不足以收发消息。可在已有 Docker 网络可达的 WSL 环境运行；其他环境应选择真实可达的部署拓扑。

消费者对新消费组采用 `CONSUME_FROM_FIRST_OFFSET`，避免启动后的首次队列分配尚未完成时跳过新发送的消息。为排除历史消息干扰，每次完整实测建议给两个 Topic 加相同的本次运行后缀，使用新的 orderId。只创建本实验自己的 Topic，不清理或修改其他 Topic。

## 构建与启动

```bash
export JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64
export PATH="$JAVA_HOME/bin:$PATH"
run_id="$(date +%Y%m%d%H%M%S)"
export MQ_NAMESRV=172.30.82.11:9876
export MQ_DELAY_TOPIC="OrderDelayLab20261128_${run_id}"
export MQ_SEQUENCE_TOPIC="OrderSequenceLab20261128_${run_id}"
export MQ_DELAY_GROUP="OrderDelayConsumer_${run_id}"
export MQ_SEQUENCE_GROUP="OrderSequenceConsumer_${run_id}"
bash scripts/run.sh
```

`scripts/run.sh` 先运行 `mvn -B package`，再以前台 Java 进程启动 `target/app.jar`。默认 JDK 路径为上述 WSL JDK 21；`JAVA_HOME` 和 `MAVEN_BIN` 均可覆盖，例如将 `MAVEN_BIN` 指定为 Maven 的绝对路径。可向脚本传 Spring Boot 命令行参数。也可手工运行 `mvn -B verify`，然后 `java -jar target/app.jar`。

Topic 应由有权限的环境为本实验创建；实验 Broker 开启自动创建 Topic 时也可在首次发送时创建。应用不需要管理员身份修改已有 Topic。

## HTTP 接口

| 方法 | 地址 | 作用 |
| --- | --- | --- |
| GET | `/api/health` | HTTP 应用存活检查；不等同于 MQ 收发证明 |
| POST | `/api/orders/{id}` | 写入 UNPAID 订单，并发送 30 秒延迟消息 |
| POST | `/api/orders/{id}/pay` | 条件支付，已支付时幂等返回 PAID |
| GET | `/api/orders/{id}` | 查询真实 H2 订单状态 |
| GET | `/api/delay/{id}` | 实际延迟消费回执，尚未收到时 404 |
| POST | `/api/sequence/{id}/demo` | 依次同步发送三个状态事件，返回实际发送回执 |
| GET | `/api/sequence/{id}` | 实际已接收列表及是否完成；尚未收到时为空列表 |

### 延迟取消验证

在另一个终端执行，下列 ID 在当前应用进程中应尚未使用：

```bash
base=http://127.0.0.1:18081
curl --noproxy '*' "$base/api/health"
curl --noproxy '*' -X POST "$base/api/orders/unpaid-demo"
curl --noproxy '*' -X POST "$base/api/orders/paid-demo"
curl --noproxy '*' -X POST "$base/api/orders/paid-demo/pay"
sleep 10
curl --noproxy '*' "$base/api/orders/unpaid-demo"
curl --noproxy '*' "$base/api/orders/paid-demo"
sleep 25
curl --noproxy '*' "$base/api/orders/unpaid-demo"
curl --noproxy '*' "$base/api/orders/paid-demo"
curl --noproxy '*' "$base/api/delay/unpaid-demo"
curl --noproxy '*' "$base/api/delay/paid-demo"
```

10 秒时未支付订单应仍为 UNPAID；收到延迟消息后变为 CANCELLED。立即支付的订单保持 PAID，消费回执的 cancelled 为 false。如果 35 秒时消费尚未完成，应继续等实际回执，并保留 `DELAY_RECEIVED` 原始日志；不手工调用取消操作替代 MQ 消费。

### 顺序验证

```bash
curl --noproxy '*' -X POST "$base/api/sequence/sequence-A/demo"
curl --noproxy '*' "$base/api/sequence/sequence-A"
```

消费是异步的，必要时重复 GET，直至 complete 为 true。核对真实日志中同一 orderId 的 seq 为 1、2、3，事件为 CREATE、PAY、SHIP，queueId 相同，queueOffset 递增。还可并发提交不同订单：

```bash
curl --noproxy '*' -X POST "$base/api/sequence/sequence-B/demo" &
curl --noproxy '*' -X POST "$base/api/sequence/sequence-C/demo" &
wait
curl --noproxy '*' "$base/api/sequence/sequence-B"
curl --noproxy '*' "$base/api/sequence/sequence-C"
```

最终截图与可复制文字应来自上述真实运行，保存到项目后与源码一起提交 Git。

## 测试与范围

`mvn test` 包含 10 项测试：4 项真实 H2 状态条件更新、重复消费幂等、支付保护与两线程支付/取消竞争；5 项消费顺序记录、订单隔离、乱序拒绝、重复步骤与队列/offset 校验；1 项真实 Jackson 消息 JSON 往返。它们不连接 MQ，测试结果只证明核心逻辑，真实 MQ 收发另用上述接口与消费日志验证，没有用 mock 结果冒充 MQ 实测。

H2 是真实的进程内关系数据库，应用退出后数据不保留；顺序接收列表也位于当前进程内。订单插入与 MQ 发送是两个独立操作，没有实现分布式事务：发送失败时已创建的订单不会自动获得延迟保障。本项目用于题目要求的行为演示，不宣称生产系统的持久幂等或最终一致性保障。演示发送失败后应检查日志并换新 orderId 重试。

## 官方 API 参考

- [RocketMQ Spring 2.3.4 版本依赖](https://github.com/apache/rocketmq-spring/blob/rocketmq-spring-all-2.3.4/rocketmq-spring-boot-parent/pom.xml)
- [RocketMQTemplate：syncSend 与 syncSendOrderly](https://github.com/apache/rocketmq-spring/blob/rocketmq-spring-all-2.3.4/rocketmq-spring-boot/src/main/java/org/apache/rocketmq/spring/core/RocketMQTemplate.java)
- [RocketMQMessageListener 的 ConsumeMode](https://github.com/apache/rocketmq-spring/blob/rocketmq-spring-all-2.3.4/rocketmq-spring-boot/src/main/java/org/apache/rocketmq/spring/annotation/RocketMQMessageListener.java)
- [RocketMQ 5.3.2 默认延迟级别](https://github.com/apache/rocketmq/blob/rocketmq-all-5.3.2/store/src/main/java/org/apache/rocketmq/store/config/MessageStoreConfig.java)
