# object-event-load

Event-driven object storage ingestion framework that converts cloud object events into Apache Doris Load jobs across multiple cloud providers.

`object-event-load` 用于监听对象存储中的新增文件事件，自动向 Apache Doris 提交对象存储导入任务，并记录任务状态，便于后续检测失败任务和补数。

当前已支持：

| Provider | Object Storage | Event Runtime | Secret Store | Task Store |
|---|---|---|---|---|
| AWS | S3 | Lambda | Secrets Manager | DynamoDB |
| Alibaba Cloud | OSS | Function Compute | KMS 凭据管家 | Tablestore |
| Google Cloud | Cloud Storage | Cloud Run functions | Secret Manager | Firestore |

后续接入腾讯云 COS、华为云 OBS 或其他对象存储时，只需要新增 provider adapter，不需要复制 Doris Load 核心逻辑。

## 1. 工作流程

```text
ObjectCreated / ObjectFinalized event
        |
        v
Cloud function provider adapter
        |
        | normalize cloud event
        v
core ObjectCreatedEvent
        |
        | read Doris and object storage config from secret store
        v
Doris FE MySQL protocol
        |
        | submit LOAD LABEL ... WITH S3
        v
Doris backend reads object storage directly
        |
        v
Task store records label, object URI, status, error
        ^
        |
External scheduler runs scripts/check_load_status.py
```

函数不下载、不解析、不转发文件内容。函数只做三件事：

1. 接收云厂商对象创建事件。
2. 提交 Doris Load。
3. 记录任务元数据。

Doris BE 负责从对象存储读取文件并写入目标表。

## 2. 设计原则

- 多云解耦：`src/core` 不依赖任何云厂商 SDK。
- Provider 适配：每个云只实现事件解析、密钥读取、任务表、函数入口。
- 幂等提交：使用 `sha256(bucket + key + object_identity)` 生成 Doris label，重复事件会落到同一个 label。
- 可追踪：每次提交都会记录 `label`、`bucket`、`object_key`、`object_uri`、`status`、`last_error`。
- 可补数：失败任务会保留原始对象路径，便于人工或调度系统重新导入。
- 状态检测独立：状态检测不绑定云函数，由外部调度定时运行。

## 3. 项目结构

```text
.
├── README.md
├── template.yaml                    # AWS SAM template
├── samconfig.example.toml           # sanitized SAM config example
├── requirements.txt                 # AWS Lambda runtime deps
├── requirements-aliyun.txt          # Alibaba Cloud deps
├── requirements-gcp.txt             # GCP deps
├── requirements-dev.txt             # local test deps
├── samples
│   ├── secret.json
│   ├── s3-event.json
│   ├── aliyun-oss-event.json
│   └── gcp-storage-event.json
├── scripts
│   ├── check_load_status.py
│   └── print_sql_from_event.py
├── src
│   ├── core
│   │   ├── config.py
│   │   ├── doris.py
│   │   ├── events.py
│   │   ├── labels.py
│   │   ├── models.py
│   │   ├── processor.py
│   │   └── status_checker.py
│   ├── providers
│   │   ├── aws
│   │   ├── aliyun
│   │   └── gcp
│   ├── common.py                    # AWS-compatible legacy entry
│   ├── submit_handler.py            # AWS-compatible Lambda handler
│   ├── aliyun_handler.py            # Alibaba Cloud FC handler wrapper
│   ├── main.py                      # GCP Cloud Run functions handler wrapper
│   ├── task_store.py                # AWS-compatible DynamoDB facade
│   └── status_checker.py            # AWS-compatible status checker
└── tests
    └── test_lambda_function.py
```

## 4. 通用配置

三个 provider 使用同一份 secret JSON 结构。

```json
{
  "doris": {
    "host": "doris-fe.example.com",
    "port": 9030,
    "user": "load_user",
    "password": "replace-me",
    "database": "logs",
    "table": "raw_s3_logs"
  },
  "s3": {
    "provider": "S3",
    "region": "us-east-1",
    "endpoint": "s3.us-east-1.amazonaws.com",
    "access_key": "replace-me",
    "secret_key": "replace-me",
    "uri_scheme": "s3"
  },
  "load": {
    "format": "CSV",
    "column_separator": ",",
    "line_delimiter": "\\n",
    "columns": ["log_time", "level", "message"],
    "timeout": "3600",
    "max_filter_ratio": "0.01"
  }
}
```

说明：

- `doris.host` 和 `doris.port` 是 Doris FE MySQL 协议地址，通常端口为 `9030`。
- `s3` 字段表示 Doris `WITH S3` 的对象存储访问配置，不只限于 AWS S3。
- OSS、GCS 等对象存储建议优先使用 S3 兼容访问方式，并先用目标 Doris 版本做连通性验证。
- `access_key` 和 `secret_key` 是 Doris BE 读取对象存储使用的凭据，不是函数读取 secret store 的凭据。
- `load.columns` 必须与目标表导入列顺序匹配。

## 5. Doris 前置条件

准备一个可访问的 Doris FE，以及一个具备导入权限的用户。

```sql
CREATE DATABASE IF NOT EXISTS logs;

CREATE TABLE IF NOT EXISTS logs.raw_s3_logs
(
    log_time DATETIME,
    level VARCHAR(32),
    message STRING
)
DUPLICATE KEY(log_time, level)
DISTRIBUTED BY HASH(level) BUCKETS 8
PROPERTIES
(
    "replication_num" = "3"
);

CREATE USER 'load_user' IDENTIFIED BY 'replace-me';
GRANT LOAD_PRIV ON logs.* TO 'load_user';
GRANT SELECT_PRIV ON logs.* TO 'load_user';
```

网络要求：

- 云函数运行环境必须能访问 Doris FE `9030`。
- Doris BE 必须能访问对象存储 endpoint。
- 如果 Doris 有公网白名单，建议给云函数配置固定出口 IP。
- 如果 Doris 和对象存储在同一云同一 VPC，优先使用对应云的内网 endpoint。

## 6. Provider 使用入口

### 6.1 AWS

AWS provider 使用：

```text
S3 ObjectCreated -> Lambda -> Secrets Manager -> Doris Load -> DynamoDB
```

函数 handler：

```text
submit_handler.handler
```

准备本地工具：

```bash
aws --version
sam --version
python3 --version
```

准备参数：

```bash
export AWS_REGION=us-east-1
export STACK_NAME=object-event-load
export SECRET_ID=prod/doris/object-event-load
export S3_BUCKET=<your-s3-bucket>
export S3_PREFIX=logs/
export S3_SUFFIX=.csv
export LOAD_TASK_TABLE=<sam-output-load-task-table>
```

准备 AWS 资源：

1. 创建 S3 bucket，或使用已有 bucket。
2. 创建一个供 Doris BE 读取 S3 的 IAM access key，权限限制到目标 bucket/prefix。
3. 在 Secrets Manager 中创建 `SECRET_ID`，内容使用第 4 节的通用 secret JSON。
4. 复制 AWS Parameters and Secrets Lambda Extension 的当前 region Layer ARN。
5. 确保 Lambda 可以访问 Doris FE `9030`。

部署 Lambda 和 DynamoDB：

```bash
cp samconfig.example.toml samconfig.toml
```

修改 `samconfig.toml` 中的：

```text
stack_name
region
SecretId
ParametersAndSecretsLayerArn
KeyPrefix
KeySuffix
```

然后部署：

```bash
sam build
sam deploy --guided
```

从 SAM 输出中获取：

```bash
aws cloudformation describe-stacks \
  --region "$AWS_REGION" \
  --stack-name "$STACK_NAME" \
  --query 'Stacks[0].Outputs'
```

给 S3 bucket 配置 ObjectCreated 事件，目标选择 SAM 部署出的 Lambda。事件过滤建议同时配置：

```text
prefix = logs/
suffix = .csv
```

主要环境变量：

```text
SECRET_ID                         # AWS Secrets Manager secret name
LOAD_TASK_TABLE                   # DynamoDB task table
KEY_PREFIX                        # object key prefix filter
KEY_SUFFIX                        # object key suffix filter
PARAMETERS_SECRETS_EXTENSION_*    # AWS Parameters and Secrets Lambda Extension
```

状态检测：

```bash
.venv/bin/python scripts/check_load_status.py \
  --provider aws \
  --secret-id "$SECRET_ID" \
  --task-table "$LOAD_TASK_TABLE" \
  --allow-boto3-secret-fallback
```

验证：

```bash
aws s3 cp ./sample.csv "s3://$S3_BUCKET/$S3_PREFIX/sample.csv"
aws logs tail "/aws/lambda/<function-name>" --region "$AWS_REGION" --since 10m
```

看到 `Submitted Doris S3 Load label=...` 表示函数已成功提交 Doris Load。最终入库结果以 Doris `SHOW LOAD WHERE Label = ...` 或状态检测脚本为准。

### 6.2 Alibaba Cloud

Alibaba Cloud provider 使用：

```text
OSS ObjectCreated -> Function Compute -> KMS 凭据管家 -> Doris Load -> Tablestore
```

函数 handler：

```text
aliyun_handler.handler
```

准备本地工具：

```bash
python3 --version
```

如果使用 Serverless Devs 或阿里云 CLI 部署，请先完成对应工具的登录认证。

准备参数：

```bash
export ALIBABA_CLOUD_REGION_ID=cn-hangzhou
export SECRET_ID=prod/doris/object-event-load
export OSS_BUCKET=<your-oss-bucket>
export OSS_PREFIX=logs/
export OSS_SUFFIX=.csv
export LOAD_TASK_TABLE=object_event_load_tasks
export ALIYUN_OTS_ENDPOINT=<your-tablestore-endpoint>
export ALIYUN_OTS_INSTANCE_NAME=<your-tablestore-instance>
```

准备阿里云资源：

1. 创建 OSS bucket，或使用已有 bucket。
2. 创建 OSS 读取凭据，供 Doris BE 读取目标 bucket/prefix。
3. 在 KMS 凭据管家中创建 `SECRET_ID`，内容使用第 4 节的通用 secret JSON。
4. 创建 Tablestore 实例和任务表，主键建议为 `label`，类型为字符串。
5. 给 Function Compute 运行角色授予读取 KMS 凭据、写入 Tablestore、写日志的最小权限。
6. 确保 Function Compute 可以访问 Doris FE `9030`。

构建函数代码包时，需要包含 `src` 目录和阿里云依赖：

```bash
.venv/bin/python -m pip install -r requirements-aliyun.txt
```

提交到 Function Compute 的部署包中，应将 `requirements-aliyun.txt` 作为运行时依赖文件使用。如果平台要求文件名固定为 `requirements.txt`，请在打包目录中复制一份：

```text
requirements-aliyun.txt -> requirements.txt
```

部署 Function Compute 时，运行时选择 Python，handler 配置为：

```text
aliyun_handler.handler
```

函数环境变量：

```text
SECRET_ID
LOAD_TASK_TABLE
KEY_PREFIX
KEY_SUFFIX
ALIYUN_OTS_ENDPOINT
ALIYUN_OTS_INSTANCE_NAME
ALIBABA_CLOUD_REGION_ID
```

配置 OSS 触发器：

```text
event = ObjectCreated
bucket = <your-oss-bucket>
prefix = logs/
suffix = .csv
destination = Function Compute function
```

主要环境变量：

```text
SECRET_ID                         # KMS 凭据名称
LOAD_TASK_TABLE                   # Tablestore 表名，也可用 ALIYUN_OTS_TABLE_NAME
ALIYUN_OTS_ENDPOINT               # Tablestore endpoint
ALIYUN_OTS_INSTANCE_NAME          # Tablestore instance
ALIBABA_CLOUD_REGION_ID           # KMS region，也兼容 ALIYUN_REGION_ID
ALIBABA_CLOUD_ACCESS_KEY_ID       # 本地运行时使用，云上建议用 RAM Role
ALIBABA_CLOUD_ACCESS_KEY_SECRET   # 本地运行时使用，云上建议用 RAM Role
```

状态检测：

```bash
.venv/bin/python scripts/check_load_status.py \
  --provider aliyun \
  --secret-id "$SECRET_ID" \
  --task-table "$LOAD_TASK_TABLE"
```

注意：

- 当前 Tablestore due task 查询使用主键表扫描并在代码中过滤 `status` 和 `next_check_at`，适合 POC 或小规模任务。
- 生产环境建议为 `status + next_check_at` 建 SearchIndex 或二级索引，再替换 `list_due_load_tasks` 查询实现。
- OSS endpoint 建议按 Doris BE 所在网络选择公网或内网地址。
- 上传测试文件后，检查 Function Compute 日志和 Tablestore 任务表，确认是否出现 `SUBMITTED` 任务。

### 6.3 Google Cloud

GCP provider 使用：

```text
Cloud Storage finalized event -> Eventarc -> Cloud Run functions -> Secret Manager -> Doris Load -> Firestore
```

函数 handler：

```text
handler
```

准备本地工具：

```bash
gcloud --version
python3 --version
```

准备参数：

```bash
export GOOGLE_CLOUD_PROJECT=<your-project-id>
export GCP_REGION=us-central1
export SECRET_ID=prod-doris-object-event-load
export GCS_BUCKET=<your-gcs-bucket>
export GCS_PREFIX=logs/
export GCS_SUFFIX=.csv
export LOAD_TASK_TABLE=object_event_load_tasks
```

准备 GCP 资源：

1. 创建 Cloud Storage bucket，或使用已有 bucket。
2. 创建 GCS HMAC key，供 Doris BE 通过 S3 兼容方式读取对象。
3. 在 Secret Manager 中创建 `SECRET_ID`，内容使用第 4 节的通用 secret JSON。
4. 创建 Firestore 数据库，任务 collection 使用 `LOAD_TASK_TABLE`。
5. 给 Cloud Run functions service account 授予读取 Secret Manager、读写 Firestore、写日志的最小权限。
6. 确保 Cloud Run functions 可以访问 Doris FE `9030`。

构建函数代码包时，需要包含 `src` 目录和 GCP 依赖。GCP Python Functions 默认从 `main.py` 查找入口函数，本项目已在 `src/main.py` 暴露 `handler`。

```bash
.venv/bin/python -m pip install -r requirements-gcp.txt
```

提交到 Cloud Run functions 的源码目录中，应将 `requirements-gcp.txt` 作为运行时依赖文件使用。如果平台要求文件名固定为 `requirements.txt`，请在打包目录中复制一份：

```text
requirements-gcp.txt -> requirements.txt
```

部署 Cloud Run functions 时：

```text
runtime = Python
source = src
entry point = handler
event type = google.cloud.storage.object.v1.finalized
bucket = <your-gcs-bucket>
```

函数环境变量：

```text
SECRET_ID
LOAD_TASK_TABLE
GOOGLE_CLOUD_PROJECT
KEY_PREFIX
KEY_SUFFIX
```

主要环境变量：

```text
SECRET_ID                 # Secret Manager secret id，支持 secret name 或完整 resource name
LOAD_TASK_TABLE           # Firestore collection 名称，也可用 GCP_FIRESTORE_COLLECTION
GOOGLE_CLOUD_PROJECT      # GCP project id，也兼容 GCP_PROJECT
KEY_PREFIX                # object key prefix filter
KEY_SUFFIX                # object key suffix filter
```

状态检测：

```bash
.venv/bin/python scripts/check_load_status.py \
  --provider gcp \
  --secret-id "$SECRET_ID" \
  --task-table "$LOAD_TASK_TABLE"
```

注意：

- Cloud Storage 对象完成事件解析为 `google.cloud.storage.object.v1.finalized`。
- Firestore 按 `status` 和 `next_check_at` 查询待检测任务。
- 首次运行查询时，如果 Firestore 提示需要组合索引，请按错误信息中的链接创建索引。
- GCS endpoint 通常可配置为 `storage.googleapis.com`，并使用 HMAC access id 和 secret。
- 上传测试文件后，检查 Cloud Run functions 日志和 Firestore collection，确认是否出现 `SUBMITTED` 任务。

## 7. 状态模型

任务状态记录在各 provider 的 task store 中。

| Status | 含义 |
|---|---|
| `SUBMITTED` | 已成功提交 Doris Load，等待检测 |
| `PENDING` | Doris 任务等待执行 |
| `LOADING` | Doris 正在导入 |
| `FINISHED` | Doris 导入成功 |
| `SUBMIT_FAILED` | 函数提交 Doris Load 失败 |
| `LOAD_FAILED` | Doris Load 被取消或失败 |
| `UNKNOWN` | Doris `SHOW LOAD` 查不到对应 label |
| `CHECK_FAILED` | 状态检测脚本执行失败 |

状态检测脚本只检查 task store 中已有记录，不会主动创建新的 Doris Load。

```bash
.venv/bin/python scripts/check_load_status.py \
  --provider <aws|aliyun|gcp> \
  --secret-id "$SECRET_ID" \
  --task-table "$LOAD_TASK_TABLE" \
  --batch-size 50
```

## 8. 本地开发

创建虚拟环境并安装测试依赖：

```bash
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements-dev.txt
```

运行测试：

```bash
.venv/bin/python -m unittest discover -s tests
```

预览 Doris Load SQL：

```bash
.venv/bin/python scripts/print_sql_from_event.py samples/s3-event.json samples/secret.json
```

本地调试 provider 时，可以临时通过环境变量注入 secret JSON：

```bash
export DORIS_LOAD_SECRET_JSON="$(cat samples/secret.json)"
```

## 9. 新增 Provider

新增云厂商时，只新增 `src/providers/<provider>`。

必须实现：

```text
events.py          # cloud event -> core.models.ObjectCreatedEvent
secrets.py         # load_app_config()
task_store.py      # record/list/update task status
handler.py         # cloud function entrypoint
status_checker.py  # external status check entrypoint
```

不要复制以下核心逻辑：

```text
src/core/doris.py
src/core/labels.py
src/core/processor.py
src/core/status_checker.py
```

## 10. 安全要求

- 不要提交真实 `samconfig.toml`、access key、secret key、Doris 密码。
- `samples/secret.json` 只能保留占位值。
- 每个云环境中，函数读取 secret store 的权限应最小化。
- Doris BE 读取对象存储的凭据应只允许读取指定 bucket/prefix。
- 建议生产环境启用对象存储加密、secret rotation、审计日志和固定出口 IP。

## 11. 参考文档

- Apache Doris Amazon S3 导入：<https://doris.apache.org/docs/4.x/data-operate/import/data-source/amazon-s3/>
- Apache Doris Broker Load 语法：<https://doris.apache.org/docs/dev/sql-manual/sql-statements/data-modification/load-and-export/BROKER-LOAD/>
- AWS Secrets Manager Lambda 集成：<https://docs.aws.amazon.com/zh_cn/secretsmanager/latest/userguide/retrieving-secrets_lambda.html>
- AWS Lambda 使用 Secrets Manager：<https://docs.aws.amazon.com/zh_cn/lambda/latest/dg/with-secrets-manager.html>
