# S3 Event to Doris S3 Load 使用指南

本文档介绍如何在 AWS 上部署一套 S3 日志自动导入 Doris 的方案。方案通过 S3 对象创建事件触发 Lambda，由 Lambda 提交 Doris S3 Load 任务，并将任务元数据记录到 DynamoDB，便于后续状态检测和失败补数。

## 1. 方案概览

### 1.1 处理流程

1. 日志文件写入 S3 指定路径，例如 `s3://bucket/logs/file.csv`。
2. S3 `ObjectCreated` 事件触发 Lambda。
3. Lambda 从 AWS Secrets Manager 读取 Doris 连接信息和 S3 Load 配置。
4. Lambda 通过 Doris FE MySQL 协议端口提交 `LOAD LABEL ... WITH S3`。
5. Lambda 将本次导入任务记录到 DynamoDB。
6. Doris 后台从 S3 拉取文件并写入目标表。
7. 外部定时任务可运行 `scripts/check_load_status.py` 检测 Doris Load 状态。
8. 如果 Doris Load 失败，状态检测脚本会将任务标记为 `LOAD_FAILED`，并记录错误信息和原始 S3 路径，便于后续补数。

Lambda 不下载、不解析、不转发文件内容，只负责提交 Doris Load 任务和记录任务元数据。

### 1.2 架构图

```text
S3 ObjectCreated event
        |
        v
Submit Lambda
        |
        | read secret through AWS Parameters and Secrets Lambda Extension
        v
AWS Secrets Manager
        |
        v
Doris FE MySQL port: LOAD LABEL ... WITH S3
        |
        v
DynamoDB load task table
        ^
        |
External scheduler runs scripts/check_load_status.py
        |
        | SHOW LOAD WHERE Label = ...
        v
Doris load job status
```

### 1.3 设计要点

- 幂等：Lambda 使用 `sha256(bucket + key + etag/versionId)` 生成 Doris label。S3 事件重试时 label 不变。
- 安全：Doris 连接信息、S3 读取凭据保存在 Secrets Manager。
- 可追踪：每个由 Lambda 发起的任务都会写入 DynamoDB。
- 可补数：失败任务保留 `bucket`、`object_key`、`s3_uri`、`label`、`last_error` 等信息。
- 解耦：状态检测不部署为 Lambda，由客户现有调度系统定时运行脚本。
- 多云扩展：Doris Load、label 生成、状态转换等逻辑放在 `src/core`；AWS、阿里云、GCP 等云厂商事件、密钥和任务表逻辑通过 `src/providers/<provider>` 适配。

## 2. 项目结构

```text
.
├── README.md
├── template.yaml
├── requirements.txt
├── requirements-dev.txt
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
│   │   │   ├── events.py
│   │   │   ├── handler.py
│   │   │   ├── secrets.py
│   │   │   └── task_store.py
│   │   ├── aliyun
│   │   └── gcp
│   ├── common.py
│   ├── status_checker.py
│   ├── submit_handler.py
│   ├── task_store.py
│   └── requirements.txt
├── samples
│   ├── s3-event.json
│   └── secret.json
├── scripts
│   ├── check_load_status.py
│   └── print_sql_from_event.py
└── tests
    └── test_lambda_function.py
```

说明：

- `src/core` 是云无关代码，包含 Doris SQL 生成、提交、状态查询、label 幂等、对象事件标准模型、状态转换。
- `src/providers/aws` 是 AWS 适配层，包含 S3 事件解析、Secrets Manager 读取、DynamoDB 任务表操作和 AWS Lambda handler。
- `src/common.py`、`src/submit_handler.py`、`src/task_store.py`、`src/status_checker.py` 是兼容入口，保持当前 AWS 部署和脚本命令不变。
- 后续接入阿里云 OSS 或 GCP Cloud Storage 时，应新增 provider adapter，不复制 Doris Load 核心逻辑。

## 3. 前置条件

### 3.1 AWS 环境

需要准备：

- 一个可用的 AWS 账号。
- AWS CLI 已完成认证。
- AWS SAM CLI 已安装。
- Python 3.10+。
- 具备创建 S3、Secrets Manager、Lambda、DynamoDB、IAM 资源的权限。

确认 AWS 登录状态：

```bash
aws sts get-caller-identity
```

确认本地工具：

```bash
aws --version
sam --version
python3 --version
```

macOS 可通过 Homebrew 安装：

```bash
brew install awscli
brew tap aws/tap
brew install aws-sam-cli
```

### 3.2 Doris 环境

需要准备：

- 一个可访问的 Doris FE。
- Lambda 能访问 Doris FE MySQL 协议端口，通常是 `9030`。
- Doris BE 能访问日志所在 S3 bucket。
- 一个 Doris 目标库表。
- 一个具备 `LOAD_PRIV` 的 Doris 导入用户。

示例 Doris 表：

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
```

示例 Doris 用户授权：

```sql
CREATE USER 'load_user' IDENTIFIED BY 'replace-me';
GRANT LOAD_PRIV ON logs.* TO 'load_user';
GRANT SELECT_PRIV ON logs.* TO 'load_user';
```

本地可安装 MySQL client 连接 Doris：

```bash
brew install mysql-client
echo 'export PATH="/opt/homebrew/opt/mysql-client/bin:$PATH"' >> ~/.zshrc
source ~/.zshrc

mysql -h <DORIS_FE_HOST> -P 9030 -u <USER> -p
```

如果暂时没有可访问的 Doris，也可以验证 AWS 侧链路。此时 Lambda 会记录 `SUBMIT_FAILED` 到 DynamoDB，表示 S3 事件、Lambda、Secrets Manager、DynamoDB 链路已打通，但不能验证 Doris 入库。

## 4. 部署参数

以下变量用于后续命令，请按实际环境修改：

```bash
export AWS_REGION=us-east-1
export STACK_NAME=s3-to-doris-load
export SECRET_ID=prod/doris/s3-load
export S3_BUCKET=s3-to-doris-load-$(aws sts get-caller-identity --query Account --output text)-$AWS_REGION
export S3_PREFIX=logs/
export S3_SUFFIX=.csv
export DORIS_DB=logs
export DORIS_TABLE=raw_s3_logs
```

说明：

- `SECRET_ID` 使用 Secrets Manager secret name，不传完整 ARN。
- `S3_BUCKET` 必须全局唯一。
- `S3_PREFIX` 和 `S3_SUFFIX` 会同时用于 S3 事件过滤和 Lambda 内部过滤。

## 5. AWS CLI 部署流程

### 5.1 创建 S3 Bucket

如果 region 不是 `us-east-1`：

```bash
aws s3api create-bucket \
  --region "$AWS_REGION" \
  --bucket "$S3_BUCKET" \
  --create-bucket-configuration LocationConstraint="$AWS_REGION"
```

如果 region 是 `us-east-1`：

```bash
aws s3api create-bucket \
  --region "$AWS_REGION" \
  --bucket "$S3_BUCKET"
```

开启默认加密：

```bash
aws s3api put-bucket-encryption \
  --region "$AWS_REGION" \
  --bucket "$S3_BUCKET" \
  --server-side-encryption-configuration '{
    "Rules": [
      {
        "ApplyServerSideEncryptionByDefault": {
          "SSEAlgorithm": "AES256"
        }
      }
    ]
  }'
```

验证 bucket：

```bash
aws s3api head-bucket \
  --region "$AWS_REGION" \
  --bucket "$S3_BUCKET"
```

### 5.2 创建 Doris 读取 S3 的 IAM 凭据

本示例使用 AK/SK 供 Doris BE 读取 S3。生产环境可按企业安全规范改为 Assume Role 或临时凭据。

创建 S3 只读策略：

```bash
cat > /tmp/doris-s3-read-policy.json <<EOF
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": [
        "s3:GetObject"
      ],
      "Resource": "arn:aws:s3:::$S3_BUCKET/${S3_PREFIX}*"
    },
    {
      "Effect": "Allow",
      "Action": [
        "s3:ListBucket"
      ],
      "Resource": "arn:aws:s3:::$S3_BUCKET",
      "Condition": {
        "StringLike": {
          "s3:prefix": "${S3_PREFIX}*"
        }
      }
    }
  ]
}
EOF
```

创建 IAM 用户和 policy：

```bash
export DORIS_S3_USER=doris-s3-load-reader

aws iam create-user \
  --user-name "$DORIS_S3_USER"

export DORIS_S3_POLICY_ARN=$(aws iam create-policy \
  --policy-name doris-s3-load-read-$AWS_REGION \
  --policy-document file:///tmp/doris-s3-read-policy.json \
  --query 'Policy.Arn' \
  --output text)

aws iam attach-user-policy \
  --user-name "$DORIS_S3_USER" \
  --policy-arn "$DORIS_S3_POLICY_ARN"
```

创建 access key：

```bash
aws iam create-access-key \
  --user-name "$DORIS_S3_USER" \
  > /tmp/doris-s3-access-key.json

export DORIS_S3_ACCESS_KEY=$(python3 -c 'import json; print(json.load(open("/tmp/doris-s3-access-key.json"))["AccessKey"]["AccessKeyId"])')
export DORIS_S3_SECRET_KEY=$(python3 -c 'import json; print(json.load(open("/tmp/doris-s3-access-key.json"))["AccessKey"]["SecretAccessKey"])')
```

不要将 `/tmp/doris-s3-access-key.json` 提交到代码仓库。

### 5.3 创建 Secrets Manager Secret

设置 Doris 连接信息：

```bash
export DORIS_HOST=doris-fe.example.com
export DORIS_PORT=9030
export DORIS_USER=load_user
export DORIS_PASSWORD=replace-me
```

生成 secret JSON：

```bash
python3 -c '
import json
import os

payload = {
    "doris": {
        "host": os.environ["DORIS_HOST"],
        "port": int(os.environ.get("DORIS_PORT", "9030")),
        "user": os.environ["DORIS_USER"],
        "password": os.environ["DORIS_PASSWORD"],
        "database": os.environ["DORIS_DB"],
        "table": os.environ["DORIS_TABLE"],
    },
    "s3": {
        "region": os.environ["AWS_REGION"],
        "endpoint": "s3." + os.environ["AWS_REGION"] + ".amazonaws.com",
        "access_key": os.environ["DORIS_S3_ACCESS_KEY"],
        "secret_key": os.environ["DORIS_S3_SECRET_KEY"],
    },
    "load": {
        "format": "CSV",
        "column_separator": ",",
        "line_delimiter": "\\n",
        "columns": ["log_time", "level", "message"],
        "timeout": "3600",
        "max_filter_ratio": "0.01",
    },
}

with open("/tmp/doris-s3-load-secret.json", "w") as f:
    json.dump(payload, f, indent=2)
'
```

创建 secret：

```bash
aws secretsmanager create-secret \
  --region "$AWS_REGION" \
  --name "$SECRET_ID" \
  --secret-string file:///tmp/doris-s3-load-secret.json
```

如果 secret 已存在，使用以下命令更新：

```bash
aws secretsmanager put-secret-value \
  --region "$AWS_REGION" \
  --secret-id "$SECRET_ID" \
  --secret-string file:///tmp/doris-s3-load-secret.json
```

Secret 结构示例：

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
    "region": "us-east-1",
    "endpoint": "s3.us-east-1.amazonaws.com",
    "access_key": "AKIA...",
    "secret_key": "replace-me"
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

### 5.4 获取 Lambda Extension Layer ARN

本项目使用 AWS Parameters and Secrets Lambda Extension。请在 AWS 官方文档中复制当前 region、`x86_64` 架构对应的完整 ARN：

<https://docs.aws.amazon.com/zh_cn/secretsmanager/latest/userguide/retrieving-secrets_lambda.html>

设置变量：

```bash
export PARAMETERS_AND_SECRETS_LAYER_ARN=<从 AWS 官方文档复制的完整 Layer ARN>
```

注意：

- ARN 中的 region 必须与 `$AWS_REGION` 一致。
- ARN 最后一段必须是数字版本号。
- 不要使用 `AWS_ACCOUNT_ID` 或 `VERSION` 这类占位符。

### 5.5 部署 Lambda 和 DynamoDB

构建：

```bash
sam build
```

首次部署：

```bash
sam deploy --guided \
  --stack-name "$STACK_NAME" \
  --region "$AWS_REGION" \
  --parameter-overrides \
    SecretId="$SECRET_ID" \
    ParametersAndSecretsLayerArn="$PARAMETERS_AND_SECRETS_LAYER_ARN" \
    KeyPrefix="$S3_PREFIX" \
    KeySuffix="$S3_SUFFIX"
```

后续部署：

```bash
sam deploy \
  --stack-name "$STACK_NAME" \
  --region "$AWS_REGION" \
  --capabilities CAPABILITY_IAM \
  --parameter-overrides \
    SecretId="$SECRET_ID" \
    ParametersAndSecretsLayerArn="$PARAMETERS_AND_SECRETS_LAYER_ARN" \
    KeyPrefix="$S3_PREFIX" \
    KeySuffix="$S3_SUFFIX"
```

获取部署输出：

```bash
export FUNCTION_NAME=$(aws cloudformation describe-stacks \
  --region "$AWS_REGION" \
  --stack-name "$STACK_NAME" \
  --query 'Stacks[0].Outputs[?OutputKey==`FunctionName`].OutputValue' \
  --output text)

export FUNCTION_ARN=$(aws cloudformation describe-stacks \
  --region "$AWS_REGION" \
  --stack-name "$STACK_NAME" \
  --query 'Stacks[0].Outputs[?OutputKey==`FunctionArn`].OutputValue' \
  --output text)

export LOAD_TASK_TABLE=$(aws cloudformation describe-stacks \
  --region "$AWS_REGION" \
  --stack-name "$STACK_NAME" \
  --query 'Stacks[0].Outputs[?OutputKey==`LoadTaskTableName`].OutputValue' \
  --output text)
```

确认资源：

```bash
aws cloudformation describe-stacks \
  --region "$AWS_REGION" \
  --stack-name "$STACK_NAME" \
  --query 'Stacks[0].StackStatus' \
  --output text

aws lambda get-function \
  --region "$AWS_REGION" \
  --function-name "$FUNCTION_NAME" \
  --query 'Configuration.[FunctionName,Runtime,Handler]' \
  --output table

aws dynamodb describe-table \
  --region "$AWS_REGION" \
  --table-name "$LOAD_TASK_TABLE" \
  --query 'Table.[TableName,TableStatus]' \
  --output table
```

### 5.6 配置 S3 事件

授权 S3 调用 Lambda：

```bash
aws lambda add-permission \
  --region "$AWS_REGION" \
  --function-name "$FUNCTION_NAME" \
  --statement-id AllowS3InvokeFrom"$S3_BUCKET" \
  --action lambda:InvokeFunction \
  --principal s3.amazonaws.com \
  --source-arn arn:aws:s3:::"$S3_BUCKET"
```

创建 S3 notification：

```bash
cat > /tmp/s3-notification.json <<EOF
{
  "LambdaFunctionConfigurations": [
    {
      "Id": "s3-to-doris-load",
      "LambdaFunctionArn": "$FUNCTION_ARN",
      "Events": [
        "s3:ObjectCreated:*"
      ],
      "Filter": {
        "Key": {
          "FilterRules": [
            {
              "Name": "prefix",
              "Value": "$S3_PREFIX"
            },
            {
              "Name": "suffix",
              "Value": "$S3_SUFFIX"
            }
          ]
        }
      }
    }
  ]
}
EOF

aws s3api put-bucket-notification-configuration \
  --region "$AWS_REGION" \
  --bucket "$S3_BUCKET" \
  --notification-configuration file:///tmp/s3-notification.json
```

确认配置：

```bash
aws s3api get-bucket-notification-configuration \
  --region "$AWS_REGION" \
  --bucket "$S3_BUCKET"
```

## 6. AWS 控制台操作说明

客户也可以通过 AWS Web 控制台完成大部分资源创建与验证。仍建议使用 SAM CLI 部署 Lambda 代码和 DynamoDB 表，因为该步骤涉及依赖打包、Lambda Layer、IAM policy 和环境变量，手工创建容易漏项。

推荐组合：

- Web 控制台：创建和检查 S3、IAM、Secrets Manager、S3 事件、CloudWatch Logs、DynamoDB 数据。
- SAM CLI：部署 Lambda、DynamoDB 表和 Lambda IAM role。

### 6.1 创建 S3 Bucket

进入 `S3` 服务：

1. 点击 `Create bucket`。
2. 输入全局唯一 bucket 名。
3. Region 选择部署 region。
4. `Block Public Access` 保持默认开启。
5. 默认加密建议选择 `Amazon S3 managed keys (SSE-S3)`。
6. 创建 bucket。
7. 在 bucket 中创建 `logs/` 路径。

### 6.2 创建 Doris 读取 S3 的 IAM 用户

进入 `IAM` 服务。

创建 policy，JSON 示例：

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": [
        "s3:GetObject"
      ],
      "Resource": "arn:aws:s3:::YOUR_BUCKET/logs/*"
    },
    {
      "Effect": "Allow",
      "Action": [
        "s3:ListBucket"
      ],
      "Resource": "arn:aws:s3:::YOUR_BUCKET",
      "Condition": {
        "StringLike": {
          "s3:prefix": "logs/*"
        }
      }
    }
  ]
}
```

然后创建用户 `doris-s3-load-reader`，绑定该 policy，并创建 access key。该 access key 用于 Doris BE 读取 S3，不用于 Lambda。

### 6.3 创建 Secrets Manager Secret

进入 `Secrets Manager`：

1. 选择 `Store a new secret`。
2. Secret type 选择 `Other type of secret`。
3. 选择 `Plaintext`。
4. 粘贴本指南 5.3 中的 Secret JSON。
5. Secret name 填 `prod/doris/s3-load`。
6. Rotation 可先关闭。
7. 创建 secret。

### 6.4 部署后检查资源

使用 SAM CLI 完成部署后，可在控制台检查：

- `CloudFormation`：stack 状态应为 `CREATE_COMPLETE` 或 `UPDATE_COMPLETE`。
- `CloudFormation Outputs`：记录 `FunctionName`、`FunctionArn`、`LoadTaskTableName`。
- `Lambda`：函数 Handler 应为 `submit_handler.handler`。
- `DynamoDB`：任务表应包含 GSI `StatusNextCheckIndex`。

### 6.5 配置 S3 触发 Lambda

进入 S3 bucket：

1. 打开 `Properties`。
2. 找到 `Event notifications`。
3. 点击 `Create event notification`。
4. Name 填 `s3-to-doris-load`。
5. Prefix 填 `logs/`。
6. Suffix 填 `.csv`。
7. Event types 选择 `All object create events`。
8. Destination 选择 `Lambda function`。
9. 选择 SAM 部署出的 Lambda 函数。
10. 保存。

如果保存时报 Lambda permission 相关错误，先执行 5.6 中的 `aws lambda add-permission` 命令，再回控制台保存。

### 6.6 控制台验证

1. 在 S3 bucket 的 `logs/` 路径上传测试 CSV。
2. 在 CloudWatch Logs 中打开 `/aws/lambda/<FunctionName>`。
3. 查看最新 log stream。
4. 在 DynamoDB 中打开任务表，选择 `Explore table items`，检查任务记录。

没有可访问 Doris 时，任务状态为 `SUBMIT_FAILED` 属于预期结果；有 Doris 且提交成功时，任务状态通常先为 `SUBMITTED`。

## 7. 验证

### 7.1 上传测试文件

```bash
cat > /tmp/doris-s3-load-test.csv <<EOF
2026-06-08 12:00:00,INFO,hello from s3 load
EOF

aws s3 cp /tmp/doris-s3-load-test.csv "s3://$S3_BUCKET/${S3_PREFIX}doris-s3-load-test.csv" \
  --region "$AWS_REGION"
```

查看 Lambda 日志：

```bash
aws logs tail "/aws/lambda/$FUNCTION_NAME" \
  --region "$AWS_REGION" \
  --since 10m
```

正常提交时日志包含：

```text
Submitted Doris S3 Load label=s3load_xxx uri=s3://...
```

### 7.2 查询 DynamoDB 任务记录

从日志中复制 label 后查询：

```bash
aws dynamodb get-item \
  --region "$AWS_REGION" \
  --table-name "$LOAD_TASK_TABLE" \
  --key '{"label":{"S":"s3load_xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"}}'
```

常见状态：

- `SUBMITTED`：Doris Load 已提交，等待状态检测。
- `SUBMIT_FAILED`：Lambda 提交 Doris Load 失败。
- `FINISHED`：状态检测确认 Doris Load 完成。
- `LOAD_FAILED`：状态检测确认 Doris Load 失败。
- `CHECK_FAILED`：状态检测脚本本身执行失败，后续可继续检测。

### 7.3 查询 Doris Load

在 Doris 中执行：

```sql
SHOW LOAD WHERE Label = "s3load_xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx";
```

常见 Doris 状态：

- `PENDING`：等待调度。
- `LOADING`：正在导入。
- `FINISHED`：导入完成。
- `CANCELLED`：导入失败。

查询目标表：

```sql
SELECT * FROM logs.raw_s3_logs
ORDER BY log_time DESC
LIMIT 10;
```

## 8. 状态检测和补数

状态检测脚本只检查 DynamoDB 任务表中由 Lambda 记录过的 label，不会主动创建新的 Doris Load。

运行一次状态检测：

```bash
python3 scripts/check_load_status.py \
  --secret-id "$SECRET_ID" \
  --task-table "$LOAD_TASK_TABLE" \
  --batch-size 50 \
  --allow-boto3-secret-fallback
```

生产环境可将该命令接入 cron、Airflow、Jenkins、EC2 定时任务或其他调度系统。

外部调度任务至少需要以下 AWS 权限：

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": [
        "secretsmanager:GetSecretValue"
      ],
      "Resource": "arn:aws:secretsmanager:us-east-1:123456789012:secret:prod/doris/s3-load*"
    },
    {
      "Effect": "Allow",
      "Action": [
        "dynamodb:Query",
        "dynamodb:UpdateItem"
      ],
      "Resource": [
        "arn:aws:dynamodb:us-east-1:123456789012:table/YOUR_LOAD_TASK_TABLE",
        "arn:aws:dynamodb:us-east-1:123456789012:table/YOUR_LOAD_TASK_TABLE/index/StatusNextCheckIndex"
      ]
    }
  ]
}
```

查询失败任务：

```bash
aws dynamodb query \
  --region "$AWS_REGION" \
  --table-name "$LOAD_TASK_TABLE" \
  --index-name StatusNextCheckIndex \
  --key-condition-expression '#s = :status AND next_check_at >= :min_next_check' \
  --expression-attribute-names '{"#s":"status"}' \
  --expression-attribute-values '{":status":{"S":"LOAD_FAILED"},":min_next_check":{"N":"0"}}'
```

失败任务中包含 `s3_uri`、`bucket`、`object_key`、`last_error`、`tracking_url` 等补数信息。补数时不要复用失败任务的原 label，建议生成新的 label。

## 9. 运维操作

### 9.1 更换 Doris 访问地址

Doris 地址保存在 Secrets Manager。更新 secret 即可：

```bash
aws secretsmanager get-secret-value \
  --region "$AWS_REGION" \
  --secret-id "$SECRET_ID" \
  --query SecretString \
  --output text > /tmp/doris-s3-load-secret.json
```

编辑：

```bash
vi /tmp/doris-s3-load-secret.json
```

修改：

```json
"doris": {
  "host": "new-doris-fe.example.com",
  "port": 9030
}
```

写回：

```bash
aws secretsmanager put-secret-value \
  --region "$AWS_REGION" \
  --secret-id "$SECRET_ID" \
  --secret-string file:///tmp/doris-s3-load-secret.json
```

Lambda Extension 默认会缓存 secret，最多约 5 分钟后生效。

### 9.2 Doris 网络访问

如果 Doris FE 是公网可访问，并且没有限制来源 IP，Lambda 可以保持默认配置，不需要配置 VPC。

如果 Doris 需要 IP 白名单，默认 Lambda 出口 IP 不固定。建议将 Lambda 放到 VPC 中，通过 NAT Gateway 出公网，并将 NAT Gateway 的弹性公网 IP 加入 Doris 白名单。

如果 Doris 仅内网可访问，需要在 `template.yaml` 中为 Lambda 增加 `VpcConfig`，并确保子网、安全组、路由和 Secrets Manager 访问均正确配置。

## 10. 故障排查

### 10.1 S3 Bucket 创建失败：`InvalidLocationConstraint`

如果 region 是 `us-east-1`，创建 bucket 时不要带 `--create-bucket-configuration`。

### 10.2 SAM 配置文件错误

`sam deploy --guided` 中：

```text
SAM configuration file [samconfig.toml]:
SAM configuration environment [default]:
```

这两项直接回车，不要输入 `y`。如果误生成了名为 `y` 的文件：

```bash
rm -f y
```

### 10.3 Lambda Layer ARN 校验失败

如果看到 `AWS_ACCOUNT_ID` 或 `VERSION` 出现在 Layer ARN 中，说明仍在使用占位符。请从 AWS 官方文档复制完整 ARN，并确认 region 一致。

### 10.4 Lambda 无法读取 Secret

检查：

- `SECRET_ID` 是否为 secret name。
- Secret 是否与 Lambda 在同一 region。
- Lambda role 是否具备 `secretsmanager:GetSecretValue`。
- Lambda 是否挂载 AWS Parameters and Secrets Lambda Extension Layer。

### 10.5 Lambda 无法连接 Doris

检查：

- `doris.host` 和 `doris.port` 是否正确。
- Doris FE MySQL 协议端口是否开放。
- Doris 防火墙或安全组是否允许 Lambda 访问。
- Doris 用户名和密码是否正确。

### 10.6 DynamoDB UpdateExpression 异常

历史版本中可能出现：

```text
reserved keyword: bucket
Cannot update attribute label. This attribute is part of the key
```

当前版本已修复：DynamoDB 更新表达式均使用 `ExpressionAttributeNames`，且不会更新主键 `label`。如果云上仍报该错误，请重新执行：

```bash
sam build
sam deploy \
  --stack-name "$STACK_NAME" \
  --region "$AWS_REGION" \
  --capabilities CAPABILITY_IAM \
  --parameter-overrides \
    SecretId="$SECRET_ID" \
    ParametersAndSecretsLayerArn="$PARAMETERS_AND_SECRETS_LAYER_ARN" \
    KeyPrefix="$S3_PREFIX" \
    KeySuffix="$S3_SUFFIX"
```

### 10.7 本地缺少 PyMySQL

如果本地测试时报：

```text
ModuleNotFoundError: No module named 'pymysql'
```

安装依赖：

```bash
python3 -m pip install -r requirements-dev.txt
```

## 11. 资源清理

测试环境可按以下顺序清理资源。

删除 S3 notification：

```bash
aws s3api put-bucket-notification-configuration \
  --region "$AWS_REGION" \
  --bucket "$S3_BUCKET" \
  --notification-configuration '{}'
```

删除 SAM stack：

```bash
sam delete \
  --stack-name "$STACK_NAME" \
  --region "$AWS_REGION"
```

删除 S3 bucket：

```bash
aws s3 rm "s3://$S3_BUCKET" \
  --recursive \
  --region "$AWS_REGION"

aws s3api delete-bucket \
  --region "$AWS_REGION" \
  --bucket "$S3_BUCKET"
```

删除 secret：

```bash
aws secretsmanager delete-secret \
  --region "$AWS_REGION" \
  --secret-id "$SECRET_ID" \
  --force-delete-without-recovery
```

测试环境可以使用 `--force-delete-without-recovery`；生产环境不建议立即删除。

删除 Doris S3 读取用户和 policy：

```bash
export DORIS_S3_ACCESS_KEY_ID=$(aws iam list-access-keys \
  --user-name "$DORIS_S3_USER" \
  --query 'AccessKeyMetadata[0].AccessKeyId' \
  --output text)

aws iam delete-access-key \
  --user-name "$DORIS_S3_USER" \
  --access-key-id "$DORIS_S3_ACCESS_KEY_ID"

aws iam detach-user-policy \
  --user-name "$DORIS_S3_USER" \
  --policy-arn "$DORIS_S3_POLICY_ARN"

aws iam delete-policy \
  --policy-arn "$DORIS_S3_POLICY_ARN"

aws iam delete-user \
  --user-name "$DORIS_S3_USER"
```

清理本地临时文件：

```bash
rm -f /tmp/doris-s3-access-key.json /tmp/doris-s3-read-policy.json /tmp/doris-s3-load-secret.json /tmp/s3-notification.json /tmp/doris-s3-load-test.csv
```

## 12. 本地开发

安装依赖：

```bash
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements-dev.txt
```

运行测试：

```bash
.venv/bin/python -m unittest discover -s tests
```

预览生成的 Doris Load SQL：

```bash
.venv/bin/python scripts/print_sql_from_event.py samples/s3-event.json samples/secret.json
```

## 13. 多云扩展开发约定

当前 AWS 版本已经按多云框架拆分：

```text
src/core              # 云无关核心逻辑
src/providers/aws     # AWS S3 + Lambda + Secrets Manager + DynamoDB
src/providers/aliyun  # 阿里云 OSS + Function Compute + KMS 凭据管家 + Tablestore
src/providers/gcp     # GCP Cloud Storage + Cloud Run functions + Secret Manager + Firestore
```

新增云厂商时，优先只增加 provider adapter：

1. 事件解析：将云厂商对象创建事件转换为 `core.models.ObjectCreatedEvent`。
2. 密钥读取：实现读取 Doris 和对象存储访问配置的 secret provider。
3. 任务表：实现 `record_submitted_task`、`record_submit_failed_task`、`list_due_load_tasks`、`update_load_task_status` 等任务状态接口。
4. 函数入口：在 provider 目录下提供对应云函数 handler。

不要复制 `src/core/doris.py`、`src/core/labels.py`、`src/core/status_checker.py` 中的逻辑。Doris Load SQL、label 幂等和状态转换必须保持共用，避免三套云实现出现行为不一致。

阿里云建议映射：

```text
OSS ObjectCreated -> Function Compute -> KMS 凭据管家 -> Doris S3 Load -> Tablestore
```

阿里云 provider 已包含以下代码：

```text
src/providers/aliyun/events.py          # OSS 事件解析
src/providers/aliyun/secrets.py         # KMS 凭据管家或环境变量读取 secret
src/providers/aliyun/task_store.py      # Tablestore 任务记录
src/providers/aliyun/handler.py         # Function Compute handler
src/providers/aliyun/status_checker.py  # 阿里云任务状态检测入口
```

阿里云依赖单独放在 `requirements-aliyun.txt`：

```bash
.venv/bin/python -m pip install -r requirements-aliyun.txt
```

Function Compute handler 配置为：

```text
providers.aliyun.handler.handler
```

状态检测可以使用：

```bash
.venv/bin/python scripts/check_load_status.py \
  --provider aliyun \
  --secret-id "$SECRET_ID" \
  --task-table "$LOAD_TASK_TABLE" \
  --batch-size 50
```

阿里云运行时需要的主要环境变量：

```text
SECRET_ID                         # KMS 凭据名称
LOAD_TASK_TABLE                   # Tablestore 表名，也可用 ALIYUN_OTS_TABLE_NAME
ALIYUN_OTS_ENDPOINT               # Tablestore endpoint
ALIYUN_OTS_INSTANCE_NAME          # Tablestore instance
ALIBABA_CLOUD_REGION_ID           # KMS region，也兼容 ALIYUN_REGION_ID
ALIBABA_CLOUD_ACCESS_KEY_ID       # 本地运行时使用，云上建议用 RAM Role
ALIBABA_CLOUD_ACCESS_KEY_SECRET   # 本地运行时使用，云上建议用 RAM Role
```

本地调试时也可以临时用环境变量注入完整 secret JSON，避免依赖 KMS：

```bash
export DORIS_LOAD_SECRET_JSON="$(cat samples/secret.json)"
```

Tablestore 当前样例实现按主键表扫描并在代码中过滤 `status` 和 `next_check_at`，适合 POC 和小规模验证。生产环境任务量较大时，建议为 `status + next_check_at` 建 SearchIndex 或二级索引，再替换 `list_due_load_tasks` 的查询实现。

GCP 建议映射：

```text
Cloud Storage finalized event -> Eventarc -> Cloud Run functions -> Secret Manager -> Doris S3 Load -> Firestore
```

GCP provider 已包含以下代码：

```text
src/providers/gcp/events.py          # Cloud Storage finalized CloudEvent 解析
src/providers/gcp/secrets.py         # Secret Manager 或环境变量读取 secret
src/providers/gcp/task_store.py      # Firestore 任务记录
src/providers/gcp/handler.py         # Cloud Run functions handler
src/providers/gcp/status_checker.py  # GCP 任务状态检测入口
```

GCP 依赖单独放在 `requirements-gcp.txt`：

```bash
.venv/bin/python -m pip install -r requirements-gcp.txt
```

Cloud Run functions handler 配置为：

```text
providers.gcp.handler.handler
```

状态检测可以使用：

```bash
.venv/bin/python scripts/check_load_status.py \
  --provider gcp \
  --secret-id "$SECRET_ID" \
  --task-table "$LOAD_TASK_TABLE" \
  --batch-size 50
```

GCP 运行时需要的主要环境变量：

```text
SECRET_ID                 # Secret Manager secret id，支持 secret name 或完整 resource name
LOAD_TASK_TABLE           # Firestore collection 名称，也可用 GCP_FIRESTORE_COLLECTION
GOOGLE_CLOUD_PROJECT      # GCP project id，也兼容 GCP_PROJECT
```

本地调试时也可以临时用环境变量注入完整 secret JSON，避免依赖 Secret Manager：

```bash
export DORIS_LOAD_SECRET_JSON="$(cat samples/secret.json)"
```

Firestore 当前实现按 `status` 和 `next_check_at` 查询待检测任务。首次运行相关查询时，如果 Firestore 提示需要创建组合索引，请按错误信息中的链接创建索引后重试。

对象存储导入仍建议优先使用 Doris `WITH S3` 的 S3 兼容模式。接入 OSS 或 GCS 前，需要先用目标 Doris 版本验证 endpoint、region、access key、secret key 和对象 URI 是否可被 Doris BE 正常读取。

## 14. 参考文档

- AWS Secrets Manager Lambda 集成：<https://docs.aws.amazon.com/zh_cn/secretsmanager/latest/userguide/retrieving-secrets_lambda.html>
- AWS Lambda 使用 Secrets Manager：<https://docs.aws.amazon.com/zh_cn/lambda/latest/dg/with-secrets-manager.html>
- Apache Doris Amazon S3 导入：<https://doris.apache.org/docs/4.x/data-operate/import/data-source/amazon-s3/>
- Apache Doris Broker Load 语法：<https://doris.apache.org/docs/dev/sql-manual/sql-statements/data-modification/load-and-export/BROKER-LOAD/>
