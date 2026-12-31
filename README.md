# databricks_new_project_ingest

## **【不再使用这个项目】** ##

本仓库集中维护新项目的 Kafka 埋点接入。多个项目共用一条 Databricks Pipeline，按 Topic 分别读取事件，写入同一张 RAW 表，再解析为统一的 ODS 表。当前已定义 Last Swarm 的接入流程。

**当前状态**　staging 已配置资源和自动部署流程。首次运行前需要补齐 RAW 脚本中的三个变量。prod 已配置部署目标和工作流，尚无 Pipeline 资源。

## 数据流

```text
Kafka Topic          RAW 表                                  ODS 表
ta_last-swarm  →  staging.new_project_dlt.raw_kafka_event  →  staging.new_project_dlt.dlt_ods_event
```

| 阶段 | 处理逻辑 | 分区列 |
| --- | --- | --- |
| [RAW](src/new_project/pipeline/raw_kafka_event.py) | 通过 `raw_kafka_event_last_swarm` 追加写入。保留消息的 key、value、topic、partition、offset、Kafka 时间戳和入湖时间。 | `dlt_raw_date` |
| [ODS](src/new_project/pipeline/dlt_ods_event.py) | 解析消息中的 `app_key`、`event_id`、`event_name` 等字段，从 `segmentation` 提取 `super_prop`、`user_prop` 和 `event_prop`，保留来源 Topic。 | `dlt_ods_date` |

运行前请检查以下两项。

- **RAW 初始化**　`raw_kafka_event.py` 在建表时引用了 `quality`、`env` 和 `trigger_interval`。当前脚本未定义这三个变量，需在建表前为它们赋值，否则加载 Notebook 时会报错。
- **Kafka 起始位点**　两个环境都配置了 `start_offset: latest`。当前读取函数使用自身的默认值 `latest`，调用方没有传入 Pipeline 配置。仅修改 YAML 中的 `start_offset` 不会改变读取行为。

## 环境配置

[databricks.yml](databricks.yml) 定义了 Workspace 地址、运行身份、Kafka Broker、Catalog 和 Schema。默认目标为 `staging`。两个工作流均通过 `--target` 选择环境，未额外设置 `DATABRICKS_HOST`。

| 目标环境 | Workspace | Catalog 和 Schema | 资源 |
| --- | --- | --- | --- |
| `staging` | [测试工作区](https://dbc-bf935b9d-2503.cloud.databricks.com/) | `staging.new_project_dlt` | [主 Pipeline](resources/staging/new_project_ingest.yml)、[webhook_test](resources/staging/webhook_test.yml) |
| `prod` | [生产工作区](https://dbc-4a768b19-5f37.cloud.databricks.com/) | `common.new_project_dlt` | `resources/prod/` 暂无资源定义 |

Bundle 将资源加载路径写为 `resources/__DATABRICKS_BUNDLE_ENV__/*.yml`。工作流在校验前将占位符替换为目标环境名。新增资源时，文件所在目录和文件内的 `targets.<环境>.resources` 必须对应。

两个环境的部署根路径均为 `/Workspace/Shared/.bundle/${bundle.name}/${bundle.target}`。

## 本地校验 staging

准备好 Databricks CLI 和测试工作区的登录配置。在仓库根目录执行以下命令，将 `Staging` 换成本机的配置名称。命令只在临时副本中替换占位符，不修改原文件，也不会部署或启动 Pipeline。

```bash
(
  set -e
  tmp_dir=$(mktemp -d)
  trap 'rm -rf "$tmp_dir"' EXIT
  cp -R resources src "$tmp_dir/"
  sed 's/__DATABRICKS_BUNDLE_ENV__/staging/g' databricks.yml > "$tmp_dir/databricks.yml"
  cd "$tmp_dir"
  databricks bundle validate --target staging --profile Staging
)
```

Bundle 校验不会执行 Notebook。要确认数据接入成功，还需检查 Pipeline 的更新结果及两张表中的数据。

## GitHub Actions 部署

工作流使用 OAuth M2M 认证。在 GitHub 仓库的 **Settings → Secrets and variables → Actions** 中配置对应环境的 Secrets。

| 工作流 | 触发条件 | GitHub Actions Secrets |
| --- | --- | --- |
| [Staging deployment](.github/workflows/staging_deploy.yml) | 推送到 `staging` 分支，或选择该分支手动触发 | `STAGING_SP_CLIENT_ID`、`STAGING_SP_CLIENT_SECRET` |
| [Production deployment](.github/workflows/prod_deploy.yml) | 推送 `v*` 标签，或选择此类标签手动触发。标签对应的提交必须在 `main` 的提交历史中 | `PROD_SP_CLIENT_ID`、`PROD_SP_CLIENT_SECRET` |

### staging

工作流校验分支和凭据，执行 `bundle validate`，再通过 `bundle deploy --target staging --auto-approve` 部署该环境下的资源。部署后只启动主 Pipeline。

```bash
databricks bundle run --target staging --restart --no-wait databricks_new_project_ingest
```

主 Pipeline 的显示名称为 `staging_databricks_new_project_ingest_pipeline`，运行模式为触发式（`continuous: false`）。工作流使用 `--no-wait`，不会等待本次更新完成。请在测试工作区查看更新状态，并按 `topic` 核对 RAW 和 ODS 表中的事件。

### prod

生产工作流先校验标签和提交历史，再校验、部署 Bundle。部署命令未使用 `--auto-approve`。首次发布前需在 `resources/prod/` 下添加生产资源，并为工作流最后的 `bundle run` 指定相应的 Pipeline 资源键。

## 接入新项目

1. 在 [raw_kafka_event.py](src/new_project/pipeline/raw_kafka_event.py) 中参考 `raw_kafka_event_last_swarm` 新增一个 `@dlt.append_flow`。使用唯一的 flow 名称，填写新项目的 Kafka Topic，写入 `raw_kafka_event`。
2. 对照 [dlt_ods_event.py](src/new_project/pipeline/dlt_ods_event.py) 中的 `top_level_schema` 检查消息结构。需要新增字段时，同步更新解析和输出逻辑，确保已有项目的字段仍可正常读取。
3. 复用现有两个 Notebook 时，无需为每个 Topic 新建 Pipeline。若增加 Notebook，将其加入对应环境的 Pipeline `libraries`。
4. 完成本地校验后，在 staging 验证新 Topic 的消息、时间字段和三类属性。确认已有 Topic 仍能正常写入，再准备生产资源。

## 飞书告警

[告警脚本](src/new_project/pipeline/alert_webhook_feishu.py) 监听 `update_progress` 事件，在状态为 `FAILED` 时发送飞书消息。Webhook 地址从 Databricks Secret Scope `feishu` 的 `pipeline_alert_webhook` 键读取。

目前 `webhook_test` 与主 Pipeline 引用相同的 RAW、ODS Notebook，目标表也相同。两者均未加载告警脚本。测试告警前，请先隔离测试输出、配置 Secret，并将告警脚本加入测试 Pipeline 的 `libraries`。
