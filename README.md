# 流转 · 投递中心

接收投递请求，分配可过期的执行租约并核对完成回执。

运行 `make setup` 安装依赖，`make run` 启动服务。OpenAPI 规范位于 `/openapi.json`，交互式接口文档位于 `/docs`。运行 `make test` 检查服务契约。

```sh
curl http://127.0.0.1:8000/api/health
curl -X POST http://127.0.0.1:8000/api/dispatch/jobs -H 'Content-Type: application/json' -d '{"reference":"RADIO-017","message":"发送排期"}'
curl -X POST http://127.0.0.1:8000/api/dispatch/claim -H 'Content-Type: application/json' -d '{"worker":"node-01"}'
curl http://127.0.0.1:8000/api/dispatch/jobs
```

用领取响应中的 `id` 与 `token` 向 `POST /api/dispatch/jobs/{id}/ack` 发送完成回执。租约有效期为 60 秒。重复投递相同编号及内容会返回原记录，编号冲突或租约失效返回 HTTP 409。数据保存在 `backend/runtime/`。`POST /api/intake/{模块}` 按各模块的字段契约登记资料。

## 转送决议回执

投递受理（`POST /api/dispatch/jobs`，可带 `category` 指定消息类别）按规则簿中已发布的转送规则（`route` 模块，状态「已确认」，取最新生效版本）确定目的端点，并把采用的规则版本、目的端点与消费组持久写入转送决议回执（`decisions` 表），受理与决议在同一事务内落库，应答中断也不丢失。

- 同一业务编号重送返回受理时的原决议与原路径，不复制投递、不改写决议；换了内容返回 HTTP 409，须用新编号另行提交。
- 目的端点已撤回（`endpoint` 模块状态「已撤回」）时，新投递不会取得不可执行的去向：优先改派经过核验的后备端（`path=后备路径`），没有可用后备端则按原申请等待接手（`state=等待接手`），并留下可补办记录。
- `GET /api/dispatch/decisions/{reference}`（别名 `/api/dispatch/receipts/{reference}`）查询决议回执，发送方重试与值班换班都能确认真实去向；`GET /api/dispatch/decisions` 列表可查等待接手的记录。
- `POST /api/dispatch/decisions/{reference}/resume`（或 `/api/dispatch/jobs/{id}/resume`）申请续办：等待接手的决议按当前规则簿补排，已受理的决议保持原承诺不改写。
- 领取（`POST /api/dispatch/claim`）只派发已安排的投递，响应带回该单的决议回执，可辨认所属目的端点与消费组。
