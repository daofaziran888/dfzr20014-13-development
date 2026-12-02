# 物流承运商招标调度服务

货主发布运输需求，承运商参与竞标报价，系统根据报价时效和运力评分自动匹配中标方并生成调度指令，衔接电子运单和签收对账。

运行 `make setup` 安装依赖，`make run` 启动服务。OpenAPI 规范位于 `/openapi.json`，交互式接口文档位于 `/docs`。运行 `make test` 检查服务契约。

```sh
curl http://127.0.0.1:8000/api/health
curl -X POST http://127.0.0.1:8000/api/dispatch/jobs -H 'Content-Type: application/json' -d '{"reference":"RADIO-017","message":"发送排期"}'
curl -X POST http://127.0.0.1:8000/api/dispatch/claim -H 'Content-Type: application/json' -d '{"worker":"node-01"}'
curl http://127.0.0.1:8000/api/dispatch/jobs
```

用领取响应中的 `id` 与 `token` 向 `POST /api/dispatch/jobs/{id}/ack` 发送完成回执。租约有效期为 60 秒。重复投递相同编号及内容会返回原记录，编号冲突或租约失效返回 HTTP 409。数据保存在 `backend/runtime/`。`POST /api/intake/{模块}` 按各模块的字段契约登记资料。

## 批量分载（分车装货清单）

大宗箱件货物按核查批次一次批量提交，系统按箱号与车辆申报容量生成分车装货清单，调度从清单逐车下发真实派车请求并生成电子运单；支持部分失败、断点续办与替代车辆。核心服务 `app.services.batch_split.BatchSplitService`（别名 `BatchLoadService` / `SplitLoadService`，模块键 `batch_split` / `batch_load` / `split_load`），数据落在 `batch_split`、`batch_box`、`batch_vehicle`、`batch_line`、`batch_departure` 五张表，并复用 `dispatch` / `waybill` 模块。

```sh
# 登记两个仓共 60 箱已核箱件（箱号级唯一）
curl -X POST http://127.0.0.1:8000/api/batch-split/boxes -H 'Content-Type: application/json' \
  -d '{"核查批次":"PC-01","仓库":"东仓","箱数":30,"箱号前缀":"DONG"}'
curl -X POST http://127.0.0.1:8000/api/batch-split/boxes -H 'Content-Type: application/json' \
  -d '{"核查批次":"PC-01","仓库":"西仓","箱数":30,"箱号前缀":"XI"}'
# 登记车辆与申报容量（单位：箱）：甲20、乙40、丙40
curl -X POST http://127.0.0.1:8000/api/batch-split/vehicles -H 'Content-Type: application/json' \
  -d '{"车辆编号":"甲","申报容量":20}'
curl -X POST http://127.0.0.1:8000/api/batch-split/vehicles -H 'Content-Type: application/json' \
  -d '{"车辆编号":"乙","申报容量":40}'
curl -X POST http://127.0.0.1:8000/api/batch-split/vehicles -H 'Content-Type: application/json' \
  -d '{"车辆编号":"丙","申报容量":40}'
# 一次建单并生成清单（甲20、乙40），随后乙退出、批量提交（部分成功：甲发车、乙40箱释放为余货）
curl -X POST http://127.0.0.1:8000/api/batch-split/submit -H 'Content-Type: application/json' -d '{
  "核查批次":"PC-01",
  "箱件":[{"仓库":"东仓","箱数":30,"箱号前缀":"DONG"},{"仓库":"西仓","箱数":30,"箱号前缀":"XI"}],
  "车辆":[{"车辆编号":"甲","申报容量":20},{"车辆编号":"乙","申报容量":40},{"车辆编号":"丙","申报容量":40}],
  "方案":[{"车辆编号":"甲","箱数":20},{"车辆编号":"乙","箱数":40}],
  "退出车辆":["乙"], "替代方案":{"乙":"丙"}, "出场车辆":["甲"]}'
```

常用接口：`POST /api/batch-split/batches`（建单/生成清单）、`POST /api/batch-split/batches/{id}/plan|submit|resubmit|replace`、`GET /api/batch-split/batches/{id}/manifest|remaining|reconcile`、`GET /api/batch-split/remaining`（余货清单与 `允许车辆`）、`POST /api/batch-split/vehicles/{ref}/exit`、`POST /api/batch-split/lines/{id}/departure-request|depart`、`GET /api/batch-split/vehicles/{ref}/can-depart`。同样的领域能力也经通用资源路由暴露为 `/api/batch_split`（`POST /api/batch_split/{id}/actions` 支持「生成分车装货清单」「批量提交」「重新提交」「办理出场」「核对余货」等中文动作），别名路径 `/api/batch-load`、`/api/batch` 等价。

业务不变量：每只箱号至多归入一辆成功下发的车辆（并发下发由 SQLite 立即事务 + 箱号占用校验保证）；批量提交按车独立成败，`总箱数 = 成功箱数 + 未安排箱数` 可对账；重新提交跳过已下发/已发车车辆、只认领未占用箱件；电子运单生成时冻结 `箱号列表` 快照，已签发运单不随后续改派回写；替代车辆装载量不得超过其申报容量与剩余容量，超限返回 422。场景化单元测试见 `backend/tests/test_batch_split.py`（`make test` 一并运行）。
