# Beszel Asset 实现方案

> 公开版文档只描述通用架构和接口约束。真实域名、主机路径、系统 ID、账号邮箱、网络地址、SSH alias 和 host key 必须保存在私有运维文档中。

## 1. 范围

Asset 是 Beszel Hub 的旁路资产与流量账本服务，负责：

- 资产名称、供应商、区域、备注和状态；
- 套餐额度、价格、币种、续费周期和到期日；
- 网卡累计 counter 的采样、delta 计算和按日账本；
- 当前账期用量、趋势、预测、数据质量和到期提示；
- 页面/API 配置新资产和套餐。

Asset 不负责：

- 供应商最终账单、自动续费或供应商 API key；
- 修改 Beszel Hub、Agent、DNS、防火墙或远端主机；
- 复制 SSH 私钥、在运行容器中 SSH 到 VPS；
- 读取 Beszel SQLite 内部表。

## 2. 运行时边界

```mermaid
flowchart LR
    A[Beszel Agent] -->|现有 WSS 链路| H[Beszel Hub]
    H -->|公开 REST API| C[Asset Collector / API / UI]
    C --> D[(Asset SQLite)]
    B[浏览器] -->|同源登录 token| N[反向代理]
    N --> C
    S[运维工作站] -.->|只读发现和人工确认| C
```

运行时只保留 Hub 到 Asset 的只读 REST 链路。SSH 发现属于一次性运维控制面，不参与持续采集，也不把工作站的私钥带入服务器或容器。

## 3. 身份与权限

### 3.1 后台采集账号

生产环境使用专用 Beszel readonly 账号，例如 `asset-reader@example.com`。账号密码只能通过受保护的 secret 文件注入：

```text
BESZEL_USER=asset-reader@example.com
BESZEL_PASSWORD_FILE=/run/secrets/beszel-asset-password
```

只在确有需要时扩大该账号的 system 可见范围，并定期复核其可见对象。不要使用 superuser、管理员账号或个人密码。

### 3.2 页面登录与写权限

页面复用 Beszel 同源登录 token，Asset 后端向 Hub 调用 `auth-refresh` 校验。读取 API 和写入 API 都必须先通过 Beszel token 认证；写入操作还必须满足管理员角色或 `ASSET_WRITE_USERS` 邮箱白名单。

未配置 Hub 认证时，服务默认拒绝启动。仅本机开发可以显式设置 `ASSET_ALLOW_UNAUTHENTICATED_DEV=true`，并且进程必须绑定 loopback 地址。

### 3.3 SSH 发现

SSH 只允许在运维工作站运行：

- 使用 `BatchMode=yes`、`StrictHostKeyChecking=yes` 和短超时；
- 只执行读取 hostname、OS、架构、资源、默认网卡和 Agent 状态的命令；
- 禁止读取、打印或上传 `KEY`、`TOKEN`、密码和完整环境变量；
- 输出脱敏 proposal，人工确认后再导入 Asset；
- 不按 IP 自动合并资产；system ID 必须经过人工确认。

## 4. Beszel API 适配

适配器只依赖公开 REST API，并集中处理版本差异：

1. 使用用户认证接口获取后台 token；
2. 查询可见 systems 的 `id,name,status,info,updated`；
3. 查询目标 system 最新一条 `type="1m"` 的 stats；
4. 校验 system ID、记录类型、时间新鲜度、网卡存在性、数组长度和非负整数范围；
5. 只读取网卡 counter 和 uptime，转换为标准 `Sample`；
6. 缺失、过期或契约错误写入质量状态，绝不把异常当作零流量。

标准 sample：

```go
type Sample struct {
    SourceRecordID string
    SystemID       string
    Interface      string
    SampledAt      time.Time
    UptimeSeconds  uint64
    TxCounter      uint64
    RxCounter      uint64
}
```

## 5. 账本与幂等

每个 `(asset_id, interface)` 保留一条状态：

```text
previous sample -> validate -> calculate delta -> update daily ledger + state
```

- 首条 sample 只建立 baseline；
- 相同 source record 不重复入账；
- 时间乱序记录隔离为 `out_of_order`；
- uptime、TX 或 RX counter 回退时记录 reset 事件；
- 采集间隔过大时记录 gap，不把缺口伪装成零；
- daily ledger、state 和事件在同一事务内更新；
- 页面展示数据质量，不把 `gap`、`stale_source` 或 reset 误报为正常零流量。

支持 `TX`、`RX`、`TX_RX`、`MAX_TX_RX` 四种计费模式。账期以明确的业务时区计算，数据库统一保存 UTC 标准时间。

## 6. HTTP API

公共健康检查：

```text
GET /healthz
GET /readyz
```

业务 API：

```text
GET  /api/v1/assets
GET  /api/v1/assets/{id}
GET  /api/v1/assets/{id}/plans
GET  /api/v1/assets/{id}/traffic/current-cycle
GET  /api/v1/assets/{id}/traffic/daily
POST /api/v1/inventory/sync
POST /api/v1/collector/run
```

写操作包括创建/修改资产、保存套餐和录入调整。所有业务 API 默认要求 Beszel `Authorization` header；未配置认证时返回服务配置错误，而不是放行请求。

请求体限制为有限大小，响应设置 `no-store`、`nosniff`、`DENY` frame 和严格的 referrer policy。反向代理必须使用 HTTPS，并只把浏览器的 `Authorization` header 转发给 Asset。

## 7. 页面交互

- 资产列表支持搜索、刷新和按权限显示编辑入口；
- 流量图将 TX/RX 分成独立轨道，避免重叠遮挡；
- 点位支持鼠标悬停、点击锁定和键盘聚焦；
- 检查器同时显示日期、方向、可读单位和原始 bytes；
- 移动端保持图例、检查器和弹窗可读；
- 每次 UI 修改后检查桌面、窄屏、亮暗主题、弹窗滚动和实际保存流程。

## 8. 生产配置模板

以下值全部是占位符，部署时从私有配置注入：

```yaml
services:
  asset:
    image: ghcr.io/example/beszel-asset:<pinned-version>@<digest>
    container_name: beszel-asset
    restart: unless-stopped
    environment:
      BESZEL_URL: http://beszel:8090
      BESZEL_USER: asset-reader@example.com
      BESZEL_PASSWORD_FILE: /run/secrets/beszel-asset-password
      ASSET_WRITE_USERS: admin@example.com
      ASSET_DATABASE: /data/asset.db
      ASSET_LISTEN: 0.0.0.0:8091
      ASSET_COLLECT_INTERVAL: 5m
    secrets:
      - beszel-asset-password
    volumes:
      - ./asset-data:/data
    security_opt:
      - no-new-privileges:true
    cap_drop:
      - ALL
    read_only: true
    tmpfs:
      - /tmp:size=16m,noexec,nosuid,nodev

secrets:
  beszel-asset-password:
    file: ./secrets/beszel-asset-password
```

部署时应使用内部服务名或私有网络地址，不把内部地址、主机路径和真实账号写进公开仓库。镜像使用固定版本和 digest，不使用 `latest`。

## 9. Nginx 边界

公开入口、证书路径、宿主机路径和 Asset upstream 只放在私有部署配置。仓库中的 Nginx 文件是占位模板，不能直接视为生产配置。

建议：

- Asset 页面挂在 Beszel 同源路径，例如 `/asset/`；
- 旧域名只做兼容跳转，不维护第二套登录；
- Asset upstream 不发布公网端口；
- API/HTML 使用 `Cache-Control: no-store`；
- Agent WebSocket、Hub 页面和 Asset 路径分别配置超时与 header；
- 对登录、同步和手工 collector run 增加限流或网关保护。

## 10. 构建、测试与发布

```bash
go test ./...
go vet ./...
docker build --platform linux/amd64 -t beszel-asset:dev .
```

Dockerfile 使用源码多阶段构建，基础镜像按 digest 固定。发布前复核：

- Git 状态干净；
- 当前提交及全部历史不含 secret、真实环境值和数据库；
- 镜像内无 source secret、SSH 私钥或构建凭据；
- 未登录 API 返回 401 或配置未就绪错误；
- collector 运行日志不输出密码、token 或完整请求 header；
- 部署后检查容器健康、采集成功率、数据新鲜度和回滚包。

## 11. 备份与审计

SQLite 使用 online backup API 创建一致性快照，不直接复制活动 WAL 文件。备份保留策略、恢复测试和告警规则应记录在私有运维文档；公开仓库只保留脱敏后的字段和流程。
