# beszel-asset

基于 Beszel Hub/Agent 的 VPS 资产、成本、到期日与套餐流量中心。

Asset 是独立的 Go 服务和 SQLite 数据库：通过 Beszel 公开 REST API 使用只读账号采集网卡累计 counter，页面/API 负责资产、套餐、账期和流量账本。运行时不复制 SSH 私钥、不登录 VPS，也不读取 Beszel SQLite。

## 本地开发

未配置 `BESZEL_URL` 时，服务默认拒绝启动。仅在本机开发时显式开启未认证模式；该模式只能绑定 loopback 地址：

```bash
ASSET_ALLOW_UNAUTHENTICATED_DEV=true \
go run ./cmd/asset-server -db ./data/asset.db
```

浏览器打开 `http://127.0.0.1:8091/`。未认证开发模式不允许用于生产或对外监听。

## 生产配置

生产环境必须配置 Beszel 认证和受保护的密码文件：

```bash
BESZEL_URL=https://monitor.example.com \
BESZEL_USER=asset-reader@example.com \
BESZEL_PASSWORD_FILE=/run/secrets/beszel-asset-password \
ASSET_WRITE_USERS=admin@example.com \
ASSET_LISTEN=0.0.0.0:8091 \
ASSET_DATABASE=/data/asset.db \
ASSET_COLLECT_INTERVAL=5m \
go run ./cmd/asset-server
```

`asset-reader@example.com` 应是最小权限的 Beszel readonly 账号；密码只通过 secret 文件注入。`ASSET_WRITE_USERS` 是允许编辑资产、套餐和调整记录的 Beszel 邮箱白名单。

Asset 页面复用 Beszel 同源登录态，浏览器发送的 Beszel token 由 Asset 后端向 Hub 校验。未登录、登录过期或没有编辑权限时，API 分别返回认证/授权错误，不提供第二套浏览器密码。

## 服务器自动同步与网卡识别

Asset 使用 Beszel system ID 作为唯一关联键：

- **物理网卡自动识别**：新 Agent 被 Hub 授权后，collector 在发现并创建资产时会自动过滤虚拟接口与带外管理口（如 `lo`、`docker*`、`veth*`、`lxcbr*`、`idrac`/`ilo`/`bmc` 等），结合实时收发速率与累计流量选出活跃物理主网卡（兼容 `eth0`、`ens*`、`enp*`、`eno*` 等命名），配置套餐后开始 baseline 和流量账本采集。
- **多网卡可视化候选选择**：在“新增/编辑服务器”弹窗中，前端会根据当前填写的 Beszel system ID 调用 `GET /api/v1/systems/{systemID}/interfaces`（对非管理员账号按 Hub 系统可见性校验权限），展示候选网卡胶囊、累计流量与“推荐”标记；检测到多块活跃物理网卡时给出确认提示，支持一键点选填入计费网卡。
- **删除同步与细粒度共享账本保护**：服务器从 Beszel Hub 删除后，后台轮询与页面同步会自动下架对应资产（未绑定 system ID 的手工资产不受影响）。在 `SHARE_ALL_SYSTEMS=false` 细粒度共享模式下，若非管理员采集账号被单独撤销某台已配套餐或已有历史账本机器的可见权限，后台仅对其做软归档保护而不物理删库；待重新共享或管理员执行权威同步确认机器仍存活时，原有套餐与历史流量账本自动无损恢复。

## 流量与账期

- 支持 `TX`、`RX`、`TX_RX`、`MAX_TX_RX` 四种计费模式。
- 首条采样只建立 baseline，重复记录、乱序、重启、counter reset 和 gap 都会保留质量状态。
- 流量图提供 TX/RX 共用坐标轴、悬停/点击检查器、原始字节数和键盘可操作的具体数值。
- 价格按主要货币单位输入，保存为整数 minor units；配额按 MB/GB/TB/PB 输入，保存为 bytes。
- 汇率通过可配置的无密钥参考接口按日缓存；外部接口失败时使用最近成功值或内置近似值。

## 构建与测试

流量图使用轻量的 uPlot 浏览器资源；升级或重新生成静态资源时执行：

```bash
npm ci
npm run build:traffic-chart
```

Dockerfile 使用源码多阶段构建，不依赖未提交的本地二进制：

```bash
go test ./...
go vet ./...
docker build --platform linux/amd64 -t beszel-asset:dev .
```

生产镜像应使用固定版本和 digest，并通过受保护的 secret/运行时环境注入账号信息。不要把 `.env`、证书、私钥、密码文件、数据库或构建产物提交到仓库。
