# FC-Node

FC-Node 是 Catboard 节点后端，支持 Shadowsocks、VMess、VLESS、Trojan、TUIC、Hysteria 2、AnyTLS 和 FCN v1、v2、v3。

## 自动发布

推送到 `main`（包括合并 PR）后，Build and Release 按最高正式标签递增补丁号，例如 `v0.8.1` 升至 `v0.8.2`。测试、Linux amd64 / arm64 打包、安装验证和校验通过后，工作流才创建标签并发布 Latest。连续推送时只发布仍处于主线顶端的提交。已打标签的同一提交重跑会复用版本号。

仓库需允许发布任务使用 `contents: write` 创建标签及 Release。PR 检查与手动运行工作流不会自动发布。仍可手动推送主线上的正式版本标签。发布不会自动升级服务器。

## 部署节点

在 Catboard 中保存节点，复制一键安装指令，在 Linux amd64 或 arm64 服务器以 root 执行。安装器选择对应架构的发行包并校验 SHA-256。从面板同步协议、账号、证书和流量配置。同一个节点 ID 再次执行会升级原有 native 服务。

现有 FastCat v2 节点需要在面板里改用受支持的协议。迁移前先核对旧服务使用的端口与证书路径，并在切换端口时停用旧服务。FCN v1 和 v2 可使用面板配置的证书或固定服务端公钥，FCN v3 使用受信任的证书。按面板配置放行对应的 TCP 或 UDP 端口。

## 设备管理与在线统计

设备配额由面板和设备网关管理。FC-Node 保留账号授权、用户列表有效期检查、限速和流量上报。节点只为在线统计记录来源 IP，继续向 `/api/v1/server/UniProxy/alive` 上报，不再请求 `alivelist`，也不根据 `device_limit` 或来源 IP 数量拒绝连接。

多入口转发时，统计中的 IP 可能是前置出口地址。在线 IP 数不能代表实际设备数。若用户可复制有效订阅凭证在第三方客户端连接，设备网关的登录限制可能无法覆盖这类连接。

## FCN v3 前置转发与连接容量

每个节点实例独立计算 QUIC 连接数。默认上限为 2048，单 IP 上限默认关闭，空闲超时默认 60 秒。已有配置无需修改。在本地配置的 `Nodes` 对应条目内可选填以下字段。

```json
"FCNV3": {
  "MaxConnections": 2048,
  "MaxConnectionsPerIP": 0,
  "IdleTimeoutSeconds": 60,
  "MaxQUICStreams": 256,
  "MaxStreams": 8192,
  "MaxStreamsPerConnection": 128,
  "MaxUDPStreams": 2048,
  "MaxUDPStreamsPerConnection": 64,
  "MaxPendingStreams": 256,
  "StreamWaitMillis": 500
}
```

`MaxConnections` 为 0 时使用默认总上限。单 IP 上限不得超过总上限，多个用户共用前置出口时建议保持 0。空闲超时可设 5 至 600 秒，0 使用默认值，实际超时还取决于对端协商。以上均为按需使用的上限。已显式配置的值继续生效。单连接业务流上限不能超过 QUIC 双向流和实例总流数上限。UDP 占用总流配额，UDP 上限不能超过相应总流上限。缩小总量时可省略子限额，使默认值随父级上限收紧。

认证通过后才允许等待。实例等待队列可设 1 至 4096，等待时间可设 1 至 500 毫秒。释放容量后按顺序唤醒首个符合条件的请求。队列满或等待超时返回 HTTP 503，认证失败返回 403。建立 QUIC 连接时的总量和单 IP 检查仍在 HTTP 之前执行。服务端 QUIC 握手空闲超时和上游建立超时均为 8 秒，UDP 空闲回收默认 60 秒。

Linux 管理菜单「查看节点状态」按当前服务 PID 和节点编号读取 /run 下的容量快照，每 5 秒采样，超过 15 秒的快照不显示。连接、总流和 UDP 占用率中最高值达到 70% 提示繁忙，超过 90% 提示容量紧张。若服务无权写入 /run，请查看日志。上线时先用单实例观察内存、文件描述符、队列和超时，再逐步扩容。

启动及每分钟统计变化时，查看日志 `FCN v3 QUIC capacity`。其中 `active` 为当前占用，`peak` 为峰值，`accepted`、`released` 为累计接收和释放数，`global_rejected`、`source_rejected` 为累计总量及单 IP 超限次数。计数随实例重启重置。超限时另有 `FCN v3 QUIC connection rejected` 日志，同类每 10 秒最多一条，计数不受影响。

## 上游与许可证

上游源码基线为 [v2node 5c2360f](https://github.com/wyx2685/v2node/commit/5c2360f95db39f61271e701eabdee200ba8075ea)。
原 v2node 源码及其许可证见 [LICENSE](LICENSE)。引入的 Mihomo 代码保留
[原许可证](internal/fastcatv2/LICENSE-mihomo)。

<details>
<summary>v2node 上游说明</summary>

# v2node
A v2board backend base on moddified xray-core.
一个基于修改版xray内核的V2board节点服务端。

**注意： 本项目需要搭配[修改版V2board](https://github.com/wyx2685/v2board)**

## 软件安装

### 一键安装

```
wget -N https://raw.githubusercontent.com/wyx2685/v2node/master/script/install.sh && bash install.sh
```

## 构建
``` bash
GOEXPERIMENT=jsonv2 go build -v -o build_assets/v2node -trimpath -ldflags "-X 'github.com/fastcat920/FC-Node/cmd.version=$version' -s -w -buildid="
```

## Stars 增长记录

[![Stargazers over time](https://starchart.cc/wyx2685/v2node.svg?variant=adaptive)](https://starchart.cc/wyx2685/v2node)

</details>

## FCN v1 / FCN v2

Next 单连接正式名称为 **FCN v1**，恢复状态选路正式名称为 **FCN v2**。两者已接入标准节点生命周期、账号 UUID、限速与计量；部署与兼容性见 [FCN 接入说明](deploy/fcn.md)。

## FCN v3

FCN v3 通过 HTTP/3 CONNECT 转发 TCP，并通过 CONNECT-UDP 转发 UDP。标准 V2Node 节点使用面板的账号、路由、限速和流量统计。证书要求、部署方式与已知限制见 [FCN v3 接入说明](deploy/fcn-v3.md)。

## 项目名称与升级兼容

GitHub 仓库为 fastcat920/FC-Node，程序命令为 fc-node，版本输出使用 FC-Node。
新节点默认使用 /etc/fc-node/native-ID 与 fc-node-native-ID.service。
安装器检测到旧的 catnode-native-ID 服务或目录时，会继续使用该安装位置。
旧面板下发的 catnode_dns 字段继续兼容，新字段为 fc_node_dns。
已存在的 catnode-geo 缓存继续复用。

## 服务器管理

安装新发行包后，在 Linux systemd 服务器执行 `sudo fc-node` 打开管理菜单。
管理入口位于 `/usr/local/bin/fc-node`，可以选择节点后查看状态、启停、日志、
更新、回退、配置检查和卸载。旧的 `catnode-native-ID.service` 会自动识别。

```bash
fc-node status
fc-node version --all
fc-node logs --instance catnode-native-100 --follow
sudo fc-node restart --instance catnode-native-100
sudo fc-node check -c /etc/catnode/native-100/config.json
sudo fc-node update --instance catnode-native-100
sudo fc-node update --all --version vX.Y.Z
sudo fc-node rollback --instance catnode-native-100
sudo fc-node uninstall --instance catnode-native-100
```

`--instance` 使用 status 显示的完整实例名，也接受 .service 后缀。
无参数命令在终端显示菜单，在脚本或管道中显示帮助。

交互菜单中，3 启动、4 停止、5 重启、7 更新、8 回退和 9 检查配置均支持批量选择。
按当前显示的序号输入 `1,3,5`、`1-5`、`1,3-5` 或 `all`，也可以输入单个实例完整名称。
支持中文逗号，重复序号只执行一次。直接回车选择全部节点，输入 `0` 返回。任意序号无效时整批不执行。
6 查看日志和 11 卸载只允许单选，直接回车返回，卸载需要再次输入实例完整名称确认。

菜单中的“添加节点”下载最新正式 Release，安装器隐藏输入面板 Token。
同一 ID 已存在时拒绝添加，避免覆盖另一个面板的节点。

更新解析确定的 Release 标签并显示发布时间，校验安装包 SHA-256 和程序版本，
用新程序检查现有配置后替换。原程序保存为同目录的 `.previous`。
原本停止的服务保持停止；运行中的服务更新后会检查连续数次 active 状态，
失败时恢复旧程序。同批更新只下载一次安装包，已完成的节点保留各自回退文件。
交互菜单按选择顺序逐个执行，单个实例失败后继续，并汇总成功数及失败实例。
命令行 `update --all` 遇到失败仍立即停止。
这项启动检查不能替代客户端的实际连通测试。回退旧版缺少 check 命令时，
使用当前管理程序校验配置，启动失败仍会恢复当前版本。

check 会连接面板验证用户、证书、Geo 数据、DNS 和路由，可能创建节点缓存，
自动证书模式也可能执行证书申请；它不会启动代理入站监听器。
version --all 分别查询磁盘程序和运行进程版本，显示程序路径与可用的构建提交信息。

卸载默认保留配置、证书与待上报流量。加 `--purge` 会删除整个实例目录，
两种模式都需要输入实例完整名称确认。管理入口保留供其他节点使用。
该功能随新 Release 发布后，已有服务器需要先安装该发行包才能使用菜单。

### 路由数据库自动补齐

面板路由或 DNS 域名列表使用 `geosite:netflix`、`geoip:cn` 等规则时，FC-Node 检查本机 Xray 数据文件。未配置自定义来源且缺少文件时，按需从 Loyalsoldier/v2ray-rules-dat 的 release 分支下载，失败再试同项目 GitHub Release。仅使用普通域名、IP 且未配置来源的节点不下载。手动放置的文件仍由管理员维护。自定义 GeoData URL 和 SHA256 优先，不会自动切换来源。

Linux root 实例按库共享 /var/cache/fc-node/geo，可用环境变量 FC_NODE_GEO_CACHE 指定受信任的绝对目录。默认每 24 小时检查一次。管理菜单「查看节点状态」显示可用库和文件时间。每个节点独立保留已验证快照，重启优先使用已接受的快照。刷新失败沿用旧库，热更新规则无效则保留运行中的实例。首次使用且无法获取所需库时，启动检查会失败，避免静默跳过路由。可提前执行 fc-node check -c 配置文件路径 验证。
