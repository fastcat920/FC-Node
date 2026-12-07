# FCN v1 / FCN v2

FCN v1 是已测试的 Next 单连接配置；FCN v2 是恢复状态选路配置。两者是 FCN 的两个固定客户端调度配置，共用 FCN/1 线格式、QUIC、TLS 1.3、BBR 和账号认证。它们不是原有 FastCat HTTPS v1/v2，也不是 TUIC 或 Hysteria 的别名。

| 面板类型 | 订阅 | 客户端策略 |
|---|---|---|
| `fcn-v1` / FCN v1 | `type: fcn`, `version: 1` | 一个连接池，保留受限连接轮换 |
| `fcn-v2` / FCN v2 | `type: fcn`, `version: 2` | 两个连接池，按恢复状态为新业务选路 |

不重放已发送业务。没有 H2 备用入口。QUIC 不可用时连接失败，不切换到其他协议。

## 面板、订阅与授权

直接在 V2node 节点编辑页选 FCN v1 或 FCN v2；无需借用 VLESS 类型。填写节点域名、连接端口、服务端口、权限组、倍率，以及与客户端 SNI 匹配的有效 TLS 证书配置。公网放行 **UDP 服务端口**。TCP 业务也通过 QUIC 流承载。

账号权限、到期、流量、限速和在线 IP 管理复用现有 V2node 接口。用账号 UUID 派生认证密钥，OPEN 的 HMAC 绑定 TLS exporter 和随机 nonce。不额外签发设备证明或维护授权目录。UUID 是秘密凭证，不应公开。

新版 App 根据原生核心导出的 `fastCatSupportsFCN` 自动添加 `fc_fcn=1`。FCN 下发不按客户端版本过滤，只按正常账号权限组规则。客户端实际连接仍需支持该协议及所选验证方式。加密订阅信封仍为 `fastcat-v1`，与传输协议版本无关。

```yaml
- name: FCN v2
  type: fcn
  version: 2
  server: node.example
  port: 443
  sni: node.example
  uuid: <account-uuid>
  udp: true
```

## 部署

节点编辑页生成 CatNode `--native` 命令。发布包内也可直接运行：

```sh
bash install.sh --native --api-host https://panel.example --node-id 123
```

未传 token 时隐藏输入，或使用 `--api-key-file`。服务为 `catnode-native-123.service`，配置在 `/etc/catnode/native-123/config.json`，权限 600；协议、用户和证书设置从面板同步，支持原有文件/远程/ACME 证书配置。文件证书在新握手时重新读取，续期后无需中断现有连接。

FCN 对应 **CatNode v0.5.0**。面板生成的下载命令固定使用此版本；不能用旧 v0.4.0 包部署 FCN。发布包含 Linux amd64/arm64 的 tar 包、SHA256 校验文件和 bootstrap；本地均完成交叉编译。

## 计量

FCN 已认证连接进入 CatNode 原有 Xray dispatcher，复用路由、限速、在线 IP 和按 UID 的上下行计数。计费统计业务载荷，不把 QUIC、TLS、重传等网络开销计入账号用量；面板继续应用节点倍率。

计数抽取使用原子交换。每批上报前写入节点状态目录，正常停机时保存尾批。默认目录为配置文件同目录的 `traffic/<面板与节点身份哈希>/`，可用节点字段 `TrafficDir` 修改。进程重启后会发送 `*.pending.json`。上报使用稳定的 X-Traffic-Batch-ID，面板需要自行支持事务去重。连接建立前拨号失败会重试；请求可能已送达但未收到成功确认时保留 `*.unconfirmed.json`。核对面板后，确定未入账才将后缀改回 `.pending.json`。强制终止仍可能损失本周期尚未落盘的计数。

可在 Nodes 的节点对象中配置 `"MaxUserStaleness": "30m"`。默认 0 表示禁用。超过时限后拒绝新的代理转发，成功应用名单或收到 HTTP 304 后恢复；已建立的转发继续。每个节点运行独立的路由、DNS 和监听器，面板配置刷新时先构建候选核心。切换成功可能中断该节点的连接，其他节点继续运行。

## 当前限制

UDP 使用独立认证关联及 QUIC DATAGRAM，有效 UDP 载荷上限 1100 字节，超限返回错误；没有新增分片能力。FCN 不继承旧 FastCat v2 的 ECH、共享 HTTPS 网站或 H2/H3 自动选路。默认验证域名和证书，不提供跳过校验选项。当前验证不代表隐蔽性评估或跨网络性能保证。

## 自检

```sh
go test ./...
(cd protocol/fcn && go test -race ./...)
go test -race ./core ./node -run 'TestFCN|TestFailedTraffic'
python3 tools/sync-fcn.py /path/to/FastCatAPP --check
```

`protocol/fcn` 为规范实现；App 内置副本需用同步脚本保持完全一致。BBR 实现保留 Mihomo 原有代码及 GPL 授权声明。

## 自签证书 + 固定公钥（2026-11-24）

新增显式 `tls-trust: spki` 与 `server-public-key-pins`。使用 SHA256(DER SubjectPublicKeyInfo)，仍验证叶证书名称、有效期和服务器认证用途。错误 pin、缺失 pin 或格式错误会失败；不会回退到 CA 或跳过校验。

面板管理模式生成含 SAN 的 ECDSA P-256 证书，使用现有 `remote` 证书配置发给节点；CatNode v0.5.0 的服务端已支持，不要求仅为此功能重新部署。到期前用同一密钥续签不改变 SPKI。换密钥需明确操作并刷新订阅，当前面板不提供双阶段零中断换钥。

节点可使用 `www.bing.com` 作为自签证书名称，但身份来自固定公钥，不代表 Bing 官方身份；没有因此验证隐蔽性提升。已有 CA 节点不会自动转换。节点下发仅按账号权限组，不按 FCN 能力标记筛选。

## Xray / FCN 节点的 Geo 与 DNS 策略

在本地配置的 `Nodes` 数组中，给需要托管规则的节点加入以下字段。示例中的规则包地址需替换为实际的数据源。

```json
{
  "GeoData": {
    "GeoSite": {"URL": "https://rules.example/geosite.dat"},
    "GeoIP": {"URL": "https://rules.example/geoip.dat"},
    "RefreshInterval": "24h"
  },
  "DNS": [
    {"Address": "192.0.2.53", "Port": 53, "Domains": ["geosite:cn"], "Via": "Default"},
    {"Address": "https://resolver.example/dns-query", "Via": "Default"}
  ]
}
```

两个数据源均可单独启用，可选的 `SHA256` 接受 64 位十六进制摘要。刷新间隔默认 24 小时，单个数据源上限 64 MiB。节点在 Xray 资源目录的 `catnode-geo/` 下按面板和节点身份缓存文件。启用前确保服务账号可写该目录；可用 `XRAY_LOCATION_ASSET` 指定 Xray 资源根目录。域名路由和 DNS 的 `Domains` 可引用 `geosite:分类`，IP 路由可引用 `geoip:分类`。更新会检查摘要、数据格式及策略引用。候选核心通过校验并启用后才记录已接受版本，重启可复用缓存。规则内容变化会触发该节点重载，可能中断其现有连接。

DNS 上游支持 IP（UDP，可指定 Port）、`tcp://` 和 `https://`；URL 的端口直接写在 URL 中。Via 填写本节点的出站标签，默认值为 `Default`。为指定域名匹配上游时，可另设无 Domains 的上游处理其余查询。面板配置响应可以用 `catnode_dns` 下发同样的数组（字段名使用小写）；本地 Nodes 显式配置的 DNS 优先。未知出站与递归引用 `dns_out` 会导致候选策略被拒绝。

## 证书与重载

自动管理的证书存放在节点的 `TrafficDir/<身份哈希>/certificates/<模式>/`。自签和 ACME 模式会尝试迁移域名匹配的旧证书；file 模式继续支持旧文件及外部续期。显式配置的证书、私钥路径优先。remote 模式在节点切换前校验证书与私钥是否配对，新核心使用本次面板下发的证书。面板轮询产生的重载按面板地址和节点 ID 合并；本地配置文件变化时核对全部节点。
