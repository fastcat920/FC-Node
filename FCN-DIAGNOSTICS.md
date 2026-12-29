# FCN v3 节点超时排查

开启 info 日志，按 node_id 查找 FCN v3 path quality。启动时记录一次，以后约每分钟一次。对照客户端时间时先统一时区。日志只包含聚合指标，不记录请求目标和用户标识。

- live_sent、live_lost 和 live_loss_ppm 是当前存活连接自建立以来的发包量、判丢数和每百万包判丢数。连接退出后总数可能下降。avg_rtt_us 和 max_rtt_us 按有平滑 RTT 的连接统计，单位微秒。
- rx_stalled_peak 是本周期内每 5 秒采样时，存在活动流且发包增加但收包无进展的连接数峰值。短连接可能漏采，单个样本不能证明断网。
- udp_socket_drops 为 Linux 当前监听套接字的累计丢包。udp_drops_available=false 时无法读取，不能按零处理。
- global_denied、conn_denied、udp_global_denied、udp_conn_denied 分别统计最终被拒的全局流、单连接流、全局 UDP 流、单连接 UDP 流。按首次阻塞原因归类，排队后成功或取消不计。
- dns、tcp_dispatch、udp_dispatch 的 total、failed、timeouts 分别表示尝试、失败和失败中明确超时的次数。Xray 调度成功仅表示已取得转发通道。
- tcp_first_read 统计首次收到数据或读取出错的 TCP 通道。未收到数据就关闭也计入失败，仍在等待的读取不计入总数。只有底层明确返回超时才记为超时，未新增读超时。无法单靠该指标区分远端 TCP 建连和应用响应耗时。

拒绝和出站统计按节点实例累计，比较相邻日志增量。若拒绝量持平，先对照套接字丢包和 QUIC 停滞，再检查 DNS、调度及首次读取失败。前置转发与客户端网络仍需同一时段对照。
