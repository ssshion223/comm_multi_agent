"""按场景记录可重放的链路状态。只用服务器时间，时间单位为微秒。"""
from itertools import groupby


def link_state(topology, edge, residual):
    """每条链路只存一份 QoS 和两份剩余带宽。断链和任一端离线均不可用。"""
    q = edge.link_qos
    live = (edge.up and topology.nodes[edge.src_node_id].online
            and topology.nodes[edge.dst_node_id].online and q.bandwidth_bps > 0)
    if not live:
        return (False, 0, 0, 0, 0, 0, 0)
    return (True, q.delay_ms, q.jitter_ms, q.ber, q.packet_loss_rate,
            max(0, residual["pos-" + edge.link_id]), max(0, residual["neg-" + edge.link_id]))


class ReliabilityHistory:
    """压缩相邻相同状态。只发送变动过的链路，未变动的使用现有快照。"""
    def __init__(self, start_us):
        self.start = self.end = int(start_us)
        self.current = {}
        self.since = {}
        self.closed = {}

    def record(self, ts_us, topology, residual):
        # 首次快照采集期间的排队事件，以及延迟到达的事件，不回写已结算区间。
        stamp = max(self.end, int(ts_us))
        for lid, edge in topology.links.items():
            value = link_state(topology, edge, residual)
            old = self.current.get(lid)
            if old == value:
                continue
            if old is not None and stamp > self.since[lid]:
                self.closed.setdefault(lid, []).append((stamp - self.start, *old))
            self.since[lid] = stamp
            self.current[lid] = value
        self.end = stamp

    def snapshot(self):
        duration = self.end - self.start
        if not duration:
            return {}
        # 每条记录表示 [上一终点, 本终点) 上的状态。相对时间避免传输大时间戳。
        rows = {}
        for lid, history in self.closed.items():
            rows[lid] = list(history)
            if history[-1][0] < duration:
                rows[lid].append((duration, *self.current[lid]))
        return {"duration_us": duration, "links": rows}

    def advance(self, watermark):
        """最后一条事件与轮询时刻之间，网络维持最后一次记录的状态。"""
        self.end = max(self.end, int(watermark))


def _changes_budget(topology, event):
    """跳过重复在线通知等无状态变化的中间时刻，原事件仍交给资源评估节点。"""
    p = event["payload"]
    if event["type"] == "service_state_changed":
        return p["serviceId"].startswith("BGV")
    if event["type"] == "node_state_changed":
        node = topology.nodes.get(p["nodeId"])
        return node is not None and "state" in p and node.online != (p["state"] == "online")
    if event["type"] == "link_state_changed":
        edge = topology.links.get(p["linkId"])
        if edge is None:
            return False
        if p["event"] in ("link_up", "link_down"):
            return edge.up != (p["event"] == "link_up")
        return p["event"] == "param_change"
    return False


def apply_events(history, manager, analyzer, events, client, watermark):
    """按时间更新中间带宽预算。最后一组交给工作流原有的资源评估节点处理。"""
    def timestamp(event):
        stamp = int(event["tsUs"]) if event.get("tsUs") is not None else watermark
        return max(history.end, stamp)

    indexed = sorted(events, key=timestamp)
    batches = groupby(indexed, key=timestamp)
    groups = [(ts, list(batch)) for ts, batch in batches]
    notify = all_path_batch(indexed)
    changed = False
    # 同一业务多次变更时，状态接口只能返回最新路径。早期变更保留预测占用，
    # 不能把最后一条实际路径提前写进过去的区间。
    last_path = {}
    for event in indexed:
        p = event["payload"]
        if event["type"] == "service_state_changed" and p.get("pathChanged"):
            last_path[p["serviceId"]] = event
    for i, (ts, batch) in enumerate(groups):
        adjusted = []
        for event in batch:
            p = event["payload"]
            if (event["type"] == "service_state_changed" and p.get("pathChanged")
                    and last_path[p["serviceId"]] is not event
                    and p["serviceId"] in analyzer.services):
                event = dict(event, payload=dict(p, pathChanged=False))
            adjusted.append(event)
        intermediate = i < len(groups)-1 and any(
            _changes_budget(manager.topology, event) for event in adjusted)
        manager.topo_event_update(adjusted)
        ids = analyzer.service_event_update(adjusted, client, notify_path_only=False)
        changed |= analyzer.budget_changed
        if ids:
            with analyzer.services_lock:
                manager.bind_uav_masters(analyzer.services, service_ids=ids)
        if intermediate:
            analyzer.link_budget_compute(manager.topology, intermediate=True)
            history.record(ts, manager.topology, analyzer.residual_bw)
    if notify and changed and analyzer.on_qos_changed:
        analyzer.on_qos_changed()
    return groups[-1][0] if groups else watermark


def all_path_batch(events):
    return all(e["type"] == "service_state_changed" and e["payload"].get("pathChanged")
               for e in events)
