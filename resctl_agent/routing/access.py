"""Resolve endpoint attachments exclusively from the OPS node binding."""
def endpoint_access(topology, service):
    result = []
    for nid in (service.src_node_id, service.dst_node_id):
        node = topology.nodes.get(nid)
        if node is None or not node.online:
            raise ValueError(f'endpoint unavailable: {nid}')
        if node.kind == 'ground':
            result.append((nid, None))
            continue
        lid = node.master_link_id
        link = topology.links.get(lid)
        if link is None or nid not in (link.src_node_id, link.dst_node_id):
            raise ValueError(f'invalid OPS master_link_id: {nid} -> {lid}')
        gnd = link.dst_node_id if link.src_node_id == nid else link.src_node_id
        other = topology.nodes.get(gnd)
        if not link.up or other is None or other.kind != 'ground' or not other.online:
            raise ValueError(f'bound access unavailable: {nid} -> {lid} -> {gnd}')
        result.append((gnd, lid))
    return result


def allowed_link(topology, service, lid):
    link = topology.links[lid]
    for nid in (link.src_node_id, link.dst_node_id):
        node = topology.nodes[nid]
        if node.kind != 'ground':
            if nid not in (service.src_node_id, service.dst_node_id) or node.master_link_id != lid:
                return False
    return True
