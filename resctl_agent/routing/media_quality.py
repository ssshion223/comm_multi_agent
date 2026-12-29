SWITCH_LOSS = {'video': 0.05, 'voice': 0.05, 'image': 0.03}


def media_quality(service, path):
    """Static proxy, not measured receiver MOS."""
    q, req = path.qos, service.requirement
    if service.service_type == 'data':
        return 0.0
    if service.service_type == 'image':
        return 0.5 + 0.5 * (1 - q.packet_loss_rate) ** 900
    weights = (45, 25, 15, 10, 5) if service.service_type == 'voice' else (35, 20, 5, 10, 30)
    names = ('packet_loss_rate', 'jitter_ms', 'delay_ms', 'ber')
    score = sum(w * max(0, 1 - getattr(q, k) / getattr(req, k))
                for k, w in zip(names, weights) if getattr(req, k))
    if q.bandwidth_bps:
        score += weights[-1] * max(0, 1 - req.bandwidth_bps / q.bandwidth_bps)
    return score / 100
