"""Scoped fast repair. The residual supplied by OPS excludes only background."""
import logging
from .quality import Quality


def scope(data):
    impact = data.get("impacts") or {}
    if not impact:
        return data
    focused = {sid: s for sid, s in data["services"].items() if sid in impact and s.status}
    residual = dict(data["link_res"])
    quality = Quality(data)
    for sid, svc in data["services"].items():
        if sid in focused or not svc.status:
            continue
        for rid in quality._keys(svc.src_node_id, svc.paths):
            residual[rid] -= svc.requirement.bandwidth_bps
    logging.info("Fast repair: impacts=%s active=%s", impact, sorted(focused))
    return {**data, "link_res": residual, "services": focused}
