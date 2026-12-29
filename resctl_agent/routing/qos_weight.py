"""Estimated per-second QoS contribution. Media quality uses the original priority."""
import logging

SIMULATION_DURATION_SEC = 1800
MIN_EFFECTIVE_DURATION_SEC = 60
SCALE = 1_000_000  # Integer objective keeps search bounds and ties deterministic.
logger = logging.getLogger(__name__)


def effective_seconds(service):
    offset = max(0, service.start_offset_sec)
    return max(MIN_EFFECTIVE_DURATION_SEC, SIMULATION_DURATION_SEC - offset)


def qos_units(service):
    share = 10 if service.service_type == 'data' else 7
    duration = effective_seconds(service)
    return (service.priority * share * (SCALE // 10) * SIMULATION_DURATION_SEC
            + duration // 2) // duration


def log_weights(candidates, info, reported):
    services = [c.service for c in candidates]
    dynamic = [s for s in services if s.start_offset_sec > 0]
    logger.info('[QOS_TIME] services=%d dynamic=%d priority_sum=%d weighted_qos=%.6f max_factor=%.3f',
                len(services), len(dynamic), info['priority_sum'], info['weighted_qos'],
                max((SIMULATION_DURATION_SEC / effective_seconds(s) for s in dynamic), default=1))
    for s in services:
        first = s.start_offset_sec > 0 and s.service_id not in reported
        if first or logger.isEnabledFor(logging.DEBUG):
            duration = effective_seconds(s)
            logger.log(logging.INFO if first else logging.DEBUG,
                       '[QOS_TIME] service=%s priority=%d type=%s offset=%ds effective=%ds factor=%.3f weight=%.6f',
                       s.service_id, s.priority, s.service_type, s.start_offset_sec, duration,
                       SIMULATION_DURATION_SEC / duration, qos_units(s) / SCALE)
            if first:
                reported.add(s.service_id)
