"""Adapt A2A structured messages to independent routing graph invocations."""
import asyncio
from dataclasses import fields, is_dataclass
import logging
import math
from collections.abc import Mapping

from a2a.helpers import (get_data_parts, new_data_part,
                         new_task_from_user_message, new_text_message)
from a2a.server.agent_execution import AgentExecutor, RequestContext
from a2a.server.events import EventQueue
from a2a.server.tasks import TaskUpdater
from a2a.types import TaskState
from a2a.utils.errors import TaskNotCancelableError

from ..routing import RoutingWorkflow
from ..data_class import (Cluster, ClusterGraph, Link, NetworkTopology, Node,
                          QoS, RoutingState, Service)

logger = logging.getLogger(__name__)


def _integer(value):
    # A2A DataPart uses protobuf Value, whose numbers are all doubles.
    return int(value) if isinstance(value, float) and value.is_integer() else value


def _adjacency(value):
    if value is None:
        return None
    return {src: {dst: set(ids) for dst, ids in row.items()}
            for src, row in value.items()}


def decode_input(data: dict) -> RoutingState:
    """Decode the agreed wire representation without filling missing input fields."""
    raw = data['network_topo']
    topology = NetworkTopology(
        {nid: Node(**node) for nid, node in raw['nodes'].items()},
        {lid: Link(**{**link, 'link_qos': QoS(**link['link_qos'])})
         for lid, link in raw['links'].items()},
        _adjacency(raw['adjacency']))
    raw = data['clusters_graph']
    clusters = ClusterGraph(
        {cid: Cluster(c['Cluster_id'], c['gateway_node'],
                      None if c['gnd_ids'] is None else set(c['gnd_ids']),
                      _adjacency(c['gnd_adjacency']),
                      _adjacency(c['uav_adjacency']))
         for cid, c in raw['clusters'].items()},
        _adjacency(raw['cluster_adjacency']),
        {nid: set(ids) for nid, ids in raw['uav2clusters'].items()})
    services = {sid: Service(**{**service,
                    'priority': _integer(service['priority']),
                    'requirement': QoS(**service['requirement'])})
                for sid, service in data['services'].items()}
    state = RoutingState(network_topo=topology, clusters_graph=clusters,
                         link_res=dict(data['link_res']), services=services)
    if 'fallback_options' in data:
        state['fallback_options'] = {k: _integer(v)
                                     for k, v in data['fallback_options'].items()}
    return state


def to_jsonable(value):
    """Encode dataclasses and graph collections; unbounded metrics become null."""
    if is_dataclass(value) and not isinstance(value, type):
        return {f.name: to_jsonable(getattr(value, f.name)) for f in fields(value)}
    if isinstance(value, Mapping):
        return {k: to_jsonable(v) for k, v in value.items()}
    if isinstance(value, (set, frozenset)):
        return [to_jsonable(v) for v in sorted(value)]
    if isinstance(value, (tuple, list)):
        return [to_jsonable(v) for v in value]
    if isinstance(value, float) and not math.isfinite(value):
        return None
    return value


class ResctlExecutor(AgentExecutor):
    """One graph per service, fresh state per request, bounded active computations."""

    def __init__(self, max_concurrency: int = 1, client=None):
        if max_concurrency < 1:
            raise ValueError('max_concurrency must be positive')
        self.routing_workflow = RoutingWorkflow(client=client)
        self.graph = self.routing_workflow.graph
        self._slots = asyncio.Semaphore(max_concurrency)

    async def execute(self, context: RequestContext, event_queue: EventQueue):
        task = context.current_task or new_task_from_user_message(context.message)
        if context.current_task is None:
            await event_queue.enqueue_event(task)
        updater = TaskUpdater(event_queue=event_queue, task_id=task.id,
                              context_id=task.context_id)
        await updater.update_status(TaskState.TASK_STATE_WORKING)
        try:
            parts = get_data_parts(context.message.parts)
            if len(parts) != 1 or not isinstance(parts[0], dict):
                raise ValueError('Expected exactly one structured JSON data part')
            async with self._slots:
                result = await asyncio.to_thread(self._plan, parts[0])
            await updater.add_artifact(
                parts=[new_data_part(result, media_type='application/json')],
                name='routing_result')
        except Exception as error:
            logger.exception('Routing task %s failed', task.id)
            await updater.update_status(
                TaskState.TASK_STATE_FAILED,
                message=new_text_message(f'{type(error).__name__}: {error}'))
            return
        await updater.update_status(TaskState.TASK_STATE_COMPLETED)

    def _plan(self, payload):
        output = self.routing_workflow.routing_plan(decode_input(payload))
        return to_jsonable({key: output[key] for key in
                           ('planning_result', 'fallback_result', 'all_routes',
                            'submission_receipts', 'submission_request_ids')})

    async def cancel(self, context: RequestContext, event_queue: EventQueue):
        raise TaskNotCancelableError('Routing computation does not support cancellation')
