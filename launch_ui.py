"""Start one more local script-01 run after the UI has torn the network down.

The first run was launched directly with POST /simulation/start while the
network container still had its default scenario.  After a run finishes the
network is torn down and /simulation/start returns 1001 "未建网".  Going
through the front-end's own /sdn-ui/start rebuilds sce03 first and then starts
script-01, while leaving the rest of the launch/monitor flow unchanged.
"""

import json
import os
import socket
import subprocess
import sys
import time
from pathlib import Path

import requests

from config.configuration import sim_agent_id, sim_base_url, sim_token


assert sim_base_url == 'http://127.0.0.1:28100/api/open/v1'
UI = 'http://127.0.0.1:28000'
SUITE = os.getenv('SDN_SUITE', 'sce20261031-conf01')
SCENE = os.getenv('SDN_SCENE', 'sce05')
SCRIPT = os.getenv('SDN_SCRIPT', 'script-01')

s = requests.Session()
s.trust_env = False
s.headers.update({'X-Open-Token': sim_token, 'X-Agent-Id': sim_agent_id})
ui = requests.Session()
ui.trust_env = False


def get(path):
    return s.get(sim_base_url + path, timeout=8, allow_redirects=False).json()


def log(*args):
    with open('run.log', 'a', encoding='utf8') as f:
        print(time.strftime('%H:%M:%S'), *args, file=f)
    print(*args, flush=True)


def ready(port):
    try:
        with socket.create_connection(('127.0.0.1', port), timeout=0.3):
            return True
    except OSError:
        return False


env = dict(os.environ, NO_PROXY='127.0.0.1,localhost,127.0.0.1',
           AGENT_BIND_HOST='127.0.0.1', PYTHONDONTWRITEBYTECODE='1')
procs = {}


def agent(who):
    with open(who + '.log', 'ab') as f:
        procs[who] = subprocess.Popen(
            [sys.executable, '-B', '-X', 'utf8', '-u', '-m', who + '_agent.' + who + '_run'],
            env=env, stdout=f, stderr=subprocess.STDOUT)


try:
    rel = Path(SUITE) / SCENE / 'net-topo.json'
    assert json.loads((Path('../data/scenarios') / rel).read_bytes()) == \
        json.loads((Path('../../logs/data/scenarios') / rel).read_bytes()) == \
        json.loads((Path('../../sorted_server/data/scenarios') / rel).read_bytes())
    assert not any(ready(i) for i in (9001, 9002, 9003))
    meta = ui.get(UI + '/sdn-ui/meta', timeout=8).json()
    log('ui meta', meta.get('ok'), meta.get('run', {}).get('status'),
        meta.get('current'))
    assert meta.get('ok') and meta.get('run', {}).get('status') in ('idle', 'finished', 'stopped')

    agent('ops')
    agent('resctl')
    for _ in range(65):
        if ready(9001) and ready(9003):
            break
        time.sleep(0.5)
    else:
        sys.exit('Local agents unavailable')
    log('Agents ready')

    response = ui.post(UI + '/sdn-ui/start',
                       json={'suite': SUITE, 'scene': SCENE, 'script': SCRIPT, 'period': 30},
                       timeout=30)
    log('ui start', response.status_code, response.text[:400])
    Path('ui_start.json').write_text(response.text, encoding='utf8')
    assert response.status_code == 200, response.text[:500]

    agent('orchestrator')
    start = time.monotonic()
    seen = False
    stopped = 0
    while time.monotonic() - start < 2600:
        time.sleep(15 if not seen else 60)
        try:
            state = get('/topology')
            code = state['code']
            seen = seen or code == 0
            stopped = stopped + 1 if code == 2001 else 0
            log('elapsed', int(time.monotonic() - start), 'state', code,
                'agents', [(n, p.poll()) for n, p in procs.items()],
                'snapshot', Path('json/services.json').exists())
            if stopped and seen:
                break
            if stopped >= 4:
                break
        except Exception as error:
            log(type(error).__name__, str(error)[:120])
    log('monitor complete', seen, stopped)
finally:
    for p in procs.values():
        if p.poll() is None:
            p.terminate()
