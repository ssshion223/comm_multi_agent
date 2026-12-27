import requests,sys,os,time,json,subprocess,socket,uuid
from pathlib import Path
from config.configuration import sim_base_url,sim_token,sim_agent_id
assert sim_base_url=='http://127.0.0.1:28100/api/open/v1'
s=requests.Session();s.trust_env=False;s.headers.update({'X-Open-Token':sim_token,'X-Agent-Id':sim_agent_id})
def get(path):return s.get(sim_base_url+path,timeout=8,allow_redirects=False).json()
def log(*a):
 with open('run.log','a',encoding='utf8') as f:print(time.strftime('%H:%M:%S'),*a,file=f)
 print(*a,flush=True)
def ready(port):
 try:
  with socket.create_connection(('127.0.0.1',port),timeout=0.3):return True
 except OSError:return False
env=dict(os.environ,NO_PROXY='127.0.0.1,localhost,127.0.0.1',AGENT_BIND_HOST='127.0.0.1',PYTHONDONTWRITEBYTECODE='1')
procs={}
def agent(who):
 with open(who+'.log','ab') as f:
  procs[who]=subprocess.Popen([sys.executable,'-B','-X','utf8','-u','-m',who+'_agent.'+who+'_run'],env=env,stdout=f,stderr=subprocess.STDOUT)
try:
 rel=Path('sce20261031-conf01/sce03/net-topo.json')
 assert json.loads((Path('../data/scenarios')/rel).read_bytes())==json.loads((Path('../../logs/data/scenarios')/rel).read_bytes())==json.loads((Path('../../sorted_server/data/scenarios')/rel).read_bytes())
 assert not Path('started.json').exists() and not any(ready(i) for i in (9001,9002,9003))
 assert get('/topology')['code']==2001
 agent('ops');agent('resctl')
 for i in range(65):
  if ready(9001) and ready(9003):break
  time.sleep(.5)
 else:sys.exit('Local agents unavailable')
 log('Agents ready')
 assert get('/topology')['code']==2001
 payload=dict(requestId='local-'+uuid.uuid4().hex,suiteId=rel.parts[0],scenarioId='sce03',scriptId='script-01')
 resp=s.post(sim_base_url+'/simulation/start',json=payload,timeout=60,allow_redirects=False).json()
 log('start',resp.get('code'),str(resp.get('msg'))[:120])
 if resp.get('code')!=0:sys.exit(1)
 Path('started.json').write_text(json.dumps(resp['data'],ensure_ascii=False,indent=2),encoding='utf8')
 log(resp['data']);agent('orchestrator')
 start=time.monotonic(); seen=False; stopped=0
 while time.monotonic()-start<2600:
  time.sleep(15 if not seen else 60)
  try:
   state=get('/topology');code=state['code']
   seen=seen or code==0
   stopped=stopped+1 if code==2001 else 0
   log('elapsed',int(time.monotonic()-start),'state',code,'agents',[(n,p.poll()) for n,p in procs.items()],'snapshot',Path('json/services.json').exists())
   if stopped and seen:break
   if stopped>=4:break
  except Exception as e:log(type(e).__name__)
 log('monitor complete',seen,stopped)
finally:
 for p in procs.values():
  if p.poll() is None:p.terminate()

