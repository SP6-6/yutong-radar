import gzip,json,time,os,zmq,xml.etree.ElementTree as ET
from datetime import datetime,timezone
from pathlib import Path

def now(): return datetime.now(timezone.utc).isoformat()
def load(path,default):
    try: return json.loads(Path(path).read_text())
    except (OSError,ValueError): return default
old=load('buses.json',{})
fleet=old.get('fleet',{})
lines=load('lines.json',{})
buses={}; messages=errors=0
ctx=zmq.Context(); s=ctx.socket(zmq.SUB); s.setsockopt(zmq.LINGER,0)
s.setsockopt_string(zmq.SUBSCRIBE,'/ARR/KV6'); s.connect('tcp://pubsub.besteffort.ndovloket.nl:7658')
end=time.monotonic()+120
while time.monotonic()<end:
    if not s.poll(1000): continue
    try:
        raw=s.recv_multipart()[-1]; root=ET.fromstring(gzip.decompress(raw) if raw.startswith(b'\x1f\x8b') else raw); messages+=1
        for e in root.iter():
            f={c.tag.split('}')[-1].lower():c.text for c in e if c.text is not None}
            if not f.get('vehiclenumber','').isdigit(): continue
            n=int(f['vehiclenumber']); b=buses.setdefault(n,{}); b.update(f); b.update(vehicle=n,updated=now())
            code=b.get('lineplanningnumber',''); info=lines.get(code,{})
            b['line']=info.get('line'); b['destination']=info.get('destinations',{}).get(str(b.get('journeynumber','')))
    except Exception as exc:
        errors+=1; print(exc,flush=True)
s.close(); ctx.term()
for n,b in buses.items():
    if not 4421<=n<=4471: continue
    entry=fleet.setdefault(str(n),{'first':b['updated'],'history':[]})
    entry['last']=b['updated']; entry['latest']=b
    history=entry['history']; history.append({k:b.get(k) for k in ('updated','lineplanningnumber','line','destination','journeynumber','rd-x','rd-y','punctuality')}); entry['history']=history[-200:]
result={'updated':now(),'messages':messages,'errors':errors,'connected':messages>0,'count':len(buses),'buses':list(buses.values()),'fleet':fleet}
Path('buses.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)); print('Berichten:',messages,'Voertuigen:',len(buses))
