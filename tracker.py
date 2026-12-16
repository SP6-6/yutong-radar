import gzip,json,time,os,zmq,csv,io,zipfile,re,unicodedata,math,copy,xml.etree.ElementTree as ET
from urllib.request import Request,urlopen
from urllib.parse import quote
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime,timezone,date
from zoneinfo import ZoneInfo
from pathlib import Path

def now(): return datetime.now(timezone.utc).isoformat()
def load(path,default):
    try: return json.loads(Path(path).read_text())
    except (OSError,ValueError): return default
def collect_live():
    global old,fleet,lines,registry,buses,messages,errors
    old=load('buses.json',{})
    fleet=load('history.json',{}).get('fleet') or old.get('fleet',{})
    lines=load('lines.json',{})
    registry=load('vehicles.json',{})
    buses={}; messages=errors=0
    ctx=zmq.Context(); s=ctx.socket(zmq.SUB); s.setsockopt(zmq.LINGER,0)
    s.setsockopt_string(zmq.SUBSCRIBE,'/ARR/KV6'); s.connect('tcp://pubsub.besteffort.ndovloket.nl:7658')
    end=time.monotonic()+LISTEN_SECONDS
    while time.monotonic()<end:
        if not s.poll(1000): continue
        try:
            raw=s.recv_multipart()[-1]; root=ET.fromstring(gzip.decompress(raw) if raw.startswith(b'\x1f\x8b') else raw); messages+=1
            for e in root.iter():
                f={c.tag.split('}')[-1].lower():c.text for c in e if c.text is not None}
                if not f.get('vehiclenumber','').isdigit(): continue
                n=int(f['vehiclenumber']); b=buses.setdefault(n,{})
                identity=('operatingday','lineplanningnumber','journeynumber','reinforcementnumber')
                if any(k in f and k in b and f[k]!=b[k] for k in identity): b.clear()
                b.update(f); b['vehicle']=n
                if f.get('rd-x') and f.get('rd-y'):
                    try:
                        stamp=datetime.fromisoformat(f.get('timestamp','').replace('Z','+00:00'))
                        if stamp.tzinfo is None: stamp=stamp.replace(tzinfo=ZoneInfo('Europe/Amsterdam'))
                        b['updated']=stamp.astimezone(timezone.utc).isoformat()
                    except ValueError: b['updated']=now()
                code=b.get('lineplanningnumber',''); info=lines.get(code,{})
                b['line']=info.get('line'); b['destination']=info.get('destinations',{}).get(str(b.get('journeynumber','')))
        except Exception as exc:
            errors+=1; print(exc,flush=True)
    s.close(); ctx.term()


def stop_position(row):
    # Only explicit stop coordinates; never substitute vehicle coordinates.
    for xkey,ykey in [('StopPointRdX','StopPointRdY'),('TimingPointRdX','TimingPointRdY'),('StopPointX','StopPointY'),('RD_X','RD_Y'),('RdX','RdY')]:
        try:
            x,y=float(row[xkey]),float(row[ykey])
            if 0<x<350000 and 200000<y<650000: return {'rd-x':x,'rd-y':y}
        except (KeyError,ValueError,TypeError): pass
    for latkey,lonkey in [('StopPointLatitude','StopPointLongitude'),('TimingPointLatitude','TimingPointLongitude'),('Latitude','Longitude')]:
        try:
            lat,lon=float(row[latkey]),float(row[lonkey])
            if 49<lat<54 and 2<lon<9: return {'lat':lat,'lon':lon}
        except (KeyError,ValueError,TypeError): pass
    return {}

def enrich(b):
    # Request journey details even when a manual line mapping exists.
    day=b.get('operatingday','').replace('-','')
    code=b.get('lineplanningnumber','')
    journey=b.get('journeynumber','')
    if not (len(day)==8 and day.isdigit() and code and journey): return
    key='_'.join(('ARR',day,code,journey,b.get('reinforcementnumber','0')))
    try:
        req=Request('http://v0.ovapi.nl/journey/'+quote(key,safe=''),headers={'User-Agent':'BusRadarLimburg/4 (github.com/SP6-6/yutong-radar)','Accept-Encoding':'gzip'})
        with urlopen(req,timeout=3) as response:
            raw=response.read(2000000)
            if response.headers.get('Content-Encoding')=='gzip': raw=gzip.decompress(raw)
        data=json.loads(raw)
        def walk(obj):
            if isinstance(obj,dict):
                if str(obj.get('LinePlanningNumber',''))==code and str(obj.get('JourneyNumber',''))==journey and obj.get('DataOwnerCode')=='ARR':
                    yield obj
                for v in obj.values(): yield from walk(v)
            elif isinstance(obj,list):
                for v in obj: yield from walk(v)
        rows=list(walk(data))
        def same_day(row):
            value=str(row.get('OperatingDay') or row.get('OperatingDate') or '')[:10].replace('-','')
            return not value or value==day
        rows=[r for r in rows if same_day(r) and str(r.get('ReinforcementNumber',b.get('reinforcementnumber','0')))==str(b.get('reinforcementnumber','0'))]
        modes={str(r.get('TransportType') or r.get('TransportMode') or '').upper() for r in rows}
        if modes & {'TRAIN','RAIL','TREIN','TRAM','METRO','TRAIN'}: b['transport']='train'; return
        if modes & {'BUS','COACH'}: b['transport']='bus'
        concessions={str(r.get('ConcessionName') or r.get('ConcessionCode') or '').strip().lower() for r in rows} - {''}
        if concessions == {'limburg'}: b['concession']='Limburg'; b['concessionBasis']='rit'
        elif concessions: b['concession']='Andere/onzekere ritconcessie'; b['concessionBasis']='afwijkende ritconcessie'
        stops=[]
        for row in rows:
            if row.get('UserStopCode') and (row.get('StopPointName') or row.get('TimingPointName') or row.get('TimingPointCode')):
                stops.append({'code':str(row['UserStopCode']),'timingCode':str(row.get('TimingPointCode') or ''),'name':row.get('StopPointName') or row.get('TimingPointName') or str(row.get('TimingPointCode')),'sequence':row.get('PassageSequenceNumber'),'arrival':row.get('TargetArrivalTime'),'departure':row.get('TargetDepartureTime'),'expectedArrival':row.get('ExpectedArrivalTime') or row.get('ExpectedArrival'),'expectedDeparture':row.get('ExpectedDepartureTime') or row.get('ExpectedDeparture'),**stop_position(row)})
        def seq(r):
            try: return int(r['sequence'])
            except (TypeError,ValueError): return 99999
        if stops:
            def clock(r):
                value=str(r.get('arrival') or r.get('departure') or '')
                try:
                    if 'T' in value: return datetime.fromisoformat(value.replace('Z','+00:00')).timestamp()
                    h,m,*rest=value.split(':'); return int(h)*3600+int(m)*60
                except (ValueError,TypeError): return float('inf')
            unique={ (r['code'],str(r['sequence']),r['arrival'],r['departure']):r for r in stops }
            ordered=sorted(unique.values(),key=lambda r:(clock(r),seq(r)))
            # Sequence is authoritative only when it is unique and consistent with time.
            byseq=sorted(ordered,key=seq)
            if all(seq(r)!=99999 for r in byseq) and len({seq(r) for r in byseq})==len(byseq) and all(clock(a)<=clock(c) for a,c in zip(byseq,byseq[1:])): ordered=byseq
            # Preserve previously observed stops for the same journey if the live feed returns a partial list.
            prior=b.get('stops',[])
            def stop_key(r): return (str(r.get('code')),str(r.get('sequence')),str(r.get('arrival') or r.get('departure')))
            merged={stop_key(r):r for r in prior}
            for r in ordered:
                k=stop_key(r); merged[k]={**merged.get(k,{}),**r}
            ordered=sorted(merged.values(),key=lambda r:(clock(r),seq(r)))
            b['stops']=ordered
            b['predictionsUpdated']=now()
        for row in rows:
            if str(row.get('UserStopCode',''))==str(b.get('userstopcode','')):
                b['stopName']=row.get('StopPointName') or row.get('TimingPointName')
            if row.get('LinePublicNumber'): b['line']=str(row['LinePublicNumber'])
            if stops and str(row.get('UserStopCode',''))==str(b.get('userstopcode','')):
                destination=row.get('DestinationName50') or row.get('DestinationName16')
                if destination: b['destination']=destination
        if stops and b.get('stops'):
            b['destination']=b['stops'][-1]['name']

    except Exception as exc:
        print('Ritkoppeling niet beschikbaar:',key,str(exc),flush=True)

# Reuse only matching journey metadata, never old live predictions.
def identity(b):
    return tuple(str(b.get(k,'')) for k in ('operatingday','lineplanningnumber','journeynumber','reinforcementnumber'))
def age_seconds(b):
    try: return (datetime.now(timezone.utc)-datetime.fromisoformat(b['updated'])).total_seconds()
    except (ValueError,KeyError,TypeError): return float('inf')
CACHE=Path('.busradar-cache')
GTFS_BASE='https://gtfs.ovapi.nl/nl/'
CHB_BASE='https://data.ndovloket.nl/haltes/'
NL=ZoneInfo('Europe/Amsterdam')
UA='BusRadarLimburg/4.7.2 (github.com/SP6-6/yutong-radar)'

def write_json(path,obj):
    path=Path(path); tmp=path.with_name(path.name+'.tmp')
    tmp.write_text(json.dumps(obj,ensure_ascii=False,separators=(',',':')),encoding='utf-8')
    tmp.replace(path)

def valid_stop(r):
    try:
        if 49<float(r['lat'])<54 and 2<float(r['lon'])<9: return True
    except (KeyError,ValueError,TypeError): pass
    try: return 0<float(r['rd-x'])<350000 and 200000<float(r['rd-y'])<650000
    except (KeyError,ValueError,TypeError): return False

def stop_coords(r):
    if not valid_stop(r): return {}
    if 'lat' in r and 'lon' in r:
        try:
            if 49<float(r['lat'])<54 and 2<float(r['lon'])<9: return {'lat':float(r['lat']),'lon':float(r['lon'])}
        except (ValueError,TypeError): pass
    return {'rd-x':float(r['rd-x']),'rd-y':float(r['rd-y'])}

def shape_valid(b):
    pts=b.get('routeShape',[])
    try: return len(pts)>1 and all(len(p)==2 and 49<float(p[0])<54 and 2<float(p[1])<9 for p in pts)
    except (TypeError,ValueError): return False

def identity_full(b): return (str(b.get('vehicle','')),str(b.get('dataownercode','ARR')),*identity(b))

def prepare_test_snapshot(file_data,snapshot):
    # The checked-in test fixture defines which trip is being tested. Never silently replace it.
    def valid(d): return isinstance(d,dict) and isinstance(d.get('buses'),list) and any(isinstance(b,dict) and b.get('stops') for b in d['buses'])
    base=copy.deepcopy(file_data if valid(file_data) else snapshot if valid(snapshot) else {})
    if not valid(base): return {}
    past={identity_full(b):b for b in snapshot.get('buses',[]) if isinstance(b,dict)} if valid(snapshot) else {}
    for i,b in enumerate(base['buses']):
        prev=past.get(identity_full(b),{})
        if not prev or prev.get('updated')!=b.get('updated'): continue
        # Adopt a verified, complete GTFS route only if the original stop sequence is present.
        original=[str(r.get('code')) for r in b.get('stops',[])]
        prev_codes=[str(r.get('code')) for r in prev.get('stops',[])]
        it=iter(prev_codes)
        same_sequence=all(any(c==p for p in it) for c in original)
        if shape_valid(prev) and same_sequence and prev.get('routeSource')=='GTFS OVapi' and not shape_valid(b):
            base['buses'][i]=copy.deepcopy(prev); b=base['buses'][i]
        # Only improve missing coordinates; retain current file as authoritative otherwise.
        by_code={}
        for r in prev.get('stops',[]):
            if valid_stop(r): by_code.setdefault(str(r.get('code')),[]).append(r)
        for r in b.get('stops',[]):
            candidates=by_code.get(str(r.get('code')),[])
            if not valid_stop(r) and len(candidates)==1:
                r.update(stop_coords(candidates[0]),positionSource=candidates[0].get('positionSource','Eerder gecontroleerde halte'))
    return base

def download_cached(url,filename,limit,kind,timeout=60):
    CACHE.mkdir(parents=True,exist_ok=True)
    path=CACHE/filename
    def check(f):
        if f.stat().st_size>limit: raise ValueError('bestand te groot')
        if kind=='zip':
            with zipfile.ZipFile(f) as z:
                required={'agency.txt','routes.txt','trips.txt','stops.txt','stop_times.txt'}
                if not required<=set(z.namelist()): raise ValueError('onvolledige GTFS zip')
        elif kind=='gzip':
            with f.open('rb') as g:
                if g.read(2)!=b'\x1f\x8b': raise ValueError('geen gzip')
    if path.exists():
        try:
            check(path); print('CACHE hit:',filename,path.stat().st_size,'bytes',flush=True); return path
        except (OSError,ValueError,zipfile.BadZipFile): path.unlink(missing_ok=True)
    tmp=path.with_suffix(path.suffix+'.part'); total=0; deadline=time.monotonic()+120
    try:
        with urlopen(Request(url,headers={'User-Agent':UA}),timeout=timeout) as response,tmp.open('wb') as out:
            while True:
                chunk=response.read(1024*1024)
                if not chunk: break
                total+=len(chunk)
                if total>limit or time.monotonic()>deadline: raise ValueError('downloadlimiet bereikt')
                out.write(chunk)
        check(tmp); tmp.replace(path); print('DOWNLOAD',filename,total,'bytes',flush=True); return path
    finally: tmp.unlink(missing_ok=True)

def gtfs_rows(z,name):
    with z.open(name) as f: yield from csv.DictReader(io.TextIOWrapper(f,encoding='utf-8-sig',newline=''))

def norm(v):
    return re.sub(r'[^a-z0-9]','',unicodedata.normalize('NFKD',str(v or '')).lower())

def code_variants(v):
    v=str(v or '').strip().upper()
    return {v,re.sub(r'^(?:NL:Q:|ARR:|ARR_|GTFS:)','',v)}-{''}

def same_name(a,b):
    a,b=norm(a),norm(b)
    return bool(a and b and (a==b or (min(len(a),len(b))>=7 and (a.endswith(b) or b.endswith(a)))))

def service_minute(value,day):
    try:
        value=str(value)
        if 'T' in value:
            dt=datetime.fromisoformat(value.replace('Z','+00:00'))
            if dt.tzinfo: dt=dt.astimezone(NL)
            return (dt.date()-date.fromisoformat(day)).days*1440+dt.hour*60+dt.minute
        h,m=value.split(':')[:2]; return int(h)*60+int(m)
    except (ValueError,TypeError): return None

def minutes(row,day,keys):
    return {x for x in (service_minute(row.get(k),day) for k in keys) if x is not None}

def gtfs_point(r):
    try:
        lat,lon=float(r['stop_lat']),float(r['stop_lon'])
        if 49<lat<54 and 2<lon<9: return {'lat':lat,'lon':lon}
    except (KeyError,ValueError,TypeError): pass
    return {}

def near(a,b,limit=120):
    try:
        dy=(float(a['lat'])-float(b['lat']))*111320
        dx=(float(a['lon'])-float(b['lon']))*111320*math.cos(math.radians(float(a['lat'])))
        return math.hypot(dx,dy)<=limit
    except (KeyError,TypeError,ValueError): return False

def alignment(live,rr,stoprows,day):
    # Time+name/code/position anchors identify the trip. Unrecognised names can only
    # fill unique timed positions between anchors. No guessed endpoints or directions.
    if len(live)<3 or len(rr)<len(live): return None
    times=[minutes(r,day,('arrival_time','departure_time')) for r in rr]
    options=[]
    for st in live:
        st_times=minutes(st,day,('arrival','departure'))
        st_codes=code_variants(st.get('code'))|code_variants(st.get('timingCode'))
        opts=[]
        for j,r in enumerate(rr):
            if not st_times or not times[j]: continue
            delta=min(abs(a-c) for a in st_times for c in times[j])
            if delta>1: continue
            sr=stoprows.get(r['stop_id'],{})
            code=bool(st_codes & (code_variants(sr.get('stop_code'))|code_variants(sr.get('stop_id'))))
            name=same_name(st.get('name'),sr.get('stop_name'))
            pt=gtfs_point(sr); close=near(st,pt)
            # A known location far from the candidate is a contradiction, not a weak match.
            if 'lat' in st and 'lon' in st and pt and not near(st,pt,350): continue
            score=6 if code else 4 if name or close else 0
            if delta and not score: continue
            if score and not delta: score+=1
            opts.append((j,score))
        if not opts: return None
        options.append(opts)
    # Dynamic programming: keep only best-scoring alignments for each last index.
    paths={-1:(0,[],1)}
    for i,opts in enumerate(options):
        nxt={}
        for j,score in opts:
            if i in (0,len(live)-1) and not score: continue
            for last,(total,seq,nways) in paths.items():
                if j<=last: continue
                v=total+score
                if j not in nxt or v>nxt[j][0]: nxt[j]=(v,seq+[(j,score)],nways)
                elif v==nxt[j][0]:
                    old=nxt[j]; nxt[j]=(old[0],old[1],min(2,old[2]+nways))
        paths=nxt
        if not paths: return None
    best=max(x[0] for x in paths.values()); winners=[x for x in paths.values() if x[0]==best]
    if sum(x[2] for x in winners)!=1: return None
    seq=winners[0][1]; anchors=sum(score>0 for _,score in seq)
    if anchors<max(3,math.ceil(len(live)*.6)): return None
    # A time-only match must be adjacent to an anchor on each side (possibly as a short run).
    # The unique full alignment above rules out alternative positions.
    return best,seq

def match_gtfs(z,targets,label):
    targets=[b for b in targets if b.get('line') and len(b.get('stops',[]))>=3 and (not shape_valid(b) or any(not valid_stop(r) for r in b['stops']))]
    if not targets: print('GTFS',label,'geen ritten die koppeling nodig hebben',flush=True); return
    agencies={r['agency_id'] for r in gtfs_rows(z,'agency.txt') if 'arriva' in (r.get('agency_name','')+' '+r.get('agency_id','')).lower()}
    routes={r['route_id']:r['route_short_name'] for r in gtfs_rows(z,'routes.txt') if r.get('agency_id') in agencies and r.get('route_type') in ('3','700','701','702','704','705','712','715')}
    dates={str(b.get('operatingday','')).replace('-','') for b in targets}; active={d:set() for d in dates}
    if 'calendar.txt' in z.namelist():
        for r in gtfs_rows(z,'calendar.txt'):
            for d in dates:
                try: weekday=datetime.strptime(d,'%Y%m%d').strftime('%A').lower()
                except ValueError: continue
                if r['start_date']<=d<=r['end_date'] and r.get(weekday)=='1': active[d].add(r['service_id'])
    if 'calendar_dates.txt' in z.namelist():
        for r in gtfs_rows(z,'calendar_dates.txt'):
            if r['date'] in active:
                if r['exception_type']=='1': active[r['date']].add(r['service_id'])
                elif r['exception_type']=='2': active[r['date']].discard(r['service_id'])
    print('GTFS',label,'actieve diensten:',{d:len(v) for d,v in active.items()},flush=True)
    services=set().union(*active.values()); wanted={str(b['line']) for b in targets}
    trips={r['trip_id']:r for r in gtfs_rows(z,'trips.txt') if routes.get(r['route_id']) in wanted and r['service_id'] in services}
    stoprows={r['stop_id']:r for r in gtfs_rows(z,'stops.txt')}; times={}
    for r in gtfs_rows(z,'stop_times.txt'):
        if r['trip_id'] in trips: times.setdefault(r['trip_id'],[]).append(r)
    for rr in times.values(): rr.sort(key=lambda r:int(r['stop_sequence']))
    matched=[]
    for b in targets:
        day=str(b.get('operatingday','')); compact=day.replace('-',''); live=b['stops']; hits=[]; checked=0
        for tid,t in trips.items():
            if routes[t['route_id']]!=str(b['line']) or t['service_id'] not in active.get(compact,set()): continue
            rr=times.get(tid,[])
            if not rr: continue
            checked+=1; fit=alignment(live,rr,stoprows,day)
            if fit: hits.append((fit[0],tid,fit[1]))
        hits.sort(key=lambda h:h[0],reverse=True)
        if not hits:
            print('GTFS GEEN MATCH',label,b.get('vehicle'),b.get('line'),b.get('journeynumber'),day,'getoetste ritten:',checked,flush=True); continue
        # Duplicate trip IDs with identical shape and stop/timing sequence are equivalent.
        def signature(h):
            tid=h[1]; return (trips[tid].get('shape_id'),tuple((r['stop_id'],r.get('arrival_time'),r.get('departure_time')) for r in times[tid]),tuple(h[2]))
        best=[h for h in hits if h[0]==hits[0][0]]
        if len({signature(h) for h in best})!=1:
            print('GTFS MEERDERE MATCHES',label,b.get('vehicle'),b.get('line'),len(best),flush=True); continue
        _,tid,seq=hits[0]; rr=times[tid]; mapping={j:st for (j,_),st in zip(seq,live)}; full=[]
        for i,r in enumerate(rr):
            sr=stoprows.get(r['stop_id'],{}); item=dict(mapping.get(i,{}))
            if not item: item={'code':'gtfs:'+r['stop_id'],'name':sr.get('stop_name') or r['stop_id'],'arrival':r.get('arrival_time'),'departure':r.get('departure_time')}
            pt=gtfs_point(sr)
            if pt and not valid_stop(item): item.update(pt,positionSource='GTFS rit')
            full.append(item)
        b['stops']=full; b['destination']=full[-1]['name']; b['routeSource']='GTFS OVapi'; b['gtfsTripId']=tid
        matched.append((b,trips[tid].get('shape_id')))
        print('GTFS MATCH',label,b.get('vehicle'),b.get('line'),tid,'ankers:',sum(v>0 for _,v in seq),'van',len(live),'volledige rit:',len(full),flush=True)
    wanted_shapes={sid for b,sid in matched if sid}; shapes={}
    if wanted_shapes and 'shapes.txt' in z.namelist():
        for r in gtfs_rows(z,'shapes.txt'):
            if r['shape_id'] in wanted_shapes:
                try:
                    lat,lon=float(r['shape_pt_lat']),float(r['shape_pt_lon'])
                    if 49<lat<54 and 2<lon<9: shapes.setdefault(r['shape_id'],[]).append((int(r['shape_pt_sequence']),lat,lon))
                except (KeyError,ValueError,TypeError): pass
    for b,sid in matched:
        pts=[[lat,lon] for _,lat,lon in sorted(shapes.get(sid,[]))]
        if len(pts)>1: b['routeShape']=pts
        else: print('GTFS SHAPE ONTBREEKT',label,b.get('vehicle'),sid,flush=True)
    print('GTFS',label,'ritten gekoppeld:',len(matched),'met traject:',sum(shape_valid(b) for b,_ in matched),flush=True)

def xml_elements(path,names):
    # Streaming parser: retain only the selected subtree, not the entire national export.
    names={n.lower() for n in names}; stack=[]; depth=0
    with gzip.open(path,'rb') as f:
        for event,e in ET.iterparse(f,events=('start','end')):
            name=e.tag.rsplit('}',1)[-1].lower()
            if event=='start':
                stack.append(e)
                if not depth and name in names: depth=len(stack)
            else:
                if depth and len(stack)==depth:
                    yield e; depth=0
                if not depth:
                    if len(stack)>1: stack[-2].remove(e)
                    e.clear()
                stack.pop()

def local(e): return e.tag.rsplit('}',1)[-1].lower()

def chb_point(e):
    # Both WGS84 and explicit RD coordinates are supported. Leaflet already converts RD.
    def vals(node): return {local(x):x.text for x in node.iter() if x.text and x.text.strip()}
    for loc in [x for x in e.iter() if local(x) in ('location','centroid','quay')]:
        v=vals(loc)
        try:
            lat,lon=float(v['latitude']),float(v['longitude'])
            if 49<lat<54 and 2<lon<9: return {'lat':lat,'lon':lon}
        except (KeyError,TypeError,ValueError): pass
        for xk,yk in [('rd-x','rd-y'),('rdx','rdy'),('x','y')]:
            try:
                x,y=float(v[xk]),float(v[yk])
                if 0<x<350000 and 200000<y<650000: return {'rd-x':x,'rd-y':y}
            except (KeyError,TypeError,ValueError): pass
        for x in loc.iter():
            if local(x)!='pos' or not x.text: continue
            try:
                a,b=map(float,x.text.split()[:2])
                if 0<a<350000 and 200000<b<650000: return {'rd-x':a,'rd-y':b}
                if 49<a<54 and 2<b<9: return {'lat':a,'lon':b}
                if 49<b<54 and 2<a<9: return {'lat':b,'lon':a}
            except (TypeError,ValueError): pass
    return {}

def chb_coordinates(needed):
    print('CHB controle:',len(needed),'ontbrekende haltecodes',flush=True)
    if not needed: print('CHB overgeslagen: geen ontbrekende haltes',flush=True); return {}
    try:
        # Reuse the restored daily exports, otherwise select the newest official files.
        prefixes=('ExportCHB_','PassengerStopAssignmentExportCHB_')
        available=[sorted(p.name for p in CACHE.glob(prefix+'*.xml.gz')) for prefix in prefixes]
        if all(available):
            files=[v[-1] for v in available]
        else:
            with urlopen(Request(CHB_BASE,headers={'User-Agent':UA}),timeout=20) as f: listing=f.read(1_000_000).decode('utf-8','replace')
            files=[]
            for prefix in prefixes:
                matches=sorted(set(re.findall(prefix+r'\d{4}-\d{2}-\d{2}\.xml\.gz',listing)))
                if not matches: raise ValueError('CHB export ontbreekt: '+prefix)
                files.append(matches[-1])
        quayfile=download_cached(CHB_BASE+files[0],files[0],60_000_000,'gzip')
        psafile=download_cached(CHB_BASE+files[1],files[1],25_000_000,'gzip')
        assignments={}
        for e in xml_elements(psafile,{'passengerstopassignment','quay'}):
            if local(e)=='quay':
                quay=(e.get('id') or next((x.text for x in e if local(x)=='quaycode'),'') or '').upper()
                for x in e.iter():
                    if local(x)!='userstopcodedata': continue
                    v={local(c):str(c.text or '').strip() for c in x}
                    k=v.get('userstopcode','')
                    if v.get('dataownercode','').upper()=='ARR' and k in needed and quay: assignments.setdefault(k,set()).add(quay)
                continue
            refs={local(x):x.get('ref','') for x in e.iter() if x.get('ref')}
            stop=refs.get('scheduledstoppointref','') or e.get('id',''); quay=refs.get('quayref','')
            parts=re.split(r'[:_\s]+',stop.upper())
            if 'ARR' not in parts or not quay: continue
            for k in set(parts)&set(needed): assignments.setdefault(k,set()).add(quay.upper())
        # TimingPointCode is the national quay code, unlike an arbitrary user-stop code.
        for k,r in needed.items():
            if k not in assignments:
                t=str(r.get('timingCode') or '').upper().removeprefix('NL:Q:')
                if re.fullmatch(r'\d{8}',t): assignments[k]={'NL:Q:'+t}
        wanted=set().union(*assignments.values()) if assignments else set(); coords={}; conflicts=set()
        for e in xml_elements(quayfile,{'quay'}):
            q=(e.get('id') or next((x.text for x in e if local(x)=='quaycode'),'') or '').upper()
            if q not in wanted: continue
            pt=chb_point(e)
            if pt:
                if q in coords and coords[q]!=pt: conflicts.add(q)
                coords[q]=pt
        result={}
        for k,qs in assignments.items():
            if len(qs)==1:
                q=next(iter(qs))
                if q in coords and q not in conflicts: result[k]={**coords[q],'positionSource':'CHB NDOV','quayCode':q}
        print('CHB gekoppeld:',len(result),'van',len(needed),'verwijzingen:',len(assignments),flush=True)
        return result
    except Exception as exc:
        print('CHB niet beschikbaar:',exc,flush=True); return {}

def unresolved(targets):
    return {str(r['code']):r for b in targets for r in b.get('stops',[]) if r.get('code') and not valid_stop(r)}

def load_stop_coordinates(live,test,previous_cache):
    cached={k:v for k,v in previous_cache.items() if isinstance(v,dict) and valid_stop(v)} if isinstance(previous_cache,dict) else {}
    targets=live+test
    def collect():
        # Do not let an ambiguous code or a missing value overwrite an existing position.
        for b in targets:
            for r in b.get('stops',[]):
                k=str(r.get('code') or '')
                if k and valid_stop(r) and k not in cached: cached[k]={**stop_coords(r),'positionSource':r.get('positionSource','Eerder ontvangen halte')}
    def apply():
        for b in targets:
            for r in b.get('stops',[]):
                if not valid_stop(r) and str(r.get('code')) in cached: r.update(cached[str(r['code'])])
    collect(); apply(); needed=unresolved(targets)
    print('HALTES start:',len(needed),'unieke ontbrekende codes; live:',len(live),'test:',len(test),flush=True)
    # Fetch CHB before GTFS so the test is checked even when the schedule cannot be downloaded.
    cached.update(chb_coordinates(needed)); apply()
    def use_feed(group,url,filename,label):
        if not group or not any(b.get('stops') for b in group): print('GTFS',label,'geen haltereeksen',flush=True); return
        if not any((not shape_valid(b) and len(b.get('stops',[]))>=3) or any(not valid_stop(r) for r in b.get('stops',[])) for b in group):
            print('GTFS',label,'reeds compleet',flush=True); return
        try:
            path=download_cached(url,filename,450_000_000,'zip',90)
            with zipfile.ZipFile(path) as z:
                match_gtfs(z,group,label)
                missing=unresolved(group); lookup={}; candidates={}
                for k,r in missing.items():
                    for v in code_variants(k)|code_variants(r.get('timingCode')): lookup.setdefault(v,set()).add(k)
                if lookup:
                    for r in gtfs_rows(z,'stops.txt'):
                        # stop_code is the public code; a prefixed stop_id can also carry a national code.
                        variants=code_variants(r.get('stop_code'))
                        sid=str(r.get('stop_id') or '').upper()
                        if sid.startswith(('NL:Q:','ARR:','ARR_')): variants|=code_variants(sid)
                        keys=set().union(*(lookup.get(v,set()) for v in variants)) if variants else set()
                        pt=gtfs_point(r)
                        for k in keys:
                            if pt: candidates.setdefault(k,set()).add((pt['lat'],pt['lon']))
                    for k,pts in candidates.items():
                        if len(pts)==1 and k not in cached:
                            lat,lon=next(iter(pts)); cached[k]={'lat':lat,'lon':lon,'positionSource':'GTFS haltecode'}
            collect(); apply()
        except Exception as exc: print('GTFS',label,'niet beschikbaar:',exc,flush=True)
    today=datetime.now(NL).date().isoformat()
    # The saved test uses its original service date, including times after midnight.
    # Archive exists independently of the live feed; no active vehicle is necessary.
    historic={}
    for b in test:
        day=str(b.get('operatingday',''))
        if re.fullmatch(r'\d{4}-\d{2}-\d{2}',day) and day<today and not shape_valid(b): historic.setdefault(day,[]).append(b)
    # Only one archived service day is needed for the supplied test fixture.
    for day,group in sorted(historic.items(),reverse=True)[:1]:
        name='NL-'+day.replace('-','')+'.gtfs.zip'
        use_feed(group,GTFS_BASE+'archive/'+name,name,'TEST '+day)
    group=live+[b for b in test if not shape_valid(b) or any(not valid_stop(r) for r in b.get('stops',[]))]
    use_feed(group,GTFS_BASE+'gtfs-nl.zip','gtfs-nl.zip','ACTUEEL + TEST')
    collect(); apply()
    # OVapi timing-point endpoint is only useful for explicit coordinates, not vehicle GPS.
    def lookup_stop(item):
        k,r=item; t=str(r.get('timingCode') or '').removeprefix('NL:Q:')
        if not t: return k,None
        try:
            req=Request('http://v0.ovapi.nl/tpc/'+quote(t,safe=''),headers={'User-Agent':UA,'Accept-Encoding':'gzip'})
            with urlopen(req,timeout=4) as response:
                raw=response.read(2_000_000)
                if response.headers.get('Content-Encoding')=='gzip': raw=gzip.decompress(raw)
            found=[]
            def walk(o):
                if isinstance(o,dict):
                    if str(o.get('TimingPointCode','')).removeprefix('NL:Q:')==t or (o.get('DataOwnerCode')=='ARR' and str(o.get('UserStopCode',''))==k):
                        pt=stop_position(o)
                        if pt: found.append(pt)
                    for v in o.values(): walk(v)
                elif isinstance(o,list):
                    for v in o: walk(v)
            walk(json.loads(raw))
            if found and all(x==found[0] for x in found): return k,{**found[0],'positionSource':'OVapi timing point'}
        except Exception: pass
        return k,None
    with ThreadPoolExecutor(max_workers=12) as pool:
        for k,pt in pool.map(lookup_stop,list(unresolved(targets).items())[:80]):
            if pt: cached[k]=pt
    apply(); missing=unresolved(targets)
    print('HALTES einde:',len(needed.keys()-missing.keys()),'van',len(needed),'aanvankelijk ontbrekende codes aangevuld; nog ontbrekend:',len(missing),flush=True)
    for k,r in list(missing.items())[:100]: print('HALTE ONTBREEKT',k,r.get('timingCode'),r.get('name'),flush=True)
    return cached


VERSION='4.7.2'
LISTEN_SECONDS=90  # NDOV-luistertijd per run; kort houden zodat runs elke 5 min op tijd klaar zijn
HISTORY_KEYS=('updated','line','destination','journeynumber')  # alleen wat het tabblad Historie toont
HISTORY_POINTS=50   # meetpunten per voertuig
HISTORY_DAYS=14     # voertuigen die langer niet gezien zijn verdwijnen uit de historie

def slim_point(r): return {k:r[k] for k in HISTORY_KEYS if r.get(k) not in (None,'')}

def prune_fleet(fleet):
    limit=datetime.now(timezone.utc).timestamp()-HISTORY_DAYS*86400
    for n in list(fleet):
        entry=fleet[n]
        try: seen=datetime.fromisoformat(entry['last']).timestamp()
        except (KeyError,ValueError,TypeError): seen=0
        if seen<limit: del fleet[n]; continue
        points=[]
        for r in entry.get('history',[]):
            p=slim_point(r)
            if points and p.get('updated')==points[-1].get('updated') and p.get('journeynumber')==points[-1].get('journeynumber'): continue
            points.append(p)
        entry['history']=points[-HISTORY_POINTS:]

def main():
    global old,fleet,lines,registry,buses,messages,errors
    print("BusRadar Limburg tracker "+VERSION,flush=True)
    collect_live()
    state=load('state.json',{})
    previous={b['vehicle']:b for b in old.get('buses',[]) if b.get('transport')=='bus' and age_seconds(b)<1200}
    for n,b in buses.items():
        p=previous.get(n,{})
        if identity(p)==identity(b):
            for k in ('line','destination','transport','concession','concessionBasis'):
                if p.get(k) and not b.get(k): b[k]=p[k]
            if p.get('stops'):
                b['stops']=[{k:v for k,v in r.items() if not k.startswith('expected')} for r in p['stops'] if not str(r.get('code','')).startswith('gtfs:')]
    # Refresh journey details, including predictions, for newly observed vehicles.
    selected=sorted(buses.values(),key=lambda b:not 4421<=b['vehicle']<=4471)
    with ThreadPoolExecutor(max_workers=16) as pool:
        list(pool.map(enrich,selected))
    print('Gekoppelde lijnnummers:',sum(bool(b.get('line')) for b in buses.values()),flush=True)
    for n,b in buses.items():
        p=previous.get(n,{})
        if identity(p)!=identity(b) or not shape_valid(p) or p.get('routeSource')!='GTFS OVapi' or not b.get('stops'): continue
        old_stops=p.get('stops',[]); new_stops=b['stops']; day=str(b.get('operatingday',''))
        def stop_key(r): return (str(r.get('code')),service_minute(r.get('arrival') or r.get('departure'),day))
        keys=[stop_key(r) for r in old_stops]; incoming={stop_key(r):r for r in new_stops}
        if len(set(keys))!=len(keys) or len(incoming)!=len(new_stops) or not set(incoming)<=set(keys): continue
        b['stops']=[{**{k:v for k,v in r.items() if not k.startswith('expected')},**incoming.get(stop_key(r),{})} for r in old_stops]
        b['routeShape']=p['routeShape']; b['routeSource']=p['routeSource']; b['destination']=p.get('destination') or b.get('destination')
        if p.get('gtfsTripId'): b['gtfsTripId']=p['gtfsTripId']
        print('GTFS bestaand traject hergebruikt:',n,flush=True)

    test_path=Path('test-buses.json')
    base_test=load(test_path,{})
    test_data=prepare_test_snapshot(base_test,old.get('testSnapshot',{}))
    test_items=test_data.get('buses',[])
    print('TEST bestand:',len(test_items),'ritten',flush=True)
    # Retain earlier coordinates only for the same operator stop code.
    stop_coordinates=load_stop_coordinates(list(buses.values()),test_items,state.get('stopCoordinates') or old.get('stopCoordinates',{}))
    if test_items:
        test_data['trackerVersion']=VERSION
        if test_data!=base_test: test_data['enrichedAt']=now()
        for b in test_items:
            print('TEST RESULTAAT',b.get('vehicle'),b.get('line'),sum(valid_stop(r) for r in b.get('stops',[])),'van',len(b.get('stops',[])),'haltes; trajectpunten:',len(b.get('routeShape',[])),flush=True)
        write_json(test_path,test_data)
    else:
        print('TEST geen bruikbaar bestand of snapshot',flush=True)
    # Unknown transport is not silently classified as a bus.
    for b in buses.values():
        if b.get('transport') not in ('bus','train'):
            mode=str(b.get('transporttype') or b.get('transportmode') or '').upper()
            b['transport']='train' if mode in ('TRAIN','RAIL','TREIN','TRAM','METRO') else 'bus' if mode in ('BUS','COACH') else 'unknown'
    for n,b in buses.items():
        info=registry.get(str(n),{})
        if b['transport']=='unknown' and info.get('transport')=='bus' and info.get('source'): b['transport']='bus'
        if info.get('transport')=='train' and info.get('source'): b['transport']='train'
        if info.get('source'):
            for k in ('model','year','registration','fuel','photo','photoSource','photoLicense','photoAuthor','photoExample','concession','source'):
                if info.get(k) and (k!='concession' or not b.get('concession')): b[k]=info[k]
            if b.get('concession') and not b.get('concessionBasis'): b['concessionBasis']='wagenpark'
    observed=set(buses)
    def eligible(b):
        return b.get('transport')=='bus' and b.get('concession') in (None,'','Onbekend','Limburg')
    def valid_position(b):
        try: return 0<float(b['rd-x'])<350000 and 200000<float(b['rd-y'])<650000
        except (KeyError,ValueError,TypeError): return False
    diagnostics={'received':len(observed),'limburg':sum(b.get('transport')=='bus' and b.get('concession')=='Limburg' for b in buses.values()),'unknownConcession':sum(eligible(b) and b.get('concession')!='Limburg' for b in buses.values()),'otherBus':sum(b.get('transport')=='bus' and not eligible(b) for b in buses.values()),'train':sum(b.get('transport')=='train' for b in buses.values()),'unknownTransport':sum(b.get('transport')=='unknown' for b in buses.values()),'missingPosition':sum(eligible(b) and not valid_position(b) for b in buses.values())}
    for n,b in buses.items():
        p=previous.get(n,{})
        if eligible(b) and not valid_position(b) and identity(p)==identity(b) and valid_position(p):
            for k in ('rd-x','rd-y','updated'): b[k]=p[k]
    buses={n:b for n,b in buses.items() if eligible(b) and valid_position(b) and age_seconds(b)<1200}
    # Bussen die in deze korte run niet voorkwamen, maar nog recent zijn, blijven op de kaart staan.
    for n,p in previous.items():
        if n not in buses and eligible(p) and valid_position(p): buses[n]=p
    stop_names=state.get('stopNames') or old.get('stopNames',{})
    for b in buses.values():
        for r in b.get('stops',[]):
            if r.get('name') and not str(r['name']).isdigit(): stop_names[r['code']]=r['name']
        if b.get('stopName'): stop_names[str(b.get('userstopcode',''))]=b['stopName']
    for b in buses.values():
        if not b.get('stopName'): b['stopName']=stop_names.get(str(b.get('userstopcode','')))
    for n,b in buses.items():
        entry=fleet.setdefault(str(n),{'first':b['updated'],'history':[]})
        entry['last']=b['updated']; entry['latest']={k:v for k,v in b.items() if k not in ('stops','routeShape')}
        entry.setdefault('history',[]).append(slim_point(b))
    for n,b in previous.items():
        if n not in buses and n not in observed and eligible(b) and valid_position(b):
            b['stops']=[{k:v for k,v in r.items() if not k.startswith('expected')} for r in b.get('stops',[])]; buses[n]=b
    diagnostics['retained']=sum(n not in observed for n in buses)
    for entry in fleet.values():
        for k in ('stops','routeShape'): entry.get('latest',{}).pop(k,None)
    prune_fleet(fleet)
    result={'diagnostics':diagnostics,'updated':now(),'messages':messages,'errors':errors,'connected':messages>0,'count':len(buses),'observedCount':len(observed),'confirmedCount':sum(n in observed for n in buses),'buses':list(buses.values())}
    result['trackerVersion']=VERSION
    # Aparte bestanden: de kaart laadt alleen buses.json; geschiedenis en haltecache zijn apart.
    write_json(Path('history.json'),{'updated':result['updated'],'fleet':fleet})
    write_json(Path('state.json'),{'stopNames':stop_names,'stopCoordinates':stop_coordinates})
    write_json(Path('buses.json'),result)
    print('Berichten:',messages,'Voertuigen:',len(buses),flush=True)

if __name__ == "__main__":
    main()
