import gzip,json,time,os,zmq,csv,io,zipfile,re,unicodedata,xml.etree.ElementTree as ET
from urllib.request import Request,urlopen
from urllib.parse import quote
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime,timezone
from zoneinfo import ZoneInfo
from pathlib import Path

def now(): return datetime.now(timezone.utc).isoformat()
def load(path,default):
    try: return json.loads(Path(path).read_text())
    except (OSError,ValueError): return default
old=load('buses.json',{})
fleet=old.get('fleet',{})
lines=load('lines.json',{})
registry=load('vehicles.json',{})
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


def match_gtfs(z):
    # Match the published service date, public line, ordered stop names and scheduled times.
    def rows(name):
        with z.open(name) as f:
            yield from csv.DictReader(io.TextIOWrapper(f,encoding='utf-8-sig'))
    def norm(v):
        return re.sub(r'[^a-z0-9]','',unicodedata.normalize('NFKD',str(v or '')).lower())
    def minute(v):
        try:
            v=str(v)
            if 'T' in v:
                dt=datetime.fromisoformat(v.replace('Z','+00:00'))
                if dt.tzinfo: dt=dt.astimezone(ZoneInfo('Europe/Amsterdam'))
                return dt.hour*60+dt.minute
            h,m=v.split(':')[:2]; return (int(h)*60+int(m))%1440
        except (ValueError,TypeError): return None
    def names(a,b):
        a,b=norm(a),norm(b)
        return bool(a and b and (a==b or (min(len(a),len(b))>=7 and (a.endswith(b) or b.endswith(a)))))
    def code_match(st,r):
        codes={str(st.get(k) or '') for k in ('code','timingCode')}-{''}
        return bool(codes & {str(r.get(k) or '').removeprefix('ARR:').removeprefix('ARR_') for k in ('stop_code','stop_id')})
    targets=[b for b in buses.values() if b.get('line') and len(b.get('stops',[]))>=3]
    if not targets: return
    agencies={r['agency_id'] for r in rows('agency.txt') if 'arriva' in r.get('agency_name','').lower()}
    routes={r['route_id']:r['route_short_name'] for r in rows('routes.txt') if r.get('agency_id') in agencies and r.get('route_type')=='3'}
    dates={str(b.get('operatingday','')).replace('-','') for b in targets}
    active={d:set() for d in dates}
    if 'calendar.txt' in z.namelist():
        for r in rows('calendar.txt'):
            for d in dates:
                try: weekday=datetime.strptime(d,'%Y%m%d').strftime('%A').lower()
                except ValueError: continue
                if r['start_date']<=d<=r['end_date'] and r.get(weekday)=='1': active[d].add(r['service_id'])
    if 'calendar_dates.txt' in z.namelist():
        for r in rows('calendar_dates.txt'):
            if r['date'] in active:
                if r['exception_type']=='1': active[r['date']].add(r['service_id'])
                else: active[r['date']].discard(r['service_id'])
    services=set().union(*active.values()); wanted={str(b['line']) for b in targets}
    trips={r['trip_id']:r for r in rows('trips.txt') if routes.get(r['route_id']) in wanted and r['service_id'] in services}
    stoprows={r['stop_id']:r for r in rows('stops.txt')}
    times={}
    for r in rows('stop_times.txt'):
        if r['trip_id'] in trips: times.setdefault(r['trip_id'],[]).append(r)
    for rr in times.values(): rr.sort(key=lambda r:int(r['stop_sequence']))
    matched=[]
    for b in targets:
        day=str(b.get('operatingday','')).replace('-',''); live=b['stops']; hits=[]
        for tid,t in trips.items():
            if routes[t['route_id']]!=str(b['line']) or t['service_id'] not in active.get(day,set()): continue
            rr=times.get(tid,[]); indices=[]; start=0
            for st in live:
                m=minute(st.get('arrival') or st.get('departure'))
                found=[i for i in range(start,len(rr)) if m is not None and m==minute(rr[i].get('arrival_time') or rr[i].get('departure_time')) and (names(st.get('name'),stoprows.get(rr[i]['stop_id'],{}).get('stop_name')) or code_match(st,stoprows.get(rr[i]['stop_id'],{})))]
                if len(found)!=1: continue
                indices.append((found[0],st)); start=found[0]+1
            if len(indices)>=max(3,(len(live)*4+4)//5): hits.append((tid,indices))
        hits.sort(key=lambda h:len(h[1]),reverse=True)
        if not hits or (len(hits)>1 and len(hits[0][1])==len(hits[1][1])):
            print('GTFS geen unieke rit',b['vehicle'],b['line'],day,'kandidaten',len(hits),flush=True); continue
        tid,indices=hits[0]; rr=times[tid]; full=[]; mapping=dict(indices)
        # Do not replace live stops unless every stop can be aligned uniquely.
        if len(indices)!=len(live):
            for i,item in indices:
                st=stoprows.get(rr[i]['stop_id'],{})
                try:
                    lat,lon=float(st['stop_lat']),float(st['stop_lon'])
                    if 49<lat<54 and 2<lon<9: item.update(lat=lat,lon=lon,positionSource='GTFS rit')
                except (KeyError,ValueError,TypeError): pass
            print('GTFS gedeeltelijke rit',b['vehicle'],len(indices),len(live),flush=True); continue
        for i,r in enumerate(rr):
            st=stoprows.get(r['stop_id'],{}); item=dict(mapping.get(i,{}))
            if not item: item={'code':'gtfs:'+r['stop_id'],'name':st.get('stop_name',r['stop_id']),'arrival':r.get('arrival_time'),'departure':r.get('departure_time')}
            try:
                lat,lon=float(st['stop_lat']),float(st['stop_lon'])
                if 49<lat<54 and 2<lon<9: item.update(lat=lat,lon=lon,positionSource='GTFS rit')
            except (KeyError,ValueError,TypeError): pass
            full.append(item)
        b['stops']=full; b['destination']=full[-1]['name']; b['routeSource']='GTFS OVapi'; matched.append((b,trips[tid].get('shape_id')))
    wanted_shapes={sid for b,sid in matched if sid}; shapes={}
    if wanted_shapes and 'shapes.txt' in z.namelist():
        for r in rows('shapes.txt'):
            if r['shape_id'] in wanted_shapes:
                try:
                    lat,lon=float(r['shape_pt_lat']),float(r['shape_pt_lon'])
                    if 49<lat<54 and 2<lon<9: shapes.setdefault(r['shape_id'],[]).append((int(r['shape_pt_sequence']),lat,lon))
                except (KeyError,ValueError,TypeError): pass
    for b,sid in matched:
        pts=[[lat,lon] for _,lat,lon in sorted(shapes.get(sid,[]))]
        if len(pts)>1: b['routeShape']=pts
    print('GTFS ritten gekoppeld:',len(matched),'met traject:',sum(bool(b.get('routeShape')) for b,_ in matched),flush=True)

def chb_coordinates(needed):
    base='https://data.ndovloket.nl/haltes/'
    def fetch(url,limit):
        with urlopen(Request(url,headers={'User-Agent':'BusRadarLimburg/4.6.7'}),timeout=45) as f:
            data=f.read(limit+1)
        if len(data)>limit: raise ValueError('CHB bestand te groot')
        return data
    def local(e): return e.tag.rsplit('}',1)[-1]
    def parts(v): return re.split(r'[:_]',str(v or ''))
    def elements(data,tag):
        for _,e in ET.iterparse(gzip.GzipFile(fileobj=io.BytesIO(data)),events=('end',)):
            if local(e)==tag:
                yield e
                e.clear()
    try:
        listing=fetch(base,1000000).decode('utf-8','replace')
        files=[]
        for prefix in ('ExportCHB_','PassengerStopAssignmentExportCHB_'):
            names=sorted(set(re.findall(prefix+r'\d{4}-\d{2}-\d{2}\.xml\.gz',listing)))
            if not names: raise ValueError('CHB export ontbreekt: '+prefix)
            files.append(names[-1])
        assignments={}
        for e in elements(fetch(base+files[1],20000000),'PassengerStopAssignment'):
            refs={local(x):x.get('ref','') for x in e.iter() if x.get('ref')}
            stop=refs.get('ScheduledStopPointRef',''); quay=refs.get('QuayRef','')
            tokens=parts(stop)
            if 'ARR' not in [x.upper() for x in tokens] or not quay: continue
            for k in set(tokens)&set(needed): assignments.setdefault(k,set()).add(quay)
        wanted=set().union(*assignments.values()) if assignments else set(); coords={}
        for e in elements(fetch(base+files[0],50000000),'Quay'):
            q=e.get('id','')
            if q not in wanted: continue
            vals={local(x):x.text for x in e.iter() if local(x) in ('Latitude','Longitude')}
            try:
                lat,lon=float(vals['Latitude']),float(vals['Longitude'])
                if 49<lat<54 and 2<lon<9: coords[q]=(lat,lon)
            except (KeyError,ValueError,TypeError): pass
        result={}
        for k,qs in assignments.items():
            if len(qs)==1 and next(iter(qs)) in coords:
                lat,lon=coords[next(iter(qs))]; result[k]={'lat':lat,'lon':lon,'positionSource':'CHB NDOV'}
        print('CHB gekoppeld:',len(result),'van',len(needed),flush=True)
        return result
    except Exception as exc:
        print('CHB niet beschikbaar:',exc,flush=True); return {}

def load_stop_coordinates():
    cached=old.get('stopCoordinates',{})
    for b in list(buses.values())+[f.get('latest',{}) for f in fleet.values()]:
        for r in b.get('stops',[]):
            if r.get('code') and 'lat' in r and 'lon' in r and r['code'] not in cached:
                cached[r['code']]={'lat':r['lat'],'lon':r['lon'],'positionSource':'Eerder ontvangen halte'}
    needed={r['code']:r for b in buses.values() for r in b.get('stops',[]) if not stop_position_from_record(r)}
    missing=set(needed)-set(cached)
    if not missing and not any(b.get("stops") for b in buses.values()): return cached
    def variants(code):
        code=str(code or '').strip().upper()
        return {code,code.removeprefix('ARR:'),code.removeprefix('ARR_')} - {''}
    lookup={}
    for k in missing:
        for v in variants(k)|variants(needed[k].get('timingCode')): lookup.setdefault(v,set()).add(k)
    cached.update(chb_coordinates(missing) if missing else {})
    candidates={}
    for url in ('https://gtfs.ovapi.nl/nl/gtfs-nl.zip',):
        try:
            req=Request(url,headers={'User-Agent':'BusRadarLimburg/4.6.7'})
            with urlopen(req,timeout=90) as response: raw=response.read(400_000_001)
            print('GTFS download bytes:',len(raw),flush=True)
            if len(raw)>400_000_000: raise ValueError('GTFS te groot')
            with zipfile.ZipFile(io.BytesIO(raw)) as z:
                try: match_gtfs(z)
                except Exception as exc: print('GTFS trajectkoppeling:',exc,flush=True)
                with z.open('stops.txt') as f:
                    for r in csv.DictReader(io.TextIOWrapper(f,encoding='utf-8-sig')):
                        keys=set()
                        for v in variants(r.get('stop_id'))|variants(r.get('stop_code')): keys.update(lookup.get(v,()))
                        if not keys: continue
                        try: lat,lon=float(r['stop_lat']),float(r['stop_lon'])
                        except (KeyError,ValueError,TypeError): continue
                        if not (49<lat<54 and 2<lon<9): continue
                        for k in keys: candidates.setdefault(k,set()).add((lat,lon))
            break
        except Exception as exc: print('GTFS halteposities niet beschikbaar:',exc,flush=True)
    for k,pts in candidates.items():
        if len(pts)==1 and k not in cached:
            lat,lon=next(iter(pts)); cached[k]={'lat':lat,'lon':lon,'positionSource':'GTFS OVapi'}
    # Direct OVapi stop lookup by operator stop code; only accept explicit matching stop coordinates.
    def lookup_stop(k):
        try:
            req=Request('https://v0.ovapi.nl/stopareacode/'+quote(k,safe=''),headers={'User-Agent':'BusRadarLimburg/4.6.7'})
            with urlopen(req,timeout=4) as response: obj=json.loads(response.read(2000000))
            found=[]
            def walk(o):
                if isinstance(o,dict):
                    if str(o.get('UserStopCode',''))==k or (needed[k].get('timingCode') and str(o.get('TimingPointCode',''))==needed[k]['timingCode']):
                        pt=stop_position(o)
                        if pt: found.append(pt)
                    for v in o.values(): walk(v)
                elif isinstance(o,list):
                    for v in o: walk(v)
            walk(obj)
            if found and all(x==found[0] for x in found): return k,dict(found[0],positionSource='OVapi')
        except Exception: pass
        return k,None
    with ThreadPoolExecutor(max_workers=16) as pool:
        for k,pt in pool.map(lookup_stop,sorted(missing-set(cached))[:80]):
            if pt: cached[k]=pt
    print('Halteposities:',len(needed.keys() & cached.keys()),'van',len(needed),flush=True)
    for k in sorted(missing-set(cached))[:100]:
        if not stop_position_from_record(needed[k]): print('HALTE ONTBREEKT',k,needed[k].get('timingCode'),needed[k].get('name'),flush=True)
    return cached

def stop_position_from_record(r):
    return ('lat' in r and 'lon' in r) or ('rd-x' in r and 'rd-y' in r)

test_path=Path('test-buses.json')
test_data=old.get('testSnapshot') or load(test_path,{})
test_items=test_data.get('buses',[])
live_buses=buses
buses={**buses,**{('test',i):b for i,b in enumerate(test_items)}}
stop_coordinates=load_stop_coordinates()
for b in buses.values():
    for r in b.get('stops',[]):
        if not stop_position_from_record(r): r.update(stop_coordinates.get(r['code'],{}))

if test_items:
    test_path.write_text(json.dumps(test_data,ensure_ascii=False,separators=(',',':')))
buses=live_buses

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
stop_names=old.get('stopNames',{})
for b in buses.values():
    for r in b.get('stops',[]):
        if r.get('name') and not str(r['name']).isdigit(): stop_names[r['code']]=r['name']
    if b.get('stopName'): stop_names[str(b.get('userstopcode',''))]=b['stopName']
for b in buses.values():
    if not b.get('stopName'): b['stopName']=stop_names.get(str(b.get('userstopcode','')))
for n,b in buses.items():
    entry=fleet.setdefault(str(n),{'first':b['updated'],'history':[]})
    entry['last']=b['updated']; entry['latest']={k:v for k,v in b.items() if k not in ('stops','routeShape')}
    history=entry['history']; history.append({k:b.get(k) for k in ('updated','lineplanningnumber','line','destination','journeynumber','rd-x','rd-y','punctuality','operatingday','reinforcementnumber','userstopcode','passagesequencenumber')}); entry['history']=history[-200:]
for n,b in previous.items():
    if n not in buses and n not in observed and eligible(b) and valid_position(b):
        b['stops']=[{k:v for k,v in r.items() if not k.startswith('expected')} for r in b.get('stops',[])]; buses[n]=b
diagnostics['retained']=sum(n not in observed for n in buses)
for entry in fleet.values():
    for k in ('stops','routeShape'): entry.get('latest',{}).pop(k,None)
result={'diagnostics':diagnostics,'updated':now(),'messages':messages,'errors':errors,'connected':messages>0,'count':len(buses),'observedCount':len(observed),'confirmedCount':sum(n in observed for n in buses),'buses':list(buses.values()),'fleet':fleet,'stopNames':stop_names,'stopCoordinates':stop_coordinates,'testSnapshot':test_data}
Path('buses.json').write_text(json.dumps(result,ensure_ascii=False,separators=(',',':'))); print('Berichten:',messages,'Voertuigen:',len(buses))
