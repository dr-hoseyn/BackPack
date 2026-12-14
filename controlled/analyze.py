from pathlib import Path
import json,re,statistics,collections
from statistics import median
root=Path(__file__).resolve().parent
def parse(f):
 current=None
 window=1048576
 armTag=''
 for line in f.read_text(errors='replace').splitlines():
  if line.startswith("ARM "):armTag=line.split()[1]
  if line.startswith('WINDOW '): window=int(line.split()[1])
  if line.startswith('BEGIN '):
   assert current is None
   _,rep,case,mode,n,size,duration=line.split()
   current=dict(run=int(rep),case=case,transport=mode,arm=mode if window==1048576 else 'small',window=window,client=[],server=[],errors=[],digests=[],pilot=[],netem=[])
   if f.stem=='lab12paths':
    current['case']='paths'
    current['arm']=armTag
  if current is None:continue
  if line.startswith("LAB_CC "):
   _,side,value=line.split()
   current[side].append(value)
  if line.startswith('qdisc netem'):current['netem'].append(line)
  if 'auto tick=' in line:current['pilot'].append(line.split('auto ')[-1])
  if line.startswith('MEASURE '):
   assert 'sample' not in current
   current['sample']=json.loads(line[8:])
  if ' DIGEST ' in line:
   d,z,*rest=line.split(' DIGEST ')[-1].split()
   current['digests'].append(dict(direction=d,size=int(z),**dict(kv.split('=') for kv in rest)))
  if '.go:' in line and not any(k in line for k in ('yield opener=', 'sender opener=', 'auto tick=', 'selected carriers=', ' DIGEST ')):current['errors'].append(line.strip())
  if line.startswith('END '):
   _,r,c,m,exitcode=line.split()
   assert (r,c,m)==(rep,case,mode)
   current['exit']=int(exitcode)
   if not current['exit']:
    sockets=6 if case=='digest' else 16 if mode=='mptcp' else {'paced':2,'download':3,'upload':3,'loss':14}[case]
    for side in ['client','server']:
     assert current[side]==['cubic']*sockets,(f,rep,mode,side,len(current[side]))
    if case=='digest':
     assert len(current['digests'])==6
     for d in current['digests']:
      assert d['verified']=='true' and int(d['sent'])==int(d['received'])==d['size'] and d['digest_written']==d['digest_read']=='32'
    else:
     x=current['sample']
     assert x['mode']==mode and x['case']==case and x['client_cc']=='cubic' and x['carriers']==sockets
     assert x['procs']==8 and x['n']==16 and x['size']==int(size) and x['errors']==0 and x['ops']>0
     assert x['subflows']==(0 if mode=='wssmux' else sockets*(2 if armTag=='dual' else 1)) and x['elapsed_s']<110
     if mode!='mptcp': assert x['pilot_s']>=1.99
     if armTag=='dual':
      for k in ('initial_carrier_paths','final_carrier_paths'):
       assert len(x[k])==sockets and all(len(z)==2 for z in x[k])
      # Subflow positions are kernel enumeration slots, not interface IDs.
      current['received_deltas']=[[b['received_bytes']-a['received_bytes'] for a,b in zip(start,end)] for start,end in zip(x['initial_carrier_paths'],x['final_carrier_paths'])]
      assert all(v>0 for pair in current['received_deltas'] for v in pair)
     if case in ('upload','download'):
      assert x['verified_bytes']==x['ops']*int(size) and x['latency_kind']=='write'
     if case=='paced': assert x['ops']==8000
     if case=='loss': assert len(current['netem'])==2 and all('loss 5%' in l and 'delay 46.5ms' in l for l in current['netem'])
   yield current
   current=None
 assert current is None and 'SUITE_DONE' in f.read_text(errors='replace')
data=[r for f in sorted(root.glob('lab12*.log')) for r in parse(f)]
assert len(set((x['case'],x['run'],x['arm']) for x in data))==len(data)
(root/'trials.json').write_bytes((json.dumps(data,indent=2)+'\n').encode())
labels={'dual':'Hybrid two veth pairs','hybrid':'Hybrid auto','wssmux':'WSSMux','hybrid-old':'WSSMux on MPTCP','small':'Hybrid 256 KiB','mptcpmux':'MPTCP TLS Mux','mptcp':'Native MPTCP'}
tables={}
summary={}
for case in ('loss','paced','download','upload','digest','paths'):
 lines=['| Mode | Valid | Mbps | CPU/Gbps | p99 ms | Max ms | Worst ms | RSS MiB | Ready heap MiB | ≥500 ms per 10k | ≥1 s total |','|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|']
 if case=='digest':lines=['| Mode | Valid bursts | 64 KiB ↓ / ↑ ms | 256 KiB ↓ / ↑ ms | 1 MiB ↓ / ↑ ms |','|---|---:|---:|---:|---:|']
 for arm,title in labels.items():
  g=[r for r in data if r['case']==case and r['arm']==arm]
  if not g:continue
  if case=='digest':
   ds=[d for r in g for d in r['digests'] if d['verified']=='true']
   vs=[title,f'{len(ds)}/{6*len(g)}']
   for size in (65536,262144,1048576):
    s=[]
    for direction in ('download','upload'):
     times=[float(d['elapsed_ms']) for d in ds if d['size']==size and d['direction']==direction]
     s.append(f'{median(times):.1f}' if len(times)>=3 else '—')
    vs.append(' / '.join(s))
  else:
   good=[r['sample'] for r in g if not r['exit']]
   vs=[title,f'{len(good)}/{len(g)}']
   ms={}
   if len(good)>=3:
    for k in ('Mbps','cpu_per_Gbps','p99_ms','max_ms','worst','rss_MiB','ready_heap_MiB','per10k_ge_500ms','total'):
     if k=='worst': v=max(x['max_ms'] for x in good)
     elif k=='total':v=sum(x['stalls_ge_1000ms'] for x in good)
     else:v=median(x[k] for x in good)
     ms[k]=v
     vs.append(str(v) if k=='total' else f'{v:.3f}' if k in ('p99_ms','cpu_per_Gbps') else f'{v:.2f}')
   else:vs.extend(['—']*9)
   summary.setdefault(case,{})[arm]=ms
  lines.append('| '+' | '.join(vs)+' |')
 if len(lines)>2:tables[case]='\n'.join(lines)
(root/'medians.json').write_bytes((json.dumps(summary,indent=2)+'\n').encode())
print('attempts',len(data),'failed',[(r['run'],r['arm'],r['errors'][:2]) for r in data if r['exit']])
