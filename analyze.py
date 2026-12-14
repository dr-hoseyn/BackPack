"""Rebuild run and median tables. Run next to the retained console measurements."""
import json, csv, math, statistics as st
from collections import defaultdict
from pathlib import Path

def percentiles(ns):
    ms=sorted(t/1e6 for t in ns)
    return {f'p{p}_ms':ms[math.ceil(p*len(ms)/100)-1] for p in (50,95,99,99.9)}

def summarize(rows):
    v=[r for r in rows if r['verified']]
    result={'trials':len(rows),'failures':len(rows)-len(v)}
    if 'fanout' in rows[0]:
        assert len(rows)==1
        r=rows[0]
        n=r['fanout']*r['rounds']
        assert len(r['latencies'])==n and min(r['latencies'])>0
        bits=16*r['size']*n
        return result|percentiles(r['latencies'])|dict(writes=r['writes'],allocs_per_op=r['allocs']/n,
            seconds=r['ns']/1e9,Mbps=bits*1000/r['ns'],cores=r['cpu_ns']/r['ns'],
            cores_per_Gbps=r['cpu_ns']/bits,max_rss_MiB=r['rss_kb']/1024)
    if 'echo' in rows[0]:
        return result|percentiles(r['ns'] for r in rows)
    ns=sum(r['ns'] for r in rows)
    cpu=sum(r['cpu_ns'] for r in rows)
    hold=rows[0].get('hold')
    ops=hold or len(rows)
    bits=8*sum(32*hold if hold else r['size']*(1+(r['dir']=='duplex')) for r in v)
    result.update(seconds=ns/1e9,Mbps=bits*1000/ns,cores=cpu/ns,
        cores_per_Gbps=cpu/bits if bits else None,allocs_per_op=sum(r['allocs'] for r in rows)/ops,
        gc=sum(r['gc'] for r in rows),max_rss_MiB=max(r['rss_kb'] for r in rows)/1024,
        max_heap_MiB=max(r['heap'] for r in rows)/2**20,max_fds=max(r['fds'] for r in rows),
        max_goroutines=max(r['goroutines'] for r in rows))
    if hold:
        assert rows[0]['live']==hold
        return result
    # In a one-way transaction the sender sees only a digest read. Use the
    # receiver's payload gaps. Duplex includes the final digest on both ends.
    stalls=[r[k]['StallUS']/1000 for r in rows for k,d in [('client','upload'),('server','download')] if r['dir']!=d]
    return result|percentiles(r['ns'] for r in rows)|dict(
        max_gap_ms=max(stalls),rto=sum(r['timeouts'] for r in rows),
        loss_probes=sum(r['probes'] for r in rows),retrans=sum(r['retrans'] for r in rows),
        incomplete=sum(any(r[k]['Received']!=r['size'] for k,d in [('client','upload'),('server','download')] if r['dir']!=d) for r in rows),
        timeouts_after_digest_write=sum(r[k]['AckTimeout'] and r[peer]['AckWritten']==32 for r in rows for k,peer in [('client','server'),('server','client')]),
        ack_timeouts=sum(r[k]['AckTimeout'] for r in rows for k in ('server','client')),
        subflows=min(len(r['end_paths'] or []) for r in rows))

groups=defaultdict(list)
trials=[]
checks=[]
failed=[]
for f in sorted(Path('.').glob('ws16*.log')):
    if f.stem not in ('ws16a','ws16b','ws16c'):continue
    active=False
    for line in f.read_text(errors='replace').splitlines():
        if line.startswith('MATRIX '):
            assert not active
            active=True
            _,profile,rep,arm=line.split()
            rows=[]
            transitions=[]
            checks=[]
        elif line.startswith('LAB_CC '):
            checks.append(line)
        elif line.startswith('AUDIT '):
            r=json.loads(line[6:])
            if 'phase_paths' in r:
                transitions.append(len(r['phase_paths']))
            else:
                rows.append(r)
        elif line.startswith('RESULT '):
            assert active and line.split()[1:4]==[profile,rep,arm]
            active=False
            status=int(line.split()[-1])
            client=server='bbr'
            assert sorted(checks)==['LAB_CC client bbr','LAB_CC server bbr'],(f,checks)
            assert arm in ('original','batch')
            if 'dir' in rows[0]:
                assert len(rows)==len(set((r['dir'],r['size']) for r in rows))
                assert all(len(r['paths'] or [])==0 for r in rows)
                short=False
                sizes=[65536,1048576] if short else [16384,32768,65536,262144,1048576]
                directions=['download','upload'] if short else ['download','upload','duplex']
                assert {(r['dir'],r['size']) for r in rows}=={(d,n) for d in directions for n in sizes}
                for r in rows:
                    assert len(r['end_paths'] or [])==len(r['paths'] or [])
                    if r['verified']:
                        assert r['ns']<=10000000000
                        for who,out,incoming in [('client','upload','download'),('server','download','upload')]:
                            x=r[who]
                            assert not x['WriteError'] and not x['ReadError']
                            if r['dir']!=incoming:assert x['Written']==r['size'] and x['AckRead']==32
                            if r['dir']!=out:assert x['Received']==r['size'] and x['AckWritten']==32
            if 'echo' in rows[0]:assert [r['echo'] for r in rows]==list(range(1025 if profile=='tail' else 161))
            assert bool(status)==any(not r['verified'] for r in rows)
            for r in rows:
                if not r['verified']:
                    failed.append(dict(profile=profile,rep=rep,arm=arm,**r))
            for r in rows:
                if 'dir' not in r:continue
                for k,peer in [('client','server'),('server','client')]:
                    x,y=r[k],r[peer]
                    if x['DigestSentUS']:
                        assert x['Received']==r['size'] and x['DigestSentUS']>=x['LastPayloadUS']
                    if x['DigestReadUS'] and r['verified']:
                        assert y['DigestSentUS'] and x['DigestReadUS']>=y['LastPayloadUS']
            values=summarize(rows)
            trials.append(dict(client=client,server=server,profile=profile,rep=rep,arm=arm,status=status,**values))
            groups[profile,arm,'all',0].append(values)
            if 'dir' in rows[0]:
                for r in rows:
                    groups[profile,arm,r['dir'],r['size']].append(summarize([r]))
    assert not active, f
medians=[]
for (profile,arm,direction,size),runs in groups.items():
    assert len(runs)==3,(profile,arm,len(runs))
    summary={k:st.median(r[k] for r in runs) if all(r[k]!=None for r in runs) else None for k in runs[0]}
    for k in ('failures','trials','ack_timeouts','incomplete','timeouts_after_digest_write'):
        if k in summary:summary[k]=sum(r[k] for r in runs)
    if direction!='all':
        # The three elapsed times are individual observations, not tail estimates.
        for k in ('p95_ms','p99_ms','p99.9_ms'):summary.pop(k)
    medians.append(dict(profile=profile,arm=arm,direction=direction,size=size,**summary))
seen=defaultdict(set)
for t in trials:
    seen[t['profile'],t['arm']].add(t['rep'])
assert all(reps=={'1','2','3'} for reps in seen.values())
for name,data in [('runs',trials),('medians',medians)]:
    with open(name+'.csv','w',newline='') as out:
        w=csv.DictWriter(out,dict.fromkeys(k for r in data for k in r))
        w.writeheader()
        w.writerows(data)
Path('failed.json').write_text(json.dumps(failed,indent=2)+'\n')
print(len(trials),'runs',len(medians),'groups')
