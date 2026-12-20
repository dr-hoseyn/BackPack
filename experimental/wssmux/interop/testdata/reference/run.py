"""Stage 2 Go reference. Each invocation writes to an unused external directory."""
from reference import *
import argparse, tempfile, time, secrets, re, platform, threading, queue
import oracle

def peer_pair(server,client,mode,work,server_id,client_id):
    secret=secrets.token_hex(24)
    procs=[]; logs={}
    def start(exe,role,addr=""):
        e=env()
        e.update(S2_ROLE=role,S2_MODE=mode,S2_SECRET=secret,S2_ADDR=addr)
        p=subprocess.Popen([str(exe),'-test.v','-test.run=^TestS2Peer$','-test.timeout=26s'],env=e,cwd=work,stdout=subprocess.PIPE,stderr=subprocess.STDOUT,stdin=subprocess.PIPE,text=True,encoding="utf-8",errors="replace")
        procs.append(p)
        q=queue.Queue(); logs[role]=[]
        def pump():
            for line in p.stdout:
                logs[role].append(line);q.put(line.strip())
            q.put(None)
        thread=threading.Thread(target=pump,daemon=True);thread.start()
        return p,q,thread
    def wait(c,key):
        end=time.monotonic()+14
        while time.monotonic()<end:
            line=c[1].get(timeout=max(.1,end-time.monotonic()))
            if line is None:break
            if line.startswith(key):return line
        raise RuntimeError("no "+key)
    try:
        s=start(server,"server")
        addr=wait(s,"S2READY ").split()[1]
        require(re.fullmatch(r'127\.0\.0\.1:[0-9]+',addr),"expected local server")
        c=start(client,"client",addr)
        for peer in [s,c]:wait(peer,'S2EMPTY')
        for p,_,_ in [s,c]:p.stdin.write('stop\n');p.stdin.flush()
        for role,(p,_,reader) in zip(['server','client'],[s,c]):
            rc=p.wait(timeout=7);reader.join(timeout=2)
            require(rc==0 and any('--- PASS: TestS2Peer ' in l for l in logs[role]),"failed "+role)
        return dict(client=client_id,server=server_id,mode=mode,streams_per_peer=3,preclose_streams=0,preclose_queued=0,wire_closed=True,status="PASS")
    except Exception as exc:
        # Keep synthetic endpoint addresses and the one-run secret out of reports.
        excerpt=re.sub(r'127\.0\.0\.1:\d+','loopback',''.join(sum(logs.values(),[]))).replace(secret,'[redacted]')
        raise RuntimeError(excerpt[-1800:]) from exc
    finally:
        for p in procs:
            if p.poll() is None:p.kill()
            p.wait(timeout=5)

def main():
    ap=argparse.ArgumentParser(description=__doc__)
    ap.add_argument('integrated',type=Path);ap.add_argument('out',type=Path)
    ap.add_argument('--clean',type=Path)
    ap.add_argument('--race',action='store_true')
    ap.add_argument('--only',help='exact TestS2 name or comma separated names')
    ap.add_argument('--cross',action='store_true',help='compile for Linux amd64 only')
    ap.add_argument('--label',default='unclassified-loopback')
    a=ap.parse_args()
    roots={'integrated':a.integrated.resolve(strict=True)}
    if a.clean:roots['clean']=a.clean.resolve(strict=True)
    out=a.out.resolve()
    require(not any(out.is_relative_to(r) for r in roots.values()),'output must be external')
    require(not(a.cross and (a.only or a.race)),'incompatible build modes')
    out.mkdir()
    oracle.selftest()
    pinned={k:verify(r,k) for k,r in roots.items()}
    manifest=dict(sources=pinned,go=subprocess.check_output(['go','version'],env=env(),text=True).strip(),race=a.race,cross=a.cross,os=platform.system(),machine=platform.machine(),label=a.label,GOMAXPROCS=4)
    write(out/'environment.json',manifest)
    with tempfile.TemporaryDirectory() as d:
        tmp=Path(d)
        exe=build(roots['integrated'],tmp,race=a.race,linux=a.cross)
        programs={'integrated':exe}
        if 'clean' in roots:programs['clean']=build(roots['clean'],tmp,'clean',a.race,a.cross)
        manifest['executables']={k:digest(f.read_bytes()) for k,f in programs.items()}
        write(out/'environment.json',manifest)
        if a.cross:
            print('COMPILE ONLY linux/amd64');return
        alltests=['TestS2Negotiate','TestS2Edges','TestS2Header','TestS2Parser','TestS2Discard','TestS2Prelude','TestS2TLS','TestS2Trace','TestS2Replay','TestS2Concurrent','TestS2Relay','TestS2Churn','TestS2Recovery','TestS2Interrupt','TestS2Peer','TestS2Idle']
        chosen=a.only.split(',') if a.only else alltests
        require(set(chosen)<=set(alltests),'unknown selection')
        inputs={'S2_VECTORS':str(FIX/'vectors.json'),'S2_EXCHANGES':str(FIX/'exchanges.json')}
        results=[]
        for test in chosen:
            print(test,flush=True)
            start=time.monotonic()
            if test=='TestS2Peer':
                peers=[]
                for server,client in [('integrated','integrated')]+([('integrated','clean'),('clean','integrated')] if a.clean else []):
                    for mode in ('framed1','framed2','no-confirm2','raw','raw2'):
                        peers.append(peer_pair(programs[server],programs[client],mode,tmp,server,client))
                        table(out/'peers.csv',peers)
                cases=len(peers)
            else:
                log=selected(exe,'^'+test+'$',roots['integrated'],inputs,timeout=55,log=out/(test+'.log'))
                require('--- PASS: '+test+' ' in log,'missing top-level pass')
                if test=='TestS2Trace':write(out/'observed.json',oracle.compare(log))
                cases=max(1,len(re.findall('--- PASS: '+test+'/',log)))
            results.append(dict(test=test,status='PASS',cases=cases,wall=round(time.monotonic()-start,3)))
            table(out/'results.csv',results)
    require(pinned=={k:verify(r,k) for k,r in roots.items()},'source drift')
    print('PASS',len(results),'selected fixtures. Post-run inputs verified.')
if __name__=='__main__':main()
