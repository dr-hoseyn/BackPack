"""Shared, read-only build and evidence helpers for the pinned Go reference."""
import csv, hashlib, json, os, pathlib, subprocess, sys
from pathlib import Path
BASE=Path(__file__).resolve().parent
FIX=BASE/'fixtures'
NETWORK='internal/utils/network'
def require(ok, message):
    if not ok: raise RuntimeError(message)
def env(race=False):
    e={k:v for k,v in os.environ.items() if not k.startswith(('BP_','S2_','SMUX_')) and k not in ('GOOS','GOARCH','GODEBUG','GOMEMLIMIT','GOGC','GOEXPERIMENT','GORACE')}
    e.update(GOFLAGS='',GOWORK='off',GOENV='off',GOTOOLCHAIN='go1.26.12',CGO_ENABLED=str(int(race)),GOMAXPROCS='4')
    return e
def digest(b):return hashlib.sha256(b).hexdigest()
def write(path,obj):
    path.write_bytes((json.dumps(obj,indent=2,sort_keys=True,ensure_ascii=False)+'\n').encode())
def read(path):return json.loads(Path(path).read_text(encoding="utf-8-sig"))
def rows(path):
    with open(path,encoding='utf-8-sig',newline='') as f:return list(csv.DictReader(f))
def table(path,data):
    with path.open('w',encoding='utf8',newline='') as f:
        out=csv.DictWriter(f,fieldnames=data[0].keys());out.writeheader();out.writerows(data)
def verify(root,kind='integrated'):
    # Record actual Go build inputs before and after the run. Test cases
    # are overlaid from this directory and never installed into Go packages.
    files = []
    for path in root.rglob('*'):
        if path.suffix not in ('.go', '.s', '.syso', '.c', '.cc', '.h', '.mod', '.sum'):
            continue
        rel = path.relative_to(root)
        if '.git' in rel.parts or 'target' in rel.parts or not path.is_file():
            continue
        files.append((rel.as_posix(), digest(path.read_bytes().replace(b'\r\n', b'\n'))))
    require((root/NETWORK).is_dir() and files, 'expected BackPack Go tree')
    return digest(json.dumps(sorted(files)).encode())
def build(root,tmp,name='reference',race=False,linux=False,only=None):
    e=env(race)
    if linux:e.update(GOOS='linux',GOARCH='amd64')
    dest=tmp/(name+'.test'+('.exe' if os.name=='nt' and not linux else ''))
    files=sorted((BASE/'go').glob('*_test.go'))
    if only:files=[p for p in files if p.stem in only]
    require(files,'missing tests')
    overlay=tmp/(name+'.json')
    mapping={str(root/NETWORK/('zz_s2_'+p.name)):str(p) for p in files}
    require(all(not Path(k).exists() for k in mapping),'test name collision')
    write(overlay,{'Replace':mapping})
    cmd=['go','test','-c','-mod=readonly','-buildvcs=false','-trimpath','-overlay='+str(overlay),'-o',str(dest)]
    subprocess.run(cmd+(['-race'] if race else [])+['./'+NETWORK],cwd=root,env=e,check=True,timeout=360)
    return dest
def selected(exe,pattern,root,config=None,timeout=50,log=None):
    cmd=[str(exe),'-test.v','-test.parallel=1','-test.count=1','-test.run='+pattern,'-test.timeout='+str(timeout)+'s']
    result=subprocess.run(cmd,cwd=root,env={**env(),**(config or {})},text=True,encoding='utf8',errors='replace',stdout=subprocess.PIPE,stderr=subprocess.STDOUT,timeout=timeout+4)
    if log:log.write_text(result.stdout,encoding='utf8')
    require(result.returncode==0 and '--- PASS:' in result.stdout and '--- SKIP:' not in result.stdout,result.stdout[-3400:])
    return result.stdout
