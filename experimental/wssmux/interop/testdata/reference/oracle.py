"""Independent byte decoder for synthetic fixture traces. Standard library only."""
import struct,re,hashlib
from reference import FIX,require,read
commands=('SYN','FIN','PSH','NOP','UPD')
def decode(raw,version):
    data=bytes.fromhex(raw)
    seen=[]
    while data:
        require(len(data)>=8,'short header')
        v,cmd,n,sid=struct.unpack_from('<BBHI',data)
        require(v==version and cmd<len(commands),'bad command/version')
        require(n<=len(data)-8,'short body')
        body,data=data[8:8+n],data[8+n:]
        row=dict(command=commands[cmd],id=sid,length=n)
        if cmd==4:
            require(v==2 and n==8,'invalid credit')
            row['consumed'],row['window']=struct.unpack('<II',body)
        elif cmd==2:row['body_hex']=body.hex()
        else:require(n==0,'nonempty control')
        seen.append(row)
    return seen

def compare(log):
    observed=re.findall(r'^S2TRACE (\S+) (\w+) (\w+)$',log,re.M)
    expect=read(FIX/'exchanges.json')['exchanges']
    require(len(observed)==len(expect)==3 and {m for m,_,_ in observed}==set(expect),'trace modes')
    for mode,outgoing,reply in observed:
        r=expect[mode];v=r['version']
        require(outgoing==r['server_hex'] and reply==r['client_hex'],mode+' golden mismatch')
        f,b=decode(outgoing,v),decode(reply,v)
        require(f==r['server_frames'] and b==r['client_frames'],'independent decode')
        require(all(x['id']==3 for x in f+b),'stream IDs')
        target=bytes.fromhex(f[1]['body_hex'])
        require(struct.unpack('>H',target[:2])[0]==len(target)-2 and target[2:]==b'8080','target')
        require(f[0]['command']=='SYN' and f[-1]['command']==b[-1]['command']=='FIN','stream lifetime')
        require(b[-2]['body_hex']==b'reply'.hex(),'response')
        if v==2:require(b[0]['consumed']==257 and b[0]['window']==262144,'UPD')
    return {m:dict(server_hex=x,client_hex=y) for m,x,y in observed}

def selftest():
    failures=0
    for r in read(FIX/'vectors.json')['parser']:
        try:decode(r['hex'],r['version'])
        except RuntimeError:failures+=1
        else:raise RuntimeError('invalid case passed '+r['id'])
    require(failures>=14,'negative coverage')
    for m,r in read(FIX/'exchanges.json')['exchanges'].items():
        for side in ['client','server']:
            require(decode(r[side+'_hex'],r['version'])==r[side+'_frames'],m)
    require(decode('0203000000000000',2)==[dict(command='NOP',id=0,length=0)],'NOP')
if __name__=='__main__':selftest();print("Synthetic decoder checks passed")
