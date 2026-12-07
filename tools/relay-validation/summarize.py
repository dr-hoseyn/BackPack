#!/usr/bin/env python3
"""Summarize the synthetic WSSMux benchmark without interpreting strace time as CPU."""
import argparse
import collections
import itertools
import json
import math
from pathlib import Path
import re
import statistics
import subprocess

TRACE = re.compile(r'^([0-9]+\.[0-9]+)\s+(\w+)\((.+)\)\s+=\s+(-?[0-9]+)(?:\s+([A-Z][A-Z0-9_]+))?')
FD = re.compile(r'^(\d+)')
PORT = re.compile(r'sin6?_port=htons\((\d+)\)')
DURATION = re.compile(r'<([0-9.]+)>\s*$')
TLS = re.compile(r'"\\x17\\x03\\x03\\x([0-9a-f]{2})\\x([0-9a-f]{2})')
READS = {'read', 'readv', 'recvfrom', 'recvmsg'}
PROFILE_DIVIDER = '-----------+-------------------------------------------------------'

def pct(values, p):
    if not values:
        return None
    return sorted(values)[math.ceil(len(values) * p / 100) - 1]

def distribution(values):
    return {'p50': pct(values, 50), 'p90': pct(values, 90), 'p99': pct(values, 99)}

def sizes(values):
    bins = {str(i): 0 for i in (128, 512, 1024, 4096, 16406)}
    for value in values:
        for i in bins:
            if value <= int(i):
                bins[i] += 1
    return {**distribution(values), 'cumulative_at_most': bins}

def trace_summary(run, directory):
    groups = collections.defaultdict(list)
    unmatched = collections.Counter()
    for role in ('server', 'client'):
        relay_port = run['entry_port'] if role == 'server' else run['backend_port']
        carrier_port = run['tunnel_port']
        def classify(ports):
            if carrier_port in ports and relay_port not in ports: return 'carrier'
            if relay_port in ports and carrier_port not in ports: return 'relay'
            if relay_port in ports and carrier_port in ports:
                raise RuntimeError(f'Ambiguous TCP ports: {ports}')
            return None

        snapshot = json.loads((directory / f'{role}.strace.initial.json').read_text())
        by_inode = {}
        for net_table in ('tcp','tcp6'):
            for line in snapshot[net_table].splitlines()[1:]:
                fields = line.split()
                ports = {int(fields[i].rsplit(':', 1)[1], 16) for i in (1, 2)}
                by_inode[fields[9]] = classify(ports)
        known = {}
        unknown = set()
        number = 0
        for fd, description in snapshot['fds'].items():
            if description.startswith('socket:['):
                number += 1
                layer = by_inode.get(description.removeprefix('socket:[').removesuffix(']'))
                if layer is not None: known[int(fd)] = (layer, number)
                else: unknown.add(int(fd))

        lifecycle = {'accept', 'accept4', 'connect', 'close', 'dup', 'dup2', 'dup3'}
        logs = []
        for trace in directory.glob(f'{role}.strace.*'):
            if trace.name.endswith('.json'): continue
            thread = int(trace.suffix[1:])
            for sequence, line in enumerate(trace.read_text().splitlines()):
                log = TRACE.match(line)
                if not log:
                    if '<detached ...>' not in line and 'resumed>' not in line and not re.search(r'ERESTART|SIG[A-Z]+|restarted',line) and re.search(r'(read|write|accept4|connect|close)\(',line):
                        unmatched[role + '_unparsed'] += 1
                    continue
                stamp, op, args, returned, errno = log.groups()
                match = FD.match(args)
                if not match: continue
                length = DURATION.search(line)
                stamp=float(stamp)
                # New descriptors become observable on accept/connect return. Linux releases a
                # descriptor early in close; treat close at entry when another thread reuses it.
                order = round((stamp + (float(length[1]) if length and op in lifecycle and op != 'close' else 0))*1e6)
                logs.append((order, 0 if op in lifecycle else 1, thread, sequence, stamp, op, int(match[1]), args, int(returned), errno))
        for _, _, _, _, stamp, op, fd, args, returned, errno in sorted(logs):
            if op in ('accept','accept4'):
                if returned >= 0:
                    number += 1
                    unknown.discard(returned)
                    if fd in known: known[returned] = (known[fd][0], number)
                    else: unknown.add(returned)
                continue
            if op == 'connect':
                p = PORT.search(args)
                layer = classify({int(p[1])}) if p else None
                if layer:
                    number += 1
                    unknown.discard(fd)
                    known[fd] = (layer,number)
                elif p:
                    unknown.add(fd)
                continue
            if op == 'close':
                if returned == 0:
                    known.pop(fd,None)
                    unknown.discard(fd)
                continue
            if op in ('dup','dup2','dup3'):
                if returned >= 0:
                    if fd in known: known[returned] = known[fd]
                    elif fd in unknown: unknown.add(returned)
                continue
            if fd not in known:
                if fd in unknown and returned > 0: unmatched[role+'_unknown_socket_positive'] += 1
                continue
            layer, stream = known[fd]
            direction = 'read' if op in READS else 'write'
            if op == 'splice':
                raise RuntimeError('Unexpected splice on TCP endpoint: direction needs explicit attribution')
            vector_lengths = re.findall(r'iov_len=(\d+)', args)
            requested_match = re.search(r', (\d+)$', args) if op in ('read', 'write') else None
            requested = sum(map(int, vector_lengths)) if vector_lengths else int(requested_match[1]) if requested_match else None
            header = TLS.search(args) if layer == 'carrier' and op == 'write' else None
            record = bool(header and int(''.join(header.groups()), 16) + 5 == returned == requested)
            groups[(role, layer, direction)].append((stamp, stream, op, returned, errno, requested, record))
    if len(groups) != 8 or any(unmatched.values()):
        raise RuntimeError(f'{directory}: expected 8 unambiguous groups, got {list(groups)}; {unmatched}')
    mb = (run['bulk_round_trip_bytes'] + run['probe_round_trip_bytes']) / 1e6
    rows = []
    for (role, layer, direction), events in sorted(groups.items()):
        successful = [e[3] for e in events if e[3] > 0]
        requested = [e[5] for e in events if e[5] is not None]
        record_writes = [e for e in events if e[-1]]
        tail = near_full_tail = paired_small = small_after_small = size_eligible = 0
        if layer == 'carrier' and direction == 'write':
            sockets = itertools.groupby(sorted((e for e in events if e[3] > 0),key=lambda e:(e[1],e[0])), key=lambda e:e[1])
            for _, stream in sockets:
                packets=list(stream)
                for a,b in itertools.pairwise(packets):
                    if a[-1] and b[-1] and 0 < b[3] <= 512:
                        if a[3] == 16406: tail += 1
                        if 16384 <= a[3] <= 16406: near_full_tail += 1
                        if a[3] <= 512: small_after_small += 1
                        if b[0]-a[0] <= .0005: paired_small += 1
                pair_end = -1
                for index,(a,b) in enumerate(itertools.pairwise(packets)):
                    if index <= pair_end or not a[-1] or not b[-1]: continue
                    if min(a[3],b[3])<=512 and a[3]+b[3]-44<=16384:
                        size_eligible += 1
                        pair_end = index+1
        rows.append({
            'role':role,'layer':layer,'direction':direction,'attempts':len(events),
            'positive':len(successful),'eof':sum(e[3] == 0 for e in events),
            'errors':dict(collections.Counter(e[4] or 'UNKNOWN' for e in events if e[3]<0)),
            'operations':dict(collections.Counter(e[2] for e in events)),
            'decimal_mb':mb,'calls_per_mb':len(events)/mb,'positive_calls_per_mb':len(successful)/mb,
            'bytes_returned':sum(successful),'bytes_requested':sum(requested),
            'requested':sizes(requested),'returned':sizes(successful),
            'complete_tls_outer_application_records':len(record_writes),
            'complete_record_sizes':sizes([e[3] for e in record_writes]),
            'small_after_full_tls_record':tail,'small_after_near_full_tls_record':near_full_tail,
            'eligible_nonoverlapping_record_pairs_by_size':size_eligible,'small_after_small_tls_record':small_after_small,
            'small_adjacent_tls_within_500us_strace':paired_small,
        })
    expected = (run['bulk_round_trip_bytes']+run['probe_round_trip_bytes'])//2
    for row in rows:
        if row['layer']=='relay' and row['bytes_returned'] != expected:
            raise RuntimeError(f"{directory}: {row['role']} relay {row['direction']} counted {row['bytes_returned']} bytes; expected {expected}")
    for direction,other in (('read','write'),('write','read')):
        first=next(r for r in rows if r['layer']=='carrier' and r['role']=='server' and r['direction']==direction)
        second=next(r for r in rows if r['layer']=='carrier' and r['role']=='client' and r['direction']==other)
        if abs(first['bytes_returned']-second['bytes_returned']) > 0.002*expected:
            raise RuntimeError(f"{directory}: carrier data did not reconcile across peers")
    return rows

def cpu_layer(stack):
    leaf = stack[0]
    joined = '\n'.join(stack)
    if 'Syscall' in leaf or re.search(r'\b(futex|epollwait|epollpwait|usleep|nanotime1|tgkill)$', leaf):
        direction = 'read' if re.search(r'\bsyscall\.(read|Read|recvfrom|Recvfrom)\b', joined) else 'write' if re.search(r'\bsyscall\.(write|Write|writev|sendto|Sendto)\b', joined) else None
        if direction:
            if 'gorilla/websocket' in joined or 'crypto/tls' in joined or 'refraction-networking/utls' in joined:
                return 'carrier_sys_' + direction
            if 'internal/utils/handlers' in joined: return 'relay_sys_' + direction
        return 'other_kernel_entry'
    for frame in stack:
        if ('crypto/' in frame or 'refraction-networking/utls' in frame) and 'golang.org/x/sys/cpu' not in frame:
            return 'tls'
        if 'gorilla/websocket' in frame:
            return 'websocket'
        if 'xtaci/smux' in frame:
            return 'smux'
        if 'internal/utils/handlers' in frame:
            return 'relay_userspace'
        if 'internal/utils/network.(*webSocketStream)' in frame or 'internal/utils/network.(*mux' in frame:
            return 'carrier_adapters'
        # Charge runtime work to the runtime unless the leaf is a copy primitive
        # or a generic helper whose enclosing component can be identified.
        if (frame == leaf and frame.startswith('runtime.') and frame not in
            ('runtime.memmove','runtime.memclrNoHeapPointers','runtime.slicecopy')):
            return 'runtime'
    return 'other'

def pprof_result(profile, go):
    raw = subprocess.check_output([go,'tool','pprof','-traces',str(profile)],text=True,stderr=subprocess.STDOUT)
    buckets = collections.Counter()
    copies = collections.Counter()
    for chunk in raw.split(PROFILE_DIVIDER)[1:]:
        lines = chunk.strip().splitlines()
        if not lines:
            continue
        item = re.match(r'^([0-9.]+)(ns|us|µs|ms|s)\s+(\S.*)', lines[0].strip())
        if not item:
            raise RuntimeError(f'Cannot parse pprof trace: {lines[0]}')
        count, unit, leaf = item.groups()
        millis = float(count)*{'ns':1e-6,'us':1e-3,'µs':1e-3,'ms':1,'s':1000}[unit]
        stack = [leaf, *(line.strip() for line in lines[1:] if line.strip())]
        buckets[cpu_layer(stack)] += millis
        if leaf.startswith(('runtime.memmove','runtime.slicecopy')):
            first_owner = next((frame for frame in stack[1:] if not frame.startswith(('runtime.','internal/bytealg.'))), '?')
            copies[first_owner] += millis
    return {'total_sample_ms':sum(buckets.values()),'samples_ms':dict(buckets),'copy_leaf_callers_ms':dict(copies)}

def clean_record(run):
    mib = (run['bulk_round_trip_bytes']+run['probe_round_trip_bytes']) / (1<<20)
    cpu = sum(d['user_cpu_seconds']+d['system_cpu_seconds'] for d in run['peers'])
    return {
        'cpu_seconds_per_gib':cpu*1024/mib,
        'user_cpu_seconds':sum(d['user_cpu_seconds'] for d in run['peers']),
        'system_cpu_seconds':sum(d['system_cpu_seconds'] for d in run['peers']),
        'application_mbps_both_directions':mib*(1<<20)*8/1e6/run['seconds'],
        'bulk_p99_ms':run['bulk_p99_ms'],
        'existing_probe_p99_ms':run['existing_probe_p99_ms'],
        'fresh_probe_p99_ms':run['fresh_probe_p99_ms'],
        'existing_probes_during_bulk':run['existing_probes_during_bulk'],
        'fresh_probes_during_bulk':run['fresh_probes_during_bulk'],
        'peak_rss_total_kib':sum(d['peak_rss_kib'] for d in run['peers']),
        'heap_inuse_total_bytes':sum(d['heap_inuse_bytes'] for d in run['peers']),
        'allocs_per_mib':sum(d['allocs'] for d in run['peers'])/mib,
        'allocated_bytes_per_mib':sum(d['allocated_bytes'] for d in run['peers'])/mib,
    }

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('artifacts',type=Path)
    parser.add_argument('--go',default='go')
    opts=parser.parse_args()
    result={'clean':{},'trace':{},'cpu':{}}
    clean=collections.defaultdict(list)
    for artifact in sorted(opts.artifacts.glob('*/run.json')):
        run=json.loads(artifact.read_text())
        key=f"{run['traffic']}-{run['rev']}"
        if run['mode']=='clean': clean[key].append(clean_record(run))
        elif run['mode']=='trace': result['trace'][key]=trace_summary(run,artifact.parent)
        elif run['mode']=='profile':
            result['cpu'][key]={role:pprof_result(artifact.parent/f'{role}-cpu.pb',opts.go) for role in ('server','client')}
            for role in ('server','client'):
                for sample in ('alloc_space','alloc_objects'):
                    base=artifact.parent/f'{role}-alloc-start.pb'
                    end=artifact.parent/f'{role}-alloc-end.pb'
                    s=subprocess.check_output([opts.go,'tool','pprof','-top','-nodecount=25',f'-sample_index={sample}',f'-base={base}',str(end)],text=True,stderr=subprocess.STDOUT)
                    (artifact.parent/f'{role}-{sample}.txt').write_text(s,encoding='utf-8')
    for key, samples in clean.items():
        result['clean'][key]={'samples':samples,'median':{stat:statistics.median(s[stat] for s in samples) for stat in samples[0]}}
    print(json.dumps(result,indent=2))

if __name__=='__main__': main()
