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

TRACE = re.compile(r'^([0-9]+\.[0-9]+)\s+(\w+)\((.+)\)\s+=\s+(-?[0-9]+)(?:\s+([A-Z][A-Z0-9_]+))?')
FD = re.compile(r'^(\d+)')
PORT = re.compile(r'sin6?_port=htons\((\d+)\)')
DURATION = re.compile(r'<([0-9.]+)>\s*$')
TLS = re.compile(r'"\\x17\\x03\\x03\\x([0-9a-f]{2})\\x([0-9a-f]{2})')
READS = {'read', 'readv', 'recvfrom', 'recvmsg'}

def pct(values, p):
    if not values:
        return None
    return sorted(values)[math.ceil(len(values) * p / 100) - 1]

def distribution(values):
    return {'p50': pct(values, 50), 'p90': pct(values, 90), 'p99': pct(values, 99)}

def sizes(values):
    bins = {str(i): 0 for i in (128, 512, 1024, 4096, 8192, 16384, 16406, 32768, 65536)}
    for value in values:
        for i in bins:
            if value <= int(i):
                bins[i] += 1
    hist = {}
    low = 1
    accumulated = 0
    for high, count in bins.items():
        hist[f'{low}-{high}'] = count - accumulated
        accumulated = count
        low = int(high) + 1
    hist[f'{low}+'] = len(values) - accumulated
    return {**distribution(values), 'cumulative_at_most': bins, 'histogram_positive': hist}

def trace_summary(run, directory):
    groups = collections.defaultdict(list)
    unmatched = collections.Counter()
    port_sites = {
        run['tunnel_port']: 'carrier',
        run['entry_port']: 'entry',
        run['backend_port']: 'backend',
    }
    if len(port_sites) != 3:
        raise RuntimeError(f'{directory}: measurement ports must be distinct')

    def classify(ports):
        sites = {port_sites[p] for p in ports if p in port_sites}
        if len(sites) > 1:
            raise RuntimeError(f'{directory}: ambiguous TCP endpoints {ports}')
        return next(iter(sites), None)

    for role in ('server', 'client'):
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
                site = by_inode.get(description.removeprefix('socket:[').removesuffix(']'))
                if site is not None: known[int(fd)] = (site, number)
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
                logs.append((order, 0 if op in lifecycle else 1, thread, sequence, stamp, op, int(match[1]), args, int(returned), errno, float(length[1]) if length else 0.0))
        for _, _, _, _, stamp, op, fd, args, returned, errno, seconds in sorted(logs):
            if op in ('accept','accept4'):
                if returned >= 0:
                    number += 1
                    unknown.discard(returned)
                    if fd in known: known[returned] = (known[fd][0], number)
                    else: unknown.add(returned)
                continue
            if op == 'connect':
                p = PORT.search(args)
                site = classify({int(p[1])}) if p else None
                if site:
                    number += 1
                    unknown.discard(fd)
                    known[fd] = (site,number)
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
            site, stream = known[fd]
            direction = 'read' if op in READS else 'write'
            if op == 'splice':
                raise RuntimeError('Unexpected splice on TCP endpoint: direction needs explicit attribution')
            vector_lengths = re.findall(r'iov_len=(\d+)', args)
            requested_match = re.search(r', (\d+)$', args) if op in ('read', 'write') else None
            requested = sum(map(int, vector_lengths)) if vector_lengths else int(requested_match[1]) if requested_match else None
            header = TLS.search(args) if site == 'carrier' and op == 'write' else None
            record = bool(header and int(''.join(header.groups()), 16) + 5 == returned == requested)
            groups[(role, site, direction)].append((stamp, stream, op, returned, errno, requested, record, seconds))
    if unmatched:
        raise RuntimeError(f'{directory}: could not attribute socket events: {unmatched}')
    mb = (run['bulk_round_trip_bytes'] + run['probe_round_trip_bytes']) / 1e6
    rows = []
    for (role, site, direction), events in sorted(groups.items()):
        layer = 'carrier' if site == 'carrier' else 'relay'
        successful = [e[3] for e in events if e[3] > 0]
        requested = [e[5] for e in events if e[5] is not None]
        record_writes = [e for e in events if e[-2]]
        tail = near_full_tail = paired_small = small_after_small = size_eligible = 0
        if layer == 'carrier' and direction == 'write':
            sockets = itertools.groupby(sorted((e for e in events if e[3] > 0),key=lambda e:(e[1],e[0])), key=lambda e:e[1])
            for _, stream in sockets:
                packets=list(stream)
                for a,b in itertools.pairwise(packets):
                    if a[-2] and b[-2] and 0 < b[3] <= 512:
                        if a[3] == 16406: tail += 1
                        if 16384 <= a[3] <= 16406: near_full_tail += 1
                        if a[3] <= 512: small_after_small += 1
                        if b[0]-a[0] <= .0005: paired_small += 1
                pair_end = -1
                for index,(a,b) in enumerate(itertools.pairwise(packets)):
                    if index <= pair_end or not a[-2] or not b[-2]: continue
                    if min(a[3],b[3])<=512 and a[3]+b[3]-44<=16384:
                        size_eligible += 1
                        pair_end = index+1
        rows.append({
            'role':role,'layer':layer,'endpoint':site,'direction':direction,'attempts':len(events),
            'positive':len(successful),'eof':sum(e[3] == 0 for e in events),
            'errors':dict(collections.Counter(e[4] or 'UNKNOWN' for e in events if e[3]<0)),
            'operations':dict(collections.Counter(e[2] for e in events)),
            'decimal_mb':mb,'calls_per_mb':len(events)/mb,'positive_calls_per_mb':len(successful)/mb,
            'bytes_returned':sum(successful),'bytes_requested':sum(requested),
            'positive_calls_per_gib':len(successful) / (mb*1e6/(1<<30)),
            'eagain_per_gib':sum(e[4] in ('EAGAIN','EWOULDBLOCK') for e in events) / (mb*1e6/(1<<30)),
            'partial_positive':sum(0 < e[3] < e[5] for e in events if e[5] is not None),
            'strace_wall_seconds':sum(e[-1] for e in events),
            'strace_wall_seconds_positive':sum(e[-1] for e in events if e[3]>0),
            'complete_outer_record_bytes':sum(e[3] for e in record_writes),
            'requested':sizes(requested),'returned':sizes(successful),
            'complete_tls_outer_application_records':len(record_writes),
            'complete_record_sizes':sizes([e[3] for e in record_writes]),
            'small_after_full_tls_record':tail,'small_after_near_full_tls_record':near_full_tail,
            'eligible_nonoverlapping_record_pairs_by_size':size_eligible,'small_after_small_tls_record':small_after_small,
            'small_adjacent_tls_within_500us_strace':paired_small,
        })
    expected = (run['bulk_round_trip_bytes']+run['probe_round_trip_bytes'])//2
    for site in ('entry', 'backend'):
        for direction in ('read', 'write'):
            total = sum(row['bytes_returned'] for row in rows if row['endpoint'] == site and row['direction'] == direction)
            if total != expected:
                raise RuntimeError(f'{directory}: {site} relay {direction} counted {total} bytes; expected {expected}')
    carrier = {(r['role'], r['direction']): r['bytes_returned'] for r in rows if r['layer'] == 'carrier'}
    for direction, opposite in (('read', 'write'), ('write', 'read')):
        first = carrier.get(('server', direction), 0)
        second = carrier.get(('client', opposite), 0)
        if not first or not second or abs(first - second) > 0.002 * expected:
            raise RuntimeError(f'{directory}: carrier data did not reconcile across peers')
    return rows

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
    opts=parser.parse_args()
    result={'clean':{},'trace':{}}
    clean=collections.defaultdict(list)
    for artifact in sorted(opts.artifacts.glob('*/run.json')):
        run=json.loads(artifact.read_text())
        key=f"{run['traffic']}-{run['rev']}"
        if run['mode']=='clean': clean[key].append(clean_record(run))
        elif run['mode']=='trace': result['trace'][key]=trace_summary(run,artifact.parent)
    for key, samples in clean.items():
        result['clean'][key]={'samples':samples,'median':{stat:statistics.median(s[stat] for s in samples) for stat in samples[0]}}
    print(json.dumps(result,indent=2))

if __name__=='__main__': main()
