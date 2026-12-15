import csv
import hashlib
import os
import re
import subprocess
from pathlib import Path
from statistics import median

os.chdir(Path(__file__).resolve().parent)
work = Path('benchmark_results')
work.mkdir(exist_ok=True)
repeats = 3
notes = Path('unravel_notes.txt')
logs = [Path(f'logs/log{i}.txt') for i in range(1, 9)]
for p in [notes, *logs, Path('ex1.cpp'), Path('ex2.cpp')]:
    if not p.is_file():
        raise SystemExit(f'Missing file: {p}')
for p in logs:
    if p.stat().st_size < 16 * 1024**2:
        raise SystemExit(f'Log too small: {p}')

for name in ['ex1', 'ex2']:
    cmd = ['g++', f'{name}.cpp', '-std=c++20', '-O2', '-pthread', '-o', str(work / f'{name}.exe')]
    if name == 'ex2' and os.name == 'nt':
        cmd += ['-lws2_32', '-lmswsock']
    print('Compiling', name, flush=True)
    subprocess.run(cmd, check=True)

def digest(path):
    h = hashlib.sha256()
    with path.open('rb') as f:
        for chunk in iter(lambda: f.read(1024**2), b''):
            h.update(chunk)
    return h.hexdigest()

def run(name, args, output):
    output.unlink(missing_ok=True)
    p = subprocess.run([str((work / f'{name}.exe').resolve())], input='\n'.join(map(str, args))+'\n', text=True, capture_output=True, timeout=600, errors='replace')
    if p.returncode:
        raise RuntimeError(f'{name}: exit {p.returncode}\n{p.stdout}\n{p.stderr}')
    def metric(key):
        return float(re.search(rf'{key}:\s*([\d.eE+-]+)', p.stdout)[1])
    elapsed = metric('Elapsed')
    measured = metric('Generation') if name == 'ex1' else elapsed
    return measured, elapsed, digest(output), p.stdout

cases = []
wav = work / 'result.wav'
txt = work / 'result.txt'
for mode, count in [(1,1), *[(m,c) for m in (2,3) for c in (2,4,8)]]:
    args = [notes,wav,44100,mode] + ([count] if mode != 1 else []) + [0,1]
    cases.append(('ex1', {1:'single',2:'unsafe',3:'mutex'}[mode], count, 0, args, wav))
for block in (4096,65536,262144):
    for mode,count in [(1,1),(2,2),(2,4),(2,8)]:
        args = [8,*logs,txt,block,mode] + ([count] if mode == 2 else [])
        cases.append(('ex2','sync' if mode == 1 else 'async',count,block,args,txt))

refs = {}
baselines = {}
summary = []
fields = ['task','mode','workers','block_bytes','run','seconds','elapsed_seconds','matches_reference','sha256']
with (work/'measurements.csv').open('w',newline='',encoding='utf-8-sig') as f:
    writer = csv.DictWriter(f,fieldnames=fields,delimiter=';')
    writer.writeheader()
    for j,(name,mode,count,block,args,output) in enumerate(cases,1):
        times, totals, matches = [], [], []
        for i in range(1,repeats+1):
            seconds, elapsed, sha, stdout = run(name,args,output)
            refs.setdefault(name,sha)
            match = sha == refs[name]
            times.append(seconds)
            totals.append(elapsed)
            matches.append(match)
            writer.writerow(dict(zip(fields,[name,mode,count,block,i,seconds,elapsed,match,sha])))
            f.flush()
            (work/f'{name}_{mode}_{count}_{block}_{i}.log').write_text(stdout,encoding='utf-8')
            completion = Path('read_completion.log')
            if name == 'ex2' and completion.exists():
                completion.replace(work/f'completion_{mode}_{count}_{block}_{i}.log')
            print(f'[{(j-1)*repeats+i}/{len(cases)*repeats}] {name} {mode} {count} block={block}: {seconds:.6f}s match={match}',flush=True)
        t = median(times)
        key = (name,block)
        baselines.setdefault(key,t)
        summary.append(dict(task=name,mode=mode,workers=count,block_bytes=block,median_seconds=t,min_seconds=min(times),max_seconds=max(times),median_elapsed=median(totals),speedup=baselines[key]/t if t else 0,matches=sum(matches),runs=repeats))
        output.unlink(missing_ok=True)
with (work/'summary.csv').open('w',newline='',encoding='utf-8-sig') as f:
    writer = csv.DictWriter(f,fieldnames=list(summary[0]),delimiter=';')
    writer.writeheader()
    writer.writerows(summary)
try:
    import matplotlib.pyplot as plt
    for name in ('ex1','ex2'):
        rows = [r for r in summary if r['task']==name]
        labels = [f"{r['mode']} {r['workers']}" + (f" / {r['block_bytes']//1024} KiB" if name=='ex2' else '') for r in rows]
        plt.figure(figsize=(12,6))
        plt.bar(labels,[r['median_seconds'] for r in rows])
        plt.ylabel('Median seconds (3 runs)')
        plt.title('Sound generation' if name=='ex1' else 'Log merging')
        plt.xticks(rotation=40,ha='right')
        plt.tight_layout()
        plt.savefig(work/f'{name}.png',dpi=160)
        plt.close()
except ImportError:
    print('Install matplotlib to enable charts: python -m pip install matplotlib')
print('Done:',work.resolve())
