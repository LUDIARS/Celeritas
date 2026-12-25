import os, re, subprocess, sys, threading, time, collections, multiprocessing
exe, parallel, burners, seconds = sys.argv[1], int(sys.argv[2]), int(sys.argv[3]), int(sys.argv[4])
wanted = sys.argv[5:]
def burn(until):
    while time.time() < until: pass
def main():
    until = time.time() + seconds
    for _ in range(burners): multiprocessing.Process(target=burn, args=(until + 30,), daemon=True).start()
    lock, runs, bad, slow = threading.Lock(), [0], [], collections.defaultdict(int)
    def loop(n):
        k = 0
        while time.time() < until:
            k += 1; env = dict(os.environ, CELERITAS_TEST_RUN=f"r{os.getpid()}-{n}-{k}")
            began = time.strftime('%H:%M:%S')
            try: p = subprocess.run([exe, *wanted], env=env, capture_output=True, timeout=240); text = p.stdout.decode('utf-8', 'replace'); rc = p.returncode
            except subprocess.TimeoutExpired as e: text = (e.stdout or b'').decode('utf-8', 'replace') + '\nHUNG'; rc = 'hung'
            with lock:
                runs[0] += 1
                for name, ms in re.findall(r'^(?:ok|NG) - (.*) \((\d+) ms\)', text, re.M): slow[name] = max(slow[name], int(ms))
                if rc != 0: bad.append((began, time.strftime('%H:%M:%S'), rc, text))
    ts = [threading.Thread(target=loop, args=(n,)) for n in range(parallel)]
    [t.start() for t in ts]; [t.join() for t in ts]
    print(f"runs {runs[0]} bad {len(bad)} parallel {parallel} burners {burners} cpus {os.cpu_count()}")
    count = collections.Counter(re.sub(r' \(\d+ ms\)', '', m) for b in bad for m in re.findall(r'^NG - .*', b[3], re.M)); print(count.most_common(40))
    for began, ended, rc, text in bad[:25]:
        lines = text.splitlines(); print('==', began, ended, 'rc', rc, 'last:', lines[-1:] )
        for i, line in enumerate(lines):
            if line.startswith('NG'): print('\n'.join(lines[max(0, i - 3):i + 5]))
    print('slowest', sorted(slow.items(), key=lambda x: -x[1])[:15])
if __name__ == '__main__': sys.stdout.reconfigure(encoding='utf-8'); main()
