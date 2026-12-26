import sys, collections, statistics as st
rows = collections.defaultdict(list); mk = collections.defaultdict(list); per = collections.defaultdict(list); loads=[]
for l in list(open(sys.argv[1]))[1:]:
    d, c, m, r, load, us, k = l.split("\t")
    rows[d, int(c), m].append(int(us) / 1000); per[d, int(c), m, r].append(int(us) / 1000); loads.append(float(load))
    if int(k): mk[d, int(c), m].append(int(k) / 1000)
p = lambda v, q: sorted(v)[min(len(v) - 1, int(len(v) * q))]
print(f"load {min(loads)}..{max(loads)}")
print("disk clients mode n | p50 (min-max of the round medians) p95 p99 mean | PUT p50 p99")
for (d, c, m), v in sorted(rows.items()):
    med = [st.median(x) for k, x in per.items() if k[:3] == (d, c, m)]
    k = mk.get((d, c, m))
    print(f"{d:6}{c:3} {m} {len(v):5} | {p(v,.5):7.1f} ({min(med):.1f}-{max(med):.1f}) {p(v,.95):7.1f} {p(v,.99):7.1f} {st.mean(v):7.1f} | " + (f"{p(k,.5):.2f} {p(k,.99):.2f}" if k else "-"))
print("difference to m0 of the same round: median over the rounds of (median of the mode - median of m0), quartiles")
for d, c in sorted({k[:2] for k in rows}):
    for m in ("m1", "m2", "m3"):
        df = sorted(st.median(per[d, c, m, r]) - st.median(per[d, c, "m0", r]) for r in {k[3] for k in per if k[:2] == (d, c)})
        print(f"{d:6}{c:3} {m} {st.median(df):+6.1f} ({p(df,.25):+.1f}..{p(df,.75):+.1f}) of m0 {p(rows[d, c, 'm0'],.5):.1f}")
