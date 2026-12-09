#!/usr/bin/env python3
# For runs with opensearch-indices.csv: stalls (stalls.py) and, per index,
# the longest single refresh (with the segment count before and after it and
# the merges running before it) and the longest gap with no refresh.
#   python3 refreshes.py RUNDIR...            (summary per run)
#   python3 refreshes.py -seconds RUNDIR A B  (spans index, second by second, A..B s)
import csv,sys,os,gzip,datetime
sys.path.insert(0,os.path.dirname(os.path.abspath(__file__)))
import stalls as S
opn=lambda p: open(p) if os.path.exists(p) else gzip.open(p+".gz","rt")
def load(d):
    name=os.path.basename(d.rstrip("/")); day=datetime.datetime.strptime(name[:8],"%Y%m%d").date()
    pr=list(csv.DictReader(opn(d+"/probes.csv"))); t0=min(int(r["emit_unix_ms"]) for r in pr)/1000
    def rel(h):
        H,M,Sx=h.split(":"); return datetime.datetime(day.year,day.month,day.day,int(H),int(M),tzinfo=datetime.timezone.utc).timestamp()+float(Sx)-t0
    return name,pr,t0,rel,list(csv.DictReader(opn(d+"/opensearch-indices.csv")))
if sys.argv[1]=="-seconds":
    d,a,b=sys.argv[2],float(sys.argv[3]),float(sys.argv[4]); name,pr,t0,rel,rows=load(d)
    rr=[r for r in rows if r["index"].startswith("spans") and a<=rel(r["time"])<=b]
    print(f"{name}, spans index\n    t  docs/s  refreshes  refresh_ms  segments  merges_running  flushes  translog_uncommitted_MiB")
    for p,r in zip(rr,rr[1:]):
        dt=rel(r["time"])-rel(p["time"])
        print(f"{rel(r['time']):5.1f} {(int(r['index_total'])-int(p['index_total']))/dt:7.0f} {int(r['refresh_total'])-int(p['refresh_total']):10d} {int(r['refresh_time_ms'])-int(p['refresh_time_ms']):11d} {r['segments']:>9s} {r['merges_current']:>15s} {r['flush_total']:>8s} {int(r['translog_uncommitted_bytes'])/2**20:25.0f}")
    lat={}
    for r in pr:
        if r["signal"]=="traces":
            s=int(int(r["emit_unix_ms"])/1000-t0)
            if a<=s<=b: lat[s]=max(lat.get(s,0),float(r["latency_ms"]))
    print("worst spans probe by emit second:", " ".join(f"{s}s:{v/1000:.1f}s" for s,v in sorted(lat.items())))
    sys.exit()
for d in sys.argv[1:]:
    name,pr,t0,rel,rows=load(d)
    st=S.stalls(d)
    print(name, "| stalls:", " ".join(f"{g}@{s}s+{n}s" for s,g,n,m in st) or "none")
    for pre in ("logs","spans"):
        rr=[r for r in rows if r["index"].startswith(pre) and 0<=rel(r["time"])<=125]
        best=None; gap=g=0
        for a,b in zip(rr,rr[1:]):
            dr=int(b["refresh_total"])-int(a["refresh_total"]); dt=int(b["refresh_time_ms"])-int(a["refresh_time_ms"])
            g=g+1 if dr==0 else 0; gap=max(gap,g)
            if dr and (best is None or dt>best[0]): best=(dt,rel(b["time"]),a["segments"],b["segments"],a["merges_current"])
        print(f"    {pre}: longest refresh {best[0]} ms at {best[1]:.1f} s (segments {best[2]} -> {best[3]}, merges running before: {best[4]}); longest gap with no refresh {gap} s")
