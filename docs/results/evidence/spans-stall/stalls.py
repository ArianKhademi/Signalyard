#!/usr/bin/env python3
# Stall definition (fixed 2026-12-09 22:45 UTC, before the restart arms): at
# least 2 consecutive seconds of the load (by probe emit time) in which at
# least 80% of one signal's probes took more than 2 s. Prints per run each
# stall as signal@start_s+duration_s and the worst probe in it.
import csv,sys,os,gzip
def stalls(d):
    p=d+"/probes.csv"; f=open(p) if os.path.exists(p) else gzip.open(p+".gz","rt")
    rows=list(csv.DictReader(f)); t0=min(int(r["emit_unix_ms"]) for r in rows)
    b={}
    for r in rows:
        if r["signal"]=="metrics": continue
        k=(r["signal"],(int(r["emit_unix_ms"])-t0)//1000); a=b.setdefault(k,[0,0,0.0])
        a[1]+=1; lat=float(r["latency_ms"]); a[0]+=lat>2000; a[2]=max(a[2],lat)
    out=[]
    for sig in ("logs","traces"):
        secs=sorted(s for (g,s),a in b.items() if g==sig and a[1] and a[0]>=0.8*a[1])
        run=[]
        for s in secs+[None]:
            if run and (s is None or s!=run[-1]+1):
                if len(run)>=2: out.append((run[0],sig,len(run),max(b[(sig,x)][2] for x in run)))
                run=[]
            if s is not None: run.append(s)
    return sorted(out)
if __name__=="__main__":
    for d in sys.argv[1:]:
        st=stalls(d)
        print(f"{os.path.basename(d)}: "+(" ".join(f"{g}@{s}s+{n}s(max {m/1000:.1f}s)" for s,g,n,m in st) if st else "no stall"))
