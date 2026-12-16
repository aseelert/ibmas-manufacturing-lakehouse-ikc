#!/usr/bin/env python3
# -----------------------------------------------------------------------------
#  profile_seeds.py - profile the four raw seed CSVs behind the medallion demo
#
#  Location  : scripts/analysis/profile_seeds.py
#  Repository: https://github.com/aseelert/ibmas-manufacturing-lakehouse-ikc
#  Project   : Manufacturing Lakehouse - dbt + IKC demo
# -----------------------------------------------------------------------------
"""Compute the source-data profile rendered at docs/consume/source-data-profile.md.

WHAT & WHY
  The four raw extracts (SAP order headers, SAP operations, Babtec complaints and
  OPC-UA component states) are the input to every medallion model. Before charts
  are built on them it must be known which of them actually join, which columns
  carry signal, and which carry defects that would silently produce wrong numbers.

  This script answers all three and writes one JSON document, which is the data
  source embedded in docs/assets/dashboards/source-data-profile.html.

  Re-run it after changing any seed file:

      .venv/bin/python scripts/analysis/profile_seeds.py

OUTPUT
  scripts/analysis/seed_profile.json - join coverage, per-dimension rollups,
  trends, correlations, machine-state aggregates and the data-quality register.
"""
import json
import os

import numpy as np
import pandas as pd

REPO = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
B = os.path.join(REPO, "01-dbt", "seeds") + os.sep
OUT = os.path.join(REPO, "scripts", "analysis", "seed_profile.json")

def main() -> int:
    """Profile the four raw seeds and refresh the dashboard payload.

    All of this used to run at import time, which meant merely importing the
    module read four CSVs off disk and rewrote two files in the working tree.
    Anything that introspected it — a doc build, a test collector, an editor
    resolving a symbol — silently regenerated committed artefacts. The body is
    unchanged; it is only reachable through a call now.
    """
    po=pd.read_csv(B+"raw_sap_production_orders.csv")
    op=pd.read_csv(B+"raw_sap_operations.csv")
    cp=pd.read_csv(B+"raw_babtec_complaints.csv")
    cs=pd.read_csv(B+"raw_component_state.csv")
    D={}
    def dt(s): return pd.to_datetime(s,errors="coerce")
    # ---------- ORDERS ----------
    po["Werk"]=po.Werk.astype(str)
    for c in ["ErfassungsDatum","geplanterStartTermin","geplanterEndTermin","Lieferdatum","technischesAbschlussdatum","Auftragsfreigabe","ersteRueckMeldung","letzteRueckMeldung"]: po[c]=dt(po[c])
    po["yield_pct"]=np.where(po.AuftragsMenge>0, po.WarenEingangsMenge/po.AuftragsMenge*100, np.nan)
    po["scrap_total"]=po.eingeplanterAusschuss.fillna(0)+po.ungeplanterAusschuss.fillna(0)
    po["scrap_rate"]=np.where(po.AuftragsMenge>0, po.scrap_total/po.AuftragsMenge*100, np.nan)
    po["lead_days"]=(po.geplanterEndTermin-po.geplanterStartTermin).dt.days
    po["is_closed"]=po.technischesAbschlussdatum.notna()
    # ---------- OPERATIONS ----------
    for c in ["SpaetesterTerminierterDurchfuehrStart","SpaetesteTerminierteDurchfuehrEnde","IstStartVorgang","IstEndeVorgang"]: op[c]=dt(op[c])
    op["delay_days"]=(op.IstEndeVorgang-op.SpaetesteTerminierteDurchfuehrEnde).dt.days
    op["is_late"]=op.delay_days>0
    op["scrap"]=op.AusschussGesamtRueckgemeldet.fillna(0)
    op["good"]=op.GutmengeGesamtRueckgemeldet.fillna(0)
    op["confirmed"]=op.IstEndeVorgang.notna()
    # ---------- COMPLAINTS ----------
    cp["REK_ANGELEGT_AM"]=dt(cp.REK_ANGELEGT_AM); cp["REK_BEENDET_AM"]=dt(cp.REK_BEENDET_AM)
    cp["res_days"]=(cp.REK_BEENDET_AM-cp.REK_ANGELEGT_AM).dt.days
    cp["is_open"]=cp.REK_STATUS.str.strip().eq("In Bearbeitung")
    cp["FH_BEZ"]=cp.FH_BEZ.fillna("(unspecified)").str.strip()
    # ---------- COMPONENT STATE ----------
    cs["s"]=dt(cs.component_state_start); cs["e"]=dt(cs.component_state_end)
    cs["dur_min"]=(cs.e-cs.s).dt.total_seconds()/60
    cs["st"]=cs.operating_state_short.str.strip()
    PROD={"RUNNING","AUTOMATIC","AUTO","PRODUCING","HALBAUTOMATIC","NORMAL"}
    DOWN={"STOPPED","ABORTED","STOPPEDMACH","AUS","INTERRUPTED","STOERUNG","STANDSTILL","ENDED","FINISHED"}
    cs["cat"]=np.where(cs.st.isin(PROD),"Productive",np.where(cs.st.isin(DOWN),"Downtime","Other"))

    # ===== OVERVIEW =====
    D["overview"]={"orders":len(po),"operations":len(op),"complaints":len(cp),"states":len(cs),
      "plants":int(po.Werk.nunique()),"workcenters":int(op.Arbeitsplatz.nunique()),
      "orders_with_complaints":int(cp.FAUF.nunique()),
      "complaint_rate_pct":round(cp.FAUF.nunique()/len(po)*100,1),
      "ops_per_order":round(len(op)/len(po),1),
      "open_complaints":int(cp.is_open.sum()),"closed_complaints":int((~cp.is_open).sum()),
      "median_res_days":float(cp.res_days.median()),
      "avg_yield":round(float(po.yield_pct.median()),1),
      "ops_confirmed_pct":round(op.confirmed.mean()*100,1),
      "late_ops_pct":round(float(op.is_late.mean(skipna=True)*100),1)}

    # ===== PLANT ROLLUP (the master join) =====
    opc=op.groupby("AuftragsNummer").agg(n_ops=("autoIncID","count"),scrap_ops=("scrap","sum"),good_ops=("good","sum"),
         late=("is_late","sum"),conf=("confirmed","sum")).reset_index()
    cpc=cp.groupby("FAUF").agg(n_complaints=("autoIncID","count"),open_c=("is_open","sum")).reset_index().rename(columns={"FAUF":"AuftragsNummer"})
    m=po.merge(opc,on="AuftragsNummer",how="left").merge(cpc,on="AuftragsNummer",how="left")
    m["n_complaints"]=m.n_complaints.fillna(0); m["has_complaint"]=m.n_complaints>0
    D["master"]={"rows":len(m),"cols":len(m.columns)}
    D["plant"]=[{"plant":k,"orders":int(len(g)),"operations":int(g.n_ops.sum()),
       "complaints":int(g.n_complaints.sum()),
       "complaint_rate":round(g.has_complaint.mean()*100,1),
       "median_yield":round(float(g.yield_pct.median()),1),
       "median_scrap_rate":round(float(g.scrap_rate.median()),1),
       "late_op_pct":round(float(g.late.sum()/max(g.n_ops.sum(),1)*100),1),
       "median_lead":float(g.lead_days.median())} for k,g in m.groupby("Werk")]
    D["order_type"]=[{"type":k,"orders":int(len(g)),"complaint_rate":round(g.has_complaint.mean()*100,1),
       "median_yield":round(float(g.yield_pct.median()),1),"median_ops":float(g.n_ops.median()),
       "complaints":int(g.n_complaints.sum()),"median_lead":float(g.lead_days.median()),
       "closed_pct":round(g.is_closed.mean()*100,1)} for k,g in m.groupby("AuftragsArt")]
    # ===== PARETO failure modes =====
    fm=cp.FH_BEZ.value_counts()
    D["failure_pareto"]=[{"mode":k,"n":int(v),"pct":round(v/len(cp)*100,1)} for k,v in fm.head(12).items()]
    D["failure_tail"]={"modes_total":int(cp.FH_BEZ.nunique()),"top3_share":round(fm.head(3).sum()/len(cp)*100,1),
      "top10_share":round(fm.head(10).sum()/len(cp)*100,1)}
    # ===== location x category =====
    D["location"]=[{"loc":k,"n":int(len(g)),"open_pct":round(g.is_open.mean()*100,1),
       "median_res":float(g.res_days.median()) if g.res_days.notna().any() else None,
       "top_mode":g.FH_BEZ.value_counts().index[0]} for k,g in cp.groupby("REKLAMATION_BENUTZER_STANDORT")]
    # heatmap loc x top6 modes
    top6=list(fm.head(6).index)
    D["heatmap"]={"modes":top6,"locs":sorted(cp.REKLAMATION_BENUTZER_STANDORT.dropna().unique()),
      "cells":[[int(((cp.REKLAMATION_BENUTZER_STANDORT==l)&(cp.FH_BEZ==mo)).sum()) for mo in top6] for l in sorted(cp.REKLAMATION_BENUTZER_STANDORT.dropna().unique())]}
    # ===== TRENDS =====
    cw=cp.set_index("REK_ANGELEGT_AM").resample("W").size()
    cwc=cp[~cp.is_open].set_index("REK_ANGELEGT_AM").resample("W").size()
    D["complaint_trend"]=[{"week":str(d.date()),"opened":int(v),"closed":int(cwc.get(d,0))} for d,v in cw.items()]
    om=po.set_index("ErfassungsDatum").resample("ME").size()
    D["order_trend"]=[{"month":str(d.date())[:7],"orders":int(v)} for d,v in om.items() if v>0]
    # ops actual completions by week
    ow=op.dropna(subset=["IstEndeVorgang"]).set_index("IstEndeVorgang").resample("W").agg(n=("autoIncID","count"),late=("is_late","sum"))
    D["ops_trend"]=[{"week":str(d.date()),"completed":int(r.n),"late":int(r.late),"late_pct":round(r.late/r.n*100,1)} for d,r in ow.iterrows()]
    # ===== RESOLUTION =====
    rd=cp.res_days.dropna()
    D["resolution"]={"n":int(len(rd)),"min":float(rd.min()),"p25":float(rd.quantile(.25)),"median":float(rd.median()),
      "p75":float(rd.quantile(.75)),"p90":float(rd.quantile(.9)),"max":float(rd.max()),
      "hist":[{"bin":b,"n":int(n)} for b,n in zip(["0-3","4-7","8-14","15-30",">30"],
         [((rd>=0)&(rd<=3)).sum(),((rd>3)&(rd<=7)).sum(),((rd>7)&(rd<=14)).sum(),((rd>14)&(rd<=30)).sum(),(rd>30).sum()])]}
    # ===== MACHINE STATES =====
    D["state_cat"]=[{"cat":k,"intervals":int(len(g)),"minutes":round(float(g.dur_min.sum()),1),
       "share_min":round(float(g.dur_min.sum()/cs.dur_min.sum()*100),1)} for k,g in cs.groupby("cat")]
    D["state_top"]=[{"state":k,"n":int(len(g)),"median_min":round(float(g.dur_min.median()),2),
       "total_min":round(float(g.dur_min.sum()),1),"cat":g.cat.iloc[0]} for k,g in cs.groupby("st") if len(g)>=8]
    D["state_top"]=sorted(D["state_top"],key=lambda x:-x["n"])
    D["state_dur"]={"median":round(float(cs.dur_min.median()),2),"p90":round(float(cs.dur_min.quantile(.9)),2),
      "max":round(float(cs.dur_min.max()),1),"total_h":round(float(cs.dur_min.sum()/60),1),
      "components":int(cs.component_type_name.nunique()),"records":len(cs)}
    # ===== WORKCENTER =====
    wc=op.groupby("Arbeitsplatz").agg(n=("autoIncID","count"),scrap=("scrap","sum"),good=("good","sum"),
       late=("is_late","sum"),conf=("confirmed","sum"),orders=("AuftragsNummer","nunique")).reset_index()
    wc=wc[wc.n>=40].copy(); wc["scrap_per_op"]=wc.scrap/wc.n
    D["workcenter"]=[{"wc":str(r.Arbeitsplatz),"ops":int(r.n),"orders":int(r.orders),"scrap":float(r.scrap),
       "scrap_per_op":round(float(r.scrap_per_op),2),"late_pct":round(float(r.late/max(r.conf,1)*100),1)}
       for r in wc.sort_values("n",ascending=False).head(20).itertuples()]
    # ===== CORRELATION / SIGNAL TEST =====
    def corr(a,b):
        d=pd.DataFrame({"a":a,"b":b}).dropna()
        return round(float(d.a.corr(d.b)),3) if len(d)>30 else None
    D["corr"]=[
     {"pair":"scrap_rate → complaint count","r":corr(m.scrap_rate,m.n_complaints)},
     {"pair":"order qty → complaint count","r":corr(m.AuftragsMenge,m.n_complaints)},
     {"pair":"# operations → complaint count","r":corr(m.n_ops,m.n_complaints)},
     {"pair":"lead days → complaint count","r":corr(m.lead_days,m.n_complaints)},
     {"pair":"late ops → complaint count","r":corr(m.late,m.n_complaints)},
     {"pair":"order qty → yield %","r":corr(m.AuftragsMenge,m.yield_pct)},
     {"pair":"# operations → order qty","r":corr(m.n_ops,m.AuftragsMenge)},
     {"pair":"planned scrap → unplanned scrap","r":corr(m.eingeplanterAusschuss,m.ungeplanterAusschuss)},
    ]
    # complaint vs no-complaint order profile
    a=m[m.has_complaint]; b=m[~m.has_complaint]
    D["cohort"]=[{"metric":k,"with":round(float(a[c].median()),1),"without":round(float(b[c].median()),1)}
      for k,c in [("Order quantity","AuftragsMenge"),("Yield %","yield_pct"),("Scrap rate %","scrap_rate"),
                  ("Operations per order","n_ops"),("Lead time (days)","lead_days")]]
    # ===== DATA QUALITY =====
    dq=[]
    for name,d in [("production_orders",po),("operations",op),("complaints",cp),("component_state",cs)]:
        for c in d.columns:
            if c in ("s","e","dur_min","st","cat","res_days","is_open","delay_days","is_late","scrap","good","confirmed","yield_pct","scrap_total","scrap_rate","lead_days","is_closed"): continue
            nu=int(d[c].nunique(dropna=True)); nn=round(float(d[c].isna().mean()*100),1)
            if nn>25 or nu<=1: dq.append({"table":name,"col":c,"null_pct":nn,"distinct":nu,
               "issue":"constant/no signal" if nu<=1 else "high nullability"})
    D["dq"]=dq
    D["dq_summary"]={"total_cols":sum(len(d.columns) for d in [po,op,cp,cs])-30,"flagged":len(dq)}
    # scrap concentration
    D["scrap_dist"]={"orders_with_unplanned":int((po.ungeplanterAusschuss>0).sum()),
      "pct":round(float((po.ungeplanterAusschuss>0).mean()*100),1),
      "orders_with_planned":int((po.eingeplanterAusschuss>0).sum()),
      "planned_pct":round(float((po.eingeplanterAusschuss>0).mean()*100),1),
      "total_planned":int(po.eingeplanterAusschuss.sum()),"total_unplanned":int(po.ungeplanterAusschuss.sum())}
    # top articles
    D["articles"]=[{"art":str(k),"n":int(len(g)),"desc":str(g.ART_BEZ1.iloc[0]).strip()[:30],
       "open_pct":round(g.is_open.mean()*100,1)} for k,g in cp.groupby("ART_NR")]
    D["articles"]=sorted(D["articles"],key=lambda x:-x["n"])[:15]
    # departments
    D["depts"]=[{"dept":k,"n":int(len(g)),"open_pct":round(g.is_open.mean()*100,1),
       "median_res":float(g.res_days.median()) if g.res_days.notna().any() else None}
       for k,g in cp.groupby("ABTEILUNG_ERSTELLER_CoC") if len(g)>=25]
    D["depts"]=sorted(D["depts"],key=lambda x:-x["n"])

    # ===== INTEGRITY REGISTER =====
    D["integrity"] = {
        "yield_gt100_pct": round(float(np.nanmean(po.yield_pct > 100) * 100), 1),
        "yield_zero_pct": round(float(np.nanmean(po.yield_pct == 0) * 100), 1),
        "orders_qty_zero": int((po.AuftragsMenge <= 0).sum()),
        "neg_resolution_n": int((cp.res_days < 0).sum()),
        "neg_resolution_pct": round(float((cp.res_days < 0).sum() / cp.res_days.notna().sum() * 100), 1),
        "start_before_reg_pct": round(float((po.geplanterStartTermin < po.ErfassungsDatum).mean() * 100), 1),
        "complaint_vorgang_reuse": int(cp.REK_VORGANG_NR.nunique()),
        "complaint_rows": len(cp),
        "autoinc_dup_orders": int(po.autoIncID.duplicated().sum()),
        "lead_gt365_pct": round(float((po.lead_days > 365).mean() * 100), 1),
        "lead_p50": float(po.lead_days.median()),
        "lead_p95": float(po.lead_days.quantile(0.95)),
    }

    with open(OUT, "w") as fh:
        json.dump(D, fh, indent=1, default=str)
    print(f"wrote {OUT}")

    # The published profile page embeds this JSON inline so it can be served as a
    # single static asset by MkDocs. Refresh that copy too, so re-running this
    # script is all it takes to update the page.
    DASHBOARD = os.path.join(
        REPO, "docs", "assets", "dashboards", "source-data-profile.html"
    )
    if os.path.exists(DASHBOARD):
        payload = json.dumps(D, default=str)
        with open(DASHBOARD) as fh:
            lines = fh.readlines()
        for i, line in enumerate(lines):
            if line.startswith("const D = "):
                lines[i] = f"const D = {payload};\n"
                break
        else:
            raise SystemExit(
                f"could not find the 'const D = ' data line in {DASHBOARD} — "
                "the page structure changed, update this script"
            )
        with open(DASHBOARD, "w") as fh:
            fh.writelines(lines)
        print(f"refreshed {DASHBOARD}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
