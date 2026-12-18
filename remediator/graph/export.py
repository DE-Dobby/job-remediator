"""Export the graph as Mermaid text or as one self-contained HTML page.

    collect(conn, ...)     the nodes and edges to draw, from the views graph_node and graph_edge
    to_mermaid(graph)      a Mermaid `flowchart LR`
    to_html(graph, ...)    one HTML file: inline CSS and script, no network, no library

Two levels of detail. `summary` (the default) draws what a person asks about: jobs,
datasets, infrastructure, failures, decisions and incidents, with a failure tied to the job
and to the resource it ran on directly. `full` draws every node of the ontology
(runs, attempts, signals, candidates, judgments, outcomes).

The page shows names (jobs, tables, hosts): it is for the person who owns the ledger. It
holds no credential, no log text and no model key; what a model was sent is a different,
smaller thing (context.facts).
"""
from __future__ import annotations

import html
import json
import re

SUMMARY_TYPES = ("Job", "Dataset", "Infra", "Failure", "Decision", "Incident")
COLUMNS = ("Infra", "Dataset", "Job", "Failure", "Decision", "Incident",
           "Run", "Attempt", "Signal", "Cause", "Candidate", "Judgment", "Outcome",
           "Exception", "Fix", "Evidence")
COLORS = {"Job": "#2f6f9f", "Dataset": "#3b8a5a", "Infra": "#8a5a9f", "Failure": "#b5483a",
          "Decision": "#b8862b", "Incident": "#c0392b", "Run": "#6c7a89", "Attempt": "#6c7a89",
          "Signal": "#95a5a6", "Cause": "#7f8c8d", "Candidate": "#b8862b", "Judgment": "#d4a017",
          "Outcome": "#4a6fa5", "Exception": "#a0522d", "Fix": "#2e8b57", "Evidence": "#708090"}


def collect(conn, detail: str = "summary", failure: int | None = None, depth: int = 2,
            limit: int = 400) -> dict:
    """Read the graph to draw.

    Args:
        detail: 'summary' or 'full'.
        failure: draw only what is within `depth` edges of this failure.
        limit: stop at this many nodes (the newest ones are kept), and say so in `notes`.

    Returns:
        {"nodes": [{id, type, label, props}], "edges": [{src, rel, dst}], "notes": [str]}
    """
    with conn.cursor() as cur:
        cur.execute("SELECT node_type, node_id, label, props FROM graph_node")
        nodes = {nid: {"id": nid, "type": t, "label": lab, "props": props or {}}
                 for t, nid, lab, props in cur.fetchall()}
        cur.execute("SELECT src, rel, dst, props FROM graph_edge")
        edges = [{"src": s, "rel": r, "dst": d, "props": p or {}} for s, r, d, p in cur.fetchall()]
        extra: list[dict] = []
        if detail == "summary":
            cur.execute("SELECT 'job:' || job_id, 'failed', 'failure:' || failure_id "
                        "FROM failures WHERE job_id IS NOT NULL")
            extra += [{"src": s, "rel": r, "dst": d, "props": {}} for s, r, d in cur.fetchall()]
            cur.execute("""SELECT 'failure:' || f.failure_id, 'occurred_on', 'infra:' || a.infra_id
                           FROM failures f JOIN attempt_infra a ON a.attempt_id = f.attempt_id""")
            extra += [{"src": s, "rel": r, "dst": d, "props": {}} for s, r, d in cur.fetchall()]
            cur.execute("""SELECT 'decision:' || d.decision_id, j.judge_version, c.kind, c.delay_s,
                                  j.score, j.status, j.prompt_version, j.judge
                           FROM decision d JOIN candidate c ON c.failure_id = d.failure_id
                           JOIN judgment j ON j.candidate_id = c.candidate_id
                                                  AND j.judge IN ('jev', 'llm')
                           ORDER BY d.decision_id, c.position, j.judge""")
            for nid, model, kind, delay, score, status, pv, who in cur.fetchall():
                n = nodes.get(nid)
                if n:
                    n["props"].setdefault(who, []).append(
                        {"candidate": kind + (f" after {delay}s" if delay else ""),
                         "score": None if score is None else round(float(score), 2),
                         "status": status, "model": model, "prompt": pv})
            cur.execute("""SELECT 'decision:' || decision_id, status FROM outcome""")
            for nid, status in cur.fetchall():
                if nid in nodes:
                    nodes[nid]["props"]["outcome"] = status
    # The catalog holds thousands of exceptions: only those a failure was seen as are drawn,
    # with their fixes and evidence
    seen = {e["dst"] for e in edges if e["rel"] == "seen_as"}
    kept = {n for n in seen}
    kept |= {e["dst"] for e in edges if e["rel"] == "has_fix" and e["src"] in seen}
    kept |= {e["dst"] for e in edges if e["rel"] == "evidenced_by" and e["src"] in kept}
    nodes = {k: v for k, v in nodes.items()
             if v["type"] not in ("Exception", "Fix", "Evidence") or k in kept}
    if detail == "summary":
        nodes = {k: v for k, v in nodes.items() if v["type"] in SUMMARY_TYPES}
        edges = [e for e in edges if e["rel"] in (
            "writes", "reads", "depends_on", "registered_in", "stored_in", "member_of", "decided",
            "propagated_from", "about")] + extra
    edges = [e for e in edges if e["src"] in nodes and e["dst"] in nodes]
    # one edge per (src, rel, dst); the sources it came from are kept
    merged: dict[tuple, dict] = {}
    for e in edges:
        k = (e["src"], e["rel"], e["dst"])
        m = merged.setdefault(k, {"src": e["src"], "rel": e["rel"], "dst": e["dst"],
                                  "props": {"sources": []}})
        src = (e.get("props") or {}).get("source")
        if src and src not in m["props"]["sources"]:
            m["props"]["sources"].append(src)
    edges = list(merged.values())
    notes: list[str] = []
    if failure is not None:
        keep, frontier = {f"failure:{failure}"}, {f"failure:{failure}"}
        for _ in range(depth):
            nxt = set()
            for e in edges:
                if e["src"] in frontier and e["dst"] not in keep:
                    nxt.add(e["dst"])
                if e["dst"] in frontier and e["src"] not in keep:
                    nxt.add(e["src"])
            keep |= nxt
            frontier = nxt
        nodes = {k: v for k, v in nodes.items() if k in keep}
        edges = [e for e in edges if e["src"] in nodes and e["dst"] in nodes]
    if len(nodes) > limit:
        ordered = sorted(nodes, key=lambda i: int(re.sub(r"\D", "", i.split(":")[1]) or 0))
        keep = set(ordered[-limit:])
        notes.append(f"showing {limit} of {len(nodes)} nodes (the newest)")
        nodes = {k: v for k, v in nodes.items() if k in keep}
        edges = [e for e in edges if e["src"] in nodes and e["dst"] in nodes]
    return {"nodes": _ordered(nodes, edges), "edges": edges, "notes": notes}


def _ordered(nodes: dict, edges: list[dict]) -> list[dict]:
    """Order the nodes so that what is related sits near each other in its column: jobs by
    DAG, then a failure after its job, a decision after its failure, an incident after its
    first member. It only helps the drawing; nothing reads the order."""
    rank: dict[str, float] = {}
    jobs = sorted((n for n in nodes.values() if n["type"] == "Job"),
                  key=lambda n: (n["props"].get("workflow_id") or "", n["label"]))
    for i, n in enumerate(jobs):
        rank[n["id"]] = i
    pull: dict[str, list[float]] = {}
    for e in edges:
        pull.setdefault(e["dst"], []).append(e["src"])
        pull.setdefault(e["src"], []).append(e["dst"])
    for kind, via in (("Failure", "Job"), ("Decision", "Failure"), ("Incident", "Failure"),
                      ("Dataset", "Job"), ("Infra", "Dataset")):
        for n in nodes.values():
            if n["type"] != kind:
                continue
            near = [rank[x] for x in pull.get(n["id"], []) if x in rank
                    and nodes[x]["type"] == via]
            rank[n["id"]] = (sum(near) / len(near)) if near else 1e6
    return sorted(nodes.values(), key=lambda n: (COLUMNS.index(n["type"]),
                                                 rank.get(n["id"], 1e6), n["id"]))


# ---------------------------------------------------------------- Mermaid

_SHAPES = {"Job": ('["', '"]'), "Dataset": ('[("', '")]'), "Infra": ('{{"', '"}}'),
           "Failure": ('>"', '"]'), "Decision": ('[/"', '"/]'), "Incident": ('(("', '"))'),
           "Run": ('("', '")'), "Attempt": ('("', '")'), "Signal": ('("', '")'),
           "Cause": ('("', '")'), "Candidate": ('("', '")'), "Judgment": ('("', '")'),
           "Outcome": ('("', '")')}


def _q(text: str) -> str:
    """Make text safe inside a Mermaid quoted label."""
    return re.sub(r"\s+", " ", str(text)).replace('"', "'").replace("[", "(").replace("]", ")")


def _label(n: dict) -> str:
    base = n["label"]
    if n["type"] == "Job":
        wf = n["props"].get("workflow_id")
        base = f"{wf}.{base}" if wf else base
    elif n["type"] == "Infra":
        base = f"{n['props'].get('kind')}: {base}"
    elif n["type"] == "Failure":
        base = f"{n['props'].get('error_code') or base} #{n['id'].split(':')[1]}"
    elif n["type"] == "Decision":
        scores = [j["score"] for j in n["props"].get("jev", []) if j.get("score") is not None]
        extra = f"<br/>jev {' / '.join(f'{s:.2f}' for s in scores)}" if scores else ""
        out = n["props"].get("outcome")
        base = f"{base}{extra}" + (f"<br/>{out}" if out else "")
        return base.replace('"', "'")
    return _q(base)


def to_mermaid(graph: dict) -> str:
    """Return the graph as Mermaid flowchart text."""
    ids = {n["id"]: f"n{i}" for i, n in enumerate(graph["nodes"])}
    lines = ["flowchart LR"]
    for n in graph["nodes"]:
        pre, post = _SHAPES[n["type"]]
        lines.append(f"  {ids[n['id']]}{pre}{_label(n)}{post}")
    for e in graph["edges"]:
        lines.append(f"  {ids[e['src']]} -->|{e['rel']}| {ids[e['dst']]}")
    for t, color in COLORS.items():
        members = [ids[n["id"]] for n in graph["nodes"] if n["type"] == t]
        if members:
            lines.append(f"  classDef {t.lower()} fill:{color},stroke:#222,color:#fff")
            lines.append(f"  class {','.join(members)} {t.lower()}")
    return "\n".join(lines) + "\n"


# ---------------------------------------------------------------- HTML

_PAGE = """<!doctype html>
<html lang="en"><head><meta charset="utf-8"><title>__TITLE__</title>
<style>
body{font:14px/1.45 system-ui,sans-serif;margin:0;color:#1d2733;background:#fafbfc}
header{padding:14px 20px;border-bottom:1px solid #dde3ea;background:#fff}
h1{font-size:18px;margin:0 0 4px} .sub{color:#5b6b7b;font-size:13px}
#stage{overflow:auto;background:#fff;border-bottom:1px solid #dde3ea}
.below{display:grid;grid-template-columns:340px 1fr;gap:20px;padding:12px 20px}
svg text{font-size:11px;pointer-events:none} .node rect{stroke:#222;stroke-width:.6;rx:4}
.node{cursor:pointer} .edge{fill:none;stroke-width:1.2;opacity:.7}
.dim{opacity:.12!important} .hot{stroke:#c0392b;stroke-width:2.2;opacity:1}
.legend span{display:inline-block;margin:2px 10px 2px 0;font-size:12px}
.legend i{display:inline-block;width:11px;height:11px;border-radius:2px;margin-right:4px;vertical-align:-1px}
table{border-collapse:collapse;margin:6px 0 14px;font-size:12px;width:100%}
td,th{border:1px solid #dde3ea;padding:3px 6px;text-align:left;vertical-align:top} th{background:#eef2f6}
pre{white-space:pre-wrap;font-size:12px;background:#eef2f6;padding:8px;border-radius:4px}
h2{font-size:14px;margin:14px 0 4px} .note{color:#8a6d00;font-size:12px}
</style></head><body>
<header><h1>__TITLE__</h1><div class="sub">__SUB__</div><div class="legend" id="legend"></div></header>
<div id="stage"></div>
<div class="below"><div><h2>Selected</h2><pre id="sel">Click a node.</pre><div class="legend" id="elegend"></div></div><div>__SECTIONS__</div></div>
<script>
const G = __DATA__;
const COLORS = __COLORS__, COLS = __COLS__;
const W=230,H=26,GAPX=120,GAPY=12,PAD=24;
const used=COLS.filter(c=>G.nodes.some(n=>n.type===c));
const pos={}; used.forEach((c,ci)=>{G.nodes.filter(n=>n.type===c).forEach((n,i)=>{
  pos[n.id]={x:PAD+ci*(W+GAPX),y:PAD+i*(H+GAPY)}})});
const maxY=Math.max(...Object.values(pos).map(p=>p.y))+H+PAD, maxX=PAD+used.length*(W+GAPX);
const NS='http://www.w3.org/2000/svg';
const svg=document.createElementNS(NS,'svg'); svg.setAttribute('width',maxX); svg.setAttribute('height',maxY);
document.getElementById('stage').appendChild(svg);
const esc=s=>String(s).replace(/[&<>]/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;'}[c]));
function label(n){let b=n.label;
 if(n.type==='Job'&&n.props.workflow_id)b=n.props.workflow_id+'.'+b;
 if(n.type==='Infra')b=n.props.kind+': '+b;
 if(n.type==='Failure')b=(n.props.error_code||b)+' #'+n.id.split(':')[1];
 if(n.type==='Decision'){const s=(n.props.jev||[]).filter(j=>j.score!=null).map(j=>j.score.toFixed(2));
   b=b+(s.length?'  jev '+s.join(' / '):'')+(n.props.outcome?'  ['+n.props.outcome+']':'');}
 return b.length>38?b.slice(0,37)+'…':b;}
const ES={writes:{c:'#3b8a5a'},reads:{c:'#2f6f9f',d:'5 3'},failed:{c:'#b5483a',o:.4},decided:{c:'#b8862b'},
 member_of:{c:'#c0392b',w:2.2},propagated_from:{c:'#8a5a9f',w:2.4,d:'6 3'},depends_on:{c:'#8a5a9f',w:2},
 registered_in:{c:'#b9a3c9',o:.35},stored_in:{c:'#b9a3c9',o:.35},occurred_on:{c:'#b9a3c9',o:.35},about:{c:'#c0392b',o:.5}};
const edgeEls=[],nodeEls={};
G.edges.forEach(e=>{const a=pos[e.src],b=pos[e.dst]; if(!a||!b)return;
 const fwd=a.x<=b.x; const x1=a.x+(fwd?W:0),y1=a.y+H/2,x2=b.x+(fwd?0:W),y2=b.y+H/2,dx=(x2-x1)/2;
 const p=document.createElementNS(NS,'path'); p.setAttribute('d',`M${x1},${y1} C${x1+dx},${y1} ${x2-dx},${y2} ${x2},${y2}`);
 p.setAttribute('class','edge'); const st=ES[e.rel]||{c:'#9aa7b4'}; p.setAttribute('stroke',st.c);
 if(st.d)p.setAttribute('stroke-dasharray',st.d); if(st.w)p.setAttribute('stroke-width',st.w); if(st.o)p.style.opacity=st.o; const t=document.createElementNS(NS,'title'); t.textContent=e.rel+(e.props.sources&&e.props.sources.length?' ('+e.props.sources.join(', ')+')':'');
 p.appendChild(t); svg.appendChild(p); edgeEls.push([e,p]);});
G.nodes.forEach(n=>{const p=pos[n.id]; const g=document.createElementNS(NS,'g'); g.setAttribute('class','node');
 const r=document.createElementNS(NS,'rect'); r.setAttribute('x',p.x);r.setAttribute('y',p.y);r.setAttribute('width',W);r.setAttribute('height',H);
 r.setAttribute('fill',COLORS[n.type]||'#888'); const tx=document.createElementNS(NS,'text'); tx.setAttribute('x',p.x+7);tx.setAttribute('y',p.y+17);tx.setAttribute('fill','#fff');
 tx.textContent=label(n); const ti=document.createElementNS(NS,'title'); ti.textContent=n.type+': '+n.label;
 g.appendChild(r);g.appendChild(tx);g.appendChild(ti); svg.appendChild(g); nodeEls[n.id]=g;
 g.addEventListener('click',()=>select(n));});
function select(n){const near=new Set([n.id]);
 edgeEls.forEach(([e,p])=>{const hit=e.src===n.id||e.dst===n.id; p.classList.toggle('hot',hit); p.classList.toggle('dim',!hit);
   if(hit){near.add(e.src);near.add(e.dst);}});
 Object.entries(nodeEls).forEach(([id,g])=>g.classList.toggle('dim',!near.has(id)));
 document.getElementById('sel').textContent=n.type+': '+n.label+'\\n'+JSON.stringify(n.props,null,1);}
svg.addEventListener('click',ev=>{if(ev.target===svg){edgeEls.forEach(([e,p])=>p.classList.remove('hot','dim'));
 Object.values(nodeEls).forEach(g=>g.classList.remove('dim'));document.getElementById('sel').textContent='Click a node.';}});
document.getElementById('elegend').innerHTML=Object.entries(ES).filter(([k])=>G.edges.some(e=>e.rel===k)).map(([k,v])=>`<span><i style="background:${v.c}"></i>${k}</span>`).join('');
document.getElementById('legend').innerHTML=used.map(c=>`<span><i style="background:${COLORS[c]}"></i>${c}</span>`).join('');
</script></body></html>
"""


def to_html(graph: dict, title: str = "Failure knowledge graph", subtitle: str = "",
            sections: list[tuple[str, list[list[str]]]] | None = None) -> str:
    """Return one self-contained HTML page for the graph.

    Args:
        title, subtitle: the heading.
        sections: (heading, rows) pairs shown beside the graph as tables; the first row of
            each is its header.
    """
    body = []
    for heading, rows in sections or []:
        body.append(f"<h2>{html.escape(heading)}</h2><table>")
        for i, row in enumerate(rows):
            tag = "th" if i == 0 else "td"
            body.append("<tr>" + "".join(f"<{tag}>{html.escape(str(c))}</{tag}>" for c in row)
                        + "</tr>")
        body.append("</table>")
    notes = "".join(f'<div class="note">{html.escape(n)}</div>' for n in graph.get("notes", []))
    data = json.dumps(graph, ensure_ascii=False, default=str).replace("</", "<\\/")
    return (_PAGE.replace("__TITLE__", html.escape(title)).replace("__SUB__", html.escape(subtitle))
            .replace("__SECTIONS__", notes + "".join(body))
            .replace("__DATA__", data).replace("__COLORS__", json.dumps(COLORS))
            .replace("__COLS__", json.dumps(list(COLUMNS))))
