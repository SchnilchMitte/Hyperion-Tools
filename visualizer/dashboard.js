"use strict";
const $ = id => document.getElementById(id);
const fmt = (n,d=2) => Reports.number(n) ? n.toLocaleString("en-US",{maximumFractionDigits:d}) : "—";
function el(tag,text,cls) {
  const node=document.createElement(tag);
  if(text!=null) node.textContent=text;
  if(cls) node.className=cls;
  return node;
}
const stats=(min,mean,p50,p95,p99,max)=>({min_ms:min,mean_ms:mean,p50_ms:p50,p95_ms:p95,p99_ms:p99,max_ms:max});
const example = Reports.normalize({
  version:"2.0.0",topic:"bench.control.v1",settings:{with_load:true},phase_duration_limit:"30s",
  baseline:{attempted:618,successful:618,failed_including_timeouts:0,timeouts:0,
    ack:stats(20.6582,25.0457,23.6702,33.1644,39.0967,137.794),
    send_to_consume:stats(20.6803,27.9131,24.3646,40.1719,47.6571,278.9403)},
  loaded:{attempted:570,successful:570,failed_including_timeouts:0,timeouts:0,
    ack:stats(20.0221,31.0227,29.6324,41.5768,49.9934,277.4787),
    send_to_consume:stats(20.4579,32.3595,30.7961,42.9351,51.1555,295.7085)},
  synthetic_flow:{requested_records_per_second:5000,payload_bytes:512,achieved_records_per_second:4229.1077,acknowledged:132447,failed:0,unconfirmed:0},
  flow_acknowledged_records_per_second_during_loaded_phase:4289.8748
},"Example · 30s load comparison");
let reports=[example];
function render(){
  const r=reports[Number($("runs").value)||0], metric=$("metric").value;
  const last=r.phases.at(-1), s=last?.[metric];
  const cards=$("overview"); cards.replaceChildren();
  function card(title,value,detail){
    const c=el("div",null,"card"); c.append(el("span",title),el("strong",value),el("small",detail)); cards.append(c);
  }
  card("Median latency",s?fmt(s.p50_ms)+" ms":"—",(last?.label||"Selected run")+" · p50");
  card("Tail latency",s?fmt(s.p99_ms)+" ms":"—",(last?.label||"Selected run")+" · p99");
  const attempts=r.phases.reduce((sum,p)=>sum+p.attempted,0);
  card("Control attempts",r.phases.length?fmt(attempts,0):"—",r.data.measured?
    "Ack errors: "+fmt(r.data.measured.ack_errors)+" · Consume errors: "+fmt(r.data.measured.consume_errors):
    "Failed: "+fmt(r.phases.reduce((sum,p)=>sum+p.failed,0))+" · Timeouts included: "+fmt(r.phases.reduce((sum,p)=>sum+p.timeouts,0)));
  $("definition").textContent=metric==="consume"?"From starting a send to reading the matching record. Bars show elapsed milliseconds.":"From starting a send to observing Kafka’s acknowledgement. Bars show elapsed milliseconds.";
  const chart=$("chart"); chart.replaceChildren();
  const legend=el("div",null,"legend");
  for(const p of r.phases){
    const item=el("span"); item.append(el("i",null,"dot "+(p.label==="Loaded"?"loaded":"")),p.label);legend.append(item);
  }
  chart.append(legend);
  const ps=r.phases.filter(p=>p[metric]);
  const scale=Math.max(0,...ps.map(p=>p[metric].p99_ms));
  if(!ps.length) chart.append(el("p",r.data.error || r.data.startup_error || "No latency samples available."));
  for(const key of ps.length?["p50","p95","p99"]:[]){
    const row=el("div",null,"row"),bars=el("div",null,"bars");
    for(const p of ps){
      const val=p[metric][key+"_ms"], series=el("div",null,"series"),track=el("div",null,"track");
      const bar=el("span",null,"bar "+(p.label==="Loaded"?"loaded":""));bar.style.width=(scale?val/scale*100:0)+"%";
      track.append(bar);series.append(track,el("span",fmt(val)+" ms"));series.title=p.label+" "+key;bars.append(series);
    }
    row.append(el("strong",key),bars);chart.append(row);
  }
  let insight="p50 is the median. At least 99% of successful observations finished within p99. Max is the slowest observed sample.";
  if(ps.length===2){
    const a=ps[0][metric].p99_ms,b=ps[1][metric].p99_ms;
    insight+=" Under load, p99 "+(b>=a?"increased":"decreased")+" by "+fmt(Math.abs(b-a))+" ms"+(a?" ("+fmt(Math.abs(b-a)/a*100,1)+"%).":".");
  }
  if(r.data.error||r.data.context_error||r.data.startup_error) insight+=" Run error: "+(r.data.error||r.data.context_error||r.data.startup_error);
  $("interpret").textContent=insight;
  $("assessment").replaceChildren(...r.phases.map(p=>el("p",p.label+" · "+Reports.deadline(p[metric],$("deadline").valueAsNumber))));
  if(!r.phases.length)$("assessment").textContent="A control latency report is required.";
  const flow=$("flow");flow.replaceChildren();
  if(r.flow){
    const f=r.flow, target=f.requested_records_per_second??f.target_records_per_second;
    flow.append(el("p",fmt(target,0)+" records/s requested · "+fmt(f.payload_bytes,0)+" bytes per record"),
      el("p",fmt(f.achieved_records_per_second,1)+" records/s acknowledged over the generator run, including drain."));
    const during=r.data.flow_acknowledged_records_per_second_during_loaded_phase;
    if(Reports.number(during))flow.append(el("p",fmt(during,1)+" records/s during the loaded measurements"+(target>0?" ("+fmt(during/target*100,1)+"% of target).":".")));
    flow.append(el("p","Acknowledged: "+fmt(f.acknowledged)+" · Failed: "+fmt(f.failed)));
  }else flow.textContent="This report contains no flow-generator measurements.";
  const tbody=$("comparison");tbody.replaceChildren();
  for(const item of reports)for(const p of item.phases){
    const tr=el("tr");tr.append(el("td",item.name+" / "+p.label),el("td",fmt(p.attempted)));
    for(const key of ["p50_ms","p95_ms","p99_ms","max_ms"])tr.append(el("td",p[metric]?fmt(p[metric][key])+" ms":"—"));
    tbody.append(tr);
  }
  $("raw").textContent=JSON.stringify(r.data,null,2);
}
function selectReport(index){
  $("runs").replaceChildren(...reports.map((r,i)=>new Option(r.name,String(i))));
  $("runs").value=String(index);render();
}
async function importFiles(files){
  const errors=[],added=[];
  for(const f of files){
    try{
      if(f.size>5*1024*1024)throw Error("File exceeds 5 MiB.");
      added.push(Reports.normalize(JSON.parse((await f.text()).replace(/^\uFEFF/,"")),f.name));
    }catch(e){errors.push(f.name+" — "+e.message)}
  }
  if(added.length){
    reports=reports.filter(x=>x!==example);
    const first=reports.length;reports.push(...added);selectReport(first);
  }
  $("notice").textContent=[added.length?"Imported "+added.length+" report(s).":"",...errors].filter(Boolean).join("\n");
}
$("upload").onclick=()=>$("files").click();
$("files").onchange=async e=>{await importFiles(Array.from(e.target.files));e.target.value=""};
$("runs").onchange=render;$("metric").onchange=render;$("deadline").oninput=render;
document.ondragover=e=>{e.preventDefault();document.body.classList.add("drag")};
document.ondragleave=e=>{if(!e.relatedTarget)document.body.classList.remove("drag")};
document.ondrop=e=>{e.preventDefault();document.body.classList.remove("drag");importFiles(Array.from(e.dataTransfer.files))};
selectReport(0);
