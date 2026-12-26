"""The page served by ``tesci similarity review``.

Leaflet and the map tiles are fetched only when a card has two positions to show. Everything else
works offline.
"""

PAGE = r"""<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<meta name="referrer" content="origin"><title>Conflict review</title>
<style>
:root{color-scheme:light dark;--bg:#f4f5f7;--card:#fff;--ink:#16191d;--muted:#5b626b;--line:#d9dde2;--accent:#1f5fa8;--on:#fff;
--ok:#1d7a4a;--no:#b23a2e;--maybe:#8f5509;--first:#b23a2e;--second:#1f5fa8;--hl:#ffe9a8;--sel:#e3ecf8;--mono:Consolas,ui-monospace,monospace}
@media (prefers-color-scheme:dark){:root{--bg:#14171a;--card:#1d2125;--ink:#e6e8ea;--muted:#a0a7af;--line:#363c43;--accent:#7fb0ea;--on:#10151a;
--ok:#6cc596;--no:#ee8f84;--maybe:#e0a95c;--first:#ee8f84;--second:#7fb0ea;--hl:#5c4a12;--sel:#27364a}}
*{box-sizing:border-box}body{margin:0;font:14px/1.5 system-ui,"Segoe UI",sans-serif;color:var(--ink);background:var(--bg);height:100vh;display:flex;flex-direction:column}
header{display:flex;gap:12px;align-items:center;padding:10px 16px;background:var(--card);border-bottom:1px solid var(--line);flex-wrap:wrap}
h1{font-size:16px;margin:0}h2{margin:4px 0 0;font-size:19px;overflow-wrap:anywhere}h3{margin:0;font-size:14px}
.bar{flex:1;min-width:140px;height:8px;background:var(--line);border-radius:4px;overflow:hidden;display:flex}.bar span{display:block;height:100%}
.muted{color:var(--muted);font-size:13px}
button,select,input,textarea{font:inherit;padding:5px 10px;border:1px solid var(--line);border-radius:5px;background:var(--card);color:var(--ink)}
button,select{cursor:pointer}button:hover:not(:disabled){border-color:var(--accent)}button:disabled{opacity:.5;cursor:default}
:focus-visible{outline:2px solid var(--accent);outline-offset:1px}
button.on{background:var(--accent);color:var(--on);border-color:var(--accent)}
main{flex:1;display:grid;grid-template-columns:330px minmax(0,1fr);min-height:0}
aside{border-right:1px solid var(--line);display:flex;flex-direction:column;min-height:0;background:var(--card)}
.filters{display:grid;gap:6px;padding:10px;border-bottom:1px solid var(--line)}.filters div{display:flex;gap:6px}.filters select,.filters input{flex:1;min-width:0;width:100%}
#list{overflow:auto;flex:1}.item{padding:8px 12px;border-bottom:1px solid var(--line);cursor:pointer;overflow-wrap:anywhere}
.item.sel{background:var(--sel)}.item b{display:block}
.chip{display:inline-block;font-size:12px;font-weight:600;padding:0 7px;border-radius:999px;border:1px solid currentColor;margin-right:4px}
.good{color:var(--ok)}.bad{color:var(--no)}.warn{color:var(--maybe)}.none{color:var(--muted)}
#detail{overflow:auto;padding:18px 22px;display:grid;gap:16px;align-content:start}
section{background:var(--card);border:1px solid var(--line);border-radius:6px;padding:12px 14px;display:grid;gap:8px;min-width:0}section p{margin:0}
.wrap{overflow:auto}table{border-collapse:collapse;width:100%}
th,td{text-align:left;padding:6px 8px;border-bottom:1px solid var(--line);vertical-align:top}th{color:var(--muted);font-weight:600;font-size:13px}
td{overflow-wrap:anywhere;min-width:90px}td mark{background:var(--hl);color:inherit;border-radius:2px}
td button{display:block;width:100%;text-align:left;overflow-wrap:anywhere}td button.pick{border-color:var(--ok);box-shadow:inset 0 0 0 1px var(--ok)}
td input{width:100%;min-width:120px}td input.pick{border-color:var(--ok);box-shadow:inset 0 0 0 1px var(--ok)}
.f1{color:var(--first)}.f2{color:var(--second)}
#map{height:280px;border-radius:6px;z-index:0}.decide{display:flex;gap:8px;flex-wrap:wrap}kbd{font-family:var(--mono);font-size:12px;opacity:.8}
textarea{width:100%;min-height:70px}
#toast{position:fixed;right:16px;bottom:16px;background:var(--ink);color:var(--bg);padding:8px 12px;border-radius:5px;display:none;max-width:460px;overflow-wrap:anywhere}
@media (max-width:800px){body{height:auto}main{display:block}#list{max-height:35vh}}
</style></head><body>
<header><h1 id="title"></h1><div class="bar" id="bar"></div><span class="muted" id="counts"></span><button id="export">Export reviewed table</button></header>
<main><aside><div class="filters">
<input type="search" id="q" aria-label="Search" placeholder="Search ids and values ( / )">
<div><select id="ftype" aria-label="Conflict type"></select><select id="fst" aria-label="Status"><option value="">All statuses</option><option value="todo">To do</option>
<option value="keep_first">Keep first</option><option value="keep_second">Keep second</option><option value="keep_both">Keep both</option><option value="custom">Custom</option><option value="unsure">Unsure</option></select></div>
<div id="llm" hidden><select id="fcf" aria-label="Suggestion confidence"><option value="">Any suggestion confidence</option></select></div>
<div><select id="bulkto" aria-label="Decision for all shown"></select><button id="bulk">Apply to all shown</button></div>
<div class="muted">j / k next, previous · n next to do · 1 first · 2 second · b both · u unsure · c comment</div>
</div><div id="list"></div></aside><div id="detail"></div></main><div id="toast" role="status"></div>
<script>
const META=__META__,LABEL={keep_first:'Keep first',keep_second:'Keep second',keep_both:'Keep both',custom:'Custom',unsure:'Unsure'};
const TONE={keep_first:'good',keep_second:'good',keep_both:'good',custom:'good',unsure:'warn'},BAR={keep_first:'#1d7a4a',keep_second:'#3f9d6c',custom:'#69bd90',keep_both:'#4d7fc0',unsure:'#c98a2b'};
let items=[],byId={},dec={},view=[],cur=0,map=null,pending={},rev={},prior={},seen={},failing=false,busy=0,timer=null,queue=Promise.resolve();
const $=s=>document.querySelector(s),$$=s=>[...document.querySelectorAll(s)];
const esc=s=>String(s??'').replace(/[&<>"']/g,c=>'&#'+c.charCodeAt(0)+';');
const words=s=>s.replace(/_/g,' ');
const live=i=>dec[i.id]?.stale?null:dec[i.id];
const status=i=>live(i)?.action||'todo';
const name=i=>[i.first_id,i.second_id].map(v=>v||'').join('')?`${i.first_id||'row '+(i.first_index+1)} / ${i.second_id||'row '+(i.second_index+1)}`:`Rows ${i.first_index+1} and ${i.second_index+1}`;
const chip=i=>{const s=status(i);return `<span class="chip ${TONE[s]||'none'}">${s==='todo'?'To do':LABEL[s]}</span>`};
const cfChip=c=>c?`<span class="chip ${{high:'good',medium:'warn',low:'bad'}[c]||'none'}">${esc(c)}</span>`:'';
function toast(t,ms=3500){const e=$('#toast');e.textContent=t;e.style.display='block';clearTimeout(e._t);e._t=setTimeout(()=>e.style.display='none',ms)}
async function call(url,body){const data=body===undefined?null:new TextEncoder().encode(JSON.stringify(body));
 const r=await fetch(url,data?{method:'POST',keepalive:data.length<30000,headers:{'Content-Type':'application/json'},body:data}:{});
 const j=await r.json();if(!r.ok)throw Object.assign(Error(j.error||r.statusText),{status:r.status});return j}
async function save(changes,at){const ids=Object.keys(changes),here=ids.includes(view[cur]?.id);
 try{const got=await call('/api/decision',Object.fromEntries(ids.map(id=>[id,{...changes[id],seen:seen[id]||''}])));failing=false;
  for(const id of ids)seen[id]=got[id]?.updated||'';
  for(const id of ids)if(rev[id]===at[id]){got[id]?dec[id]=got[id]:delete dec[id];refresh(byId[id])}
  if(here)saved('Saved')}
 catch(e){if(e.status===400&&ids.length>1){for(const id of ids)await save({[id]:changes[id]},at);return}
  if(e.status===400){toast('Not saved: '+e.message,8000);if(rev[ids[0]]===at[ids[0]]){delete dec[ids[0]];refresh(byId[ids[0]]);if(here)draw()}return}
  failing=true;if(here)saved('Not saved');toast('Not saved, trying again: '+e.message,8000);
  for(const id of ids)if(rev[id]===at[id])pending[id]=changes[id];clearTimeout(timer);timer=setTimeout(flush,4000)}}
function send(changes){const at={};for(const id in changes)at[id]=rev[id]=(rev[id]||0)+1;busy++;
 return queue=queue.then(()=>save(changes,at)).then(()=>{busy--;progress()})}
function flush(){clearTimeout(timer);timer=null;if(!Object.keys(pending).length)return queue;const p=pending;pending={};return send(p)}
function saved(t){const e=$('#sv');if(e)e.textContent=t}
function edit(i,change,now){const old=live(i)||{comment:dec[i.id]?.comment||''};
 const d={action:old.action||'',fields:old.fields||{},comment:old.comment||'',...change};
 dec[i.id]={...d,fingerprint:i.fingerprint,records:i.records};pending[i.id]=dec[i.id];rev[i.id]=(rev[i.id]||0)+1;saved('Saving…');clearTimeout(timer);
 if(now)flush();else timer=setTimeout(flush,500);refresh(i)}
function refresh(i){const e=$(`.item[data-id="${i.id}"] .st`);if(e)e.innerHTML=chip(i);progress()}
function progress(){const n=items.length,c={};items.forEach(i=>{const s=status(i);c[s]=(c[s]||0)+1});
 $('#counts').textContent=`${n-(c.todo||0)} of ${n} reviewed`+(c.unsure?` · ${c.unsure} unsure`:'');
 $('#bar').innerHTML=Object.keys(BAR).map(k=>`<span style="width:${n?100*(c[k]||0)/n:0}%;background:${BAR[k]}" title="${LABEL[k]}: ${c[k]||0}"></span>`).join('')}
function filter(){const q=$('#q').value.trim().toLowerCase(),t=$('#ftype').value,s=$('#fst').value,f=$('#fcf').value;
 view=items.filter(i=>(!t||i.fields.some(x=>x.conflict_type===t))&&(!s||status(i)===s)&&(!f||i.annotation?.confidence===f)&&(!q||i.text.includes(q)));
 $('#list').innerHTML=view.map((i,n)=>`<div class="item" data-id="${i.id}" data-n="${n}"><span class="st">${chip(i)}</span>${i.joined?'':'<span class="chip none">Separate</span>'}${cfChip(i.annotation?.confidence)}<b>${esc(name(i))}</b><span class="muted">${esc(i.fields.filter(x=>x.conflict_type).map(x=>x.column).join(', '))}</span></div>`).join('');
 $('#bulk').disabled=!view.length;progress()}
function marked(a,b){if(a==null)return `<span class="muted">not known${META.hasSources?META.out?'':' without --reconciled':' without --src'}</span>`;if(a==='')return '<span class="muted">(blank)</span>';
 const other=new Set(String(b??'').toLowerCase().split(/\s+/));if(!String(a).toLowerCase().split(/\s+/).some(w=>other.has(w)))return esc(a);return String(a).split(/(\s+)/).map(w=>w.trim()&&!other.has(w.toLowerCase())?`<mark>${esc(w)}</mark>`:esc(w)).join('')}
const base=(i,d)=>({keep_first:'first',keep_second:'second',custom:i.joined?undefined:'first'}[d.action]);
function choice(i,d,f){const own=d.fields?.[f.column];if(own)return own.choice;const pair=i.pairs[f.column];
 const from=pair&&d.fields?.[pair];if(from&&from.choice!=='custom'&&f[from.choice]!=null)return from.choice;return i.fields.includes(f)?base(i,d):undefined}
function rowsHtml(i,d,list){return list.map(f=>{const c=['keep_both','unsure'].includes(d.action)?'':choice(i,d,f),own=d.fields?.[f.column],
 side=(s,o)=>`<td><button data-col="${esc(f.column)}" data-c="${s}" class="${c===s?'pick':''}" ${f[s]==null?'disabled':''}>${i.fields.includes(f)?marked(f[s],f[o]):f[s]==null?marked(null):esc(f[s])||'<span class="muted">(blank)</span>'}</button></td>`;
 return `<tr><td><b>${esc(f.column)}</b><div class="muted">${f.conflict_type?esc(words(f.conflict_type)):i.fields.includes(f)?'goes with its pair':''}${f.conflict_type==='geo_conflict'?' · '+esc(f.similarity_or_distance)+' km':''}</div></td>${side('first','second')}${side('second','first')}
 ${i.joined?`<td>${esc(f.merged)||'<span class="muted">(blank)</span>'}</td>`:''}<td><input data-col="${esc(f.column)}" aria-label="Other value for ${esc(f.column)}" placeholder="Other value" class="${c==='custom'?'pick':''}" value="${own?.choice==='custom'?esc(own.value):''}"></td></tr>`}).join('')}
const effect=(i,a)=>({keep_first:i.joined?'The first record wins every conflict.':'Joins the two rows; the first record wins every conflict.',
 keep_second:i.joined?'The second record wins every conflict.':'Joins the two rows; the second record wins every conflict.',
 keep_both:i.joined?'Different records: splits them into two rows.':'Different records: they stay two rows.',
 custom:i.joined?'Only the values picked in the table change.':'Joins the two rows with the values picked in the table; the first record wins the rest.',
 unsure:'Leaves the values alone and tags the row.'}[a]);
function show(n){flush();if(map){map.remove();map=null}$$('.item.sel').forEach(e=>e.classList.remove('sel'));
 if(!view.length){$('#detail').innerHTML=`<p>${items.length?'No pairs match the filters.':'This file has no conflicts to review.'}</p>`;return}
 cur=Math.max(0,Math.min(n,view.length-1));const row=$$('#list .item')[cur];row.classList.add('sel');row.scrollIntoView({block:'nearest'});draw();$('#detail').scrollTop=0}
function draw(){const i=view[cur],d=live(i)||{},stale=dec[i.id]&&!live(i),a=i.annotation,open=$('#ctx')?.open;
 const head=`<tr><th>Field</th><th class="f1">First · row ${i.first_index+1}</th><th class="f2">Second · row ${i.second_index+1}</th>${i.joined?'<th>In the table now</th>':''}<th>Other value</th></tr>`;
 const keep=map&&$('#map');
 $('#detail').innerHTML=`<div><span class="st">${chip(i)}</span><span class="chip none">${i.joined?'Joined':'Separate rows'}</span><h2>${esc(name(i))}</h2>
 <div class="muted">${cur+1} of ${view.length} shown${i.match_score?' · match score '+esc((+i.match_score).toFixed(3).replace(/\.?0+$/,'')):''} · ${esc(META.first)}${META.second!==META.first?' / '+esc(META.second):''}</div></div>
 ${stale?'<section><p class="warn">The values changed after this pair was decided, so the earlier decision is not used. Decide it again.</p></section>':''}
 ${a?`<section><h3>Suggestion</h3><div>${a.suggested_action?`<span class="chip none">${esc(LABEL[a.suggested_action]||a.suggested_action)}</span>`:''}${a.conflict_category?`<span class="chip none">${esc(words(a.conflict_category))}</span>`:''}${a.confidence?cfChip(a.confidence+' confidence').replace('none',{high:'good',medium:'warn',low:'bad'}[a.confidence]||'none'):''}</div><p>${esc(a.rationale)}</p></section>`:''}
 <section><h3>Conflicts</h3><div class="wrap"><table>${head}${rowsHtml(i,d,i.fields)}</table></div></section>
 ${!i.map&&i.fields.some(f=>f.conflict_type==='geo_conflict')?'<section><p class="muted">No map: the longitude column was not recognised, so pick latitude and longitude one by one.</p></section>':''}
 <section><h3>Decision</h3><div class="decide">${Object.keys(LABEL).map((k,n)=>`<button data-a="${k}" title="${effect(i,k)}" class="${d.action===k?'on':''}">${LABEL[k]}${{keep_first:' <kbd>1</kbd>',keep_second:' <kbd>2</kbd>',keep_both:' <kbd>b</kbd>',unsure:' <kbd>u</kbd>'}[k]||''}</button>`).join('')}<button id="clear" ${dec[i.id]?'':'disabled'}>Clear</button></div>
 <p class="muted" id="fx">${d.action?effect(i,d.action):'Pick a decision, or pick single values in the table.'}</p>
 <label for="cm">Comment</label><textarea id="cm">${esc(d.comment||(stale?dec[i.id].comment:'')||'')}</textarea><div class="muted" id="sv">${d.updated?'Saved '+esc(new Date(d.updated).toLocaleString()):''}</div></section>
 ${i.map?`<section><h3>Positions, ${esc(i.map.km)} km apart</h3><div id="map"></div><div class="muted"><span class="f1">First: ${i.map.first.join(', ')}</span> · <span class="f2">Second: ${i.map.second.join(', ')}</span></div></section>`:''}
 ${i.context.length?`<section><details id="ctx" ${open?'open':''}><summary>Other fields (${i.context.length})</summary><div class="wrap"><table>${head}${rowsHtml(i,d,i.context)}</table></div></details></section>`:''}`;
 if(keep)$('#map').replaceWith(keep);else if(i.map)drawMap(i);
 $$('[data-a]').forEach(b=>b.onclick=()=>decide(b.dataset.a));
 $('#clear').onclick=()=>{delete dec[i.id];pending[i.id]={action:'',fields:{},comment:'',fingerprint:i.fingerprint,records:i.records};rev[i.id]=(rev[i.id]||0)+1;flush();refresh(i);draw()};
 $$('td button').forEach(b=>b.onclick=()=>pick(i,b.dataset.col,{choice:b.dataset.c}));
 $$('td input').forEach(e=>e.oninput=()=>pick(i,e.dataset.col,e.value.trim()?{choice:'custom',value:e.value.trim()}:null,e));
 $('#cm').oninput=e=>edit(i,{comment:e.target.value})}
function pick(i,col,value,input){const d=live(i)||{},fields={...d.fields};if(!Object.keys(fields).length)prior[i.id]=d.action||'';value?fields[col]=value:delete fields[col];
 const action=['keep_first','keep_second'].includes(d.action)?d.action:Object.keys(fields).length?'custom':prior[i.id]||'';edit(i,{action,fields},!input);
 if(!input)return draw();input.classList.toggle('pick',!!value);input.closest('tr').querySelectorAll('button').forEach(b=>b.classList.remove('pick'));
 $$('[data-a]').forEach(b=>b.classList.toggle('on',b.dataset.a===action));$('#fx').textContent=action?effect(i,action):'';$('#clear').disabled=false}
function decide(a){const i=view[cur];if(!i)return;edit(i,a==='custom'?{action:a}:{action:a,fields:{}},true);if(a==='custom'){draw();$('td input')?.focus();return}
 const s=$('#fst').value;if(s&&s!==a){filter();show(cur)}else if(cur<view.length-1)show(cur+1);else draw()}
let leaflet;function loadLeaflet(){return leaflet??=new Promise((ok,no)=>{const at='https://unpkg.com/leaflet@1.9.4/dist/leaflet',
 css=Object.assign(document.createElement('link'),{rel:'stylesheet',href:at+'.css',integrity:'sha256-p4NxAoJBhIIN+hmNHrzRCf9tD/miZyoHS5obTRR9BMY=',crossOrigin:''}),
 js=Object.assign(document.createElement('script'),{src:at+'.js',integrity:'sha256-20nQCchB9co0qIjJZRGuk2/Z9VM+kNiyxNV1lvTlZBo=',crossOrigin:'',onload:ok,onerror:no});document.head.append(css,js)})}
async function drawMap(i){try{await loadLeaflet()}catch{leaflet=null;if($('#map')&&view[cur]===i){$('#map').style.height='auto';$('#map').textContent='The map needs an internet connection.'}return}
 if(view[cur]!==i||map||!$('#map'))return;map=L.map('map');L.tileLayer('https://tile.openstreetmap.org/{z}/{x}/{y}.png',{maxZoom:18,attribution:'© OpenStreetMap contributors'}).addTo(map);
 L.polyline([i.map.first,i.map.second],{color:'#777',dashArray:'4 4'}).addTo(map);
 for(const [k,color] of [['first','#b23a2e'],['second','#1f5fa8']])L.circleMarker(i.map[k],{radius:8,color,fillOpacity:.9}).addTo(map).bindTooltip(k==='first'?'First':'Second',{permanent:true});
 map.fitBounds(L.latLngBounds([i.map.first,i.map.second]).pad(.4),{maxZoom:12})}
$('#q').oninput=$('#ftype').onchange=$('#fst').onchange=$('#fcf').onchange=()=>{filter();show(0)};
$('#list').onclick=e=>{const r=e.target.closest('.item');if(r)show(+r.dataset.n)};
$('#bulk').onclick=async()=>{const a=$('#bulkto').value,to=i=>a==='suggested'?(LABEL[i.annotation?.suggested_action]&&i.annotation.suggested_action!=='custom'?i.annotation.suggested_action:null):a;
 const hit=view.filter(to);if(!hit.length)return toast('None of the shown pairs has a suggestion to accept.');
 const over=hit.filter(i=>status(i)!=='todo').length,join=hit.filter(i=>!i.joined&&['keep_first','keep_second'].includes(to(i))).length,old=hit.filter(i=>dec[i.id]&&!live(i)).length,split=hit.filter(i=>i.joined&&to(i)==='keep_both').length;
 if(!confirm(`Decide ${hit.length} pair${hit.length>1?'s':''}?`+(over?`\n${over} already decided will be replaced.`:'')+(join?`\n${join} will be joined into one row.`:'')+(split?`\n${split} will be split into two rows.`:'')+(old?`\n${old} had a decision on other values, which is dropped with its comment.`:'')+'\nOther comments are kept.'))return;
 await flush();if(Object.keys(pending).length)return toast('Nothing applied: an earlier decision is not saved yet.',8000);for(const i of hit)pending[i.id]=dec[i.id]={action:to(i),fields:{},comment:live(i)?.comment||'',fingerprint:i.fingerprint,records:i.records};await flush();filter();show(cur)};
$('#export').onclick=async()=>{await flush();if(Object.keys(pending).length)return toast('Not exported: some decisions are not saved yet.',8000);try{const r=await call('/api/export',{});toast(`Wrote ${r.out}: ${r.rows} rows, ${r.not_reviewed} pairs not reviewed`+(r.contradictions?`, ${r.contradictions} contradictory decisions`:'')+(r.columns_not_restored.length?`. On some rows, ${r.columns_not_restored.join(', ')} may hold the other record's value${META.hasSources?'':'; pass --src to restore them'}`:''),9000)}catch(e){toast('Export failed: '+e.message,9000)}};
addEventListener('pagehide',flush);addEventListener('beforeunload',e=>{flush();if(failing||busy)e.preventDefault()});
addEventListener('keydown',e=>{if(e.ctrlKey||e.metaKey||e.altKey)return;if(['TEXTAREA','INPUT','SELECT'].includes(document.activeElement.tagName)){if(e.key==='Escape')document.activeElement.blur();return}
 const act={1:'keep_first',2:'keep_second',b:'keep_both',u:'unsure'}[e.key];
 if(e.key==='j')show(cur+1);else if(e.key==='k')show(cur-1);else if(e.key==='/')$('#q').focus();else if(e.key==='c')$('#cm')?.focus();
 else if(e.key==='n'){const next=[...view.keys()].map(k=>(k+cur+1)%view.length).find(k=>status(view[k])==='todo');next===undefined?toast('Nothing left to do in this view.'):show(next)}
 else if(act){if(!e.repeat)decide(act)}else return;e.preventDefault()});
(async()=>{$('#title').textContent='Review: '+META.title;document.title=META.title;if(!META.out){$('#export').disabled=true;$('#export').title='Start with --reconciled to export'}
 try{[items,dec]=await Promise.all([call('/api/items'),call('/api/decisions')])}catch(e){$('#detail').textContent='Could not load the review: '+e.message;return}
 for(const i of items){byId[i.id]=i;seen[i.id]=dec[i.id]?.updated||'';i.pairs=Object.fromEntries(i.coordinates.flatMap(([a,b])=>[[a,b],[b,a]]));i.text=[i.id,name(i),i.annotation?.rationale,...i.fields.flatMap(f=>[f.column,f.first,f.second])].join(' ').toLowerCase()}
 const types=[...new Set(items.flatMap(i=>i.fields.map(f=>f.conflict_type)).filter(Boolean))].sort();
 $('#ftype').innerHTML='<option value="">All conflicts</option>'+types.map(t=>`<option value="${esc(t)}">${esc(words(t))}</option>`).join('');
 const notes=items.some(i=>i.annotation);$('#llm').hidden=!notes;
 $('#fcf').innerHTML+=[...new Set(items.map(i=>i.annotation?.confidence).filter(Boolean))].map(c=>`<option>${esc(c)}</option>`).join('');
 $('#bulkto').innerHTML=(notes?'<option value="suggested">Suggested action</option>':'')+['keep_first','keep_second','keep_both','unsure'].map(k=>`<option value="${k}">${LABEL[k]}</option>`).join('');
 filter();show(Math.max(0,view.findIndex(i=>status(i)==='todo')))})();
</script></body></html>"""
