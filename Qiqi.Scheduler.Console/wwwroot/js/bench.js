/* Qiqi Scheduler - 在线压测独立页逻辑 */
let benchAbort=null;
let lastReportMd='';
const apiBase = location.pathname.startsWith('/console') ? '/console' : '';

// 主题切换（独立页自带，与看板页一致，写 cookie）
function toggleTheme(){
  const root=document.documentElement;
  const next=root.getAttribute('data-theme')==='dark'?'light':'dark';
  root.setAttribute('data-theme',next);
  document.cookie=`scheduler-theme=${next};path=/;max-age=${30*24*3600}`;
  updateThemeLabel();
}
function updateThemeLabel(){
  const dark=document.documentElement.getAttribute('data-theme')==='dark';
  document.getElementById('btn-theme-label').textContent=dark?'浅色':'深色';
  document.getElementById('btn-theme').title=dark?'切换到浅色模式':'切换到深色模式';
}

function esc(s){return String(s).replace(/[&<>"']/g,m=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[m]))}
function card(label,value,color){
  return `<div class="metric-card"><div class="m-label">${label}</div><div class="m-value ${color}">${value}</div></div>`;
}

document.addEventListener('DOMContentLoaded',()=>{
  updateThemeLabel();
  initBenchCases();
  loadBenchServices();
  loadLatestReportSummary();
});

let allServicesCache=[];
async function loadBenchServices(){
  try{
    const r=await fetch(`${apiBase}/api/scheduler/services`);
    const svcs=await r.json();
    allServicesCache=svcs;
    const sel=document.getElementById('bench-service');
    sel.innerHTML='<option value="">-- 选择服务 --</option>'+svcs.map(s=>
      `<option value="${s.name}">${s.name}${s.mockEnabled?' ✓mock':''}</option>`
    ).join('');
    sel.addEventListener('change',onBenchServiceChange);
    onBenchServiceChange();
  }catch(e){console.error(e)}
}
function onBenchServiceChange(){
  const name=document.getElementById('bench-service').value;
  const status=document.getElementById('bench-mock-status');
  const runBtn=document.getElementById('btn-bench-run');
  if(!name){
    status.className='bench-mock-status';status.style.display='none';status.textContent='';
    runBtn.disabled=true;
    return;
  }
  const svc=allServicesCache.find(s=>s.name===name);
  const enabled=svc?svc.mockEnabled:false;
  if(enabled){
    status.className='bench-mock-status ok';
    status.textContent='✓ 该服务已启用 mock，可正常压测';
    runBtn.disabled=false;
  }else{
    status.className='bench-mock-status err';
    status.textContent='✗ 该服务未启用 mock：业务方需在 UseScheduler(options.MockEnabled=true) 开启后（升级最新包并重启）才可压测';
    runBtn.disabled=true;
  }
}
async function loadLatestReportSummary(){
  try{
    const r=await fetch(`${apiBase}/api/benchmark/report`);
    const data=await r.json();
    if(data && data.markdown){
      lastReportMd=data.markdown;
      renderReportIntro(data.markdown);
    }
  }catch(e){}
}
/* 报告简介卡：从 Markdown 提取关键摘要，渲染到统计卡上方 */
function renderReportIntro(md){
  const box=document.getElementById('report-intro');
  if(!box) return;
  // 解析 Markdown 摘要：标题、时间、用例数、膨胀结论
  const timeMatch=md.match(/\*\*时间\*\*：([^\n]+)/);
  const svcMatch=md.match(/\*\*目标服务\*\*：`([^`]+)`/);
  const caseMatch=md.match(/\*\*用例数\*\*：(\d+)/);
  const inflated=md.match(/\*\*严重膨胀\*\*/);
  box.style.display='block';
  box.innerHTML=`
    <div class="ri-row">
      <span class="ri-label">目标服务</span><b>${esc(svcMatch?svcMatch[1]:'-')}</b>
      <span class="ri-label">压测时间</span><b>${esc(timeMatch?timeMatch[1]:'-')}</b>
      <span class="ri-label">用例数</span><b>${caseMatch?caseMatch[1]:'-'}</b>
      <span class="ri-label">耗时膨胀</span><b class="${inflated?'ri-bad':''}">${inflated?'检测到严重膨胀':'未见严重膨胀'}</b>
      <button class="btn btn-sm" onclick="openReport()" title="查看完整 Markdown 报告">查看完整报告</button>
    </div>`;
}
/* 完整报告：弹窗渲染 Markdown */
function openReport(){
  const popup=document.getElementById('report-popup');
  const body=document.getElementById('report-body');
  if(!lastReportMd){alert('暂无报告，请先执行一轮压测');return}
  popup.style.display='flex';
  body.innerHTML=window.marked?marked.parse(lastReportMd):'<pre>'+esc(lastReportMd)+'</pre>';
}
function closeReport(){document.getElementById('report-popup').style.display='none'}
function copyReport(){
  if(!lastReportMd){alert('暂无报告可复制');return}
  navigator.clipboard.writeText(lastReportMd).then(()=>alert('Markdown 已复制到剪贴板')).catch(()=>{alert('复制失败，请手动选择文本复制')});
}

async function runBench(){
  const service=document.getElementById('bench-service').value;
  const baseUrl=document.getElementById('bench-baseurl').value.trim();
  const cases=collectBenchCases();
  if(!service){alert('请先选择目标服务');return}
  if(!baseUrl){alert('请填写调度器入口地址');return}
  if(!cases.length){alert('请至少添加一个 mock 用例');return}

  // 校验每个用例的并发/总数合法
  const badCase=cases.find(c=>c.concurrency<1||c.concurrency>200||c.total<1);
  if(badCase){alert(`用例「${badCase.name}」的并发/总请求数不合法`);return}

  const runBtn=document.getElementById('btn-bench-run');
  const cancelBtn=document.getElementById('btn-bench-cancel');
  const tip=document.getElementById('bench-tip');
  runBtn.disabled=true;cancelBtn.style.display='';
  caseResults=[];
  document.getElementById('bench-results').innerHTML='';
  document.getElementById('results-table').style.display='none';
  document.getElementById('bench-empty').style.display='';

  // 新一轮压测：清空后端会话累积
  try{await fetch(`${apiBase}/api/benchmark/session/start`,{method:'POST'})}catch(e){}

  benchAbort=new AbortController();
  const tm=setTimeout(()=>benchAbort.abort(),31*60*1000);
  try{
    for(let i=0;i<cases.length;i++){
      if(benchAbort.signal.aborted){tip.textContent='已中断';break}
      const c=cases[i];
      tip.textContent=`压测中 [${i+1}/${cases.length}] ${c.name} …`;
      const payload={baseUrl,service,path:'/__mock',concurrency:c.concurrency,total:c.total,caseName:c.name,
        delay:c.delay,mode:c.mode,success:c.success,memory:c.memory,memoryTtl:60};
      // 启动任务：立即返回 runId（长用例在后台跑，不再长阻塞被网关掐断成 504）
      const r=await fetch(`${apiBase}/api/benchmark/run`,{
        method:'POST',
        headers:{'Content-Type':'application/json'},
        body:JSON.stringify(payload),
        signal:benchAbort.signal
      });
      if(!r.ok){
        const err=await r.json().catch(()=>({error:r.statusText}));
        appendCaseResult(c,{error:err.error||r.status});
        continue;
      }
      const {runId}=await r.json();
      // 轮询任务状态直到 done/error
      const res=await pollBenchRun(runId,c,tip,benchAbort.signal);
      if(res===null){tip.textContent='已取消';break}
      appendCaseResult(c,res);
    }
    if(!benchAbort.signal.aborted) tip.textContent='完成';
  }catch(e){
    if(e.name==='AbortError') tip.textContent='已取消';
    else tip.textContent='压测异常：'+(e.message||e);
  }finally{
    clearTimeout(tm);
    benchAbort=null;
    runBtn.disabled=false;
    cancelBtn.style.display='none';
  }
  // 跑完自动生成报告并更新简介卡
  try{
    const rr=await fetch(`${apiBase}/api/benchmark/report`,{
      method:'POST',
      headers:{'Content-Type':'application/json'},
      body:JSON.stringify({service,baseUrl})
    });
    if(rr.ok){
      const report=await rr.json();
      if(report && report.markdown){
        lastReportMd=report.markdown;
        renderReportIntro(report.markdown);
        tip.textContent='完成 · 报告已生成';
      }
    }
  }catch(e){}
}
/* 轮询压测任务：返回聚合结果对象；被取消返回 null；任务出错返回 {error} */
async function pollBenchRun(runId,c,tip,signal){
  let elapsed=0;
  while(true){
    if(signal.aborted){
      try{await fetch(`${apiBase}/api/benchmark/run/${runId}/cancel`,{method:'POST'})}catch(e){}
      return null;
    }
    await new Promise(r=>setTimeout(r,1000));
    elapsed++;
    let s;
    try{
      const r=await fetch(`${apiBase}/api/benchmark/run/${runId}`,{signal});
      if(!r.ok){return {error:`任务查询失败（${r.status}）`}}
      s=await r.json();
    }catch(e){
      if(e.name==='AbortError')return null;
      return {error:'任务查询异常：'+(e.message||e)};
    }
    if(s.status==='done')return s.result;
    if(s.status==='error')return {error:s.error||'压测执行失败'};
    // running：刷新提示，让用户看到用例仍在跑
    if(elapsed%5===0) tip.textContent=`压测中 ${c.name} … ${elapsed}s`;
  }
}
function cancelBench(){
  if(benchAbort) benchAbort.abort();
}

/* 用例：表格行渲染（一行一个，清晰明了） */
function collectBenchCases(){
  return [...document.querySelectorAll('#bench-cases tr')].map(tr=>({
    name:tr.querySelector('.case-name').value.trim()||'未命名用例',
    delay:parseInt(tr.querySelector('.case-delay').value)||0,
    mode:tr.querySelector('.case-mode').value,
    success:tr.querySelector('.case-success').value==='true',
    memory:parseInt(tr.querySelector('.case-memory').value)||0,
    concurrency:parseInt(tr.querySelector('.case-concurrency').value)||10,
    total:parseInt(tr.querySelector('.case-total').value)||100
  })).filter(c=>c.name);
}
function benchCaseRow(c){
  return `<tr>
    <td class="c-name"><input type="text" class="case-name" value="${esc(c.name)}" placeholder="用例名" /></td>
    <td class="c-num"><input type="number" min="0" class="case-delay" value="${c.delay}" title="延迟时间（秒）" /></td>
    <td class="c-md"><select class="case-mode" title="延迟类型：模拟=本地 Task.Delay 空等；网络=真发一次外部 HTTP 请求模拟真实慢连接">
      <option value="delay"${c.mode==='delay'?' selected':''}>模拟</option>
      <option value="http"${c.mode==='http'?' selected':''}>网络</option>
    </select></td>
    <td class="c-md c-assert"><select class="case-success" title="断言：期望请求成功 / 期望请求失败（用于验证降级等场景）">
      <option value="true"${c.success?' selected':''}>期望成功</option>
      <option value="false"${!c.success?' selected':''}>期望失败</option>
    </select></td>
    <td class="c-num"><input type="number" min="1" max="200" class="case-concurrency" value="${c.concurrency||10}" /></td>
    <td class="c-num"><input type="number" min="1" class="case-total" value="${c.total||100}" /></td>
    <td class="c-num"><input type="number" min="0" class="case-memory" value="${c.memory}" /></td>
    <td class="c-act"><button class="case-del" onclick="this.closest('tr').remove()" title="删除用例">✕</button></td>
  </tr>`;
}
const defaultBenchCases=[
  {name:'正常-即时成功',delay:0,mode:'delay',success:true,memory:0,concurrency:10,total:100},
  {name:'慢-1秒成功',delay:1,mode:'delay',success:true,memory:0,concurrency:10,total:100},
  {name:'慢-5秒成功',delay:5,mode:'delay',success:true,memory:0,concurrency:10,total:100},
  {name:'慢-5秒成功(真实http)',delay:5,mode:'http',success:true,memory:0,concurrency:5,total:50},
  {name:'慢-30秒成功',delay:30,mode:'delay',success:true,memory:0,concurrency:5,total:50},
  {name:'慢-60秒成功',delay:60,mode:'delay',success:true,memory:0,concurrency:5,total:50},
  {name:'失败-触发降级',delay:0,mode:'delay',success:false,memory:0,concurrency:10,total:30},
  // 内存用例：mock 每请求各分配 memory MB，瞬时峰值 ≈ 并发 × memory（与 total 无关），
  // 默认 4×32 / 4×64 → 峰值 128MB / 256MB，对 512M Pod 安全；memoryTtl=60s 贴近真实释放节奏
  {name:'高内存-32MB',delay:0,mode:'delay',success:true,memory:32,concurrency:4,total:30},
  {name:'高内存-64MB',delay:0,mode:'delay',success:true,memory:64,concurrency:4,total:30},
];
function addBenchCase(c){
  const box=document.getElementById('bench-cases');
  box.insertAdjacentHTML('beforeend',benchCaseRow(c||{name:'',delay:0,mode:'delay',success:true,memory:0,concurrency:10,total:100}));
}
function initBenchCases(){
  const box=document.getElementById('bench-cases');
  box.innerHTML=defaultBenchCases.map(benchCaseRow).join('');
}

/* 结果：写入结果总表一行；点"详情"弹窗看指标卡 + 状态码 */
let caseResults=[]; // 本轮各用例结果（供详情弹窗）
/* 成功率口径与后端一致：成功 /（成功 + 失败）。不能用 completed 作分母——它只含收到响应的请求，会把 404 当成成功。 */
function calcSuccessRate(res){
  const attempted=(res.successCount||0)+(res.errors||0);
  return attempted>0 ? (res.successCount/attempted)*100 : 0;
}
function appendCaseResult(c,res){
  const tbody=document.getElementById('bench-results');
  const table=document.getElementById('results-table');
  const empty=document.getElementById('bench-empty');
  if(empty) empty.style.display='none';
  if(table) table.style.display='';
  const idx=caseResults.length;
  caseResults.push({c,res});

  if(res.error!==undefined){
    tbody.insertAdjacentHTML('beforeend',`<tr class="r-row r-error">
      <td class="r-name">${esc(c.name)}</td>
      <td class="r-num">未通过</td>
      <td colspan="11" style="color:#dc2626">压测失败：${esc(res.error)}</td>
      <td class="r-act"></td>
    </tr>`);
    return;
  }
  const successRate=calcSuccessRate(res);
  const designMs=c.delay*1000;
  const inflate=designMs>0?(res.avgMs/designMs):null;
  const inflateCls=inflate&&inflate>=3?'bad':inflate&&inflate>=1.5?'warn':'';
  const passed=caseVerdict(c,res);
  tbody.insertAdjacentHTML('beforeend',`<tr class="r-row">
    <td class="r-name" title="${esc(caseTag(c))}">${esc(c.name)}</td>
    <td class="r-num ${passed?'r-pass':'r-bad'}">${passed?'通过':'未通过'}</td>
    <td class="r-num">${c.concurrency}</td>
    <td class="r-num">${res.completed}</td>
    <td class="r-num ${res.errors>0?'r-warn':''}">${res.successCount}</td>
    <td class="r-num">${res.rps}</td>
    <td class="r-num">${res.avgMs} ms</td>
    <td class="r-num">${res.p95Ms} ms</td>
    <td class="r-num">${res.avgLatencyMs} ms</td>
    <td class="r-num">${res.avgProcMs} ms</td>
    <td class="r-num r-${inflateCls}">${inflate?inflate.toFixed(2)+'x':'-'}</td>
    <td class="r-num ${successRate<90?'r-bad':''}">${successRate.toFixed(1)}%</td>
    <td class="r-num ${res.errors>0?'r-bad':''}">${res.errors}</td>
    <td class="r-act"><button class="btn btn-xs" onclick="showCaseDetail(${idx})">详情</button></td>
  </tr>`);
}
/* 用例结论：预期结果（断言）与实际是否一致。期望成功=须全部成功；期望失败=须全部失败。
   注意与"请求结果"区分——期望失败的用例，请求全失败恰恰是断言兑现、用例通过。 */
function caseVerdict(c,res){
  const ok=res.errors||0, succ=res.successCount||0;
  if(c.success) return succ>0 && ok===0;
  return succ===0 && ok>0;
}
/* 用例详情弹窗：指标卡 + 状态码分布 */
function showCaseDetail(idx){
  const item=caseResults[idx];
  if(!item) return;
  const {c,res}=item;
  document.getElementById('detail-title-pop').textContent=`用例详情 · ${c.name}`;
  const body=document.getElementById('detail-body');
  if(res.error!==undefined){
    body.innerHTML=`<div class="cr-tag">${esc(caseTag(c))}</div><p style="color:#dc2626;margin-top:10px">压测失败：${esc(res.error)}</p>`;
    document.getElementById('detail-popup').style.display='flex';
    return;
  }
  const successRate=calcSuccessRate(res);
  const designMs=c.delay*1000;
  const inflate=designMs>0?(res.avgMs/designMs):null;
  const passed=caseVerdict(c,res);
  const metrics=[
    card('完成请求数',res.completed,res.errors>0?'warn':'good'),
    card('请求成功数',res.successCount,res.errors>0?'warn':'good'),
    card('吞吐 (RPS)',res.rps,'good'),
    card('平均总耗时',res.avgMs+' ms',res.avgMs>1000?'warn':'good'),
    card('P50 耗时',res.p50Ms+' ms',''),
    card('P95 耗时',res.p95Ms+' ms',res.p95Ms>1000?'warn':''),
    card('P99 耗时',res.p99Ms+' ms',res.p99Ms>1000?'warn':''),
    card('错误数',res.errors,res.errors>0?'bad':'good'),
    card('转发延迟(avg)',res.avgLatencyMs+' ms',res.avgLatencyMs>500?'warn':''),
    card('Pod处理(avg)',res.avgProcMs+' ms',''),
    card('膨胀倍数',inflate?inflate.toFixed(2)+'x':'-',inflate&&inflate>=3?'bad':inflate&&inflate>=1.5?'warn':''),
    card('请求成功率',successRate.toFixed(1)+'%',successRate<90?'bad':'good'),
  ].join('');
  const dist=res.statusDist||{};
  const codes=Object.keys(dist).sort((a,b)=>a-b);
  const total=res.completed||1;
  const statusHtml=codes.length===0
    ? '<span class="sc-chip sc-other">无有效响应</span>'
    : codes.map(code=>{
        const cls=(code.startsWith('2'))?'sc-2xx':(code.startsWith('5'))?'sc-5xx':(code.startsWith('4'))?'sc-4xx':'sc-other';
        return `<span class="sc-chip ${cls}">${code} · ${dist[code]}（${Math.round(dist[code]/total*100)}%）</span>`;
      }).join('');
  const verdictText=passed?'通过':'未通过';
  const expect=c.success?'期望请求成功':'期望请求失败';
  body.innerHTML=`
    <div class="case-verdict ${passed?'cv-pass':'cv-fail'}" style="margin-bottom:10px">用例结论：<b>${verdictText}</b> <span class="cv-sub">（断言：${expect}）</span></div>
    <div class="cr-tag" style="margin-bottom:12px">${esc(caseTag(c))}</div>
    <div class="bench-metrics">${metrics}</div>
    <div class="case-status"><span class="cs-label">状态码</span>${statusHtml}</div>`;
  document.getElementById('detail-popup').style.display='flex';
}
function closeDetail(){document.getElementById('detail-popup').style.display='none'}
function caseTag(c){
  const parts=[];
  parts.push(c.delay>0?`延迟=${c.delay}s`:'即时');
  parts.push(c.mode==='http'?'网络': '模拟');
  parts.push(c.success?'期望成功':'期望失败');
  if(c.memory>0) parts.push(`${c.memory}MB`);
  return parts.join(' · ');
}