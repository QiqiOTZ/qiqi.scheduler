let allServices=[],selectedService=null,allPods=[],currentFilter='all',sortField='score',sortAsc=true;
let refreshTimer=null,paused=false,procChart=null,netChart=null,countdownTimer=null,successChart=null,rpsChart=null,slowChart=null;
let filteredPods=[],pageSize=20,page=1,lastStatsSvc=null,lastStatsPod=null,drillPod=null;
let podShareImbalanced=false; // 由 Pod 负载占比接口回填，供告警条与面板统一口径
let podShareExpanded=false;   // Pod 占比条是否展开全部（默认仅 Top 20）
// 兼容两种部署形态：独立部署（根路径，前缀为空）或挂在调度器域名 /console 下（前缀=/console）
const apiBase = location.pathname.startsWith('/console') ? '/console' : '';

// 左侧业务系统导航折叠/展开
function toggleSidebar(){
  const sidebar=document.getElementById('sidebar');
  const toggle=document.getElementById('sidebar-toggle');
  sidebar.classList.toggle('collapsed');
  toggle.textContent=sidebar.classList.contains('collapsed')?'»':'«';
  toggle.title=sidebar.classList.contains('collapsed')?'展开侧栏':'折叠侧栏';
}
// 夜间/浅色主题切换：手动选择写 cookie（30 天），跟随/覆盖系统偏好
function toggleTheme(){
  const root=document.documentElement;
  const next=root.getAttribute('data-theme')==='dark'?'light':'dark';
  root.setAttribute('data-theme',next);
  document.cookie=`scheduler-theme=${next};path=/;max-age=${30*24*3600}`;
  updateThemeLabel();
  // 图表颜色随主题刷新
  setTimeout(()=>{if(rpsChart)rpsChart.update();if(slowChart)slowChart.update();if(procChart)procChart.update();if(netChart)netChart.update();if(successChart)successChart.update();if(healthChart)healthChart.update()},50);
}
function updateThemeLabel(){
  const dark=document.documentElement.getAttribute('data-theme')==='dark';
  document.getElementById('btn-theme-label').textContent=dark?'浅色':'深色';
  document.getElementById('btn-theme').title=dark?'切换到浅色模式':'切换到深色模式';
}
updateThemeLabel();

// 通用悬浮说明气泡：委托 .ii-tip 的 mouseenter/leave，固定定位、hover 即时显示
(function(){
  const tip=document.getElementById('g-tip');
  if(!tip) return;
  document.addEventListener('mouseover',e=>{
    const el=e.target.closest&&e.target.closest('.ii-tip');
    if(!el) return;
    const text=el.getAttribute('data-tip');
    if(!text) return;
    tip.textContent=text;
    tip.style.display='block';
    const r=el.getBoundingClientRect();
    // 默认显示在图标下方，超出视口则上移/左移收敛
    let top=r.bottom+8, left=r.left+r.width/2-tip.offsetWidth/2;
    left=Math.min(Math.max(8,left),window.innerWidth-tip.offsetWidth-8);
    if(top+tip.offsetHeight>window.innerHeight-8) top=r.top-tip.offsetHeight-8;
    tip.style.top=top+'px';
    tip.style.left=left+'px';
  });
  document.addEventListener('mouseout',e=>{
    const el=e.target.closest&&e.target.closest('.ii-tip');
    if(el) tip.style.display='none';
  });
})();

async function refreshAll(){
  await Promise.all([loadServices(),loadSelf()]);
  if(selectedService) await loadPods(selectedService);
}
async function loadServices(){
  try{
    const r=await fetch(`${apiBase}/api/scheduler/services`);
    allServices=await r.json();
    renderServices();
  }catch(e){console.error(e)}
}
function renderServices(){
  const g=document.getElementById('service-list');
  g.innerHTML=allServices.map(s=>`<div class="service-item${selectedService===s.name?' selected':''}" onclick="selectService('${s.name}')">
    <div class="s-row">
      <span class="s-name">${s.name}</span>
    </div>
    <div class="s-counts">
      <span title="存活"><i class="mini-dot dot-green"></i><b style="color:#16a34a">${s.aliveCount}</b> 存活</span>
      ${s.degradedCount>0?`<span title="已降级"><i class="mini-dot dot-yellow"></i><b style="color:#eab308">${s.degradedCount}</b> 已降级</span>`:''}
      ${s.overloadedCount>0?`<span title="过载"><i class="mini-dot dot-orange"></i><b style="color:#ea580c">${s.overloadedCount}</b> 过载</span>`:''}
      <span title="已死">${s.deadCount>0?`<i class="mini-dot dot-red"></i><b style="color:#dc2626">${s.deadCount}</b> 已死`:''}</span>
      ${s.newPodCount>0?`<span title="新上线"><i class="mini-dot dot-orange"></i><b style="color:#ea580c">${s.newPodCount}</b> 新上线</span>`:''}
    </div>
  </div>`).join('')||'<p style="color:#9ca3af;font-size:13px;padding:8px 12px">暂无服务</p>';
  // 折叠态缩略图标：取服务名首字符（大写）作为当前服务标记
  const mini=document.getElementById('sidebar-mini');
  mini.innerHTML=allServices.map(s=>{
    const letter=(s.name[0]||'?').toUpperCase();
    return `<div class="mini-item${selectedService===s.name?' selected':''}" onclick="selectService('${s.name}')" title="${s.name}">${letter}</div>`;
  }).join('');
}
async function selectService(name){
  selectedService=name;
  podShareExpanded=false; // 切换服务时重置占比条展开状态
  renderServices();
  document.getElementById('main-empty').style.display='none';
  document.getElementById('main-content').style.display='flex';
  document.getElementById('detail-title').textContent=`${name} · Pod 明细`;
  await loadPods(name);
}
async function loadPods(svc){
  try{
    const r=await fetch(`${apiBase}/api/scheduler/services/${svc}/pods`);
    allPods=await r.json();
    renderFilterCounts();
    renderDegradePanel();
    renderAlerts();
    applyFilterAndSort();
    await loadStats(svc);
  }catch(e){console.error(e)}
}
function drillToPod(member){
  drillPod=member;
  renderDrillTag();
  applyFilterAndSort();
  loadStats(selectedService);
}
function clearDrill(){
  drillPod=null;
  renderDrillTag();
  applyFilterAndSort();
  loadStats(selectedService);
}
function renderDrillTag(){
  const tag=document.getElementById('drill-tag');
  if(drillPod){
    tag.style.display='inline-flex';
    tag.innerHTML=`正在查看 <b class="dg-member">${drillPod}</b> 的统计 <button onclick="clearDrill()" title="返回服务汇总">✕</button>`;
  }else{
    tag.style.display='none';
  }
}
function renderDegradePanel(){
  const panel=document.getElementById('degrade-panel');
  const body=document.getElementById('degrade-body');
  const degraded=allPods.filter(p=>p.degradedFailCount&&p.degradedFailCount>=3&&p.degradedUntil);
  if(!degraded.length){panel.style.display='none';return}
  panel.style.display='';
  body.innerHTML=degraded.map(p=>{
    const remain=Math.max(0,(new Date(p.degradedUntil).getTime()-Date.now())/1000);
    const remainTxt=remain<=0?'待恢复':`${Math.ceil(remain)}s 后恢复`;
    return `<div class="degrade-item">
      <span class="dg-member">${p.member}</span>
      <span class="dg-badge">连败 ${p.degradedFailCount} 次</span>
      <span class="dg-remain">${remainTxt}</span>
    </div>`;
  }).join('');
}
function renderFilterCounts(){
  const alive=allPods.filter(p=>p.status!=='dead').length;
  const dead=allPods.filter(p=>p.status==='dead').length;
  const degraded=allPods.filter(p=>p.degradedFailCount&&p.degradedFailCount>=3).length;
  const overloaded=allPods.filter(p=>p.overloaded).length;
  const blocked=allPods.filter(p=>p.blocked).length;
  const fresh=allPods.filter(p=>p.status!=='dead'&&aliveMinutes(p.firstSeenAt)<2).length;
  document.getElementById('count-all').textContent=allPods.length;
  document.getElementById('count-alive').textContent=alive;
  document.getElementById('count-dead').textContent=dead;
  document.getElementById('count-degraded').textContent=degraded;
  document.getElementById('count-overloaded').textContent=overloaded;
  document.getElementById('count-blocked').textContent=blocked;
  document.getElementById('count-new').textContent=fresh;
}
/* 警告汇总（状态型）：聚合当前异常，点击可跳转过滤到对应 Pod */
function renderAlerts(){
  const box=document.getElementById('alert-summary');
  const alive=allPods.filter(p=>p.status!=='dead');
  const dead=allPods.filter(p=>p.status==='dead');
  const degraded=allPods.filter(p=>p.degradedFailCount&&p.degradedFailCount>=3);
  const overloaded=allPods.filter(p=>p.overloaded);
  const blocked=allPods.filter(p=>p.blocked);

  // 全部过载兜底：存活 Pod 全部处于过载（调度器会兜底放行，提示扩容）
  const allOverload=alive.length>0 && alive.every(p=>p.overloaded);
  // 负载失衡：与 Pod 负载占比面板同口径（由 podshare 接口回填，最高占比/均值 ≥ 2x）
  const imbalanced=podShareImbalanced;

  const chips=[];
  if(allOverload) chips.push(`<span class="al-chip al-red" onclick="filterTo('overloaded')" title="存活 Pod 全部过载，调度器已兜底放行，建议扩容">⛔ 全部过载兜底中（${alive.length}）</span>`);
  if(degraded.length) chips.push(`<span class="al-chip al-red" onclick="filterTo('degraded')" title="连败降级的 Pod，30s 后自动恢复">🔻 ${degraded.length} 个降级</span>`);
  if(dead.length) chips.push(`<span class="al-chip al-gray" onclick="filterTo('dead')" title="心跳过期的死 Pod，将由清扫器移除">💀 ${dead.length} 个已死</span>`);
  if(blocked.length) chips.push(`<span class="al-chip al-purple" onclick="filterTo('blocked')" title="被手动屏蔽的 Pod（操作列可恢复）">🚫 ${blocked.length} 个已屏蔽</span>`);
  if(imbalanced) chips.push(`<span class="al-chip al-yellow" onclick="scrollToPodShare()" title="各 Pod 流量占比失衡（最高占比 ≥ 均值 2 倍），点击查看负载占比">⚖ 负载分布失衡</span>`);

  if(!chips.length){box.style.display='none';box.innerHTML='';return}
  box.style.display='flex';
  box.innerHTML=`<b class="al-title">⚠ ${chips.length} 项异常</b>`+chips.join('');
}
/* 点击告警：按状态过滤 Pod 列表 */
function filterTo(filter){
  const btn=document.querySelector(`.filter-btn[data-filter="${filter}"]`);
  if(btn){btn.click();}
}
/* 点击失衡告警：滚动/高亮到 Pod 负载占比面板 */
function scrollToPodShare(){
  const panel=document.getElementById('panel-podshare');
  if(!panel) return;
  panel.scrollIntoView({behavior:'smooth',block:'nearest'});
  panel.classList.add('flash');
  setTimeout(()=>panel.classList.remove('flash'),1200);
}
function applyFilterAndSort(){
  let pods=[...allPods];
  if(currentFilter==='alive') pods=pods.filter(p=>p.status!=='dead');
  else if(currentFilter==='dead') pods=pods.filter(p=>p.status==='dead');
  else if(currentFilter==='degraded') pods=pods.filter(p=>p.degradedFailCount&&p.degradedFailCount>=3);
  else if(currentFilter==='overloaded') pods=pods.filter(p=>p.overloaded);
  else if(currentFilter==='blocked') pods=pods.filter(p=>p.blocked);
  else if(currentFilter==='new') pods=pods.filter(p=>p.status!=='dead'&&aliveMinutes(p.firstSeenAt)<2);
  pods.sort((a,b)=>{
    let va=getSortVal(a),vb=getSortVal(b);
    if(typeof va==='string') va=va.toLowerCase(),vb=vb.toLowerCase();
    if(va<vb) return sortAsc?-1:1;
    if(va>vb) return sortAsc?1:-1;
    return 0;
  });
  filteredPods=pods;
  page=1;
  renderSortIndicator();
  renderPage();
  renderPagination();
  startCountdown();
}
function renderSortIndicator(){
  document.querySelectorAll('#pod-table th[data-sort]').forEach(th=>{
    const f=th.dataset.sort;
    const arrow=th.querySelector('.sort-arrow');
    if(f===sortField){
      if(!arrow) th.insertAdjacentHTML('beforeend','<span class="sort-arrow"></span>');
      th.querySelector('.sort-arrow').textContent=sortAsc?'▲':'▼';
    }else if(arrow){
      arrow.remove();
    }
  });
}
function renderPage(){
  const start=(page-1)*pageSize;
  const pagePods=filteredPods.slice(start,start+pageSize);
  renderTable(pagePods);
}
function renderPagination(){
  const totalPages=Math.max(1,Math.ceil(filteredPods.length/pageSize));
  const el=document.getElementById('pagination');
  // 单页时整条隐藏：否则空内容仍保留 border-top，卡片底部会多出一条线
  if(totalPages<=1){el.innerHTML='';el.style.display='none';return}
  el.style.display='flex';
  let html=`<span class="page-info">共 ${filteredPods.length} 个 · 第 ${page}/${totalPages} 页</span>`;
  html+=`<button class="page-btn" ${page===1?'disabled':''} onclick="gotoPage(${page-1})">‹</button>`;
  for(let i=1;i<=totalPages;i++){
    if(totalPages>9&&i>2&&i<totalPages-1&&Math.abs(i-page)>1){continue}
    if(totalPages>9&&i>2&&i<totalPages-1){html+=`<span style="color:#9ca3af">…</span>`;continue}
    html+=`<button class="page-btn ${i===page?'active':''}" onclick="gotoPage(${i})">${i}</button>`;
  }
  html+=`<button class="page-btn" ${page===totalPages?'disabled':''} onclick="gotoPage(${page+1})">›</button>`;
  el.innerHTML=html;
}
function gotoPage(p){
  const totalPages=Math.max(1,Math.ceil(filteredPods.length/pageSize));
  if(p<1||p>totalPages)return;
  page=p;
  renderPage();
  renderPagination();
  startCountdown();
}
function getSortVal(p){
  switch(sortField){
    case 'member': return p.member;
    case 'score': return p.score;
    case 'cpu': return p.snapshot?.cpuUsage??0;
    case 'memory': return p.snapshot?.memoryUsage??0;
    case 'pending': return p.snapshot?.pendingWorkItemCount??0;
    case 'inflight': return p.snapshot?.inFlightRequestCount??0;
    case 'ttl': return p.heartbeatTtlSeconds??0;
    case 'alive': return p.firstSeenAt?new Date(p.firstSeenAt).getTime():0;
    case 'status': return p.status;
    default: return 0;
  }
}
function renderTable(pods){
  const tbody=document.querySelector('#pod-table tbody');
  tbody.innerHTML=pods.map(p=>{
    const cpu=p.snapshot?.cpuUsage??0,mem=p.snapshot?.memoryUsage??0;
    const isDead=p.status==='dead',isWarn=p.status==='warning',isDeg=p.degradedFailCount>=3;
    const isOvl=!!p.overloaded,isBlk=!!p.blocked;
    let rowClass='';
    if(isDead) rowClass='row-dead';
    else if(isBlk) rowClass='row-blocked';
    else if(isDeg) rowClass='row-degraded';
    else if(isOvl) rowClass='row-overloaded';
    else if(isWarn) rowClass='row-warning';
    const ttl=p.heartbeatTtlSeconds??0;
    const ttlColor=ttl<=0?'#ef4444':ttl<5?'#eab308':'#22c55e';
    let statusBadge='';
    if(isDead) statusBadge='<span class="badge badge-red">已死</span>';
    else if(isBlk) statusBadge='<span class="badge badge-purple">已屏蔽</span>';
    else if(isDeg) statusBadge=`<span class="badge badge-red">已降级</span><br><span style="font-size:11px;color:#ef4444">连败${p.degradedFailCount}次</span>`;
    else if(isOvl) statusBadge='<span class="badge badge-orange">过载</span>';
    else if(isWarn) statusBadge='<span class="badge badge-yellow">心跳快到期</span>';
    else{
      const alive=aliveMinutes(p.firstSeenAt);
      statusBadge=alive<2?`<span class="badge badge-orange">新上线</span>`:'<span class="badge badge-green">存活</span>';
    }
    // 操作列：屏蔽/恢复（人对调度的人为干预）
    const blockBtn=isBlk
      ? `<button class="btn btn-xs" onclick="event.stopPropagation();toggleBlock('${p.member}',false)" title="恢复该 Pod 接单">恢复</button>`
      : `<button class="btn btn-xs btn-warn" onclick="event.stopPropagation();toggleBlock('${p.member}',true)" title="屏蔽该 Pod（暂停派发新流量）">屏蔽</button>`;
    return `<tr class="${rowClass}${drillPod===p.member?' row-selected':''}" onclick="drillToPod('${p.member}')" title="点击查看该 Pod 的图表统计">
      <td><span class="pod-cell">${p.member}<button class="act-btn snap-btn" onclick="event.stopPropagation();showSnapshot('${p.member}')" title="查看原始快照">📄</button></span></td>
      <td>${p.score.toFixed(1)}</td>
      <td>${barHtml(cpu)}</td>
      <td>${barHtml(mem)}</td>
      <td>${p.snapshot?.pendingWorkItemCount??'-'}</td>
      <td>${p.snapshot?.inFlightRequestCount??'-'}</td>
      <td><span style="color:${ttlColor};font-weight:600" class="ttl-cell" data-ttl="${ttl}" data-start="${Date.now()}">${ttl>0?ttl.toFixed(0)+'s':'-'}</span></td>
      <td>${p.firstSeenAt?formatAlive(p.firstSeenAt):'-'}</td>
      <td>${statusBadge}</td>
      <td class="row-actions">${blockBtn}</td>
    </tr>`;
  }).join('');
}
/* 屏蔽/恢复 Pod：二次确认后调用接口，成功即刷新 */
async function toggleBlock(member, block){
  const action=block?'屏蔽':'恢复';
  const msg=block
    ? `屏蔽后调度器将暂停向该 Pod 派发新流量，直到手动恢复。`
    : `将立即恢复该 Pod 接单。`;
  const ok=await confirmDialog({
    title:`${action} Pod`,
    target:member,
    message:msg,
    confirmText:action,
    danger:block
  });
  if(!ok) return;
  try{
    const url=`${apiBase}/api/scheduler/services/${selectedService}/pods/${encodeURIComponent(member)}/block`;
    const r=await fetch(url,{method:block?'POST':'DELETE'});
    if(!r.ok) throw new Error('HTTP '+r.status);
    await loadPods(selectedService);
  }catch(e){
    await alertDialog({title:`${action}失败`,message:e.message||String(e),danger:true});
  }
}
/* 自绘确认弹窗（替代原生 confirm），返回 Promise<boolean> */
function confirmDialog({title,target,message,confirmText='确定',cancelText='取消',danger=false}){
  return new Promise(resolve=>{
    const mask=document.createElement('div');
    mask.className='ui-modal-mask';
    mask.innerHTML=`<div class="ui-modal" role="dialog" aria-modal="true">
      <div class="ui-modal-title">${esc(title)}</div>
      ${target?`<div class="ui-modal-target">${esc(target)}</div>`:''}
      <div class="ui-modal-msg">${esc(message)}</div>
      <div class="ui-modal-actions">
        <button class="btn btn-sm" data-act="cancel">${esc(cancelText)}</button>
        <button class="btn btn-sm ${danger?'btn-danger':'btn-primary'}" data-act="ok">${esc(confirmText)}</button>
      </div>
    </div>`;
    document.body.appendChild(mask);
    const close=(v)=>{mask.remove();resolve(v)};
    mask.querySelector('[data-act=cancel]').onclick=()=>close(false);
    mask.querySelector('[data-act=ok]').onclick=()=>close(true);
    mask.addEventListener('click',e=>{if(e.target===mask)close(false)});
    document.addEventListener('keydown',function onKey(e){
      if(e.key==='Escape'){close(false);document.removeEventListener('keydown',onKey)}
    });
    mask.querySelector('[data-act=ok]').focus();
  });
}
/* 自绘提示弹窗（替代原生 alert） */
function alertDialog({title,message,danger=false}){
  return new Promise(resolve=>{
    const mask=document.createElement('div');
    mask.className='ui-modal-mask';
    mask.innerHTML=`<div class="ui-modal" role="dialog" aria-modal="true">
      <div class="ui-modal-title ${danger?'ui-modal-title-danger':''}">${esc(title)}</div>
      <div class="ui-modal-msg">${esc(message)}</div>
      <div class="ui-modal-actions">
        <button class="btn btn-sm btn-primary" data-act="ok">知道了</button>
      </div>
    </div>`;
    document.body.appendChild(mask);
    const close=()=>{mask.remove();resolve()};
    mask.querySelector('[data-act=ok]').onclick=close;
    mask.addEventListener('click',e=>{if(e.target===mask)close()});
    mask.querySelector('[data-act=ok]').focus();
  });
}
function barHtml(v){
  const pct=(v*100).toFixed(1);
  const cl=pct<50?'bar-fill-low':pct<80?'bar-fill-mid':'bar-fill-high';
  return `<span class="bar"><span class="bar-fill ${cl}" style="width:${Math.min(pct,100)}%"></span></span>${pct}%`;
}
function aliveMinutes(d){return d?(Date.now()-new Date(d).getTime())/60000:0}
function formatAlive(d){
  const m=aliveMinutes(d);
  if(m<1) return '<1m';
  if(m<60) return Math.floor(m)+'m';
  return Math.floor(m/60)+'h'+(Math.floor(m%60))+'m';
}
function startCountdown(){
  if(countdownTimer) clearInterval(countdownTimer);
  countdownTimer=setInterval(()=>{
    document.querySelectorAll('.ttl-cell').forEach(c=>{
      const ttl=parseFloat(c.dataset.ttl),start=parseInt(c.dataset.start);
      const elapsed=(Date.now()-start)/1000;
      const remaining=Math.max(0,ttl-elapsed);
      c.textContent=remaining>0?remaining.toFixed(0)+'s':'-';
      c.style.color=remaining<=0?'#ef4444':remaining<5?'#eab308':'#22c55e';
    });
  },1000);
}
async function loadStats(svc){
  const range=document.getElementById('time-range').value;
  const podParam=drillPod?`&podMember=${encodeURIComponent(drillPod)}`:'';
  try{
    const r=await fetch(`${apiBase}/api/scheduler/stats?serviceName=${svc}&range=${range}${podParam}`);
    const data=await r.json();
    // 切换服务/Pod/时间范围时重建图表，其余轮询增量更新
    const svcChanged = lastStatsSvc !== svc || lastStatsPod !== drillPod
      || document.getElementById('time-range').dataset.last !== range;
    lastStatsSvc = svc;
    lastStatsPod = drillPod;
    document.getElementById('time-range').dataset.last = range;
    drawRpsChart(data.points, svcChanged);
    drawSlowChart(data.points, svcChanged);
    drawProcChart(data.points, svcChanged);
    drawNetChart(data.points, svcChanged);
    drawSuccessChart(data.points, svcChanged);
    // Pod 负载占比 & 健康趋势：随统计一起刷新
    loadPodShare(svc, svcChanged);
    loadHealthTrend(svc, svcChanged);
  }catch(e){console.error(e)}
}
/* Pod 负载占比：横向条 + 均摊度指标 + 失衡提示 */
async function loadPodShare(svc, rebuild){
  try{
    const range=document.getElementById('time-range').value;
    const r=await fetch(`${apiBase}/api/scheduler/podshare?serviceName=${svc}&range=${range}`);
    const d=await r.json();
    const metrics=document.getElementById('podshare-metrics');
    const bars=document.getElementById('podshare-bars');
    const sub=document.getElementById('podshare-sub');
    const total=d.totalCount||0;
    sub.textContent=`近 ${range} · 共 ${total} 次`;
    const pods=d.pods||[];
    if(!pods.length){
      bars.innerHTML='<p style="color:#9ca3af;font-size:12px">暂无流量数据</p>';
      metrics.innerHTML='';
      return;
    }
    // 均摊度卡片：CV / 最高占比 / 失衡比
    const cv=d.cv||0;
    const maxPod=pods[0];
    podShareImbalanced=!!d.imbalanced; // 回填：供告警条以同一口径显示失衡
    const ii=(text)=>`<i class="ii-tip" data-tip="${text}">i</i>`;
    metrics.innerHTML=[
      `<div class="ps-card ${d.imbalanced?'ps-bad':'ps-good'}"><span class="ps-label">均摊度 CV${ii('变异系数：各 Pod 占比的离散程度。越接近 0 越均匀（如全部≈16.6% 时 CV≈0），0.5 以上表示分布明显不均。')}</span><span class="ps-value">${cv.toFixed(2)}</span></div>`,
      `<div class="ps-card ${d.imbalanced?'ps-bad':'ps-good'}"><span class="ps-label">最高占比${ii('承接请求最多的那个 Pod 所占的百分比。数值越低、越接近平均占比，说明分布越均匀。')}</span><span class="ps-value">${maxPod?maxPod.percent+'%':'-'}</span></div>`,
      `<div class="ps-card"><span class="ps-label">失衡比(最高/均值)${ii('最高占比 ÷ 平均占比。1.00x = 完全均摊；越接近 1 越健康；≥2.00x 判定为失衡（最高 Pod 的负载达到平均值的两倍）。')}</span><span class="ps-value">${d.imbalanceRatio?d.imbalanceRatio.toFixed(2)+'x':'-'}</span></div>`,
    ].join('');
    // 失衡横幅：每次刷新直接覆盖专用容器，避免重复累积
    const warnBox=document.getElementById('podshare-warn');
    warnBox.innerHTML=d.imbalanced?'<div class="podshare-warn">⚠ 负载分布失衡（最高占比 ≥ 均值 2 倍，建议检查调度/扩容）</div>':'';
    // 横向条：Top 20 + 折叠展开（100+ Pod 时首屏聚焦活跃项，避免滚半天）
    const TOP_N=20;
    const expanded=podShareExpanded;
    const shown=expanded?pods:pods.slice(0,TOP_N);
    const hiddenCount=pods.length-shown.length;
    const barRow=p=>{
      const zero=p.percent<=0;
      const width=zero?0:Math.max(p.percent,2);
      const color=p.percent>=30?'#ef4444':p.percent>=15?'#f59e0b':'#10b981';
      return `<div class="dist-bar-wrap${zero?' dist-zero':''}">
        <span class="dist-label" title="${esc(p.pod)}">${esc(p.pod)}</span>
        <div class="dist-bar"><div class="dist-fill" style="width:${Math.min(width,100)}%;background:${color}"></div></div>
        <span class="dist-out"><i>${p.count}次</i> / <b>${zero?'0%':p.percent+'%'}</b></span>
      </div>`;
    };
    let html=shown.map(barRow).join('');
    if(hiddenCount>0){
      html+=`<button class="pods-toggle" onclick="togglePodShareExpand()">展开全部 ${pods.length} 个 Pod ▾</button>`;
    }else if(expanded && pods.length>TOP_N){
      html+=`<button class="pods-toggle" onclick="togglePodShareExpand()">收起 ▴</button>`;
    }
    bars.innerHTML=html;
  }catch(e){console.error(e)}
}
/* 切换 Pod 占比全部展开/收起 */
function togglePodShareExpand(){
  podShareExpanded=!podShareExpanded;
  loadPodShare(selectedService, false);
}
/* 降级/过载趋势：折线图，两个数据集 */
let healthChart=null;
function drawHealthTrend(points, rebuild){
  const canvas=document.getElementById('health-chart');
  const placeholder=document.getElementById('health-placeholder');
  const hasData=points.length>0;
  placeholder.style.display=hasData?'none':'flex';
  if(!hasData){return}
  const labels=points.map(p=>{const d=new Date(p.time);return d.getHours()+':'+String(d.getMinutes()).padStart(2,'0')});
  const deg=points.map(p=>p.degradedCount||0);
  const ovl=points.map(p=>p.overloadedCount||0);
  if(healthChart && !rebuild){
    healthChart.data.labels=labels;
    healthChart.data.datasets[0].data=deg;
    healthChart.data.datasets[1].data=ovl;
    healthChart.update();
    return;
  }
  if(healthChart) healthChart.destroy();
  const ctx=canvas.getContext('2d');
  healthChart=new Chart(ctx,{
    type:'line',
    data:{labels,datasets:[
      {label:'新降级',data:deg,borderColor:'#ef4444',backgroundColor:'rgba(239,68,68,.08)',fill:true,tension:.3,pointRadius:0},
      {label:'新过载',data:ovl,borderColor:'#f59e0b',backgroundColor:'rgba(245,158,11,.08)',fill:true,tension:.3,pointRadius:0}
    ]},
    options:{
      responsive:true,maintainAspectRatio:false,
      // 折线图数据点 pointRadius:0 无可见命中区，默认 nearest+intersect 悬浮不出 tooltip；
      // 改 index+intersect:false：鼠标在 x 轴任意位置都显示该点数值
      interaction:{mode:'index',intersect:false},
      scales:{y:{beginAtZero:true,title:{display:true,text:'事件数'}}},
      plugins:{legend:{display:true,position:'bottom',labels:{boxWidth:12,font:{size:11}}}}
    }
  });
}
async function loadHealthTrend(svc, rebuild){
  try{
    const range=document.getElementById('time-range').value;
    const r=await fetch(`${apiBase}/api/scheduler/healthtrend?serviceName=${svc}&range=${range}`);
    const points=await r.json();
    drawHealthTrend(points, rebuild);
  }catch(e){console.error(e)}
}
function drawRpsChart(points, rebuild){
  drawBarChart('rps', points, rebuild, p=>p.count, '#3b82f6');
}
function drawSlowChart(points, rebuild){
  drawBarChart('slow', points, rebuild, p=>p.slowCount??0, '#ef4444');
}
function drawBarChart(id, points, rebuild, valueFn, color){
  const canvas=document.getElementById(`${id}-chart`);
  const placeholder=document.getElementById(`${id}-placeholder`);
  const hasData=points.some(p=>p.count>0);
  placeholder.style.display=hasData?'none':'flex';
  if(!hasData){ return; }
  const labels=points.map(p=>{const d=new Date(p.time);return d.getHours()+':'+String(d.getMinutes()).padStart(2,'0')});
  const values=points.map(valueFn);
  let chart=id==='rps'?rpsChart:slowChart;
  if(chart && !rebuild){
    chart.data.labels=labels;
    chart.data.datasets[0].data=values;
    chart.update();
    return;
  }
  if(chart) chart.destroy();
  const ctx=canvas.getContext('2d');
  chart=new Chart(ctx,{
    type:'bar',
    data:{labels,datasets:[{label:'次',data:values,backgroundColor:color+'cc',borderRadius:2}]},
    options:{
      responsive:true,maintainAspectRatio:false,
      scales:{y:{beginAtZero:true,title:{display:true,text:'次'}}},
      plugins:{legend:{display:false}}
    }
  });
  if(id==='rps') rpsChart=chart; else slowChart=chart;
}
function drawSuccessChart(points, rebuild){
  const canvas=document.getElementById('success-chart');
  const placeholder=document.getElementById('success-placeholder');
  const hasData=points.some(p=>p.count>0);
  placeholder.style.display=hasData?'none':'flex';
  if(!hasData){ return; }
  const labels=points.map(p=>{const d=new Date(p.time);return d.getHours()+':'+String(d.getMinutes()).padStart(2,'0')});
  // 逐分钟成功率：每点是该分钟自身 成功/总数；无请求的分钟记为 0%
  const success=points.map(p=>{
    if(p.count===0)return 0;
    return Math.round((1-p.errorCount/p.count)*1000)/10;
  });
  if(successChart && !rebuild){
    successChart.data.labels=labels;
    successChart.data.datasets[0].data=success;
    successChart.update();
    return;
  }
  if(successChart) successChart.destroy();
  const ctx=canvas.getContext('2d');
  successChart=new Chart(ctx,{
    type:'line',
    data:{labels,datasets:[{label:'成功率 %',data:success,borderColor:'#22c55e',backgroundColor:'rgba(34,197,94,0.1)',fill:true,tension:.3,pointRadius:0}]},
    options:{
      responsive:true,maintainAspectRatio:false,
      interaction:{mode:'index',intersect:false},
      scales:{y:{min:0,max:100,title:{display:true,text:'%'}}},
      plugins:{legend:{display:false}}
    }
  });
}
function drawProcChart(points, rebuild){
  drawMsLine('proc', points, rebuild, p=>p.avgProcMs??0, '#6366f1');
}
function drawNetChart(points, rebuild){
  // 转发延迟 = 全链路 total - Pod 处理耗时，负值（时钟漂移/解析误差）归零
  drawMsLine('net', points, rebuild, p=>Math.max(0,(p.avgMs??0)-(p.avgProcMs??0)), '#f59e0b');
}
function drawMsLine(id, points, rebuild, valueFn, color){
  const canvas=document.getElementById(`${id}-chart`);
  const placeholder=document.getElementById(`${id}-placeholder`);
  const hasData=points.some(p=>p.count>0);
  placeholder.style.display=hasData?'none':'flex';
  if(!hasData){ return; }
  const labels=points.map(p=>{const d=new Date(p.time);return d.getHours()+':'+String(d.getMinutes()).padStart(2,'0')});
  const values=points.map(valueFn);
  let chart=id==='proc'?procChart:netChart;
  if(chart && !rebuild){
    chart.data.labels=labels;
    chart.data.datasets[0].data=values;
    chart.update();
    return;
  }
  if(chart) chart.destroy();
  const ctx=canvas.getContext('2d');
  chart=new Chart(ctx,{
    type:'line',
    data:{labels,datasets:[{label:'ms',data:values,borderColor:color,backgroundColor:color+'22',fill:true,tension:.3,pointRadius:0}]},
    options:{
      responsive:true,maintainAspectRatio:false,
      interaction:{mode:'index',intersect:false},
      scales:{y:{beginAtZero:true,title:{display:true,text:'ms'}}},
      plugins:{legend:{display:false}}
    }
  });
  if(id==='proc') procChart=chart; else netChart=chart;
}
async function loadSelf(){
  try{
    const r=await fetch(`${apiBase}/api/scheduler/self`);
    const d=await r.json();
    const started=new Date(d.startTime);
    const uptimeMs=Date.now()-started.getTime();
    const uptime=formatUptime(uptimeMs);
    document.getElementById('instance-info').innerHTML=`
      <span class="ii-chip" title="控制台实例 ID"><svg viewBox="0 0 16 16" width="11" height="11"><circle cx="8" cy="8" r="6" fill="none" stroke="currentColor" stroke-width="1.6"/><circle cx="8" cy="8" r="2" fill="currentColor"/></svg>${d.instanceId}</span>
      <span class="ii-chip" title="已运行时长与启动时间">⏱ ${uptime}<i>（${started.toLocaleString()} 起）</i></span>
      <span class="ii-chip" title="控制台进程内存占用">内存 ${d.memoryMb} MB</span>
      <span class="ii-chip" title="CPU 核心数">${d.processorCount} 核</span>`;
  }catch(e){}
}
function formatUptime(ms){
  const s=Math.floor(ms/1000);
  const d=Math.floor(s/86400),h=Math.floor(s%86400/3600),m=Math.floor(s%3600/60);
  if(d>0) return `${d}天${h}时`;
  if(h>0) return `${h}时${m}分`;
  return `${m}分`;
}
function showSnapshot(member){
  const pod=allPods.find(p=>p.member===member);
  if(!pod||!pod.snapshot) return;
  document.getElementById('popup-title').textContent=`原始快照 · ${member}`;
  document.getElementById('popup-body').textContent=JSON.stringify(pod.snapshot,null,2);
  document.getElementById('snapshot-popup').style.display='';
}
function closePopup(){document.getElementById('snapshot-popup').style.display='none'}
function togglePause(){
  paused=!paused;
  const btn=document.getElementById('btn-pause');
  const label=document.getElementById('btn-pause-label');
  const pauseIcon=document.getElementById('pause-icon');
  const playIcon=document.getElementById('play-icon');
  if(paused){
    btn.classList.add('active');
    label.textContent='恢复轮询';
    pauseIcon.style.display='none';
    playIcon.style.display='inline';
  }else{
    btn.classList.remove('active');
    label.textContent='暂停轮询';
    pauseIcon.style.display='inline';
    playIcon.style.display='none';
  }
}
function manualRefresh(){refreshAll()}
document.querySelectorAll('.filter-btn').forEach(b=>b.addEventListener('click',function(){
  document.querySelectorAll('.filter-btn').forEach(x=>x.classList.remove('active'));
  this.classList.add('active');
  currentFilter=this.dataset.filter;
  applyFilterAndSort();
}));
document.querySelectorAll('thead th').forEach(th=>th.addEventListener('click',function(){
  const f=this.dataset.sort;if(!f)return;
  if(sortField===f) sortAsc=!sortAsc;else{sortField=f;sortAsc=true}
  applyFilterAndSort();
}));
// 图表全屏：支持浏览器原生 Fullscreen（HTTPS/本地可用），降级为 fixed 定位铺满
function toggleFullscreen(panelId){
  const panel=document.getElementById(panelId);
  if(panel.classList.contains('is-fullscreen')){
    panel.classList.remove('is-fullscreen');
    if(document.fullscreenElement) document.exitFullscreen();
    return;
  }
  if(panel.requestFullscreen){
    panel.requestFullscreen().then(()=>{
      panel.classList.add('is-fullscreen');
      resizeCharts();
    }).catch(()=>{
      panel.classList.add('is-fullscreen');
      resizeCharts();
    });
  }else{
    panel.classList.add('is-fullscreen');
    resizeCharts();
  }
}
document.addEventListener('fullscreenchange',()=>{
  document.querySelectorAll('.chart-panel.is-fullscreen').forEach(p=>{
    if(!document.fullscreenElement) p.classList.remove('is-fullscreen');
  });
  resizeCharts();
});
function resizeCharts(){
  if(rpsChart) rpsChart.resize();
  if(slowChart) slowChart.resize();
  if(procChart) procChart.resize();
  if(netChart) netChart.resize();
  if(successChart) successChart.resize();
}
async function openDocs(){
  const popup=document.getElementById('docs-popup');
  const body=document.getElementById('docs-body');
  const toc=document.getElementById('docs-toc');
  popup.style.display='flex';
  body.innerHTML='加载中...';
  toc.innerHTML='';
  try{
    const r=await fetch(`${apiBase}/README.md`);
    const md=await r.text();
    // 渲染 Markdown
    if(window.marked){
      // 内容包进限宽容器：滚动条贴屏幕右缘，内容居中限宽
      body.innerHTML=`<div class="docs-body-inner">${marked.parse(md)}</div>`;
      // 在线文档不展示 README 里的效果图：移除「仅含图片」的段落，并顺带删其紧邻的图注引用块
      // （GitHub 上看 README 仍正常显示图片）
      body.querySelectorAll('p').forEach(p=>{
        if(p.querySelector('img') && p.textContent.trim()===''){
          const prev=p.previousElementSibling;
          if(prev && prev.tagName==='BLOCKQUOTE') prev.remove();
          p.remove();
        }
      });
      // 为标题补 id（中文 slug）
      body.querySelectorAll('h1,h2,h3,h4').forEach(h=>{
        if(h.id) return;
        const text=h.textContent.trim();
        const id=text.toLowerCase().replace(/[^\w\u4e00-\u9fa5]+/g,'-').replace(/^-+|-+$/g,'');
        h.id=id;
      });
      // 隐藏 README 内置的"目录"段（左侧已有动态目录）
      const tocHeading=[...body.querySelectorAll('h2')].find(h=>h.textContent.trim()==='目录');
      if(tocHeading){
        let node=tocHeading;
        while(node && node.tagName!=='H2') node=node.nextElementSibling;
        // 移除"目录"标题与其后的列表块（到下一个 ## 前）
        let cur=tocHeading;
        const removeNodes=[];
        while(cur && !(cur.tagName==='H2' && cur!==tocHeading)){
          removeNodes.push(cur);
          cur=cur.nextElementSibling;
        }
        removeNodes.forEach(n=>n.remove());
      }
      // 生成左侧目录
      buildToc(body,toc);
    }else{
      body.innerHTML=`<div class="docs-body-inner"><pre>${md.replace(/</g,'&lt;')}</pre></div>`;
    }
    body.scrollTop=0;
  }catch(e){
    body.innerHTML='<p style="color:#dc2626">文档加载失败：'+(e.message||e)+'</p>';
  }
}
function buildToc(body,toc){
  const heads=[...body.querySelectorAll('h2,h3,h4')];
  toc.innerHTML=heads.map(h=>{
    const level=h.tagName.toLowerCase();
    const cls=level==='h3'?'toc-h3':level==='h4'?'toc-h4':'';
    return `<a class="${cls}" href="#${h.id}" data-target="${h.id}">${h.textContent.trim()}</a>`;
  }).join('')||'<div style="color:#9ca3af;font-size:12px;padding:8px">暂无目录</div>';
  // 目录点击平滑滚动
  toc.querySelectorAll('a[data-target]').forEach(a=>{
    a.addEventListener('click',e=>{
      e.preventDefault();
      const target=body.querySelector(`[id="${a.dataset.target}"]`);
      if(target){
        target.scrollIntoView({behavior:'smooth',block:'start'});
        toc.querySelectorAll('a').forEach(x=>x.classList.remove('active'));
        a.classList.add('active');
      }
    });
  });
  // 滚动时高亮当前章节：找最后一个位于可视区域顶部的标题
  const scrollTargets=heads.map(h=>({id:h.id,el:h}));
  body.addEventListener('scroll',()=>{
    const scrollPos=body.scrollTop+20;
    let current=null;
    for(const item of scrollTargets){
      if(item.el.offsetTop<=scrollPos) current=item.id;
      else break;
    }
    toc.querySelectorAll('a[data-target]').forEach(x=>{
      x.classList.toggle('active',x.dataset.target===current);
    });
  },{passive:true});
}
function closeDocs(){document.getElementById('docs-popup').style.display='none'}

function esc(s){return String(s).replace(/[&<>"']/g,m=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[m]))}
refreshAll();
refreshTimer=setInterval(()=>{if(!paused) refreshAll()},3000);
