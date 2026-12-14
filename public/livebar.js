(function(){
  "use strict";
  if(document.getElementById("rubup-livebar"))return;
  var wrap=document.createElement("section");
  wrap.id="rubup-livebar";
  wrap.setAttribute("aria-label","Статистика и последние выигрыши RubUP");
  wrap.innerHTML='<div class="rup-online"><i class="rup-dot"></i><b id="rup-online-count">—</b><small>онлайн</small></div><div class="rup-wins"><div class="rup-wins-head"><span class="rup-live-tag">LIVE</span><span>Последние выигрыши</span></div><div class="rup-win-viewport"><div class="rup-win-track" id="rup-win-track"><div class="rup-win-empty">Подключаем ленту выигрышей…</div></div></div></div>';
  var anchor=document.querySelector("header");
  if(anchor)anchor.parentNode.insertBefore(wrap,anchor);else document.body.insertBefore(wrap,document.body.firstChild);
  var base=(typeof GSRV!=="undefined"&&GSRV?GSRV:location.origin).replace(/\/+$/,"");
  function esc(v){return String(v==null?"":v).replace(/[&<>"']/g,function(c){return{"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c]})}
  function gift(w){
    try{return typeof G!=="undefined"&&G[w.g]?G[w.g][0]:"🎁"}catch(e){return "🎁"}
  }
  function value(w){
    try{return typeof G!=="undefined"&&G[w.g]?Number(G[w.g][2])||0:0}catch(e){return 0}
  }
  function money(n){return Math.round(n).toLocaleString("ru-RU")}
  function rarity(n){return n>=5000?"#f0445d":n>=1000?"#9b62ff":n>=250?"#4388ff":"#d84cae"}
  function card(w){
    var nick=String(w.nick||"Игрок"),price=value(w),letter=nick.trim().charAt(0).toUpperCase()||"?";
    var name="Подарок";
    try{name=G[w.g][1]}catch(e){}
    return '<div class="rup-win-card" style="--rup-rarity:'+rarity(price)+'"><div class="rup-win-gift">'+gift(w)+'</div><div class="rup-win-userpic">'+esc(letter)+'</div><div class="rup-win-meta"><span class="rup-win-name">'+esc(name)+'</span><span class="rup-win-nick">'+esc(nick)+'</span></div><div class="rup-win-price">'+money(price)+' <small>★</small></div></div>';
  }
  var visitorId="";
  try{
    visitorId=localStorage.getItem("rubup_presence_id")||"";
    if(!/^[a-zA-Z0-9_-]{16,64}$/.test(visitorId)){
      visitorId="rp_"+Date.now().toString(36)+"_"+Math.random().toString(36).slice(2,14);
      localStorage.setItem("rubup_presence_id",visitorId);
    }
  }catch(e){visitorId="rp_"+Date.now().toString(36)+"_"+Math.random().toString(36).slice(2,14)}
  function ping(){
    fetch(base+"/api/presence",{method:"POST",headers:{"Content-Type":"text/plain"},body:JSON.stringify({id:visitorId}),keepalive:true}).catch(function(){});
  }
  var last="";
  function update(){
    fetch(base+"/api/public-live",{cache:"no-store"}).then(function(r){if(!r.ok)throw new Error("api");return r.json()}).then(function(d){
      var online=document.getElementById("rup-online-count");
      if(online)online.textContent=money(Number(d.online)||0);
      var track=document.getElementById("rup-win-track");
      var wins=Array.isArray(d.wins)?d.wins:[];
      var sig=JSON.stringify(wins);
      if(!track||sig===last)return;
      last=sig;
      if(!wins.length){track.innerHTML='<div class="rup-win-empty">Пока нет выигрышей. Первые победы появятся здесь в прямом эфире.</div>';track.style.animation="none";return}
      track.innerHTML=wins.map(card).join("")+wins.map(card).join("");
      track.style.animation="";
    }).catch(function(){
      var online=document.getElementById("rup-online-count");
      if(online&&online.textContent==="—")online.textContent="0";
      var track=document.getElementById("rup-win-track");
      if(track&&track.textContent.indexOf("Подключаем")>=0)track.innerHTML='<div class="rup-win-empty">Сервер статистики временно недоступен.</div>';
    });
  }
  ping();
  update();
  setInterval(ping,15000);
  setInterval(update,6000);
})();