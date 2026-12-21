(function(){
var html=document.documentElement;
var order=['about','experience','projects','property','contact'];
var secs=[].slice.call(document.querySelectorAll('section[data-view]'));
var links=[].slice.call(document.querySelectorAll('.rail a'));
var burger=document.querySelector('.burger');
var scrim=document.querySelector('.scrim');
var closeBtn=document.querySelector('.rail .close');
var standalone=!secs.length;
/* Articles now live on their own pages: send old #links there. */
function movedTo(){
  var h=location.hash.slice(1);
  var moved={'databricks-snowflake':'/engineering/databricks-snowflake/','talk-irl':'/meditations/speak-to-people-in-real-life/','binge-eating':'/meditations/binge-eating/'};
  var pre={'dvs-':'/engineering/databricks-snowflake/','irl-':'/meditations/speak-to-people-in-real-life/','med-':'/meditations/binge-eating/'};
  if(!h)return null;
  if(h==='meditations')return '/meditations/';
  if(h==='engineering'||h==='technical-writing')return '/engineering/';
  if(moved[h])return moved[h];
  for(var p in pre){if(h.indexOf(p)===0)return pre[p]+'#'+h;}
  return null;
}
if(!standalone){
  if(movedTo()){location.replace(movedTo());return;}
  html.classList.add('paged');
}

function inView(v){return secs.filter(function(s){return s.getAttribute('data-view')===v;});}
function menuOpen(){return html.classList.contains('menu-open');}
function setMenu(open){
  html.classList.toggle('menu-open',open);
  if(burger){
    burger.setAttribute('aria-expanded',open?'true':'false');
    burger.setAttribute('aria-label',open?'Close menu':'Open menu');
  }
}
function fitPreviews(){
  /* Show the desktop layout on wide screens and the phone layout on narrow ones,
     scaled to fit the box, so visitors can scroll the real site inside it. */
  [].slice.call(document.querySelectorAll('.preview')).forEach(function(p){
    var f=p.querySelector('iframe');
    if(f&&p.clientWidth)f.style.transform='scale('+(p.clientWidth/1280)+')';
  });
  [].slice.call(document.querySelectorAll('.site-preview')).forEach(function(p){
    var f=p.querySelector('iframe'),w=p.clientWidth,h=p.clientHeight;
    if(!f||!w)return;
    var vw=w<600?390:1280,scale=Math.min(1,w/vw);
    f.style.width=vw+'px';
    f.style.height=Math.ceil(h/scale)+'px';
    f.style.transform='scale('+scale+')';
  });
}
/* Give an article enough room at the bottom that every heading, including
   References, can scroll to the top of the screen when picked from Contents. */
function padArticle(art){
  if(!art)return;
  art.style.paddingBottom='0px';
  var refs=art.querySelector('[id$="-references"]')||[].slice.call(art.querySelectorAll('.art-body h3')).pop();
  if(!refs)return;
  var pad=parseFloat(getComputedStyle(document.documentElement).scrollPaddingTop)||80;
  var after=document.documentElement.scrollHeight-(window.scrollY+refs.getBoundingClientRect().top);
  var need=window.innerHeight-pad-after;
  if(need>0)art.style.paddingBottom=Math.ceil(need)+'px';
}
function viewFromHash(){
  var id=location.hash.replace('#','');
  var el=id?document.getElementById(id):null;
  var host=el&&el.closest?el.closest('[data-view]'):null;
  var v=host?host.getAttribute('data-view'):null;
  return order.indexOf(v)>-1?v:'about';
}
function route(){
  if(movedTo()){location.replace(movedTo());return;}
  var v=viewFromHash();
  var id=location.hash.replace('#','');
  var target=id?document.getElementById(id):null;
  secs.forEach(function(s){s.classList.remove('active','last');});
  var group=inView(v);
  group.forEach(function(s){s.classList.add('active');});
  fitPreviews();
  if(group.length)group[group.length-1].classList.add('last');
  var navV=(group[0]&&group[0].getAttribute('data-nav'))||v;
  links.forEach(function(a){
    var t=document.getElementById(a.getAttribute('href').slice(1));
    if(t&&t.getAttribute('data-view')===navV)a.setAttribute('aria-current','page');
    else a.removeAttribute('aria-current');
  });
  setMenu(false);
  /* Give an article enough room at the bottom that every heading, including
     References, can scroll to the top of the screen when picked from Contents. */
  padArticle(group[0]&&group[0].classList.contains('article')?group[0]:null);
  if(target&&target!==group[0])target.scrollIntoView({block:'start',behavior:'instant'});
  else window.scrollTo({top:0,left:0,behavior:'instant'});
}

if(standalone){
  /* An article page: just the menu, plus room for the last headings. */
  var art=document.querySelector('.article');
  var fit=function(){padArticle(art);};
  fit();addEventListener('resize',fit);addEventListener('load',function(){
    fit();var t=location.hash&&document.getElementById(location.hash.slice(1));
    if(t)t.scrollIntoView({block:'start',behavior:'instant'});
  });
  document.addEventListener('click',function(e){if(e.target.closest&&e.target.closest('.rail a'))setMenu(false);});
  if(burger)burger.addEventListener('click',function(){setMenu(!menuOpen());});
  if(scrim)scrim.addEventListener('click',function(){setMenu(false);});
  if(closeBtn)closeBtn.addEventListener('click',function(){setMenu(false);});
  addEventListener('keydown',function(e){if(e.key==='Escape')setMenu(false);});
  return;
}
document.addEventListener('click',function(e){
  var a=e.target.closest&&e.target.closest('a[href^="#"]');
  if(!a)return;
  var id=a.getAttribute('href').slice(1);
  if(!id||!document.getElementById(id))return;
  e.preventDefault();
  if(location.hash!=='#'+id)history.pushState(null,'','#'+id);
  route();
});
addEventListener('popstate',route);
addEventListener('hashchange',route);
if(burger)burger.addEventListener('click',function(){setMenu(!menuOpen());});
if(scrim)scrim.addEventListener('click',function(){setMenu(false);});
if(closeBtn)closeBtn.addEventListener('click',function(){setMenu(false);});
addEventListener('keydown',function(e){if(e.key==='Escape')setMenu(false);});
addEventListener('resize',function(){if(window.innerWidth>900)setMenu(false);fitPreviews();});
route();
})();

/* Retro Snake popup */
(function(){
var dlg=document.getElementById('snake');
var openBtn=document.querySelector('.play');
var canvas=document.getElementById('snake-canvas');
if(!dlg||!openBtn||!canvas||!dlg.showModal)return;
var ctx=canvas.getContext('2d');
var scoreEl=dlg.querySelector('.snake-score');
var N=20,SIZE=360,CELL=SIZE/N;
var dpr=window.devicePixelRatio||1;
canvas.width=SIZE*dpr;canvas.height=SIZE*dpr;
ctx.scale(dpr,dpr);
var snake,dir,queue,food,score,best=0,timer=null,state='ready';
try{best=parseInt(localStorage.getItem('snakeBest'),10)||0;}catch(e){}

function css(n){return getComputedStyle(document.documentElement).getPropertyValue(n).trim();}
function updateScore(){scoreEl.textContent='score '+score+' \u00b7 best '+best;}
function placeFood(){
  var free=[];
  for(var x=0;x<N;x++)for(var y=0;y<N;y++){
    var taken=false;
    for(var i=0;i<snake.length;i++){if(snake[i].x===x&&snake[i].y===y){taken=true;break;}}
    if(!taken)free.push({x:x,y:y});
  }
  food=free.length?free[Math.floor(Math.random()*free.length)]:null;
}
function reset(){
  clearTimeout(timer);
  snake=[{x:10,y:10},{x:9,y:10},{x:8,y:10}];
  dir={x:1,y:0};queue=[];score=0;state='ready';
  placeFood();draw();updateScore();
}
function start(){
  if(state!=='ready')return;
  state='playing';
  clearTimeout(timer);
  tick();
}
function setDir(dx,dy){
  var last=queue.length?queue[queue.length-1]:dir;
  if(dx===-last.x&&dy===-last.y)return;
  if(dx===last.x&&dy===last.y)return;
  if(queue.length<2)queue.push({x:dx,y:dy});
  if(state==='ready')start();
}
function tick(){
  if(state!=='playing')return;
  if(queue.length)dir=queue.shift();
  var head={x:snake[0].x+dir.x,y:snake[0].y+dir.y};
  var eat=food&&head.x===food.x&&head.y===food.y;
  var body=eat?snake:snake.slice(0,-1);
  var hit=head.x<0||head.y<0||head.x>=N||head.y>=N;
  for(var i=0;!hit&&i<body.length;i++){if(body[i].x===head.x&&body[i].y===head.y)hit=true;}
  if(hit){state='over';draw();return;}
  snake.unshift(head);
  if(eat){
    score++;
    if(score>best){best=score;try{localStorage.setItem('snakeBest',best);}catch(e){}}
    placeFood();
  }else snake.pop();
  draw();updateScore();
  timer=setTimeout(tick,Math.max(65,120-score*3));
}
function say(line1,line2){
  ctx.fillStyle=css('--bg');ctx.globalAlpha=.8;ctx.fillRect(0,0,SIZE,SIZE);ctx.globalAlpha=1;
  ctx.fillStyle=css('--text');ctx.textAlign='center';
  ctx.font='600 24px "Times New Roman",Times,serif';
  ctx.fillText(line1,SIZE/2,SIZE/2-6);
  ctx.fillStyle=css('--muted');
  ctx.font='400 17px "Times New Roman",Times,serif';
  ctx.fillText(line2,SIZE/2,SIZE/2+20);
}
function draw(){
  ctx.fillStyle=css('--tile');ctx.fillRect(0,0,SIZE,SIZE);
  if(food){ctx.fillStyle=css('--c3');ctx.fillRect(food.x*CELL+3,food.y*CELL+3,CELL-6,CELL-6);}
  ctx.fillStyle=css('--text');
  for(var i=0;i<snake.length;i++){
    ctx.globalAlpha=i===0?1:.82;
    ctx.fillRect(snake[i].x*CELL+1,snake[i].y*CELL+1,CELL-2,CELL-2);
  }
  ctx.globalAlpha=1;
  if(state==='ready')say('ready?','press an arrow key or swipe');
  if(state==='over')say('game over','space or tap to play again');
}

var keys={ArrowUp:[0,-1],ArrowDown:[0,1],ArrowLeft:[-1,0],ArrowRight:[1,0],w:[0,-1],s:[0,1],a:[-1,0],d:[1,0]};
document.addEventListener('keydown',function(e){
  if(!dlg.open)return;
  var m=keys[e.key]||keys[(e.key||'').toLowerCase()];
  if(m){
    e.preventDefault();
    if(state==='over')reset();
    setDir(m[0],m[1]);
    return;
  }
  if(e.key===' '||e.key==='Enter'){
    e.preventDefault();
    if(state==='over')reset();
    else if(state==='ready')start();
  }
});

var ax=0,ay=0,swiped=false;
canvas.addEventListener('touchstart',function(e){
  var t=e.touches[0];ax=t.clientX;ay=t.clientY;swiped=false;
},{passive:true});
canvas.addEventListener('touchmove',function(e){
  var t=e.touches[0],dx=t.clientX-ax,dy=t.clientY-ay;
  if(Math.abs(dx)<24&&Math.abs(dy)<24)return;
  swiped=true;
  if(state==='over')reset();
  if(Math.abs(dx)>Math.abs(dy))setDir(dx>0?1:-1,0);else setDir(0,dy>0?1:-1);
  ax=t.clientX;ay=t.clientY;
},{passive:true});
canvas.addEventListener('touchend',function(){
  if(swiped)return;
  if(state==='over')reset();
  else if(state==='ready')start();
},{passive:true});

openBtn.addEventListener('click',function(){
  reset();
  dlg.showModal();
  canvas.focus();
});
dlg.querySelector('.snake-close').addEventListener('click',function(){dlg.close();});
dlg.addEventListener('click',function(e){if(e.target===dlg)dlg.close();});
dlg.addEventListener('close',function(){clearTimeout(timer);state='ready';});
})();

/* Animated favicon: the face favicon with a blue ring circling it.
   Browsers don't animate image favicons, so this redraws it on a canvas. */
(function(){
var link=document.querySelector('link[rel="icon"][sizes="32x32"]');
if(!link||!document.createElement('canvas').getContext)return;
if(window.matchMedia&&window.matchMedia('(prefers-reduced-motion: reduce)').matches)return;
var S=64,c=document.createElement('canvas');c.width=c.height=S;
var ctx=c.getContext('2d');
var img=new Image();
img.onload=function(){
  try{c.getContext('2d').drawImage(img,0,0,1,1);c.toDataURL();}catch(e){return;}
  var others=[].slice.call(document.querySelectorAll('link[rel="icon"]')).filter(function(l){return l!==link;});
  others.forEach(function(l){l.parentNode.removeChild(l);});
  var t=0;
  function frame(){
    ctx.clearRect(0,0,S,S);
    ctx.save();
    ctx.beginPath();ctx.arc(S/2,S/2,25,0,Math.PI*2);ctx.closePath();ctx.clip();
    ctx.drawImage(img,S/2-25,S/2-25,50,50);
    ctx.restore();
    ctx.lineWidth=5;ctx.lineCap='round';
    ctx.strokeStyle='rgba(0,113,227,.18)';
    ctx.beginPath();ctx.arc(S/2,S/2,29,0,Math.PI*2);ctx.stroke();
    var a=t*Math.PI*2;
    ctx.strokeStyle='#0071e3';
    ctx.beginPath();ctx.arc(S/2,S/2,29,a,a+Math.PI*0.75);ctx.stroke();
    try{link.href=c.toDataURL('image/png');}catch(e){clearInterval(timer);return;}
    link.type='image/png';
    t=(t+1/24)%1;
  }
  var timer=setInterval(frame,125);
  frame();
};
img.src='favicon-192.png';
})();

/* Tap-to-explore cover on touch screens */
[].slice.call(document.querySelectorAll('.site-preview .preview-cover')).forEach(function(b){
  b.addEventListener('click',function(){b.parentNode.classList.add('on');});
});
