import time, threading, requests, sqlite3, math
from datetime import datetime, timezone
from flask import Flask, jsonify, render_template_string, request
from concurrent.futures import ThreadPoolExecutor
app=Flask(__name__)
lock=threading.Lock()
state={'rows':[],'errors':{},'updated':0,'coverage':{},'balance':1000}
cache={}
intel={}
intel_retry={}
quick_cache={}
quick_errors={}


scan_mutex=threading.Lock()
def progress(message,**fields):
 with lock:
  state.update(fields)
  state['stage']=message
  state['events']=(state.get('events',[])+[{'time':time.time(),'message':message}])[-40:]
asia={}
failures={}
retry={}
db=sqlite3.connect('paper.db',check_same_thread=False)
db.execute('create table if not exists trades (id integer primary key, exchange text, symbol text, side text, entry real, tp real, sl real, qty real, opened real, closed real, pnl real)')
db.execute('create table if not exists forecasts (id integer primary key, exchange text, symbol text, side text, price real, created real, horizon integer, observed real, actual real, correct integer)')
db.commit()
ACTIVE_EXCHANGE='MEXC'
api_locks={x:threading.Lock() for x in ('MEXC','Binance')}
api_next={x:0 for x in api_locks}
api_block={x:0 for x in api_locks}
def get(url,params=None):
 ex='Binance' if 'binance.com' in url else 'MEXC'
 with api_locks[ex]:
  if ex!=ACTIVE_EXCHANGE:raise RuntimeError('Биржа отключена')
  now=time.time()
  if now<api_block[ex]:raise RuntimeError('Лимит API: пауза до '+datetime.fromtimestamp(api_block[ex]).strftime('%H:%M:%S'))
  time.sleep(max(0,api_next[ex]-now))
  if ex!=ACTIVE_EXCHANGE:raise RuntimeError('Биржа отключена')
  api_next[ex]=time.time()+0.4
  r=requests.get(url,params=params,timeout=(4,8))
  if r.status_code in (418,429):
   try:delay=float(r.headers.get('Retry-After',900 if r.status_code==418 else 60))
   except ValueError:delay=900
   api_block[ex]=time.time()+max(60,delay)
   raise RuntimeError('Лимит API '+str(r.status_code)+': запросы приостановлены')
  r.raise_for_status()
  return r.json()
MIN_TURNOVER=1_000_000
turnover={}
def tickers(ex):
 if ex=='Binance':
  base='https://fapi.binance.com'
  allowed=None
  out=[]
  for x in get(base+'/fapi/v1/ticker/24hr'):
   try:
    if not x['symbol'].endswith('USDT'):continue
    v=float(x['quoteVolume'])
    p,h,l=map(float,(x['lastPrice'],x['highPrice'],x['lowPrice']))
    if min(p,h,l)>0:
     turnover[(ex,x['symbol'])]=v
     out.append((x['symbol'],p,h,l))
   except (ValueError,TypeError,KeyError):continue
  return out
 base='https://contract.mexc.com'
 allowed=None
 out=[]
 for x in get(base+'/api/v1/contract/ticker')['data']:
  if not x.get('symbol','').endswith('_USDT'):continue
  if 'STOCK' in x['symbol'] or x['symbol'] in ('TESLA_USDT',):continue
  try:
   p,h,l=map(float,(x['lastPrice'],x['high24Price'],x.get('lower24Price',x.get('low24Price'))))
   if min(p,h,l)>0:
    turnover[(ex,x['symbol'])]=float(x['amount24'])
    out.append((x['symbol'],p,h,l))
  except (ValueError,TypeError,KeyError):continue
 return out
def history(ex,s):
 key=(ex,s)
 if key in cache and time.time()-cache[key][0]<900:return cache[key][1]
 if ex=='Binance':
  data=get('https://fapi.binance.com/fapi/v1/klines',{'symbol':s,'interval':'1h','limit':721})
  bars=[(float(x[2]),float(x[3]),float(x[4])) for x in data]
 else:
  now=int(time.time())
  d=get('https://contract.mexc.com/api/v1/contract/kline/'+s,{'interval':'Min60','start':now-721*3600,'end':now})['data']
  bars=list(zip(map(float,d['high']),map(float,d['low']),map(float,d['close'])))
 cache[key]=(time.time(),bars)
 return bars
def scan_one(ex,t,load=True):
 s,p,h,l=t
 try:
  if p<=0:return None
  ranges=[('24ч',max(h,p),min(l,p))]
  now=datetime.now(timezone.utc)
  akey=(ex,s)
  if now.hour<9:
   old=asia.get(akey)
   if not old or old[0]!=now.date():old=(now.date(),p,p)
   asia[akey]=(now.date(),max(old[1],p),min(old[2],p))
  old=asia.get(akey)
  if old and old[0]==now.date() and old[1]>old[2]:ranges.append(('Азия (наблюдение)',old[1],old[2]))
  key=(ex,s)
  b=cache.get(key,(0,[]))[1]
  if load and time.time()-cache.get(key,(0,[]))[0]>=900 and time.time()-retry.get(key,0)>120:
   retry[key]=time.time()
   try:
    b=history(ex,s)
    failures.pop(key,None)
   except Exception as e:failures[key]=str(e)
  for n,label in [(168,'7д'),(720,'30д')]:
   if len(b)>=n:ranges.append((label,max(p,max(x[0] for x in b[-n:])),min(p,min(x[1] for x in b[-n:]))))
  highs=[a for a,h,l in ranges if 0<= (h-p)/h<=.10]
  lows=[a for a,h,l in ranges if 0<= (p-l)/l<=.10]
  # Retain all valid tickers for nearest-extreme ranking.
  if len(b)<15:
   side='SHORT' if highs and not lows else 'LONG' if lows and not highs else 'WAIT'
   return dict(exchange=ex,symbol=s,price=p,high=highs,low=lows,side=side,confirmed=False,sl=None,tp=None,score=len(highs)+len(lows),ranges=ranges)
  closes=[x[2] for x in b[-15:]]
  atr=sum(max(x[0]-x[1],abs(x[0]-b[i-1][2]),abs(x[1]-b[i-1][2])) for i,x in enumerate(b) if i>=len(b)-14)/14
  if atr<=0:atr=p*.003
  side='SHORT' if highs and not lows else 'LONG' if lows and not highs else 'WAIT'
  confirmed=(side=='SHORT' and closes[-1]<closes[-2]<closes[-3]) or (side=='LONG' and closes[-1]>closes[-2]>closes[-3])
  risk=max(atr,p*.003)
  sl=p+risk if side=='SHORT' else p-risk
  tp=p-3*risk if side=='SHORT' else p+3*risk
  return dict(exchange=ex,symbol=s,price=p,high=highs,low=lows,side=side,confirmed=confirmed,sl=sl if side!='WAIT' else None,tp=tp if side!='WAIT' else None,risk=risk,score=len(highs)+len(lows),ranges=ranges)
 except Exception as e:
  failures[(ex,s)]=str(e)
  return None
def enrich(r):
 if r['exchange']!='Binance':return
 s=r['symbol']; now=time.time()
 if now-intel_retry.get(s,0)>180:
  intel_retry[s]=now
  try:
   base='https://fapi.binance.com'
   depth=get(base+'/fapi/v1/depth',{'symbol':s,'limit':20})
   bid=sum(float(p)*float(q) for p,q in depth['bids'])
   ask=sum(float(p)*float(q) for p,q in depth['asks'])
   k=get(base+'/fapi/v1/klines',{'symbol':s,'interval':'5m','limit':25})[:-1]
   oi=get(base+'/futures/data/openInterestHist',{'symbol':s,'period':'5m','limit':3})
   fund=get(base+'/fapi/v1/premiumIndex',{'symbol':s})
   vol=[float(x[7]) for x in k]
   flow=sum(2*float(x[10])-float(x[7]) for x in k[-3:])/max(sum(vol[-3:]),1)
   prev=float(oi[0]['sumOpenInterest'])
   intel[s]=dict(time=now,imbalance=(bid-ask)/max(bid+ask,1),flow=flow,volume=vol[-1]/max(sum(vol[:-1])/len(vol[:-1]),1),oi=(float(oi[-1]['sumOpenInterest'])/prev-1)*100 if prev else 0,funding=float(fund['lastFundingRate'])*100,sweep_long=float(k[-1][3])<min(float(x[3]) for x in k[-13:-1]) and float(k[-1][4])>min(float(x[3]) for x in k[-13:-1]),sweep_short=float(k[-1][2])>max(float(x[2]) for x in k[-13:-1]) and float(k[-1][4])<max(float(x[2]) for x in k[-13:-1]))
  except Exception as e:
   intel[s]=dict(error=str(e),time=now)
def quick_history(r):
 ex,s=r['exchange'],r['symbol']
 key=(ex,s)
 try:
  if time.time()-quick_cache.get(key,(0,[]))[0]<180:return
  if ex=='Binance':
   data=get('https://fapi.binance.com/fapi/v1/klines',{'symbol':s,'interval':'1h','limit':30})
   bars=[(float(x[2]),float(x[3]),float(x[4])) for x in data]
  else:
   now=int(time.time())
   d=get('https://contract.mexc.com/api/v1/contract/kline/'+s,{'interval':'Min60','start':now-30*3600,'end':now})['data']
   bars=list(zip(map(float,d['high']),map(float,d['low']),map(float,d['close'])))
  if len(bars)<24:raise ValueError('Недостаточно свечей: '+str(len(bars)))
  quick_cache[key]=(time.time(),bars)
  quick_errors.pop(key,None)
 except Exception as e:quick_errors[key]=str(e)
def forecast(r):
 key=(r['exchange'],r['symbol'])
 b=max(quick_cache.get(key,(0,[])),cache.get(key,(0,[])),key=lambda x:x[0])
 r['history_error']=quick_errors.get(key)
 if len(b[1])<24 or time.time()-b[0]>1200:return
 bars=b[1][:-1]
 c=[x[2] for x in bars]
 p=r['price']
 fast=sum(c[-6:])/6; slow=sum(c[-20:])/20
 atr=sum(max(bars[i][0]-bars[i][1],abs(bars[i][0]-c[i-1]),abs(bars[i][1]-c[i-1])) for i in range(len(bars)-14,len(bars)))/14
 if atr<=0:return
 momentum=(c[-1]-c[-7])/atr
 trend=(fast-slow)/atr
 score=.6*trend+.4*momentum
 d=intel.get(r['symbol'],{}) if r['exchange']=='Binance' else {}
 if 'flow' in d and time.time()-d['time']<=30:
  score+=.25*d['flow']
 side='LONG' if score>0 else 'SHORT' if score<0 else 'NEUTRAL'
 if side=='NEUTRAL':return
 anchor=min(p,fast) if side=='LONG' else max(p,fast)
 lo=max(0,anchor-.15*atr); hi=anchor+.15*atr
 if lo<=0:return
 r['forecast']=dict(side=side,lo=lo,hi=hi,strength=abs(score),in_zone=lo<=p<=hi,history_age=round(time.time()-b[0]),model='hourly trend + momentum')
def assess(r):
 forecast(r)
 d=intel.get(r['symbol'],{}) if r['exchange']=='Binance' else {}
 r['intel']=d
 r['quant_score']=None
 if not d or 'error' in d or time.time()-d['time']>30 or r['side']=='WAIT':
  r['confirmed']=False
  return
 sign=1 if r['side']=='LONG' else -1
 votes={'structure':bool(r['confirmed']),'book':d['imbalance']*sign>.08,'flow':d['flow']*sign>.08,'volume':d['volume']>1.4,'oi':d['oi']>0,'funding':d['funding']*sign<.03,'sweep':d['sweep_long' if sign==1 else 'sweep_short']}
 r['votes']=votes
 r['quant_score']=round(100*sum(votes.values())/len(votes))
 r['research_candidate']=all(votes.values())
 r['confirmed']=False  # Unvalidated model: never publish actionable signals
def paper(rows,prices):
 with lock:
  for id,ex,s,side,entry,tp,sl,qty in db.execute('select id,exchange,symbol,side,entry,tp,sl,qty from trades where closed is null').fetchall():
   p=prices.get((ex,s))
   if p is None:continue
   if (side=='LONG' and (p>=tp or p<=sl)) or (side=='SHORT' and (p<=tp or p>=sl)):
    pnl=(p-entry)*qty*(1 if side=='LONG' else -1)-.0006*qty*(p+entry)
    db.execute('update trades set closed=?,pnl=? where id=?',(time.time(),pnl,id))
  balance=1000+db.execute('select coalesce(sum(pnl),0) from trades').fetchone()[0]
  active=db.execute('select count(*) from trades where closed is null').fetchone()[0]
  if False:  # Pause new paper entries until execution and validation are rebuilt.
   for r in rows:
    if not r['confirmed'] or not r['tp'] or not r['sl'] or r['tp']<=0 or r['sl']<=0:continue
    if not ((r['side']=='SHORT' and r['tp']<r['price']<r['sl']) or (r['side']=='LONG' and r['sl']<r['price']<r['tp'])):continue
    if not any((0<=(h-r['price'])/h<=.01 if r['side']=='SHORT' else 0<=(r['price']-l)/l<=.01) for _,h,l in r['ranges'] if h>0 and l>0):continue
    if abs(r['sl']-r['price'])*300/r['price']+0.36>balance*.02:continue
    recent=db.execute('select count(*) from trades where exchange=? and symbol=? and opened>?',(r['exchange'],r['symbol'],time.time()-3600)).fetchone()[0]
    if recent:continue
    db.execute('insert into trades(exchange,symbol,side,entry,tp,sl,qty,opened) values(?,?,?,?,?,?,?,?)',(r['exchange'],r['symbol'],r['side'],r['price'],r['tp'],r['sl'],300/r['price'],time.time()))
    break
  db.commit()
  state['balance']=balance
history_pool=ThreadPoolExecutor(max_workers=2)
intel_pool=ThreadPoolExecutor(max_workers=3)
intel_job=None
def load_batch(ex,batch):
 with ThreadPoolExecutor(max_workers=4) as pool:
  list(pool.map(lambda t:scan_one(ex,t),batch))
def scan_loop():
 global intel_job
 while True:
  start=time.time();rows=[];prices={};errors={};coverage={}
  with lock:state['scan_started']=start
  progress('Начало сканирования',scanned=0,total=0,scan_started=start,next_scan=start+180)
  print('SCAN START',flush=True)
  for ex in [ACTIVE_EXCHANGE]:
   try:
    progress('Запрос реальных котировок '+ex)
    print('FETCH '+ex,flush=True)
    ts=tickers(ex);print(ex+' TICKERS '+str(len(ts)),flush=True);prices.update({(ex,t[0]):t[1] for t in ts})
    raw_count=len(ts)
    ts=[t for t in ts if math.isfinite(turnover.get((ex,t[0]),0)) and turnover.get((ex,t[0]),0)>MIN_TURNOVER]
    # Rotate historical requests in bounded batches to respect API limits.
    missing=[t for t in ts if (ex,t[0]) not in cache or time.time()-cache[(ex,t[0])][0]>=900]
    ready=[t for t in ts if t not in missing]
    eligible=[t for t in missing if time.time()-retry.get((ex,t[0]),0)>120]
    batch=sorted(eligible,key=lambda t:retry.get((ex,t[0]),0))[:40]
    # History is refreshed independently from the live ticker scan.
    if batch:history_pool.submit(load_batch,ex,batch)
    # Daily extrema are evaluated for every ticker even without history.
    batch=ts
    progress(ex+': получено '+str(len(ts))+' токенов',total=len(ts)+sum(v['total'] for v in coverage.values()))
    for i,t in enumerate(batch,1):
     r=scan_one(ex,t,False)
     if r:
      r['turnover24']=turnover[(ex,t[0])]
      rows.append(r)
     if i%20==0 or i==len(batch):
      progress(ex+': '+str(i)+' / '+str(len(batch))+' — '+t[0],scanned=i+sum(v['total'] for v in coverage.values()),rows=list(rows))
    coverage[ex]=dict(total=len(ts),excluded_low_turnover=raw_count-len(ts),cached=sum((ex,t[0]) in cache for t in ts),history_errors=sum(k[0]==ex for k in failures))
   except Exception as e:errors[ex]=str(e);print(ex+' ERROR '+str(e),flush=True)
   with lock:state.update(rows=list(rows),errors=dict(errors),coverage=dict(coverage),updated=time.time())
  rows.sort(key=lambda r:(sum(x in ['30д','7д','24ч'] for x in r['high']+r['low']),r['confirmed'],r['score']),reverse=True)
  candidates=[r for r in rows if r['exchange']=='Binance' and r['side']!='WAIT' and any((h-r['price'])/h<=.01 if r['side']=='SHORT' else (r['price']-l)/l<=.01 for _,h,l in r['ranges'])]
  candidates.sort(key=lambda r:intel_retry.get(r['symbol'],0))
  if candidates and (intel_job is None or intel_job.done()):
   intel_job=history_pool.submit(lambda batch: list(intel_pool.map(enrich,batch)),candidates[:12])
  near=[r for r in rows if any(min((h-r['price'])/h,(r['price']-l)/l)<=.10 for _,h,l in r['ranges'])]
  near.sort(key=lambda r:(quick_cache.get((r['exchange'],r['symbol']),(0,[]))[0],-r['turnover24']))
  progress('Приоритетная загрузка свечей для кандидатов')
  with ThreadPoolExecutor(max_workers=6) as pool:
   list(pool.map(quick_history,near[:48]))
  for r in rows:assess(r)
  rows.sort(key=lambda r:(r['confirmed'],r['quant_score'] or 0,r['score']),reverse=True)
  try:paper(rows,prices)
  except Exception as e:errors['paper']=str(e)
  with lock:state.update(rows=rows,errors=errors,coverage=coverage,updated=time.time(),asia_active=datetime.now(timezone.utc).hour<9)
  progress('Проход завершён' if rows else 'Нет котировок: проверьте ошибки API',next_scan=start+180)
  print('SCAN COMPLETE '+str(len(rows))+' rows '+str(errors),flush=True)
  time.sleep(max(1,180-(time.time()-start)))
@app.route('/analyze')
def analyze_token():
 import re
 ex=ACTIVE_EXCHANGE
 raw=request.args.get('symbol','').upper().strip().replace('/','').replace('_','')
 if ex not in ('Binance','MEXC') or not re.fullmatch(r'[A-Z0-9]{1,30}',raw):return jsonify(error='Некорректный токен или биржа'),400
 base=raw[:-4] if raw.endswith('USDT') else raw
 sym=base+('USDT' if ex=='Binance' else '_USDT')
 try:
  if ex=='Binance':
   t=get('https://fapi.binance.com/fapi/v1/ticker/24hr',{'symbol':sym})
   p=float(t['lastPrice']); v=float(t['quoteVolume'])
  else:
   t=get('https://contract.mexc.com/api/v1/contract/ticker',{'symbol':sym})['data']
   p=float(t['lastPrice']);v=float(t['amount24'])
  def short_bars(interval):
   if ex=='Binance':
    data=get('https://fapi.binance.com/fapi/v1/klines',{'symbol':sym,'interval':interval+'m','limit':31})
    return [(float(x[2]),float(x[3]),float(x[4])) for x in data[:-1]]
   now=int(time.time())
   d=get('https://contract.mexc.com/api/v1/contract/kline/'+sym,{'interval':'Min'+interval,'start':now-31*int(interval)*60,'end':now})['data']
   return list(zip(map(float,d['high']),map(float,d['low']),map(float,d['close'])))[:-1]
  with ThreadPoolExecutor(max_workers=3) as pool:
   series=list(pool.map(short_bars,['1','5','15']))
  def impulse(b):
   if len(b)<21:raise ValueError('Недостаточно минутных свечей')
   c=[x[2] for x in b]
   atr=sum(max(b[i][0]-b[i][1],abs(b[i][0]-c[i-1]),abs(b[i][1]-c[i-1])) for i in range(len(b)-14,len(b)))/14
   if atr<=0:raise ValueError('Нулевая волатильность')
   fast=sum(c[-5:])/5;slow=sum(c[-20:])/20
   return (.6*(fast-slow)+.4*(c[-1]-c[-4]))/atr,atr,fast
  signals=[impulse(b) for b in series]
  score=sum(w*x[0] for w,x in zip([.5,.3,.2],signals))
  side='LONG' if score>0 else 'SHORT' if score<0 else 'NEUTRAL'
  atr=signals[0][1]; anchor=signals[0][2]
  lo=max(0,anchor-.2*atr);hi=anchor+.2*atr
  aligned=all(x[0]*score>0 for x in signals)
  result=dict(side=side,lo=lo,hi=hi,in_zone=lo<=p<=hi,strength=abs(score),aligned=aligned,frames=[round(x[0],3) for x in signals])
  with lock:
   if side in ('LONG','SHORT'):
    now=time.time()
    recent=db.execute('select count(*) from forecasts where exchange=? and symbol=? and created>?',(ex,sym,now-60)).fetchone()[0]
    if not recent:
     db.executemany('insert into forecasts(exchange,symbol,side,price,created,horizon) values(?,?,?,?,?,?)',[(ex,sym,side,p,now,h) for h in (1,5,15,30,60)])
     db.commit()
  return jsonify(symbol=sym,exchange=ex,price=p,turnover=v,forecast=result,updated=time.time(),validated=False)
 except Exception as e:return jsonify(error=str(e)),502
def evaluate_forecasts():
 while True:
  try:
   now=time.time()
   with lock:
    pending=db.execute('select id,exchange,symbol,side,price,created,horizon from forecasts where observed is null and created+horizon*60<=? order by created limit 100',(now,)).fetchall()
   for i,ex,sym,side,p,created,h in pending:
    if ex!=ACTIVE_EXCHANGE:continue
    target=created+h*60
    if now-target>30:
     with lock:
      db.execute('update forecasts set observed=? where id=?',(now,i));db.commit()
     continue
    try:
     if ex=='Binance':actual=float(get('https://fapi.binance.com/fapi/v1/ticker/price',{'symbol':sym})['price'])
     else:actual=float(get('https://contract.mexc.com/api/v1/contract/ticker',{'symbol':sym})['data']['lastPrice'])
     observed=time.time()
     with lock:
      if observed-target<=30:
       db.execute('update forecasts set observed=?,actual=?,correct=? where id=?',(observed,actual,int((actual-p)*(1 if side=='LONG' else -1)>0),i))
      else:db.execute('update forecasts set observed=? where id=?',(observed,i))
      db.commit()
    except Exception:continue
  except Exception as e:print('FORECAST AUDIT',str(e),flush=True)
  time.sleep(5)
@app.route('/forecast-stats')
def forecast_stats():
 with lock:
  rows=db.execute('select horizon,count(actual),sum(correct),sum(case when observed is null then 1 else 0 end),sum(case when observed is not null and actual is null then 1 else 0 end) from forecasts group by horizon').fetchall()
 return jsonify([dict(horizon=h,checked=n,correct=c or 0,pending=p,missed=m) for h,n,c,p,m in rows])
@app.route('/healthz')
def health():return 'ok'
@app.route('/api')
def api():
 global MIN_TURNOVER, ACTIVE_EXCHANGE
 if request.args.get('exchange') in ('MEXC','Binance'):ACTIVE_EXCHANGE=request.args['exchange']
 if 'min_turnover' in request.args:
  try:
   value=float(request.args['min_turnover'])
   if math.isfinite(value) and 0<=value<=10000000000:MIN_TURNOVER=value
  except (ValueError,TypeError):pass
 with lock:
  trades=db.execute('select exchange,symbol,side,entry,tp,sl,opened,closed,pnl from trades order by id desc limit 100').fetchall()
  return jsonify(dict(state,trades=trades,min_turnover=MIN_TURNOVER,active_exchange=ACTIVE_EXCHANGE,scanner_alive=bool(scanner_thread and scanner_thread.is_alive())))
@app.route('/')
def home():return render_template_string(HTML)
HTML="""<!doctype html><html lang="ru"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>EXTREME HUNTER PRO</title><style>*{box-sizing:border-box}body{overflow-wrap:anywhere;max-width:100%;background:#062e32;color:#f5eddb;font:15px system-ui;margin:16px}h1{font-size:23px;color:#e6c574}section,article{background:#103f43;border:1px solid #806b3b;border-radius:14px;padding:14px;margin:10px 0}small{color:#a8b9ce}.LONG{color:#46e4a0}.SHORT{color:#ff8290}select{background:#103f43;color:white;padding:10px;border-radius:8px}b{font-size:18px}header{border:2px solid #b99a52;border-radius:18px;padding:18px;text-align:center;background:linear-gradient(135deg,#07565b,#092b30)}.ornament{color:#e6c574;letter-spacing:8px;font-size:24px}h2{color:#e6c574;font-size:19px}button{background:#e6c574;color:#082e32;border:0;border-radius:8px;font-weight:bold}article{border-left:4px solid #b99a52}progress{accent-color:#e6c574}</style><header><div class="ornament">◇ ❖ ◇ ❖ ◇</div><div style="font-size:36px">🦅</div><h1>FUTURES EXTREME HUNTER PRO</h1><b>QAZAQ EDITION · БҮРКІТ</b><p>Ақыл. Тәртіп. Сабыр.</p><div class="ornament">◇ ❖ ◇ ❖ ◇</div></header><small>ЛАБОРАТОРИЯ — исследовательские прогнозы, не проверены на доходность • Настраиваемый оборот 24ч • USDT Futures • 1–10% • 24ч / 7д / 30д • x3 • сканирование каждые 3 минуты</small><section><h2>Активная биржа</h2><select id="activeExchange" style="width:100%"><option>MEXC</option><option>Binance</option></select><p id="exchangeStatus"></p></section><section><h2>БҮРКІТ · Анализ токена</h2><input id="tokenInput" placeholder="Например XRP или SOL" maxlength="30" style="box-sizing:border-box;width:100%;padding:12px;background:#062e32;color:white;border:1px solid #b99a52;border-radius:8px"><small>Биржа выбирается общим переключателем выше.</small><button id="tokenAnalyze" style="padding:12px;margin:8px">Анализировать</button><div id="forecastStats" style="white-space:pre-wrap"></div><div id="tokenResult" style="white-space:pre-wrap"></div><small>Исследовательский прогноз, доходность не подтверждена.</small></section><section id="status">Загрузка реальных котировок...</section><section><h2>Бақылау · Монитор сканирования</h2><b id="stage">Ожидание запуска</b><p id="counter">0 / 0</p><progress id="bar" value="0" max="1" style="width:100%"></progress><p id="next"></p><button id="manual" style="padding:12px;width:100%">Обновить монитор</button><div id="events" style="max-height:220px;overflow:auto;font:12px monospace"></div></section><select id="filter"><option value="">Все биржи</option><option>Binance</option><option>MEXC</option></select><section><label for="volumeSlider">Минимальный оборот 24ч (USDT)</label><input id="volumeSlider" type="range" min="0" max="10000000" step="10000" value="1000000" style="width:100%;accent-color:#e6c574"><input id="volumeInput" type="number" min="0" max="10000000000" step="1" value="1000000" style="width:90%;padding:10px"><button id="volumeApply" style="padding:10px;margin-top:8px">Применить оборот</button><p id="volumeStatus"></p><small>0 — без ограничения. Новый порог применяется при следующем проходе сканера.</small></section><section><label for="distance">Расстояние до экстремума: <b id="pct">1%</b></label><input id="distance" type="range" min="1" max="10" step="1" value="1" style="width:100%;accent-color:#e6c574"><small>1% — ближе к вершине или дну; 10% — шире зона поиска. Новые демо-сделки приостановлены на время аудита.</small></section><div id="rows"></div><section>Азия: 03:00–12:00 Минск (00:00–09:00 UTC). Экстремумы с момента запуска наблюдения; приоритет 30д / 7д / 24ч.</section><h2>Қазына · Журнал демо-сделок</h2><div id="journal"></div><script>
const fmt=x=>x==null?'нет данных':Number(x).toPrecision(7);
document.getElementById('tokenAnalyze').onclick=async()=>{const out=document.getElementById('tokenResult'),btn=document.getElementById('tokenAnalyze');btn.disabled=true;out.textContent='Получение свежих свечей...';try{const q=new URLSearchParams({symbol:document.getElementById('tokenInput').value,exchange:document.getElementById('activeExchange').value});const res=await fetch('/analyze?'+q,{cache:'no-store'});const d=await res.json();if(d.error)throw Error(d.error);const f=d.forecast;out.textContent=[d.symbol+' · '+d.exchange,'Цена: '+fmt(d.price),'Оборот 24ч: '+Number(d.turnover).toLocaleString('ru-RU')+' USDT',d.turnover<=Number(document.getElementById('volumeInput').value)?'Внимание: оборот ниже порога сканера':'',f?'Прогноз: '+f.side:'Нет направленного прогноза',f?'Тестовый диапазон: '+fmt(f.lo)+' — '+fmt(f.hi):'',f?(f.in_zone?'Цена в зоне':'Цена вне зоны'):'',f&&f.frames?'Импульс 1м / 5м / 15м: '+f.frames.join(' / '):'',f?(f.aligned?'Таймфреймы согласованы':'Таймфреймы расходятся — повышенная неопределенность'):'','Модель не проверена на прибыльность'].filter(Boolean).join('\\n');}catch(e){out.textContent='Ошибка: '+e.message;}finally{btn.disabled=false;}};async function auditStats(){try{const a=await(await fetch('/forecast-stats',{cache:'no-store'})).json();document.getElementById('forecastStats').textContent='Проверка направления (не доходность): '+(a.length?a.map(x=>x.horizon+'м: '+x.correct+'/'+x.checked+' | ожидание '+x.pending+' | пропущено '+x.missed).join(' · '):'Пока нет записей');}catch(e){document.getElementById('forecastStats').textContent='Статистика недоступна';}}auditStats();setInterval(auditStats,10000);let latest=null;const ae=document.getElementById('activeExchange');ae.value=localStorage.getItem('activeExchange')||'MEXC';ae.onchange=()=>{localStorage.setItem('activeExchange',ae.value);refresh();};const vs=document.getElementById('volumeSlider'),vi=document.getElementById('volumeInput');vi.value=localStorage.getItem('minTurnover')||'1000000';vs.value=Math.min(Number(vi.value),10000000);let appliedVolume=Number(vi.value);vs.oninput=()=>{vi.value=vs.value;};vi.oninput=()=>{vs.value=Math.min(Number(vi.value),10000000);};document.getElementById('volumeApply').onclick=()=>{if(!vi.checkValidity()||vi.value==='')return;appliedVolume=Number(vi.value);localStorage.setItem('minTurnover',String(appliedVolume));refresh();};async function refresh(){try{let d=latest=await(await fetch('/api?min_turnover='+encodeURIComponent(appliedVolume)+'&exchange='+encodeURIComponent(ae.value),{cache:'no-store'})).json();document.getElementById('exchangeStatus').textContent='Активна: '+d.active_exchange+' · новый проход до 3 минут';d.rows=d.rows.filter(r=>r.exchange===d.active_exchange);document.getElementById('volumeStatus').textContent='Порог сервера: '+Number(d.min_turnover).toLocaleString('ru-RU')+' USDT';document.getElementById('stage').textContent=d.stage||'Запуск сканера';document.getElementById('counter').textContent='Проверено '+(d.scanned||0)+' / '+(d.total||0)+' | Получено строк: '+d.rows.length;document.getElementById('bar').max=d.total||1;document.getElementById('bar').value=d.scanned||0;document.getElementById('next').textContent=d.next_scan?'Следующий проход: '+new Date(d.next_scan*1000).toLocaleTimeString():'';document.getElementById('events').textContent=(d.events||[]).slice().reverse().map(e=>new Date(e.time*1000).toLocaleTimeString()+' '+e.message).join('\\n');document.getElementById('events').style.whiteSpace='pre-wrap';statusEl.textContent='Сканер: '+(d.scanner_alive?'работает':'остановлен')+' | Баланс: '+d.balance.toFixed(2)+' USDT | Азия: '+(d.asia_active?'активна':'вне окна')+' | '+(d.updated?new Date(d.updated*1000).toLocaleString():'первый проход')+' | '+JSON.stringify(d.coverage)+' | '+JSON.stringify(d.errors);document.getElementById('rows').innerHTML=d.rows.filter(r=>!filter.value||r.exchange===filter.value).map(r=>{let z=Number(distance.value)/100;let high=r.ranges.filter(([a,h,l])=>h>0&&(h-r.price)/h>=0&&(h-r.price)/h<=z).map(([a,h])=>a+' ('+((h-r.price)/h*100).toFixed(2)+'%)');let low=r.ranges.filter(([a,h,l])=>l>0&&(r.price-l)/l>=0&&(r.price-l)/l<=z).map(([a,h,l])=>a+' ('+((r.price-l)/l*100).toFixed(2)+'%)');let side=high.length&&low.length?'WAIT':high.length?'SHORT':low.length?'LONG':'WAIT';let risk=Number(r.risk);let tp=null,sl=null;if(risk>0&&side!=='WAIT'){tp=r.price+(side==='SHORT'?-3:3)*risk;sl=r.price+(side==='SHORT'?1:-1)*risk;if(tp<=0||sl<=0||!(side==='SHORT'?tp<r.price&&r.price<sl:sl<r.price&&r.price<tp)){tp=null;sl=null;}}return {...r,high,low,side:r.forecast?r.forecast.side:'ЗАГРУЗКА',tp:null,sl:null,confirmed:false};}).filter(r=>r.high.length||r.low.length).map(r=>'<article><b>'+r.symbol+'</b> · '+r.exchange+' <strong class="'+r.side+'">'+r.side+'</strong><p>Максимум: '+r.high.join(', ')+' | Минимум: '+r.low.join(', ')+'</p><p>Оборот 24ч: '+Number(r.turnover24).toLocaleString('ru-RU',{maximumFractionDigits:0})+' USDT</p><p>Цена '+fmt(r.price)+'</p><p>Тестовая зона входа: '+(r.forecast?fmt(r.forecast.lo)+' — '+fmt(r.forecast.hi):(r.history_error?'Ошибка свечей: '+String(r.history_error).replace(/[<>&]/g,''):'Загрузка свечей'))+' | '+(r.forecast?(r.forecast.in_zone?'Цена в зоне':'Цена вне зоны'):'')+'</p><small>'+(r.confirmed?'Подтверждение алгоритмов':'Прогноз не подтвержден тестированием')+' | Сила тренда: '+(r.forecast?r.forecast.strength.toFixed(2):'нет данных')+' | '+(r.intel&&r.intel.imbalance!=null?'Стакан '+(r.intel.imbalance*100).toFixed(1)+'% · Поток '+(r.intel.flow*100).toFixed(1)+'% · OI '+r.intel.oi.toFixed(2)+'% · Funding '+r.intel.funding.toFixed(4)+'% · Объем x'+r.intel.volume.toFixed(2):'Расширенные данные ожидаются')+'</small></article>').join('')||(!d.updated?'Первое сканирование...':Object.keys(d.errors).length?'Нет совпадений; проверьте ошибки бирж выше':'В выбранной зоне нет токенов. Ближайшие: '+d.rows.filter(r=>!filter.value||r.exchange===filter.value).map(r=>({s:r.symbol,e:r.exchange,v:Math.min(...r.ranges.flatMap(([a,h,l])=>[Math.abs(h-r.price)/h*100,Math.abs(r.price-l)/l*100]))})).sort((a,b)=>a.v-b.v).slice(0,10).map(r=>'<p>'+r.s+' '+r.e+' — '+r.v.toFixed(2)+'%</p>').join(''));document.getElementById('journal').innerHTML=d.trades.map(t=>'<article>'+t[0]+' '+t[1]+' '+t[2]+' | Вход '+fmt(t[3])+' | '+(t[7]?'PnL '+t[8].toFixed(2):'Открыта')+'</article>').join('')||'Нет сделок';}catch(e){statusEl.textContent='Ошибка обновления: '+e;}}
const statusEl=document.getElementById('status');const filter=document.getElementById('filter');const distance=document.getElementById('distance');distance.value=localStorage.getItem('extremeDistance')||'1';document.getElementById('pct').textContent=distance.value+'%';distance.oninput=()=>{document.getElementById('pct').textContent=distance.value+'%';localStorage.setItem('extremeDistance',distance.value);refresh();};filter.onchange=refresh;refresh();document.getElementById('manual').onclick=refresh;setInterval(refresh,2000);
</script></html>"""
def loop():
 while True:
  try:scan_loop()
  except Exception as e:
   import traceback
   traceback.print_exc()
   with lock:state['errors']['scanner']=str(e)
   time.sleep(5)
scanner_guard=threading.Lock()
scanner_thread=None
@app.before_request
def ensure_scanner():
 global scanner_thread
 with scanner_guard:
  if scanner_thread is None or not scanner_thread.is_alive():
   scanner_thread=threading.Thread(target=loop,daemon=True)
   scanner_thread.start()
   if not any(t.name=='forecast-audit' for t in threading.enumerate()):threading.Thread(target=evaluate_forecasts,name='forecast-audit',daemon=True).start()
   print('SCANNER STARTED FROM REQUEST',flush=True)

