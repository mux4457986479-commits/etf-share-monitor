from pathlib import Path
from concurrent.futures import ThreadPoolExecutor,as_completed
from datetime import datetime,timedelta,timezone
import requests,json,time,sys,traceback,csv,os
R=Path(__file__).resolve().parent;RAW=R/'raw';RAW.mkdir(exist_ok=True)
TZ=timezone(timedelta(hours=8));NOW=datetime.now(TZ);END=NOW.strftime('%Y-%m-%d');START=(NOW-timedelta(days=int(os.environ.get('ETF_LOOKBACK_DAYS','400')))).strftime('%Y-%m-%d')
BASKET=[('510050','上证50ETF华夏','上证50'),('510300','沪深300ETF华泰柏瑞','沪深300'),('510310','沪深300ETF易方达','沪深300'),('510330','沪深300ETF华夏','沪深300'),('159922','中证500ETF嘉实','中证500'),('510500','中证500ETF南方','中证500'),('512500','中证500ETF华夏','中证500'),('159845','中证1000ETF华夏','中证1000'),('512100','中证1000ETF南方','中证1000'),('560010','中证1000ETF广发','中证1000'),('159915','创业板ETF易方达','创业板'),('159952','创业板ETF广发','创业板'),('588000','科创50ETF华夏','科创50'),('588080','科创50ETF易方达','科创50')]
ERRORS=[]
def get(url,p,name,ref,force=False):
 f=RAW/(name+'.json')
 if f.exists() and (not force or '--cached' in sys.argv):return json.loads(f.read_text(encoding='utf-8'))
 for attempt in range(2):
  try:
   s=requests.Session();s.trust_env=False;q=s.get(url,params=p,headers={'User-Agent':'Mozilla/5.0','Referer':ref},timeout=(10,28));q.raise_for_status();j=q.json();f.write_text(json.dumps(j,ensure_ascii=False),encoding='utf-8');return j
  except Exception:
   if attempt:raise
   time.sleep(1)
def sz(c,start=START,end=END):
 begin=datetime.fromisoformat(start);finish=datetime.fromisoformat(end)
 if (finish-begin).days>170:
  result={}
  while begin<=finish:
   stop=min(begin+timedelta(days=169),finish)
   result.update(sz(c,begin.strftime('%Y-%m-%d'),stop.strftime('%Y-%m-%d')))
   begin=stop+timedelta(days=1)
  return result
 out=[];page=1
 while True:
  j=get('https://www.szse.cn/api/report/ShowReport/data',{'SHOWTYPE':'JSON','CATALOGID':'scsj_fund_jjgm','TABKEY':'tab1','jjlb':'ETF','txtDm':c,'txtStart':start,'txtEnd':end,'PAGENO':page},f'sz_{c}_{start}_{end}_{page}','https://www.szse.cn/',force=end==END)
  block=j[0];a=block.get('data')or[];out.extend(a);total=int(block['metadata'].get('pagecount')or 1)
  if page>=total:break
  page+=1
  if page>60:raise ValueError('SZ pagination limit')
 result={}
 for x in out:
  if x['fund_code'].strip()!=c:raise ValueError('SZ code mismatch')
  date=x['size_date'];result[date]=float(x['current_size'].replace(',',''))/10000
 return result
def sh(date):
 j=get('https://query.sse.com.cn/commonQuery.do',{'isPagination':'true','pageHelp.pageSize':'10000','pageHelp.pageNo':'1','sqlId':'COMMON_SSE_ZQPZ_ETFZL_XXPL_ETFGM_SEARCH_L','STAT_DATE':date},'sh_'+date,'https://www.sse.com.cn/',force=date>=(NOW-timedelta(days=3)).strftime('%Y-%m-%d'))
 a=j.get('result')or[]
 if not a:raise ValueError('empty SSE day '+date)
 if any(x.get('STAT_DATE')!=date for x in a):raise ValueError('SSE date mismatch')
 return date,{x['SEC_CODE']:float(x['TOT_VOL'])/10000 for x in a}
def nav(c):
 out={};page=1
 while True:
  j=get('https://api.fund.eastmoney.com/f10/lsjz',{'fundCode':c,'pageIndex':page,'pageSize':100,'startDate':START,'endDate':END},f'nav_{c}_{END}_{page}','https://fundf10.eastmoney.com/',force=True)
  a=(j.get('Data')or{}).get('LSJZList')or[]
  if not a:break
  for x in a:out[x['FSRQ']]={'nav':float(x['DWJZ'])if x.get('DWJZ')else None,'event':x.get('FHSP')or x.get('FHFCZ')or ''}
  if len(out)>=int(j.get('TotalCount')or len(out)):break
  page+=1
  if page>60:raise ValueError('NAV pagination limit')
 if not out:raise ValueError('empty NAV history '+c)
 return out
def index_history():
 codes=['sh000001','sz399006','sh000016','sh000300','sh000905','sh000852','sh000688','sh000680'];out={}
 def fetch_index(code):
  j=get('https://web.ifzq.gtimg.cn/appstock/app/fqkline/get',{'param':code+',day,,,640,qfq'},'index_'+code+'_'+END,'https://gu.qq.com/',force=True)
  z=j.get('data',{}).get(code,{});a=z.get('day')or z.get('qfqday')or[]
  values=[{'date':r[0],'close':float(r[2])}for r in a if START<=r[0]<=END]
  if not values:raise ValueError('empty index '+code)
  return code,values
 with ThreadPoolExecutor(max_workers=4)as pool:
  jobs={pool.submit(fetch_index,c):c for c in codes}
  for future in as_completed(jobs):
   try:c,a=future.result();out[c]=a
   except Exception as ex:ERRORS.append({'kind':'index','key':jobs[future],'error':str(ex)[:180]})
 return out

def main():
 shares={};navs={};print('Reading SZ calendar',flush=True)
 shares['159915']=sz('159915');dates=sorted(shares['159915']);assert len(dates)>21
 year_start=sz('159915',NOW.strftime('%Y')+'-01-01',NOW.strftime('%Y')+'-01-15');yd=min(year_start);year={c:None for c,_,_ in BASKET};year['159915']=year_start[yd]
 def job_sz(c):return c,sz(c),sz(c,yd,yd)
 jobs={}
 with ThreadPoolExecutor(max_workers=4)as pool:
  for c,_,_ in BASKET:
   if c.startswith('15')and c!='159915':jobs[pool.submit(job_sz,c)]=('sz',c)
  for date in dates+[yd]:jobs[pool.submit(sh,date)]=('sh',date)
  for c,_,_ in BASKET:jobs[pool.submit(nav,c)]=('nav',c)
  for future in as_completed(jobs):
   kind,key=jobs[future]
   try:
    value=future.result()
    if kind=='sz':shares[key]=value[1];year[key]=value[2].get(yd)
    elif kind=='nav':navs[key]=value
    else:
     date,values=value
     for c,_,_ in BASKET:
      if c.startswith('15'):continue
      if date==yd:year[c]=values.get(c)
      else:shares.setdefault(c,{})[date]=values.get(c)
   except Exception as ex:ERRORS.append({'kind':kind,'key':key,'error':type(ex).__name__+': '+str(ex)[:180]})
 print('Fetched',len(dates),'dates; errors',len(ERRORS),flush=True)
 rows=[]
 for c,name,group in BASKET:
  flagged={}
  for z,date in enumerate(dates):
   current=shares.get(c,{}).get(date);previous=shares.get(c,{}).get(dates[z-1])if z else None
   nv=navs.get(c,{}).get(date,{});oldnav=navs.get(c,{}).get(dates[z-1],{}).get('nav')if z else None
   flag=nv.get('event')or '';ratio=current/previous if current and previous else None
   if ratio and oldnav and nv.get('nav')and (ratio>1.4 or ratio<.7)and abs(ratio*nv['nav']/oldnav-1)<.06:flag='疑似份额折算，暂停变动估算'
   if flag:flagged[date]=flag
  for i,date in enumerate(dates):
   value=shares.get(c,{}).get(date);nv=navs.get(c,{}).get(date,{});pr=shares.get(c,{}).get(dates[i-1])if i else None
   prevnv=navs.get(c,{}).get(dates[i-1],{}).get('nav')if i else None
   event=flagged.get(date,'');ratio=value/pr if value and pr else None
   if ratio and prevnv and nv.get('nav')and (ratio>1.4 or ratio<.7)and abs(ratio*nv['nav']/prevnv-1)<.06:event='疑似份额折算，暂停变动估算'
   def delta(n):
    if i<n or value is None:return None
    a=[shares.get(c,{}).get(d)for d in dates[i-n:i+1]]
    return value-a[0]if all(x is not None for x in a)and not any(d in flagged for d in dates[i-n+1:i+1])else None
   change=delta(1);unit=nv.get('nav');row={'date':date,'code':c,'name':name,'group':group,'shares':value,'delta':change,'pct':change/pr*100 if change is not None and pr else None,'d5':delta(5),'d20':delta(20),'base_delta':value-year[c]if value is not None and year.get(c)is not None and not event else None,'year_ratio':value/year[c]*100 if value is not None and year.get(c)else None,'nav':unit,'aum':value*unit if value is not None and unit else None,'flow':change*unit if change is not None and unit and not event else None,'event':event};rows.append(row)
 complete=[dt for dt in dates if sum(x['date']==dt and x['shares']is not None for x in rows)==len(BASKET)]
 payload={'title':'宽基ETF份额监控','generated':datetime.now(TZ).isoformat(),'requestedEnd':END,'dates':dates,'commonDate':complete[-1]if complete else None,'latestDate':dates[-1],'yearBase':yd,'basket':[{'code':c,'name':n,'group':g}for c,n,g in BASKET],'rows':rows,'errors':ERRORS,'sources':[{'name':'上交所ETF基金规模（万份转亿份）','url':'https://query.sse.com.cn/commonQuery.do','parameters':'sqlId=COMMON_SSE_ZQPZ_ETFZL_XXPL_ETFGM_SEARCH_L; STAT_DATE=统计日期'},{'name':'深交所基金规模（万份转亿份）','url':'https://www.szse.cn/api/report/ShowReport/data','parameters':'CATALOGID=scsj_fund_jjgm; jjlb=ETF; txtDm=基金代码; txtStart/txtEnd=日期; PAGENO=分页'},{'name':'天天基金历史单位净值','url':'https://api.fund.eastmoney.com/f10/lsjz','parameters':'fundCode; FSRQ=净值日期; DWJZ=单位净值; 按TotalCount分页'}]}
 payload['indices']=index_history();payload['uiVersion']='mobile-v2'
 nav_complete=[dt for dt in dates if sum(x['date']==dt and x['shares']is not None and x['nav']is not None for x in rows)==len(BASKET)]
 payload['completeNAVDate']=nav_complete[-1]if nav_complete else None
 if not payload['completeNAVDate']:raise ValueError('No complete NAV date; retain old dashboard')
 payload['sources'].append({'name':'腾讯指数历史日线','url':'https://web.ifzq.gtimg.cn/appstock/app/fqkline/get','parameters':'日线收盘；仅叠加展示，不用于推断国家队成本'})
 assert len({(x['code'],x['date'])for x in rows})==len(rows)
 if not any(x['shares']is not None for x in rows):raise ValueError('no valid data; old dashboard retained')
 txt=json.dumps(payload,ensure_ascii=False,allow_nan=False);(R/'data.json.tmp').write_text(txt,encoding='utf-8');os.replace(R/'data.json.tmp',R/'data.json')
 html=(R/'template.html').read_text(encoding='utf-8').replace('__PAYLOAD__',txt.replace('</','<\\/'));(R/'看板.html.tmp').write_text(html,encoding='utf-8');os.replace(R/'看板.html.tmp',R/'看板.html')
 with (R/'ETF份额逐日明细.csv').open('w',encoding='utf-8-sig',newline='')as f:
  w=csv.DictWriter(f,fieldnames=list(rows[0]));w.writeheader();w.writerows(rows)
 (R/'validation.json').write_text(json.dumps({'funds':len(BASKET),'rows':len(rows),'days':len(dates),'commonDate':payload['commonDate'],'errors':ERRORS,'units':'份额亿份；金额亿元'},ensure_ascii=False,indent=2),encoding='utf-8');print('DONE',payload['commonDate'],flush=True)
if __name__=='__main__':
 try:main()
 except Exception:
  (R/'更新失败.log').write_text(traceback.format_exc(),encoding='utf-8');raise
