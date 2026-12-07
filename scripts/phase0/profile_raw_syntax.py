import csv,glob,collections,re,os
os.chdir('/tmp/p08_profil/raw/application_logs')
files=sorted(glob.glob('year=*/month=*/day=*/application_logs.csv'))
tot=0;bad=collections.Counter();K=['environment','region','event_type','severity','status_code','user_type','channel','dependency','is_sla_breach','error_code','app_id','team_id','service_name','endpoint','retry_count']
vals={k:collections.Counter() for k in K};ids=collections.Counter();req=collections.Counter();ncols=collections.Counter();per=collections.Counter()
rtmin=10**9;rtmax=-1;h0=None;exdup=[]
for f in files:
    y,m,d=[p.split('=')[1] for p in f.split('/')[:3]];part=f"{y}-{m}-{d}"
    with open(f,newline='',encoding='utf-8') as fh:
        r=csv.reader(fh);h=next(r)
        if h0 is None:h0=h
        elif h!=h0: bad['header_diff:'+f]+=1
        for row in r:
            tot+=1;ncols[len(row)]+=1
            if len(row)!=len(h): bad['bad_ncols']+=1;continue
            x=dict(zip(h,row));per[part]+=1
            for k in K: vals[k][x[k]]+=1
            ids[x['event_id']]+=1;req[x['request_id']]+=1
            if x['event_date']!=part: bad['event_date!=partition']+=1
            if not x['event_ts'].startswith(x['event_date']): bad['ts!=event_date']+=1
            if x['event_ts'] and x['event_hour'] and x['event_ts'][11:13]!=x['event_hour'].zfill(2): bad['hour_mismatch']+=1
            for k in h:
                if x[k]=='' and k!='error_code': bad['empty_'+k]+=1
            if not re.fullmatch(r'\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d',x['event_ts']): bad['ts_fmt:'+x['event_ts'][:25]]+=1
            for k in ['response_time_ms','bytes_in','bytes_out','retry_count','status_code']:
                try:
                    v=int(x[k])
                    if v<0: bad['neg_'+k]+=1
                    if k=='response_time_ms': rtmin=min(rtmin,v);rtmax=max(rtmax,v)
                except: bad[f'notint_{k}:{x[k][:12]}']+=1
print('files',len(files),'rows',tot,'ncols',dict(ncols));print('rows/day min,max',min(per.values()),max(per.values()),'rt range',rtmin,rtmax)
print('dup event_id',sum(c-1 for c in ids.values() if c>1),'dup request_id',sum(c-1 for c in req.values() if c>1))
print('ANOMALIES',bad.most_common(40))
for k,c in vals.items(): print(k,len(c),c.most_common(14))
