import csv,glob,collections,os
B='/tmp/p08_profil/'
def ref(n): return list(csv.DictReader(open(B+f'reference/{n}/{n}.csv')))
apps={r['app_id']:r for r in ref('applications')};sla={r['app_id']:int(r['sla_ms']) for r in ref('sla_contracts')}
svc={r['app_id']:r for r in ref('services')};dep={r['deployment_id']:r for r in ref('deployments')}
c=collections.Counter();sev=collections.Counter();errst=collections.Counter();hrs=collections.Counter();rt=[]
for f in sorted(glob.glob(B+'raw/application_logs/*/*/*/*.csv')):
    for x in csv.DictReader(open(f,newline='')):
        a=x['app_id'];t=int(x['response_time_ms']);s=int(x['status_code'])
        c['team_mismatch']+= apps[a]['team_id']!=x['team_id']
        c['svc_mismatch']+= svc[a]['service_name']!=x['service_name'] or svc[a]['endpoint']!=x['endpoint']
        d=dep.get(x['deployment_id'])
        if d is None: c['dep_unknown']+=1
        else:
            c['dep_app_mismatch']+= d['app_id']!=a
            c['dep_build_mismatch']+= d['build_version']!=x['build_version']
            c['event_before_deploy']+= x['event_ts']<d['deployed_at']
        calc=t>sla[a];flag=x['is_sla_breach']=='true'
        c['sla_flag_true']+=flag;c['sla_calc_true']+=calc;c['sla_flag!=calc']+=flag!=calc
        c['5xx']+=s>=500;c['4xx']+=400<=s<500
        errst[(x['error_code'] or '-', s//100)]+=1;sev[(x['severity'],s//100)]+=1
        c['env_prod']+=x['environment']=='prod'
        c['region!=primary']+=x['region']!=apps[a]['primary_region']
        hrs[x['event_hour']]+=1
print(dict(c));print('error_code x status',sorted(errst.items()));print('severity x status',sorted(sev.items()));print('hours',len(hrs),min(hrs.values()),max(hrs.values()))
