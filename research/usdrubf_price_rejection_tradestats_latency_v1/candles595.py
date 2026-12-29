"""Clock-labelled observations. Keep features separate from outcome flags."""
import numpy as np
import pandas as pd

EPS = 1e-9
NA = np.nan
CUTS = ('A','M5','M15','H1','P5','P15','P30','C')
FLOW = ['volume','delta','oi']
SHAPE = ['rejection','atr_return','wick','body','size','location','close_x','pierce']
CONTEXT = ['side','wa','vol','prior']
RESPONSE = ['pull','returned','new_extreme']
DIST = ['target_w','stop_w','target_r']


def aligned(m,i,step):
    """Return the full containing interval, including an exact end stamp."""
    last = i+int((-m.clock[i])%(5*step))//5
    first = last-step+1
    if first<0 or last>=len(m.ts) or m.day[first]!=m.day[last]:
        return None
    if m.ts[last]-m.bt[first]!=np.timedelta64(5*step,'m') or m.clock[last]%(5*step):
        return None
    return first,last


def interval(m,r,cut):
    i = r.B
    if cut in ('M5','M15','H1'):
        return aligned(m,i,{'M5':1,'M15':3,'H1':12}[cut])
    if cut=='A':
        return i-1,i-1
    last = r.C if cut=='C' else i+int(cut[1:])//5
    if last<i or last>=len(m.ts) or m.day[i]!=m.day[last]:
        return None
    if m.ts[last]-m.ts[i]!=np.timedelta64(5*(last-i),'m'):
        return None
    return last,last


def shape(m,a,k,s,edge,w,wa):
    ext = m.h[a:k+1].max() if s==1 else m.l[a:k+1].min()
    inner = m.l[a:k+1].min() if s==1 else m.h[a:k+1].max()
    hi,lo,o,c = (s*(p-edge)/w for p in [ext,inner,m.o[a],m.c[k]])
    return dict(rejection=hi-c,atr_return=(hi-c)*wa,wick=(hi-max(o,c))/(hi-lo) if hi-lo>EPS else NA,
                body=c-o,size=abs(c-o),location=(c-lo)/(hi-lo) if hi-lo>EPS else NA,
                close_x=c,pierce=max(0.,hi))


def usable(m,i,decision):
    return i>=0 and m.ts[i]<=m.stamp[i]<=decision


def contact_flow(m,i,decision,s):
    result = dict(volume=NA,delta=NA,oi=NA)
    if not usable(m,i,decision) or not m.vol[i]>0:
        return result
    d = m.day[i]
    slot = m.b.time.iat[i]
    prior = [m.slots_by_time.get((day,slot)) for day in range(max(0,d-20),d)
             if m.weekend[day]==m.weekend[d]]
    hist = [m.vol[k] for k in prior if k is not None and usable(m,k,decision) and m.vol[k]>0]
    if len(hist)>=10:
        result['volume'] = m.vol[i]/np.median(hist)
    if m.b.delta_ok.iat[i]:
        result['delta'] = s*m.b.delta.iat[i]/m.vol[i]
    if m.b.oi_ok.iat[i]:
        result['oi'] = m.b.doi.iat[i]/m.vol[i]
    return result


def ready(m,start,end):
    stamps = m.stamp[start:end+1]
    if not len(stamps) or not (stamps>=m.ts[start:end+1]).all():
        return np.datetime64('NaT','s')
    return max(m.ts[end],stamps.max())


def next_open(m,t):
    if np.isnat(t):
        return len(m.bt)
    return int(m.bt.astype('datetime64[s]',copy=False).searchsorted(t,side='left'))


def snapshot(m,r,cut):
    i,s,w = r.B,r.side,r.w
    a = interval(m,r,cut)
    if not a:
        return {}
    f,k = a
    extremes = m.h if s>0 else m.l
    values = shape(m,f,k,s,r.edge,w,r.wa)
    earliest = ready(m,min(i-1,f),k)
    lag = (m.ts[k]-m.ts[i])/np.timedelta64(1,'m')
    ix = next_open(m,earliest)
    stop = s*np.ceil(s*(r.edge+s*w*.2)*100-EPS)/100
    distance = s*(stop-m.c[k])
    before = s*(m.c[k]-r.target)
    values.update(k=k,lag=lag,prior=s*(m.c[i-1]-r.edge)/w,
                  r5=shape(m,k,k,s,r.edge,w,r.wa)['rejection'],
                  source_lag=(earliest-m.ts[i])/np.timedelta64(1,'s'),
                  nominal_ready=bool(earliest<=m.ts[k]),source_open=ix,
                  target_w=before/w,stop_w=distance/w,
                  target_r=before/(distance+.05) if distance>EPS and before>EPS else NA)
    if cut!='A':
        values.update(contact_flow(m,i,m.ts[k],s))
        values.update(pull=s*(m.c[i]-m.c[k])/w,
                      inside_now=int(s*(m.c[k]-r.edge)<-r.b-EPS),
                      returned=int((s*(m.c[i:k+1]-r.edge)<-r.b-EPS).any()),
                      new_extreme=int((s*(extremes[i:k+1]-extremes[i])>EPS).any()))
    return values


def assemble(m,z):
    result = []
    for r in z[z.approach & z.side.abs().eq(1)].itertuples():
        for cut in CUTS:
            obs = snapshot(m,r,cut)
            meta = {key:getattr(r,key) for key in ['model','fold','block','j','side','wa','vol','B','C',
                                                   'outcome','when','hold','horizon','y','v15','v60','scope']}
            meta.update(cut=cut,rB=r.rejection,bodyB=r.side*(m.c[r.B]-m.o[r.B])/r.w,
                        sourceB=(m.stamp[r.B]-m.ts[r.B])/np.timedelta64(1,'s'))
            k = obs.get('k',-1)
            binary = r.when>=0
            valid = k>=0
            has_source = valid and obs['source_open']<=r.horizon
            at_open = binary and has_source and r.when==obs['source_open'] and (
                r.side*(m.o[r.when]-r.target)<=EPS or r.side*(m.o[r.when]-r.edge)>=.2*r.w-EPS)
            before = bool(has_source and binary and r.when>=obs['source_open'] and not at_open)
            result.append(dict(**meta,**obs,available=valid,known=binary,
                resolved=valid and binary and r.when<=k,eligible=valid and binary and r.when>k,
                same_clock=valid and binary and r.when>k and obs['nominal_ready'],
                ready_before=before,late_resolution=has_source and binary and not before,
                timely_source=has_source,source_by_entry=before and obs['source_open']<=r.C+1 and r.C>=0,
                open_lag=(m.bt[obs['source_open']]-m.ts[r.B])/np.timedelta64(1,'m') if has_source else NA,
                c_by=valid and 0<=r.C<=k,by_entry=valid and r.C>=k and r.C>=0,
                resolved_target=valid and r.outcome=='far' and r.when<=k,
                resolved_stop=valid and r.outcome=='escape' and r.when<=k))
    data = pd.DataFrame(result)
    base = data[data.cut=='M5']
    np.testing.assert_allclose(base.rB,base.rejection,atol=1e-9)
    return data
