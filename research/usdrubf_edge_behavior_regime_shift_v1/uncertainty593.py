"""Common resampling weights within folds. Never sample individual bars."""
import numpy as np
import pandas as pd

N = 9999
NA = np.nan


def bounds(draws,blocks,adj=False):
    a = draws[np.isfinite(draws)]
    q = [.025,.975,.025/3,1-.025/3] if adj else [.025,.975]
    v = np.quantile(a,q) if blocks>=2 and len(a)>=.8*N else [NA]*len(q)
    return dict(valid=len(a),blocks=blocks,**dict(zip(['lo','hi','adj_lo','adj_hi'],v)))


def ratio(a,b):
    return np.divide(a,b,out=np.full(N,NA),where=b>0)


class Boot:
    def __init__(self,m,episodes):
        rng = np.random.default_rng(593)
        self.weights = {}
        for f in np.unique(m.fold):
            for labels in [np.unique(m.block[m.fold==f]),np.unique(episodes.loc[episodes.fold==f,'j'])]:
                n = len(labels)
                if n:
                    w = rng.multinomial(n,np.full(n,1/n),N)
                    self.weights.update(zip(labels,w.T))

    def mat(self,g,unit='block'):
        return (np.vstack([self.weights[k] for k in g[unit]]) if len(g) else np.empty((0,N)))

    def draws(self,g,key,method='mean',unit='block',scale=1.):
        y = g.loc[np.isfinite(g[key].to_numpy(float))].sort_values(key)
        v = y[key].to_numpy(float)
        if not len(v):
            return NA,np.full(N,NA),0
        w = self.mat(y,unit)
        n = w.sum(axis=0)
        if method=='median':
            sums = w.cumsum(axis=0)
            left = (sums>=(n+1)//2).argmax(axis=0)
            right = (sums>=(n+2)//2).argmax(axis=0)
            d = np.where(n>0,(v[left]+v[right])/2,NA)
            value = np.median(v)
        else:
            total = (v[:,None]*w).sum(axis=0)
            value,d = (v.sum(),total) if method=='sum' else (v.mean(),ratio(total,n))
        return value*scale,d*scale,y[unit].nunique()

    def mean(self,g,key,primary=False):
        val,w,k = self.draws(g,key)
        return dict(diff=val,**bounds(w,k,primary))

    def contrast(self,a,b,key,method='median',primary=False,scales=(1.,1.),episode=True):
        result = {}
        for unit in (['block','j'] if episode else ['block']):
            x,u,k = self.draws(a,key,method,unit,scales[0])
            y,v,l = self.draws(b,key,method,unit,scales[1])
            interval = bounds(u-v,min(k,l),primary)
            if unit=='block':
                result.update(left=x,right=y,diff=x-y,**interval)
            else:
                result.update(ep_lo=interval['lo'],ep_hi=interval['hi'])
        return result


def one_to_one(options):
    occupied = set()
    for score,i,j in sorted(options):
        if i not in occupied and j not in occupied:
            occupied.update((i,j))
            yield i,j


def pair_distance(a,b):
    return abs(np.log(a.wa/b.wa)),abs(np.log(a.vol/b.vol))


def effort(g):
    pick = g[(g.B_delta>=.2)&g.B_progress.notna()]
    options = [(abs(a.B_delta-b.B_delta),a.j,b.j) for a in pick.itertuples()
               for b in pick.itertuples() if a.j<b.j and a.side==b.side and a.weekend==b.weekend
               and abs(a.B_delta-b.B_delta)<=.10+1e-9 and abs(a.B_progress-b.B_progress)>1e-9]
    x = pick.set_index('j',drop=False)
    pairs = []
    for i,j in one_to_one(options):
        a,b = sorted([x.loc[i],x.loc[j]],key=lambda t:t.B_progress)
        pairs.append(dict(j=i,block=x.loc[i,'block'],less=a.y,more=b.y,gain=a.y-b.y))
    return len(pick),pd.DataFrame(pairs,columns=['j','block','less','more','gain'])


def brier_scores(g,fields):
    x = g[fields].to_numpy(float)
    y = g.y.to_numpy()
    p = np.full(len(y),NA)
    for block in np.unique(g.block):
        test = g.block.eq(block).to_numpy()
        train = ~test
        if len(np.unique(y[train]))<2:
            continue
        sd = x[train].std(axis=0)
        z = (x-x[train].mean(axis=0))/np.where(sd>1e-12,sd,1.)
        X = np.column_stack([np.ones(len(y)),z])
        a = X[train]
        coef = np.zeros(X.shape[1])
        penalty = np.eye(len(coef))
        penalty[0,0] = 0.
        for _ in range(60):
            mu = 1/(1+np.exp(-np.clip(a@coef,-35,35)))
            grad = a.T@(mu-y[train])+penalty@coef
            hess = (a.T*(mu*(1-mu)))@a+penalty
            step = np.linalg.solve(hess,grad)
            coef -= step
            if abs(step).max()<1e-9:
                break
        else:
            raise ValueError('convergence')
        p[test] = 1/(1+np.exp(-np.clip(X[test]@coef,-35,35)))
    return (p-y)**2
