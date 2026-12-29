"""Whole-episode comparisons with common time resamples."""
import numpy as np
from bridge591 import FOLDS

N = 19999


def divide(a,b):
    return np.divide(a,b,out=np.full(np.shape(a),np.nan),where=np.asarray(b)>0)


class Blocks:
    def __init__(self,m):
        self.w = {}
        rng = np.random.default_rng(591)
        for f in FOLDS:
            labels = np.unique(m.block[m.fold==f])
            if len(labels):
                counts = rng.multinomial(len(labels),np.full(len(labels),1/len(labels)),N)
                self.w.update(zip(labels,counts.T))

    def draws(self,g,key):
        # Exactly one row per independent episode in primary samples.
        x = np.asarray(g[key],float)
        b = np.asarray(g.block)
        ok = np.isfinite(x)
        blocks = np.unique(b[ok])
        a,z = np.zeros(N),np.zeros(N)
        for v in blocks:
            y = x[(b==v)&ok]
            a += self.w[v]*y.sum()
            z += self.w[v]*len(y)
        return (x[ok].mean() if ok.any() else np.nan,divide(a,z),len(blocks))

    @staticmethod
    def bounds(key,point,samples,blocks):
        valid = samples[np.isfinite(samples)]
        interval = (np.quantile(valid,[.025,.975,.025/8,1-.025/8])
                    if blocks>=2 and len(valid)>=.8*N else [np.nan]*4)
        return {key+suffix:value for suffix,value in
                zip(['','_blocks','_valid','_lo','_hi','_adj_lo','_adj_hi'],
                    [point,blocks,len(valid),*interval])}

    def mean(self,g,key,label=None):
        return self.bounds(label or key,*self.draws(g,key))

    def diff(self,left,right,key):
        a,x,j = self.draws(left,key)
        b,y,k = self.draws(right,key)
        return dict(candidate=a,control=b,n1=len(left),n0=len(right),
                    **self.bounds('diff',a-b,x-y,min(j,k)))
