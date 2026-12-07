"""Check BSN buffer bounds and exact publications against all positive subsets."""
from itertools import product
from checks.check_htk_refresh import exhaustive
from pipeline.fixed_htk import FixedHTK, scratch_htk


def check():
    choices = [[], [("A",)], [("B",),("C",)], [("A","B")], [("D",)]*4]
    for stream in product(choices,repeat=4):
        state=FixedHTK(2)
        assert state.buffer_size==3
        active={}
        for step,baskets in enumerate(stream):
            active.pop(step-2,None)
            active[step]=baskets
            data=[basket for rows in active.values() for basket in rows]
            exact=exhaustive(data)
            counts=sorted(exact.values(),reverse=True)
            theta=counts[1] if len(counts)>=2 else 1
            expected={p:n for p,n in exact.items() if n>=theta}
            out=state.apply(step,{step:baskets},[step-2])
            assert scratch_htk(data,2)==state.published==expected
            assert all(n==exact[p] for p,n in state.totals.items())
            outsider=max((n for p,n in exact.items() if p not in state.totals),default=0)
            if out.decision=="refresh":
                assert outsider==state.outsider_bound and state.singleton_max==0
            else:
                assert out.margin>0 and outsider<=state.outsider_bound+state.singleton_max<theta
            assert state.apply(step,{step:baskets},[step-2]).decision=="retry"
    print("2,500 final BSN windows matched independent enumeration",flush=True)


if __name__=="__main__":
    check()
