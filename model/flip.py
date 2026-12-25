# v1.25 rules. Legacy = (authority, version, mirrored); cell = (mode, version, served).
# served is the version at which the cell last took postings; mirrored is how far
# reverse sync has carried them into legacy. It can only finish once the cell has closed.
import sys; from collections import deque
CAP=int(sys.argv[1]); RULES=set(sys.argv[2:])   # leave a rule out: no-reopen-check, no-resume-check
odd=lambda n:n+1 if n%2==0 else n+2
even=lambda n:n+2 if n%2==0 else n+1
def cmds(L,C):
    (la,lv,_),(cm,cv,cs)=L,C; m=max(lv,cv); r=set()
    if la=='L' and cm=='sh':
        if cv<=lv: r.add(('move',odd(m),0))
        r.add(('abort',even(m),0))
    if la=='C' and cm=='sh':
        if lv>cv: r|={('open',lv,0),('giveback',even(m),0)}
        else: r|={('resume',cv,cs),('reopen',odd(m),0)}
    if la=='C' and cm=='sv': r.add(('close',even(m),0))
    return [c for c in r if c[1]<=CAP]
steal=lost=0
def land(L,C,c,n=False):
    global steal,lost
    (k,v,s),(la,lv,lm),(cm,cv,cs)=c,L,C
    if k=='move' and v>lv and la=='L': return ('C',v,lm),C
    if k=='abort' and v>lv and la=='L': return ('L',v,lm),C
    if k=='reopen' and v>lv and (la=='C' or 'no-reopen-check' in RULES):
        if n: steal+= la=='L'
        return ('C',v,lm),C
    if k=='resume' and v>lv and la=='C' and (lm>=s or 'no-resume-check' in RULES):
        if n: lost+= lm<cs
        return ('L',v,lm),C
    if k=='open' and v>cv: return L,('sv',v,v)
    if k=='giveback' and v>cv and cm=='sh': return L,('sh',v,cs)
    if k=='close' and v>cv: return L,('sh',v,cs)
    return L,C
sync=lambda L,C:(L[0],L[1],C[2]) if C[0]=='sh' and L[2]<C[2] else L
N=(None,None,None); start=(('L',0,0),('sh',0,0),(N,N)); seen={start}; q=deque([start]); two=0; pairs=set()
while q:
    L,C,J=q.popleft(); two+= L[0]=='L' and C[0]=='sv'; pairs.add((L,C)); nx=[(sync(L,C),C,J)]
    for i in (0,1):
        l,c,p=J[i]
        def put(j,L=L,C=C): t=list(J); t[i]=j; return (L,C,tuple(sorted(t,key=repr)))
        if p is None:
            if l is None: nx.append(put((L,c,None)))
            if c is None: nx.append(put((l,C,None)))
            if l and c: nx.append(put(N)); nx+=[put((None,None,k)) for k in cmds(l,c)]
        else: L2,C2=land(L,C,p,True); nx+=[put(N,L2,C2),put(N)]
    for n in nx:
        if n not in seen: seen.add(n); q.append(n)
# from every database state, can one job alone reach "exactly one side accepts" in both directions?
stuck=0
for L,C in pairs:
    if max(L[1],C[1])>CAP-4: continue
    goal=set(); s={(L,C)}; st=[(L,C)]
    while st:
        x=st.pop(); a=(x[0][0]=='L',x[1][0]=='sv')
        if a[0]!=a[1]: goal.add(a)
        for y in [(sync(*x),x[1])]+[land(*x,k) for k in cmds(*x)]:
            if y not in s: s.add(y); st.append(y)
    stuck+= len(goal)<2
print('cap',CAP,*RULES,'| states',len(seen),'| two writers',two,'| authority taken back after legacy resumed',steal,'| legacy resumed without the cell\'s postings',lost,'| states a job cannot finish from',stuck)
