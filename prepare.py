from pathlib import Path
import random,itertools,collections,json
root=Path.home()/'experiment4'
rng=random.Random(20261208)
items=['bread','milk','eggs','butter','rice','tea','coffee','sugar','apple','yogurt']
rows=[]
for i in range(10000):
    basket=set(rng.sample(items,rng.randint(1,4)))
    if i%2==0:basket.update(['bread','milk'])
    if i%3==0:basket.update(['tea','sugar'])
    rows.append(','.join(sorted(basket)))
(root/'data/transactions.txt').write_text('\n'.join(rows)+'\n')
(root/'data/edge.txt').write_text('bread,milk,milk\nmilk,bread\n\neggs\nbread\ntea,sugar\n')
for name,threshold in [('transactions',2000),('edge',2)]:
    counts=collections.Counter();n=0
    for line in (root/f'data/{name}.txt').read_text().splitlines():
        if not line.strip():continue
        n+=1;basket=sorted(set(line.split(',')))
        for k in range(1,len(basket)+1):
            for subset in itertools.combinations(basket,k):counts[','.join(subset)]+=1
    expected=''.join(f'{k}\t{v}\n' for k,v in sorted(counts.items()) if v>=threshold)
    (root/f'results/{name}-oracle.txt').write_text(expected)
    print(name,'transactions',n,'minCount',threshold,'frequent',len(expected.splitlines()))
