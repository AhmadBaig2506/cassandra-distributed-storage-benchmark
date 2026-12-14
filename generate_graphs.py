from pathlib import Path
import pandas as pd
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
from matplotlib.ticker import StrMethodFormatter

BASE = Path(__file__).resolve().parent
OUT = BASE / 'graphs'
OUT.mkdir(exist_ok=True)
CONFIG = ['RF1 ONE', 'RF3 ONE', 'RF3 QUORUM', 'RF3 ALL']
DESIGNS = ['low_cardinality', 'medium_cardinality', 'high_cardinality']

def load(name):
    return pd.read_csv(BASE / name)

def rf(df):
    return df['Keyspace'].str.extract(r'(rf[13])$', expand=False).str.upper()

def config(df):
    return rf(df) + ' ' + df['Consistency']

def plot(data, filename, title, ylabel, xlabel='', kind='bar', errors=None, ymax=None):
    fig, ax = plt.subplots(figsize=(9, 5.4))
    kwargs = dict(ax=ax, kind=kind, rot=0)
    if kind == 'line':
        kwargs.update(marker='o', linewidth=2)
    if errors is not None:
        kwargs.update(yerr=errors, capsize=4)
    data.plot(**kwargs)
    ax.set_title(title, fontsize=15, pad=15)
    ax.set_ylabel(ylabel)
    ax.set_xlabel(xlabel)
    ax.set_ylim(bottom=0, top=ymax)
    ax.yaxis.set_major_formatter(StrMethodFormatter('{x:,.0f}'))
    ax.grid(axis='y', alpha=.25)
    ax.set_axisbelow(True)
    ax.spines[['top','right']].set_visible(False)
    if isinstance(data, pd.DataFrame):
        ax.legend(frameon=False)
    fig.tight_layout()
    fig.savefig(OUT / (filename + '.png'), dpi=300, bbox_inches='tight')
    plt.close(fig)
    print('Saved:', filename + '.png')

def sizes(index):
    return [f'{n/1000000:g}M' if n>=1000000 else f'{n/1000:g}K' if n>=1000 else str(n) for n in index]

def scaling(df, size, metric, filename, title, ylabel):
    table = df.assign(RF=rf(df)).pivot_table(index=size, columns='RF', values=metric).sort_index()
    table.index = sizes(table.index)
    plot(table, filename, title, ylabel, 'Dataset size (records)', 'line')

b = load('benchmark_results.csv')
scaling(b, 'Dataset_Size', 'Write_Throughput', '01_synthetic_write_throughput', 'Synthetic write throughput', 'Records per second')

a = pd.concat([load(f'availability_{s}.csv') for s in ['healthy','failure','recovered']], ignore_index=True)
a['Configuration'] = config(a)
t = a.pivot_table(index='Configuration', columns='Cluster_State', values='Success_Rate_Percent').reindex(index=CONFIG, columns=['healthy','failure','recovered'])
t.columns = ['Healthy','Node failure','Recovered']
plot(t, '02_fault_tolerance', 'Availability during a single-node failure', 'Successful requests (%)', ymax=110)

p = load('partition_results.csv')
for metric, filename, title in [('Write_Throughput','03_partition_write_throughput','Partition cardinality: write throughput'),('Read_Throughput','04_partition_read_throughput','Partition cardinality: read throughput')]:
    g = p.groupby('Design')[metric].agg(['mean','std']).reindex(DESIGNS)
    g.index = ['Low (5)','Medium (100)','High (10,000)']
    plot(g['mean'], filename, title, 'Operations per second', 'Partition cardinality', errors=g['std'].fillna(0))

e = pd.concat([load(f'ecommerce_import_{n}.csv') for n in [10000,100000,1000000]], ignore_index=True)
scaling(e,'Target_Records','Write_Throughput','05_ecommerce_write_throughput','E-commerce write throughput','Records per second')
scaling(e,'Target_Records','Total_Import_Time_Seconds','06_ecommerce_import_time','E-commerce end-to-end import time','Seconds')

r = load('ecommerce_read_results.csv')
r['Configuration'] = config(r)
g = r.groupby('Configuration')['Read_Throughput'].agg(['mean','std']).reindex(CONFIG)
plot(g['mean'],'07_ecommerce_read_throughput','E-commerce concurrent read throughput','Queries per second',errors=g['std'].fillna(0))
metrics = ['Average_Latency_ms','P95_Latency_ms']
g = r.groupby('Configuration')[metrics]
m = g.mean().reindex(CONFIG)
s = g.std().reindex(CONFIG).fillna(0)
m.columns = s.columns = ['Average latency','P95 latency']
plot(m,'08_ecommerce_read_latency','E-commerce sequential read latency','Milliseconds',errors=s)
t = r.pivot_table(index='Trial',columns='Configuration',values='Read_Throughput').reindex(columns=CONFIG)
t.index = [f'Trial {i}' for i in t.index]
plot(t,'09_read_performance_trials','Read throughput across trials','Queries per second',kind='line')

s = load('ecommerce_storage_results.csv')
s['Live_MiB'] = s['Live_Storage_Bytes'] / 1048576
s['RF'] = 'RF' + s['Replication_Factor'].astype(str)
t = s.groupby('RF')['Live_MiB'].sum()
plot(pd.Series({'RF1 measured':t['RF1'],'RF3 measured':t['RF3'],'RF3 theoretical':3*t['RF1']}),'10_replication_storage','Replication storage overhead','Live SSTable storage (MiB)')
for metric, filename, title, ylabel in [('Live_MiB','11_storage_distribution','Storage distribution across nodes','Live SSTable storage (MiB)'),('Estimated_Partitions','12_partition_distribution','Estimated partition distribution','Estimated partitions')]:
    t = s.pivot_table(index='Node',columns='RF',values=metric,aggfunc='sum')
    t.index = t.index.str.replace('cassandra-node','Node ',regex=False)
    plot(t,filename,title,ylabel)
print(f'\nAll 12 graphs saved to {OUT}')
print('Error bars represent one sample standard deviation across trials.')
