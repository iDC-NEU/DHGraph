"""Summarize full production-capacity soc-live, including zero-trigger results."""
from pathlib import Path
import hashlib,json,re,statistics,subprocess
repo=Path(__file__).resolve().parents[1]
root=repo/'validation/20261028-soc-live-whole-file/run-b'
status=json.loads((root/'status.json').read_text());assert status['state']=='completed'
r=json.loads((root/'results.json').read_text());assert len(r)==6
reference=json.loads((root/'reference.json').read_text());input_meta=json.loads((root/'input.json').read_text())
def median(values):return statistics.median(values)
def final(x):return next(s for s in x['reports'] if s['tag']=='before_algorithms')
base=[x for n,x in r.items() if n.startswith('baseline')];compact=[x for n,x in r.items() if n.startswith('compact')]
for x in r.values():
    assert x['phase_read_errors']==0
    assert x['bfs_sums']==[reference['bfs_sum']]*2 and x['sssp_sums']==[reference['sssp_sum']]*2
    assert final(x)['by_layer_count'][3]['vertices']==final(x)['by_layer_count'][4]['vertices']==0
assert all(x['phase'][0]['trigger_vertices']==0 for x in compact)
assert len({x['input_order_fnv64'] for x in r.values()})==1
source=json.loads((root/'source-sha256.json').read_text());commit=json.loads((root/'source-version.json').read_text())['head']
git=['git','-c','safe.directory='+str(repo),'-C',str(repo)]
unchanged=['src/compaction.cpp','core/compaction.h','src/lsmstore.cpp','src/whole_file_compaction.cpp','core/config.h','src/small_vertex_layer_stats.cpp','src/bucket.cpp','core/edge_iterator.h']
checks={}
for name in unchanged:
    expected=hashlib.sha256(subprocess.check_output(git+['show',commit+':'+name])).hexdigest()
    assert expected==source[name],name
    checks[name]=expected
(root/'unchanged-engine.json').write_text(json.dumps(dict(commit=commit,files=checks),indent=2)+'\n')
metrics={}
for label,get in [('写阶段总计',lambda x:x['write_seconds']),('第二轮热BFS',lambda x:x['bfs_times'][1]),('第二轮热SSSP',lambda x:x['sssp_times'][1])]:
    a=median([get(x) for x in base]);b=median([get(x) for x in compact]);metrics[label]=(a,b,(b/a-1)*100)
snapshot=final(r['compact-1']);two=snapshot['by_layer_count'][2]
lines=['# 完整 soc-LiveJournal：默认容量的三层整文件合并测试','',
'上次419万边、每点64条的是随机合成图。本轮为用户指定的完整 soc-LiveJournal1：4,847,571点、68,993,773条互异有向边。使用生产64MiB SST、层比例10（L1/L2/L3阈值20/200/2000），不是上一轮1MiB、层比例2的压力副本。','',
'## 结论','',
'3个DB4关闭组和3个开启组均只有L1/L2，三层及以上从整理前就为0；开启组触发顶点均为0，没有执行整文件重写，没有输出L4。因此本轮没有复现“候选覆盖全部SST并重写全图”的现象，也没有测到新合并带来的布局收益。不能把原本为0的三层数表述成整理成功消除了三层。','',
f"同一开启进程compact-1的最终小度索引记录为 {snapshot['indexed_records']:,}；恰好两层承载 {two['indexed_records']:,} 条，占小度索引 {100*two['record_fraction_indexed_small']:.4f}%，占全图输入 {100*two['indexed_records']/input_meta['edges']:.4f}%。整理前后该进程这项计数保持一致。",'',
'## 各进程终态','',
'下表的两层记录数是“恰好分布在两层的顶点的全部有效索引记录”，不是被重复保存两份的边。当前互异边、无删除输入下可对应唯一边；一般动态图不能直接作此等同。MemTable/L0/bucket不计入小度索引分母。','',
'| 组 | L1/L2/L3/L4文件数 | 三层及以上顶点 | 两层顶点 | 两层记录 | 占小度索引 | 占全图边 |',
'|---|---|---:|---:|---:|---:|---:|']
for name,x in r.items():
    s=final(x);g=s['by_layer_count'][2]
    lines.append(f"| {name} | {s['sst_files_L1_to_L4']} | {s['at_least_three']['vertices']} | {g['vertices']:,} | {g['indexed_records']:,} | {100*g['record_fraction_indexed_small']:.4f}% | {100*g['indexed_records']/input_meta['edges']:.4f}% |")
lines+=['',
f"各进程小度点 {snapshot['small_vertices']:,}，大度点 {snapshot['large_vertices']:,}；其中小度侧零邻接点 {snapshot['by_layer_count'][0]['vertices']:,}。六组小度索引记录总数均为 {snapshot['indexed_records']:,}，L0均为空。输入加载顺序指纹相同；8个并发写线程的调度仍可能使层内文件边界及两层分布略有差异。",'',
'同一compact-1进程中，整理前与算法前的记录直方图如下。没有三层候选时，方法仍会执行写门、最终屏障和元数据扫描；不能将这些步骤的时间全部称为纯扫描额外时间。','',
'| 层数 | 顶点数 | 记录数 | 占小度索引 |',
'|---|---:|---:|---:|']
before=next(s for s in r['compact-1']['reports'] if s['tag']=='before_three_layer_compaction')
assert before['by_layer_count']==snapshot['by_layer_count']
for g in snapshot['by_layer_count']:
    lines.append(f"| {g['layers']} | {g['vertices']:,} | {g['indexed_records']:,} | {100*g['record_fraction_indexed_small']:.4f}% |")
lines+=['',
'## 耗时与解释','',
'同一二进制切换开关，双方都将最终L0屏障纳入写阶段；算法距离数组输出和全邻接校验在计时外。各组3进程，算法每进程2轮，表取进程间中位数。没有冷缓存控制。','',
'| 指标（秒） | DB4路径／关闭 | 开启检查 | 相对变化 |','|---|---:|---:|---:|']
for label,(a,b,c) in metrics.items():lines.append(f'| {label} | {a:.6f} | {b:.6f} | {c:+.2f}% |')
lines+=['',
'**所有开启组都未触发重写，不能将热读耗时差异解释为 compaction 收益。** 此处仅记录实际观测；缓存预热、并发调度、文件边界和普通运行波动未逐项隔离。','',
'| 组 | 写阶段秒 | 第一/二轮BFS秒 | 第一/二轮SSSP秒 | 开启组阶段调用秒 |','|---|---:|---|---|---:|']
for name,x in r.items():
    phase=x['phase'][0]['seconds'] if x['phase'] else 0
    lines.append(f"| {name} | {x['write_seconds']:.5f} | {x['bfs_times']} | {x['sssp_times']} | {phase:.6f} |")
lines+=['',
'## 正确性','',
'- 独立参考程序不引用引擎头文件：只读原输入构造CSR、逐点排序检查无重复，独立运行BFS和Dijkstra。源点926457；BFS距离和26,790,130，SSSP距离和167,364,989，可达点均4,400,347。',
'- 六个引擎进程全部退出0。每个进程两轮BFS、两轮SSSP的完整4,847,571点int64距离数组均与独立参考逐字节SHA256相同，不只比较距离和。共24份完整数组通过。',
'- 每进程算法后遍历全图4,847,571点，逐点将邻接完整排序后与CSR对应行比较，全部68,993,773条属性按 `(src+dst)%64` 校验，错误0。六组均全量检查，包含大度bucket和小度LSM读路径。阶段100次点查均0失败。',
'- 构建成功，CTest 10/10通过，含独立小图SSSP、已有三层整文件回归和缓存回归。测试前清理rg，两把本地锁，tmux脱离串行运行。',
'- 生产配置的候选为0意味着本轮未重新覆盖真实图的整文件输出路径；该路径在此前合成图和定向夹具已验证，不能用本轮零候选结果扩大其规模正确性结论。','',
'## 版本、公共修复和资源','',
f"引擎来自已提交 `c8bc9120bcbc5bdef60f9df61f590316834f2d40` 的独立归档。`unchanged-engine.json` 校验存储、普通compaction、新整文件合并、索引统计、bucket、读取修复和容量配置均与该提交一致。本轮只在隔离测试副本统一应用项目已有SSSP修复（持有属性字符串、原子距离访问、权重校验）；两组共用同一二进制。该公共修复不是合并机制的一部分，也未在本轮覆盖仓库正常app/sssp.h。BFS/SSSP可选结果导出、最终屏障统一计时和算法后校验均为公共测试补丁 `common-benchmark.patch`。",'',
'完整输入SHA256：`'+input_meta['sha256']+'`。固定加载器mt19937(0)打乱，算法源点926457；16算法线程、8写线程、4subcompaction、3MemTable、reserve_node0、large_vertex1000、立即晋升及大度迁移开启，release_write_memory开启，页回收间隔0。WSL Ubuntu/ext4、GCC15 Release，CPU0-15，约19GiB总内存与5GiB swap；未施加服务器34GiB cgroup。每个进程新建数据库、mmap和结果目录。','',
'## 复现与边界','',
'执行工具 `tools/local_soc_live_whole_file.py`，独立参考 `tools/soc_live_reference.cpp`，全邻接检查 `test/soc_live_verify.h`。日志和完整参数/退出码在 `validation/20261028-soc-live-whole-file/run-b/`。A批因Git归档LF与Windows工作区CRLF的预检差异在任何构建/跑分前停止，修正为文本比较后B批完整完成；A现场保留。',
'CSR、24份完整距离数组、数据库和源码压缩包保留在 `/home/zjh/lsmg-svdemo7-soc-live-20261028-b`，体积较大不自动上传。输入、参考、源文件和二进制SHA256及公共补丁回收在本地仓库。',
'这次结论是：真实soc-live在默认容量下主要已处于一层邻接，剩余约5.9%的小度边属于两层顶点；三层触发没有整理机会。要研究三层触发的实际收益，需要选择确实产生三层的写入规模或显式另设容量压力对照，不能继续引用缩容合成图的70%作为该真实图的分布。','']
(repo/'docs/soc_live_whole_file_results_20261028.md').write_text('\n'.join(lines),encoding='utf-8')
save={label:dict(baseline=a,enabled=b,change_pct=c) for label,(a,b,c) in metrics.items()}
(root/'summary.json').write_text(json.dumps(dict(metrics=save,trigger_vertices=[x['phase'][0]['trigger_vertices'] for x in compact],reference=reference,input=input_meta),ensure_ascii=False,indent=2)+'\n',encoding='utf-8')
print(json.dumps(save,ensure_ascii=True,indent=2))
