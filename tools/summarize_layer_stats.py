"""Render validation evidence; never treats indexed records as physical I/O."""
from pathlib import Path
import argparse,hashlib,json

repo=Path(__file__).resolve().parents[1]
p=argparse.ArgumentParser();p.add_argument('--label',default='run-b');args=p.parse_args()
logs=repo/'validation/20261028-layer-stats'/args.label
summary=json.loads((logs/'summary.json').read_text());status=json.loads((logs/'status.json').read_text())
assert status['exit_code']==0 and summary['state'].startswith('completed')
results=summary['results'];scaled=results['scaled-stats-on']['reports'][-1];production=results['production-stats-on']['reports'][-1]
lines=['# DB4 邻接层数统计：本地 WSL 验证结果','',
'基于远端 `zjh-work-DB4` 的 `da69c29048c48a33d5061afd012bd936988dc9bb`，新分支 `zjh-SVdemo-7`。本轮仅新增默认关闭的统计，没有实现三层直接合并或改动原存储机制。','',
'## 正确性与配置','',
'- 生产配置构建通过，CTest 8项全部通过，包括新增层数统计、大度路由排除、完整邻接/点读不变及原缓存回归。','- 同一65536点、4194304条互异有向边，每点64条，seed42、随机输入。独立完整oracle逐点比较全部邻接与属性，错误0。',
'- 原始DB4父提交、统计关闭、统计开启的缩容副本，以及生产容量统计开启组均退出0，各两轮BFS距离和均为193752，与独立输入参考一致。各组原有阶段100次点查失败数见下表。','- 核心存储、普通compaction、索引分配器、bucket、BFS、SSSP与loader均与父提交一致，仅忽略Windows CRLF与Git归档LF差异；清单见unchanged-engine.json。',
'- WSL本地ext4、GCC15 Release、CPU0/1、2算法线程、1前台写线程、4MemTable、1subcompaction，large_vertex=1000、immediate_promotion=true。无34GiB服务器cgroup限制，无冷缓存控制。','- 生产配置64MiB SST/层比例10不修改。仅压力测试隔离副本改为1MiB SST/层比例2，reserve与读写缓冲同时缩放，补丁保留。','',
'| 驱动组 | 阶段点查失败 | 两轮BFS距离和 |','|---|---:|---|']
for case,value in results.items():lines.append(f'| {case} | {value["phase_read_errors"]} | {value["bfs_sums"]} |')
lines += ['','## 缩容统计开启组：算法前切面','',
'以下均为小度点L1+权威索引；MemTable/L0/bucket记录不计入。该互异边、无删除输入在最终屏障后，每点恰好64条，因此此样本的记录比例与顶点比例相同，一般动态图并不满足该等式。','',
'| 有效邻接层数 | 顶点数 | 承载索引记录 | 占小度点索引记录 |','|---|---:|---:|---:|']
for group in scaled['by_layer_count']:
    lines.append(f'| {group["layers"]} | {group["vertices"]:,} | {group["indexed_records"]:,} | {100*group["record_fraction_indexed_small"]:.4f}% |')
lines += ['','| 恰好三层的具体组合 | 顶点数 | 承载索引记录 | 记录占比 |','|---|---:|---:|---:|']
for group in scaled['by_layer_mask']:
    if len(group['levels'])==3:lines.append(f'| {"+".join("L"+str(i) for i in group["levels"])} | {group["vertices"]:,} | {group["indexed_records"]:,} | {100*group["record_fraction_indexed_small"]:.4f}% |')
lines += ['',f'三层及以上合计：{scaled["at_least_three"]["vertices"]:,}个顶点，{scaled["at_least_three"]["indexed_records"]:,}条记录，占比{100*scaled["at_least_three"]["record_fraction_indexed_small"]:.4f}%。本次读取索引的收集时间约{scaled["collection_seconds"]*1000:.3f}ms。它不含算法时间，也不是设备读量。','',
'## 生产容量切面与结论边界','',
f'同样4194304条输入在生产容量下，{production["by_layer_count"][1]["vertices"]:,}个顶点全部只有一处L1+邻接；本次收集约{production["collection_seconds"]*1000:.3f}ms。小输入尚未造成多层容量压力，不能据此推断生产大图三层顶点占比为零。',
'独立完整oracle进程的终态直方图与驱动组可存在少量顶点差异：后台任务调度及写入接口节奏不同；两者均满足每点64条、全量4194304条守恒，不能把跨进程片段差异自动归因于统计器。',
'收集为O(V×最多4槽位)，聚合内存固定，不在每条边/每次查询上计数；它仍扫描全部顶点索引，并会预热索引页。单次约1ms的小图结果不能外推到数千万点，更不能宣称无性能开销。统计路径不读取边/属性SST正文；reported records可能包含历史版本，不是通用的最新有效边数。','',
'## 运行记录','',
'A批：生产与缩容构建、8项CTest及独立统计回归通过；随后源码一致性预检因CRLF/LF比较而停止。修正验证脚本为只规范换行后，在B批新目录完成全部验证，A批现场与失败状态保留。存储引擎实现未因该问题修改。',
'首次WSL启动的自动审批超时，未执行；重试后正常启动。它不是编译/程序失败。',
'[B批最终状态](../validation/20261028-layer-stats/'+args.label+'/status.json)、[汇总](../validation/20261028-layer-stats/'+args.label+'/summary.json)、[输入参考](../validation/20261028-layer-stats/'+args.label+'/input.json)、[完整oracle统计](../validation/20261028-layer-stats/'+args.label+'/oracle-stats.jsonl)。',
'WSL目录：`/home/zjh/lsmg-svdemo7-stats-20261028-b`。源码归档、命令、原始日志与二进制哈希均在本地证据目录保留。未运行远程大图。','',
'## 复现本地压力验证','',
'```bash','python3 tools/local_layer_stats_validation.py \\','  --run-root /home/zjh/lsmg-svdemo7-stats-new \\','  --label run-new \\','  --dataset /path/to/the-same-random.b \\','  --reference validation/20261028-layer-stats/'+args.label+'/input.json','```',
'脚本固定原始对照BASE为da69c29048c48a33d5061afd012bd936988dc9bb，支持在基于该提交的新分支上复现。首次实测时HEAD尚为父提交；之后只修正脚本的基线引用以支持提交后的重跑，编译参与的C++源码保持不变。']
(repo/'docs/small_vertex_layer_stats_results_20261028.md').write_text('\n'.join(lines)+'\n')
manifest=json.loads((logs/'production-source-sha256.json').read_text())
checked={}
for name,expected in manifest.items():
    if name.startswith(('core/','src/','app/','util/','test/')) or name=='CMakeLists.txt':
        actual=hashlib.sha256((repo/name).read_bytes()).hexdigest();assert actual==expected,name;checked[name]=actual
(logs/'active-tested-source-consistency.json').write_text(json.dumps(checked,indent=2)+'\n')
print('report written; tested code matches workspace; '+summary['state'])
