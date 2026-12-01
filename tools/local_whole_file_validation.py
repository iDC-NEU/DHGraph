"""Sealed whole-file compaction experiment in local WSL, isolated builds/runs."""
from pathlib import Path
import argparse, difflib, fcntl, hashlib, io, json, os, re, shutil, statistics, subprocess, tarfile, time, traceback

repo=Path(__file__).resolve().parents[1]
p=argparse.ArgumentParser();p.add_argument('--run-root',required=True);p.add_argument('--label',required=True)
a=p.parse_args();run=Path(a.run_root);logs=repo/'validation/20261028-whole-file'/a.label
run.mkdir(parents=True,exist_ok=False);logs.mkdir(parents=True,exist_ok=False)
env=os.environ.copy();env.update(OMP_NUM_THREADS='2',OMP_DYNAMIC='FALSE');commands=[]
def save(path,obj):path.write_text(json.dumps(obj,ensure_ascii=False,indent=2)+'\n')
def sha(q):return hashlib.sha256(q.read_bytes()).hexdigest()
def execute(cmd,name,cwd=run,expected=0,extra=None,timeout=1800):
    cmd=list(map(str,cmd));started=time.monotonic();e=env.copy();e.update(extra or {})
    with (logs/(name+'.log')).open('w') as f:
        rc=subprocess.call(cmd,cwd=cwd,env=e,stdout=f,stderr=subprocess.STDOUT,timeout=timeout)
    row=dict(command=cmd,cwd=str(cwd),exit_code=rc,seconds=time.monotonic()-started)
    save(logs/(name+'.status.json'),row);commands.append(row);print(name,rc,flush=True)
    if rc!=expected:raise RuntimeError(name+' exit '+str(rc))
    return (logs/(name+'.log')).read_text()
def manifest(source):return {str(q.relative_to(source)):sha(q) for q in source.rglob('*') if q.is_file()}
def scale(source):
    q=source/'core/config.h';before=q.read_text()
    after=before.replace('#define MAX_TABLE_SIZE (64*(1<<20)/1)','#define MAX_TABLE_SIZE (1048576)').replace('#define SST_CAPACITY_RESERVE (26150110/8)','#define SST_CAPACITY_RESERVE (65536)').replace('BODY_BUFFER_SIZE = (4*(1<<20) / sizeof(EdgeBody_t))','BODY_BUFFER_SIZE = (65536 / sizeof(EdgeBody_t))').replace('PROPERTY_BUFFER_SIZE = (4*(1<<20))','PROPERTY_BUFFER_SIZE = (65536)').replace('MAX_EFILE_SiZE = 64*(1<<20)/1','MAX_EFILE_SiZE = 1048576').replace('LEVEL_FILE_RATIO = 10','LEVEL_FILE_RATIO = 2')
    assert after!=before;q.write_text(after)
    return ''.join(difflib.unified_diff(before.splitlines(True),after.splitlines(True),fromfile='production',tofile='scaled'))
def configure(source,build,label,targets):
    execute(['cmake','-S',source,'-B',build,'-DCMAKE_C_COMPILER=/usr/bin/gcc','-DCMAKE_CXX_COMPILER=/usr/bin/g++'],label+'-configure')
    execute(['cmake','--build',build,'-j4','--target',*targets],label+'-build')
try:
    lock=(run.parent/'.lsmg-local-benchmark.lock').open('a');fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
    assert subprocess.run(['pgrep','-x','test_read_write'],capture_output=True).returncode==1
    (logs/'processes-before.log').write_bytes(subprocess.check_output(['ps','-eo','pid,ppid,comm,%cpu,%mem,args']))
    rg=subprocess.run(['pgrep','-x','rg'],capture_output=True,text=True).stdout.split()
    (logs/'rg-cleanup.log').write_text('before='+str(rg)+'\n')
    if rg:subprocess.run(['kill','-TERM',*rg],check=False);time.sleep(1)
    rg=subprocess.run(['pgrep','-x','rg'],capture_output=True,text=True).stdout.split()
    if rg:subprocess.run(['kill','-KILL',*rg],check=False)
    assert subprocess.run(['pgrep','-x','rg'],capture_output=True).returncode==1
    (logs/'host.txt').write_text(''.join(subprocess.check_output(c,text=True) for c in [['uname','-a'],['lscpu'],['free','-h'],['df','-h',str(run)],['findmnt','-T',str(run)],['g++','--version']]))
    (run/'tmp').mkdir();env['TMPDIR']=str(run/'tmp')
    git=['git','-c','safe.directory='+str(repo),'-C',str(repo)]
    save(logs/'source-version.json',dict(head=subprocess.check_output(git+['rev-parse','HEAD'],text=True).strip(),branch=subprocess.check_output(git+['branch','--show-current'],text=True).strip(),dirty=True))
    (logs/'source-status.txt').write_bytes(subprocess.check_output(git+['status','--short']))
    (logs/'source-working.patch').write_bytes(subprocess.check_output(git+['diff','--binary']))
    names=subprocess.check_output(git+['ls-files','-c','-o','--exclude-standard','-z']).decode().split('\0')
    production=run/'production/source'
    for name in names:
        q=repo/name
        if not name or not q.is_file() or name.startswith('validation/'):continue
        dest=production/name;dest.parent.mkdir(parents=True,exist_ok=True);shutil.copyfile(q,dest)
    save(logs/'production-source-sha256.json',manifest(production))
    with tarfile.open(logs/'tested-source.tar.gz','w:gz') as f:f.add(production,arcname='source')
    prod_build=run/'production/build'
    targets=['test_read_write','test_small_vertex_layer_stats','test_whole_file_compaction','test_sst_cache_lifecycle','test_sst_cache_reload']
    save(logs/'status.json',dict(state='running',stage='production-build'))
    configure(production,prod_build,'production',targets)
    assert '100% tests passed' in execute(['ctest','--test-dir',prod_build,'--output-on-failure'],'production-ctest')
    execute([prod_build/'test_whole_file_compaction','--whole_test_separate_delete=true'],'separate-deletion')
    for stage,mode in [('outputs','recover-old'),('manifest','recover-new')]:
        path=run/('crash-'+stage)
        execute([prod_build/'test_whole_file_compaction','--whole_test_root='+str(path),'--whole_test_mode=crash-'+stage],'crash-'+stage,expected=86)
        execute([prod_build/'test_whole_file_compaction','--whole_test_root='+str(path),'--whole_test_mode='+mode],'recover-'+stage)
    execute([prod_build/'test_read_write','--three_layer_file_compaction=true','--open_rw_concurrent=true'],'concurrent-rejection',expected=2)
    scaled=run/'scaled/source';shutil.copytree(production,scaled)
    (logs/'scaled-capacity.patch').write_text(scale(scaled));scaled_build=run/'scaled/build'
    save(logs/'status.json',dict(state='running',stage='scaled-build'))
    configure(scaled,scaled_build,'scaled',['test_read_write','test_small_vertex_layer_stats','test_whole_file_compaction'])
    execute([scaled_build/'test_whole_file_compaction'],'scaled-unit')
    # Same observation-only DB4 branch as the previous test, independent build.
    baseline=run/'baseline/source';baseline.mkdir(parents=True)
    archive=subprocess.check_output(git+['archive','e26c7438bcb018b131ce52dccd3e692abb18f94f'])
    with tarfile.open(fileobj=io.BytesIO(archive)) as f:f.extractall(baseline,filter='data')
    original=(baseline/'core/edge_iterator.h').read_text()
    repaired=(production/'core/edge_iterator.h').read_text()
    (logs/'baseline-reader-repair.patch').write_text(''.join(difflib.unified_diff(original.splitlines(True),repaired.splitlines(True),fromfile='DB4-reader',tofile='shared-reader-repair')))
    (baseline/'core/edge_iterator.h').write_text(repaired)
    scale(baseline);base_build=run/'baseline/build'
    configure(baseline,base_build,'baseline',['test_read_write'])
    save(logs/'scaled-source-sha256.json',manifest(scaled))
    save(logs/'binaries.json',{name:sha(binary) for name,binary in [('production',prod_build/'test_read_write'),('scaled',scaled_build/'test_read_write'),('baseline',base_build/'test_read_write'),('oracle',scaled_build/'test_small_vertex_layer_stats')]})
    dataset=Path('/home/zjh/lsmg-physical-gc-20261026/paired/random.b')
    reference=json.loads((repo.parent/'Lsmg-chz-merge-work-1/validation/20261026-physical-gc/paired/input.json').read_text())
    assert sha(dataset)==reference['sha256'];save(logs/'input.json',reference)
    oracle=run/'oracle';oracle.mkdir()
    text=execute(['/usr/bin/time','-v','taskset','-c','0,1',scaled_build/'test_small_vertex_layer_stats','--layer_stats_test_dataset='+str(dataset),'--layer_stats_test_vertices=65536','--db_path='+str(oracle/'Db'),'--mmap_path='+str(oracle/'index.mmap'),'--small_vertex_layer_stats=true','--three_layer_file_compaction=true','--small_vertex_layer_stats_path='+str(oracle/'stats.jsonl')],'full-oracle',oracle)
    assert '[DATASET_ORACLE] vertices=65536 records=4194304 errors=0' in text
    shutil.copyfile(oracle/'stats.jsonl',logs/'oracle-stats.jsonl')
    common=['--dataset_name=local-synthetic','--dataset_path='+str(dataset),'--thread_num=2','--memtable_num=4','--max_subcompactions=1','--reserve_node=4','--large_vertex=1000','--immediate_promotion=true','--release_write_memory=true','--release_sst_pages_interval_ms=0','--directed=true','--del_rate=0','--shuffle_edge=false','--LOAD_OLD_DATA=false','--OPEN_SSTDATA_CACHE=true','--open_rw_concurrent=false','--get_edges_type=iterator','--alg_app=bfs,sssp','--source=0','--test_times=2','--read_p=8','--small_vertex_layer_stats=true']
    results={}
    # Counterbalance baseline/modified order across three repetitions.
    cases=[('baseline-1',base_build,False),('compact-1',scaled_build,True),('compact-2',scaled_build,True),('baseline-2',base_build,False),('baseline-3',base_build,False),('compact-3',scaled_build,True),('production-compact',prod_build,True)]
    for case,build,enabled in cases:
        save(logs/'status.json',dict(state='running',stage=case));job=run/'jobs'/case;job.mkdir(parents=True)
        flags=common+['--db_path='+str(job/'Db'),'--mmap_path='+str(job/'index.mmap'),'--small_vertex_layer_stats_path='+str(job/'stats.jsonl')]
        if enabled:flags+=['--three_layer_file_compaction=true']
        text=execute(['/usr/bin/time','-v','taskset','-c','0,1',build/'test_read_write',*flags],case,job)
        assert 'Finish all the tests!' in text
        errors=int(re.search(r'@write_verify: (\d+)/100 failed',text)[1]);assert errors==0,(case,errors)
        reports=[json.loads(s) for s in (job/'stats.jsonl').read_text().splitlines()]
        shutil.copyfile(job/'stats.jsonl',logs/(case+'-stats.jsonl'))
        final=next(r for r in reports if r['tag']=='before_algorithms')
        assert final['indexed_records']==4194304 and final['l0_files']==0
        assert all(g['indexed_records']==64*g['vertices'] for g in final['by_layer_mask'])
        if enabled:assert final['by_layer_count'][3]['vertices']==final['by_layer_count'][4]['vertices']==0
        bfs_section=text.split('Run bfs',1)[1].split('Run sssp',1)[0]
        sssp_section=text.split('Run sssp',1)[1]
        bfs=list(map(int,re.findall(r'\bsum=(\d+)',bfs_section)));sssp=list(map(int,re.findall(r'\bsum=(\d+)',sssp_section)))
        assert bfs==[reference['bfs']['sum']]*2
        bfs_times=list(map(float,re.findall(r'\brun_time=([0-9.e+-]+)',bfs_section)))
        sssp_times=list(map(float,re.findall(r'\brun_time=([0-9.e+-]+)',sssp_section)))
        assert len(bfs_times)==len(sssp_times)==len(sssp)==2
        write=float(re.search(r'@Write total time\(sec\):\s*([0-9.e+-]+)',text)[1])
        phase=re.findall(r'\[THREE_LAYER_FILE_COMPACTION\] (\{[^\n]+\})',text)
        results[case]=dict(write_seconds=write,bfs_sums=bfs,sssp_sums=sssp,bfs_times=bfs_times,sssp_times=sssp_times,phase_read_errors=errors,reports=reports,phase=[json.loads(s) for s in phase])
        if case!='baseline-1':assert sssp==results['baseline-1']['sssp_sums'],(case,sssp)
        save(logs/'results.json',results)
    save(logs/'status.json',dict(state='completed',exit_code=0,commands=commands))
except BaseException as error:
    (logs/'diagnostic.txt').write_text(traceback.format_exc());save(logs/'status.json',dict(state='failed',exit_code=1,error=str(error),commands=commands));raise
