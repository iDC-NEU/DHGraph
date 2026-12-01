"""Local WSL validation, fresh directories, no remote/server actions."""
from pathlib import Path
import argparse,difflib,fcntl,hashlib,io,json,os,re,shutil,subprocess,tarfile,time,traceback

repo=Path(__file__).resolve().parents[1]
BASE='da69c29048c48a33d5061afd012bd936988dc9bb'
p=argparse.ArgumentParser();p.add_argument('--run-root',required=True);p.add_argument('--label',required=True)
p.add_argument('--dataset',required=True);p.add_argument('--reference',required=True);args=p.parse_args()
run=Path(args.run_root);logs=repo/'validation/20261028-layer-stats'/args.label
run.mkdir(parents=True,exist_ok=False);logs.mkdir(parents=True,exist_ok=False)
def sha(path):return hashlib.sha256(path.read_bytes()).hexdigest()
def text_sha(path):return hashlib.sha256(path.read_bytes().replace(b'\r\n',b'\n')).hexdigest()
def save(path,value):path.write_text(json.dumps(value,indent=2)+'\n')
git=['git','-c','safe.directory='+str(repo),'-C',str(repo)]
commands=[]
env=os.environ.copy();env.update(OMP_NUM_THREADS='2',OMP_DYNAMIC='FALSE')
def execute(cmd,name,cwd=run,timeout=1800,environment=None):
    cmd=list(map(str,cmd));start=time.monotonic()
    with (logs/(name+'.log')).open('w') as out:
        try:rc=subprocess.call(cmd,cwd=cwd,env=environment or env,stdout=out,stderr=subprocess.STDOUT,timeout=timeout)
        except subprocess.TimeoutExpired:rc=124
    row=dict(command=cmd,cwd=str(cwd),exit_code=rc,seconds=time.monotonic()-start)
    save(logs/(name+'.status.json'),row);commands.append(row);print(name,rc,flush=True)
    if rc:raise RuntimeError(name+' exit '+str(rc))
    return (logs/(name+'.log')).read_text()
def manifest(source):return {str(q.relative_to(source)):sha(q) for q in source.rglob('*') if q.is_file()}
try:
    lock=(run.parent/'.lsmg-local-benchmark.lock').open('a');fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
    assert subprocess.run(['pgrep','-x','test_read_write'],capture_output=True).returncode==1
    (logs/'processes-before.log').write_bytes(subprocess.check_output(['ps','-eo','pid,ppid,comm,%cpu,%mem,args']))
    pids=subprocess.run(['pgrep','-x','rg'],capture_output=True,text=True).stdout.split()
    (logs/'rg-cleanup.log').write_text('before='+str(pids)+'\n')
    if pids:subprocess.run(['kill','-TERM',*pids],check=False);time.sleep(1)
    pids=subprocess.run(['pgrep','-x','rg'],capture_output=True,text=True).stdout.split()
    if pids:subprocess.run(['kill','-KILL',*pids],check=False)
    assert subprocess.run(['pgrep','-x','rg'],capture_output=True).returncode==1
    (logs/'host.txt').write_text(''.join(subprocess.check_output(c,text=True) for c in [['uname','-a'],['lscpu'],['free','-h'],['df','-h',str(run)],['findmnt','-T',str(run)],['g++','--version']]))
    (run/'tmp').mkdir();env['TMPDIR']=str(run/'tmp')
    metadata=dict(head=subprocess.check_output(git+['rev-parse','HEAD'],text=True).strip(),branch=subprocess.check_output(git+['branch','--show-current'],text=True).strip())
    metadata['base']=BASE
    assert subprocess.run(git+['merge-base','--is-ancestor',BASE,'HEAD'],capture_output=True).returncode==0
    save(logs/'source-version.json',metadata)
    (logs/'source-status.txt').write_bytes(subprocess.check_output(git+['status','--short']))
    (logs/'source-working.patch').write_bytes(subprocess.check_output(git+['diff','--binary']))
    dataset=Path(args.dataset);reference=json.loads(Path(args.reference).read_text())
    assert sha(dataset)==reference['sha256'];save(logs/'input.json',reference)
    files=subprocess.check_output(git+['ls-files','-c','-o','--exclude-standard','-z']).decode().split('\0')
    source=run/'production/source'
    for name in files:
        q=repo/name
        if not name or not q.is_file() or name.startswith('validation/'):continue
        dest=source/name;dest.parent.mkdir(parents=True,exist_ok=True);shutil.copyfile(q,dest)
    save(logs/'production-source-sha256.json',manifest(source))
    save(logs/'status.json',dict(state='running',stage='production-build'))
    build=run/'production/build'
    execute(['cmake','-S',source,'-B',build,'-DCMAKE_C_COMPILER=/usr/bin/gcc','-DCMAKE_CXX_COMPILER=/usr/bin/g++'],'production-configure')
    execute(['cmake','--build',build,'-j4','--target','test_read_write','test_small_vertex_layer_stats','test_sst_cache_lifecycle','test_sst_cache_reload'],'production-build')
    text=execute(['ctest','--test-dir',build,'--output-on-failure'],'production-ctest')
    assert '100% tests passed' in text
    unit=execute([build/'test_small_vertex_layer_stats'],'production-stats-detail')
    row=json.loads(next(s.split('] ',1)[1] for s in unit.splitlines() if s.startswith('[STATS_UNIT_JSON] ')))
    assert row['indexed_records']==238 and row['by_layer_count'][3]['indexed_records']==90
    assert row['by_layer_mask'][7]['indexed_records']==31 and row['by_layer_mask'][11]['indexed_records']==59
    assert row['tag']=='quote"\\\n'
    save(logs/'unit-json.json',row)
    scaled=run/'scaled/source';shutil.copytree(source,scaled)
    q=scaled/'core/config.h';before=q.read_text()
    after=before.replace('#define MAX_TABLE_SIZE (64*(1<<20)/1)','#define MAX_TABLE_SIZE (1048576)').replace('#define SST_CAPACITY_RESERVE (26150110/8)','#define SST_CAPACITY_RESERVE (65536)').replace('BODY_BUFFER_SIZE = (4*(1<<20) / sizeof(EdgeBody_t))','BODY_BUFFER_SIZE = (65536 / sizeof(EdgeBody_t))').replace('PROPERTY_BUFFER_SIZE = (4*(1<<20))','PROPERTY_BUFFER_SIZE = (65536)').replace('MAX_EFILE_SiZE = 64*(1<<20)/1','MAX_EFILE_SiZE = 1048576').replace('LEVEL_FILE_RATIO = 10','LEVEL_FILE_RATIO = 2')
    assert after!=before;q.write_text(after)
    (logs/'scaled-capacity.patch').write_text(''.join(difflib.unified_diff(before.splitlines(True),after.splitlines(True),fromfile='production',tofile='scaled')))
    scaled_build=run/'scaled/build'
    execute(['cmake','-S',scaled,'-B',scaled_build,'-DCMAKE_C_COMPILER=/usr/bin/gcc','-DCMAKE_CXX_COMPILER=/usr/bin/g++'],'scaled-configure')
    execute(['cmake','--build',scaled_build,'-j4','--target','test_read_write','test_small_vertex_layer_stats'],'scaled-build')
    # A fresh copy of the exact parent measures/validates the original DB4
    # program too. Only compiler paths and the identical capacity are adapted.
    base=run/'baseline/source';base.mkdir(parents=True)
    archive=subprocess.check_output(git+['archive',BASE])
    with tarfile.open(fileobj=io.BytesIO(archive)) as f:
        for member in f.getmembers():assert (base/member.name).resolve().is_relative_to(base)
        f.extractall(base,filter='data')
    q=base/'CMakeLists.txt';old=q.read_text();q.write_text(old.replace('/usr/bin/gcc-11','/usr/bin/gcc').replace('/usr/bin/g++-11','/usr/bin/g++'))
    (base/'core/config.h').write_text(after)
    base_build=run/'baseline/build'
    execute(['cmake','-S',base,'-B',base_build],'baseline-configure')
    execute(['cmake','--build',base_build,'-j4','--target','test_read_write'],'baseline-build')
    save(logs/'scaled-source-sha256.json',manifest(scaled));save(logs/'baseline-source-sha256.json',manifest(base))
    save(logs/'binaries.json',{name:sha(binary) for name,binary in [('production',build/'test_read_write'),('scaled',scaled_build/'test_read_write'),('baseline',base_build/'test_read_write'),('production-stats-test',build/'test_small_vertex_layer_stats'),('scaled-stats-test',scaled_build/'test_small_vertex_layer_stats')]})
    unchanged=['src/lsmstore.cpp','src/compaction.cpp','core/compaction.h','core/edge_iterator.h','src/bucket.cpp','core/DataStructs.h','app/bfs.h','app/sssp.h','util/loader.h']
    assert all(text_sha(source/n)==text_sha(base/n) for n in unchanged)
    save(logs/'unchanged-engine.json',dict(normalization='CRLF_to_LF_only',files={n:text_sha(source/n) for n in unchanged}))
    oracle=run/'oracle';oracle.mkdir();(oracle/'tmp').mkdir()
    oracle_env=env.copy();oracle_env['TMPDIR']=str(oracle/'tmp')
    text=execute(['/usr/bin/time','-v','taskset','-c','0,1',scaled_build/'test_small_vertex_layer_stats','--layer_stats_test_dataset='+str(dataset),'--layer_stats_test_vertices='+str(reference['vertices']),'--db_path='+str(oracle/'Db'),'--mmap_path='+str(oracle/'index.mmap'),'--small_vertex_layer_stats=true','--small_vertex_layer_stats_path='+str(oracle/'stats.jsonl')],'scaled-full-oracle',oracle,environment=oracle_env)
    assert f"[DATASET_ORACLE] vertices={reference['vertices']} records={reference['edges']} errors=0" in text
    shutil.copyfile(oracle/'stats.jsonl',logs/'oracle-stats.jsonl')
    common=['--dataset_name=local-synthetic','--dataset_path='+str(dataset),'--thread_num=2','--memtable_num=4','--max_subcompactions=1','--reserve_node=4','--large_vertex=1000','--immediate_promotion=true','--release_write_memory=true','--release_sst_pages_interval_ms=0','--directed=true','--del_rate=0','--shuffle_edge=false','--LOAD_OLD_DATA=false','--OPEN_SSTDATA_CACHE=true','--open_rw_concurrent=false','--get_edges_type=iterator','--alg_app=bfs','--source=0','--test_times=2','--read_p=8']
    results={}
    for case,binary,enabled in [('scaled-original',base_build/'test_read_write',False),('scaled-stats-off',scaled_build/'test_read_write',False),('scaled-stats-on',scaled_build/'test_read_write',True),('production-stats-on',build/'test_read_write',True)]:
        job=run/'jobs'/case;job.mkdir(parents=True);(job/'tmp').mkdir();job_env=env.copy();job_env['TMPDIR']=str(job/'tmp')
        flags=common+['--db_path='+str(job/'Db'),'--mmap_path='+str(job/'index.mmap')]
        if enabled:flags+=['--small_vertex_layer_stats=true','--small_vertex_layer_stats_path='+str(job/'stats.jsonl')]
        save(logs/'status.json',dict(state='running',stage=case))
        text=execute(['/usr/bin/time','-v','taskset','-c','0,1',binary,*flags],case,job,environment=job_env)
        assert 'Finish all the tests!' in text
        section=re.search(r'-+Run bfs-+(.*)',text,re.S)[1]
        sums=list(map(int,re.findall(r'\bsum=(\d+)',section)))
        assert sums==[reference['bfs']['sum']]*2,(case,sums)
        phase_errors=int(re.search(r'@write_verify: (\d+)/100 failed',text)[1])
        reports=[]
        if enabled:
            shutil.copyfile(job/'stats.jsonl',logs/(case+'-stats.jsonl'))
            reports=[json.loads(line) for line in (job/'stats.jsonl').read_text().splitlines()]
            assert [r['tag'] for r in reports]==['after_writes_before_large_migration','before_algorithms']
            final=reports[-1]
            assert final['indexed_records']==reference['edges'] and final['large_vertices']==0 and final['l0_files']==0
            assert sum(x['vertices'] for x in final['by_layer_count'])==reference['vertices']
            assert sum(x['indexed_records'] for x in final['by_layer_mask'])==reference['edges']
            # Independent input invariant: this dataset has exactly 64 unique
            # edges per source. Weighted summaries must obey it for every mask.
            assert all(x['indexed_records']==64*x['vertices'] for x in final['by_layer_mask'])
            if case.startswith('scaled'):assert final['by_layer_count'][3]['vertices']>0
        else:assert '[SMALL_VERTEX_LAYER_STATS]' not in text
        results[case]=dict(phase_read_errors=phase_errors,bfs_sums=sums,reports=reports)
        save(logs/'results.json',results)
    state='completed_with_existing_phase_read_anomaly' if any(x['phase_read_errors'] for x in results.values()) else 'completed'
    save(logs/'summary.json',dict(state=state,base=metadata,results=results,ctest_passed=True,full_adjacency_property_oracle=True,unchanged_engine_files=unchanged,production_capacity_mib=64,production_level_ratio=10,scaled_capacity_mib=1,scaled_level_ratio=2,physical_io_claim=False))
    with tarfile.open(logs/'production-tested-source.tar.gz','w:gz') as out:out.add(source,arcname='source')
    save(logs/'archive-sha256.json',{'production-tested-source.tar.gz':sha(logs/'production-tested-source.tar.gz')})
    save(logs/'status.json',dict(state=state,exit_code=0,commands=commands))
    print('VALIDATION',state,flush=True)
except Exception:
    (logs/'diagnostic.txt').write_text(traceback.format_exc());save(logs/'status.json',dict(state='failed',commands=commands));raise
