"""Full soc-LiveJournal on local WSL, production capacities, shared binary."""
from pathlib import Path
import argparse,difflib,fcntl,hashlib,io,json,os,re,shutil,subprocess,tarfile,time,traceback
repo=Path(__file__).resolve().parents[1]
p=argparse.ArgumentParser();p.add_argument('--label',required=True);p.add_argument('--run-root',required=True);a=p.parse_args()
run=Path(a.run_root);logs=repo/'validation/20261028-soc-live-whole-file'/a.label
run.mkdir(parents=True,exist_ok=False);logs.mkdir(parents=True,exist_ok=False)
env=os.environ.copy();env.update(OMP_NUM_THREADS='16',OMP_DYNAMIC='FALSE',TMPDIR=str(run/'tmp'));(run/'tmp').mkdir()
commands=[];stage='preflight'
def save(q,obj):q.write_text(json.dumps(obj,ensure_ascii=False,indent=2)+'\n')
def sha(q):
    h=hashlib.sha256()
    with q.open('rb') as f:
        for b in iter(lambda:f.read(8<<20),b''):h.update(b)
    return h.hexdigest()
def call(cmd,name,cwd=run,timeout=3600,extra=None):
    cmd=list(map(str,cmd));started=time.monotonic();e=env.copy();e.update(extra or {})
    save(logs/'status.json',dict(state='running',stage=name,started=time.strftime('%Y-%m-%dT%H:%M:%S%z')))
    with (logs/(name+'.log')).open('w') as out:
        rc=subprocess.call(cmd,cwd=cwd,env=e,stdout=out,stderr=subprocess.STDOUT,timeout=timeout)
    row=dict(command=cmd,cwd=str(cwd),exit_code=rc,seconds=time.monotonic()-started)
    commands.append(row);save(logs/(name+'.status.json'),row);print(name,rc,flush=True)
    if rc:raise RuntimeError(name+' exit '+str(rc))
    return (logs/(name+'.log')).read_text()
try:
    locks=[]
    for path in [run.parent/'.lsmg-local-benchmark.lock',Path('/var/tmp/lsmg-soc-live-preexperiment.lock')]:
        f=path.open('a');fcntl.flock(f,fcntl.LOCK_EX|fcntl.LOCK_NB);locks.append(f)
    (logs/'processes-before.log').write_bytes(subprocess.check_output(['ps','-eo','pid,ppid,comm,%cpu,%mem,args']))
    assert subprocess.run(['pgrep','-x','test_read_write'],capture_output=True).returncode==1
    rg=subprocess.run(['pgrep','-x','rg'],capture_output=True,text=True).stdout.split();(logs/'rg-cleanup.log').write_text('before='+str(rg)+'\n')
    if rg:subprocess.run(['kill','-TERM',*rg]);time.sleep(1)
    rg=subprocess.run(['pgrep','-x','rg'],capture_output=True,text=True).stdout.split()
    if rg:subprocess.run(['kill','-KILL',*rg])
    assert subprocess.run(['pgrep','-x','rg'],capture_output=True).returncode==1
    (logs/'host.txt').write_text(''.join(subprocess.check_output(c,text=True) for c in [['uname','-a'],['lscpu'],['free','-h'],['df','-h',str(run)],['findmnt','-T',str(run)],['g++','--version']]))
    source_data=Path('/home/zjh/lsmg-pack-20261009/datasets/soc-LiveJournal1.txt.b')
    expected_sha='fe60f0ddf2013d7b229e4c095be353efb0db50be98d76355a829497c80f16113'
    assert source_data.stat().st_size==1103900368 and sha(source_data)==expected_sha
    # Input also lives on the WSL ext4 test disk; no Windows-mounted database.
    dataset=run/'soc-LiveJournal1.txt.b';shutil.copyfile(source_data,dataset);assert sha(dataset)==expected_sha
    save(logs/'input.json',dict(source=str(source_data),path=str(dataset),bytes=dataset.stat().st_size,sha256=expected_sha,vertices=4847571,edges=68993773,shuffle=True,shuffle_engine='std::mt19937(0), same executable'))
    git=['git','-c','safe.directory='+str(repo),'-C',str(repo)];commit=subprocess.check_output(git+['rev-parse','HEAD'],text=True).strip()
    save(logs/'source-version.json',dict(head=commit,branch=subprocess.check_output(git+['branch','--show-current'],text=True).strip(),engine_source='committed archive; isolated common benchmark patches below'))
    source=run/'source';source.mkdir()
    with tarfile.open(fileobj=io.BytesIO(subprocess.check_output(git+['archive',commit]))) as f:f.extractall(source,filter='data')
    # New diagnostics are not modifications to the engine's compaction policy.
    for name in ['tools/soc_live_reference.cpp','test/soc_live_verify.h']:
        shutil.copyfile(repo/name,source/name)
    before={n:(source/n).read_text() for n in ['app/sssp.h','app/bfs.h','test/test_read_write.cpp','CMakeLists.txt']}
    fixed=repo.parent/'Lsmg-chz-merge-work-1/app/sssp.h'
    shutil.copyfile(fixed,source/'app/sssp.h')
    save(logs/'shared-sssp-origin.json',dict(path=str(fixed),sha256=sha(fixed)))
    q=source/'app/bfs.h';text=q.read_text();needle='const lsmgraph::SequenceNumber_t seq = lsmgraph::MAX_SEQ_ID) {'
    assert needle in text;text=text.replace(needle,'const lsmgraph::SequenceNumber_t seq = lsmgraph::MAX_SEQ_ID, std::vector<value_t>* result = nullptr) {',1)
    assert '  delete visited;' in text;text=text.replace('  delete visited;','  if (result) *result = std::move(values);\n  delete visited;',1);q.write_text(text)
    q=source/'test/test_read_write.cpp';text=q.read_text();text=text.replace('#include "app/sssp.h"','#include "app/sssp.h"\n#include "test/soc_live_verify.h"',1)
    start=text.index('        double three_layer_seconds = 0;');end=text.index('        if (write_timing_valid)',start)
    text=text[:start]+'''        auto maintenance_start = std::chrono::steady_clock::now();
        if (FLAGS_three_layer_file_compaction)
          static_cast<lsmgraph::LSMStore*>(txn)->CompactThreeLayerFilesToBottom();
        else {txn->WaitForBackgroundFlush(); txn->ForceCompactL0(); txn->WaitForBackgroundFlush();}
        double three_layer_seconds = std::chrono::duration<double>(std::chrono::steady_clock::now()-maintenance_start).count();
'''+text[end:]
    text=text.replace('@Three-layer file compaction time(sec):','@Sealed write-end maintenance time(sec):')
    needle='''        std::chrono::steady_clock::time_point t1 = std::chrono::steady_clock::now();
        vertex_t vertex_num = graphdata.node_num;'''
    assert needle in text;text=text.replace(needle,'''        std::vector<int64_t> soc_result;
        std::chrono::steady_clock::time_point t1 = std::chrono::steady_clock::now();
        vertex_t vertex_num = graphdata.node_num;''',1)
    text=text.replace('          run_bfs(txn, seq);','          if (run_bfs(txn, seq, &soc_result)) throw std::runtime_error("BFS failed");',1)
    text=text.replace('          run_sssp(txn, seq);','          if (run_sssp(txn, seq, &soc_result)) throw std::runtime_error("SSSP failed");',1)
    needle='''        utils::get_io_info(alg_app + "_" + std::to_string(i) + "_");'''
    assert needle in text;text=text.replace(needle,'''        if (const char* result_root=std::getenv("LSMG_SOC_RESULTS")) {
          std::ofstream output(std::string(result_root)+"/"+alg_app+"-"+std::to_string(i)+".bin", std::ios::binary);
          output.write(reinterpret_cast<const char*>(soc_result.data()),soc_result.size()*sizeof(int64_t));
          if (!output) throw std::runtime_error("algorithm result output failed");
        }
'''+needle,1)
    needle='''    delete txn;''';assert needle in text;text=text.replace(needle,'    VerifySocLive(txn);\n'+needle,1)
    # The input-order fingerprint is outside every measured phase.
    start=text.index('void load_data(');end=text.index('\nvertex_t random_uniform_int',start)
    part=text[start:end];needle='  double over = utils::get_memory_usage();'
    assert needle in part;part=part.replace(needle,'''  uint64_t ordered_hash=1469598103934665603ull;
  for (const auto& edge:graphdata.edges_pairs) {ordered_hash=(ordered_hash^edge.first)*1099511628211ull;ordered_hash=(ordered_hash^edge.second)*1099511628211ull;}
  std::cout<<"[INPUT_ORDER_FNV64] "<<ordered_hash<<std::endl;
'''+needle,1);text=text[:start]+part+text[end:];q.write_text(text)
    # Existing independent small-graph SSSP regression, adapted only for the
    # absence of the old dynamic-consolidation flag on DB4.
    text=(repo.parent/'Lsmg-chz-merge-work-1/test/test_sssp_correctness.cpp').read_text()
    text=text.replace('        FLAGS_enable_vertex_consolidation = false;\n','')
    (source/'test/test_soc_sssp.cpp').write_text(text)
    q=source/'CMakeLists.txt';q.write_text(q.read_text()+'''\nadd_executable(test_soc_sssp test/test_soc_sssp.cpp src/flags.cc)
target_link_libraries(test_soc_sssp LSMGraph -lgflags)
add_test(NAME soc-sssp-correctness COMMAND test_soc_sssp)
''')
    (logs/'common-benchmark.patch').write_text(''.join(''.join(difflib.unified_diff(old.splitlines(True),(source/n).read_text().splitlines(True),fromfile='committed/'+n,tofile='benchmark/'+n)) for n,old in before.items()))
    # Git archive normalizes the Windows checkout's CRLF; compare config text.
    assert (source/'core/config.h').read_text()==(repo/'core/config.h').read_text()
    save(logs/'source-sha256.json',{str(q.relative_to(source)):sha(q) for q in source.rglob('*') if q.is_file() and not str(q.relative_to(source)).startswith('validation/')})
    with tarfile.open(logs/'tested-source.tar.gz','w:gz') as f:f.add(source,arcname='source',filter=lambda i:None if '/validation/' in i.name else i)
    ref=run/'reference';ref.mkdir()
    call(['g++','-O3','-std=c++17',source/'tools/soc_live_reference.cpp','-o',run/'soc_reference'],'reference-build')
    call(['/usr/bin/time','-v',run/'soc_reference',dataset,ref,'4847571','926457'],'reference-run')
    reference=json.loads((ref/'reference.json').read_text());assert reference['bfs_sum']==26790130 and reference['sssp_sum']==167364989
    reference['sha256']={name:sha(ref/name) for name in ['reference.csr','bfs.bin','sssp.bin']};save(logs/'reference.json',reference)
    build=run/'build'
    call(['cmake','-S',source,'-B',build,'-DCMAKE_C_COMPILER=/usr/bin/gcc','-DCMAKE_CXX_COMPILER=/usr/bin/g++'],'configure')
    call(['cmake','--build',build,'-j4','--target','test_read_write','test_soc_sssp','test_small_vertex_layer_stats','test_whole_file_compaction','test_sst_cache_lifecycle','test_sst_cache_reload'],'build')
    assert '100% tests passed' in call(['ctest','--test-dir',build,'--output-on-failure'],'ctest')
    save(logs/'binaries.json',dict(engine=sha(build/'test_read_write'),reference=sha(run/'soc_reference')))
    flags=['--dataset_name=soc-LiveJournal1','--dataset_path='+str(dataset),'--thread_num=16','--memtable_num=3','--max_subcompactions=4','--reserve_node=0','--large_vertex=1000','--immediate_promotion=true','--migrate_large_vertex=true','--bucket_only_read=true','--release_write_memory=true','--release_sst_pages_interval_ms=0','--directed=true','--del_rate=0','--shuffle_edge=true','--LOAD_OLD_DATA=false','--OPEN_SSTDATA_CACHE=true','--support_mulversion=true','--open_rw_concurrent=false','--get_edges_type=iterator','--alg_app=bfs,sssp','--source=926457','--test_times=2','--read_p=10000','--small_vertex_layer_stats=true','--l0_compact_threshold=0']
    results={};order_hash=None
    for case,enabled in [('baseline-1',False),('compact-1',True),('compact-2',True),('baseline-2',False),('baseline-3',False),('compact-3',True)]:
        job=run/'jobs'/case;job.mkdir(parents=True)
        text=call(['/usr/bin/time','-v','taskset','-c','0-15',build/'test_read_write',*flags,'--three_layer_file_compaction='+str(enabled).lower(),'--db_path='+str(job/'Db'),'--mmap_path='+str(job/'index.mmap'),'--small_vertex_layer_stats_path='+str(job/'stats.jsonl')],case,job,extra=dict(LSMG_SOC_CSR=str(ref/'reference.csr'),LSMG_SOC_RESULTS=str(job)))
        assert '[SOC_LIVE_ORACLE] vertices=4847571 records=68993773 errors=0' in text
        phase_errors=int(re.search(r'@write_verify: (\d+)/100 failed',text)[1]);assert phase_errors==0,(case,phase_errors)
        current_hash=int(re.search(r'\[INPUT_ORDER_FNV64\] (\d+)',text)[1]);order_hash=current_hash if order_hash is None else order_hash;assert current_hash==order_hash
        bfs_section=text.split('Run bfs',1)[1].split('Run sssp',1)[0];sssp_section=text.split('Run sssp',1)[1]
        bfs=list(map(int,re.findall(r'\bsum=(\d+)',bfs_section)));sssp=list(map(int,re.findall(r'\bsum=(\d+)',sssp_section)))
        assert bfs==[reference['bfs_sum']]*2 and sssp==[reference['sssp_sum']]*2
        distances={name:sha(job/name) for name in ['bfs-0.bin','bfs-1.bin','sssp-0.bin','sssp-1.bin']}
        assert all(distances[name]==reference['sha256'][name.split('-')[0]+'.bin'] for name in distances)
        reports=[json.loads(s) for s in (job/'stats.jsonl').read_text().splitlines()];shutil.copyfile(job/'stats.jsonl',logs/(case+'-stats.jsonl'))
        final=next(r for r in reports if r['tag']=='before_algorithms');assert final['l0_files']==0
        if enabled:assert final['by_layer_count'][3]['vertices']==final['by_layer_count'][4]['vertices']==0
        results[case]=dict(write_seconds=float(re.search(r'@Write total time\(sec\):\s*([0-9.e+-]+)',text)[1]),bfs_times=list(map(float,re.findall(r'\brun_time=([0-9.e+-]+)',bfs_section))),sssp_times=list(map(float,re.findall(r'\brun_time=([0-9.e+-]+)',sssp_section))),bfs_sums=bfs,sssp_sums=sssp,full_distance_sha256=distances,input_order_fnv64=current_hash,phase_read_errors=phase_errors,phase=[json.loads(s) for s in re.findall(r'\[THREE_LAYER_FILE_COMPACTION\] (\{[^\n]+\})',text)],reports=reports)
        save(logs/'results.json',results)
    save(logs/'status.json',dict(state='completed',exit_code=0,commands=commands))
except BaseException as error:
    (logs/'diagnostic.txt').write_text(traceback.format_exc());save(logs/'status.json',dict(state='failed',exit_code=1,error=str(error),commands=commands));raise
