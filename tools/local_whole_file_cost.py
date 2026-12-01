"""Matched sealed-barrier accounting after the full regression run."""
from pathlib import Path
import difflib,fcntl,hashlib,json,os,re,shutil,subprocess,time,traceback
repo=Path(__file__).resolve().parents[1]
prior=Path('/home/zjh/lsmg-svdemo7-whole-20261028-d')
run=Path('/home/zjh/lsmg-svdemo7-whole-cost-20261028-a')
logs=repo/'validation/20261028-whole-file/cost-a'
run.mkdir(exist_ok=False);logs.mkdir(parents=True,exist_ok=False)
env=os.environ.copy();env.update(OMP_NUM_THREADS='2',OMP_DYNAMIC='FALSE',TMPDIR=str(run/'tmp'));(run/'tmp').mkdir()
commands=[]
def sha(q):return hashlib.sha256(q.read_bytes()).hexdigest()
def save(q,x):q.write_text(json.dumps(x,ensure_ascii=False,indent=2)+'\n')
def call(cmd,name,cwd=run):
    cmd=list(map(str,cmd));start=time.monotonic()
    with (logs/(name+'.log')).open('w') as out:rc=subprocess.call(cmd,cwd=cwd,env=env,stdout=out,stderr=subprocess.STDOUT,timeout=1800)
    row=dict(command=cmd,cwd=str(cwd),exit_code=rc,seconds=time.monotonic()-start);commands.append(row);save(logs/(name+'.status.json'),row)
    print(name,rc,flush=True);assert rc==0,(name,rc)
    return (logs/(name+'.log')).read_text()
try:
    lock=(run.parent/'.lsmg-local-benchmark.lock').open('a');fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
    assert subprocess.run(['pgrep','-x','test_read_write'],capture_output=True).returncode==1
    (logs/'processes-before.log').write_bytes(subprocess.check_output(['ps','-eo','pid,ppid,comm,%cpu,%mem,args']))
    rg=subprocess.run(['pgrep','-x','rg'],capture_output=True,text=True).stdout.split();(logs/'rg-cleanup.log').write_text(str(rg))
    if rg:subprocess.run(['kill','-TERM',*rg]);time.sleep(1)
    rg=subprocess.run(['pgrep','-x','rg'],capture_output=True,text=True).stdout.split()
    if rg:subprocess.run(['kill','-KILL',*rg])
    assert subprocess.run(['pgrep','-x','rg'],capture_output=True).returncode==1
    (logs/'host.txt').write_text(''.join(subprocess.check_output(c,text=True) for c in [['uname','-a'],['free','-h'],['df','-h',str(run)],['findmnt','-T',str(run)]]))
    previous=repo/'validation/20261028-whole-file/run-d'
    assert json.loads((previous/'status.json').read_text())['state']=='completed'
    expected=json.loads((previous/'binaries.json').read_text())
    modified=prior/'scaled/build/test_read_write';assert sha(modified)==expected['scaled']
    source=run/'baseline-source';shutil.copytree(prior/'baseline/source',source)
    q=source/'test/test_read_write.cpp';before=q.read_text()
    needle='''        if (write_timing_valid) {\n          double total_write_seconds = write_phase1_seconds'''
    replacement='''        auto sealed_start = std::chrono::steady_clock::now();
        txn->WaitForBackgroundFlush(); txn->ForceCompactL0(); txn->WaitForBackgroundFlush();
        double sealed_seconds = std::chrono::duration<double>(std::chrono::steady_clock::now()-sealed_start).count();
        std::cout << "  @Sealed preparation time(sec): " << sealed_seconds << std::endl;
        if (write_timing_valid) {
          double total_write_seconds = sealed_seconds + write_phase1_seconds'''
    assert needle in before;after=before.replace(needle,replacement);q.write_text(after)
    (logs/'baseline-sealed-timing.patch').write_text(''.join(difflib.unified_diff(before.splitlines(True),after.splitlines(True),fromfile='DB4-shared-reader-repair',tofile='DB4-matched-sealed-barrier')))
    save(logs/'source-sha256.json',{str(q.relative_to(source)):sha(q) for q in source.rglob('*') if q.is_file()})
    build=run/'baseline-build';save(logs/'status.json',dict(state='running',stage='build'))
    call(['cmake','-S',source,'-B',build,'-DCMAKE_C_COMPILER=/usr/bin/gcc','-DCMAKE_CXX_COMPILER=/usr/bin/g++'],'configure')
    call(['cmake','--build',build,'--target','test_read_write','-j4'],'build')
    save(logs/'binaries.json',dict(baseline=sha(build/'test_read_write'),modified=sha(modified),modified_tested_source='run-d/scaled-source-sha256.json'))
    commands_old=json.loads((previous/'status.json').read_text())['commands']
    template=next(r['command'] for r in commands_old if r['command'][0]=='/usr/bin/time' and '--dataset_name=local-synthetic' in r['command'] and '--three_layer_file_compaction=true' not in r['command'])
    flags=[s for s in template if s.startswith('--') and not s.startswith(('--db_path=','--mmap_path=','--small_vertex_layer_stats_path='))]
    results={}
    for case,enabled in [('baseline-1',False),('compact-1',True),('compact-2',True),('baseline-2',False),('baseline-3',False),('compact-3',True)]:
        job=run/case;job.mkdir();save(logs/'status.json',dict(state='running',stage=case))
        extra=['--db_path='+str(job/'Db'),'--mmap_path='+str(job/'index.mmap'),'--small_vertex_layer_stats_path='+str(job/'stats.jsonl')]
        if enabled:extra+=['--three_layer_file_compaction=true']
        text=call(['/usr/bin/time','-v','taskset','-c','0,1',modified if enabled else build/'test_read_write',*flags,*extra],case,job)
        assert 'Finish all the tests!' in text and '@write_verify: 0/100 failed' in text
        bfs_section=text.split('Run bfs',1)[1].split('Run sssp',1)[0];sssp_section=text.split('Run sssp',1)[1]
        bfs=list(map(int,re.findall(r'\bsum=(\d+)',bfs_section)));sssp=list(map(int,re.findall(r'\bsum=(\d+)',sssp_section)))
        assert bfs==[193752]*2 and sssp==[1099154]*2
        bfs_times=list(map(float,re.findall(r'\brun_time=([0-9.e+-]+)',bfs_section)));sssp_times=list(map(float,re.findall(r'\brun_time=([0-9.e+-]+)',sssp_section)))
        assert len(bfs_times)==len(sssp_times)==2
        reports=[json.loads(s) for s in (job/'stats.jsonl').read_text().splitlines()]
        final=next(r for r in reports if r['tag']=='before_algorithms');assert final['indexed_records']==4194304
        if enabled:assert final['by_layer_count'][2]['vertices']==final['by_layer_count'][3]['vertices']==final['by_layer_count'][4]['vertices']==0
        phases=[json.loads(s) for s in re.findall(r'\[THREE_LAYER_FILE_COMPACTION\] (\{[^\n]+\})',text)]
        results[case]=dict(write_seconds=float(re.search(r'@Write total time\(sec\):\s*([0-9.e+-]+)',text)[1]),bfs_times=bfs_times,sssp_times=sssp_times,bfs_sums=bfs,sssp_sums=sssp,phase=phases,reports=reports)
        shutil.copyfile(job/'stats.jsonl',logs/(case+'-stats.jsonl'));save(logs/'results.json',results)
    save(logs/'status.json',dict(state='completed',exit_code=0,commands=commands))
except BaseException as error:
    (logs/'diagnostic.txt').write_text(traceback.format_exc());save(logs/'status.json',dict(state='failed',error=str(error),commands=commands));raise
