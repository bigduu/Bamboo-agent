import os,sys,json,subprocess,pathlib,shutil,platform,time
P=pathlib.Path
mode=sys.argv[1]
env=dict(os.environ)
env.pop("BAMBOO_DISABLE_CHILD_TOKEN_CACHE",None)
def call(cmd,**kw):
    return subprocess.check_output(cmd,text=True,**kw).strip()
if mode in ['baseline','candidate']:
    host=call(['rustc','-vV']).split('host: ')[1].splitlines()[0]
    print(host,env['RUNNER_ARCH'],platform.processor(),flush=True)
    assert (host.startswith('aarch64') and env['RUNNER_ARCH']=='ARM64') or (host.startswith('x86_64') and env['RUNNER_ARCH']=='X64')
    print(call(['git','rev-parse','HEAD'],cwd=mode))
    if mode=='baseline':
        for f in ['Cargo.lock','crates/engine/bamboo-engine/Cargo.toml','crates/engine/bamboo-engine/src/external_agents/local_task/events.rs','crates/engine/bamboo-engine/src/external_agents/local_task/events/tests/token_bench.rs']:
            shutil.copyfile(P('candidate')/f,P('baseline')/f)
        subprocess.run(['git','diff','--stat'],cwd=mode)
    # Independent workspaces can otherwise reuse stale path dependencies
    # when the second checkout predates the first build's fingerprints.
    target=P(env['CARGO_TARGET_DIR'])/mode
    print('Independent cargo target',target,flush=True)
    args=['cargo','test','--target-dir',str(target),'--locked','--release','--no-run','--lib','--features','bamboo-storage/test-utils','--message-format=json-render-diagnostics','-p','bamboo-engine']
    if mode=='candidate':
        args+=['-p','bamboo-storage']
    if 'windows' in host:
        linker=P(call(['rustc','--print','sysroot']))/'lib'/'rustlib'/host/'bin'/'rust-lld.exe'
        args+=['--config',f"target.{host}.linker='{linker.as_posix()}'"]
    proc=subprocess.Popen(args,cwd=mode,stdout=subprocess.PIPE,text=True)
    bins={}
    for line in proc.stdout:
        msg=json.loads(line)
        if msg.get('executable') and msg['profile']['test']:
            name=msg['target']['name']
            dest=P(mode+'-'+name+('.exe' if os.name=='nt' else '')).resolve()
            shutil.copy2(msg['executable'],dest)
            bins[name]=str(dest)
    print(bins)
    assert proc.wait()==0 and 'bamboo_engine' in bins
    P(mode+'-bin.json').write_text(json.dumps(bins))
    sys.exit(0)
bins=json.loads(P('candidate-bin.json').read_bytes())
if mode=='test':
    e=subprocess.run([bins['bamboo_engine'],'external_agents::local_task::events::tests','--test-threads=1'],cwd='candidate')
    s=subprocess.run([bins['bamboo_storage'],'control_main::tests','child_actor_runtime_tests','v2::cold_main','v2::compact_main','v2::actor_directory::','v2::recent_history','v2::history_page','v2::actor_checkpoint_lineage','v2::actor_transcript','--test-threads=1'],cwd='candidate')
    assert e.returncode==s.returncode==0
    sys.exit(0)
baseline=json.loads(P('baseline-bin.json').read_bytes())
def bench(kind,mib,observer,save,count,rep):
    cfg=dict(env,BAMBOO_BENCH_MIB=str(mib),BAMBOO_BENCH_EVENTS=str(count),BAMBOO_BENCH_OBSERVER=str(observer),BAMBOO_BENCH_SAVE_EVERY=str(save))
    if kind=='disabled': cfg['BAMBOO_DISABLE_CHILD_TOKEN_CACHE']='1'
    prog=baseline if kind=='baseline' else bins
    data=call([prog['bamboo_engine'],'child_token_history_benchmark','--ignored','--nocapture','--test-threads=1'],cwd='baseline' if kind=='baseline' else 'candidate',env=cfg,timeout=400)
    row=json.loads(data.split('CHILD_BENCH ')[1].splitlines()[0])
    row.update(mode=kind,rep=rep,os=env['RUNNER_OS'],arch=env['RUNNER_ARCH'])
    print(json.dumps(row),flush=True)
    with open('results.jsonl','a') as f: print(json.dumps(row),file=f)
    return row
rows=[]
for rep in range(3):
    for mib,observer,save,n in [(35,1,0,200),(1,1,0,200),(10,1,0,200),(35,0,0,100),(35,1,10,50)]:
        for kind in (['baseline','candidate'] if rep%2==0 else ['candidate','baseline']):
            rows.append(bench(kind,mib,observer,save,n,rep))
    rows.append(bench('disabled',35,1,0,100,rep))
for r in rows:
    if r['mode']=='candidate' or (r['mode']=='baseline' and r['os']=='macOS'):
        assert r['main_reads']==(r['events']//r['save_every'] if r['save_every'] else 0),r
    else: assert r['main_reads']==r['checks']*2,r
