"""Headless launcher for the unchanged Guangdada MV3 collection engine."""
from __future__ import annotations
import argparse
import contextlib
import datetime as dt
import fcntl
import hashlib
import json
import os
from pathlib import Path
import shutil
import sys
import time
import zipfile
from .guangdada_headless_ui import PRESETS, PresetUI, PreparationError

ROOT=Path(__file__).resolve().parents[1]
SITE='https://www.guangdada.net/modules/creative/display-ads'
ASSETS=ROOT/'apps/guangdada-headless'

class Attention(RuntimeError):pass

def date_arg(value):
    try:
        if dt.date.fromisoformat(value).isoformat()!=value:raise ValueError()
    except ValueError:raise argparse.ArgumentTypeError('日期必须为有效YYYY-MM-DD')
    return value

def save(path,data):
    path.parent.mkdir(parents=True,exist_ok=True)
    temp=path.with_name(path.name+'.tmp')
    with temp.open('w') as f:
        os.chmod(temp,0o600);json.dump(data,f,ensure_ascii=False,indent=2);f.write('\n');f.flush();os.fsync(f.fileno())
    temp.replace(path)

def digest(path):
    h=hashlib.sha256()
    with path.open('rb') as f:
        for block in iter(lambda:f.read(1024*1024),b''):h.update(block)
    return h.hexdigest()

@contextlib.contextmanager
def state_lock(root):
    root=root.expanduser().resolve()
    marker=root/'.gdd-headless-root'
    if root.exists() and not marker.exists() and any(root.iterdir()):
        raise Attention('state-dir不是本工具的专用空目录；拒绝使用现有Chrome配置')
    root.mkdir(parents=True,exist_ok=True,mode=0o700)
    if not marker.exists():
        with marker.open('x') as f:
            os.chmod(marker,0o600);f.write(os.urandom(16).hex())
    with (root/'runner.lock').open('a') as f:
        try:fcntl.flock(f,fcntl.LOCK_EX|fcntl.LOCK_NB)
        except BlockingIOError:raise Attention('同一专用浏览器已有进程运行')
        yield root


def prepare_extension(source,state_root):
    """Freeze runtime files; no permission edits or pregrants in production."""
    source=source.resolve();names=sorted(p.name for p in source.iterdir() if p.is_file() and p.suffix in {'.js','.json','.html','.css'} and p.name not in {'package.json','package-lock.json'})
    hashes={n:digest(source/n) for n in names}
    hashes['headless-control.html']=digest(ASSETS/'control.html');hashes['headless-control.js']=digest(ASSETS/'control.js')
    record=state_root/'extension-source.json';destination=state_root/'extension'
    if record.exists():
        if json.loads(record.read_text())!=hashes:raise Attention('扩展源码变化；请结束原专用任务后显式迁移，未覆盖运行环境')
        if any(not (destination/n).exists() or digest(destination/n)!=h for n,h in hashes.items()):raise Attention('专用扩展文件校验失败')
        return destination
    if destination.exists():raise Attention('存在未完成的扩展准备目录，未覆盖')
    destination.mkdir()
    for n in names:shutil.copyfile(source/n,destination/n)
    shutil.copyfile(ASSETS/'control.html',destination/'headless-control.html');shutil.copyfile(ASSETS/'control.js',destination/'headless-control.js')
    save(record,hashes)
    return destination


class Bridge:
    def __init__(self,control):self.control=control
    def call(self,method,arg=None):
        return self.control.evaluate('''async ([method,arg])=>{
          let timer;try{return await Promise.race([window.gddHeadless[method](arg),new Promise((_,reject)=>{timer=setTimeout(()=>reject(new Error('插件观察返回超时；原任务保留，未重派')),20000);})]);}finally{clearTimeout(timer);}
        }''',[method,arg])
    def request(self,kind,**kwargs):
        result=self.call('request',{'type':kind,**kwargs})
        if not result or not result.get('ok'):raise Attention((result or {}).get('error','扩展未返回确定结果'))
        return result
    def tab_id(self,page):
        rows=[t for t in self.call('tabs') if t.get('url')==page.url]
        if len(rows)!=1:raise Attention('广大大标签页身份不唯一')
        return rows[0]['id']


def archive_zip(bridge,job,destination):
    download=bridge.call('download',job['downloadId'])
    if not download or download.get('state')!='complete':raise Attention('Chrome尚未确认ZIP保存完成')
    source=Path(download['filename'])
    if not source.is_file():raise Attention('Chrome已记完成，但未找到ZIP文件，未冒充交付')
    with zipfile.ZipFile(source) as z:
        if z.testzip() is not None:raise Attention('ZIP CRC校验失败')
        if z.namelist().count('下载报告.md')!=1:raise Attention('ZIP缺少唯一下载报告')
    source_hash=digest(source)
    if destination.exists():
        if digest(destination)!=source_hash:raise Attention('交付路径已有不同ZIP，未覆盖')
    else:
        temporary=destination.with_name(destination.name+'.part');shutil.copyfile(source,temporary)
        if digest(temporary)!=source_hash:raise Attention('ZIP复制字节校验失败')
        temporary.replace(destination)
    return {'path':str(destination),'bytes':destination.stat().st_size,'sha256':source_hash,'crc_verified':True}


def wait_task(bridge,task_id,entry,state,path,timeout=7200):
    deadline=time.monotonic()+timeout;previous=None
    while time.monotonic()<deadline:
        job=bridge.request('status',id=task_id)['job']
        if job.get('id')!=task_id or job.get('taskName')!=entry['task_name'] or job.get('firstDiscoveredSince')!=state['date']:raise Attention('任务身份或原日期不符，未继续')
        progress=(job['phase'],len(job.get('pages',[])),sum(i.get('state')=='complete' for i in job.get('items',[])))
        if progress!=previous:
            entry['phase'],entry['observed_pages'],entry['downloaded']=progress;save(path,state);previous=progress
            print(json.dumps({'task':entry['task_name'],'phase':progress[0],'pages':progress[1],'downloaded':progress[2]},ensure_ascii=False),flush=True)
        if job['phase']=='complete':return job
        if job['phase'] in {'collection-paused','failed','stopped','awaiting-permission'}:
            entry['phase']=job['phase'];save(path,state)
            raise Attention(job.get('collectionError') or job.get('error') or '任务暂停或需要媒体授权；保留原任务，未继续下一预设')
        bridge.control.wait_for_timeout(500)
    try:bridge.request('pause-collection',id=task_id)
    except Exception:pass
    raise Attention('本任务监看超时，已尝试暂停采集；断点和地址保留，不切换下一预设')


def recover_start(bridge,entry):
    rows=[r for r in bridge.request('status')['tasks'] if r.get('taskName')==entry['task_name']]
    if len(rows)!=1:raise Attention('上次启动结果不确定，尚未找到唯一原任务；未重复启动')
    return rows[0]['id']


def run_pair(context,bridge,date,run_dir,selectors=None,only=None,timeout=7200,binding=None,recover=False):
    run_dir.mkdir(parents=True,exist_ok=True);path=run_dir/'run.json'
    keys=[p['key'] for p in PRESETS if not only or p['key']==only]
    if path.exists():
        state=json.loads(path.read_text())
        if state['date']!=date or state['preset_keys']!=keys:raise Attention('运行目录日期或预设范围不同，不能混用')
        if state.get('binding')!=binding:raise Attention('运行目录属于另一专用浏览器或扩展，未恢复')
    else:
        state={'version':1,'date':date,'preset_keys':keys,'run_id':os.urandom(6).hex(),'presets':{},'binding':binding}
        save(path,state)
    page=None;current=None
    try:
        for preset in PRESETS:
            key=preset['key']
            if key not in keys:continue
            evidence=run_dir/key;evidence.mkdir(exist_ok=True)
            current=state['presets'].setdefault(key,{'task_name':f'afizzy_{key}_{date}_{state["run_id"]}','phase':'not-started'})
            if current.get('archive'):
                if not Path(current['archive']['path']).exists() or digest(Path(current['archive']['path']))!=current['archive']['sha256']:raise Attention('原交付ZIP缺失或变化，未跳过')
                continue
            if current.get('phase')=='starting' and not current.get('task_id'):
                current['task_id']=recover_start(bridge,current);save(path,state)
            if not current.get('task_id'):
                if bridge.request('status').get('collector'):raise Attention('专用配置有其他采集任务，未更改网页')
                page=page or context.new_page();page.goto(SITE,wait_until='domcontentloaded')
                tab_id=bridge.tab_id(page)
                observation=PresetUI(page,bridge,tab_id,selectors).prepare(preset,date,evidence)
                save(evidence/'preparation.json',observation)
                # No replay after this durable dispatch boundary, even if the
                # start reply or client process is lost.
                current['phase']='starting';save(path,state)
                answer=bridge.request('start',tabId=tab_id,mode='pages',untilEnd=True,firstDiscoveredSince=date,kinds=['image','video','playable'],autoResolveExternal=True,taskName=current['task_name'],expectedCardKeys=observation['cardKeys'])
                current['task_id']=answer['job']['id'];save(path,state)
            if recover:
                original=bridge.request('status',id=current['task_id'])['job']
                if original['phase']=='collection-paused':
                    page=page or context.new_page();page.goto(SITE,wait_until='domcontentloaded');page.bring_to_front()
                    position=original.get('collection',{}).get('pause',{}).get('pageNumber','原断点')
                    input(f'请在专用窗口恢复{preset["category"]}/{preset["preset"]}、日期{date}、最新创意和第{position}页，关闭详情；核对后回终端按Enter继续原任务：')
                    bridge.request('resume-collection',id=current['task_id'],tabId=bridge.tab_id(page))
            job=wait_task(bridge,current['task_id'],current,state,path,timeout)
            if job.get('collectionIncomplete') or job.get('stopReason') not in {'last-page','date-cutoff'}:raise Attention('原采集范围没有确认完成')
            current['archive']=archive_zip(bridge,job,evidence/f'{key}_{date}.zip');save(path,state)
            (evidence/'下载报告.md').write_text(bridge.call('report',job['id']))
        state['complete']=True;state.pop('attention',None);save(path,state);return state
    except BaseException as error:
        state['complete']=False;state['attention']=type(error).__name__
        if current and current.get('task_id'):
            # Only pause the task owned by this run; never stop/retry/download
            # someone else's task or end the original collection checkpoint.
            try:
                job=bridge.request('status',id=current['task_id'])['job']
                if job['phase']=='collecting':bridge.request('pause-collection',id=current['task_id'])
                (run_dir/'暂停或失败报告.md').write_text(bridge.call('report',current['task_id']))
            except Exception:pass
        if page:
            try:page.screenshot(path=str(run_dir/'attention.png'),full_page=True)
            except Exception:pass
        save(path,state);raise


def main(argv=None):
    parser=argparse.ArgumentParser(description='独立配置的广大大插件无头入口；不创建定时任务')
    parser.add_argument('command',choices=['setup','run','recover','inspect'])
    parser.add_argument('--state-dir',type=Path,default=Path.home()/'.local/share/gdd-headless')
    parser.add_argument('--extension',type=Path,default=ROOT/'apps/guangdada-media-extension')
    parser.add_argument('--date',type=date_arg)
    parser.add_argument('--output',type=Path,default=Path.home()/'Downloads/广大大无头采集')
    parser.add_argument('--selectors',type=Path,help='实站控件变化时的可选CSS适配JSON')
    parser.add_argument('--only',choices=['game','tool'])
    parser.add_argument('--timeout',type=int,default=7200)
    args=parser.parse_args(argv)
    if args.command in {'run','recover'} and not args.date:parser.error('run/recover必须指定--date YYYY-MM-DD')
    if args.timeout<1:parser.error('timeout必须大于0')
    from playwright.sync_api import sync_playwright
    try:
        with state_lock(args.state_dir) as state_root:
            extension=prepare_extension(args.extension,state_root)
            with sync_playwright() as p:
                context=p.chromium.launch_persistent_context(str(state_root/'profile'),channel='chromium',headless=args.command not in {'setup','recover'},accept_downloads=True,downloads_path=str(state_root/'downloads'),args=[f'--disable-extensions-except={extension}',f'--load-extension={extension}'])
                try:
                    worker=context.service_workers[0] if context.service_workers else context.wait_for_event('serviceworker')
                    control=context.new_page();control.goto(f'chrome-extension://{worker.url.split("/")[2]}/headless-control.html')
                    control.wait_for_function('!!window.gddHeadless');bridge=Bridge(control)
                    if args.command=='setup':
                        page=context.new_page();page.goto(SITE,wait_until='domcontentloaded');control.bring_to_front()
                        input('请在专用窗口授权、正常登录并打开展示广告列表；完成后回终端按Enter：')
                        if not bridge.call('permissions'):raise Attention('尚未授予无人值守来源/媒体权限')
                        tab_id=bridge.tab_id(page)
                        access=bridge.call('access',tab_id)
                        if access.get('blocked'):raise Attention(access['reason'])
                        if not bridge.call('scan',tab_id).get('cardKeys'):raise Attention('未确认登录后的可读素材列表')
                        print('初始化完成；后续run默认无头运行。')
                    elif args.command=='inspect':
                        status=bridge.request('status');print(json.dumps({'tasks':status['tasks'],'collector':status.get('collector')},ensure_ascii=False,indent=2))
                    else:
                        if not bridge.call('permissions'):raise Attention('请先正常执行setup登录并授权；未打开实站')
                        selectors=json.loads(args.selectors.read_text()) if args.selectors else None
                        suffix=args.only or 'both';run_dir=args.output.expanduser().resolve()/f'{args.date}_{suffix}'
                        binding={'profile':(state_root/'.gdd-headless-root').read_text(),'extension_source':digest(state_root/'extension-source.json')}
                        if args.command=='recover':
                            if not (run_dir/'run.json').exists():raise Attention('没有原任务目录；recover不会新建首次采集')
                            saved=json.loads((run_dir/'run.json').read_text())
                            if not any(e.get('task_id') or e.get('phase')=='starting' for e in saved.get('presets',{}).values()):raise Attention('没有可恢复的已派发任务')
                        result=run_pair(context,bridge,args.date,run_dir,selectors,args.only,args.timeout,binding,args.command=='recover')
                        print(json.dumps({'complete':result['complete'],'output':str(run_dir)},ensure_ascii=False))
                finally:context.close()
        return 0
    except (Attention,PreparationError,KeyboardInterrupt) as error:
        print(f'需要处理：{error}',file=sys.stderr);return 2

if __name__=='__main__':raise SystemExit(main())
