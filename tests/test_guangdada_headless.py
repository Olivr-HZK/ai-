import base64
import contextlib
import io
import json
import os
import shutil
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
from ua_workflows.guangdada_headless import (Attention, Bridge, archive_zip, date_arg, main, prepare_extension, recover_start, run_pair, save, state_lock)
from ua_workflows.guangdada_headless_ui import PRESETS, PresetUI, PreparationError,unique_visible

ROOT=Path(__file__).resolve().parents[1]
PNG=base64.b64decode('iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+jRZkAAAAASUVORK5CYII=')
HTML='''<!doctype html><meta charset="utf-8"><body>
<button role="tab" aria-selected="true" id="game">游戏</button><button role="tab" aria-selected="false" id="tool">工具</button>
<div id="games"><button id="gg">快捷操作</button><button id="gp" hidden>afizzy竞品游戏</button></div>
<div id="tools" hidden><button id="tg">afizzy快捷操作</button><button id="tp" hidden>afizzy竞品</button></div>
<div class="ant-picker-range"><input id="from"><input id="to"></div><span class="ant-tag" id="applied"></span>
<button id="sort">最新创意</button><div id="cards"></div>
<ul class="ant-pagination"><li class="ant-pagination-item-active" title="1">1</li><li class="ant-pagination-next ant-pagination-disabled"><button disabled>下一页</button></li></ul>
<script>
window.events=[];let category='game',applied='none';
function cards(){let e=document.createElement('div');e.className='shadow-common-light bg-white';e.style.height='80px';let date=document.querySelector('#from').value||'2020-01-01';e.textContent=date+' ~ '+date;e.__reactFiber$t={memoizedProps:{value:{ad_key:category+'-ad',ads_type:1,preview_img_url:'https://cdn.example/'+category+'.png'}}};document.querySelector('#cards').replaceChildren(e);}
function reset(){document.querySelector('#from').value='2020-01-01';document.querySelector('#to').value='2020-01-01';document.querySelector('#sort').className='';cards();}
for(const c of ['game','tool'])document.querySelector('#'+c).onclick=()=>{category=c;for(const k of ['game','tool'])document.querySelector('#'+k).setAttribute('aria-selected',String(k===c));document.querySelector('#games').hidden=c!=='game';document.querySelector('#tools').hidden=c!=='tool';events.push('category:'+c);reset();};
document.querySelector('#gg').onclick=()=>document.querySelector('#gp').hidden=false;document.querySelector('#tg').onclick=()=>document.querySelector('#tp').hidden=false;
for(const [id,name] of [['gp','afizzy竞品游戏'],['tp','afizzy竞品']])document.querySelector('#'+id).onclick=()=>{applied=name;document.querySelector('#applied').textContent=name;events.push('preset:'+name);reset();};
for(const id of ['from','to'])document.querySelector('#'+id).oninput=e=>{events.push('date:'+category+':'+id+':'+e.target.value);cards();};
document.querySelector('#sort').onclick=()=>{document.querySelector('#sort').className='text-blue-600';events.push('sort:'+category);};reset();
</script>'''

class UnitTests(unittest.TestCase):
 def test_date_strict(self):
  for v in ['2026-11-02','2024-02-29']:self.assertEqual(date_arg(v),v)
  for v in ['2026-02-30','2026-1-2','yesterday','2026-11-02;whoami']:
   with self.assertRaises(Exception):date_arg(v)
 def test_only_expected_presets(self):
  self.assertEqual([(p['category'],p['preset']) for p in PRESETS],[('游戏','afizzy竞品游戏'),('工具','afizzy竞品')])
 def test_refuses_existing_nonprivate_profile(self):
  with tempfile.TemporaryDirectory() as d:
   root=Path(d);(root/'Preferences').write_text('{}')
   with self.assertRaises(Attention):
    with state_lock(root):pass
 def test_lock_excludes_second_process(self):
  with tempfile.TemporaryDirectory() as d:
   with state_lock(Path(d)):
    with self.assertRaises(Attention):
     with state_lock(Path(d)):pass
 def test_extension_unchanged_permissions_and_drift(self):
  with tempfile.TemporaryDirectory() as d:
   root=Path(d);extension=prepare_extension(ROOT/'apps/guangdada-media-extension',root)
   self.assertEqual(json.loads((extension/'manifest.json').read_text()),json.loads((ROOT/'apps/guangdada-media-extension/manifest.json').read_text()))
   self.assertNotIn('node_modules',[x.name for x in extension.iterdir()])
   (extension/'collector.js').write_text('drift')
   with self.assertRaises(Attention):prepare_extension(ROOT/'apps/guangdada-media-extension',root)
 def test_missing_date_before_browser_launch(self):
  with contextlib.redirect_stderr(io.StringIO()),self.assertRaises(SystemExit):main(['run'])
 def test_unknown_start_is_read_only(self):
  class B:
   def request(s,kind,**kwargs):
    self.assertEqual(kind,'status');return {'tasks':[]}
  with self.assertRaises(Attention):recover_start(B(),{'task_name':'original'})
 def test_unique_unknown_start_recovered(self):
  class B:
   def request(s,*a,**k):return {'tasks':[{'taskName':'original','id':'existing'}]}
  self.assertEqual(recover_start(B(),{'task_name':'original'}),'existing')
 def test_output_date_scope_cannot_change(self):
  with tempfile.TemporaryDirectory() as d:
   path=Path(d);save(path/'run.json',{'date':'2026-11-01','preset_keys':['game','tool']})
   with self.assertRaises(Attention):run_pair(None,None,'2026-11-02',path)
 def test_other_profile_cannot_resume_output(self):
  with tempfile.TemporaryDirectory() as d:
   path=Path(d);save(path/'run.json',{'date':'2026-11-02','preset_keys':['game','tool'],'binding':{'profile':'old'}})
   with self.assertRaises(Attention):run_pair(None,None,'2026-11-02',path,binding={'profile':'new'})
 def test_paused_first_task_does_not_prepare_next_preset(self):
  class B:
   def request(s,kind,**kw):
    self.assertEqual(kind,'status');return {'job':{'id':'original','taskName':'original','firstDiscoveredSince':'2026-11-02','phase':'collection-paused','items':[],'pages':[],'collectionError':'页加载中断'}}
   def call(s,*a):return '原任务报告'
  with tempfile.TemporaryDirectory() as d:
   path=Path(d);save(path/'run.json',{'date':'2026-11-02','preset_keys':['game','tool'],'run_id':'run','presets':{'game':{'task_id':'original','task_name':'original','phase':'collecting'}}})
   with self.assertRaises(Attention):run_pair(None,B(),'2026-11-02',path)
   self.assertNotIn('tool',json.loads((path/'run.json').read_text())['presets'])
 def test_bad_archive_does_not_get_delivered(self):
  with tempfile.TemporaryDirectory() as d:
   path=Path(d);bad=path/'bad.zip';bad.write_bytes(b'not a zip')
   class B:
    def call(s,*a):return {'state':'complete','filename':str(bad)}
   with self.assertRaises(Exception):archive_zip(B(),{'downloadId':1},path/'delivered.zip')
   self.assertFalse((path/'delivered.zip').exists())
 def test_unknown_start_multiple_matches_not_guessed(self):
  class B:
   def request(s,*a,**k):return {'tasks':[{'taskName':'original','id':'a'},{'taskName':'original','id':'b'}]}
  with self.assertRaises(Attention):recover_start(B(),{'task_name':'original'})
 def test_recover_resumes_owned_task_without_reapplying_preset(self):
  class Page:
   def goto(s,*a,**k):pass
   def bring_to_front(s):pass
  class C:
   def new_page(s):return Page()
  class B:
   calls=[];resumed=False
   def request(s,kind,**kw):
    s.calls.append((kind,kw))
    if kind=='resume-collection':s.resumed=True;return {'ok':True}
    return {'job':{'id':'old','taskName':'old','firstDiscoveredSince':'2026-11-02','phase':'complete' if s.resumed else 'collection-paused','collection':{'pause':{'pageNumber':9}},'pages':[],'items':[],'stopReason':'date-cutoff'}}
   def tab_id(s,p):return 9
   def call(s,*a):return 'report'
  b=B()
  with tempfile.TemporaryDirectory() as d:
   path=Path(d);save(path/'run.json',{'date':'2026-11-02','preset_keys':['game'],'run_id':'run','presets':{'game':{'task_id':'old','task_name':'old','phase':'collection-paused'}}})
   with patch('builtins.input',return_value=''),patch('ua_workflows.guangdada_headless.PresetUI',side_effect=AssertionError('must not reset preset')),patch('ua_workflows.guangdada_headless.archive_zip',return_value={'path':'mock.zip'}):
    result=run_pair(C(),b,'2026-11-02',path,only='game',recover=True)
   self.assertTrue(result['complete']);self.assertIn(('resume-collection',{'id':'old','tabId':9}),b.calls);self.assertFalse(any(k=='start' for k,v in b.calls))

class BrowserTests(unittest.TestCase):
 def setUp(self):
  import re
  import threading
  from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
  from playwright.sync_api import sync_playwright
  self.temp=tempfile.TemporaryDirectory();self.addCleanup(self.temp.cleanup);self.root=Path(self.temp.name)
  class Handler(BaseHTTPRequestHandler):
   def do_GET(s):s.send_response(200);s.send_header('Content-Type','image/png');s.send_header('Content-Length',str(len(PNG)));s.end_headers();s.wfile.write(PNG)
   def log_message(s,*args):pass
  server=ThreadingHTTPServer(('127.0.0.1',0),Handler);threading.Thread(target=server.serve_forever,daemon=True).start();self.addCleanup(server.server_close);self.addCleanup(server.shutdown)
  origin=f'http://127.0.0.1:{server.server_port}'
  self.p=sync_playwright().start();self.addCleanup(self.p.stop)
  ext=prepare_extension(ROOT/'apps/guangdada-media-extension',self.root)
  m=json.loads((ext/'manifest.json').read_text());m['host_permissions']=['https://www.guangdada.net/*',origin+'/*'];(ext/'manifest.json').write_text(json.dumps(m))
  # Isolated test-only pregrant, never copied to production install.
  self.context=self.p.chromium.launch_persistent_context(str(self.root/'profile'),channel='chromium',headless=True,accept_downloads=True,downloads_path=str(self.root/'downloads'),args=[f'--disable-extensions-except={ext}',f'--load-extension={ext}'])
  self.addCleanup(self.context.close);self.requests=[]
  def route(r):
   self.requests.append(r.request.url)
   if r.request.url.startswith('https://www.guangdada.net/'):r.fulfill(content_type='text/html',body=HTML.replace('https://cdn.example',origin))
   elif r.request.url.startswith('https://cdn.example/'):r.fulfill(content_type='image/png',body=PNG)
   else:r.abort()
  self.context.route(re.compile('^https?://'),route)
  worker=self.context.service_workers[0] if self.context.service_workers else self.context.wait_for_event('serviceworker')
  control=self.context.new_page();control.goto(f'chrome-extension://{worker.url.split("/")[2]}/headless-control.html');control.wait_for_function('!!window.gddHeadless');self.bridge=Bridge(control)
 def source(self):
  p=self.context.new_page();p.goto('https://www.guangdada.net/modules/creative/display-ads');return p
 def test_both_presets_date_reset_and_actual_two_zips(self):
  out=self.root/'result';state=run_pair(self.context,self.bridge,'2026-11-02',out,timeout=30)
  self.assertTrue(state['complete']);self.assertEqual(set(state['presets']),{'game','tool'})
  import zipfile
  for key in ['game','tool']:
   entry=state['presets'][key];self.assertEqual(entry['archive']['crc_verified'],True)
   proof=json.loads((out/key/'preparation.json').read_text());self.assertEqual(proof['date_start'],'2026-11-02');self.assertEqual(proof['date_end'],'2026-11-02')
   with zipfile.ZipFile(entry['archive']['path']) as z:
    files=[n for n in z.namelist() if not n.endswith('.md')];self.assertEqual(len(files),1);self.assertEqual(z.read(files[0]),PNG);self.assertEqual(z.namelist().count('下载报告.md'),1)
  before=len(self.requests);again=run_pair(self.context,self.bridge,'2026-11-02',out,timeout=30);self.assertTrue(again['complete']);self.assertEqual(len(self.requests),before)
  if os.environ.get('GDD_HEADLESS_EVIDENCE'):
   evidence=Path(os.environ['GDD_HEADLESS_EVIDENCE']);evidence.mkdir(parents=True,exist_ok=True)
   for key in ['game','tool']:
    shutil.copytree(out/key,evidence/key,dirs_exist_ok=True)
   archives={k:{**state['presets'][k]['archive'],'path':str((evidence/k/f'{k}_2026-11-02.zip').resolve())} for k in ['game','tool']}
   (evidence/'browser-result.json').write_text(json.dumps({'headless':True,'actual_plugin_version':'1.15.2','real_site':False,'isolated_profile':True,'test_only_host_grant':True,'two_presets_reset_date_before_reapply':True,'actual_archives':archives,'repeat_does_not_request_again':True,'browser_version':self.context.browser.version},ensure_ascii=False,indent=2))
 def test_missing_preset_stops_before_start(self):
  p=self.source();p.locator('#gp').evaluate('(e)=>e.remove()');out=self.root/'missing';out.mkdir()
  with self.assertRaises(PreparationError):PresetUI(p,self.bridge,self.bridge.tab_id(p),timeout=.2).prepare(PRESETS[0],'2026-11-02',out)
  self.assertEqual(self.bridge.request('status')['tasks'],[])
 def test_wrong_date_cannot_start(self):
  p=self.source();p.locator('#from').evaluate('(e)=>e.oninput=()=>{e.value="2020-01-01"}');out=self.root/'date';out.mkdir()
  with self.assertRaises(PreparationError):PresetUI(p,self.bridge,self.bridge.tab_id(p),timeout=.2).prepare(PRESETS[0],'2026-11-02',out)
  self.assertEqual(self.bridge.request('status')['tasks'],[])
 def test_captcha_halts_without_click(self):
  p=self.source();p.evaluate('()=>document.body.insertAdjacentHTML("beforeend",\'<div role="dialog">安全验证 验证码</div>\')');out=self.root/'captcha';out.mkdir()
  with self.assertRaises(PreparationError):PresetUI(p,self.bridge,self.bridge.tab_id(p),timeout=.2).prepare(PRESETS[0],'2026-11-02',out)
  self.assertEqual(p.evaluate('events.length'),0);self.assertEqual(self.bridge.request('status')['tasks'],[])
 def test_category_waits_for_delayed_spa_control_without_reclicking(self):
  p=self.source();p.locator('#game').evaluate('(e)=>{e.hidden=true;setTimeout(()=>e.hidden=false,500)}')
  node=PresetUI(p,self.bridge,self.bridge.tab_id(p),timeout=2).category('游戏')
  self.assertTrue(node.is_visible());self.assertEqual(p.evaluate('events.length'),0)
 def test_category_accepts_observed_site_selected_underline_classes(self):
  p=self.source();p.locator('#game').evaluate('(e)=>{e.removeAttribute("aria-selected");e.className="pb-[6px] border-b-2 text-primary border-primary cursor-pointer"}')
  node=PresetUI(p,self.bridge,self.bridge.tab_id(p),timeout=1).category('游戏')
  self.assertTrue(node.is_visible());self.assertEqual(p.evaluate('events.length'),0)
 def test_clipped_measurement_duplicate_is_not_clicked(self):
  p=self.source();p.locator('#gp').evaluate('(e)=>{e.hidden=false;let c=e.cloneNode(true);c.id="measure";c.style="position:absolute;left:5000px";document.body.append(c)}')
  item=unique_visible(p.get_by_text('afizzy竞品游戏',exact=True),'preset')
  self.assertEqual(item.get_attribute('id'),'gp')
 def test_two_real_visible_duplicates_remain_ambiguous(self):
  p=self.source();p.locator('#gp').evaluate('(e)=>{e.hidden=false;let c=e.cloneNode(true);c.id="other";document.body.append(c)}')
  with self.assertRaises(PreparationError):unique_visible(p.get_by_text('afizzy竞品游戏',exact=True),'preset')
 def test_open_shortcut_menu_disambiguates_inline_preset_with_same_name(self):
  p=self.source();p.locator('#gg').evaluate('''e=>e.onclick=()=>{
   document.getElementById('gp').hidden=false;let menu=document.createElement('div');menu.role='menu';menu.className='ant-dropdown-menu';let item=document.createElement('span');item.textContent='afizzy竞品游戏';menu.append(item);document.body.append(menu);
   item.onclick=()=>{document.getElementById('applied').textContent='menu-chosen';window.menuChosen=true;menu.remove();};
  }''');out=self.root/'menu';out.mkdir()
  proof=PresetUI(p,self.bridge,self.bridge.tab_id(p),timeout=4).prepare(PRESETS[0],'2026-11-02',out)
  self.assertTrue(p.evaluate('menuChosen'));self.assertEqual(proof['date_start'],'2026-11-02')
 def test_card_identity_change_resets_settle_window(self):
  p=self.source();p.locator('#sort').evaluate('''e=>{let old=e.onclick;e.onclick=()=>{old();setTimeout(()=>{document.getElementById('cards').firstChild.__reactFiber$t.memoizedProps.value.ad_key='settled-ad';window.identityChanged=performance.now();},800);};}''');out=self.root/'settle';out.mkdir()
  proof=PresetUI(p,self.bridge,self.bridge.tab_id(p),timeout=5).prepare(PRESETS[0],'2026-11-02',out)
  self.assertEqual(proof['cardKeys'],['settled-ad']);self.assertGreaterEqual(p.evaluate('performance.now()-identityChanged'),1900)
 def test_readonly_date_calendar_uses_normal_clicks_and_reads_both_dates(self):
  p=self.source();p.evaluate('''()=>{
   let month=11,active;const popup=document.createElement('div');popup.className='ant-picker-dropdown';popup.style.display='none';document.body.append(popup);
   function render(){popup.innerHTML='<div class="ant-picker-panel"><div class="ant-picker-header-view">2026年'+month+'月</div><button class="ant-picker-header-prev-btn">前月</button><button class="ant-picker-header-next-btn">后月</button><table><tr><td class="ant-picker-cell-in-view" title="2026-'+String(month).padStart(2,'0')+'-15">15</td></tr></table></div>';popup.querySelector('.ant-picker-header-prev-btn').onclick=()=>{month--;render();};popup.querySelector('.ant-picker-header-next-btn').onclick=()=>{month++;render();};popup.querySelector('td').onclick=()=>{active.value='2026-'+String(month).padStart(2,'0')+'-15';cards();popup.style.display='none';};}
   for(const id of ['from','to']){let e=document.getElementById(id);e.readOnly=true;e.onclick=()=>{active=e;popup.style.display='block';render();};}
  }''');out=self.root/'calendar';out.mkdir()
  proof=PresetUI(p,self.bridge,self.bridge.tab_id(p),timeout=4).prepare(PRESETS[0],'2026-10-15',out)
  self.assertEqual(proof['date_start'],'2026-10-15');self.assertEqual(p.locator('#to').input_value(),'2026-10-15')

if __name__=='__main__':unittest.main()
