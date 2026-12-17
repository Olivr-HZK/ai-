from importlib.metadata import version
from pathlib import Path
import argparse
import hashlib
import json

from PIL import Image
from sentence_transformers import SentenceTransformer
import torch
from ua_workflows.social_chat_media_orientation import inspect_media

p=argparse.ArgumentParser()
p.add_argument('batch_id', nargs='?')
p.add_argument('--check', action='store_true')
p.add_argument('--fingerprint')
p.add_argument('--embedding-cache',type=Path)
p.add_argument('--prefill', action='store_true')
args=p.parse_args()
if not args.batch_id and not args.check:
    p.error('需要周批次或 --check')
root=Path(__file__).resolve().parents[1]
prod=Path('/Users/ggbond/oliver/afizzy-state/data/social_chat_plugin_reprocess_v2')
prov=json.loads((prod/'model-provenance.json').read_text())
snapshot=Path('/Users/ggbond/.cache/huggingface/hub/models--sentence-transformers--clip-ViT-B-32/snapshots')/prov['revision']
def sha(p):
    with p.open('rb') as f:return hashlib.file_digest(f,'sha256').hexdigest()
for name,expected in prov['files_sha256'].items():
    assert sha(snapshot/name)==expected,name
for name,want in prov['libraries'].items():
    assert version(name)==want,name
assert torch.backends.mps.is_available() and prov['device']=='mps'
fingerprint=hashlib.sha256(json.dumps(prov,sort_keys=True).encode()).hexdigest()
approved=args.fingerprint or '1ef26eea16588418a9457f7093a3410fe8f35c200173c82440067b36e9a58157'
assert fingerprint==approved
if args.check:
    import math
    model=SentenceTransformer(str(snapshot),device='mps',local_files_only=True)
    vector=model.encode([Image.new('RGB',(64,64),'navy')],show_progress_bar=False)[0]
    assert len(vector)==512 and any(vector) and all(math.isfinite(v) for v in vector)
    print(json.dumps({'model_fingerprint':fingerprint,'dimensions':len(vector),'device':prov['device'],
                      'libraries':prov['libraries']}))
    raise SystemExit(0)
cache=args.embedding_cache or root/'acceptance'/'embedding-cache'
cache.mkdir(parents=True,exist_ok=True)
batch=root/'data/afizzy_weekly/batches'/args.batch_id

def index_inputs():
    items=json.loads((batch/'weekly-media-index.json').read_text())
    for item in items:
        if item['kind']=='图片':
            yield from (source for source in item['sources']
                        if inspect_media(source['path'],source['sha256'])['status']=='eligible')
        elif item.get('proxy'):
            yield item['proxy']

def prefill_inputs():
    for receipt in batch.glob('days/*/cover-proxies/*/receipt.json'):
        proof=json.loads(receipt.read_text())
        yield {'sha256':proof['sha256'],'path':receipt.with_name('proxy.png')}

model=None

def encode(inputs):
    global model
    pending={ref['sha256']:Path(ref['path']) for ref in inputs
             if not (cache/(ref['sha256']+'.json')).exists()}
    need=list(pending.items())
    for h,path in need:
        assert sha(path)==h
    if not need:
        return
    print(json.dumps({'to_encode':len(need)}),flush=True)
    if model is None:
        model=SentenceTransformer(str(snapshot),device='mps',local_files_only=True)
    for start in range(0,len(need),16):
        batch=need[start:start+16]
        converted=[]
        for _,src in batch:
            with Image.open(src) as img:converted.append(img.convert('RGB'))
        for (img_sha,_), vector in zip(batch,model.encode(converted,batch_size=16,show_progress_bar=False,convert_to_numpy=True)):
            final=cache/(img_sha+'.json')
            temp=final.with_suffix('.tmp')
            temp.write_text(json.dumps({'image_sha256':img_sha,'model_fingerprint':fingerprint,'vector':[float(v) for v in vector]}))
            temp.replace(final)

if args.prefill:
    import time
    state_path=root/'data/afizzy_weekly/collector-state/runs'/f'{args.batch_id[:10]}_weekly_tool_preset_dates/weekly_tool.json'
    while True:
        phase=json.loads(state_path.read_text())['phase']
        encode(prefill_inputs())
        if phase not in ('downloading','packing'):
            break
        time.sleep(15)
else:
    encode(index_inputs())
