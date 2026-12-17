import {collectMedia} from './collector.js';
import {collectionContext} from './collection-resume.js';
import {pageAccess} from './addresses.js';
import {buildReport,reportMarkdown} from './report.js';
const origins=['https://guangdada.net/*','https://www.guangdada.net/*'];
let requested=[...origins];
const observe=result=>{requested=[...new Set([...origins,...(result?.job?.mediaOrigins || [])])];return result;};
chrome.runtime.sendMessage({type:'status'}).then(observe).catch(()=>{});
async function read(tabId,func){
  const [r]=await chrome.scripting.executeScript({target:{tabId},world:'MAIN',func});
  if(!r?.result || r.result.error)throw new Error(r?.result?.error || '网页没有返回可确认结果');
  return r.result;
}
window.gddHeadless={
  request:async message=>observe(await chrome.runtime.sendMessage(message)),
  permissions:()=>chrome.permissions.contains({origins}),
  scan:tabId=>read(tabId,collectMedia),
  context:tabId=>read(tabId,collectionContext),
  access:tabId=>read(tabId,pageAccess),
  tabs:()=>chrome.tabs.query({}),
  download:async id=>(await chrome.downloads.search({id}))[0] || null,
  report:async id=>{const r=await chrome.runtime.sendMessage({type:'status',id});if(!r.ok || r.job?.id!==id)throw new Error('任务身份不符');return reportMarkdown(buildReport(r.job));}
};
document.getElementById('grant').onclick=async()=>{
  try{
    // Invoke immediately inside the click's user gesture. Awaiting a worker
    // message first can discard it and reject otherwise valid media grants.
    document.getElementById('result').textContent=await chrome.permissions.request({origins:requested})?'授权已保存，可以回终端继续。':'未授权，不能无人值守运行。';
  }
  catch(e){document.getElementById('result').textContent=e.message;}
};
