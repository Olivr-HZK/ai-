const id = new URL(location.href).searchParams.get('id');
const result = await chrome.runtime.sendMessage({target: 'background', type: 'report', id});
document.getElementById('report').textContent = result?.ok ? result.text : result?.error || '报告读取失败';
document.getElementById('save').disabled = !result?.ok;
document.getElementById('save').onclick = async () => {
  const url = URL.createObjectURL(new Blob([result.text], {type: 'text/markdown;charset=utf-8'}));
  try { await chrome.downloads.download({url, filename: `Pinterest_${id}_报告.md`, saveAs: true}); }
  finally { setTimeout(() => URL.revokeObjectURL(url), 60000); }
};
