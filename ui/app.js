const dropzone = document.getElementById('dropzone');
const fileInput = document.getElementById('fileInput');
const folderInput = document.getElementById('folderInput');
const progressBox = document.getElementById('progressBox');
const progressLabel = document.getElementById('progressLabel');
const progressSpeed = document.getElementById('progressSpeed');
const progressFill = document.getElementById('progressFill');

document.getElementById('pickFilesBtn').onclick = () => fileInput.click();
document.getElementById('pickFolderBtn').onclick = () => folderInput.click();
document.getElementById('refreshPeersBtn').onclick = loadPeers;
document.getElementById('refreshFilesBtn').onclick = loadFiles;
document.getElementById('openFolderBtn').onclick = () => fetch('/api/open-folder', { method: 'POST' });
document.getElementById('sendSnippetBtn').onclick = sendSnippet;

fileInput.onchange = () => uploadFileList([...fileInput.files].map(f => ({ file: f, relPath: f.name })));
folderInput.onchange = () => uploadFileList([...folderInput.files].map(f => ({ file: f, relPath: f.webkitRelativePath || f.name })));

dropzone.addEventListener('dragover', e => { e.preventDefault(); dropzone.classList.add('dragover'); });
dropzone.addEventListener('dragleave', () => dropzone.classList.remove('dragover'));
dropzone.addEventListener('drop', async e => {
  e.preventDefault();
  dropzone.classList.remove('dragover');
  const items = [...(e.dataTransfer.items || [])];
  const entries = [];
  for (const item of items) {
    const entry = item.webkitGetAsEntry ? item.webkitGetAsEntry() : null;
    if (entry) await collectEntry(entry, '', entries);
    else if (item.kind === 'file') {
      const f = item.getAsFile();
      if (f) entries.push({ file: f, relPath: f.name });
    }
  }
  if (entries.length) uploadFileList(entries);
});

async function collectEntry(entry, prefix, out) {
  if (entry.isFile) {
    await new Promise(res => entry.file(f => { out.push({ file: f, relPath: prefix + f.name }); res(); }));
  } else if (entry.isDirectory) {
    const reader = entry.createReader();
    const readBatch = () => new Promise(res => reader.readEntries(res));
    let batch = await readBatch();
    while (batch.length) {
      for (const child of batch) await collectEntry(child, `${prefix}${entry.name}/`, out);
      batch = await readBatch();
    }
  }
}

async function uploadFileList(items) {
  if (!items.length) return;
  progressBox.classList.remove('hidden');
  progressFill.style.background = '';
  const totalBytes = items.reduce((a, b) => a + b.file.size, 0) || 1;
  let doneBytes = 0;
  const started = performance.now();

  try {
    for (const { file, relPath } of items) {
      progressLabel.textContent = `Uploading ${relPath}...`;
      await uploadSingleRaw(file, relPath, loaded => {
        const current = doneBytes + loaded;
        const pct = Math.min(100, (current / totalBytes) * 100);
        const sec = Math.max(0.01, (performance.now() - started) / 1000);
        const mbps = (current / (1024 * 1024)) / sec;
        progressFill.style.width = `${pct.toFixed(1)}%`;
        progressSpeed.textContent = `${mbps.toFixed(1)} MB/s`;
      });
      doneBytes += file.size;
    }
    progressLabel.textContent = `Uploaded ${items.length} item(s)`;
    progressFill.style.width = '100%';
    loadFiles();
  } catch (err) {
    progressFill.style.background = '#ef4444';
    progressLabel.textContent = `Upload error: ${err.message || err}`;
  }
}

function uploadSingleRaw(file, relPath, onProgress) {
  return new Promise((resolve, reject) => {
    const xhr = new XMLHttpRequest();
    xhr.open('PUT', '/api/upload-raw');
    xhr.setRequestHeader('X-Rel-Path', encodeURIComponent(relPath));
    xhr.upload.onprogress = e => { if (e.lengthComputable) onProgress(e.loaded); };
    xhr.onload = () => (xhr.status >= 200 && xhr.status < 300) ? resolve() : reject(new Error(xhr.responseText));
    xhr.onerror = () => reject(new Error('Network upload error'));
    xhr.send(file);
  });
}

async function loadInfo() {
  const [info, qr] = await Promise.all([
    fetch('/api/info').then(r => r.json()),
    fetch('/api/qr').then(r => r.text())
  ]);
  document.getElementById('qrContainer').innerHTML = qr;
  const nics = info.nics || [];
  document.getElementById('nicList').innerHTML = nics.length
    ? nics.map(n => `<div><span class="badge ${n.is_link_local ? 'badge-direct' : 'badge-lan'}">${n.is_link_local ? 'Direct Ethernet' : 'LAN'}</span> <code>http://${n.ip}:${info.web_port}</code></div>`).join('')
    : `<div><code>http://127.0.0.1:${info.web_port}</code></div>`;
}

async function loadPeers() {
  const peers = await fetch('/api/peers').then(r => r.json());
  const box = document.getElementById('peersList');
  if (!peers.length) {
    box.innerHTML = '<div class="subtitle">No other LANBeam peers detected yet.</div>';
    return;
  }
  box.innerHTML = peers.map(p => {
    const badge = p.has_direct_ethernet ? '<span class="badge badge-direct">Direct Ethernet</span>' : '<span class="badge badge-lan">LAN</span>';
    const ip = (p.link_local_ips && p.link_local_ips[0]) || (p.ips && p.ips[0]) || '';
    const sendBtn = p.quic_port > 0
      ? `<button class="btn btn-small send-peer-btn" type="button" data-peer-id="${escapeHtml(p.peer_id)}" data-hostname="${escapeHtml(p.hostname)}">Send (QUIC)</button>`
      : '';
    const openBtn = (p.web_port > 0 && ip)
      ? `<a class="btn btn-small" href="http://${escapeHtml(ip)}:${p.web_port}" target="_blank">Open UI</a>`
      : '';
    return `<div class="list-item"><div><strong>${escapeHtml(p.hostname)}</strong> ${badge}<div class="subtitle"><code>${escapeHtml(ip)}:${p.quic_port}</code></div></div><div class="btn-row" style="margin-top:0">${sendBtn}${openBtn}</div></div>`;
  }).join('');
}

document.getElementById('peersList').addEventListener('click', e => {
  const btn = e.target.closest('.send-peer-btn');
  if (!btn) return;
  sendToPeer(btn.dataset.peerId, btn.dataset.hostname);
});

async function sendToPeer(peerId, hostname) {
  const pathStr = prompt(`Enter local file or folder path on this PC to send to ${hostname}:`);
  if (!pathStr) return;
  const pin = prompt(`Enter pairing PIN shown on ${hostname}:`);
  if (!pin) return;
  progressBox.classList.remove('hidden');
  progressFill.style.background = '';
  progressLabel.textContent = `Sending to ${hostname} via QUIC...`;
  const res = await fetch('/api/send-peer', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ peer_id: peerId, path: pathStr, pin })
  });
  if (!res.ok) {
    progressFill.style.background = '#ef4444';
    progressLabel.textContent = `Error: ${await res.text()}`;
  }
}

function connectWs() {
  const proto = location.protocol === 'https:' ? 'wss:' : 'ws:';
  const ws = new WebSocket(`${proto}//${location.host}/ws`);
  ws.onmessage = ev => {
    try {
      const p = JSON.parse(ev.data);
      progressBox.classList.remove('hidden');
      if (p.error) {
        progressFill.style.background = '#ef4444';
        progressLabel.textContent = `Error: ${p.error}`;
        return;
      }
      progressFill.style.background = '';
      const pct = p.total_bytes ? Math.min(100, (p.bytes_done / p.total_bytes) * 100) : 0;
      progressFill.style.width = `${pct.toFixed(1)}%`;
      progressSpeed.textContent = `${p.speed_mbps.toFixed(1)} MB/s`;
      progressLabel.textContent = p.finished ? 'Transfer Complete!' : `${p.direction}: ${p.current_file}`;
      if (p.finished) loadFiles();
    } catch {}
  };
  ws.onclose = () => setTimeout(connectWs, 3000);
}
connectWs();

async function loadFiles() {
  const files = await fetch('/api/files').then(r => r.json());
  const box = document.getElementById('filesList');
  if (!files.length) {
    box.innerHTML = '<div class="subtitle">No files in output directory yet.</div>';
    return;
  }
  box.innerHTML = files.map(f => {
    const encodedPath = f.name.split('/').map(encodeURIComponent).join('/');
    return `<div class="list-item"><span>${escapeHtml(f.name)} <span class="subtitle">(${formatBytes(f.size)})</span></span><a class="btn btn-small" href="/api/files/${encodedPath}" download>Download</a></div>`;
  }).join('');
}

async function sendSnippet() {
  const input = document.getElementById('snippetInput');
  const text = input.value.trim();
  if (!text) return;
  await fetch('/api/snippets', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ text }) });
  input.value = '';
  loadSnippets();
}

let cachedSnippets = [];

async function loadSnippets() {
  cachedSnippets = await fetch('/api/snippets').then(r => r.json());
  document.getElementById('snippetsList').innerHTML = cachedSnippets
    .map((s, idx) => `<div class="list-item"><span>${escapeHtml(s)}</span><button class="btn btn-small copy-snippet-btn" type="button" data-idx="${idx}">Copy</button></div>`)
    .join('');
}

document.getElementById('snippetsList').addEventListener('click', e => {
  const btn = e.target.closest('.copy-snippet-btn');
  if (!btn) return;
  const text = cachedSnippets[Number(btn.dataset.idx)];
  if (typeof text === 'string') navigator.clipboard?.writeText(text);
});

function formatBytes(b) {
  if (b < 1024) return `${b} B`;
  if (b < 1048576) return `${(b / 1024).toFixed(1)} KB`;
  if (b < 1073741824) return `${(b / 1048576).toFixed(1)} MB`;
  return `${(b / 1073741824).toFixed(2)} GB`;
}

function escapeHtml(s) {
  return s.replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
}

loadInfo();
loadPeers();
loadFiles();
loadSnippets();
setInterval(loadPeers, 4000);
setInterval(loadSnippets, 4000);
