const dropzone = document.getElementById('dropzone');
const fileInput = document.getElementById('fileInput');
const folderInput = document.getElementById('folderInput');
const progressBox = document.getElementById('progressBox');
const progressLabel = document.getElementById('progressLabel');
const progressSpeed = document.getElementById('progressSpeed');
const progressBytes = document.getElementById('progressBytes');
const progressFill = document.getElementById('progressFill');
const cancelUploadBtn = document.getElementById('cancelUploadBtn');

const sendModal = document.getElementById('sendModal');
const sendModalTitle = document.getElementById('sendModalTitle');
const sendModalRoute = document.getElementById('sendModalRoute');
const sendPathInput = document.getElementById('sendPathInput');
const sendPinInput = document.getElementById('sendPinInput');
const sendModalErr = document.getElementById('sendModalErr');

let isLoopbackClient = false;
let activeUploadXhrs = new Set();
let uploadCancelled = false;
let activeSendPeer = null;
let cachedSnippets = [];

document.getElementById('pickFilesBtn').onclick = () => fileInput.click();
document.getElementById('pickFolderBtn').onclick = () => folderInput.click();
document.getElementById('refreshPeersBtn').onclick = loadPeers;
document.getElementById('refreshFilesBtn').onclick = loadFiles;
document.getElementById('openFolderBtn').onclick = () => fetch('/api/open-folder', { method: 'POST' });
document.getElementById('sendSnippetBtn').onclick = sendSnippet;
document.getElementById('copyPinBtn').onclick = () => copyText(document.getElementById('pinValue').textContent, document.getElementById('copyPinBtn'));

cancelUploadBtn.onclick = () => {
  uploadCancelled = true;
  for (const xhr of activeUploadXhrs) xhr.abort();
  activeUploadXhrs.clear();
  cancelUploadBtn.classList.add('hidden');
  progressFill.style.background = '#ef4444';
  progressLabel.textContent = 'Upload cancelled.';
};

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
  uploadCancelled = false;
  activeUploadXhrs.clear();
  progressBox.classList.remove('hidden');
  cancelUploadBtn.classList.remove('hidden');
  progressFill.style.background = '';

  const totalBytes = items.reduce((a, b) => a + b.file.size, 0) || 1;
  const perFileLoaded = new Array(items.length).fill(0);
  const started = performance.now();
  let completedCount = 0;
  let nextIdx = 0;

  const updateBar = label => {
    const current = perFileLoaded.reduce((a, b) => a + b, 0);
    const pct = Math.min(100, (current / totalBytes) * 100);
    const sec = Math.max(0.01, (performance.now() - started) / 1000);
    const mbps = (current / (1024 * 1024)) / sec;
    const gbps = (current * 8 / 1e9) / sec;
    const etaSec = mbps > 0.01 ? Math.max(0, Math.round((totalBytes - current) / (current / sec))) : 0;
    progressFill.style.width = `${pct.toFixed(1)}%`;
    progressSpeed.textContent = `${mbps.toFixed(1)} MB/s (${gbps.toFixed(2)} Gbps) • ETA ${etaSec}s`;
    progressBytes.textContent = `${formatBytes(current)} / ${formatBytes(totalBytes)} (${completedCount}/${items.length})`;
    if (label) progressLabel.textContent = label;
  };

  try {
    const workers = Math.min(4, items.length);
    await Promise.all(Array.from({ length: workers }, async () => {
      while (!uploadCancelled) {
        const idx = nextIdx++;
        if (idx >= items.length) break;
        const { file, relPath } = items[idx];
        updateBar(`Uploading ${relPath}...`);
        await uploadSingleRaw(file, relPath, loaded => {
          perFileLoaded[idx] = Math.min(file.size, loaded);
          updateBar();
        });
        perFileLoaded[idx] = file.size;
        completedCount++;
        updateBar();
      }
    }));

    cancelUploadBtn.classList.add('hidden');
    if (!uploadCancelled) {
      progressLabel.textContent = `Uploaded ${items.length} item(s)`;
      progressFill.style.width = '100%';
      loadFiles();
    }
  } catch (err) {
    cancelUploadBtn.classList.add('hidden');
    if (!uploadCancelled) {
      progressFill.style.background = '#ef4444';
      progressLabel.textContent = `Upload error: ${err.message || err}`;
    }
  }
}

function uploadSingleRaw(file, relPath, onProgress) {
  return new Promise((resolve, reject) => {
    const xhr = new XMLHttpRequest();
    activeUploadXhrs.add(xhr);
    xhr.open('PUT', '/api/upload-raw');
    xhr.setRequestHeader('X-Rel-Path', encodeURIComponent(relPath));
    xhr.upload.onprogress = e => { if (e.lengthComputable) onProgress(e.loaded); };
    xhr.onload = () => {
      activeUploadXhrs.delete(xhr);
      (xhr.status >= 200 && xhr.status < 300) ? resolve() : reject(new Error(xhr.responseText || `HTTP ${xhr.status}`));
    };
    xhr.onerror = () => { activeUploadXhrs.delete(xhr); reject(new Error('Network upload error')); };
    xhr.onabort = () => { activeUploadXhrs.delete(xhr); reject(new Error('Cancelled')); };
    xhr.send(file);
  });
}

async function loadInfo() {
  const [info, qr] = await Promise.all([
    fetch('/api/info').then(r => r.json()),
    fetch('/api/qr').then(r => r.text())
  ]);
  isLoopbackClient = Boolean(info.is_loopback_client);
  if (info.pin) {
    document.getElementById('pinValue').textContent = info.pin;
    document.getElementById('pinBadge').classList.remove('hidden');
  }
  if (isLoopbackClient) {
    document.getElementById('openFolderBtn').classList.remove('hidden');
  }
  document.getElementById('qrContainer').innerHTML = qr;
  const nics = info.nics || [];
  document.getElementById('nicList').innerHTML = nics.length
    ? nics.map(n => `<div><span class="badge ${n.is_link_local ? 'badge-direct' : 'badge-lan'}">${n.is_link_local ? 'Direct Ethernet' : 'LAN'}</span> <code>http://${escapeHtml(n.ip)}:${info.web_port}</code></div>`).join('')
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
    const badge = p.has_direct_ethernet
      ? '<span class="badge badge-direct">Direct Ethernet</span>'
      : '<span class="badge badge-lan">LAN</span>';
    const selfBadge = p.is_self_host ? ' <span class="badge badge-self">This PC</span>' : '';
    const ip = (p.link_local_ips && p.link_local_ips[0]) || (p.ips && p.ips[0]) || '';
    const sendBtn = (isLoopbackClient && p.quic_port > 0 && !p.is_self_host)
      ? `<button class="btn btn-small send-peer-btn" type="button" data-peer-id="${escapeHtml(p.peer_id)}" data-hostname="${escapeHtml(p.hostname)}" data-route="${escapeHtml(ip)}:${p.quic_port}" data-direct="${p.has_direct_ethernet}">Send (QUIC)</button>`
      : '';
    const openBtn = (p.web_port > 0 && ip)
      ? `<a class="btn btn-small" href="http://${escapeHtml(ip)}:${p.web_port}" target="_blank">Open UI</a>`
      : '';
    return `<div class="list-item"><div><strong>${escapeHtml(p.hostname)}</strong> ${badge}${selfBadge}<div class="subtitle"><code>${escapeHtml(ip)}:${p.quic_port}</code></div></div><div class="btn-row" style="margin-top:0">${sendBtn}${openBtn}</div></div>`;
  }).join('');
}

document.getElementById('peersList').addEventListener('click', e => {
  const btn = e.target.closest('.send-peer-btn');
  if (!btn) return;
  openSendModal({
    peerId: btn.dataset.peerId,
    hostname: btn.dataset.hostname,
    route: btn.dataset.route,
    isDirect: btn.dataset.direct === 'true',
  });
});

function openSendModal(peer) {
  activeSendPeer = peer;
  sendModalTitle.textContent = `Send via QUIC to ${peer.hostname}`;
  sendModalRoute.textContent = `Preferred route: ${peer.route} (${peer.isDirect ? 'Direct Ethernet 169.254' : 'LAN'})`;
  sendModalErr.classList.add('hidden');
  sendModal.classList.remove('hidden');
  sendPathInput.focus();
}

document.getElementById('closeSendModalBtn').onclick = () => sendModal.classList.add('hidden');
document.getElementById('browseFileBtn').onclick = () => pickHostPath('file');
document.getElementById('browseFolderBtn').onclick = () => pickHostPath('folder');

async function pickHostPath(kind) {
  sendModalErr.classList.add('hidden');
  const res = await fetch('/api/pick-path', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ kind })
  });
  if (res.ok) {
    const data = await res.json();
    if (data.path) sendPathInput.value = data.path;
  }
}

document.getElementById('confirmSendBtn').onclick = async () => {
  if (!activeSendPeer) return;
  const pathStr = sendPathInput.value.trim();
  const pin = sendPinInput.value.trim();
  if (!pathStr || !pin) {
    sendModalErr.textContent = 'Please enter both a local path and the receiver pairing PIN.';
    sendModalErr.classList.remove('hidden');
    return;
  }
  sendModalErr.classList.add('hidden');
  progressBox.classList.remove('hidden');
  progressFill.style.background = '';
  progressLabel.textContent = `Sending to ${activeSendPeer.hostname} via QUIC...`;
  progressBytes.textContent = '';

  const res = await fetch('/api/send-peer', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ peer_id: activeSendPeer.peerId, path: pathStr, pin })
  });
  if (!res.ok) {
    const msg = await res.text();
    sendModalErr.textContent = msg;
    sendModalErr.classList.remove('hidden');
    progressFill.style.background = '#ef4444';
    progressLabel.textContent = `Error: ${msg}`;
    return;
  }
  sendModal.classList.add('hidden');
};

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
      const gbps = (p.speed_mbps * 8) / 1000;
      progressFill.style.width = `${pct.toFixed(1)}%`;
      progressSpeed.textContent = `${p.speed_mbps.toFixed(1)} MB/s (${gbps.toFixed(2)} Gbps)`;
      progressBytes.textContent = `${formatBytes(p.bytes_done)} / ${formatBytes(p.total_bytes)}`;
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
  const zipBtn = document.getElementById('downloadZipBtn');
  if (!files.length) {
    zipBtn.classList.add('hidden');
    box.innerHTML = '<div class="subtitle">No files in output directory yet.</div>';
    return;
  }
  zipBtn.classList.remove('hidden');
  box.innerHTML = files.map(f => {
    const encodedPath = f.name.split('/').map(encodeURIComponent).join('/');
    const delBtn = isLoopbackClient
      ? `<button class="btn btn-small btn-danger delete-file-btn" type="button" data-path="${encodedPath}">Delete</button>`
      : '';
    return `<div class="list-item"><span>${escapeHtml(f.name)} <span class="subtitle">(${formatBytes(f.size)})</span></span><div class="btn-row" style="margin-top:0"><a class="btn btn-small" href="/api/files/${encodedPath}" download>Download</a>${delBtn}</div></div>`;
  }).join('');
}

document.getElementById('filesList').addEventListener('click', async e => {
  const btn = e.target.closest('.delete-file-btn');
  if (!btn) return;
  const res = await fetch(`/api/files/${btn.dataset.path}`, { method: 'DELETE' });
  if (res.ok) loadFiles();
});

async function sendSnippet() {
  const input = document.getElementById('snippetInput');
  const text = input.value.trim();
  if (!text) return;
  await fetch('/api/snippets', { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ text }) });
  input.value = '';
  loadSnippets();
}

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
  if (typeof text === 'string') copyText(text, btn);
});

function copyText(text, btn) {
  const done = () => {
    if (!btn) return;
    const prev = btn.textContent;
    btn.textContent = 'Copied!';
    setTimeout(() => { btn.textContent = prev; }, 1200);
  };
  if (navigator.clipboard && window.isSecureContext) {
    navigator.clipboard.writeText(text).then(done).catch(() => fallbackCopy(text, done));
  } else {
    fallbackCopy(text, done);
  }
}

function fallbackCopy(text, onDone) {
  const ta = document.createElement('textarea');
  ta.value = text;
  ta.style.position = 'fixed';
  ta.style.opacity = '0';
  document.body.appendChild(ta);
  ta.select();
  try { document.execCommand('copy'); } catch {}
  document.body.removeChild(ta);
  onDone();
}

function formatBytes(b) {
  if (b < 1024) return `${b} B`;
  if (b < 1048576) return `${(b / 1024).toFixed(1)} KB`;
  if (b < 1073741824) return `${(b / 1048576).toFixed(1)} MB`;
  return `${(b / 1073741824).toFixed(2)} GB`;
}

function escapeHtml(s) {
  return String(s).replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
}

loadInfo().then(() => { loadPeers(); loadFiles(); });
loadSnippets();
setInterval(loadPeers, 4000);
setInterval(loadSnippets, 4000);
