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
const sendPathField = document.getElementById('sendPathField');
const sendPathInput = document.getElementById('sendPathInput');
const sendPinInput = document.getElementById('sendPinInput');
const sendModalErr = document.getElementById('sendModalErr');
const confirmSendBtn = document.getElementById('confirmSendBtn');
const spaceBadge = document.getElementById('spaceBadge');
const outDirRow = document.getElementById('outDirRow');
const outDirValue = document.getElementById('outDirValue');
const saveAllFolderBtn = document.getElementById('saveAllFolderBtn');
const fileFilterInput = document.getElementById('fileFilterInput');
const filesSummary = document.getElementById('filesSummary');

let isLoopbackClient = false;
let activeUploadXhrs = new Set();
let uploadCancelled = false;
let activeSendPeer = null;
let sendModalMode = 'send';
let cachedSnippets = [];
let cachedFiles = [];
const peerPinCache = new Map();

document.getElementById('pickFilesBtn').onclick = () => fileInput.click();
document.getElementById('pickFolderBtn').onclick = () => folderInput.click();
document.getElementById('refreshPeersBtn').onclick = loadPeers;
document.getElementById('refreshFilesBtn').onclick = loadFiles;
document.getElementById('openFolderBtn').onclick = () => fetch('/api/open-folder', { method: 'POST' });
document.getElementById('changeFolderBtn').onclick = changeOutputFolder;
saveAllFolderBtn.onclick = saveAllToPickedFolder;
fileFilterInput.oninput = renderFilesList;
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

  const totalBytes = items.reduce((a, b) => a + b.file.size, 0);
  const maxSingleFile = items.reduce((m, b) => Math.max(m, b.file.size), 0);
  progressLabel.textContent = `Checking destination space (${formatBytes(totalBytes)})...`;
  progressSpeed.textContent = '';
  progressBytes.textContent = '';
  progressFill.style.width = '0%';

  try {
    const preflight = await fetch('/api/preflight-upload', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ total_bytes: totalBytes, max_single_file: maxSingleFile })
    });
    if (!preflight.ok) {
      const errMsg = await preflight.text();
      cancelUploadBtn.classList.add('hidden');
      progressFill.style.background = '#ef4444';
      progressFill.style.width = '100%';
      progressLabel.textContent = `Upload blocked: ${errMsg || `HTTP ${preflight.status}`}`;
      return;
    }

    const totalDenom = totalBytes || 1;
    const smallItems = [];
    const largeItems = [];
    const enc = new TextEncoder();
    for (const it of items) {
      const pathBytes = enc.encode(it.relPath);
      if (it.file.size < 256 * 1024 && pathBytes.length <= 65535) {
        smallItems.push({ ...it, pathBytes });
      } else {
        largeItems.push(it);
      }
    }

    const tasks = [];
    let curBatch = [];
    let curBatchBytes = 0;
    for (const sit of smallItems) {
      curBatch.push(sit);
      curBatchBytes += sit.file.size;
      if (curBatchBytes >= 4 * 1024 * 1024) {
        tasks.push({ kind: 'bundle', batch: curBatch, bytes: curBatchBytes, filesCount: curBatch.length });
        curBatch = [];
        curBatchBytes = 0;
      }
    }
    if (curBatch.length) {
      tasks.push({ kind: 'bundle', batch: curBatch, bytes: curBatchBytes, filesCount: curBatch.length });
    }
    for (const lit of largeItems) {
      tasks.push({ kind: 'raw', item: lit, bytes: lit.file.size, filesCount: 1 });
    }

    const perTaskLoaded = new Array(tasks.length).fill(0);
    const started = performance.now();
    let completedCount = 0;
    let nextIdx = 0;

    const updateBar = label => {
      const current = perTaskLoaded.reduce((a, b) => a + b, 0);
      const pct = Math.min(100, (current / totalDenom) * 100);
      const sec = Math.max(0.01, (performance.now() - started) / 1000);
      const mbps = (current / (1024 * 1024)) / sec;
      const gbps = (current * 8 / 1e9) / sec;
      const etaSec = mbps > 0.01 ? Math.max(0, Math.round((totalBytes - current) / (current / sec))) : 0;
      progressFill.style.width = `${pct.toFixed(1)}%`;
      progressSpeed.textContent = `${mbps.toFixed(1)} MB/s (${gbps.toFixed(2)} Gbps) • ETA ${etaSec}s`;
      progressBytes.textContent = `${formatBytes(current)} / ${formatBytes(totalBytes)} (${completedCount}/${items.length})`;
      if (label) progressLabel.textContent = label;
    };

    const workers = Math.min(4, tasks.length);
    await Promise.all(Array.from({ length: workers }, async () => {
      while (!uploadCancelled) {
        const idx = nextIdx++;
        if (idx >= tasks.length) break;
        const task = tasks[idx];
        if (task.kind === 'bundle') {
          updateBar(`Uploading batch of ${task.filesCount} small file(s)...`);
          const blob = buildBundleBlob(task.batch);
          const payloadSize = blob.size || 1;
          await uploadBlob('/api/upload-bundle', null, blob, loaded => {
            perTaskLoaded[idx] = Math.min(task.bytes, Math.round((loaded / payloadSize) * task.bytes));
            updateBar();
          });
        } else {
          const { file, relPath } = task.item;
          updateBar(`Uploading ${relPath}...`);
          await uploadBlob('/api/upload-raw', relPath, file, loaded => {
            perTaskLoaded[idx] = Math.min(file.size, loaded);
            updateBar();
          });
        }
        perTaskLoaded[idx] = task.bytes;
        completedCount += task.filesCount;
        updateBar();
      }
    }));

    cancelUploadBtn.classList.add('hidden');
    if (!uploadCancelled) {
      progressLabel.textContent = `Uploaded ${items.length} item(s)`;
      progressFill.style.width = '100%';
      loadFiles();
      loadInfo();
    }
  } catch (err) {
    cancelUploadBtn.classList.add('hidden');
    if (!uploadCancelled) {
      progressFill.style.background = '#ef4444';
      progressLabel.textContent = `Upload error: ${err.message || err}`;
    }
  }
}

function buildBundleBlob(batch) {
  const parts = [];
  for (const { file, pathBytes } of batch) {
    const hdr = new Uint8Array(2);
    new DataView(hdr.buffer).setUint16(0, pathBytes.length, false);
    const lenBuf = new Uint8Array(4);
    new DataView(lenBuf.buffer).setUint32(0, file.size, false);
    parts.push(hdr, pathBytes, lenBuf, file);
  }
  return new Blob(parts);
}

function uploadBlob(url, relPath, body, onProgress) {
  return new Promise((resolve, reject) => {
    const xhr = new XMLHttpRequest();
    activeUploadXhrs.add(xhr);
    xhr.open('PUT', url);
    if (relPath !== null) xhr.setRequestHeader('X-Rel-Path', encodeURIComponent(relPath));
    xhr.upload.onprogress = e => { if (e.lengthComputable) onProgress(e.loaded); };
    xhr.onload = () => {
      activeUploadXhrs.delete(xhr);
      (xhr.status >= 200 && xhr.status < 300) ? resolve() : reject(new Error(xhr.responseText || `HTTP ${xhr.status}`));
    };
    xhr.onerror = () => { activeUploadXhrs.delete(xhr); reject(new Error('Network upload error')); };
    xhr.onabort = () => { activeUploadXhrs.delete(xhr); reject(new Error('Cancelled')); };
    xhr.send(body);
  });
}

function updateSpaceBadge(avail, isFat32) {
  if (typeof avail === 'number' && avail > 0) {
    spaceBadge.textContent = isFat32
      ? `${formatBytes(avail)} free • FAT32 (4 GB max file)`
      : `${formatBytes(avail)} free`;
    spaceBadge.className = `badge ${isFat32 ? 'badge-warn' : 'badge-direct'}`;
  } else {
    spaceBadge.textContent = 'Space check active';
    spaceBadge.className = 'badge badge-lan';
  }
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
    if (info.out_dir) {
      outDirValue.textContent = info.out_dir;
      outDirRow.classList.remove('hidden');
    }
  }
  updateSpaceBadge(info.available_bytes, info.is_fat32);
  document.getElementById('qrContainer').innerHTML = qr;
  const nics = info.nics || [];
  document.getElementById('nicList').innerHTML = nics.length
    ? nics.map(n => `<div><span class="badge ${n.is_link_local ? 'badge-direct' : 'badge-lan'}">${n.is_link_local ? 'Direct Ethernet' : 'LAN'}</span> <code>http://${escapeHtml(n.ip)}:${info.web_port}</code></div>`).join('')
    : `<div><code>http://127.0.0.1:${info.web_port}</code></div>`;
}

async function changeOutputFolder() {
  let chosenPath = null;
  const pickRes = await fetch('/api/pick-path', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ kind: 'folder' })
  });
  if (pickRes.ok) {
    const data = await pickRes.json();
    if (!data.path) return;
    chosenPath = data.path;
  } else if (pickRes.status === 501) {
    const entered = window.prompt('Enter destination folder path:', outDirValue.textContent || '');
    if (!entered || !entered.trim()) return;
    chosenPath = entered.trim();
  } else {
    return;
  }
  const setRes = await fetch('/api/set-out-dir', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ path: chosenPath })
  });
  if (!setRes.ok) {
    const msg = await setRes.text();
    progressBox.classList.remove('hidden');
    progressFill.style.background = '#ef4444';
    progressLabel.textContent = `Folder update failed: ${msg}`;
    return;
  }
  const updated = await setRes.json();
  outDirValue.textContent = updated.out_dir;
  outDirRow.classList.remove('hidden');
  updateSpaceBadge(updated.available_bytes, updated.is_fat32);
  loadFiles();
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
      ? `<button class="btn btn-small send-peer-btn" type="button" data-peer-id="${escapeHtml(p.peer_id)}" data-hostname="${escapeHtml(p.hostname)}" data-route="${escapeHtml(ip)}:${p.quic_port}" data-direct="${p.has_direct_ethernet}">Send (QUIC)</button><button class="btn btn-small bench-peer-btn" type="button" data-peer-id="${escapeHtml(p.peer_id)}" data-hostname="${escapeHtml(p.hostname)}" data-route="${escapeHtml(ip)}:${p.quic_port}" data-direct="${p.has_direct_ethernet}">Test Speed</button>`
      : '';
    const openBtn = (p.web_port > 0 && ip)
      ? `<a class="btn btn-small" href="http://${escapeHtml(ip)}:${p.web_port}" target="_blank">Open UI</a>`
      : '';
    return `<div class="list-item"><div><strong>${escapeHtml(p.hostname)}</strong> ${badge}${selfBadge}<div class="subtitle"><code>${escapeHtml(ip)}:${p.quic_port}</code></div></div><div class="btn-row" style="margin-top:0">${sendBtn}${openBtn}</div></div>`;
  }).join('');
}

document.getElementById('peersList').addEventListener('click', e => {
  const sendBtn = e.target.closest('.send-peer-btn');
  if (sendBtn) {
    openPeerModal('send', {
      peerId: sendBtn.dataset.peerId,
      hostname: sendBtn.dataset.hostname,
      route: sendBtn.dataset.route,
      isDirect: sendBtn.dataset.direct === 'true',
    });
    return;
  }
  const benchBtn = e.target.closest('.bench-peer-btn');
  if (benchBtn) {
    openPeerModal('bench', {
      peerId: benchBtn.dataset.peerId,
      hostname: benchBtn.dataset.hostname,
      route: benchBtn.dataset.route,
      isDirect: benchBtn.dataset.direct === 'true',
    });
  }
});

function openPeerModal(mode, peer) {
  sendModalMode = mode;
  activeSendPeer = peer;
  sendModalErr.classList.add('hidden');
  sendModalRoute.textContent = `Preferred route: ${peer.route} (${peer.isDirect ? 'Direct Ethernet 169.254' : 'LAN'})`;
  if (peerPinCache.has(peer.peerId)) {
    sendPinInput.value = peerPinCache.get(peer.peerId);
  }
  if (mode === 'bench') {
    sendModalTitle.textContent = `Test QUIC Speed with ${peer.hostname}`;
    sendPathField.classList.add('hidden');
    confirmSendBtn.textContent = 'Run 128 MiB Speed Test';
    sendModal.classList.remove('hidden');
    sendPinInput.focus();
  } else {
    sendModalTitle.textContent = `Send via QUIC to ${peer.hostname}`;
    sendPathField.classList.remove('hidden');
    confirmSendBtn.textContent = 'Start QUIC Transfer';
    sendModal.classList.remove('hidden');
    sendPathInput.focus();
  }
}

document.getElementById('closeSendModalBtn').onclick = () => sendModal.classList.add('hidden');
sendModal.addEventListener('click', e => {
  if (e.target === sendModal) sendModal.classList.add('hidden');
});
document.addEventListener('keydown', e => {
  if (e.key === 'Escape' && !sendModal.classList.contains('hidden')) {
    sendModal.classList.add('hidden');
  }
});
[sendPathInput, sendPinInput].forEach(el => {
  el.addEventListener('keydown', e => {
    if (e.key === 'Enter' && !sendModal.classList.contains('hidden')) {
      e.preventDefault();
      confirmSendBtn.click();
    }
  });
});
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

confirmSendBtn.onclick = async () => {
  if (!activeSendPeer) return;
  const pin = sendPinInput.value.trim();
  if (pin) peerPinCache.set(activeSendPeer.peerId, pin);
  if (sendModalMode === 'bench') {
    if (!pin) {
      sendModalErr.textContent = 'Please enter the receiver pairing PIN.';
      sendModalErr.classList.remove('hidden');
      return;
    }
    sendModal.classList.add('hidden');
    progressBox.classList.remove('hidden');
    progressFill.style.background = '';
    progressFill.style.width = '10%';
    progressLabel.textContent = `Running 128 MiB synthetic QUIC benchmark with ${activeSendPeer.hostname}...`;
    progressSpeed.textContent = '';
    progressBytes.textContent = '';
    const res = await fetch('/api/bench-peer', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ peer_id: activeSendPeer.peerId, pin, mb: 128, conns: 6 })
    });
    if (!res.ok) {
      const msg = await res.text();
      progressFill.style.background = '#ef4444';
      progressLabel.textContent = `Benchmark error: ${msg}`;
      return;
    }
    const r = await res.json();
    progressFill.style.width = '100%';
    progressSpeed.textContent = `${r.mbps.toFixed(1)} MB/s (${r.gbps.toFixed(2)} Gbps)`;
    progressBytes.textContent = `${formatBytes(r.bytes)} in ${r.secs.toFixed(2)}s`;
    progressLabel.textContent = `Benchmark complete (${activeSendPeer.hostname})`;
    return;
  }

  const pathStr = sendPathInput.value.trim();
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
      progressLabel.textContent = p.finished
        ? (p.direction === 'bench' ? 'Benchmark complete!' : 'Transfer Complete!')
        : `${p.direction}: ${p.current_file}`;
      if (p.finished && p.direction !== 'bench') loadFiles();
    } catch {}
  };
  ws.onclose = () => setTimeout(connectWs, 3000);
}
connectWs();

async function loadFiles() {
  cachedFiles = await fetch('/api/files').then(r => r.json());
  renderFilesList();
}

function renderFilesList() {
  const box = document.getElementById('filesList');
  const zipBtn = document.getElementById('downloadZipBtn');
  if (!cachedFiles.length) {
    zipBtn.classList.add('hidden');
    saveAllFolderBtn.classList.add('hidden');
    filesSummary.textContent = '';
    box.innerHTML = '<div class="subtitle">No files in output directory yet.</div>';
    return;
  }
  zipBtn.classList.remove('hidden');
  if (typeof window.showDirectoryPicker === 'function') {
    saveAllFolderBtn.classList.remove('hidden');
  }
  const totalBytes = cachedFiles.reduce((a, b) => a + b.size, 0);
  filesSummary.textContent = `(${cachedFiles.length} items, ${formatBytes(totalBytes)})`;

  const q = fileFilterInput.value.trim().toLowerCase();
  const filtered = q ? cachedFiles.filter(f => f.name.toLowerCase().includes(q)) : cachedFiles;
  if (!filtered.length) {
    box.innerHTML = `<div class="subtitle">No files matching "${escapeHtml(fileFilterInput.value)}".</div>`;
    return;
  }
  const cap = 300;
  const visible = filtered.slice(0, cap);
  let html = visible.map(f => {
    const encodedPath = f.name.split('/').map(encodeURIComponent).join('/');
    const delBtn = isLoopbackClient
      ? `<button class="btn btn-small btn-danger delete-file-btn" type="button" data-path="${encodedPath}">Delete</button>`
      : '';
    return `<div class="list-item"><span>${escapeHtml(f.name)} <span class="subtitle">(${formatBytes(f.size)})</span></span><div class="btn-row" style="margin-top:0"><a class="btn btn-small" href="/api/files/${encodedPath}" download>Download</a>${delBtn}</div></div>`;
  }).join('');
  if (filtered.length > cap) {
    html += `<div class="subtitle" style="padding:6px">Showing first ${cap} of ${filtered.length} matching files — type to filter, or use Download All (.zip) / Save All to Folder...</div>`;
  }
  box.innerHTML = html;
}

async function saveAllToPickedFolder() {
  if (!cachedFiles.length || typeof window.showDirectoryPicker !== 'function') return;
  try {
    const rootHandle = await window.showDirectoryPicker({ mode: 'readwrite' });
    progressBox.classList.remove('hidden');
    progressFill.style.background = '';
    const totalBytes = cachedFiles.reduce((a, b) => a + b.size, 0) || 1;
    let doneBytes = 0;
    let nextIdx = 0;
    const started = performance.now();
    const dirPromiseCache = new Map([['', Promise.resolve(rootHandle)]]);

    const getOrCreateDir = parts => {
      if (!parts.length) return dirPromiseCache.get('');
      const key = parts.join('/');
      if (!dirPromiseCache.has(key)) {
        const parentPromise = getOrCreateDir(parts.slice(0, -1));
        dirPromiseCache.set(
          key,
          parentPromise.then(p => p.getDirectoryHandle(parts[parts.length - 1], { create: true }))
        );
      }
      return dirPromiseCache.get(key);
    };

    const workers = Math.min(4, cachedFiles.length);
    await Promise.all(Array.from({ length: workers }, async () => {
      while (true) {
        const i = nextIdx++;
        if (i >= cachedFiles.length) break;
        const f = cachedFiles[i];
        const parts = f.name.split('/').filter(Boolean);
        if (!parts.length) continue;
        progressLabel.textContent = `Saving ${f.name} (${i + 1}/${cachedFiles.length})...`;
        const dir = await getOrCreateDir(parts.slice(0, -1));
        const fileHandle = await dir.getFileHandle(parts[parts.length - 1], { create: true });
        const writable = await fileHandle.createWritable();
        const encoded = f.name.split('/').map(encodeURIComponent).join('/');
        const resp = await fetch(`/api/files/${encoded}`);
        if (!resp.ok) throw new Error(`HTTP ${resp.status} for ${f.name}`);
        if (resp.body && typeof resp.body.pipeTo === 'function') {
          await resp.body.pipeTo(writable);
        } else {
          await writable.write(await resp.arrayBuffer());
          await writable.close();
        }
        doneBytes += f.size;
        const pct = Math.min(100, (doneBytes / totalBytes) * 100);
        const sec = Math.max(0.01, (performance.now() - started) / 1000);
        progressFill.style.width = `${pct.toFixed(1)}%`;
        progressSpeed.textContent = `${((doneBytes / (1024 * 1024)) / sec).toFixed(1)} MB/s`;
        progressBytes.textContent = `${formatBytes(doneBytes)} / ${formatBytes(totalBytes)}`;
      }
    }));
    progressFill.style.width = '100%';
    progressLabel.textContent = `Saved ${cachedFiles.length} file(s) to selected folder.`;
  } catch (err) {
    if (err && err.name === 'AbortError') return;
    progressBox.classList.remove('hidden');
    progressFill.style.background = '#ef4444';
    progressLabel.textContent = `Save error: ${err.message || err}`;
  }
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
