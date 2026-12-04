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

const hostQuicCard = document.getElementById('hostQuicCard');
const hostPeerSelect = document.getElementById('hostPeerSelect');
const hostSendPath = document.getElementById('hostSendPath');
const hostSendPin = document.getElementById('hostSendPin');
const hostSkipIdentical = document.getElementById('hostSkipIdentical');
const hostSafeUdp = document.getElementById('hostSafeUdp');
const hostStartQuicBtn = document.getElementById('hostStartQuicBtn');
const hostSendErr = document.getElementById('hostSendErr');
const httpDropTitle = document.getElementById('httpDropTitle');
const httpSkipIdentical = document.getElementById('httpSkipIdentical');
const uploadTargetRow = document.getElementById('uploadTargetRow');
const uploadTargetSelect = document.getElementById('uploadTargetSelect');
const localLargeWarn = document.getElementById('localLargeWarn');
const sendModalSkipRow = document.getElementById('sendModalSkipRow');
const sendModalSkipIdentical = document.getElementById('sendModalSkipIdentical');

let isLoopbackClient = false;
let hostHostname = 'This PC';
let activeUploadXhrs = new Set();
let uploadCancelled = false;
let activeSendPeer = null;
let sendModalMode = 'send';
let cachedPeers = [];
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
document.getElementById('hostBrowseFileBtn').onclick = () => pickHostPathInto('file', hostSendPath, hostSendErr);
document.getElementById('hostBrowseFolderBtn').onclick = () => pickHostPathInto('folder', hostSendPath, hostSendErr);
hostPeerSelect.onchange = () => {
  const pid = hostPeerSelect.value;
  if (pid && peerPinCache.has(pid)) hostSendPin.value = peerPinCache.get(pid);
};
uploadTargetSelect.onchange = updateDropTitleAndWarn;
hostStartQuicBtn.onclick = startHeroQuicTransfer;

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
  const target = getSelectedUploadTarget();
  const targetBase = target ? target.baseUrl : '';
  const targetLabel = target ? `${target.hostname}` : hostHostname;
  if (!target && isLoopbackClient && totalBytes >= 4 * 1024 * 1024 * 1024) {
    localLargeWarn.textContent = `Note: Uploading ${formatBytes(totalBytes)} to This PC's own shared folder (${outDirValue.textContent || 'local disk'}). To transfer multi-GB folders to another PC, use Direct QUIC above or pick a peer in Destination.`;
    localLargeWarn.classList.remove('hidden');
  } else {
    localLargeWarn.classList.add('hidden');
  }
  progressLabel.textContent = `Checking destination space on ${targetLabel} (${formatBytes(totalBytes)})...`;
  progressSpeed.textContent = '';
  progressBytes.textContent = '';
  progressFill.style.width = '0%';

  try {
    const filesMeta = items.length <= 25000
      ? items.map(it => ({
          rel_path: it.relPath,
          size: it.file.size,
          mtime_secs: Math.floor((it.file.lastModified || 0) / 1000)
        }))
      : [];
    const preflightOpts = {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        total_bytes: totalBytes,
        max_single_file: maxSingleFile,
        files: filesMeta,
        skip_identical: Boolean(httpSkipIdentical && httpSkipIdentical.checked)
      })
    };
    if (targetBase) preflightOpts.targetAddressSpace = 'local';
    const preflight = await fetch(`${targetBase}/api/preflight-upload`, preflightOpts);
    if (!preflight.ok) {
      const errMsg = await preflight.text();
      cancelUploadBtn.classList.add('hidden');
      progressFill.style.background = '#ef4444';
      progressFill.style.width = '100%';
      progressLabel.textContent = `Upload blocked: ${errMsg || `HTTP ${preflight.status}`}`;
      return;
    }

    const preJson = await preflight.json().catch(() => ({}));
    const skipSet = new Set(preJson.skip_paths || []);
    const remainingItems = skipSet.size ? items.filter(it => !skipSet.has(it.relPath)) : items;
    const skippedCount = items.length - remainingItems.length;
    if (!remainingItems.length) {
      cancelUploadBtn.classList.add('hidden');
      progressFill.style.width = '100%';
      progressSpeed.textContent = '';
      progressBytes.textContent = `${items.length} / ${items.length} identical`;
      progressLabel.textContent = `All ${items.length} file(s) already exist identically on ${targetLabel} (skipped).`;
      return;
    }

    const remainingBytes = remainingItems.reduce((a, b) => a + b.file.size, 0);
    const totalDenom = remainingBytes || 1;
    const smallItems = [];
    const largeItems = [];
    const enc = new TextEncoder();
    for (const it of remainingItems) {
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
    let completedCount = skippedCount;
    let nextIdx = 0;

    const updateBar = label => {
      const current = perTaskLoaded.reduce((a, b) => a + b, 0);
      const pct = Math.min(100, (current / totalDenom) * 100);
      const sec = Math.max(0.01, (performance.now() - started) / 1000);
      const mbps = (current / (1024 * 1024)) / sec;
      const gbps = (current * 8 / 1e9) / sec;
      const etaSec = mbps > 0.01 ? Math.max(0, Math.round((remainingBytes - current) / (current / sec))) : 0;
      progressFill.style.width = `${pct.toFixed(1)}%`;
      progressSpeed.textContent = mbps > 0.05 ? `${mbps.toFixed(1)} MB/s (${gbps.toFixed(2)} Gbps) • ETA ${formatEta(etaSec)}` : '';
      const skipNote = skippedCount > 0 ? `, ${skippedCount} skipped` : '';
      progressBytes.textContent = `${formatBytes(current)} / ${formatBytes(remainingBytes)} (${completedCount}/${items.length}${skipNote})`;
      if (label) progressLabel.textContent = label;
    };

    const workers = Math.min(4, tasks.length);
    await Promise.all(Array.from({ length: workers }, async () => {
      while (!uploadCancelled) {
        const idx = nextIdx++;
        if (idx >= tasks.length) break;
        const task = tasks[idx];
        if (task.kind === 'bundle') {
          updateBar(`Uploading batch of ${task.filesCount} small file(s) to ${targetLabel}...`);
          const blob = buildBundleBlob(task.batch);
          const payloadSize = blob.size || 1;
          await uploadBlob(`${targetBase}/api/upload-bundle`, null, blob, loaded => {
            perTaskLoaded[idx] = Math.min(task.bytes, Math.round((loaded / payloadSize) * task.bytes));
            updateBar();
          }, 0);
        } else {
          const { file, relPath } = task.item;
          updateBar(`Uploading ${relPath} to ${targetLabel}...`);
          const mtimeSecs = Math.floor((file.lastModified || 0) / 1000);
          await uploadBlob(`${targetBase}/api/upload-raw`, relPath, file, loaded => {
            perTaskLoaded[idx] = Math.min(file.size, loaded);
            updateBar();
          }, mtimeSecs);
        }
        perTaskLoaded[idx] = task.bytes;
        completedCount += task.filesCount;
        updateBar();
      }
    }));

    cancelUploadBtn.classList.add('hidden');
    if (!uploadCancelled) {
      const skipNote = skippedCount > 0 ? ` (${skippedCount} identical skipped)` : '';
      progressLabel.textContent = `Uploaded ${remainingItems.length} item(s) to ${targetLabel}${skipNote}`;
      progressFill.style.width = '100%';
      if (!targetBase) {
        loadFiles();
        loadInfo();
      }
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

function uploadBlob(url, relPath, body, onProgress, mtimeSecs) {
  return new Promise((resolve, reject) => {
    const xhr = new XMLHttpRequest();
    activeUploadXhrs.add(xhr);
    xhr.open('PUT', url);
    if (relPath !== null) xhr.setRequestHeader('X-Rel-Path', encodeURIComponent(relPath));
    if (mtimeSecs && mtimeSecs > 0) xhr.setRequestHeader('X-Mtime-Secs', String(mtimeSecs));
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
  hostHostname = info.hostname || 'This PC';
  if (info.pin) {
    document.getElementById('pinValue').textContent = info.pin;
    document.getElementById('pinBadge').classList.remove('hidden');
  }
  if (isLoopbackClient) {
    hostQuicCard.classList.remove('hidden');
    uploadTargetRow.classList.remove('hidden');
    document.getElementById('openFolderBtn').classList.remove('hidden');
    if (info.out_dir) {
      outDirValue.textContent = info.out_dir;
      outDirRow.classList.remove('hidden');
    }
  } else {
    hostQuicCard.classList.add('hidden');
    uploadTargetRow.classList.add('hidden');
  }
  updateDropTitleAndWarn();
  updateSpaceBadge(info.available_bytes, info.is_fat32);
  document.getElementById('qrContainer').innerHTML = qr;
  const nics = info.nics || [];
  document.getElementById('nicList').innerHTML = nics.length
    ? nics.map(n => `<div><span class="badge ${n.is_link_local ? 'badge-direct' : 'badge-lan'}">${n.is_link_local ? 'Direct Ethernet' : 'LAN'}</span> <code>http://${escapeHtml(n.ip)}:${info.web_port}</code></div>`).join('')
    : `<div><code>http://127.0.0.1:${info.web_port}</code></div>`;
}

function peerPreferredIp(p) {
  return (p.link_local_ips && p.link_local_ips[0]) || (p.ips && p.ips[0]) || '';
}

function getSelectedUploadTarget() {
  if (!isLoopbackClient || !uploadTargetSelect.value || uploadTargetSelect.value === 'self') return null;
  const peer = cachedPeers.find(p => p.peer_id === uploadTargetSelect.value);
  if (!peer || !peer.web_port) return null;
  const ip = peerPreferredIp(peer);
  if (!ip) return null;
  return { peerId: peer.peer_id, hostname: peer.hostname, baseUrl: `http://${ip}:${peer.web_port}` };
}

function updateDropTitleAndWarn() {
  if (!isLoopbackClient) {
    httpDropTitle.textContent = `Send Files or Folders to ${hostHostname}`;
    localLargeWarn.classList.add('hidden');
    return;
  }
  const target = getSelectedUploadTarget();
  httpDropTitle.textContent = target
    ? `Send to ${target.hostname} (Browser HTTP)`
    : 'Receive / Staging Dropbox (This PC)';
  if (target) localLargeWarn.classList.add('hidden');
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
  cachedPeers = peers;
  updateHostPeerSelectors(peers);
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
    const ip = peerPreferredIp(p);
    const sendBtn = (isLoopbackClient && p.quic_port > 0 && !p.is_self_host)
      ? `<button class="btn btn-small send-peer-btn" type="button" data-peer-id="${escapeHtml(p.peer_id)}" data-hostname="${escapeHtml(p.hostname)}" data-route="${escapeHtml(ip)}:${p.quic_port}" data-direct="${p.has_direct_ethernet}">Send (QUIC)</button><button class="btn btn-small bench-peer-btn" type="button" data-peer-id="${escapeHtml(p.peer_id)}" data-hostname="${escapeHtml(p.hostname)}" data-route="${escapeHtml(ip)}:${p.quic_port}" data-direct="${p.has_direct_ethernet}">Test Speed</button>`
      : '';
    const openBtn = (p.web_port > 0 && ip)
      ? `<a class="btn btn-small" href="http://${escapeHtml(ip)}:${p.web_port}" target="_blank">Open UI</a>`
      : '';
    return `<div class="list-item"><div><strong>${escapeHtml(p.hostname)}</strong> ${badge}${selfBadge}<div class="subtitle"><code>${escapeHtml(ip)}:${p.quic_port}</code></div></div><div class="btn-row" style="margin-top:0">${sendBtn}${openBtn}</div></div>`;
  }).join('');
}

function updateHostPeerSelectors(peers) {
  if (!isLoopbackClient) return;
  const external = peers.filter(p => !p.is_self_host && p.quic_port > 0);
  external.sort((a, b) => (b.has_direct_ethernet ? 1 : 0) - (a.has_direct_ethernet ? 1 : 0));

  const prevQuic = hostPeerSelect.value;
  if (!external.length) {
    hostPeerSelect.innerHTML = '<option value="">No other LANBeam peer detected yet</option>';
    hostStartQuicBtn.disabled = true;
  } else {
    hostPeerSelect.innerHTML = external.map(p => {
      const ip = peerPreferredIp(p);
      const kind = p.has_direct_ethernet ? 'Direct Ethernet' : 'LAN';
      return `<option value="${escapeHtml(p.peer_id)}">${escapeHtml(p.hostname)} (${escapeHtml(ip)}:${p.quic_port} • ${kind})</option>`;
    }).join('');
    if (prevQuic && external.some(p => p.peer_id === prevQuic)) {
      hostPeerSelect.value = prevQuic;
    } else {
      hostPeerSelect.value = external[0].peer_id;
    }
    if (!hostSendPin.value && peerPinCache.has(hostPeerSelect.value)) {
      hostSendPin.value = peerPinCache.get(hostPeerSelect.value);
    }
    hostStartQuicBtn.disabled = false;
  }

  const prevTarget = uploadTargetSelect.value || 'self';
  const targetOpts = [`<option value="self">This PC's Shared Folder (${escapeHtml(hostHostname)})</option>`];
  for (const p of peers.filter(p => !p.is_self_host && p.web_port > 0 && peerPreferredIp(p))) {
    const ip = peerPreferredIp(p);
    targetOpts.push(`<option value="${escapeHtml(p.peer_id)}">${escapeHtml(p.hostname)} (${escapeHtml(ip)}:${p.web_port})</option>`);
  }
  uploadTargetSelect.innerHTML = targetOpts.join('');
  if ([...uploadTargetSelect.options].some(o => o.value === prevTarget)) {
    uploadTargetSelect.value = prevTarget;
  } else {
    uploadTargetSelect.value = 'self';
  }
  updateDropTitleAndWarn();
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
    sendModalSkipRow.classList.add('hidden');
    confirmSendBtn.textContent = 'Run 128 MiB Speed Test';
    sendModal.classList.remove('hidden');
    sendPinInput.focus();
  } else {
    sendModalTitle.textContent = `Send via QUIC to ${peer.hostname}`;
    sendPathField.classList.remove('hidden');
    sendModalSkipRow.classList.remove('hidden');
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
document.getElementById('browseFileBtn').onclick = () => pickHostPathInto('file', sendPathInput, sendModalErr);
document.getElementById('browseFolderBtn').onclick = () => pickHostPathInto('folder', sendPathInput, sendModalErr);

async function pickHostPathInto(kind, inputEl, errEl) {
  errEl.classList.add('hidden');
  const res = await fetch('/api/pick-path', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ kind })
  });
  if (res.ok) {
    const data = await res.json();
    if (data.path) inputEl.value = data.path;
  }
}

async function startHeroQuicTransfer() {
  const peerId = hostPeerSelect.value;
  const pathStr = hostSendPath.value.trim();
  const pin = hostSendPin.value.trim();
  const skipIdentical = Boolean(hostSkipIdentical.checked);
  const safeUdp = Boolean(hostSafeUdp && hostSafeUdp.checked);
  if (!peerId) {
    hostSendErr.textContent = 'Waiting for another LANBeam peer to appear on LAN or Direct Ethernet.';
    hostSendErr.classList.remove('hidden');
    return;
  }
  if (!pathStr || !pin) {
    hostSendErr.textContent = 'Please select a file or folder path and enter the receiver pairing PIN.';
    hostSendErr.classList.remove('hidden');
    return;
  }
  peerPinCache.set(peerId, pin);
  hostSendErr.classList.add('hidden');
  const peer = cachedPeers.find(p => p.peer_id === peerId);
  const label = peer ? peer.hostname : peerId;
  progressBox.classList.remove('hidden');
  cancelUploadBtn.classList.add('hidden');
  progressFill.style.background = '';
  progressFill.style.width = '2%';
  progressSpeed.textContent = 'Indexing files...';
  progressBytes.textContent = '';
  progressLabel.textContent = `Preparing Direct QUIC transfer to ${label}...`;

  const res = await fetch('/api/send-peer', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({
      peer_id: peerId,
      path: pathStr,
      pin,
      skip_identical: skipIdentical,
      safe_udp: safeUdp
    })
  });
  if (!res.ok) {
    const msg = await res.text();
    hostSendErr.textContent = msg;
    hostSendErr.classList.remove('hidden');
    progressFill.style.background = '#ef4444';
    progressFill.style.width = '100%';
    progressLabel.textContent = `Error: ${msg}`;
    progressSpeed.textContent = '';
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
    body: JSON.stringify({
      peer_id: activeSendPeer.peerId,
      path: pathStr,
      pin,
      skip_identical: Boolean(sendModalSkipIdentical.checked)
    })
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
        cancelUploadBtn.classList.add('hidden');
        progressFill.style.background = '#ef4444';
        progressFill.style.width = '100%';
        progressLabel.textContent = `Error: ${p.error}`;
        progressSpeed.textContent = '';
        progressBytes.textContent = p.current_file ? `Context: ${p.current_file}` : '';
        return;
      }
      progressFill.style.background = '';
      if (!p.finished && (!p.total_bytes || p.total_bytes === 0)) {
        progressFill.style.width = '4%';
        progressSpeed.textContent = '';
        progressBytes.textContent = '';
        progressLabel.textContent = p.current_file || 'Preparing...';
        return;
      }
      const pct = p.total_bytes ? Math.min(100, (p.bytes_done / p.total_bytes) * 100) : 0;
      const gbps = (p.speed_mbps * 8) / 1000;
      const bytesPerSec = p.speed_mbps * 1024 * 1024;
      const etaText = (!p.finished && bytesPerSec > 10240 && p.total_bytes > p.bytes_done)
        ? ` • ETA ${formatEta(Math.round((p.total_bytes - p.bytes_done) / bytesPerSec))}`
        : '';
      progressFill.style.width = `${pct.toFixed(1)}%`;
      progressSpeed.textContent = p.speed_mbps > 0.05 ? `${p.speed_mbps.toFixed(1)} MB/s (${gbps.toFixed(2)} Gbps)${etaText}` : '';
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

function formatEta(totalSec) {
  const s = Math.max(0, Math.floor(totalSec));
  const h = Math.floor(s / 3600);
  const m = Math.floor((s % 3600) / 60);
  const rem = s % 60;
  if (h > 0) return `${h}h ${String(m).padStart(2, '0')}m ${String(rem).padStart(2, '0')}s`;
  if (m > 0) return `${m}m ${String(rem).padStart(2, '0')}s`;
  return `${rem}s`;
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
