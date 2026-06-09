/**
 * Distributed Hash Join Dashboard — WebSocket Client & Progress UI
 * 
 * Connects to the Coordinator's WebSocket endpoint and renders
 * real-time pipeline progress (0→100%) for each phase.
 */

// ============================================================
// State
// ============================================================
let ws = null;
let numBuckets = 8;
let isRunning = false;
let joinResults = null;

// ============================================================
// WebSocket Connection
// ============================================================
function connectWebSocket() {
    const protocol = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
    const host = window.location.hostname || 'localhost';
    const port = window.location.port || '8000';
    const url = `${protocol}//${host}:${port}/ws`;

    ws = new WebSocket(url);

    ws.onopen = () => {
        updateConnectionStatus(true);
        console.log('WebSocket connected');
    };

    ws.onmessage = (event) => {
        const data = JSON.parse(event.data);
        handleEvent(data);
    };

    ws.onclose = () => {
        updateConnectionStatus(false);
        console.log('WebSocket disconnected — reconnecting in 3s...');
        setTimeout(connectWebSocket, 3000);
    };

    ws.onerror = (error) => {
        console.error('WebSocket error:', error);
    };
}

function updateConnectionStatus(connected) {
    const el = document.getElementById('connectionStatus');
    const text = el.querySelector('.status-text');
    if (connected) {
        el.classList.add('connected');
        text.textContent = 'Connected';
    } else {
        el.classList.remove('connected');
        text.textContent = 'Disconnected';
    }
}

// ============================================================
// Event Handler
// ============================================================
function handleEvent(data) {
    switch (data.event) {
        case 'progress':
            handleProgress(data);
            break;
        case 'complete':
            handleComplete(data);
            break;
        case 'error':
            handleError(data);
            break;
        case 'pong':
            break;
    }
}

function handleProgress(data) {
    const phase = data.phase;

    switch (phase) {
        case 'partition':
            setPhaseActive('partition');
            if (data.site === 'site1') {
                updateProgressBar('partition-site1', data.progress);
                document.getElementById('partition-site1-val').textContent = `${Math.round(data.progress)}%`;
            } else if (data.site === 'site2') {
                updateProgressBar('partition-site2', data.progress);
                document.getElementById('partition-site2-val').textContent = `${Math.round(data.progress)}%`;
            }
            // Update overall partition percent
            const s1 = parseProgress('partition-site1-val');
            const s2 = parseProgress('partition-site2-val');
            updatePhasePercent('partition', (s1 + s2) / 2);
            if (s1 >= 100 && s2 >= 100) {
                setPhaseComplete('partition');
                if (data.detail && data.detail.elapsed_ms) {
                    document.getElementById('partition-time').textContent = `${data.detail.elapsed_ms.toFixed(0)}ms`;
                }
            }
            break;

        case 'ship':
            setPhaseActive('ship');
            updateShipProgress(data);
            
            // Calculate overall ship progress based on all bucket progress values
            let totalShipProgress = 0;
            for (let i = 0; i < numBuckets; i++) {
                totalShipProgress += parseProgress(`ship-${i}-val`);
            }
            const overallShipProgress = totalShipProgress / numBuckets;
            updatePhasePercent('ship', overallShipProgress);
            if (overallShipProgress >= 100) setPhaseComplete('ship');
            break;

        case 'join':
            setPhaseActive('join');
            updateJoinProgress(data);
            break;

        case 'merge':
            setPhaseActive('merge');
            updateProgressBar('merge-bar', data.progress);
            document.getElementById('merge-bar-val').textContent = `${Math.round(data.progress)}%`;
            updatePhasePercent('merge', data.progress);
            if (data.progress >= 100) setPhaseComplete('merge');
            break;
    }
}

function handleComplete(data) {
    joinResults = data;
    setPhaseComplete('merge');
    isRunning = false;
    document.getElementById('startBtn').disabled = false;

    // Show summary
    showSummary(data);
}

function handleError(data) {
    isRunning = false;
    document.getElementById('startBtn').disabled = false;
    alert(`Pipeline error: ${data.message}`);
}

// ============================================================
// Progress Rendering
// ============================================================
function updateProgressBar(id, percent) {
    const bar = document.getElementById(id);
    if (!bar) return;
    bar.style.width = `${Math.min(percent, 100)}%`;
    if (percent >= 100) bar.classList.add('complete');
}

function updatePhasePercent(phase, percent) {
    const el = document.getElementById(`${phase}-percent`);
    if (el) el.textContent = `${Math.round(percent)}%`;
}

function parseProgress(id) {
    const text = document.getElementById(id)?.textContent || '0%';
    return parseInt(text) || 0;
}

function setPhaseActive(phase) {
    const el = document.getElementById(`phase-${phase}`);
    if (el && !el.classList.contains('completed')) {
        el.classList.add('active');
    }
}

function setPhaseComplete(phase) {
    const el = document.getElementById(`phase-${phase}`);
    if (el) {
        el.classList.remove('active');
        el.classList.add('completed');
        updatePhasePercent(phase, 100);
    }
}

function initBucketBars(containerId, prefix) {
    const container = document.getElementById(containerId);
    container.innerHTML = '';
    for (let i = 0; i < numBuckets; i++) {
        const row = document.createElement('div');
        row.className = 'progress-row';
        row.innerHTML = `
            <span class="progress-label">Bucket ${i}</span>
            <div class="progress-bar-container">
                <div class="progress-bar" id="${prefix}-${i}" style="width: 0%"></div>
            </div>
            <span class="progress-value" id="${prefix}-${i}-val">0%</span>
        `;
        container.appendChild(row);
    }
}

function updateShipProgress(data) {
    if (data.bucket_id !== undefined) {
        updateProgressBar(`ship-${data.bucket_id}`, data.progress);
        document.getElementById(`ship-${data.bucket_id}-val`).textContent = `${Math.round(data.progress)}%`;
        if (data.progress >= 100 && data.detail) {
            const label = document.querySelector(`#ship-${data.bucket_id}`).closest('.progress-row').querySelector('.progress-label');
            label.textContent = `Bucket ${data.bucket_id} (${data.detail.parts_count}P + ${data.detail.inventory_count}I)`;
        }
    }
}

function updateJoinProgress(data) {
    if (data.bucket_id !== undefined) {
        updateProgressBar(`join-${data.bucket_id}`, data.progress);
        document.getElementById(`join-${data.bucket_id}-val`).textContent = `${Math.round(data.progress)}%`;

        if (data.progress >= 100) {
            const bar = document.getElementById(`join-${data.bucket_id}`);
            bar.classList.add('complete');

            // Check for skew
            if (data.detail && data.detail.is_skewed) {
                bar.classList.remove('complete');
                bar.classList.add('skewed');
                showSkewAlert(data.bucket_id, data.detail.skew_ratio, data.detail.elapsed_ms);
            }

            // Update label with timing
            if (data.detail && data.detail.elapsed_ms) {
                const label = document.querySelector(`#join-${data.bucket_id}`).closest('.progress-row').querySelector('.progress-label');
                label.textContent = `Bucket ${data.bucket_id} (${data.detail.elapsed_ms.toFixed(1)}ms)`;
            }
        }

        // Calculate overall join progress based on average of all bucket progress values
        let totalJoinProgress = 0;
        for (let i = 0; i < numBuckets; i++) {
            totalJoinProgress += parseProgress(`join-${i}-val`);
        }
        const overallJoinProgress = totalJoinProgress / numBuckets;
        updatePhasePercent('join', overallJoinProgress);
        if (overallJoinProgress >= 100) setPhaseComplete('join');
    }
}

function showSkewAlert(bucketId, skewRatio, timeMs) {
    const alert = document.getElementById('skewAlert');
    const text = document.getElementById('skewAlertText');
    text.textContent = `SKEW DETECTED: Bucket ${bucketId} is ${skewRatio.toFixed(1)}x the average size — bottleneck! (${timeMs.toFixed(1)}ms)`;
    alert.classList.remove('hidden');
    document.getElementById('phase-join').classList.add('skewed');
}

// ============================================================
// Summary Dashboard
// ============================================================
function showSummary(data) {
    const panel = document.getElementById('summaryPanel');
    panel.classList.remove('hidden');

    document.getElementById('totalJoined').textContent = data.total_results.toLocaleString();
    document.getElementById('totalTime').textContent = `${(data.total_time_ms / 1000).toFixed(2)}s`;
    document.getElementById('skewRatio').textContent = `${data.skew_report.max_ratio.toFixed(1)}x`;
    document.getElementById('slowestBucket').textContent = `#${data.skew_report.slowest_bucket_id} (${data.skew_report.slowest_bucket_time_ms.toFixed(0)}ms)`;

    // Render charts from API results
    fetchAndRenderCharts();
}

async function fetchAndRenderCharts() {
    try {
        const response = await fetch('/api/v1/results/summary');
        const data = await response.json();
        if (data.status !== 'ok') return;

        renderBucketSizeChart(data.bucket_results);
        renderBucketTimeChart(data.bucket_results);
        renderPhaseTiming(data.phase_times);
    } catch (e) {
        console.error('Failed to fetch summary:', e);
    }
}

function renderBucketSizeChart(bucketResults) {
    const container = document.getElementById('bucketSizeChart');
    container.innerHTML = '';

    const maxSize = Math.max(...bucketResults.map(b => b.parts_count + b.inventory_count));
    const avgSize = bucketResults.reduce((sum, b) => sum + b.parts_count + b.inventory_count, 0) / bucketResults.length;

    bucketResults.forEach(b => {
        const total = b.parts_count + b.inventory_count;
        const heightPercent = (total / maxSize) * 100;
        const isSkewed = total > avgSize * 2;

        const bar = document.createElement('div');
        bar.className = 'chart-bar';
        bar.style.height = `${heightPercent}%`;
        bar.style.background = isSkewed
            ? 'linear-gradient(180deg, #ef4444, #f87171)'
            : 'linear-gradient(180deg, #3b82f6, #06b6d4)';
        bar.innerHTML = `
            <span class="chart-bar-value">${total.toLocaleString()}</span>
            <span class="chart-bar-label">B${b.bucket_id}</span>
        `;
        bar.title = `Bucket ${b.bucket_id}: ${b.parts_count}P + ${b.inventory_count}I = ${total}`;
        container.appendChild(bar);
    });
}

function renderBucketTimeChart(bucketResults) {
    const container = document.getElementById('bucketTimeChart');
    container.innerHTML = '';

    const maxTime = Math.max(...bucketResults.map(b => b.elapsed_ms));

    bucketResults.forEach(b => {
        const heightPercent = (b.elapsed_ms / maxTime) * 100;

        const bar = document.createElement('div');
        bar.className = 'chart-bar';
        bar.style.height = `${heightPercent}%`;
        bar.style.background = b.is_skewed
            ? 'linear-gradient(180deg, #ef4444, #f87171)'
            : 'linear-gradient(180deg, #10b981, #34d399)';
        bar.innerHTML = `
            <span class="chart-bar-value">${b.elapsed_ms.toFixed(1)}ms</span>
            <span class="chart-bar-label">B${b.bucket_id}</span>
        `;
        container.appendChild(bar);
    });
}

function renderPhaseTiming(phaseTimes) {
    const container = document.getElementById('phaseTiming');
    container.innerHTML = '';

    const phases = ['partition', 'ship', 'join', 'merge'];
    const colors = ['#3b82f6', '#8b5cf6', '#f59e0b', '#10b981'];
    const maxTime = Math.max(...Object.values(phaseTimes));

    phases.forEach((phase, i) => {
        const time = phaseTimes[phase] || 0;
        const widthPercent = maxTime > 0 ? (time / maxTime) * 100 : 0;

        const row = document.createElement('div');
        row.className = 'timing-row';
        row.innerHTML = `
            <span class="timing-label">${phase.toUpperCase()}</span>
            <div class="timing-bar-container">
                <div class="timing-bar" style="width: ${widthPercent}%; background: ${colors[i]}">
                    ${time.toFixed(0)}ms
                </div>
            </div>
        `;
        container.appendChild(row);
    });
}

// ============================================================
// Actions
// ============================================================
async function startJoin() {
    if (isRunning) return;

    numBuckets = parseInt(document.getElementById('numBuckets').value);

    // Reset UI
    resetPhases();
    initBucketBars('ship-buckets', 'ship');
    initBucketBars('join-buckets', 'join');
    document.getElementById('summaryPanel').classList.add('hidden');
    document.getElementById('skewAlert').classList.add('hidden');

    isRunning = true;
    document.getElementById('startBtn').disabled = true;

    try {
        const response = await fetch('/api/v1/trigger-join', {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({
                num_buckets: numBuckets,
            }),
        });

        const result = await response.json();
        if (result.status === 'error') {
            alert(`Error: ${result.message}`);
        }
    } catch (e) {
        alert(`Failed to start join: ${e.message}`);
    } finally {
        isRunning = false;
        document.getElementById('startBtn').disabled = false;
    }
}

function resetDashboard() {
    resetPhases();
    document.getElementById('ship-buckets').innerHTML = '';
    document.getElementById('join-buckets').innerHTML = '';
    document.getElementById('summaryPanel').classList.add('hidden');
    document.getElementById('skewAlert').classList.add('hidden');
    joinResults = null;
}

function resetPhases() {
    ['partition', 'ship', 'join', 'merge'].forEach(phase => {
        const el = document.getElementById(`phase-${phase}`);
        el.classList.remove('active', 'completed', 'skewed');
        document.getElementById(`${phase}-percent`).textContent = '0%';
        document.getElementById(`${phase}-time`).textContent = '—';
    });

    updateProgressBar('partition-site1', 0);
    updateProgressBar('partition-site2', 0);
    updateProgressBar('merge-bar', 0);
    document.getElementById('partition-site1-val').textContent = '0%';
    document.getElementById('partition-site2-val').textContent = '0%';
    document.getElementById('merge-bar-val').textContent = '0%';

    document.querySelectorAll('.progress-bar').forEach(bar => {
        bar.style.width = '0%';
        bar.classList.remove('complete', 'skewed');
    });
}

// ============================================================
// Initialize
// ============================================================
document.addEventListener('DOMContentLoaded', () => {
    connectWebSocket();
});
