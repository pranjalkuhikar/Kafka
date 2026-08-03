function getUptimeHuman(seconds) {
  const s = Math.floor(seconds);
  if (s < 60) return `${s}s`;
  if (s < 3600) return `${Math.floor(s / 60)}m ${s % 60}s`;
  if (s < 86400) return `${Math.floor(s / 3600)}h ${Math.floor((s % 3600) / 60)}m`;
  return `${Math.floor(s / 86400)}d ${Math.floor((s % 86400) / 3600)}h ${Math.floor((s % 3600) / 60)}m`;
}

function getMemoryMB() {
  const mem = process.memoryUsage();
  return {
    heapUsedMB: Math.round(mem.heapUsed / 1024 / 1024),
    heapTotalMB: Math.round(mem.heapTotal / 1024 / 1024),
    rssMB: Math.round(mem.rss / 1024 / 1024),
  };
}

function formatBytes(bytes) {
  if (bytes === 0) return '0 B';
  const k = 1024;
  const sizes = ['B', 'KB', 'MB', 'GB'];
  const i = Math.floor(Math.log(bytes) / Math.log(k));
  return parseFloat((bytes / Math.pow(k, i)).toFixed(2)) + ' ' + sizes[i];
}

function jsonSizeBytes(obj) {
  try {
    return Buffer.byteLength(typeof obj === 'string' ? obj : JSON.stringify(obj), 'utf8');
  } catch {
    return 0;
  }
}

function createErrorTracker(maxHistory = 100) {
  const recentErrors = [];
  let totalErrors = 0;

  function track(type, message, details = {}) {
    totalErrors++;
    recentErrors.unshift({
      type,
      message,
      details,
      timestamp: new Date().toISOString(),
    });
    if (recentErrors.length > maxHistory) {
      recentErrors.pop();
    }
  }

  function getRecent(limit = 10) {
    return recentErrors.slice(0, limit);
  }

  return { track, getRecent, getTotal: () => totalErrors };
}

function parseKafkaHeaders(rawHeaders = {}) {
  const headers = {};
  for (const [key, value] of Object.entries(rawHeaders)) {
    headers[key] = value ? value.toString() : null;
  }
  return headers;
}

function safeJsonParse(str) {
  try {
    return { parsed: JSON.parse(str), isJson: true };
  } catch {
    return { parsed: str, isJson: false };
  }
}

module.exports = {
  getUptimeHuman,
  getMemoryMB,
  formatBytes,
  jsonSizeBytes,
  createErrorTracker,
  parseKafkaHeaders,
  safeJsonParse,
};
