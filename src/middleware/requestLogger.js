function requestLogger(req, res, next) {
  const start = Date.now();
  const id = Math.random().toString(36).slice(2, 8).toUpperCase();

  console.log(`[HTTP] [${id}] ${new Date().toISOString()} → ${req.method} ${req.url} ${req.ip ? 'from ' + req.ip : ''}`);

  res.on('finish', () => {
    const duration = Date.now() - start;
    const color = res.statusCode < 400 ? '✓' : (res.statusCode < 500 ? '!' : '✗');
    console.log(`[HTTP] [${id}] ${new Date().toISOString()} ← ${res.statusCode} ${color} (${duration}ms)`);
  });

  next();
}

module.exports = requestLogger;
