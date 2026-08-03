const RATE_LIMIT_WINDOW_MS = 60 * 1000;
const RATE_LIMIT_MAX_REQUESTS = 1000;

const requestCounts = new Map();

function rateLimiter(options = {}) {
  const windowMs = options.windowMs || RATE_LIMIT_WINDOW_MS;
  const maxRequests = options.maxRequests || RATE_LIMIT_MAX_REQUESTS;

  return function rateLimitMiddleware(req, res, next) {
    const clientIp = req.ip || req.connection.remoteAddress || 'unknown';
    const now = Date.now();
    let entry = requestCounts.get(clientIp);

    if (!entry || now - entry.windowStart >= windowMs) {
      entry = { windowStart: now, count: 0 };
    }

    entry.count++;
    requestCounts.set(clientIp, entry);

    if (entry.count > maxRequests) {
      return res.status(429).json({
        success: false,
        error: 'Too many requests. Please try again later.',
        rateLimit: {
          maxRequests: maxRequests,
          windowSeconds: windowMs / 1000,
          retryAfterMs: entry.windowStart + windowMs - now,
        },
      });
    }

    next();
  };
}

module.exports = rateLimiter;
