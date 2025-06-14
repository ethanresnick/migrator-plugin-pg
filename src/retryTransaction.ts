/**
 * Retries a function if it fails with a retryable error.
 *
 * @template T Return type of the function
 * @param fn The async function to execute. Should throw on error.
 * @param opts Retry options
 *   - retries: number of attempts (default: 5)
 *   - backoffMs: initial backoff in ms (default: 100)
 *   - backoffStrategy: 'exponential' | 'fixed' (default: 'exponential')
 *   - isRetryable: optional custom function to determine if error is retryable
 * @returns The result of the function if successful
 * @throws The last error if all retries fail or error is not retryable
 */
export async function withRetries<T>(
  fn: () => Promise<T>,
  opts: {
    retries?: number;
    backoffMs?: number;
    backoffStrategy?: "exponential" | "fixed";
    isRetryable?: (err: any) => boolean;
  } = {}
): Promise<T> {
  const {
    retries = 5,
    backoffMs = 100,
    backoffStrategy = "exponential",
    isRetryable = () => true,
  } = opts;

  let attempt = 0;
  let lastErr: any;
  while (attempt <= retries) {
    try {
      return await fn();
    } catch (err) {
      lastErr = err;
      const shouldRetry = isRetryable(err);
      if (!shouldRetry || attempt === retries) {
        throw err;
      }
      const delay =
        backoffStrategy === "exponential"
          ? backoffMs * Math.pow(2, attempt)
          : backoffMs;
      await new Promise((res) => setTimeout(res, delay));
      attempt++;
    }
  }
  throw lastErr;
}

// Postgres error codes for retryable errors
const RETRYABLE_PG_CODES = new Set([
  "40001", // serialization_failure
  "40P01", // deadlock_detected
  "55P03", // lock_not_available
  "53300", // too_many_connections
  "55006", // object_in_use
]);

// Postgres error messages for timeouts
const RETRYABLE_MSG_PATTERNS = [
  /could not obtain lock/i,
  /canceling statement due to statement timeout/i,
  /canceling statement due to lock timeout/i,
];

function isRetryablePostgresError(err: any) {
  return Boolean(
    err &&
      ((err.code && RETRYABLE_PG_CODES.has(err.code)) ||
        (err.message &&
          RETRYABLE_MSG_PATTERNS.some((re) => re.test(err.message))))
  );
}
