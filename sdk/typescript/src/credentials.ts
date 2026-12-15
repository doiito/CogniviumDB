export const MINIMUM_BEARER_BYTES = 8;
export const MAXIMUM_BEARER_BYTES = 16 * 1024;

export function isBearerCredential(value: string): boolean {
  if (value.length < MINIMUM_BEARER_BYTES || value.length > MAXIMUM_BEARER_BYTES) return false;
  for (let index = 0; index < value.length; index += 1) {
    const code = value.charCodeAt(index);
    const alpha = (code >= 0x41 && code <= 0x5a) || (code >= 0x61 && code <= 0x7a);
    const digit = code >= 0x30 && code <= 0x39;
    const punctuation = code === 0x2b || code === 0x2d || code === 0x2e || code === 0x2f ||
      code === 0x5f || code === 0x7e;
    if (!alpha && !digit && !punctuation) return false;
  }
  return true;
}
