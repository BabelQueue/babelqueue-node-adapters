// KEEP IN SYNC with babelqueue-node/src/codec.ts (@babelqueue/core, hasLoneSurrogateEscape): a verbatim copy, because
// @babelqueue/core keeps the helper internal (it is not exported from any published release, 1.16.0 included, nor from
// the unreleased 1.17.0). The copy stays until core exports it; that is an open follow-up, not a scheduled release. A
// parity test (test/azure-service-bus.test.ts, "hasLoneSurrogateEscape agrees with the core decoder") fails when the
// core scan drifts from this copy.
//
// ADR-0045: a body carrying an unpaired surrogate escape is poison. EnvelopeCodec.decode already rejects such a body, but
// the legacy-quoted unwrap below parses an outer JSON string literal first, and an escape of the *outer* literal turns
// into a raw lone code unit of the inner text, where no escape is left for the decoder to see. So the outer text is
// checked here, before it is unwrapped.

/**
 * True when `raw` (syntactically valid JSON text) holds a lone surrogate `\uXXXX` escape: a high surrogate
 * (D800-DBFF) not directly followed by a low-surrogate escape, or a low surrogate (DC00-DFFF) not directly preceded by a
 * high one. A valid pair (`😀`) is fine. An escaped backslash (`\\ud800`) is not an escape start.
 */
export function hasLoneSurrogateEscape(raw: string): boolean {
  let i = raw.indexOf("\\");
  while (i !== -1) {
    if (raw[i + 1] !== "u") {
      i = raw.indexOf("\\", i + 2);
      continue;
    }
    const unit = parseInt(raw.slice(i + 2, i + 6), 16);
    if (unit >= 0xd800 && unit <= 0xdbff) {
      if (raw[i + 6] !== "\\" || raw[i + 7] !== "u") return true;
      const low = parseInt(raw.slice(i + 8, i + 12), 16);
      if (!(low >= 0xdc00 && low <= 0xdfff)) return true;
      i = raw.indexOf("\\", i + 12);
    } else if (unit >= 0xdc00 && unit <= 0xdfff) {
      return true;
    } else {
      i = raw.indexOf("\\", i + 6);
    }
  }
  return false;
}

/**
 * True when `text` holds an unpaired UTF-16 surrogate code unit (not an escape: the code unit itself). A JSON-parsed
 * string can carry one (`"\ud800"` in a literal becomes the lone unit); it has no UTF-8 form, so encoding it to bytes
 * would silently turn it into U+FFFD. Not a core copy: `String.prototype.isWellFormed` needs Node 20, the package
 * supports Node 18.
 */
export function hasLoneSurrogateUnit(text: string): boolean {
  return /[\uD800-\uDBFF](?![\uDC00-\uDFFF])|(?<![\uD800-\uDBFF])[\uDC00-\uDFFF]/.test(text);
}
