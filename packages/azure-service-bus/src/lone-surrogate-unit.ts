/**
 * True when `text` holds an unpaired UTF-16 surrogate code unit (not an escape: the code unit itself). A JSON-parsed
 * string can carry one (`"\ud800"` in a literal becomes the lone unit); it has no UTF-8 form, so encoding it to bytes
 * would silently turn it into U+FFFD. `String.prototype.isWellFormed` needs Node 20, the package
 * supports Node 18.
 */
export function hasLoneSurrogateUnit(text: string): boolean {
  return /[\uD800-\uDBFF](?![\uDC00-\uDFFF])|(?<![\uD800-\uDBFF])[\uDC00-\uDFFF]/.test(text);
}
