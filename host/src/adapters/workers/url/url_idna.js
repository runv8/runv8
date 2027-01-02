(function (kit) {
  "use strict";
  const { codePointAt, floor, freeze, fromCodePoint, group, join, list, sort } = kit;
  const { bidi, ccc, compose, decompose, joining, mapping, mark } = group("urlIdnaData");

  // ASCII and Unicode code point definitions.
  const asciiLimit = 0x80;
  const unicodeLimit = 0x110000;
  const dot = 0x2e;
  const hyphen = 0x2d;
  const zwnj = 0x200c;
  const zwj = 0x200d;
  const virama = 9; // Unicode Canonical_Combining_Class=Virama.

  // Hangul decomposition and composition constants from Unicode Standard Annex 15.
  const syllableBase = 0xac00;
  const leadingBase = 0x1100;
  const vowelBase = 0x1161;
  const trailingBase = 0x11a7;
  const leadingCount = 19;
  const vowelCount = 21;
  const trailingCount = 28;
  const vowelTrailingCount = vowelCount * trailingCount;
  const syllableCount = leadingCount * vowelTrailingCount;

  function appendDecomposed(points, cp) {
    const syllable = cp - syllableBase;
    if (syllable >= 0 && syllable < syllableCount) {
      points[points.length] = leadingBase + floor(syllable / vowelTrailingCount);
      points[points.length] = vowelBase + floor((syllable % vowelTrailingCount) / trailingCount);
      const trailing = syllable % trailingCount;
      if (trailing !== 0) points[points.length] = trailingBase + trailing;
      return;
    }
    const parts = decompose(cp);
    if (parts === undefined) {
      points[points.length] = cp;
      return;
    }
    // Recursion depth is bounded by the canonical mappings in the Unicode data.
    for (let i = 0; i < parts.length;) {
      const part = codePointAt(parts, i);
      appendDecomposed(points, part);
      i += part > 0xffff ? 2 : 1;
    }
  }

  function composite(first, second) {
    const leading = first - leadingBase;
    const vowel = second - vowelBase;
    if (leading >= 0 && leading < leadingCount && vowel >= 0 && vowel < vowelCount) {
      return syllableBase + (leading * vowelCount + vowel) * trailingCount;
    }
    const syllable = first - syllableBase;
    const trailing = second - trailingBase;
    if (syllable >= 0 && syllable < syllableCount && syllable % trailingCount === 0 &&
        trailing > 0 && trailing < trailingCount) {
      return first + trailing;
    }
    return compose(first, second);
  }

  function reorder(points, start, end) {
    // Counting sort preserves order within each combining class even for a long run of marks.
    const positions = list();
    const ordered = list();
    for (let i = start; i < end; i++) {
      const cls = ccc(points[i]);
      positions[cls] = (positions[cls] ?? 0) + 1;
    }
    let offset = 0;
    for (let cls = 1; cls < positions.length; cls++) {
      const count = positions[cls];
      if (count === undefined) continue;
      positions[cls] = offset;
      offset += count;
    }
    for (let i = start; i < end; i++) {
      const cp = points[i];
      ordered[positions[ccc(cp)]++] = cp;
    }
    for (let i = start; i < end; i++) points[i] = ordered[i - start];
  }

  function normalize(label) {
    const points = list();
    for (let i = 0; i < label.length; i++) appendDecomposed(points, label[i]);

    let start = 0;
    let previousClass = 0;
    let unsorted = false;
    for (let i = 0; i <= points.length; i++) {
      const cls = i === points.length ? 0 : ccc(points[i]);
      if (cls === 0) {
        if (unsorted) reorder(points, start, i);
        start = i + 1;
        unsorted = false;
      } else if (cls < previousClass) {
        unsorted = true;
      }
      previousClass = cls;
    }

    let starter = -1;
    let length = 0;
    previousClass = 0;
    for (let i = 0; i < points.length; i++) {
      const cp = points[i];
      const cls = ccc(cp);
      if (starter >= 0 && (previousClass === 0 || previousClass < cls)) {
        const combined = composite(points[starter], cp);
        if (combined !== undefined) {
          points[starter] = combined;
          continue;
        }
      }
      if (cls === 0) starter = length;
      previousClass = cls;
      points[length++] = cp;
    }
    points.length = length;
    return points;
  }

  function isNFC(label) {
    const normalized = normalize(label);
    if (normalized.length !== label.length) return false;
    for (let i = 0; i < label.length; i++) {
      if (normalized[i] !== label[i]) return false;
    }
    return true;
  }

  // RFC 3492 parameters and digit assignments.
  const base = 36;
  const minThreshold = 1;
  const maxThreshold = 26;
  const skew = 38;
  const damp = 700;
  const initialBias = 72;
  const digits = "abcdefghijklmnopqrstuvwxyz0123456789";
  const ace = "xn--";

  function startsACE(label) {
    return label.length >= ace.length && label[0] === 0x78 && label[1] === 0x6e &&
      label[2] === hyphen && label[3] === hyphen;
  }

  function threshold(step, bias) {
    const value = step - bias;
    return value < minThreshold ? minThreshold : value > maxThreshold ? maxThreshold : value;
  }

  function adaptBias(delta, length, first) {
    delta = floor(delta / (first ? damp : 2));
    delta += floor(delta / length);
    let offset = 0;
    const scale = base - minThreshold;
    const limit = floor(scale * maxThreshold / 2);
    while (delta > limit) {
      delta = floor(delta / scale);
      offset += base;
    }
    return offset + floor((scale + 1) * delta / (delta + skew));
  }

  // A Fenwick tree counts occupied slots on encode and free slots on decode.
  // Tree ranks are one-based. The underlying array and label are zero-based.
  function stride(rank) {
    return (rank & -rank) >>> 0;
  }

  function changeSlot(tree, position, delta) {
    for (let rank = position + 1; rank <= tree.length; rank += stride(rank)) {
      tree[rank - 1] += delta;
    }
  }

  function countBefore(tree, position) {
    let count = 0;
    for (let rank = position; rank > 0; rank -= stride(rank)) count += tree[rank - 1];
    return count;
  }

  function findFreeSlot(tree, step, index) {
    let position = 0;
    while (step >= 1) {
      const next = position + step;
      if (next <= tree.length && tree[next - 1] <= index) {
        index -= tree[next - 1];
        position = next;
      }
      step /= 2;
    }
    return position;
  }

  function encodePunycode(label) {
    const parts = list();
    const pending = list();
    const tree = list();
    const length = label.length;
    for (let i = 0; i < length; i++) {
      const cp = label[i];
      const basic = cp < asciiLimit;
      tree[i] = basic ? 1 : 0;
      if (basic) parts[parts.length] = fromCodePoint(cp);
      // A Unicode scalar times an array length fits in a safe JS integer.
      else pending[pending.length] = cp * length + i;
    }
    for (let rank = 1; rank <= length; rank++) {
      const parent = rank + stride(rank);
      if (parent <= length) tree[parent - 1] += tree[rank - 1];
    }
    const basicCount = parts.length;
    if (basicCount > 0) parts[parts.length] = "-";

    // Visit non-basic points in scalar order and equal points in label order.
    sort(pending, (first, second) => first - second);
    let handled = basicCount;
    let cp = asciiLimit;
    let delta = 0;
    let previousRank = 0;
    let bias = initialBias;
    for (let i = 0; i < pending.length; i++) {
      const next = floor(pending[i] / length);
      const position = pending[i] % length;
      if (next !== cp) {
        // Finish the preceding pass and skip intervening scalar values.
        delta = (next - cp) * (handled + 1) - previousRank;
        cp = next;
        previousRank = 0;
      }
      const rank = countBefore(tree, position);
      delta += rank - previousRank;
      let digit = delta;
      for (let step = base;; step += base) {
        const t = threshold(step, bias);
        if (digit < t) break;
        parts[parts.length] = digits[t + (digit - t) % (base - t)];
        digit = floor((digit - t) / (base - t));
      }
      parts[parts.length] = digits[digit];
      bias = adaptBias(delta, handled + 1, handled === basicCount);
      delta = 0;
      handled++;
      previousRank = rank + 1;
      changeSlot(tree, position, 1);
    }
    return ace + join(parts, "");
  }

  function decodePunycode(label) {
    const start = ace.length;
    let delimiter = start;
    for (let i = start; i < label.length; i++) {
      if (label[i] >= asciiLimit) return null;
      if (label[i] === hyphen) delimiter = i;
    }
    const basicCount = delimiter - start;
    let cursor = basicCount === 0 ? start : delimiter + 1;
    let cp = asciiLimit;
    let index = 0;
    let bias = initialBias;
    const insertions = list();
    while (cursor < label.length) {
      const oldIndex = index;
      const slots = basicCount + insertions.length + 1;
      // Index values above this bound would advance beyond the Unicode scalar range.
      const limit = (unicodeLimit - cp) * slots - 1;
      let weight = 1;
      for (let step = base;; step += base) {
        if (cursor === label.length) return null;
        const unit = label[cursor++];
        let digit;
        if (unit >= 0x61 && unit <= 0x7a) digit = unit - 0x61;
        else if (unit >= 0x30 && unit <= 0x39) digit = unit - 0x30 + maxThreshold;
        else return null;
        index += digit * weight;
        if (index > limit) return null;
        const t = threshold(step, bias);
        if (digit < t) break;
        weight *= base - t;
        // Even if the next weight exceeds the bound, a final zero digit can be valid.
        if (weight > limit) weight = limit + 1;
      }
      bias = adaptBias(index - oldIndex, slots, insertions.length === 0);
      cp += floor(index / slots);
      if (cp >= 0xd800 && cp <= 0xdfff) return null;
      index %= slots;
      insertions[insertions.length] = cp * label.length + index;
      index++;
    }
    if (insertions.length === 0) return null;

    // An insertion's index is relative to the points that already existed then.
    // Undoing the insertions in reverse order gives its position among free slots.
    const points = list();
    const tree = list();
    const length = basicCount + insertions.length;
    for (let rank = 1; rank <= length; rank++) tree[rank - 1] = stride(rank);
    let step = 1;
    while (step * 2 <= length) step *= 2;
    for (let i = insertions.length - 1; i >= 0; i--) {
      const event = insertions[i];
      const position = findFreeSlot(tree, step, event % label.length);
      points[position] = floor(event / label.length);
      changeSlot(tree, position, -1);
    }
    let basic = start;
    for (let i = 0; i < length; i++) {
      if (points[i] === undefined) points[i] = label[basic++];
    }
    return points;
  }

  function validJoiner(label, position) {
    if (position > 0 && ccc(label[position - 1]) === virama) return true;
    if (label[position] === zwj) return false;
    // RFC 5892 ContextJ: left- or dual-joining, then right- or dual-joining.
    let left = position - 1;
    while (left >= 0 && joining(label[left]) === "T") left--;
    if (left < 0) return false;
    const before = joining(label[left]);
    if (before !== "L" && before !== "D") return false;
    let right = position + 1;
    while (right < label.length && joining(label[right]) === "T") right++;
    if (right === label.length) return false;
    const after = joining(label[right]);
    return after === "R" || after === "D";
  }

  const direction = freeze({
    __proto__: null,
    L: 1 << 0, R: 1 << 1, AL: 1 << 2, AN: 1 << 3, EN: 1 << 4, ES: 1 << 5,
    CS: 1 << 6, ET: 1 << 7, ON: 1 << 8, BN: 1 << 9, NSM: 1 << 10, other: 1 << 11,
  });
  const rtlStart = direction.R | direction.AL;
  const rtlDomain = rtlStart | direction.AN;
  const rtlEnd = rtlDomain | direction.EN;
  const ltrEnd = direction.L | direction.EN;
  const common = direction.ES | direction.CS | direction.ET | direction.ON | direction.BN | direction.NSM;

  function validBidi(first, last, seen) {
    // RFC 5893: the ending class excludes any trailing NSM.
    if (first & rtlStart) {
      return (last & rtlEnd) !== 0 && (seen & ~(rtlEnd | common)) === 0 &&
        ((seen & direction.AN) === 0 || (seen & direction.EN) === 0);
    }
    return first === direction.L && (last & ltrEnd) !== 0 && (seen & ~(ltrEnd | common)) === 0;
  }

  function toASCII(domain) {
    const labels = list();
    let input = list();
    let isBidiDomain = false;
    let bidiValid = true;

    function finishLabel() {
      if (input.length === 0) {
        labels[labels.length] = "";
        return true;
      }
      let label = normalize(input);
      if (startsACE(label)) {
        label = decodePunycode(label);
        if (label === null || startsACE(label) || !isNFC(label)) return false;
      }
      if (mark(label[0])) return false;

      let ascii = true;
      let first = 0;
      let last = 0;
      let seen = 0;
      for (let i = 0; i < label.length; i++) {
        const cp = label[i];
        // Decoded ACE labels are checked with the same status table without remapping.
        if (cp === dot || mapping(cp) !== undefined) return false;
        if ((cp === zwnj || cp === zwj) && !validJoiner(label, i)) return false;
        const dir = direction[bidi(cp)] ?? direction.other;
        if (i === 0) first = dir;
        if (dir !== direction.NSM) last = dir;
        seen |= dir;
        if (cp >= asciiLimit) ascii = false;
      }
      isBidiDomain ||= (seen & rtlDomain) !== 0;
      bidiValid &&= validBidi(first, last, seen);
      if (isBidiDomain && !bidiValid) return false;

      if (ascii) {
        const parts = list();
        for (let i = 0; i < label.length; i++) parts[i] = fromCodePoint(label[i]);
        labels[labels.length] = join(parts, "");
      } else {
        labels[labels.length] = encodePunycode(label);
      }
      input = list();
      return true;
    }

    function emit(cp) {
      // Full stop is an NFC boundary on both sides in the Unicode data.
      if (cp === dot) return finishLabel();
      input[input.length] = cp;
      return true;
    }

    for (let i = 0; i < domain.length;) {
      const cp = codePointAt(domain, i);
      i += cp > 0xffff ? 2 : 1;
      const replacement = mapping(cp);
      if (replacement === null) return null;
      if (replacement === undefined) {
        if (!emit(cp)) return null;
        continue;
      }
      for (let j = 0; j < replacement.length;) {
        const part = codePointAt(replacement, j);
        if (!emit(part)) return null;
        j += part > 0xffff ? 2 : 1;
      }
    }
    if (!finishLabel()) return null;
    return join(labels, ".");
  }

  return freeze({ __proto__: null, toASCII });
});
