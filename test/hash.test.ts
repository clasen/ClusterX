import assert from "node:assert/strict";
import test from "node:test";
import hash from "../hash.ts";

// Expected values produced by string-hash 1.1.3 for the same inputs.
const VECTORS: [string, number][] = [
    ["", 5381],

    ["127.0.0.1", 340519950],
    ["255.255.255.255", 2390231627],
    ["2001:0db8:85a3:0000:0000:8a2e:0370:7334", 1187506372],
    ["fe80:0000:0000:0000:0204:61ff:fe9d:f156", 1020714815],
    ["::ffff:192.168.0.10", 1213537765],
    ["::ffff:10.0.0.1", 3769314785],

    ["\u{1F600}", 5191800],
    ["\u{1F600} clef \u{1D11E}", 2160948894],
    ["\uD800", 159141],
    ["\uDC00", 158117],
    ["ñandú\u0301 éèêë 中文 한국어", 2973785067],

    ["a", 177604],
    ["a".repeat(31), 1724500708],
    ["a".repeat(32), 1073948421],
    ["a".repeat(4096), 260642053],
    ["x".repeat(100000), 3068712197],
    ["The quick brown fox jumps over the lazy dog", 854341450],
];

test("matches the upstream string-hash vectors", () => {
    for (const [input, expected] of VECTORS) {
        assert.equal(hash(input), expected, `hash(${JSON.stringify(input)})`);
    }
});

test("returns an unsigned 32-bit integer", () => {
    for (const [input] of VECTORS) {
        const value = hash(input);
        assert.ok(Number.isInteger(value), `integer for ${JSON.stringify(input)}`);
        assert.ok(value >= 0 && value <= 0xffffffff, `uint32 for ${JSON.stringify(input)}`);
    }
});

test("is deterministic", () => {
    for (const [input, expected] of VECTORS) {
        assert.equal(hash(input), expected);
        assert.equal(hash(input), expected);
    }
});

test("hashes UTF-16 code units, so unpaired surrogates stay distinct", () => {
    assert.notEqual(hash("\uD800"), hash("\uDC00"));
    assert.notEqual(hash("\uD800"), hash(""));
    assert.notEqual(hash("\u{1F600}"), hash("\uD83D"));
    assert.notEqual(hash("ab"), hash("ba"));
});
