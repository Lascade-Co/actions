import test from 'node:test';
import assert from 'node:assert/strict';
import { parseJsonc } from './jsonc.mjs';

test('parses comments and trailing commas, keeping strings', () => {
  assert.deepEqual(parseJsonc('{ // c\n "u": "https://example.com/*x*/", /* b */ "l": [1,2,], }'), { u: 'https://example.com/*x*/', l: [1, 2] });
  assert.deepEqual(parseJsonc('{"q":"a\\"//b"}'), { q: 'a"//b' });
  assert.deepEqual(parseJsonc('{"s":"a, ]", "t":",}", "l":[1, // c\n ]}'), { s: 'a, ]', t: ',}', l: [1] });
});

test('a leading byte order mark is ignored', () => {
  assert.deepEqual(parseJsonc('\uFEFF{"a":1}'), { a: 1 });
});

test('a parse error names the file and has none of its content', () => {
  for (const text of ['{"secret-ish":', '{"a": "secret-ish', '{"a":1 /* secret-ish']) {
    assert.throws(() => parseJsonc(text, 'package.json'), error => error.message === 'Invalid JSONC in package.json' && error.cause === undefined);
  }
});

test('a __proto__ key is refused at any depth, the string itself is not', () => {
  for (const text of ['{"__proto__":{}}', '{"a":[{"__proto__":1}]}', '{"\\u005f_proto__":1}']) {
    assert.throws(() => parseJsonc(text), { message: 'A "__proto__" key is not allowed in wrangler.jsonc' });
  }
  assert.deepEqual(parseJsonc('{"a":"__proto__"}'), { a: '__proto__' });
});
