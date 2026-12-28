// wrangler.jsonc: comments, trailing commas and a BOM are allowed.
// The parser's own message quotes the file, so errors carry only its name.
export function parseJsonc(text, file = 'wrangler.jsonc') {
  const bare = text.replace(/^\uFEFF/, '')
    .replace(/("(?:\\.|[^"\\])*")|\/\/[^\r\n]*|\/\*[\s\S]*?\*\//g, (_, string) => string ?? ' ')
    .replace(/("(?:\\.|[^"\\])*")|,(?=\s*[}\]])/g, (_, string) => string ?? '');
  let forbidden = false;
  let result;
  try {
    result = JSON.parse(bare, (key, value) => {
      if (key === '__proto__') forbidden = true;
      return value;
    });
  } catch {
    throw new Error(`Invalid JSONC in ${file}`);
  }
  if (forbidden) throw new Error(`A "__proto__" key is not allowed in ${file}`);
  return result;
}
