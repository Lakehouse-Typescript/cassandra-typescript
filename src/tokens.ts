const lexeme =
  /\s+|--[^\n]*|\/\/[^\n]*|\/\*[\s\S]*?\*\/|'(?:''|[^'])*'|"(?:""|[^"])*"|[\da-f]{8}-(?:[\da-f]{4}-){3}[\da-f]{12}|0x[\da-f]*|(?:\d+\.?\d*|\.\d+)(?:e[+-]?\d+)?|[a-z_]\w*|<=|>=|!=|./giy

export function tokenize(s: string) {
  const out: string[] = []
  for (const match of s.matchAll(lexeme)) {
    const x = match[0]
    if (!/^(?:\s|--|\/\/|\/\*)/.test(x))
      out.push(x[0] === "'" || x[0] === '"' ? x : x.toLowerCase())
  }
  return out
}
