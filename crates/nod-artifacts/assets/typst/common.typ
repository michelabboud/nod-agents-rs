// Shared helpers for the nod-artifacts templates.
//
// Every value reaching these functions comes from `/data.json`. Strings are
// shown with `[#value]`, which displays them as text: nothing in the data is
// ever evaluated as Typst markup or code.

// One styled run: {text, bold, italic, strike, code, link}.
#let run(r) = {
  let body = if r.code { raw(r.text) } else { [#r.text] }
  if r.bold { body = strong(body) }
  if r.italic { body = emph(body) }
  if r.strike { body = strike(body) }
  if r.link != none { body = link(r.link, body) }
  body
}

// A list of runs, as produced from inline Markdown.
#let runs(items) = {
  for r in items { run(r) }
}

// Plain text or none.
#let maybe(value) = if value == none { none } else { [#value] }

// Lines of text, one per line.
#let lines(items) = {
  for (i, line) in items.enumerate() {
    if i > 0 { linebreak() }
    [#line]
  }
}
