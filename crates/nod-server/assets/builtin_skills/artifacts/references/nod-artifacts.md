# nod-artifacts

`nod-artifacts` makes a file from a JSON spec. It is the first choice for every kind it lists; Python is the fallback.

## Commands

- `nod-artifacts kinds` lists every kind with its file extensions and a one-line summary.
- `nod-artifacts schema KIND` prints the JSON Schema of that kind's spec. Read it before writing a spec for a kind you have not used in this task: field names are exact and unknown fields are refused.
- `nod-artifacts make SPEC.json` makes the file. Write the spec under `.nod/`, for example `.nod/report.json`, so it does not clutter the folder.
- `nod-artifacts inspect FILE` reports what a file holds as JSON: PDF pages, title and text; spreadsheet sheets, sizes, formula counts and first rows; CSV rows and columns; Word paragraphs, tables, images and text; PowerPoint slides and their text; image format and size. `--preview 1,3-4` renders those PDF pages as PNG under `.nod/preview/` and names each file in the report.

Run every command from the folder the output belongs in. Paths in a spec are relative to the current folder and may not leave it.

## Spec

Every spec has `kind` and `output`; the rest depends on the kind.

```json
{
  "kind": "pdf",
  "output": "report.pdf",
  "title": "Quarterly report",
  "blocks": [
    { "type": "heading", "level": 1, "text": "Summary" },
    { "type": "paragraph", "text": "Revenue grew **12%**." },
    { "type": "list", "items": ["North", "South"] },
    { "type": "table", "header": ["Region", "Revenue"], "rows": [["North", "120"], ["South", "95"]] }
  ]
}
```

A document's `title` is printed at the top, so do not repeat it as the first heading. `pdf`, `docx`, `epub`, `markdown` and `html` share these document blocks: `heading`, `paragraph`, `list`, `table`, `image`, `quote`, `code`, `divider`, `page_break`, and `markdown`, which holds a whole Markdown text. Text in the other blocks accepts inline Markdown.

Which kind for which request:

- Report, letter or handout to print or forward: `pdf`; `template` for an invoice, certificate, letter or business card. Write money amounts and quantities as decimals of at most 12 places, rounded: `0.33`, not `0.3333333333333333`.
- Document the owner will edit: `docx`. Slides: `pptx`. Spreadsheet: `xlsx` (formulas, number formats, tables, native charts); plain data: `csv`.
- Page or dashboard to view on screen: `html` makes a static, script-free page. For an interactive page, follow [pages.md](pages.md) and write the HTML yourself.
- Chart picture: `chart`. Flowchart, sequence or other diagram from Mermaid text: `diagram`.
- Picture edits and collages: `image`. QR code: `qr`. Animation from pictures: `gif`.
- Calendar invite: `calendar`. Contact card: `contact`. E-mail draft: `email`. Map data: `geo`. Database: `sqlite`. E-book: `epub`. Notebook: `notebook`. RSS or Atom feed: `feed`. Captions: `subtitles`. Zip or tarball of workspace files: `archive`.

## Results and errors

Success prints `{"ok": true, "kind": ..., "output": ..., "bytes": ...}` on stdout. The file is written whole or not at all.

A failure prints one JSON object on stderr:

- Exit 2 means the spec, a path or a limit is wrong. `error` is `spec`, `path` or `limit`; `field` or `path` names the culprit and `message` says what is wrong. Fix the spec and run again.
- Exit 1 means making the file failed, for example an unreadable input picture. Read `message`, then fix the input or use the Python fallback.
- An output past the file-size limit is an exit-2 `limit` error like any other.
- An exit of 134, 137 or 152 with no JSON, or a message starting "memory allocation of", means the process hit its memory or CPU-time limit: the input was rejected as too large or malformed. Do not retry the same input; reduce it, or tell the owner.

## When to fall back to Python

Use Python when the kind is not listed, when the owner gives an existing Office file to edit (the tool makes new files, it does not edit Office files), when the schema has no field for what the owner asked for, or when `make` fails twice on a spec you have corrected. Say in the reply which one you used only if the owner asks.
