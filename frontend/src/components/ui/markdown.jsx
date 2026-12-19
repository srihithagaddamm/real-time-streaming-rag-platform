import React from 'react'

function renderInline(text) {
  const parts = String(text).split(/(\*\*[^*]+\*\*|`[^`]+`)/g)
  return parts.map((part, idx) => {
    if (part.startsWith('**') && part.endsWith('**') && part.length > 4) {
      return (
        <strong key={idx} className="font-semibold text-[var(--text-primary)]">
          {part.slice(2, -2)}
        </strong>
      )
    }
    if (part.startsWith('`') && part.endsWith('`') && part.length > 2) {
      return (
        <code
          key={idx}
          className="rounded bg-[var(--bg-subtle)] px-1 py-0.5 font-mono text-xs text-[var(--text-primary)]"
        >
          {part.slice(1, -1)}
        </code>
      )
    }
    return <React.Fragment key={idx}>{part}</React.Fragment>
  })
}

function isTableSeparator(line) {
  return /^\s*\|?(\s*:?-{2,}:?\s*\|)+\s*:?-{2,}:?\s*\|?\s*$/.test(line)
}

function parseTableRow(line) {
  return line
    .trim()
    .replace(/^\|/, '')
    .replace(/\|$/, '')
    .split('|')
    .map((cell) => cell.trim())
}

export function MarkdownContent({ text }) {
  if (!text) return null
  const lines = String(text).split(/\r?\n/)
  const blocks = []
  let i = 0

  while (i < lines.length) {
    const line = lines[i]
    const trimmed = line.trim()

    if (!trimmed) {
      i += 1
      continue
    }

    // Markdown table block
    if (
      trimmed.includes('|') &&
      i + 1 < lines.length &&
      isTableSeparator(lines[i + 1])
    ) {
      const headers = parseTableRow(trimmed)
      i += 2
      const rows = []
      while (i < lines.length && lines[i].trim().includes('|')) {
        rows.push(parseTableRow(lines[i]))
        i += 1
      }
      blocks.push({ type: 'table', headers, rows })
      continue
    }

    // Section headings (standard two-section headings + Markdown # headings)
    if (
      trimmed === 'Source-Based Information' ||
      trimmed.startsWith('Additional AI Explanation')
    ) {
      blocks.push({ type: 'heading', text: trimmed })
      i += 1
      continue
    }
    const mdHeadingMatch = trimmed.match(/^#{1,4}\s+(.+)$/)
    if (mdHeadingMatch) {
      blocks.push({ type: 'heading', text: mdHeadingMatch[1].trim() })
      i += 1
      continue
    }

    // Collect paragraph lines
    const paraLines = []
    while (
      i < lines.length &&
      lines[i].trim() &&
      !(
        lines[i].trim().includes('|') &&
        i + 1 < lines.length &&
        isTableSeparator(lines[i + 1])
      ) &&
      lines[i].trim() !== 'Source-Based Information' &&
      !lines[i].trim().startsWith('Additional AI Explanation') &&
      !/^#{1,4}\s+/.test(lines[i].trim())
    ) {
      paraLines.push(lines[i].trim())
      i += 1
    }
    blocks.push({ type: 'paragraph', text: paraLines.join(' ') })
  }

  return (
    <div className="space-y-3 text-sm leading-relaxed text-[var(--text-primary)]">
      {blocks.map((block, idx) => {
        if (block.type === 'heading') {
          return (
            <h4
              key={idx}
              className="pt-1 text-xs font-semibold uppercase tracking-wider text-[var(--sage)]"
            >
              {block.text}
            </h4>
          )
        }
        if (block.type === 'table') {
          return (
            <div
              key={idx}
              className="overflow-x-auto rounded-lg border border-[var(--border-color)] bg-[var(--bg-card)]"
            >
              <table className="w-full border-collapse text-left text-xs">
                <thead>
                  <tr className="border-b border-[var(--border-color)] bg-[var(--bg-subtle)]">
                    {block.headers.map((h, hIdx) => (
                      <th
                        key={hIdx}
                        className="px-3 py-2 font-semibold text-[var(--text-primary)]"
                      >
                        {renderInline(h)}
                      </th>
                    ))}
                  </tr>
                </thead>
                <tbody>
                  {block.rows.map((r, rIdx) => (
                    <tr
                      key={rIdx}
                      className="border-b border-[var(--border-color)] last:border-b-0"
                    >
                      {r.map((cell, cIdx) => (
                        <td
                          key={cIdx}
                          className="px-3 py-2 text-[var(--text-secondary)]"
                        >
                          {renderInline(cell)}
                        </td>
                      ))}
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )
        }
        return (
          <p key={idx} className="leading-relaxed">
            {renderInline(block.text)}
          </p>
        )
      })}
    </div>
  )
}

