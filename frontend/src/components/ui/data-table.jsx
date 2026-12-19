import { cn } from '@/lib/utils'

export function DataTable({ columns, rows, getRowKey, className }) {
  return (
    <div className={cn('overflow-x-auto', className)}>
      <table className="w-full text-left text-sm">
        <thead>
          <tr className="border-b border-[var(--border-color)] text-xs font-medium uppercase tracking-wider text-[var(--text-secondary)]">
            {columns.map((col) => (
              <th key={col.key} className="py-3 pr-4 whitespace-nowrap">
                {col.label}
              </th>
            ))}
          </tr>
        </thead>
        <tbody className="divide-y divide-[var(--border-color)]">
          {rows.map((row, idx) => (
            <tr
              key={getRowKey ? getRowKey(row, idx) : idx}
              className="transition-colors hover:bg-[var(--bg-page)]"
            >
              {columns.map((col) => (
                <td key={col.key} className="py-3.5 pr-4 align-top">
                  {col.render ? col.render(row) : row[col.key]}
                </td>
              ))}
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  )
}

