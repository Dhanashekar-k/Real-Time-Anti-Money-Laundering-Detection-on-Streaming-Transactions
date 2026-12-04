import { formatIso } from "../lib";
import type { AuditOut } from "../types";

export function AuditTab({ audit }: { audit: AuditOut[] }) {
  if (audit.length === 0) return <p className="notice">No audit entries.</p>;
  const rows = [...audit].sort((a, b) => a.at.localeCompare(b.at));
  return (
    <table className="data">
      <thead>
        <tr>
          <th>Time (UTC)</th>
          <th>Actor</th>
          <th>Action</th>
        </tr>
      </thead>
      <tbody>
        {rows.map((a, i) => (
          <tr key={i}>
            <td className="mono">{formatIso(a.at)}</td>
            <td>{a.actor}</td>
            <td>{a.action}</td>
          </tr>
        ))}
      </tbody>
    </table>
  );
}
