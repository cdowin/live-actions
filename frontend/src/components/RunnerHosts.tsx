import { useEffect, useState } from 'react'
import { clsx } from 'clsx'
import { getPool } from '../api/client'
import { Card } from './Card'
import { formatSeconds } from '../utils/format'
import type { PoolContainer, PoolHost, PoolResponse } from '../api/types'

interface Props {
  ready: boolean
  repo: string
}

const POLL_MS = 5_000
const STALE_SECONDS = 30

function bytes(n: number): string {
  if (!n) return '0'
  const gib = n / 2 ** 30
  return gib >= 1 ? `${gib.toFixed(1)} GB` : `${Math.round(n / 2 ** 20)} MB`
}

/** Green under a minute, amber to two, red past two: the CI danger line. */
export function ageTone(seconds: number): string {
  if (seconds < 60) return 'text-emerald-400'
  if (seconds <= 120) return 'text-amber-400'
  return 'text-red-400'
}

function CapacityBar({ label, used, total, fmt }: {
  label: string
  used: number
  total: number
  fmt: (n: number) => string
}) {
  const pct = total > 0 ? (used / total) * 100 : 0
  const over = pct > 100
  return (
    <div>
      <div className="mb-1 flex justify-between text-xs">
        <span className="text-gray-500">{label} reserved</span>
        <span className={clsx('tabular-nums', over ? 'text-red-400 font-semibold' : 'text-gray-300')}>
          {fmt(used)} / {fmt(total)}{over && ' · over capacity'}
        </span>
      </div>
      <div className="h-2 overflow-hidden rounded-full bg-gray-800">
        <div
          className={clsx('h-full rounded-full', over ? 'bg-red-500' : pct > 75 ? 'bg-amber-400' : 'bg-emerald-400')}
          style={{ width: `${Math.min(pct, 100)}%` }}
        />
      </div>
    </div>
  )
}

function ContainerRow({ c, now }: { c: PoolContainer; now: number }) {
  const age = (now - Date.parse(c.started_at)) / 1000
  const cpuOfLimit = c.cpu_limit > 0 ? c.cpu_percent / c.cpu_limit : c.cpu_percent
  return (
    <tr className="border-t border-gray-800">
      <td className="py-2 pr-3 font-medium text-gray-200">{c.repo}</td>
      <td className="py-2 pr-3">
        <span className={clsx(
          'rounded-full px-2 py-0.5 text-[11px] font-medium',
          c.lane === 'default' ? 'bg-indigo-500/10 text-indigo-300' : 'bg-sky-500/10 text-sky-300',
        )}>
          {c.lane}
        </span>
      </td>
      <td className={clsx('py-2 pr-3 text-right tabular-nums', ageTone(age))}>{formatSeconds(age)}</td>
      <td className="py-2 pr-3 text-right tabular-nums text-gray-300">
        {Math.round(cpuOfLimit)}%<span className="text-gray-600"> of {c.cpu_limit} CPU</span>
      </td>
      <td className="py-2 text-right tabular-nums text-gray-300">
        {bytes(c.mem_used_bytes)}<span className="text-gray-600"> / {bytes(c.mem_limit_bytes)}</span>
      </td>
    </tr>
  )
}

function HostPanel({ host, now, repo }: { host: PoolHost; now: number; repo: string }) {
  const containers = repo ? host.containers.filter((c) => c.repo === repo) : host.containers
  return (
    <div className="rounded-xl border border-gray-800 bg-gray-900 p-4">
      <div className="mb-3 flex items-center justify-between">
        <div className="flex items-center gap-2">
          <span className={clsx('h-2 w-2 rounded-full', host.ok ? 'bg-emerald-400' : 'bg-red-400')} />
          <h2 className="text-sm font-semibold text-white">{host.name}</h2>
        </div>
        <span className="text-xs text-gray-500">
          {host.ok ? `${host.containers.length} job container${host.containers.length === 1 ? '' : 's'}` : 'unreachable'}
        </span>
      </div>

      {!host.ok ? (
        <p className="text-sm text-red-400">{host.error}</p>
      ) : (
        <>
          <div className="mb-4 grid gap-3 sm:grid-cols-2">
            <CapacityBar label="CPU" used={host.reserved_cpus} total={host.cpus} fmt={(n) => `${+n.toFixed(1)}`} />
            <CapacityBar label="Memory" used={host.reserved_mem_bytes} total={host.mem_bytes} fmt={bytes} />
          </div>

          {containers.length ? (
            <table className="w-full text-xs">
              <thead>
                <tr className="text-left text-[11px] uppercase tracking-wider text-gray-500">
                  <th className="pb-1 pr-3 font-medium">Repo</th>
                  <th className="pb-1 pr-3 font-medium">Lane</th>
                  <th className="pb-1 pr-3 text-right font-medium">Running</th>
                  <th className="pb-1 pr-3 text-right font-medium">CPU</th>
                  <th className="pb-1 text-right font-medium">Memory</th>
                </tr>
              </thead>
              <tbody>
                {containers.map((c) => <ContainerRow key={c.name} c={c} now={now} />)}
              </tbody>
            </table>
          ) : (
            <p className="py-2 text-sm text-gray-500">{repo ? `No ${repo} jobs here.` : 'Idle.'}</p>
          )}

          {host.dispatch.length > 0 && (
            <div className="mt-4 border-t border-gray-800 pt-3">
              <div className="mb-1 text-[11px] uppercase tracking-wider text-gray-500">Dispatch log</div>
              <pre className="whitespace-pre-wrap break-words font-mono text-[11px] leading-relaxed text-gray-400">
                {host.dispatch.join('\n')}
              </pre>
            </div>
          )}
        </>
      )}
    </div>
  )
}

export function RunnerHosts({ ready, repo }: Props) {
  const [data, setData] = useState<PoolResponse | null>(null)
  const [failed, setFailed] = useState(false)
  const [now, setNow] = useState(() => Date.now())
  const [fetchedAt, setFetchedAt] = useState(() => Date.now())

  useEffect(() => {
    if (!ready) return
    const load = () =>
      getPool()
        .then((d) => { setData(d); setFailed(false); setFetchedAt(Date.now()) })
        .catch(() => setFailed(true))
    load()
    const poll = setInterval(load, POLL_MS)
    const tick = setInterval(() => setNow(Date.now()), 1_000)
    return () => { clearInterval(poll); clearInterval(tick) }
  }, [ready])

  const repoName = repo ? repo.split('/').pop() ?? repo : ''

  if (!data) {
    return <p className="text-sm text-gray-500">{failed ? 'Could not reach the server.' : 'Loading…'}</p>
  }
  if (!data.enabled) {
    return (
      <div className="rounded-xl border border-gray-800 bg-gray-900 p-6 text-sm text-gray-400">
        The Runner Hosts page is off. Run <code className="text-gray-200">scripts/pool_collector.py</code> on a
        machine that can reach your self-hosted runner machines, mount its output folder into the server, and set{' '}
        <code className="text-gray-200">POOL_STATUS_PATH</code> to the snapshot file.
      </div>
    )
  }

  const age = data.age_seconds + (now - fetchedAt) / 1000
  const stale = !data.collected_at || age > STALE_SECONDS
  const up = data.hosts.filter((h) => h.ok)
  const jobs = up.reduce((n, h) => n + h.containers.length, 0)
  const cpus = up.reduce((n, h) => n + h.cpus, 0)
  const reservedCpus = up.reduce((n, h) => n + h.reserved_cpus, 0)
  const mem = up.reduce((n, h) => n + h.mem_bytes, 0)
  const reservedMem = up.reduce((n, h) => n + h.reserved_mem_bytes, 0)
  const longest = Math.max(0, ...up.flatMap((h) => h.containers.map((c) => (now - Date.parse(c.started_at)) / 1000)))

  return (
    <div className="space-y-6">
      {(data.error || failed || stale) && (
        <div className="rounded-lg border border-red-500/30 bg-red-500/10 px-4 py-2 text-sm text-red-300">
          {data.error ?? (failed ? 'Could not reach the server; showing the last snapshot.' :
            `Snapshot is ${formatSeconds(age)} old: is the pool collector still running?`)}
        </div>
      )}

      <div className="grid grid-cols-2 gap-4 lg:grid-cols-5">
        <Card label="Hosts up" value={`${up.length}/${data.hosts.length}`}
          accent={up.length === data.hosts.length ? 'emerald' : 'red'} />
        <Card label="Job containers" value={jobs} accent="blue" />
        <Card label="Longest running" value={jobs ? formatSeconds(longest) : '–'}
          accent={!jobs ? 'default' : longest < 60 ? 'emerald' : longest <= 120 ? 'amber' : 'red'} />
        <Card label="CPU reserved" value={`${+reservedCpus.toFixed(1)} / ${cpus}`}
          accent={reservedCpus > cpus ? 'red' : 'default'} />
        <Card label="Memory reserved" value={`${bytes(reservedMem)} / ${bytes(mem)}`}
          accent={reservedMem > mem ? 'red' : 'default'} />
      </div>

      <div className="grid gap-4 xl:grid-cols-2">
        {data.hosts.map((h) => <HostPanel key={h.name} host={h} now={now} repo={repoName} />)}
      </div>

      <p className={clsx('text-xs', stale ? 'text-red-400' : 'text-gray-600')}>
        Snapshot {formatSeconds(age)} old · refreshes every {POLL_MS / 1000}s
      </p>
    </div>
  )
}
