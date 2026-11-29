import { afterEach, describe, expect, it, vi } from 'vitest'
import { render, screen } from '@testing-library/react'
import { RunnerHosts, ageTone } from './RunnerHosts'
import type { PoolResponse } from '../api/types'

vi.mock('../api/client', () => ({ getPool: vi.fn() }))
import { getPool } from '../api/client'

const snapshot = (over: Partial<PoolResponse> = {}): PoolResponse => ({
  enabled: true,
  collected_at: new Date().toISOString(),
  age_seconds: 2,
  hosts: [{
    name: 'Intel', ok: true, cpus: 8, mem_bytes: 10 * 2 ** 30, reserved_cpus: 2, reserved_mem_bytes: 4 * 2 ** 30,
    containers: [{
      name: 'ci-job-loom-1', repo: 'loom', lane: 'default', started_at: new Date().toISOString(),
      cpu_percent: 150, mem_used_bytes: 2 ** 30, cpu_limit: 2, mem_limit_bytes: 4 * 2 ** 30,
    }],
    dispatch: ['loom: started ci-job-loom-1 (2 CPU, 4096 MB)'],
  }, { name: 'Apple Silicon', ok: false, error: 'ssh: connect timed out', cpus: 0, mem_bytes: 0,
    reserved_cpus: 0, reserved_mem_bytes: 0, containers: [], dispatch: [] }],
  ...over,
})

afterEach(() => vi.mocked(getPool).mockReset())

describe('ageTone', () => {
  it('marks the two-minute danger line', () => {
    expect(ageTone(30)).toBe('text-emerald-400')
    expect(ageTone(90)).toBe('text-amber-400')
    expect(ageTone(121)).toBe('text-red-400')
  })
})

describe('RunnerHosts', () => {
  it('shows each host, its jobs and an unreachable host', async () => {
    vi.mocked(getPool).mockResolvedValue(snapshot())
    render(<RunnerHosts ready repo="" />)
    expect(await screen.findByText('loom')).toBeInTheDocument()
    expect(screen.getByText('ssh: connect timed out')).toBeInTheDocument()
    expect(screen.getByText('1/2')).toBeInTheDocument()
  })

  it('explains how to turn the page on when the server has no snapshot path', async () => {
    vi.mocked(getPool).mockResolvedValue({ enabled: false, age_seconds: 0, hosts: [] })
    render(<RunnerHosts ready repo="" />)
    expect(await screen.findByText(/POOL_STATUS_PATH/)).toBeInTheDocument()
  })

  it('warns when the snapshot is stale', async () => {
    vi.mocked(getPool).mockResolvedValue(snapshot({ age_seconds: 95 }))
    render(<RunnerHosts ready repo="" />)
    expect(await screen.findByText(/is the pool collector still running/)).toBeInTheDocument()
  })

  it('filters jobs to the selected repository', async () => {
    vi.mocked(getPool).mockResolvedValue(snapshot())
    render(<RunnerHosts ready repo="cdowin/trail" />)
    expect(await screen.findByText('No trail jobs here.')).toBeInTheDocument()
  })
})
