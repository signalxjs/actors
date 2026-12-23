// @vitest-environment node
/**
 * The TCP gate (#522): a `TRANSPORT=tcp` run on which a link used HTTP must
 * fail its scenario and record nothing. The decision is tested on its own,
 * and then through every `sockets/*` and `workflow/*` scenario with the load
 * drivers stubbed, since a gate no scenario calls is how it was lost before.
 */
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { runSuite } from '../src/runner.ts';
import { socketScenarios } from '../src/scenarios/sockets.ts';
import { workflowScenarios } from '../src/scenarios/workflow.ts';
import { transportGate } from '../src/transport-gate.ts';

const loads = vi.hoisted(() => ({ ws: vi.fn(), wf: vi.fn() }));
vi.mock('../../perf/aks/deploy/ws-load.mjs', () => ({ runWsLoad: loads.ws }));
vi.mock('../../perf/aks/deploy/wf-load.mjs', () => ({ runWfLoad: loads.wf }));
// The runner wants `--expose-gc`; nothing here is measured.
vi.mock('../src/memory.ts', () => ({ settleGc: async () => {}, observeGc: vi.fn() }));

const TCP = 'ws replicas=3 nodes=3 image=abc knobs=ENABLE_SOCKET=1,FETCH_CONNECTIONS=64,TRANSPORT=tcp';
const HTTP = 'ws replicas=3 nodes=3 image=abc knobs=ENABLE_SOCKET=1,FETCH_CONNECTIONS=64,TRANSPORT=http';

const fleet = (tcpHosts: number, fallbacks?: number) => ({
    hosts: 3,
    tcpHosts,
    delta: fallbacks === undefined ? {} : { 'cluster/transportFallbacks': fallbacks }
});

describe('transportGate', () => {
    it('voids a tcp run when a host lacks the tcp transport, whatever the count says', () => {
        for (const evidence of [fleet(2, 0), fleet(2), fleet(0, 0)]) {
            expect(transportGate(TCP, evidence)).toMatchObject({ valid: false });
        }
        expect(transportGate(TCP, fleet(2, 0))!.message).toContain('2 of 3 hosts');
    });

    it('voids a tcp run when a link fell back during it', () => {
        const verdict = transportGate(TCP, fleet(3, 2))!;
        expect(verdict.valid).toBe(false);
        expect(verdict.message).toContain('2 link(s) fell back to HTTP');
    });

    it('lets a tcp run stand without the count, and says it is unchecked', () => {
        const verdict = transportGate(TCP, fleet(3))!;
        expect(verdict.valid).toBe(true);
        expect(verdict.message).toContain('UNCHECKED');
    });

    it('has nothing to say about a clean tcp run', () => {
        expect(transportGate(TCP, fleet(3, 0))).toBeNull();
    });

    it('has nothing to say about a run that does not claim tcp', () => {
        for (const shape of [HTTP, 'ws replicas=3 nodes=3 image=abc', '', undefined]) {
            expect(transportGate(shape, fleet(0, 3))).toBeNull();
        }
    });

    it('reads TRANSPORT as a whole knob, anywhere in a hand-written shape', () => {
        for (const shape of ['x knobs=ORIGIN=tcp,X_TRANSPORT=tcp', 'x knobs=TRANSPORT=tcp2']) {
            expect(transportGate(shape, fleet(0, 3)), shape).toBeNull();
        }
        for (const shape of ['x knobs=TRANSPORT=tcp,A=1', 'x knobs=A=1, TRANSPORT=tcp', 'x TRANSPORT=tcp']) {
            expect(transportGate(shape, fleet(2, 0)), shape).toMatchObject({ valid: false });
        }
    });
});

/** One healthy rung, with the fields either family's metrics read. */
const row = {
    // sockets/*
    n: 1000,
    connected: 1000,
    connectFailures: 0,
    slowConnections: 100,
    latencyMs: null,
    // workflow/*
    offeredRate: 5,
    started: 300,
    startFailures: 0,
    startsDeferred: 0,
    completed: 300,
    failed: 0,
    compensated: 30,
    cancelled: 0,
    childRuns: 100,
    completedUnreported: 0,
    signalsSent: 100,
    stuck: { total: 0 },
    errors: { total: 0 }
};

describe.each([
    ['sockets', socketScenarios, loads.ws],
    ['workflow', workflowScenarios, loads.wf]
] as const)('%s scenarios', (_family, scenarios, load) => {
    let log: ReturnType<typeof vi.spyOn>;

    /** One pass of every scenario through the real runner. */
    async function run(shape: string, evidence: ReturnType<typeof fleet>) {
        vi.stubEnv('INFRA_SHAPE', shape);
        load.mockResolvedValue({ ...evidence, merged: [row], partial: false });
        const { results } = await runSuite(scenarios, {
            runs: 1,
            durationMs: 1,
            quick: true,
            gcProfile: false,
            warmup: false
        });
        expect(results.length).toBe(scenarios.length);
        return results;
    }

    beforeEach(() => {
        log = vi.spyOn(console, 'log').mockImplementation(() => {});
    });
    afterEach(() => {
        vi.unstubAllEnvs();
        vi.restoreAllMocks();
    });

    it.each([
        ['a host lacks tcp', fleet(2, 0), 'only 2 of 3 hosts'],
        ['a link fell back', fleet(3, 1), '1 link(s) fell back']
    ])('fail with no metrics on a tcp shape when %s', async (_what, evidence, message) => {
        for (const result of await run(TCP, evidence)) {
            expect(result.error, result.name).toContain(message);
            expect(result.metrics, result.name).toEqual([]);
        }
    });

    it('record a tcp run whose count is missing, and warn', async () => {
        for (const result of await run(TCP, fleet(3))) {
            expect(result.error, result.name).toBeUndefined();
        }
        expect(log).toHaveBeenCalledWith(expect.stringContaining('UNCHECKED'));
    });

    it.each([
        ['a clean tcp run', TCP, fleet(3, 0)],
        ['a plain HTTP run', HTTP, fleet(0, 0)]
    ])('record %s, silently', async (_what, shape, evidence) => {
        for (const result of await run(shape, evidence)) {
            expect(result.error, result.name).toBeUndefined();
            expect(result.metrics.length, result.name).toBeGreaterThan(0);
        }
        expect(log).not.toHaveBeenCalled();
    });
});
