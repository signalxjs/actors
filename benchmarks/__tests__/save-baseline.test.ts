// @vitest-environment node
/**
 * `--save-baseline` after a failed scenario (#530): the failed scenario has no
 * metrics, so writing the file would replace a good reference with one that
 * silently compares nothing. Driven through `main.ts` itself, with only the
 * measuring and the baseline's path stubbed.
 */
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import type { ScenarioResult } from '../src/types.ts';

const stub = vi.hoisted(() => ({ baseline: '', results: [] as unknown[] }));

vi.mock('../src/report.ts', async (original) => ({
    ...(await original<typeof import('../src/report.ts')>()),
    get BASELINE_PATH() {
        return stub.baseline;
    }
}));
vi.mock('../src/runner.ts', () => ({
    runSuite: async () => ({ results: stub.results, calibrationSamples: [1] })
}));
vi.mock('../src/scenarios/index.ts', () => ({
    ALL_SCENARIOS: [],
    selectScenarios: () => [{ name: 'stub' }]
}));

const ok = (name: string): ScenarioResult => ({ name, description: '', metrics: [] });
const failed = (name: string): ScenarioResult => ({ ...ok(name), error: 'boom' });

describe('--save-baseline', () => {
    const { argv, exitCode } = process;
    let dir: string;
    let saved: string;

    /** One CLI run; resolves to what it printed. */
    async function main(results: ScenarioResult[]): Promise<string> {
        stub.results = results;
        const log = vi.spyOn(console, 'log').mockImplementation(() => {});
        process.argv = ['node', 'main.ts', '--save-baseline', `--json=${saved}`];
        vi.resetModules();
        await import('../src/main.ts');
        return log.mock.calls.flat().join('\n');
    }

    beforeEach(() => {
        dir = mkdtempSync(join(tmpdir(), 'bench-baseline-'));
        stub.baseline = join(dir, 'local.json');
        saved = join(dir, 'result.json');
        process.exitCode = undefined;
    });
    afterEach(() => {
        process.argv = argv;
        process.exitCode = exitCode;
        vi.restoreAllMocks();
        rmSync(dir, { recursive: true, force: true });
    });

    it('keeps the existing baseline when a scenario failed, names it and exits 1', async () => {
        writeFileSync(stub.baseline, 'the good baseline');
        const output = await main([ok('a/fine'), failed('b/broken'), failed('c/broken')]);

        expect(readFileSync(stub.baseline, 'utf8')).toBe('the good baseline');
        expect(output).toMatch(/baseline NOT written.*b\/broken, c\/broken/);
        expect(output).not.toContain('a/fine,');
        expect(process.exitCode).toBe(1);
        // The run's own result is still there to look at.
        expect(JSON.parse(readFileSync(saved, 'utf8')).scenarios).toHaveLength(3);
    });

    it('does not create a baseline from a failed run either', async () => {
        await main([failed('b/broken')]);
        expect(existsSync(stub.baseline)).toBe(false);
    });

    it('replaces the baseline when every scenario passed', async () => {
        writeFileSync(stub.baseline, 'the old baseline');
        const output = await main([ok('a/fine')]);

        expect(JSON.parse(readFileSync(stub.baseline, 'utf8')).scenarios[0].name).toBe('a/fine');
        expect(output).toContain(`baseline → ${stub.baseline}`);
        expect(process.exitCode).toBeUndefined();
    });
});
