// @vitest-environment node
import { describe, expect, it } from 'vitest';
import { spawnable } from '../src/spawn.mjs';

describe('spawnable', () => {
    it('keeps the command and every argument of a .cmd shim', () => {
        // An explicit extension skips the PATH lookup, which costs seconds on
        // a Windows runner. The shape differs by platform — POSIX passes the
        // argv through, Windows escapes it into one `cmd.exe /d /s /c "…"`
        // string — so assert only what both must carry.
        const { command, args } = spawnable('tool.cmd', ['group', 'list']);
        const line = [command, ...args].join(' ');
        expect(line).toContain('tool.cmd');
        expect(line).toContain('group');
        expect(line).toContain('list');
    });
});
