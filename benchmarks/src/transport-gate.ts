/**
 * The TCP gate (#223, #522): a run labelled `TRANSPORT=tcp` on which any
 * link used HTTP is void.
 *
 * `tcpTransport` falls back to HTTP PER LINK for a peer that advertises no
 * tcp address, so a fleet mid-rollout yields a clean HTTP number wearing the
 * tcp label, and `INFRA_SHAPE` would compare it as tcp. Two numbers, because
 * each one misses a case the other catches:
 *
 * - `tcpHosts < hosts`: the chain is not installed on every host. The
 *   dispatcher counts a fallback once per peer and then caches the transport
 *   it chose, so a link that fell back BEFORE the run's first snapshot stays
 *   on HTTP without moving the counter below.
 * - `cluster/transportFallbacks > 0`: a link fell back during the run, on a
 *   fleet that looks fully installed.
 */

/** The parts of a `WsLoadResult` / `WfLoadResult` the gate reads. */
export interface TransportEvidence {
    hosts: number;
    /** Hosts reporting `tcp` in their transport chain. */
    tcpHosts: number;
    /** `cluster/transportFallbacks` is absent when it was not collected. */
    delta: Record<string, number | undefined>;
}

export interface GateVerdict {
    /** `false` voids the run; `true` is a run that stands with a warning. */
    valid: boolean;
    message: string;
}

/**
 * `TRANSPORT=tcp` as a whole knob, so `X_TRANSPORT=tcp` and `ORIGIN=tcp` are
 * not it. Not tied to the `knobs=` block: the shape is written by hand.
 */
const TCP_KNOB = /(?:^|[\s,]|\bknobs=)TRANSPORT=tcp(?=$|[\s,])/;

/** `null` when the run stands without comment: not a tcp shape, or a clean tcp run. */
export function transportGate(
    shape: string | undefined,
    { hosts, tcpHosts, delta }: TransportEvidence
): GateVerdict | null {
    if (!TCP_KNOB.test(shape ?? '')) return null;
    if (tcpHosts < hosts) {
        return {
            valid: false,
            message:
                `INFRA_SHAPE says TRANSPORT=tcp, but only ${tcpHosts} of ${hosts} hosts have the ` +
                'tcp transport, so part of the run went over HTTP. The run is void.'
        };
    }
    const fallbacks = delta['cluster/transportFallbacks'];
    if (fallbacks === undefined) {
        // A collection failure, not evidence of a fallback, so it does not
        // void the run. It must not pass silently either.
        return {
            valid: true,
            message:
                'INFRA_SHAPE says TRANSPORT=tcp, but the fallback count was not collected: a host ' +
                'was missing from a stats snapshot, or its image does not report the count. ' +
                `UNCHECKED whether a link used HTTP; ${tcpHosts} of ${hosts} hosts have the tcp transport.`
        };
    }
    if (fallbacks > 0) {
        return {
            valid: false,
            message:
                `INFRA_SHAPE says TRANSPORT=tcp, but ${fallbacks} link(s) fell back to HTTP ` +
                'during the run. The run is void.'
        };
    }
    return null;
}

/**
 * Apply the gate to a finished load: throws when the run is void, which fails
 * the scenario with no metrics, and warns when the fallbacks went unchecked.
 */
export function refuseHttpFallback<T extends TransportEvidence>(result: T): T {
    const verdict = transportGate(process.env.INFRA_SHAPE, result);
    if (verdict && !verdict.valid) throw new Error(verdict.message);
    if (verdict) console.log(`⚠ ${verdict.message}`);
    return result;
}
