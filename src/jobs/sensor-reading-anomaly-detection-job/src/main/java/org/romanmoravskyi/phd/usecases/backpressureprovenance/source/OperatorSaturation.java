package org.romanmoravskyi.phd.usecases.backpressureprovenance.source;

/**
 * A single saturation reading, as scraped from the Flink REST API.
 *
 * <p>{@code saturation} is the control signal of the backpressure controller, in {@code [0,1]}: the fraction of time the
 * operator is backpressured (blocked by a slower downstream). It is read either from the per-subtask
 * backpressure {@code ratio} or, on the fallback path, from {@code backPressuredTimeMsPerSecond / 1000}.
 * Both yield the same quantity, so the same {@code control.backpressure.*} thresholds apply.
 *
 * <p>Under {@link ProbeScope#NON_TERMINAL} several vertices are probed and the <b>maximum</b> saturation wins;
 * {@code vertexName} then names the vertex that produced it, so a run log says <i>where</i> the bottleneck was
 * seen from. It is diagnostic and may be {@code null}.
 *
 * <p>{@code busyRatio} and {@code idleRatio} may be {@link Double#NaN} when the REST endpoint does not expose
 * them. They are logged to help interpret a decision. {@code busyRatio} is the control signal only with
 * {@link ControlSignal#BUSY} (variant 3 of the sink-throttle experiment); {@code idleRatio} is never one. Flink
 * derives {@code busyTime = 1000 − idle − backPressured}, so under a downstream stall the probed vertex reads
 * <i>cool</i> on busy time at the moment it must read <i>hot</i>.
 */
public record OperatorSaturation(double saturation, double busyRatio, double idleRatio, String vertexName) {

    public OperatorSaturation(double saturation, double busyRatio, double idleRatio) {
        this(saturation, busyRatio, idleRatio, null);
    }

    public OperatorSaturation withVertexName(String name) {
        return new OperatorSaturation(saturation, busyRatio, idleRatio, name);
    }
}
