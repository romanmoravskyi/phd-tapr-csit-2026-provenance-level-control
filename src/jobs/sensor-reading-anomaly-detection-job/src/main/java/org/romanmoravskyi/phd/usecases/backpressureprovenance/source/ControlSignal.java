package org.romanmoravskyi.phd.usecases.backpressureprovenance.source;

/**
 * Which scraped quantity the controller thresholds on.
 *
 * <p>{@link #BACKPRESSURE} is the backpressure controller's actual control signal and the default.
 * {@link #BUSY} exists <b>only</b> to run variant 3 (busy-time controller on one node) of the sink-throttle
 * experiment: it is expected to miss a slow sink.
 *
 * <p>Why this variant exists. Flink does not measure busy time directly: it derives it as
 * {@code busyTime = 1000 − idleTime − backPressuredTime}. Under a downstream stall the monitored upstream
 * vertex blocks on output buffers, so {@code backPressuredTime → ~1000} and {@code busyTime → low}: a
 * busy-led controller reads the vertex as <b>cool</b> at the exact moment it must read <b>hot</b>. The two
 * signals are anti-correlated by construction in this scenario, and the variant shows it in the data.
 *
 * <p><b>The limit of this claim.</b> A properly built FLIP-271-style busy-led controller does not
 * watch one fixed vertex: it takes the <i>bottleneck's</i> load, and such a controller <i>would</i> catch a slow
 * sink, because blocking sink I/O surfaces as high busy time on the terminal task ({@code busyTime} is a
 * residual, so I/O wait masquerades as work there). What this variant shows is narrower: busy time <b>at a fixed
 * upstream observation point</b> cannot detect the stall, and busy time <b>anywhere</b> requires bottleneck
 * identification plus per-deployment threshold calibration, whereas backpressure is a single, cause-agnostic
 * probe. Run this variant with {@code control.probe.scope=single} so it is exactly that fixed-observation-point
 * controller.
 */
public enum ControlSignal {

    /** The backpressure ratio. The backpressure controller's signal. */
    BACKPRESSURE,

    /** The busy ratio. Variant 3 only: expected to miss a slow sink. */
    BUSY;

    /** Parses the {@code control.signal} config value. */
    public static ControlSignal parse(String value) {
        if (value == null) {
            return BACKPRESSURE;
        }
        return switch (value.trim().toLowerCase()) {
            case "backpressure", "bp" -> BACKPRESSURE;
            case "busy", "busytime" -> BUSY;
            default -> throw new IllegalArgumentException(
                    "control.signal must be 'backpressure' or 'busy', got: " + value);
        };
    }
}
