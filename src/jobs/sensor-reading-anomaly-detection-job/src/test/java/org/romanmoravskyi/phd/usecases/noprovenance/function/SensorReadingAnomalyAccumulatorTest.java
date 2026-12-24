package org.romanmoravskyi.phd.usecases.noprovenance.function;

import org.romanmoravskyi.phd.common.model.SensorReadingRawData;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;

/**
 * Regression guard for the no-provenance detector divergence.
 *
 * <p>This job type once used a <b>dynamic</b> threshold ({@code BASE_THRESHOLD + stdDev}, Welford
 * variance) while the others used a fixed {@code 5.0}. Whether it found the anomalies then depended on
 * when they began inside a window: in the first four-way series of the second article
 * ({@code data/2026-07-16-fourway-30m}) two of the three 30-minute runs gave no alerts.
 *
 * <p><b>The mechanism.</b> Let {@code f} be the fraction
 * of the onset window's readings that are still normal, i.e. {@code f = (onset position)/60 s}. A
 * reading's deviation is ≈ {@code MAX·f} while {@code stdDev} ≈ {@code MAX·√(f(1−f))}, so the dynamic
 * threshold fired only for roughly {@code f > 0.5}, that is, only for a <b>LATE</b> onset (late onset
 * ⇒ most of the window still normal ⇒ large {@code f}). An <b>EARLY</b> onset was silent.
 *
 * <p>These tests pin the fixed-threshold behaviour that replaced it: the detector must fire from every
 * onset position inside the window, 1 to 59 s. An onset exactly at the start of a window gives no alert,
 * because all readings in it are equal; see README.md.
 * Reintroducing a variance term would fail {@link #firesFromEveryOnsetPosition}.
 */
public class SensorReadingAnomalyAccumulatorTest {

    private static final double MAX = Integer.MAX_VALUE;
    private static final double NORMAL = 10.0;

    /** 5000 sensors at 15k rec/s => one reading per sensor per 333 ms => 180 per 60 s window. */
    private static final int READINGS_PER_WINDOW = 180;

    /**
     * Replays one 60 s window for a single anomalous sensor: readings before {@code onsetSec} are
     * normal, the rest are {@code int.MaxValue}.
     */
    private static boolean onsetWindow(double onsetSec) {
        int normalCount = (int) Math.round(onsetSec / 60.0 * READINGS_PER_WINDOW);
        return window(i -> i < normalCount ? NORMAL : MAX);
    }

    private static boolean window(java.util.function.IntToDoubleFunction valueAt) {
        SensorReadingAnomalyAccumulator acc = new SensorReadingAnomalyAccumulator();
        for (int i = 0; i < READINGS_PER_WINDOW; i++) {
            acc.add(new SensorReadingRawData("sensor-1", (long) i, valueAt.applyAsDouble(i)));
        }
        return acc.getAggregatedResult().isAnomalyDetected();
    }

    /**
     * The three no-provenance reps of the 2026-07-16/17 four-way, with onset positions taken from the
     * load driver's own LOADDRIVER_START clock. With the dynamic threshold these
     * produced 0 / 0 / 1500 alerts; the fixed detector must flag all three.
     */
    @DataProvider(name = "observedReps")
    public static Object[][] observedReps() {
        return new Object[][]{
                {"rep 1", 10.76},   // f = 0.179 -> silent pre-fix
                {"rep 2", 5.90},    // f = 0.098 -> silent pre-fix
                {"rep 3", 59.45},   // f = 0.991 -> fired pre-fix (the only one that did)
        };
    }

    @Test(dataProvider = "observedReps")
    public void firesOnEveryObservedRepOnset(String rep, double onsetSec) {
        assertTrue(onsetWindow(onsetSec),
                rep + ": onset at " + onsetSec + "s (f=" + (onsetSec / 60.0) + ") must be detected. "
                        + "A failure here means the alignment-dependent dynamic threshold is back.");
    }

    /**
     * The core guard. The fixed threshold must fire from any onset position from 1 to 59 s; the dynamic one fired
     * from only 29 of these 59 (the f > 0.5 tail, earliest at 31 s / f = 0.517).
     */
    @Test
    public void firesFromEveryOnsetPosition() {
        for (int onsetSec = 1; onsetSec < 60; onsetSec++) {
            assertTrue(onsetWindow(onsetSec),
                    "onset at " + onsetSec + "s (f=" + (onsetSec / 60.0) + ") must be detected; "
                            + "the fixed threshold finds an onset anywhere inside the window");
        }
    }

    /** Pre-onset windows are entirely normal: nothing to flag. */
    @Test
    public void allNormalWindowIsSilent() {
        assertFalse(window(i -> NORMAL));
    }

    /**
     * Every window after the onset is entirely int.MaxValue, so average == value and the deviation is
     * 0. Such windows are silent at any threshold, and it is why the
     * fixed-threshold variants flag exactly 1500 (the onset window only) rather than 1500 per window.
     */
    @Test
    public void allAnomalousWindowIsSilent() {
        assertFalse(window(i -> MAX),
                "an all-int.MaxValue window has zero deviation from its own average");
    }

    /** The detector must key off deviation from the window average, not the raw magnitude. */
    @Test
    public void withinThresholdIsSilent() {
        assertFalse(window(i -> NORMAL + (i % 2 == 0 ? 1.0 : -1.0)));
    }
}
