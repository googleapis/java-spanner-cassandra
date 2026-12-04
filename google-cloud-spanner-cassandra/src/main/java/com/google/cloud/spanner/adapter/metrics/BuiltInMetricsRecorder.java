/*
Copyright 2025 Google LLC

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/
package com.google.cloud.spanner.adapter.metrics;

import com.google.api.core.InternalApi;
import com.google.api.gax.core.GaxProperties;
import com.google.common.annotations.VisibleForTesting;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.metrics.DoubleHistogram;
import io.opentelemetry.api.metrics.LongCounter;
import io.opentelemetry.api.metrics.Meter;
import io.opentelemetry.sdk.common.CompletableResultCode;
import io.opentelemetry.sdk.metrics.SdkMeterProvider;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import javax.annotation.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Implementation for recording built-in metrics. */
public final class BuiltInMetricsRecorder {

  static final long DEFAULT_SHUTDOWN_TIMEOUT_MILLIS = 2000L;
  private static final Logger LOG = LoggerFactory.getLogger(BuiltInMetricsRecorder.class);

  private final LongCounter operationCountRecorder;
  private final DoubleHistogram operationLatencyRecorder;
  private final Attributes defaultAttr;
  @Nullable private final SdkMeterProvider meterProvider;
  private final long shutdownTimeoutMillis;
  private final AtomicBoolean closed = new AtomicBoolean(false);

  /**
   * Creates the following instruments for the following metrics:
   *
   * <ul>
   *   <li>Operation Latency: Histogram
   *   <li>Operation Count: Counter
   * </ul>
   *
   * @param openTelemetry OpenTelemetry instance
   * @param defaultAttr Default attributes
   */
  public BuiltInMetricsRecorder(OpenTelemetry openTelemetry, Attributes defaultAttr) {
    this(openTelemetry, defaultAttr, null, DEFAULT_SHUTDOWN_TIMEOUT_MILLIS);
  }

  BuiltInMetricsRecorder(
      OpenTelemetry openTelemetry,
      Attributes defaultAttr,
      @Nullable SdkMeterProvider meterProvider,
      long shutdownTimeoutMillis) {
    Meter meter =
        openTelemetry
            .meterBuilder(BuiltInMetricsConstant.SPANNER_METER_NAME)
            .setInstrumentationVersion(GaxProperties.getLibraryVersion(getClass()))
            .build();

    this.operationLatencyRecorder =
        meter
            .histogramBuilder(
                BuiltInMetricsConstant.METER_NAME
                    + "/"
                    + BuiltInMetricsConstant.OPERATION_LATENCIES_NAME)
            .setDescription("Total time until final operation success or failure.")
            .setUnit("ms")
            .build();

    this.operationCountRecorder =
        meter
            .counterBuilder(
                BuiltInMetricsConstant.METER_NAME
                    + "/"
                    + BuiltInMetricsConstant.OPERATION_COUNT_NAME)
            .setDescription("Number of Operations")
            .setUnit("1")
            .build();
    this.defaultAttr = defaultAttr;
    this.meterProvider = meterProvider;
    this.shutdownTimeoutMillis = shutdownTimeoutMillis;
  }

  public void recordOperationLatency(double operationLatency) {
    operationLatencyRecorder.record(operationLatency, defaultAttr);
  }

  public void recordOperationCount(long count) {
    operationCountRecorder.add(count, defaultAttr);
  }

  /**
   * Idempotently flushes and shuts down the adapter-owned {@link SdkMeterProvider}, if any. The
   * configured shutdown timeout bounds waiting on the {@link CompletableResultCode} returned by
   * {@link SdkMeterProvider#shutdown()}; an in-flight {@code PeriodicMetricReader} export may still
   * block for OpenTelemetry's internal flush timeout before returning.
   */
  @InternalApi
  public void close() {
    if (meterProvider == null || !closed.compareAndSet(false, true)) {
      return;
    }
    try {
      CompletableResultCode result =
          meterProvider.shutdown().join(shutdownTimeoutMillis, TimeUnit.MILLISECONDS);
      if (!result.isSuccess()) {
        LOG.warn(
            "Timed out or failed while shutting down built-in metrics SdkMeterProvider within"
                + " {} ms.",
            shutdownTimeoutMillis);
      }
    } catch (RuntimeException e) {
      LOG.warn("Failed to shut down built-in metrics SdkMeterProvider: {}", e.getMessage(), e);
    }
  }

  @VisibleForTesting
  Attributes getDefaultAttributes() {
    return defaultAttr;
  }

  @VisibleForTesting
  @Nullable
  SdkMeterProvider getMeterProvider() {
    return meterProvider;
  }
}
