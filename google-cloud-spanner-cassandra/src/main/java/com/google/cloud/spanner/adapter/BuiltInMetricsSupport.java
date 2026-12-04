/*
Copyright 2026 Google LLC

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

package com.google.cloud.spanner.adapter;

import com.google.api.gax.rpc.TransportChannelProvider;
import com.google.auth.Credentials;
import com.google.cloud.NoCredentials;
import com.google.cloud.spanner.adapter.SpannerCqlSessionBuilder.InstanceType;
import com.google.cloud.spanner.adapter.metrics.BuiltInMetricsProvider;
import com.google.cloud.spanner.adapter.metrics.BuiltInMetricsRecorder;
import com.google.common.base.Strings;
import com.google.spanner.adapter.v1.DatabaseName;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.common.Attributes;
import java.util.function.Function;
import javax.annotation.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Package-private helper owning the built-in metrics eligibility gate shared by {@link
 * SpannerCqlSessionBuilder} and {@link Launcher}.
 */
final class BuiltInMetricsSupport {

  static final String ENV_SPANNER_EMULATOR_HOST = "SPANNER_EMULATOR_HOST";
  private static final String DEFAULT_SPANNER_ENDPOINT = "spanner.googleapis.com:443";

  private static final Logger LOG = LoggerFactory.getLogger(BuiltInMetricsSupport.class);

  private BuiltInMetricsSupport() {}

  /**
   * Creates a {@link BuiltInMetricsRecorder} when built-in metrics are enabled and the adapter
   * targets the standard TLS Cloud Spanner endpoint; otherwise returns a no-op recorder (with a
   * warning log when metrics were requested).
   */
  static BuiltInMetricsRecorder createMetricsRecorder(
      BuiltInMetricsProvider provider,
      boolean enabled,
      DatabaseName databaseName,
      @Nullable Credentials credentials,
      @Nullable String spannerEndpoint,
      boolean usePlainText,
      InstanceType instanceType,
      @Nullable TransportChannelProvider channelProvider,
      Function<String, String> envProvider) {
    if (!enabled) {
      return createNoopRecorder();
    }
    if (usePlainText) {
      LOG.warn("Built-in metrics are disabled when usePlainText is enabled.");
      return createNoopRecorder();
    }
    if (instanceType == InstanceType.OMNI) {
      LOG.warn("Built-in metrics are disabled for Spanner Omni instances.");
      return createNoopRecorder();
    }
    if (credentials instanceof NoCredentials) {
      LOG.warn("Built-in metrics are disabled when NoCredentials is configured.");
      return createNoopRecorder();
    }
    if (channelProvider != null) {
      LOG.warn("Built-in metrics are disabled when a custom TransportChannelProvider is set.");
      return createNoopRecorder();
    }
    String emulatorHost = envProvider.apply(ENV_SPANNER_EMULATOR_HOST);
    if (!Strings.nullToEmpty(emulatorHost).trim().isEmpty()) {
      LOG.warn("Built-in metrics are disabled when {} is set.", ENV_SPANNER_EMULATOR_HOST);
      return createNoopRecorder();
    }
    if (spannerEndpoint != null && !spannerEndpoint.equalsIgnoreCase(DEFAULT_SPANNER_ENDPOINT)) {
      LOG.warn(
          "Built-in metrics are disabled for custom Spanner endpoint '{}' (expected default '{}').",
          spannerEndpoint,
          DEFAULT_SPANNER_ENDPOINT);
      return createNoopRecorder();
    }
    return provider.createMetricsRecorder(
        databaseName.getProject(),
        databaseName.getInstance(),
        databaseName.getDatabase(),
        credentials,
        null);
  }

  private static BuiltInMetricsRecorder createNoopRecorder() {
    return new BuiltInMetricsRecorder(OpenTelemetry.noop(), Attributes.empty());
  }
}
