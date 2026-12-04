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
 * Package-private helper owning single-point {@code universeDomain} resolution and the built-in
 * metrics eligibility gate shared by {@link SpannerCqlSessionBuilder} and {@link Launcher}.
 */
final class BuiltInMetricsSupport {

  static final String ENV_GOOGLE_CLOUD_UNIVERSE_DOMAIN = "GOOGLE_CLOUD_UNIVERSE_DOMAIN";
  static final String ENV_SPANNER_EMULATOR_HOST = "SPANNER_EMULATOR_HOST";
  static final String DEFAULT_UNIVERSE_DOMAIN = "googleapis.com";

  private static final Logger LOG = LoggerFactory.getLogger(BuiltInMetricsSupport.class);

  private BuiltInMetricsSupport() {}

  /**
   * Resolves the Cloud universe domain with precedence {@code explicit >
   * GOOGLE_CLOUD_UNIVERSE_DOMAIN > null}. Surrounding whitespace is trimmed; empty/blank values or
   * values containing internal whitespace fail closed with {@link IllegalArgumentException}.
   */
  @Nullable
  static String resolveUniverseDomain(
      @Nullable String explicitUniverseDomain, Function<String, String> envProvider) {
    String raw =
        explicitUniverseDomain != null
            ? explicitUniverseDomain
            : envProvider.apply(ENV_GOOGLE_CLOUD_UNIVERSE_DOMAIN);
    if (raw == null) {
      return null;
    }
    String trimmed = raw.trim();
    if (trimmed.isEmpty() || containsWhitespace(trimmed)) {
      throw new IllegalArgumentException("universeDomain must not be empty or contain whitespace.");
    }
    return trimmed;
  }

  /**
   * Creates a {@link BuiltInMetricsRecorder} when built-in metrics are enabled and the adapter
   * targets a standard TLS Cloud Spanner endpoint for the resolved universe; otherwise returns a
   * no-op recorder (with a warning log when metrics were requested).
   */
  static BuiltInMetricsRecorder createMetricsRecorder(
      BuiltInMetricsProvider provider,
      boolean enabled,
      DatabaseName databaseName,
      @Nullable Credentials credentials,
      @Nullable String spannerEndpoint,
      @Nullable String universeDomain,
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
    String effectiveUniverse = universeDomain != null ? universeDomain : DEFAULT_UNIVERSE_DOMAIN;
    String expectedEndpoint = "spanner." + effectiveUniverse + ":443";
    if (spannerEndpoint != null && !spannerEndpoint.equalsIgnoreCase(expectedEndpoint)) {
      LOG.warn(
          "Built-in metrics are disabled for custom Spanner endpoint '{}' (expected default '{}'"
              + " for universe '{}').",
          spannerEndpoint,
          expectedEndpoint,
          effectiveUniverse);
      return createNoopRecorder();
    }
    return provider.createMetricsRecorder(
        databaseName.getProject(),
        databaseName.getInstance(),
        databaseName.getDatabase(),
        credentials,
        universeDomain);
  }

  private static BuiltInMetricsRecorder createNoopRecorder() {
    return new BuiltInMetricsRecorder(OpenTelemetry.noop(), Attributes.empty());
  }

  private static boolean containsWhitespace(String value) {
    for (int i = 0; i < value.length(); i++) {
      if (Character.isWhitespace(value.charAt(i))) {
        return true;
      }
    }
    return false;
  }
}
