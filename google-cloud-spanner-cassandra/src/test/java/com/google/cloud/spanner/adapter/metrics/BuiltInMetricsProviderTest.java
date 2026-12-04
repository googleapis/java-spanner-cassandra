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

import static com.google.cloud.spanner.adapter.metrics.BuiltInMetricsConstant.CLIENT_HASH_KEY;
import static com.google.cloud.spanner.adapter.metrics.BuiltInMetricsConstant.CLIENT_UID_KEY;
import static com.google.cloud.spanner.adapter.metrics.BuiltInMetricsConstant.DATABASE_KEY;
import static com.google.cloud.spanner.adapter.metrics.BuiltInMetricsConstant.INSTANCE_ID_KEY;
import static com.google.cloud.spanner.adapter.metrics.BuiltInMetricsConstant.PROJECT_ID_KEY;
import static com.google.cloud.spanner.adapter.metrics.BuiltInMetricsProvider.generateClientHash;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.api.gax.core.FixedCredentialsProvider;
import com.google.api.gax.core.GoogleCredentialsProvider;
import com.google.auth.Credentials;
import com.google.auth.oauth2.AccessToken;
import com.google.auth.oauth2.GoogleCredentials;
import com.google.cloud.NoCredentials;
import com.google.cloud.monitoring.v3.MetricServiceSettings;
import com.google.cloud.monitoring.v3.stub.MetricServiceStubSettings;
import com.google.cloud.opentelemetry.metric.MetricConfiguration;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.common.CompletableResultCode;
import io.opentelemetry.sdk.metrics.InstrumentType;
import io.opentelemetry.sdk.metrics.data.AggregationTemporality;
import io.opentelemetry.sdk.metrics.data.MetricData;
import io.opentelemetry.sdk.metrics.export.MetricExporter;
import java.io.IOException;
import java.net.URI;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.Test;
import org.mockito.MockedStatic;

public class BuiltInMetricsProviderTest {
  @Test
  public void testGenerateClientHashWithSimpleUid() {
    verifyHash(generateClientHash("testClient"));
  }

  @Test
  public void testGenerateClientHashWithEmptyUid() {
    verifyHash(generateClientHash(""));
  }

  @Test
  public void testGenerateClientHashWithNullUid() {
    verifyHash(generateClientHash(null));
  }

  @Test
  public void testGenerateClientHashWithLongUid() {
    verifyHash(generateClientHash("aVeryLongUniqueClientIdentifierThatIsUnusuallyLong"));
  }

  @Test
  public void testGenerateClientHashWithSpecialCharacters() {
    verifyHash(generateClientHash("273d60f2-5604-42f1-b687-f5f1b975fd07@2316645@test#"));
  }

  @Test
  public void testBuildMetricServiceSettings_defaultGduUniverseAndLazyCredentials()
      throws Exception {
    MetricServiceSettings settings =
        BuiltInMetricsProvider.INSTANCE.buildMetricServiceSettings(null, null);

    assertEquals("monitoring.googleapis.com:443", settings.getEndpoint());
    assertEquals("googleapis.com", settings.getUniverseDomain());
    assertTrue(settings.getCredentialsProvider() instanceof GoogleCredentialsProvider);
    assertEquals(
        MetricConfiguration.DEFAULT_DEADLINE,
        settings.createMetricDescriptorSettings().getRetrySettings().getTotalTimeoutDuration());
    assertEquals(1, settings.createMetricDescriptorSettings().getRetrySettings().getMaxAttempts());
    assertEquals(
        MetricConfiguration.DEFAULT_DEADLINE,
        settings.createServiceTimeSeriesSettings().getRetrySettings().getTotalTimeoutDuration());
    assertEquals(1, settings.createServiceTimeSeriesSettings().getRetrySettings().getMaxAttempts());
  }

  @Test
  public void testBuildMetricServiceSettings_customUniverseDomainDerivesMonitoringEndpoint()
      throws Exception {
    MetricServiceSettings settings =
        BuiltInMetricsProvider.INSTANCE.buildMetricServiceSettings(null, "tpc.example.com");

    assertEquals("monitoring.tpc.example.com:443", settings.getEndpoint());
    assertEquals("tpc.example.com", settings.getUniverseDomain());
    assertTrue(settings.getCredentialsProvider() instanceof GoogleCredentialsProvider);
  }

  @Test
  public void testBuildMetricServiceSettings_propagatesAndScopesCallerCredentials()
      throws Exception {
    GoogleCredentials unscoped = mock(GoogleCredentials.class);
    GoogleCredentials scoped = mock(GoogleCredentials.class);
    when(unscoped.createScopedRequired()).thenReturn(true);
    when(unscoped.createScoped(MetricServiceStubSettings.getDefaultServiceScopes()))
        .thenReturn(scoped);

    MetricServiceSettings unscopedSettings =
        BuiltInMetricsProvider.INSTANCE.buildMetricServiceSettings(unscoped, "tpc.example.com");
    assertTrue(unscopedSettings.getCredentialsProvider() instanceof FixedCredentialsProvider);
    assertSame(scoped, unscopedSettings.getCredentialsProvider().getCredentials());
    verify(unscoped, times(1)).createScoped(MetricServiceStubSettings.getDefaultServiceScopes());
  }

  @Test
  public void testBuildMetricServiceSettings_preservesAlreadyScopedGoogleCredentials()
      throws Exception {
    GoogleCredentials alreadyScoped = mock(GoogleCredentials.class);
    when(alreadyScoped.createScopedRequired()).thenReturn(false);

    MetricServiceSettings scopedSettings =
        BuiltInMetricsProvider.INSTANCE.buildMetricServiceSettings(alreadyScoped, null);

    assertTrue(scopedSettings.getCredentialsProvider() instanceof FixedCredentialsProvider);
    assertSame(alreadyScoped, scopedSettings.getCredentialsProvider().getCredentials());
    verify(alreadyScoped, never())
        .createScoped(MetricServiceStubSettings.getDefaultServiceScopes());
  }

  @Test
  public void testBuildMetricServiceSettings_preservesCustomCredentials() throws Exception {
    Credentials customCreds = new StubCredentials();

    MetricServiceSettings customSettings =
        BuiltInMetricsProvider.INSTANCE.buildMetricServiceSettings(customCreds, null);

    assertTrue(customSettings.getCredentialsProvider() instanceof FixedCredentialsProvider);
    assertSame(customCreds, customSettings.getCredentialsProvider().getCredentials());
  }

  @Test
  public void testCreateMetricsRecorder_noCredentialsReturnsNoopRecorder() {
    BuiltInMetricsProvider provider =
        new BuiltInMetricsProvider(
            config -> {
              throw new AssertionError("Exporter factory must not be called for NoCredentials");
            },
            Attributes::empty,
            200L);

    try (MockedStatic<MetricServiceSettings> mockedSettings =
        mockStatic(MetricServiceSettings.class, CALLS_REAL_METHODS)) {
      BuiltInMetricsRecorder recorder =
          provider.createMetricsRecorder(
              "test-project", "test-instance", "test-db", NoCredentials.getInstance(), null);

      assertNotNull(recorder);
      assertNull(recorder.getMeterProvider());
      recorder.recordOperationCount(1L);
      recorder.recordOperationLatency(5.0);
      recorder.close();
      mockedSettings.verify(MetricServiceSettings::newBuilder, never());
    }
  }

  @Test
  public void testCreateMetricsRecorder_perAdapterIsolationAndIdempotentBoundedClose() {
    List<MetricConfiguration> capturedConfigs = new ArrayList<>();
    List<List<MetricData>> exportedByAdapter = new ArrayList<>();
    AtomicInteger shutdownCalls = new AtomicInteger(0);
    AtomicInteger gcpAttributeCalls = new AtomicInteger(0);
    BuiltInMetricsProvider provider =
        new BuiltInMetricsProvider(
            config -> {
              capturedConfigs.add(config);
              List<MetricData> sink = new CopyOnWriteArrayList<>();
              exportedByAdapter.add(sink);
              return new StubMetricExporter(shutdownCalls, false, sink);
            },
            () -> {
              gcpAttributeCalls.incrementAndGet();
              return Attributes.empty();
            },
            100L);
    assertEquals(0, gcpAttributeCalls.get());
    Credentials creds = GoogleCredentials.create(new AccessToken("test-token", null));

    BuiltInMetricsRecorder recorder1 =
        provider.createMetricsRecorder("project-1", "instance-1", "db-1", creds, "tpc.example.com");
    BuiltInMetricsRecorder recorder2 =
        provider.createMetricsRecorder("project-2", "instance-2", "db-2", creds, "tpc.example.com");

    try {
      assertEquals(1, gcpAttributeCalls.get());
      assertNotNull(recorder1.getMeterProvider());
      assertNotNull(recorder2.getMeterProvider());
      assertNotSame(recorder1.getMeterProvider(), recorder2.getMeterProvider());
      assertEquals(2, capturedConfigs.size());
      assertEquals("project-1", capturedConfigs.get(0).getProjectId());
      assertEquals("project-2", capturedConfigs.get(1).getProjectId());
      for (MetricConfiguration config : capturedConfigs) {
        assertNotNull(config.getMetricServiceSettings());
        assertEquals("tpc.example.com", config.getMetricServiceSettings().getUniverseDomain());
        assertEquals(
            "monitoring.tpc.example.com:443", config.getMetricServiceSettings().getEndpoint());
      }

      assertEquals("db-1", recorder1.getDefaultAttributes().get(DATABASE_KEY));
      assertEquals("db-2", recorder2.getDefaultAttributes().get(DATABASE_KEY));
      String uid1 = recorder1.getDefaultAttributes().get(CLIENT_UID_KEY);
      String uid2 = recorder2.getDefaultAttributes().get(CLIENT_UID_KEY);
      assertNotNull(uid1);
      assertNotNull(uid2);
      assertNotEquals(uid1, uid2);

      recorder1.recordOperationCount(1L);
      recorder1.getMeterProvider().forceFlush().join(5, TimeUnit.SECONDS);
      recorder2.recordOperationCount(1L);
      recorder2.getMeterProvider().forceFlush().join(5, TimeUnit.SECONDS);
      assertTrue(!exportedByAdapter.get(0).isEmpty());
      assertTrue(!exportedByAdapter.get(1).isEmpty());
      assertEquals(
          "project-1", exportedByAdapter.get(0).get(0).getResource().getAttribute(PROJECT_ID_KEY));
      assertEquals(
          "instance-1",
          exportedByAdapter.get(0).get(0).getResource().getAttribute(INSTANCE_ID_KEY));
      assertEquals(
          "project-2", exportedByAdapter.get(1).get(0).getResource().getAttribute(PROJECT_ID_KEY));
      assertEquals(
          "instance-2",
          exportedByAdapter.get(1).get(0).getResource().getAttribute(INSTANCE_ID_KEY));

      // Verify close() is idempotent.
      recorder1.close();
      recorder1.close();
      assertEquals(1, shutdownCalls.get());
    } finally {
      recorder1.close();
      recorder2.close();
    }
  }

  @Test
  public void testCreateMetricsRecorder_blockingExporterShutdownIsBounded() {
    AtomicInteger blockingShutdownCalls = new AtomicInteger(0);
    BuiltInMetricsProvider blockingProvider =
        new BuiltInMetricsProvider(
            config -> new StubMetricExporter(blockingShutdownCalls, true), Attributes::empty, 100L);
    BuiltInMetricsRecorder blockingRecorder =
        blockingProvider.createMetricsRecorder(
            "test-project",
            "test-instance",
            "test-db",
            GoogleCredentials.create(new AccessToken("test-token", null)),
            null);

    long startNanos = System.nanoTime();
    blockingRecorder.close();
    long elapsedMs = (System.nanoTime() - startNanos) / 1_000_000L;

    assertEquals(1, blockingShutdownCalls.get());
    assertTrue("Expected bounded close (<1500ms), got " + elapsedMs + "ms", elapsedMs < 1500L);
  }

  @Test
  public void testNoopRecorderCloseIsSafeNoop() {
    BuiltInMetricsRecorder noopRecorder =
        new BuiltInMetricsRecorder(OpenTelemetry.noop(), Attributes.empty());
    noopRecorder.close();
    assertNull(noopRecorder.getMeterProvider());
  }

  @Test
  public void testExportedResourceClientHashMatchesClientUid() {
    List<MetricData> exported = new CopyOnWriteArrayList<>();
    BuiltInMetricsProvider provider =
        new BuiltInMetricsProvider(
            config -> new CapturingMetricExporter(exported), Attributes::empty, 100L);

    OpenTelemetry legacy = provider.getOrCreateOpenTelemetry("test-project", "test-instance");
    Attributes legacyAttrs = provider.createDefaultAttributes("test-db");
    new BuiltInMetricsRecorder(legacy, legacyAttrs).recordOperationCount(1L);
    ((OpenTelemetrySdk) legacy).getSdkMeterProvider().forceFlush().join(5, TimeUnit.SECONDS);
    assertEquals(
        generateClientHash(legacyAttrs.get(CLIENT_UID_KEY)), lastExportedClientHash(exported));

    exported.clear();
    BuiltInMetricsRecorder recorder =
        provider.createMetricsRecorder(
            "test-project",
            "test-instance",
            "test-db",
            GoogleCredentials.create(new AccessToken("test-token", null)),
            null);
    try {
      recorder.recordOperationCount(1L);
      recorder.getMeterProvider().forceFlush().join(5, TimeUnit.SECONDS);
      assertEquals(
          generateClientHash(recorder.getDefaultAttributes().get(CLIENT_UID_KEY)),
          lastExportedClientHash(exported));
    } finally {
      recorder.close();
    }
  }

  @Test
  public void testLegacyGetOrCreateOpenTelemetry_cachesSingletonWithoutHardcodedEndpoint() {
    List<MetricConfiguration> capturedConfigs = new ArrayList<>();
    BuiltInMetricsProvider provider =
        new BuiltInMetricsProvider(
            config -> {
              capturedConfigs.add(config);
              return new StubMetricExporter(new AtomicInteger(0), false);
            },
            Attributes::empty,
            100L);

    OpenTelemetry first = provider.getOrCreateOpenTelemetry("test-project", "test-instance");
    OpenTelemetry second = provider.getOrCreateOpenTelemetry("test-project", "test-instance");
    assertSame(first, second);
    assertEquals(1, capturedConfigs.size());
    assertNotNull(capturedConfigs.get(0).getMetricServiceSettings());
    assertEquals(
        "monitoring.googleapis.com:443",
        capturedConfigs.get(0).getMetricServiceSettings().getEndpoint());
    assertEquals(
        "googleapis.com", capturedConfigs.get(0).getMetricServiceSettings().getUniverseDomain());
  }

  @Test
  public void testCreateMetricsRecorder_settingsIoExceptionReturnsNoopRecorder() throws Exception {
    MetricServiceSettings.Builder spyBuilder = spy(MetricServiceSettings.newBuilder());
    doThrow(new IOException("Simulated settings failure")).when(spyBuilder).build();

    BuiltInMetricsProvider failingProvider =
        new BuiltInMetricsProvider(
            config -> {
              throw new AssertionError("Exporter factory must not be called on settings failure");
            },
            Attributes::empty,
            100L);

    try (MockedStatic<MetricServiceSettings> mockedSettings =
        mockStatic(MetricServiceSettings.class, CALLS_REAL_METHODS)) {
      mockedSettings.when(MetricServiceSettings::newBuilder).thenReturn(spyBuilder);

      BuiltInMetricsRecorder fallbackRecorder =
          failingProvider.createMetricsRecorder(
              "test-project", "test-instance", "test-db", null, null);

      assertNotNull(fallbackRecorder);
      assertNull(fallbackRecorder.getMeterProvider());
      fallbackRecorder.close();
    }
  }

  @Test
  public void testLegacyGetOrCreateOpenTelemetry_settingsIoExceptionReturnsUncachedNoop()
      throws Exception {
    MetricServiceSettings.Builder spyBuilder = spy(MetricServiceSettings.newBuilder());
    doThrow(new IOException("Simulated settings failure")).when(spyBuilder).build();
    AtomicInteger settingsCalls = new AtomicInteger(0);

    BuiltInMetricsProvider failingProvider =
        new BuiltInMetricsProvider(
            config -> {
              throw new AssertionError("Exporter factory must not be called on settings failure");
            },
            Attributes::empty,
            100L);

    try (MockedStatic<MetricServiceSettings> mockedSettings =
        mockStatic(MetricServiceSettings.class, CALLS_REAL_METHODS)) {
      mockedSettings
          .when(MetricServiceSettings::newBuilder)
          .thenAnswer(
              invocation -> {
                settingsCalls.incrementAndGet();
                return spyBuilder;
              });

      assertSame(OpenTelemetry.noop(), failingProvider.getOrCreateOpenTelemetry("p", "i"));
      assertSame(OpenTelemetry.noop(), failingProvider.getOrCreateOpenTelemetry("p", "i"));
      assertEquals(2, settingsCalls.get());
      mockedSettings.verify(MetricServiceSettings::newBuilder, times(2));
    }
  }

  @Test
  public void testCreateMetricsRecorder_realInstanceBuildsAndClosesProvider() {
    Credentials explicitCreds = GoogleCredentials.create(new AccessToken("test-token", null));
    BuiltInMetricsRecorder recorder =
        BuiltInMetricsProvider.INSTANCE.createMetricsRecorder(
            "test-project", "test-instance", "test-db", explicitCreds, "tpc.example.com");
    try {
      assertNotNull(recorder);
      assertNotNull(recorder.getMeterProvider());
      assertNotNull(recorder.getDefaultAttributes().get(CLIENT_UID_KEY));
    } finally {
      long startNanos = System.nanoTime();
      recorder.close();
      long elapsedMs = (System.nanoTime() - startNanos) / 1_000_000L;
      assertTrue("Expected bounded close (<= 3000ms), got " + elapsedMs + "ms", elapsedMs <= 3000L);
    }
  }

  @Test
  public void testCreateMetricsRecorder_gcpAttributesFailureDoesNotCreateExporter() {
    BuiltInMetricsProvider provider =
        new BuiltInMetricsProvider(
            config -> {
              throw new AssertionError("Exporter must not be created if GCP detection fails");
            },
            () -> {
              throw new IllegalStateException("GCP detection failure");
            },
            100L);

    IllegalStateException thrown =
        assertThrows(
            IllegalStateException.class,
            () ->
                provider.createMetricsRecorder(
                    "test-project",
                    "test-instance",
                    "test-db",
                    GoogleCredentials.create(new AccessToken("test-token", null)),
                    null));
    assertEquals("GCP detection failure", thrown.getMessage());
  }

  private static String lastExportedClientHash(List<MetricData> exported) {
    assertTrue("Expected at least one exported metric", !exported.isEmpty());
    return exported.get(exported.size() - 1).getResource().getAttribute(CLIENT_HASH_KEY);
  }

  private void verifyHash(String hash) {
    // Check if the hash length is 6
    assertEquals(hash.length(), 6);
    // Check if the hash is in the range [000000, 0003ff]
    long hashValue = Long.parseLong(hash, 16); // Convert hash from hex to decimal
    assertTrue(hashValue >= 0 && hashValue <= 0x3FF);
  }

  private static final class CapturingMetricExporter implements MetricExporter {
    private final List<MetricData> sink;

    CapturingMetricExporter(List<MetricData> sink) {
      this.sink = sink;
    }

    @Override
    public CompletableResultCode export(Collection<MetricData> metrics) {
      sink.addAll(metrics);
      return CompletableResultCode.ofSuccess();
    }

    @Override
    public CompletableResultCode flush() {
      return CompletableResultCode.ofSuccess();
    }

    @Override
    public CompletableResultCode shutdown() {
      return CompletableResultCode.ofSuccess();
    }

    @Override
    public AggregationTemporality getAggregationTemporality(InstrumentType instrumentType) {
      return AggregationTemporality.CUMULATIVE;
    }
  }

  private static final class StubMetricExporter implements MetricExporter {
    private final AtomicInteger shutdownCalls;
    private final boolean blockShutdown;
    private final List<MetricData> sink;

    StubMetricExporter(AtomicInteger shutdownCalls, boolean blockShutdown) {
      this(shutdownCalls, blockShutdown, null);
    }

    StubMetricExporter(AtomicInteger shutdownCalls, boolean blockShutdown, List<MetricData> sink) {
      this.shutdownCalls = shutdownCalls;
      this.blockShutdown = blockShutdown;
      this.sink = sink;
    }

    @Override
    public CompletableResultCode export(Collection<MetricData> metrics) {
      if (sink != null) {
        sink.addAll(metrics);
      }
      return CompletableResultCode.ofSuccess();
    }

    @Override
    public CompletableResultCode flush() {
      return CompletableResultCode.ofSuccess();
    }

    @Override
    public CompletableResultCode shutdown() {
      shutdownCalls.incrementAndGet();
      return blockShutdown ? new CompletableResultCode() : CompletableResultCode.ofSuccess();
    }

    @Override
    public AggregationTemporality getAggregationTemporality(InstrumentType instrumentType) {
      return AggregationTemporality.CUMULATIVE;
    }
  }

  private static final class StubCredentials extends Credentials {
    @Override
    public String getAuthenticationType() {
      return "Stub";
    }

    @Override
    public Map<String, List<String>> getRequestMetadata(URI uri) {
      return Collections.emptyMap();
    }

    @Override
    public boolean hasRequestMetadata() {
      return false;
    }

    @Override
    public boolean hasRequestMetadataOnly() {
      return false;
    }

    @Override
    public void refresh() {}
  }
}
