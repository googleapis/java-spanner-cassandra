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
import static com.google.cloud.spanner.adapter.metrics.BuiltInMetricsConstant.CLIENT_NAME_KEY;
import static com.google.cloud.spanner.adapter.metrics.BuiltInMetricsConstant.CLIENT_UID_KEY;
import static com.google.cloud.spanner.adapter.metrics.BuiltInMetricsConstant.DATABASE_KEY;
import static com.google.cloud.spanner.adapter.metrics.BuiltInMetricsConstant.INSTANCE_CONFIG_ID_KEY;
import static com.google.cloud.spanner.adapter.metrics.BuiltInMetricsConstant.INSTANCE_ID_KEY;
import static com.google.cloud.spanner.adapter.metrics.BuiltInMetricsConstant.LOCATION_ID_KEY;
import static com.google.cloud.spanner.adapter.metrics.BuiltInMetricsConstant.METHOD_KEY;
import static com.google.cloud.spanner.adapter.metrics.BuiltInMetricsConstant.PROJECT_ID_KEY;
import static com.google.cloud.spanner.adapter.metrics.BuiltInMetricsConstant.STATUS_KEY;

import com.google.api.core.InternalApi;
import com.google.api.gax.core.FixedCredentialsProvider;
import com.google.api.gax.core.GaxProperties;
import com.google.auth.Credentials;
import com.google.auth.oauth2.GoogleCredentials;
import com.google.cloud.NoCredentials;
import com.google.cloud.monitoring.v3.MetricServiceSettings;
import com.google.cloud.monitoring.v3.stub.MetricServiceStubSettings;
import com.google.cloud.opentelemetry.metric.GoogleCloudMetricExporter;
import com.google.cloud.opentelemetry.metric.MetricConfiguration;
import com.google.cloud.opentelemetry.metric.MonitoredResourceDescription;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableSet;
import com.google.common.hash.HashFunction;
import com.google.common.hash.Hashing;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.common.AttributesBuilder;
import io.opentelemetry.contrib.gcp.resource.GCPResourceProvider;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.metrics.SdkMeterProvider;
import io.opentelemetry.sdk.metrics.SdkMeterProviderBuilder;
import io.opentelemetry.sdk.metrics.export.MetricExporter;
import io.opentelemetry.sdk.metrics.export.PeriodicMetricReader;
import io.opentelemetry.sdk.resources.Resource;
import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.lang.reflect.Method;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.UUID;
import java.util.function.Supplier;
import java.util.logging.Level;
import java.util.logging.Logger;
import javax.annotation.Nullable;

/** Collects and publishes current values to Google metrics exporter. */
public final class BuiltInMetricsProvider {

  @FunctionalInterface
  interface MetricExporterFactory {
    MetricExporter create(MetricConfiguration configuration);
  }

  public static BuiltInMetricsProvider INSTANCE = new BuiltInMetricsProvider();

  private static final Logger logger = Logger.getLogger(BuiltInMetricsProvider.class.getName());
  private static final ImmutableSet<String> MONITORED_RESOURCE_LABELS =
      ImmutableSet.of("project_id", "instance_id", "location", "instance_config", "client_hash");

  private static String taskId;

  private final MetricExporterFactory exporterFactory;
  private final Supplier<Attributes> gcpAttributesSupplier;
  private final long shutdownTimeoutMillis;
  private final Object gcpAttributesLock = new Object();

  private Attributes cachedGcpAttributes;
  private OpenTelemetry openTelemetry;

  private BuiltInMetricsProvider() {
    this(
        GoogleCloudMetricExporter::createWithConfiguration,
        () -> new GCPResourceProvider().getAttributes(),
        BuiltInMetricsRecorder.DEFAULT_SHUTDOWN_TIMEOUT_MILLIS);
  }

  @VisibleForTesting
  BuiltInMetricsProvider(
      MetricExporterFactory exporterFactory,
      Supplier<Attributes> gcpAttributesSupplier,
      long shutdownTimeoutMillis) {
    this.exporterFactory = exporterFactory;
    this.gcpAttributesSupplier = gcpAttributesSupplier;
    this.shutdownTimeoutMillis = shutdownTimeoutMillis;
  }

  /**
   * Creates a {@link BuiltInMetricsRecorder} backed by a dedicated per-adapter {@link
   * SdkMeterProvider} configured with the caller's credentials and resolved universe domain.
   *
   * <p>Each adapter receives a fresh {@code client_uid} and derived {@code client_hash} so parallel
   * adapters in the same JVM never collide on Cloud Monitoring time series. Returns a no-op
   * recorder if {@link NoCredentials} is supplied or {@link MetricServiceSettings} cannot be built.
   */
  @InternalApi
  public BuiltInMetricsRecorder createMetricsRecorder(
      String projectId,
      String instanceId,
      String databaseId,
      @Nullable Credentials credentials,
      @Nullable String universeDomain) {
    if (credentials instanceof NoCredentials) {
      logger.log(Level.WARNING, "Built-in metrics are disabled when NoCredentials is configured.");
      return createNoopRecorder();
    }

    final MetricServiceSettings metricServiceSettings;
    try {
      metricServiceSettings = buildMetricServiceSettings(credentials, universeDomain);
    } catch (IOException e) {
      logger.log(
          Level.WARNING,
          "Failed to initialize MetricServiceSettings for built-in metrics; disabling metrics.",
          e);
      return createNoopRecorder();
    }

    String clientUid = generateUniqueTaskValue();
    SdkMeterProvider sdkMeterProvider =
        buildSdkMeterProvider(projectId, instanceId, metricServiceSettings, clientUid);
    OpenTelemetry adapterOpenTelemetry =
        OpenTelemetrySdk.builder().setMeterProvider(sdkMeterProvider).build();
    Attributes defaultAttributes = createDefaultAttributes(databaseId, clientUid);
    return new BuiltInMetricsRecorder(
        adapterOpenTelemetry, defaultAttributes, sdkMeterProvider, shutdownTimeoutMillis);
  }

  /**
   * Legacy singleton factory retained for binary compatibility. Uses GAX {@link
   * MetricServiceSettings} (resolving {@code GOOGLE_CLOUD_UNIVERSE_DOMAIN} or defaulting to {@code
   * googleapis.com}) instead of a hardcoded endpoint.
   */
  public synchronized OpenTelemetry getOrCreateOpenTelemetry(String projectId, String instanceId) {
    if (this.openTelemetry != null) {
      return this.openTelemetry;
    }

    final MetricServiceSettings metricServiceSettings;
    try {
      metricServiceSettings = buildMetricServiceSettings(null, null);
    } catch (IOException e) {
      logger.log(
          Level.WARNING,
          "Failed to initialize MetricServiceSettings for legacy built-in metrics; returning"
              + " no-op OpenTelemetry.",
          e);
      return OpenTelemetry.noop();
    }

    // Seed with getDefaultTaskValue() so legacy createDefaultAttributes(databaseId) preserves
    // client_hash == generateClientHash(client_uid).
    SdkMeterProvider sdkMeterProvider =
        buildSdkMeterProvider(projectId, instanceId, metricServiceSettings, getDefaultTaskValue());
    this.openTelemetry = OpenTelemetrySdk.builder().setMeterProvider(sdkMeterProvider).build();
    Runtime.getRuntime().addShutdownHook(new Thread(sdkMeterProvider::close));
    return this.openTelemetry;
  }

  public Attributes createDefaultAttributes(String databaseId) {
    return createDefaultAttributes(databaseId, getDefaultTaskValue());
  }

  /**
   * Builds GAX {@link MetricServiceSettings} without hardcoding an endpoint so GAX derives {@code
   * monitoring.<universeDomain>:443} from {@code universeDomain}, {@code
   * GOOGLE_CLOUD_UNIVERSE_DOMAIN}, or {@code googleapis.com}.
   */
  @VisibleForTesting
  MetricServiceSettings buildMetricServiceSettings(
      @Nullable Credentials credentials, @Nullable String universeDomain) throws IOException {
    MetricServiceSettings.Builder settingsBuilder = MetricServiceSettings.newBuilder();
    if (universeDomain != null) {
      settingsBuilder.setUniverseDomain(universeDomain);
    }
    if (credentials != null) {
      Credentials scopedCredentials = credentials;
      if (credentials instanceof GoogleCredentials
          && ((GoogleCredentials) credentials).createScopedRequired()) {
        scopedCredentials =
            ((GoogleCredentials) credentials)
                .createScoped(MetricServiceStubSettings.getDefaultServiceScopes());
      }
      settingsBuilder.setCredentialsProvider(FixedCredentialsProvider.create(scopedCredentials));
    }
    // Bound CreateMetricDescriptor and CreateServiceTimeSeries to exporter-metrics's default
    // no-retry deadline when MetricConfiguration.getMetricServiceSettings() is supplied explicitly.
    settingsBuilder
        .createMetricDescriptorSettings()
        .setSimpleTimeoutNoRetriesDuration(MetricConfiguration.DEFAULT_DEADLINE);
    settingsBuilder
        .createServiceTimeSeriesSettings()
        .setSimpleTimeoutNoRetriesDuration(MetricConfiguration.DEFAULT_DEADLINE);
    return settingsBuilder.build();
  }

  private Attributes createResourceAttributes(
      String projectId, String instanceId, Attributes detectedAttributes, String clientUid) {
    AttributesBuilder attributesBuilder =
        Attributes.builder()
            .put(PROJECT_ID_KEY.getKey(), projectId)
            .put(INSTANCE_CONFIG_ID_KEY.getKey(), "unknown")
            .put(CLIENT_HASH_KEY.getKey(), generateClientHash(clientUid))
            .put(INSTANCE_ID_KEY.getKey(), instanceId)
            .put(LOCATION_ID_KEY.getKey(), detectClientLocation(detectedAttributes))
            .put("gcp.resource_type", BuiltInMetricsConstant.SPANNER_RESOURCE_TYPE);
    return attributesBuilder.build();
  }

  private Attributes createDefaultAttributes(String databaseId, String clientUid) {
    return Attributes.builder()
        .put(DATABASE_KEY.getKey(), databaseId)
        .put(
            CLIENT_NAME_KEY.getKey(),
            "spanner-cassandra-java/" + GaxProperties.getLibraryVersion(getClass()))
        .put(CLIENT_UID_KEY.getKey(), clientUid)
        .put(METHOD_KEY.getKey(), "Adapter.AdaptMessage")
        .put(STATUS_KEY.getKey(), "OK")
        .build();
  }

  private SdkMeterProvider buildSdkMeterProvider(
      String projectId,
      String instanceId,
      MetricServiceSettings metricServiceSettings,
      String clientUid) {
    MonitoredResourceDescription monitoredResourceDescription =
        new MonitoredResourceDescription(
            BuiltInMetricsConstant.SPANNER_RESOURCE_TYPE, MONITORED_RESOURCE_LABELS);

    // Pass MetricServiceSettings directly because MetricConfiguration lacks universeDomain
    // support and eagerly calls GoogleCredentials.getApplicationDefault() when credentials are
    // null.
    MetricConfiguration metricConfiguration =
        MetricConfiguration.builder()
            .setProjectId(projectId)
            .setMonitoredResourceDescription(monitoredResourceDescription)
            .setInstrumentationLibraryLabelsEnabled(false)
            .setMetricServiceSettings(metricServiceSettings)
            .setPrefix(BuiltInMetricsConstant.METER_NAME)
            .setUseServiceTimeSeries(true)
            .setResourceAttributesFilter(MetricConfiguration.NO_RESOURCE_ATTRIBUTES)
            .build();

    // Evaluate GCP attributes before creating the exporter and periodic reader so a detection
    // failure cannot leak a started PeriodicMetricReader daemon thread.
    Attributes gcpAttributes = getOrDetectGcpAttributes();
    MetricExporter metricExporter = exporterFactory.create(metricConfiguration);

    SdkMeterProviderBuilder sdkMeterProviderBuilder =
        SdkMeterProvider.builder()
            .registerMetricReader(
                PeriodicMetricReader.builder(metricExporter)
                    .setInterval(java.time.Duration.ofSeconds(60))
                    .build())
            .addResource(
                Resource.create(
                    createResourceAttributes(projectId, instanceId, gcpAttributes, clientUid)));

    BuiltInMetricsConstant.getAllViews().forEach(sdkMeterProviderBuilder::registerView);
    return sdkMeterProviderBuilder.build();
  }

  private Attributes getOrDetectGcpAttributes() {
    synchronized (gcpAttributesLock) {
      if (cachedGcpAttributes == null) {
        cachedGcpAttributes = gcpAttributesSupplier.get();
      }
      return cachedGcpAttributes;
    }
  }

  private static BuiltInMetricsRecorder createNoopRecorder() {
    return new BuiltInMetricsRecorder(OpenTelemetry.noop(), Attributes.empty());
  }

  /**
   * Generates a 6-digit zero-padded all lower case hexadecimal representation of hash of the
   * accounting group. The hash utilizes the 10 most significant bits of the value returned by
   * `Hashing.goodFastHash(64).hashBytes()`, so effectively the returned values are uniformly
   * distributed in the range [000000, 0003ff].
   *
   * <p>The primary purpose of this function is to generate a hash value for the `client_hash`
   * resource label using `client_uid` metric field. The range of values is chosen to be small
   * enough to keep the cardinality of the Resource targets under control. Note: If at later time
   * the range needs to be increased, it can be done by increasing the value of `kPrefixLength` to
   * up to 24 bits without changing the format of the returned value.
   *
   * @return Returns a 6-digit zero-padded all lower case hexadecimal representation of hash of the
   *     accounting group.
   */
  static String generateClientHash(String clientUid) {
    if (clientUid == null) {
      return "000000";
    }

    HashFunction hashFunction = Hashing.goodFastHash(64);
    Long hash = hashFunction.hashBytes(clientUid.getBytes()).asLong();
    // Don't change this value without reading above comment
    int kPrefixLength = 10;
    long shiftedValue = hash >>> (64 - kPrefixLength);
    return String.format("%06x", shiftedValue);
  }

  private static String detectClientLocation(Attributes detectedResourceAttributes) {
    // All platform except GKE uses "cloud.region" for region attribute.
    // GKE could either use "cloud.region" or "cloud.availability_zone" for region attribute.
    String region = detectedResourceAttributes.get(AttributeKey.stringKey("cloud.region"));
    String gkeZonalClusterLocation =
        detectedResourceAttributes.get(AttributeKey.stringKey("cloud.availability_zone"));
    if (region == null && gkeZonalClusterLocation != null) {
      region = gkeZonalClusterLocation;
    }
    return region == null ? "global" : region;
  }

  /**
   * Returns the JVM-wide cached {@code client_uid} value used by the legacy singleton methods
   * ({@link #getOrCreateOpenTelemetry} and {@link #createDefaultAttributes(String)}).
   *
   * @return A unique identifier string in the format UUID@PID@hostname
   */
  private static synchronized String getDefaultTaskValue() {
    if (taskId == null) {
      taskId = generateUniqueTaskValue();
    }
    return taskId;
  }

  private static String generateUniqueTaskValue() {
    String identifier = UUID.randomUUID().toString();
    String pid = getProcessId();
    try {
      String hostname = InetAddress.getLocalHost().getHostName();
      return identifier + "@" + pid + "@" + hostname;
    } catch (UnknownHostException e) {
      logger.log(Level.INFO, "Unable to get the hostname.", e);
      return identifier + "@" + pid + "@localhost";
    }
  }

  private static String getProcessId() {
    try {
      // Check if Java 9+ and ProcessHandle class is available
      Class<?> processHandleClass = Class.forName("java.lang.ProcessHandle");
      Method currentMethod = processHandleClass.getMethod("current");
      Object processHandleInstance = currentMethod.invoke(null);
      Method pidMethod = processHandleClass.getMethod("pid");
      long pid = (long) pidMethod.invoke(processHandleInstance);
      return Long.toString(pid);
    } catch (Exception e) {
      // Fallback to Java 8 method
      final String jvmName = ManagementFactory.getRuntimeMXBean().getName();
      if (jvmName != null && jvmName.contains("@")) {
        return jvmName.split("@")[0];
      } else {
        return "unknown";
      }
    }
  }
}
