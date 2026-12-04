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

package com.google.cloud.spanner.adapter;

import static com.google.common.truth.Truth.assertThat;
import static org.junit.Assert.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.google.cloud.spanner.adapter.configs.GlobalClientConfigs;
import com.google.cloud.spanner.adapter.configs.ListenerConfigs;
import com.google.cloud.spanner.adapter.configs.SpannerConfigs;
import com.google.cloud.spanner.adapter.configs.UserConfigs;
import com.google.cloud.spanner.adapter.metrics.BuiltInMetricsProvider;
import com.google.cloud.spanner.adapter.metrics.BuiltInMetricsRecorder;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.common.Attributes;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.net.InetAddress;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Captor;
import org.mockito.Mock;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import org.mockito.junit.MockitoJUnitRunner;

@RunWith(MockitoJUnitRunner.class)
public class LauncherTest {

  private static final String DEFAULT_DATABASE_URI = "projects/p/instances/i/databases/d";

  @Mock private Launcher.AdapterFactory mockAdapterFactory;
  @Mock private Adapter mockAdapter;
  @Mock private HealthCheckServer mockHealthCheckServer;
  @Mock private BuiltInMetricsProvider mockMetricsProvider;
  @Captor private ArgumentCaptor<Thread> shutdownHookCaptor;
  @Captor private ArgumentCaptor<AdapterOptions> adapterOptionsCaptor;

  private Launcher launcher;
  private PrintStream originalSystemOut;

  @Before
  public void setUp() throws IOException {
    lenient()
        .when(mockMetricsProvider.createMetricsRecorder(any(), any(), any(), any(), any()))
        .thenReturn(new BuiltInMetricsRecorder(OpenTelemetry.noop(), Attributes.empty()));
    launcher =
        new Launcher(
            mockAdapterFactory, mockMetricsProvider, Collections.<String, String>emptyMap()::get);
    when(mockAdapterFactory.createAdapter(any())).thenReturn(mockAdapter);
    when(mockAdapterFactory.createHealthCheckServer(any(), anyInt()))
        .thenReturn(mockHealthCheckServer);

    // Redirect System.out to avoid console output during test
    originalSystemOut = System.out;
    System.setOut(new PrintStream(new ByteArrayOutputStream()));
  }

  @After
  public void tearDown() {
    System.setOut(originalSystemOut);
  }

  @Test
  public void testRun_withMultipleListeners_startsMultipleAdapters() throws Exception {
    UserConfigs userConfigs =
        new UserConfigs(
            new GlobalClientConfigs("spanner.googleapis.com:443", true, "127.0.0.1:8080"),
            Arrays.asList(
                new ListenerConfigs(
                    "listener_1",
                    "127.0.0.1",
                    9042,
                    new SpannerConfigs("projects/p/instances/i/databases/d-1-config-test", 4, 5)),
                new ListenerConfigs(
                    "listener_2",
                    "0.0.0.0",
                    9043,
                    new SpannerConfigs(
                        "projects/p/instances/i/databases/d-2-config-test", 8, null))));
    LauncherConfig config = LauncherConfig.fromUserConfigs(userConfigs);

    launcher.run(config);

    verify(mockAdapterFactory, times(2)).createAdapter(adapterOptionsCaptor.capture());
    verify(mockAdapterFactory, times(1)).createHealthCheckServer(any(), eq(8080));
    verify(mockAdapter, times(2)).start();
    verify(mockHealthCheckServer).start();
    verify(mockHealthCheckServer).setReady(true);

    AdapterOptions options1 = adapterOptionsCaptor.getAllValues().get(0);
    assertThat(options1.getDatabaseUri())
        .isEqualTo("projects/p/instances/i/databases/d-1-config-test");
    assertThat(options1.getTcpPort()).isEqualTo(9042);
    assertThat(options1.getInetAddress()).isEqualTo(InetAddress.getByName("127.0.0.1"));
    assertThat(options1.getSpannerEndpoint()).isEqualTo("spanner.googleapis.com:443");
    assertThat(options1.usePlainText()).isFalse();
    assertThat(options1.getClientCertPath()).isNull();
    assertThat(options1.getClientKeyPath()).isNull();

    AdapterOptions options2 = adapterOptionsCaptor.getAllValues().get(1);
    assertThat(options2.getDatabaseUri())
        .isEqualTo("projects/p/instances/i/databases/d-2-config-test");
    assertThat(options2.getTcpPort()).isEqualTo(9043);
    assertThat(options2.getInetAddress()).isEqualTo(InetAddress.getByName("0.0.0.0"));
    assertThat(options2.getSpannerEndpoint()).isEqualTo("spanner.googleapis.com:443");
    assertThat(options2.usePlainText()).isFalse();
    assertThat(options2.getClientCertPath()).isNull();
    assertThat(options2.getClientKeyPath()).isNull();
  }

  @Test
  public void testRun_withSingleListener_startsAdapterWithOptions() throws Exception {
    Map<String, String> properties = new HashMap<>();
    properties.put("databaseUri", DEFAULT_DATABASE_URI);
    properties.put("host", "127.0.0.1");
    properties.put("port", "9042");
    properties.put("numGrpcChannels", "8");
    properties.put("maxCommitDelayMillis", "100");
    properties.put("enableBuiltInMetrics", "true");
    properties.put("healthCheckPort", "8080");
    LauncherConfig config = LauncherConfig.fromProperties(properties);

    launcher.run(config);

    verify(mockAdapterFactory, times(1)).createAdapter(adapterOptionsCaptor.capture());
    verify(mockAdapterFactory, times(1)).createHealthCheckServer(any(), eq(8080));
    verify(mockAdapter, times(1)).start();
    verify(mockHealthCheckServer).start();
    verify(mockHealthCheckServer).setReady(true);

    AdapterOptions options = adapterOptionsCaptor.getValue();
    assertThat(options.getDatabaseUri()).isEqualTo(DEFAULT_DATABASE_URI);
    assertThat(options.getTcpPort()).isEqualTo(9042);
    assertThat(options.getInetAddress()).isEqualTo(InetAddress.getByName("127.0.0.1"));
    assertThat(options.getNumGrpcChannels()).isEqualTo(8);
    assertThat(options.getMaxCommitDelay().get().toMillis()).isEqualTo(100);
    assertThat(options.getSpannerEndpoint()).isNull();
    assertThat(options.usePlainText()).isFalse();
  }

  @Test
  public void testRun_withUsePlainTextMode_startsAdapterWithOptions() throws Exception {
    Map<String, String> properties = new HashMap<>();
    properties.put("databaseUri", DEFAULT_DATABASE_URI);
    properties.put("host", "127.0.0.1");
    properties.put("port", "9042");
    properties.put("numGrpcChannels", "8");
    properties.put("maxCommitDelayMillis", "100");
    properties.put("enableBuiltInMetrics", "true");
    properties.put("healthCheckPort", "8080");
    properties.put("spannerEndpoint", "localhost:15000");
    properties.put("usePlainText", "true");
    LauncherConfig config = LauncherConfig.fromProperties(properties);

    launcher.run(config);

    verify(mockAdapterFactory, times(1)).createAdapter(adapterOptionsCaptor.capture());
    verify(mockAdapterFactory, times(1)).createHealthCheckServer(any(), eq(8080));
    verify(mockAdapter, times(1)).start();
    verify(mockHealthCheckServer).start();
    verify(mockHealthCheckServer).setReady(true);

    AdapterOptions options = adapterOptionsCaptor.getValue();
    assertThat(options.getDatabaseUri()).isEqualTo(DEFAULT_DATABASE_URI);
    assertThat(options.getTcpPort()).isEqualTo(9042);
    assertThat(options.getInetAddress()).isEqualTo(InetAddress.getByName("127.0.0.1"));
    assertThat(options.getNumGrpcChannels()).isEqualTo(8);
    assertThat(options.getMaxCommitDelay().get().toMillis()).isEqualTo(100);
    assertThat(options.getSpannerEndpoint()).isEqualTo("localhost:15000");
    assertThat(options.usePlainText()).isTrue();
    assertThat(options.getClientCertPath()).isNull();
    assertThat(options.getClientKeyPath()).isNull();
  }

  @Test
  public void testRun_withNoHealthCheckPort_noHealthCheckServerIsCreated() throws Exception {
    Map<String, String> properties = new HashMap<>();
    properties.put("databaseUri", DEFAULT_DATABASE_URI);
    LauncherConfig config = LauncherConfig.fromProperties(properties);

    launcher.run(config);

    verify(mockAdapterFactory, times(1)).createAdapter(any(AdapterOptions.class));
    verify(mockAdapter, times(1)).start();
    verify(mockAdapterFactory, never()).createHealthCheckServer(any(), anyInt());
    verify(mockHealthCheckServer, never()).start();
    verify(mockHealthCheckServer, never()).setReady(anyBoolean());
  }

  @Test
  public void testRun_whenAdapterStartFails_healthCheckIsNotReady() throws Exception {
    Map<String, String> properties = new HashMap<>();
    properties.put("databaseUri", DEFAULT_DATABASE_URI);
    properties.put("healthCheckPort", "8080");
    LauncherConfig config = LauncherConfig.fromProperties(properties);
    doThrow(new RuntimeException("Failed to start adapter")).when(mockAdapter).start();

    assertThrows(IllegalStateException.class, () -> launcher.run(config));
    verify(mockHealthCheckServer).start();
    verify(mockHealthCheckServer).setReady(false);
    // Verify that the shutdown logic was called to clean up.
    verify(mockHealthCheckServer, times(1)).stop();
    verify(mockAdapter, times(1)).stop();
  }

  @Test
  public void testShutdownHook_stopsAllInstances() throws Exception {
    Map<String, String> properties = new HashMap<>();
    properties.put("databaseUri", DEFAULT_DATABASE_URI);
    properties.put("healthCheckPort", "8080");
    LauncherConfig config = LauncherConfig.fromProperties(properties);

    launcher.run(config);
    launcher.shutdown();

    verify(mockAdapter, times(1)).stop();
    verify(mockHealthCheckServer, times(1)).stop();
  }

  @Test
  public void testRun_withUseClientCertMode_deprecatedButWorks() throws Exception {
    Map<String, String> properties = new HashMap<>();
    properties.put("databaseUri", DEFAULT_DATABASE_URI);
    properties.put("host", "127.0.0.1");
    properties.put("port", "9042");
    properties.put("numGrpcChannels", "8");
    properties.put("maxCommitDelayMillis", "100");
    properties.put("enableBuiltInMetrics", "true");
    properties.put("healthCheckPort", "8080");
    properties.put("experimentalHostEndpoint", "localhost:15000");
    properties.put("clientCertPath", "/path/to/client.crt");
    properties.put("clientKeyPath", "/path/to/client.key.pkcs8");
    LauncherConfig config = LauncherConfig.fromProperties(properties);

    launcher.run(config);

    verify(mockAdapterFactory, times(1)).createAdapter(adapterOptionsCaptor.capture());
    verify(mockAdapterFactory, times(1)).createHealthCheckServer(any(), eq(8080));
    verify(mockAdapter, times(1)).start();
    verify(mockHealthCheckServer).start();
    verify(mockHealthCheckServer).setReady(true);

    AdapterOptions options = adapterOptionsCaptor.getValue();
    assertThat(options.getDatabaseUri()).isEqualTo(DEFAULT_DATABASE_URI);
    assertThat(options.getTcpPort()).isEqualTo(9042);
    assertThat(options.getInetAddress()).isEqualTo(InetAddress.getByName("127.0.0.1"));
    assertThat(options.getNumGrpcChannels()).isEqualTo(8);
    assertThat(options.getMaxCommitDelay().get().toMillis()).isEqualTo(100);
    assertThat(options.usePlainText()).isFalse();
    assertThat(options.getSpannerEndpoint()).isEqualTo("localhost:15000");
    assertThat(options.getInstanceType()).isEqualTo(SpannerCqlSessionBuilder.InstanceType.OMNI);
    assertThat(options.getClientCertPath()).isEqualTo("/path/to/client.crt");
    assertThat(options.getClientKeyPath()).isEqualTo("/path/to/client.key.pkcs8");
  }

  @Test
  public void testRun_withUseClientCertMode_startsAdapterWithOptions() throws Exception {
    Map<String, String> properties = new HashMap<>();
    properties.put("databaseUri", DEFAULT_DATABASE_URI);
    properties.put("host", "127.0.0.1");
    properties.put("port", "9042");
    properties.put("numGrpcChannels", "8");
    properties.put("maxCommitDelayMillis", "100");
    properties.put("enableBuiltInMetrics", "true");
    properties.put("healthCheckPort", "8080");
    properties.put("spannerEndpoint", "localhost:15000");
    properties.put("instanceType", "omni");
    properties.put("clientCertPath", "/path/to/client.crt");
    properties.put("clientKeyPath", "/path/to/client.key.pkcs8");
    LauncherConfig config = LauncherConfig.fromProperties(properties);

    launcher.run(config);

    verify(mockAdapterFactory, times(1)).createAdapter(adapterOptionsCaptor.capture());
    verify(mockAdapterFactory, times(1)).createHealthCheckServer(any(), eq(8080));
    verify(mockAdapter, times(1)).start();
    verify(mockHealthCheckServer).start();
    verify(mockHealthCheckServer).setReady(true);

    AdapterOptions options = adapterOptionsCaptor.getValue();
    assertThat(options.getDatabaseUri()).isEqualTo(DEFAULT_DATABASE_URI);
    assertThat(options.getTcpPort()).isEqualTo(9042);
    assertThat(options.getInetAddress()).isEqualTo(InetAddress.getByName("127.0.0.1"));
    assertThat(options.getNumGrpcChannels()).isEqualTo(8);
    assertThat(options.getMaxCommitDelay().get().toMillis()).isEqualTo(100);
    assertThat(options.usePlainText()).isFalse();
    assertThat(options.getSpannerEndpoint()).isEqualTo("localhost:15000");
    assertThat(options.getInstanceType()).isEqualTo(SpannerCqlSessionBuilder.InstanceType.OMNI);
    assertThat(options.getClientCertPath()).isEqualTo("/path/to/client.crt");
    assertThat(options.getClientKeyPath()).isEqualTo("/path/to/client.key.pkcs8");
  }

  @Test
  public void testWarnIfNonLoopback_emitsWarningOnlyForNonLoopback() throws Exception {
    assertThat(Launcher.warnIfNonLoopback(null, "listener")).isTrue();
    assertThat(Launcher.warnIfNonLoopback(InetAddress.getByName("0.0.0.0"), "listener")).isTrue();
    assertThat(Launcher.warnIfNonLoopback(InetAddress.getByName("127.0.0.1"), "listener"))
        .isFalse();
    assertThat(Launcher.warnIfNonLoopback(InetAddress.getByName("::1"), "listener")).isFalse();
    assertThat(Launcher.warnIfNonLoopback(InetAddress.getLoopbackAddress(), "health check server"))
        .isFalse();

    Map<String, String> properties = new HashMap<>();
    properties.put("databaseUri", DEFAULT_DATABASE_URI);
    properties.put("host", "0.0.0.0");
    properties.put("healthCheckPort", "8080");
    LauncherConfig config = LauncherConfig.fromProperties(properties);

    launcher.run(config);
    verify(mockAdapterFactory, times(1)).createAdapter(adapterOptionsCaptor.capture());
    assertThat(adapterOptionsCaptor.getValue().getInetAddress())
        .isEqualTo(InetAddress.getByName("0.0.0.0"));
  }

  @Test
  public void testRun_withNonLoopbackHost_warnsForListenerAndHealthCheckServer() throws Exception {
    Map<String, String> properties = new HashMap<>();
    properties.put("databaseUri", DEFAULT_DATABASE_URI);
    properties.put("host", "0.0.0.0");
    properties.put("healthCheckPort", "8080");
    LauncherConfig config = LauncherConfig.fromProperties(properties);
    InetAddress wildcard = InetAddress.getByName("0.0.0.0");

    try (MockedStatic<Launcher> mockedLauncher =
        mockStatic(Launcher.class, Mockito.CALLS_REAL_METHODS)) {
      launcher.run(config);

      mockedLauncher.verify(() -> Launcher.warnIfNonLoopback(wildcard, "listener"));
      mockedLauncher.verify(() -> Launcher.warnIfNonLoopback(wildcard, "health check server"));
    }
  }

  @Test
  public void testRun_builtInMetricsEnabled_passesUniverseAndCreatesPerListenerRecorder()
      throws Exception {
    BuiltInMetricsProvider mockProvider = mock(BuiltInMetricsProvider.class);
    BuiltInMetricsRecorder recorder1 =
        new BuiltInMetricsRecorder(OpenTelemetry.noop(), Attributes.empty());
    BuiltInMetricsRecorder recorder2 =
        new BuiltInMetricsRecorder(OpenTelemetry.noop(), Attributes.empty());
    when(mockProvider.createMetricsRecorder(
            eq("p"), eq("i"), eq("d1"), isNull(), eq("tpc.example.com")))
        .thenReturn(recorder1);
    when(mockProvider.createMetricsRecorder(
            eq("p"), eq("i"), eq("d2"), isNull(), eq("tpc.example.com")))
        .thenReturn(recorder2);

    Launcher customLauncher =
        new Launcher(mockAdapterFactory, mockProvider, Collections.<String, String>emptyMap()::get);
    UserConfigs userConfigs =
        new UserConfigs(
            new GlobalClientConfigs(
                null, true, null, null, null, null, null, null, " tpc.example.com "),
            Arrays.asList(
                new ListenerConfigs(
                    "listener_1",
                    "127.0.0.1",
                    9042,
                    new SpannerConfigs("projects/p/instances/i/databases/d1", 4, null)),
                new ListenerConfigs(
                    "listener_2",
                    "127.0.0.1",
                    9043,
                    new SpannerConfigs("projects/p/instances/i/databases/d2", 4, null))));
    LauncherConfig config = LauncherConfig.fromUserConfigs(userConfigs);

    customLauncher.run(config);

    verify(mockAdapterFactory, times(2)).createAdapter(adapterOptionsCaptor.capture());
    verify(mockProvider, times(1))
        .createMetricsRecorder(eq("p"), eq("i"), eq("d1"), isNull(), eq("tpc.example.com"));
    verify(mockProvider, times(1))
        .createMetricsRecorder(eq("p"), eq("i"), eq("d2"), isNull(), eq("tpc.example.com"));

    AdapterOptions options1 = adapterOptionsCaptor.getAllValues().get(0);
    assertThat(options1.getSpannerEndpoint()).isNull();
    assertThat(options1.getUniverseDomain()).isEqualTo("tpc.example.com");
    assertThat(options1.getMetricsRecorder()).isSameInstanceAs(recorder1);

    AdapterOptions options2 = adapterOptionsCaptor.getAllValues().get(1);
    assertThat(options2.getSpannerEndpoint()).isNull();
    assertThat(options2.getUniverseDomain()).isEqualTo("tpc.example.com");
    assertThat(options2.getMetricsRecorder()).isSameInstanceAs(recorder2);
  }

  @Test
  public void testRun_builtInMetricsDisabledModes_neverCallsMetricsProvider() throws Exception {
    BuiltInMetricsProvider mockProvider = mock(BuiltInMetricsProvider.class);
    String plainTextYaml =
        getClass().getClassLoader().getResource("valid-useplaintext-config.yaml").getFile();
    Launcher plainTextLauncher =
        new Launcher(mockAdapterFactory, mockProvider, Collections.<String, String>emptyMap()::get);

    plainTextLauncher.run(
        LauncherConfigParser.parse(Collections.singletonMap("configFilePath", plainTextYaml)));

    verify(mockProvider, never()).createMetricsRecorder(any(), any(), any(), any(), any());
  }

  @Test
  public void testRun_omniMode_neverCallsMetricsProvider() throws Exception {
    BuiltInMetricsProvider mockProvider = mock(BuiltInMetricsProvider.class);
    Launcher customLauncher =
        new Launcher(mockAdapterFactory, mockProvider, Collections.<String, String>emptyMap()::get);
    Map<String, String> omniProps = new HashMap<>();
    omniProps.put("databaseUri", DEFAULT_DATABASE_URI);
    omniProps.put("enableBuiltInMetrics", "true");
    omniProps.put("spannerEndpoint", "localhost:15000");
    omniProps.put("instanceType", "omni");

    customLauncher.run(LauncherConfig.fromProperties(omniProps));

    verify(mockProvider, never()).createMetricsRecorder(any(), any(), any(), any(), any());
  }

  @Test
  public void testRun_experimentalHostMode_neverCallsMetricsProvider() throws Exception {
    BuiltInMetricsProvider mockProvider = mock(BuiltInMetricsProvider.class);
    Launcher customLauncher =
        new Launcher(mockAdapterFactory, mockProvider, Collections.<String, String>emptyMap()::get);
    Map<String, String> expProps = new HashMap<>();
    expProps.put("databaseUri", DEFAULT_DATABASE_URI);
    expProps.put("enableBuiltInMetrics", "true");
    expProps.put("experimentalHostEndpoint", "localhost:15000");

    customLauncher.run(LauncherConfig.fromProperties(expProps));

    verify(mockProvider, never()).createMetricsRecorder(any(), any(), any(), any(), any());
  }

  // This adapter does not currently read SPANNER_EMULATOR_HOST, so it still targets default
  // production Spanner and keeps built-in metrics enabled when that env var is set. If
  // SPANNER_EMULATOR_HOST support is ever added, disable built-in metrics for emulator connections.
  @Test
  public void testRun_ignoresSpannerEmulatorHostAndKeepsMetricsEnabled() throws Exception {
    BuiltInMetricsProvider mockProvider = mock(BuiltInMetricsProvider.class);
    when(mockProvider.createMetricsRecorder(any(), any(), any(), any(), any()))
        .thenReturn(new BuiltInMetricsRecorder(OpenTelemetry.noop(), Attributes.empty()));
    Launcher emulatorLauncher =
        new Launcher(
            mockAdapterFactory,
            mockProvider,
            Collections.singletonMap("SPANNER_EMULATOR_HOST", "localhost:9010")::get);
    Map<String, String> emuProps = new HashMap<>();
    emuProps.put("databaseUri", DEFAULT_DATABASE_URI);
    emuProps.put("enableBuiltInMetrics", "true");

    emulatorLauncher.run(LauncherConfig.fromProperties(emuProps));

    ArgumentCaptor<AdapterOptions> optionsCaptor = ArgumentCaptor.forClass(AdapterOptions.class);
    verify(mockAdapterFactory).createAdapter(optionsCaptor.capture());
    assertThat(optionsCaptor.getValue().getSpannerEndpoint()).isNull();
    verify(mockProvider, times(1))
        .createMetricsRecorder(eq("p"), eq("i"), eq("d"), isNull(), isNull());
  }

  @Test
  public void testRun_customSpannerEndpoint_neverCallsMetricsProvider() throws Exception {
    BuiltInMetricsProvider mockProvider = mock(BuiltInMetricsProvider.class);
    Launcher customLauncher =
        new Launcher(mockAdapterFactory, mockProvider, Collections.<String, String>emptyMap()::get);
    Map<String, String> customProps = new HashMap<>();
    customProps.put("databaseUri", DEFAULT_DATABASE_URI);
    customProps.put("enableBuiltInMetrics", "true");
    customProps.put("spannerEndpoint", "staging-spanner.sandbox.googleapis.com:443");

    customLauncher.run(LauncherConfig.fromProperties(customProps));

    verify(mockProvider, never()).createMetricsRecorder(any(), any(), any(), any(), any());
  }

  @Test
  public void
      testRun_partialListenerFailure_closesFailedRecorderStopsOtherListenersAndPreservesError()
          throws Exception {
    BuiltInMetricsProvider mockProvider = mock(BuiltInMetricsProvider.class);
    BuiltInMetricsRecorder failingRecorder = mock(BuiltInMetricsRecorder.class);
    BuiltInMetricsRecorder healthyRecorder = mock(BuiltInMetricsRecorder.class);
    when(mockProvider.createMetricsRecorder(eq("p"), eq("i"), eq("d1"), isNull(), isNull()))
        .thenReturn(failingRecorder);
    when(mockProvider.createMetricsRecorder(eq("p"), eq("i"), eq("d2"), isNull(), isNull()))
        .thenReturn(healthyRecorder);

    Adapter failingAdapter = mock(Adapter.class);
    Adapter healthyAdapter = mock(Adapter.class);
    doThrow(new RuntimeException("listener1 start failed")).when(failingAdapter).start();
    doThrow(new IllegalStateException("Adapter was never started!")).when(failingAdapter).stop();
    when(mockAdapterFactory.createAdapter(any())).thenReturn(failingAdapter, healthyAdapter);

    Launcher customLauncher =
        new Launcher(mockAdapterFactory, mockProvider, Collections.<String, String>emptyMap()::get);
    UserConfigs userConfigs =
        new UserConfigs(
            new GlobalClientConfigs(null, true, null),
            Arrays.asList(
                new ListenerConfigs(
                    "listener_1",
                    "127.0.0.1",
                    9042,
                    new SpannerConfigs("projects/p/instances/i/databases/d1", 4, null)),
                new ListenerConfigs(
                    "listener_2",
                    "127.0.0.1",
                    9043,
                    new SpannerConfigs("projects/p/instances/i/databases/d2", 4, null))));

    IllegalStateException thrown =
        assertThrows(
            IllegalStateException.class,
            () -> customLauncher.run(LauncherConfig.fromUserConfigs(userConfigs)));

    assertThat(thrown.getMessage()).contains("One or more adapters failed to start");
    verify(failingRecorder, times(1)).close();
    verify(healthyAdapter, times(1)).stop();
  }

  @Test
  public void testRun_publicConstructor_wiresDefaultsAndStartsAdapter() throws Exception {
    Launcher defaultLauncher = new Launcher(mockAdapterFactory);
    Map<String, String> properties = new HashMap<>();
    properties.put("databaseUri", DEFAULT_DATABASE_URI);

    defaultLauncher.run(LauncherConfig.fromProperties(properties));

    verify(mockAdapterFactory, times(1)).createAdapter(adapterOptionsCaptor.capture());
    verify(mockAdapter, times(1)).start();
    assertThat(adapterOptionsCaptor.getValue().getMetricsRecorder()).isNotNull();
    assertThat(adapterOptionsCaptor.getValue().getSpannerEndpoint()).isNull();
  }

  @Test
  public void testRun_universeDomainFromProperties_routesAdapterAndMetrics() throws Exception {
    BuiltInMetricsProvider mockProvider = mock(BuiltInMetricsProvider.class);
    BuiltInMetricsRecorder stubRecorder =
        new BuiltInMetricsRecorder(OpenTelemetry.noop(), Attributes.empty());
    when(mockProvider.createMetricsRecorder(
            eq("p"), eq("i"), eq("d"), isNull(), eq("tpc.example.com")))
        .thenReturn(stubRecorder);
    Launcher customLauncher =
        new Launcher(mockAdapterFactory, mockProvider, Collections.<String, String>emptyMap()::get);
    Map<String, String> properties = new HashMap<>();
    properties.put("databaseUri", DEFAULT_DATABASE_URI);
    properties.put("enableBuiltInMetrics", "true");
    properties.put("universeDomain", " tpc.example.com ");

    customLauncher.run(LauncherConfig.fromProperties(properties));

    verify(mockAdapterFactory, times(1)).createAdapter(adapterOptionsCaptor.capture());
    verify(mockProvider, times(1))
        .createMetricsRecorder(eq("p"), eq("i"), eq("d"), isNull(), eq("tpc.example.com"));
    assertThat(adapterOptionsCaptor.getValue().getUniverseDomain()).isEqualTo("tpc.example.com");
    assertThat(adapterOptionsCaptor.getValue().getSpannerEndpoint()).isNull();
    assertThat(adapterOptionsCaptor.getValue().getMetricsRecorder()).isSameInstanceAs(stubRecorder);
  }

  @Test
  public void testRun_universeDomainFromEnv_routesAdapterAndMetrics() throws Exception {
    BuiltInMetricsProvider mockProvider = mock(BuiltInMetricsProvider.class);
    BuiltInMetricsRecorder stubRecorder =
        new BuiltInMetricsRecorder(OpenTelemetry.noop(), Attributes.empty());
    when(mockProvider.createMetricsRecorder(
            eq("p"), eq("i"), eq("d"), isNull(), eq("env.example.com")))
        .thenReturn(stubRecorder);
    Launcher customLauncher =
        new Launcher(
            mockAdapterFactory,
            mockProvider,
            Collections.singletonMap("GOOGLE_CLOUD_UNIVERSE_DOMAIN", " env.example.com ")::get);
    Map<String, String> properties = new HashMap<>();
    properties.put("databaseUri", DEFAULT_DATABASE_URI);
    properties.put("enableBuiltInMetrics", "true");

    customLauncher.run(LauncherConfig.fromProperties(properties));

    verify(mockAdapterFactory, times(1)).createAdapter(adapterOptionsCaptor.capture());
    verify(mockProvider, times(1))
        .createMetricsRecorder(eq("p"), eq("i"), eq("d"), isNull(), eq("env.example.com"));
    assertThat(adapterOptionsCaptor.getValue().getUniverseDomain()).isEqualTo("env.example.com");
    assertThat(adapterOptionsCaptor.getValue().getSpannerEndpoint()).isNull();
  }

  @Test
  public void testRun_tpcMatchingSpannerEndpoint_enablesMetrics() throws Exception {
    BuiltInMetricsProvider mockProvider = mock(BuiltInMetricsProvider.class);
    BuiltInMetricsRecorder stubRecorder =
        new BuiltInMetricsRecorder(OpenTelemetry.noop(), Attributes.empty());
    when(mockProvider.createMetricsRecorder(
            eq("p"), eq("i"), eq("d"), isNull(), eq("tpc.example.com")))
        .thenReturn(stubRecorder);
    Launcher customLauncher =
        new Launcher(mockAdapterFactory, mockProvider, Collections.<String, String>emptyMap()::get);
    Map<String, String> properties = new HashMap<>();
    properties.put("databaseUri", DEFAULT_DATABASE_URI);
    properties.put("enableBuiltInMetrics", "true");
    properties.put("universeDomain", "tpc.example.com");
    properties.put("spannerEndpoint", "spanner.tpc.example.com:443");

    customLauncher.run(LauncherConfig.fromProperties(properties));

    verify(mockProvider, times(1))
        .createMetricsRecorder(eq("p"), eq("i"), eq("d"), isNull(), eq("tpc.example.com"));
  }

  @Test
  public void testRun_gduSpannerEndpointUnderTpcUniverse_disablesMetrics() throws Exception {
    BuiltInMetricsProvider mockProvider = mock(BuiltInMetricsProvider.class);
    Launcher customLauncher =
        new Launcher(mockAdapterFactory, mockProvider, Collections.<String, String>emptyMap()::get);
    Map<String, String> properties = new HashMap<>();
    properties.put("databaseUri", DEFAULT_DATABASE_URI);
    properties.put("enableBuiltInMetrics", "true");
    properties.put("universeDomain", "tpc.example.com");
    properties.put("spannerEndpoint", "spanner.googleapis.com:443");

    customLauncher.run(LauncherConfig.fromProperties(properties));

    verify(mockProvider, never()).createMetricsRecorder(any(), any(), any(), any(), any());
  }

  @Test
  public void testRun_invalidUniverseDomainEnv_failsStartup() throws Exception {
    BuiltInMetricsProvider mockProvider = mock(BuiltInMetricsProvider.class);
    Launcher customLauncher =
        new Launcher(
            mockAdapterFactory,
            mockProvider,
            Collections.singletonMap("GOOGLE_CLOUD_UNIVERSE_DOMAIN", "   ")::get);
    Map<String, String> properties = new HashMap<>();
    properties.put("databaseUri", DEFAULT_DATABASE_URI);
    properties.put("enableBuiltInMetrics", "true");

    IllegalStateException thrown =
        assertThrows(
            IllegalStateException.class,
            () -> customLauncher.run(LauncherConfig.fromProperties(properties)));

    assertThat(thrown.getMessage()).contains("One or more adapters failed to start");
    verify(mockProvider, never()).createMetricsRecorder(any(), any(), any(), any(), any());
  }
}
