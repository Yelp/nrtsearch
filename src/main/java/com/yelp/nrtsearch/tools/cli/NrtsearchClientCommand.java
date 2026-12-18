/*
 * Copyright 2020 Yelp Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.yelp.nrtsearch.tools.cli;

import com.yelp.nrtsearch.server.Version;
import com.yelp.nrtsearch.server.grpc.ApiKeyCredentials;
import com.yelp.nrtsearch.server.grpc.ClientTlsCredentials;
import com.yelp.nrtsearch.server.grpc.NrtsearchClient;
import com.yelp.nrtsearch.server.grpc.ReplicationServerClient;
import io.grpc.ChannelCredentials;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.HashMap;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import picocli.CommandLine;

/*Each new command needs to be added here*/
@CommandLine.Command(
    name = "nrtsearch_client",
    synopsisSubcommandLabel = "COMMAND",
    subcommands = {
      AddDocumentsCommand.class,
      BackupWarmingQueriesCommand.class,
      CommitCommand.class,
      CreateIndexCommand.class,
      GetCurrentSearcherVersion.class,
      CustomCommand.class,
      DeleteByQueryCommand.class,
      DeleteDocumentsCommand.class,
      DeleteAllDocumentsCommand.class,
      DeleteIndexCommand.class,
      ForceMergeCommand.class,
      ForceMergeDeletesCommand.class,
      GlobalStateCommand.class,
      IndexStateCommand.class,
      IndicesCommand.class,
      LiveSettingsV2Command.class,
      MetricsCommand.class,
      NodeInfoCommand.class,
      ReadyCommand.class,
      RefreshCommand.class,
      RegisterFieldsCommand.class,
      ReloadStateCommand.class,
      SearchCommand.class,
      SettingsV2Command.class,
      StartIndexCommand.class,
      StartIndexV2Command.class,
      StatsCommand.class,
      StatusCommand.class,
      StopIndexCommand.class,
      WriteNRTPointCommand.class,
      CommandLine.HelpCommand.class
    })
public class NrtsearchClientCommand implements Runnable {
  public static final Logger logger =
      LoggerFactory.getLogger(NrtsearchClientCommand.class.getName());

  @CommandLine.Option(
      names = {"-p", "--port"},
      description = "Port number of server to connect to (default: ${DEFAULT-VALUE})",
      defaultValue = "6000")
  private String port;

  public int getPort() {
    return Integer.parseInt(port);
  }

  @CommandLine.Option(
      names = {"-h", "--hostname", "--host"},
      description = "Host name of server to connect to (default: ${DEFAULT-VALUE})",
      defaultValue = "localhost")
  private String hostname;

  public String getHostname() {
    return hostname;
  }

  @CommandLine.Option(
      names = {"-M", "--metadata"},
      description = "Metadata key-value pairs")
  Map<String, String> metadata = new HashMap<>();

  @CommandLine.Option(
      names = {"--apiKey"},
      description =
          "API key for servers with security.auth (default: $NRTSEARCH_API_KEY). Prefer the"
              + " environment variable: arguments are visible to other users in ps",
      defaultValue = "${env:NRTSEARCH_API_KEY:-}")
  private String apiKey;

  public Map<String, String> getMetadata() {
    if (apiKey == null || apiKey.isEmpty()) {
      return metadata;
    }
    Map<String, String> withKey = new HashMap<>(metadata);
    withKey.put(ApiKeyCredentials.AUTHORIZATION.name(), "Bearer " + apiKey);
    return withKey;
  }

  @CommandLine.Option(
      names = {"--json"},
      description =
          "Output response as JSON. Responses containing plugin-defined google.protobuf.Any"
              + " values may not be serializable; omit --json for those responses.")
  private boolean json;

  public boolean isJson() {
    return json;
  }

  @CommandLine.Option(
      names = {"-V", "--version"},
      description = "Print version information and exit")
  private boolean printVersion;

  @CommandLine.Option(
      names = {"--tls"},
      description = "Connect over TLS, trusting the JVM's CAs unless --tlsCaFile is set")
  private boolean tls;

  @CommandLine.Option(
      names = {"--tlsCaFile"},
      description = "PEM CA bundle that issued the server certificate; implies --tls")
  private String tlsCaFile;

  @CommandLine.Option(
      names = {"--tlsCertFile"},
      description = "PEM client certificate for mTLS; implies --tls")
  private String tlsCertFile;

  @CommandLine.Option(
      names = {"--tlsKeyFile"},
      description = "PEM client private key for mTLS; implies --tls")
  private String tlsKeyFile;

  @CommandLine.Option(
      names = {"--tlsAuthority"},
      description =
          "Name to verify in the server certificate, if it differs from --host; implies --tls")
  private String tlsAuthority;

  public NrtsearchClient getClient() {
    if (!tlsRequested()) {
      return new NrtsearchClient(getHostname(), getPort(), getMetadata());
    }
    return new NrtsearchClient(
        getHostname(), getPort(), getMetadata(), tlsCredentials(), tlsAuthority);
  }

  /**
   * Client for a node's replication port. The replication port has its own TLS setting, so TLS is
   * used only when the command asks for it, with the files from the {@code --tls*} flags.
   *
   * @param host node host
   * @param port node replication port
   * @param useTls whether the replication port uses TLS
   */
  public ReplicationServerClient getReplicationClient(String host, int port, boolean useTls) {
    if (!useTls) {
      return new ReplicationServerClient(host, port);
    }
    return new ReplicationServerClient(
        host, port, false, ReplicationServerClient.NO_DEADLINE, tlsCredentials(), tlsAuthority);
  }

  private boolean tlsRequested() {
    return tls
        || tlsCaFile != null
        || tlsCertFile != null
        || tlsKeyFile != null
        || tlsAuthority != null;
  }

  private ChannelCredentials tlsCredentials() {
    try {
      return ClientTlsCredentials.create(tlsCaFile, tlsCertFile, tlsKeyFile);
    } catch (IOException e) {
      throw new UncheckedIOException("Failed to read TLS files", e);
    }
  }

  public static void main(String[] args) {
    System.exit(new CommandLine(new NrtsearchClientCommand()).execute(args));
  }

  @Override
  public void run() {
    if (printVersion) {
      System.out.println(Version.CURRENT);
    } else {
      // if only the base command is run, just print the usage
      new CommandLine(this).execute("help");
    }
  }
}
