package main

import (
  "context" // Use "golang.org/x/net/context" for Golang version <= 1.6
  "crypto/tls"
  "crypto/x509"
  "flag"
  "fmt"
  "net/http"
  "os"

  "github.com/golang/glog"
  "github.com/grpc-ecosystem/grpc-gateway/v2/runtime"
  "google.golang.org/grpc"
  "google.golang.org/grpc/credentials"

  gw "github.com/Yelp/nrtsearch/grpc-gateway"
)

var (
  // command-line options:
  // gRPC server endpoint
  grpc_server_hostport =  fmt.Sprintf("localhost:%s", os.Args[1])
  rest_server_hostport =  fmt.Sprintf(":%s", os.Args[2])
  grpcServerEndpoint = flag.String("grpc-server-endpoint",  grpc_server_hostport, "gRPC server endpoint")
)

func run() error {
  ctx := context.Background()
  ctx, cancel := context.WithCancel(ctx)
  defer cancel()

  // Register gRPC server endpoint
  // Note: Make sure the gRPC server is running properly and accessible
  mux := runtime.NewServeMux()

  opts := []grpc.DialOption{grpc.WithInsecure(), grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(104_857_600))}
  // With TLS configured, replace only the insecure option; the call options stay the same.
  if serverTLS, err := serverTLSOption(); err != nil {
    return err
  } else if serverTLS != nil {
    opts[0] = serverTLS
  }
  err := gw.RegisterLuceneServerHandlerFromEndpoint(ctx, mux,  *grpcServerEndpoint, opts)
  if err != nil {
    return err
  }

  // Serve HTTPS when a certificate is configured. The certificate is read once at startup.
  if cert, key := os.Getenv("NRTSEARCH_GATEWAY_HTTPS_CERT_FILE"), os.Getenv("NRTSEARCH_GATEWAY_HTTPS_KEY_FILE"); cert != "" || key != "" {
    return http.ListenAndServeTLS(rest_server_hostport, cert, key, mux)
  }

  // Start HTTP server (and proxy calls to gRPC server endpoint)
  return http.ListenAndServe(rest_server_hostport, mux)
}

// TLS to the nrtsearch client port, from environment variables so the positional port
// arguments are unchanged. Returns nil when none are set, keeping the plaintext connection.
//   NRTSEARCH_GATEWAY_TLS=true               use TLS, trusting the system CAs
//   NRTSEARCH_GATEWAY_TLS_CA_FILE            PEM CA bundle for the server certificate
//   NRTSEARCH_GATEWAY_TLS_CERT_FILE/KEY_FILE client certificate for mTLS
//   NRTSEARCH_GATEWAY_TLS_AUTHORITY          name to verify, if it differs from localhost
// The HTTP Authorization header is forwarded to the server as is, so API keys need no setting.
func serverTLSOption() (grpc.DialOption, error) {
  ca := os.Getenv("NRTSEARCH_GATEWAY_TLS_CA_FILE")
  cert := os.Getenv("NRTSEARCH_GATEWAY_TLS_CERT_FILE")
  key := os.Getenv("NRTSEARCH_GATEWAY_TLS_KEY_FILE")
  authority := os.Getenv("NRTSEARCH_GATEWAY_TLS_AUTHORITY")
  if os.Getenv("NRTSEARCH_GATEWAY_TLS") != "true" && ca == "" && cert == "" && key == "" && authority == "" {
    return nil, nil
  }
  config := &tls.Config{ServerName: authority}
  if ca != "" {
    pem, err := os.ReadFile(ca)
    if err != nil {
      return nil, err
    }
    config.RootCAs = x509.NewCertPool()
    if !config.RootCAs.AppendCertsFromPEM(pem) {
      return nil, fmt.Errorf("no certificates found in %s", ca)
    }
  }
  if cert != "" || key != "" {
    pair, err := tls.LoadX509KeyPair(cert, key)
    if err != nil {
      return nil, err
    }
    config.Certificates = []tls.Certificate{pair}
  }
  return grpc.WithTransportCredentials(credentials.NewTLS(config)), nil
}

func main() {
  flag.Parse()
  defer glog.Flush()

  if err := run(); err != nil {
    glog.Fatal(err)
  }
}
